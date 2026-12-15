//! The QFEX model the place stages' tests run against (FBC-c6kw, FBC-23ch, FBC-77r8; story
//! BT-702): QFEX's REST reads, its trade sockets, sessions and reads alike, and its MDS touch,
//! each answered as QFEX's pages show them, on the conformance stub's serving scripts (decision
//! 0150), since the place stages' connections, several at once, send what no timeline can know.
//! fbc-conformance stays venue-free: the model is this test's own. Later slices extend it with
//! crossings, IOCs and paging (FBC-su9i and after).
//!
//! - **State** ([`QfexModel`], behind `Arc<Mutex<..>>`): the instruments `/refdata` lists (or,
//!   with [`QfexModel::refdata`], the status and body it answers in their place), each
//!   account's positions with a lag knob (each account's first [`QfexModel::lag`] reads answer
//!   its stale body), the trade connections, orders and fills, the touch, and a log of every
//!   request and connection in arrival order, each with whether the probe had printed its `CAPS`
//!   line by then and, for a trade socket's authentication, whether it opened alone.
//! - **REST** ([`QfexModel::rest`]): `GET /refdata`, `GET /user/positions` by the
//!   `x-qfex-requested-account-id` header (`None` for the primary account),
//!   `GET /user/subaccounts` refused HTTP 403 as QFEX refused a key scoped to one account
//!   (FBC-291a's first production run; decision 0144), and `GET /user/historic-orders`, each
//!   order of the account that ended, with its `terminal_status`.
//! - **Trade sockets** ([`QfexModel::trade`], FBC-23ch): each connection's account learned from
//!   its authentication's `account_id` (`None` for the primary account), which is answered (or
//!   left unanswered with [`QfexModel::reads_silent`]); the three subscriptions confirmed, which
//!   make the connection a session's (a read socket subscribes to nothing); the
//!   cancel-on-disconnect arm acknowledged by its echo; `add_order` answered with an
//!   `order_response` `ACK` naming the order the model rests and echoing its client id byte for
//!   byte; `cancel_order` with a `CANCELLED` one, or `NO_SUCH_ORDER` for an order not open; and
//!   `get_user_orders` and `get_user_trades` pages of the connection's account, each from its
//!   offset. Any other frame is refused, failing that answer as the serving script reports it.
//!   An armed connection's account has every open order cancelled once the connection closed
//!   gracefully, with [`QfexModel::cod_on_close`], or dropped, with [`QfexModel::cod_on_drop`]
//!   (account-wide, decision 0121), seen at the model's next answer; with [`QfexModel::cod_reach`]
//!   at [`Reach::Own`], only the orders placed on that connection (FBC-77r8). Those three are
//!   the cod knob. The arm itself cancels every open order of its account with
//!   [`QfexModel::arm_cancels_open`], each reported by a `CANCELLED` `order_response` before
//!   the arm's ack, reported late with the next place's answer, or not reported at all
//!   ([`ArmCancels`], FBC-77r8; QFEX's note says enabling cancels, decision 0132 item 2).
//! - **Positions** follow the model's own orders and fills: an account they touched is answered
//!   its position on [`SYMBOL`] and its open orders, every other one its body in
//!   [`QfexModel::positions`].
//! - **Knobs** (FBC-23ch), each acting once, on the first `add_order` or `cancel_order` of the
//!   run, or on the reads made after it: [`QfexModel::ack_delay`], [`QfexModel::rate_limit`]
//!   ([`Limited`]), [`QfexModel::stray_order`], [`QfexModel::cid_absent_update`],
//!   [`QfexModel::stray_fill`], [`QfexModel::maker_fill`], [`QfexModel::server_close`],
//!   [`QfexModel::close_on_place`], [`QfexModel::arm_err`],
//!   [`QfexModel::rest_lag`], [`QfexModel::rest_fails`], [`QfexModel::cancel_delay`],
//!   [`QfexModel::foreign_order`], [`QfexModel::position_on_place`] and
//!   [`QfexModel::position_after_close`], [`QfexModel::foreign_after_close`] (FBC-77r8),
//!   [`QfexModel::cancel_place`] (on a given place, [`QfexModel::cancel_place_on`]),
//!   [`QfexModel::venue_cancel`],
//!   [`QfexModel::close_on_cancel`], [`QfexModel::hold_cancel`], [`QfexModel::stray_after`],
//!   [`QfexModel::part_fill_after`], [`QfexModel::close_after`],
//!   [`QfexModel::fill_on_trades`] and [`QfexModel::fill_on_trades_page`]; as the first graceful
//!   close of an armed connection is settled, [`QfexModel::fill_after_close`],
//!   [`QfexModel::part_fill_after_close`], [`QfexModel::trade_after_close`] and
//!   [`QfexModel::netting_after_close`]; as each drop's cancel-on-disconnect cancels,
//!   [`QfexModel::drop_lag`] (FBC-su9i); at the first
//!   trade-socket authentication, [`QfexModel::touch_moves`]; on every read socket,
//!   [`QfexModel::auth_fails`], [`QfexModel::stuck_pages`], [`QfexModel::stuck_trades`],
//!   [`QfexModel::trades_err`] and [`QfexModel::hold_trades`], and on every read socket's pages
//!   [`QfexModel::page_order`], on a given page at a limit of 1
//!   [`QfexModel::stray_on_pager_page`] ([`PagerStray`]; PR #284's review), and,
//!   once an armed connection ended, [`QfexModel::blank_cid_after_session`] and, on its
//!   positions, [`QfexModel::stop_order_after_close`]; on one authentication,
//!   [`QfexModel::silent_auth`] (FBC-77r8). With [`QfexModel::stray_order`] or
//!   [`QfexModel::cid_absent_update`], a read socket's page waits from the first `add_order`
//!   until the end of the connection it came on is seen ([`QfexModel::knob_frames_unread`]),
//!   and with [`OnAck::MakerFill`] from its fill until its connection's client writes again or
//!   that connection's end is seen.
//!   FBC-77r8's on a later place, arm or drop:
//!   [`QfexModel::ack_delay_on`], [`QfexModel::fill_at_arm`], [`QfexModel::arm_err_on`],
//!   [`QfexModel::on_ack`] ([`OnAck`]),
//!   [`QfexModel::fill_on_drop`], [`QfexModel::trade_on_drop`],
//!   [`QfexModel::historic_omits_last`],
//!   [`QfexModel::historic_fails`] and
//!   [`QfexModel::touch_moves_at_arm`]; for FBC-77r8's review,
//!   [`QfexModel::foreign_order_on`], [`QfexModel::position_on_place_on`],
//!   [`QfexModel::foreign_on_drop`], [`QfexModel::twap_after_close`],
//!   [`QfexModel::after_drop_historic`] ([`AfterHistoric`]), [`Limited::TradesPage`] and
//!   [`Limited::HistoricAfterDrop`].
//!   FBC-su9i's, on every place: [`QfexModel::ack_echo`]
//!   ([`Echo`]), how each `ACK` writes the order's client id, [`QfexModel::alo_cross`]
//!   ([`AloCross`]), how a post-only order priced through the touch is answered, `CANCELLED` by
//!   default, or filled as a taker, its `aggressor_side` its own side; FBC-erp4's
//!   [`QfexModel::alo_rests_and_is_hit`], such an order acknowledged and then filled as a maker by
//!   an order on the other side, and [`QfexModel::touch_before_place`], the touch moved as a
//!   given place arrives, before it is judged, as a quote moved between the probe's read and the
//!   order's arrival;
//!   [`QfexModel::cancel_misses`], every cancel answered `NO_SUCH_ORDER` (from a given
//!   one, [`QfexModel::cancel_misses_from`]),
//!   [`QfexModel::cancel_lies`], every cancel answered `CANCELLED` with the order left open, and
//!   [`QfexModel::silent_after_cross`], the primary account's authentications left unanswered
//!   once a given post-only order through the touch arrived; on the run's first `cancel_order`,
//!   [`QfexModel::hold_on_cancel`]; once the crossing session's connection ended, for FBC-77r8's
//!   review, [`QfexModel::after_cross_end`]; for FBC-su9i's review, as a given drop is seen,
//!   [`QfexModel::rest_fails_after_drop`], and on a given place, [`QfexModel::stop_order_on`].
//!   FBC-ou9g's, once the run's first limit IOC's connection ended,
//!   [`QfexModel::after_take_end`]; on every limit IOC: [`QfexModel::ioc`] ([`IocAnswer`]),
//!   filled whole against the touch it crosses by default, one lot of it, expired, refused by an
//!   err, unanswered, answered by a server close, or acked and left resting (a sell, the flatten
//!   IOC after a taker buy, answered as [`QfexModel::ioc_sells`] says when it is set), its fill's
//!   fee paid, zero or received ([`QfexModel::fee_sign`]) and its `fill_response` before or after
//!   its final `order_response`, or withheld ([`QfexModel::ioc_frame_order`]), and, for PR
//!   #277's review, an `ACK` before every frame of its fill ([`QfexModel::ioc_acked`]);
//!   on every fill, [`QfexModel::position_push`] ([`PositionPush`]), a `position_response` before
//!   or after its frames; on one place, [`QfexModel::touch_on_place`], a new touch pushed on the
//!   MDS before that place's answer; on the first cancel, [`QfexModel::fill_on_cancel`], its
//!   order filled as a maker as the cancel arrives, and [`QfexModel::fill_on_cancel_after`], that
//!   fill's `fill_response` pushed later, or [`QfexModel::fill_behind_cancel`], the cancel
//!   answered `CANCELLED` and the order's maker fill reaching the session after that answer; on
//!   the first place, [`QfexModel::fill_after`], its
//!   order filled whole later, and [`QfexModel::touch_after`], the touch pushed again later; and
//!   on one place,
//!   [`QfexModel::fill_other_on_place`], another order filled and that place left unanswered;
//!   and, for FBC-23ch's third review fix, [`QfexModel::rest_lag_from`], the reads lagging from
//!   one place on, [`QfexModel::ioc_order_after`], a filled IOC's final `order_response` pushed
//!   later, [`QfexModel::fill_in_resync`], an arm's fills sent with its connection's next page,
//!   [`QfexModel::resync_page_held`], that page held for the test to release,
//!   and [`Limited::ReadSocketAfterIoc`] and [`Limited::ReadAuthEchoAfterIoc`], refusals counted
//!   from the run's first limit IOC; for the restack onto FBC-su9i's review fixes,
//!   [`QfexModel::hold_ioc_sell`], the first sell limit IOC's answer or close held for the test to
//!   release, and [`QfexModel::rate_with_ioc_sell`], a `RateLimited` err sent with it. FBC-gisx's,
//!   once an armed connection ended: [`QfexModel::page_after_session`] ([`PageFault`]), a read
//!   socket's first page answered with a frame that is no page, or by a server close, and
//!   [`QfexModel::rest_fails_after_drop_reads`], the read of the account after drop session two
//!   answered HTTP 500, and [`QfexModel::rest_fails_after_historic`] (PR #278's review), the
//!   first account's read before drop session two answered HTTP 500; and, for its restack onto
//!   FBC-77r8's review fixes, [`QfexModel::twap_elsewhere_after_close`], a TWAP on every other
//!   account once an armed connection ended, and [`QfexModel::page_after_ioc_end`], a read
//!   socket's first page once the run's first limit IOC's connection ended, answered as
//!   [`PageFault`] says. FBC-8mwz's, once an armed connection dropped:
//!   [`QfexModel::silent_sub_after_drop_reads`], the subaccount's read after drop session two
//!   left unanswered, and [`QfexModel::stop_order_after_drop_reads`], an open order no page
//!   lists counted by its REST positions. FBC-8o7a's, on every read socket's `get_user_trades`
//!   page or on every `GET /user/historic-orders` page: [`QfexModel::endless`] ([`Endless`]),
//!   each page full, of rows made up from the offset and limit it asks for, without end.
//!   FBC-4plj's, on the run's `n`th `get_user_trades` page: [`QfexModel::trades_err_page`], an
//!   `InvalidRequest` err echoing it, [`QfexModel::hold_trades_page`], held for the test to
//!   release, and, for PR #284's review, [`QfexModel::netting_on_trades_page`], two trades of an
//!   order the model never had made as it is asked.
//! - **MDS** ([`QfexModel::mds`]), on a stub of its own at its own loopback origin: a `bbo`
//!   subscribe answered with the touch of each symbol it names, or, with [`QfexModel::mds_err`],
//!   with a `ServerError` err, which ends the connection's epoch (the MDS codec asks to
//!   reconnect), or, with [`QfexModel::mds_silent`], with nothing. With
//!   [`QfexModel::mds_pings`] (FBC-kllr), reached through a relay of its own
//!   ([`super::mds_pings`]) that pings each connection, streams the touch before each ping and
//!   closes a connection whose pings go unanswered too long.
//! - **A held read** ([`QfexModel::hold_page`], FBC-kllr): the next read socket's page held
//!   until the test releases it, so a test can hold the run between two sessions.
//! - **History as QFEX production keeps it** (FBC-qc6y, the owner's read-only check of
//!   2026-11-30): `GET /user/historic-orders` lists only an account's latest 1000 ended orders,
//!   answers a page at offset 1000 or beyond HTTP 400 with QFEX's problem body and honours
//!   `start` (an RFC 3339 time; the orders at or after it alone), its `count` the rows on the
//!   page; below offset 1000 it answers every row whole, whatever `limit` and `offset` say.
//!   [`QfexModel::earlier_historic`] adds ended orders no run placed, older than the model, and
//!   [`QfexModel::historic_problem`] refuses the first read with a problem naming ids.
//!   [`QfexModel::historic_lag`] lists an ended order only after a set number of reads after the
//!   model saw it end, as production's history lagged its cancels on FBC-9sk2's third
//!   place-stage run (FBC-wwoo), counted in reads, not in time (FBC-ydat), and
//!   [`Limited::HistoricAgainAfterDrop`] refuses the read after the drop's first read again.
//!   [`QfexModel::historic_delay`] answers each read only a set time after it came, through
//!   [`RestRelay`], the relay in front of the REST stub the probe reads through.
//!   [`QfexModel::earlier_trades`] answers every `get_user_trades` page with trades of orders no
//!   run placed, whatever its `start_ts` says, as production did on FBC-9sk2's first place-stage
//!   run, their rows carrying no `timestamp` and no `client_order_id`
//!   ([`QfexModel::earlier_unnumbered`]: the last with no `trade_id` either). A page asked from
//!   `start_ts` 0 is the probe's read of an account's trades before a session: logged
//!   `trades before`, answered with no other knob but [`QfexModel::before_trades`]
//!   ([`BeforeTrades`]), and not counted among the run's pages.
//! - **Trades by order** (FBC-cz6w; decision 0164 items 5 and 11): [`QfexModel::history`]'s
//!   trades of orders no run placed, listed on every `get_user_trades` page, and a page asked by
//!   `order_id` (logged `trades by order`) answered with that order's rows alone, from its
//!   offset, at most its limit, as QFEX's get_user_trades page documents the `order_id`, `offset`
//!   and `limit` filters, which QFEX production has never been asked: a venue honouring them.
//!   An empty order id or trade id in it makes a row naming no order, or carrying no trade id.
//!   The knobs [`QfexModel::by_order_ignores_id`], [`QfexModel::by_order_ignores_offset`] and
//!   [`QfexModel::never_placed_rows`] answer as a venue ignoring `order_id`, ignoring the offset,
//!   or listing rows for an id it never placed would; [`QfexModel::documented_envelope`] answers
//!   in the documented `user_trades` envelope beside a whole `count`;
//!   [`QfexModel::by_order_err`] and [`Limited::ByOrderPage`] answer one such page an
//!   `InvalidParameter` err or a `RateLimited` err echoing it; [`QfexModel::hold_by_order`]
//!   holds one such page for the test to release; [`QfexModel::by_order_omits_last`]
//!   leaves each order's last row off its pages by order id; [`QfexModel::long_after_by_order`]
//!   moves every account's position once a page is asked by order id;
//!   [`QfexModel::auth_fails_from`] answers every authentication from a given one a failure; and
//!   [`QfexModel::on_by_order`] runs a test's own step as the first such page is answered.
//!
//! Every symbol, key, id and value is made up.

use super::*;

use std::collections::VecDeque;
use std::str::FromStr;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering::SeqCst;

use fbc_conformance::{ConnectionsView, HttpRequest, Pusher, Responded};
use rust_decimal::Decimal;

/// A made-up QFEX symbol, which no account trades.
pub const SYMBOL: &str = "SYN-USD";

/// A flat account with no row: the documented members alone.
pub const FLAT: &str = r#"{"balance":{},"positions":[]}"#;

/// An account holding a position on [`SYMBOL`], with one open order counted.
pub const LONG: &str =
    r#"{"balance":{},"positions":[{"symbol":"SYN-USD","position":1,"open_orders":1}]}"#;

/// No ended order: `GET /user/historic-orders`'s documented members, empty.
pub const NO_HISTORIC: &str = r#"{"count":0,"data":[]}"#;

/// QFEX production's answer to a `GET /user/historic-orders` page at offset 1000 or beyond, HTTP
/// 400, as the owner's read-only check of 2026-11-30 read it (FBC-qc6y).
pub const PAST_LATEST: &str = concat!(
    r#"{"title":"Bad Request","status":400,"#,
    r#""detail":"historic orders are limited to the latest 1000 rows"}"#
);

/// [`QfexModel::historic_problem`]'s answer, HTTP 400: QFEX's problem body, its detail naming a
/// made-up order UUID and a made-up long hex id, which the probe prints blanked.
pub const PROBLEM_WITH_IDS: &str = concat!(
    r#"{"title":"Bad Request","status":400,"detail":"synthetic refusal of order "#,
    r#"66666666-6666-4666-8666-666666666666 under 0x0123456789abcdef0123"}"#
);

/// The price every row of [`QfexModel::history`] names: made up, and found nowhere else, so a
/// test can show no report holds it (FBC-cz6w).
pub const HISTORY_PRICE: &str = "4321.87";

/// The quantity every row of [`QfexModel::history`] names, as its JSON text.
pub const HISTORY_SIZE: &str = "0.0731";

/// The made-up `user_id` every private frame names, which `src/auth` spans.
pub const USER_ID: &str = "5a5a5a5a-0000-4000-8000-0000000000a1";

/// The client id the model's stray order carries, which no run mints.
pub const STRAY_CID: &str = "someone-else-0001";

/// One trade connection, as the model saw it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Conn {
    /// The account its authentication named: `None` for the primary account.
    pub account: Option<String>,
    /// Whether it subscribed: a session's connection, or the hold's.
    pub session: bool,
    /// Whether it armed cancel-on-disconnect.
    pub armed: bool,
    /// Whether its end was seen, and its cancel-on-disconnect applied as the knobs say.
    pub settled: bool,
    /// Whether that end was a drop, with no close of the client's.
    pub dropped: bool,
}

/// Where an order the model rests stands.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum State {
    Open,
    Cancelled,
    Filled,
}

/// One order the model rests, as its `add_order` gave it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Order {
    pub id: String,
    pub account: Option<String>,
    /// As the frame wrote it.
    pub cid: String,
    pub side: String,
    pub kind: String,
    pub tif: String,
    pub price: Value,
    pub quantity: Decimal,
    pub filled: Decimal,
    pub state: State,
}

/// One fill the model made.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Filled {
    pub account: Option<String>,
    pub trade_id: String,
    pub order: Order,
    /// What it filled: the order's whole quantity, or part of it ([`QfexModel::part_fill_after`]).
    pub quantity: Decimal,
    pub at: i64,
}

/// The read [`QfexModel::endless`] answers without end (FBC-8o7a).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Endless {
    /// Every `get_user_trades` page on a socket that never armed, but the probe's read of an
    /// account's trades before a session ([`BeforeTrades`]): rows of trades of orders the model
    /// never had, each naming its made-up order by `order_id` and `client_order_id`.
    Trades,
    /// Every `GET /user/historic-orders` page: rows of ended orders the model never had.
    Historic,
}

/// A trade on an account of an order the model never had ([`QfexModel::trade_after_close`]).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum StrayTrade {
    /// Its row names a made-up order by its `order_id` and its `client_order_id`.
    Other,
    /// Its row names no order: it carries neither id, which a decoder reads, not refuses.
    Unnamed,
}

/// How every `ACK` `order_response` the model sends for a place writes the order's client id
/// ([`QfexModel::ack_echo`]; FBC-su9i, decision 0148 item 2's exact-echo gate).
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub enum Echo {
    /// Exactly as the `add_order` wrote it, byte for byte.
    #[default]
    Exact,
    /// In upper case: the same id to fbc-core's `decode_cid`, but not byte for byte.
    Upper,
    /// Its first character written as a JSON `\u00XX` escape: the same string once decoded, but
    /// not byte for byte.
    Escaped,
    /// No `client_order_id` member.
    Absent,
    /// `client_order_id` null.
    Null,
    /// `client_order_id` empty.
    Empty,
}

/// How the model answers a read socket's first `get_user_orders` page once an armed connection
/// ended ([`QfexModel::page_after_session`]; FBC-gisx): a read that fails with no provider rate
/// refusal.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum PageFault {
    /// A JSON object that is no page, which the adapter does not decode.
    Undecodable,
    /// No answer: the server closes the read socket.
    Close,
}

/// How the model answers a post-only (`ALO`) order priced through its touch, a buy at or above
/// the ask or a sell at or below the bid ([`QfexModel::alo_cross`]; FBC-su9i, decision 0132 item
/// 7: QFEX's pages disagree on how it refuses one).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum AloCross {
    /// An `order_response` `CANCELLED` naming its client id: it never rests.
    Cancelled,
    /// An `order_response` whose status the adapter does not map, [`UNMAPPED`], naming its
    /// client id: it never rests.
    Unmapped,
    /// An `order_response` `REJECTED`, one of the adapter's reject statuses (its enums-page
    /// table, FBC-jdj7), naming its client id: it never rests.
    Rejected,
    /// An `err` echoing its `add_order`: no order is made.
    Err,
    /// Its `ACK`, written as [`QfexModel::ack_echo`] says, then an `order_response` `CANCELLED`
    /// naming its client id and carrying the `ACK`'s `request_id`: acknowledged, then refused
    /// before it could rest (decision 0177 item 1).
    AckedCancelled,
    /// It fills whole as a taker, its `fill_response` (its `aggressor_side` its own side) and
    /// `FILLED` `order_response` naming its client id: QFEX lets a crossing post-only take.
    Fills,
}

/// The status [`AloCross::Unmapped`] answers: one the adapter does not map, since QFEX's trade
/// AsyncAPI lists it and its enums page does not describe it. Each status that page describes as
/// refusing a new order is a reject ([`AloCross::Rejected`]) but `RATE_LIMITED` and a crossing
/// post-only's `CANCELLED` ([`AloCross::Cancelled`]).
pub const UNMAPPED: &str = "EXPIRED";

/// How the model answers a limit IOC ([`QfexModel::ioc`]; FBC-ou9g: every flatten IOC).
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub enum IocAnswer {
    /// Filled whole against the touch it crosses, at that touch's price, as a taker: its
    /// `fill_response` then its `FILLED` `order_response`, each naming its client id. One that
    /// crosses no touch expires, as [`IocAnswer::Expire`].
    #[default]
    Full,
    /// One lot filled against the touch it crosses, the rest cancelled: its `fill_response`
    /// then its `IOC_PARTIALLY_FILLED` `order_response` with the rest as `quantity_remaining`,
    /// which the adapter decodes as an order left open with a fill (0151 item 8).
    Partial,
    /// Nothing filled: its `IOC_CANCELLED` `order_response`, the unfilled order cancelled.
    Expire,
    /// An `err` echoing its `add_order`: no order is made.
    Refuse,
    /// No answer at all: no order is made.
    Silent,
    /// No answer, and the server closes the connection: no order is made.
    Close,
    /// Its `ACK`, and the order left resting, as no IOC is (FBC-ou9g): it stands for one QFEX
    /// never ends, so the session's Stop cancels it by venue id.
    Rest,
}

/// The sign of the fee QFEX writes in a limit IOC's `fill_response` ([`QfexModel::fee_sign`];
/// FBC-ou9g): QFEX writes a fee we paid positive (the adapter's `VenueFeeSign::PositiveIsCost`).
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub enum FeeSign {
    /// A fee we paid: `0.001`.
    #[default]
    Paid,
    /// No fee: `0`.
    Zero,
    /// A rebate: `-0.001`.
    Received,
}

impl FeeSign {
    /// The fee as the model writes it.
    pub fn fee(self) -> f64 {
        match self {
            FeeSign::Paid => 0.001,
            FeeSign::Zero => 0.0,
            FeeSign::Received => -0.001,
        }
    }
}

/// Which of a filled limit IOC's frames the model sends first ([`QfexModel::ioc_frame_order`];
/// FBC-ou9g, for FBC-tfxk).
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub enum IocFrameOrder {
    /// Its `fill_response`, then its final `order_response`.
    #[default]
    FillFirst,
    /// Its final `order_response`, then its `fill_response`.
    OrderFirst,
    /// Its final `order_response` alone, its `fill_response` withheld (and no
    /// `position_response`): the fill is the model's own, which its positions and trades show,
    /// but no frame of it reaches the session, as one held past the IOC's deadline would not.
    Withheld,
}

/// `fill`, a `fill_response` the model made, with its fee as `sign` gives it.
fn with_fee(fill: Frame, sign: FeeSign) -> Frame {
    let Frame::Text(text) = fill else {
        unreachable!("a text frame")
    };
    let mut v: Value = serde_json::from_str(&text).expect("the model's own frame");
    v["fill_response"]["fee"] = serde_json::json!(sign.fee());
    Frame::text(v.to_string())
}

/// When the model pushes a `position_response` after a fill it made ([`QfexModel::position_push`]):
/// whether QFEX's position frame comes before the fill's frames or after them.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum PositionPush {
    /// Before the `fill_response`, so the position shows the fill before the fill does.
    Before,
    /// After the fill's `order_response`.
    After,
}

/// What the cancel-on-disconnect arm does to its account's open orders
/// ([`QfexModel::arm_cancels_open`]; decision 0132 items 2 and 4).
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub enum ArmCancels {
    /// It cancels none.
    #[default]
    No,
    /// It cancels every one, each reported by an `order_response` `CANCELLED` naming its client
    /// id, sent before the arm's ack.
    Reported,
    /// It cancels every one, and no frame says so.
    Silent,
    /// It cancels every one, each reported by an `order_response` `CANCELLED` naming its client
    /// id that comes late: with the next `add_order`'s answer, before its `ACK`, so after the
    /// session's resync ended.
    Late,
}

/// What the model does to one order after its `ACK` ([`QfexModel::on_ack`]), on a connection
/// still open.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum OnAck {
    /// QFEX cancels it itself, its `order_response` `CANCELLED` naming its client id.
    VenueCancel,
    /// It fills whole as a maker, its `fill_response` and `FILLED` `order_response` naming its
    /// client id.
    MakerFill,
}

/// What the model changes on an account as its first `GET /user/historic-orders` after an armed
/// connection's drop is answered ([`QfexModel::after_drop_historic`]): after the reads after the
/// drop, and before the read of every named account after them (FBC-77r8's review).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum AfterHistoric {
    /// Its position on [`SYMBOL`] moves, with no order or fill of the model's, as a hand trade's
    /// would.
    Position,
    /// It holds an open order no run placed, under [`STRAY_CID`], which its pages list and no
    /// frame names.
    Foreign,
    /// Its read sockets' pages list one TWAP.
    Twap,
}

/// Which open orders an armed connection's end cancels ([`QfexModel::cod_reach`]).
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub enum Reach {
    /// Every open order of its account, placed on any connection (decision 0121's account-wide
    /// cancel-on-disconnect).
    #[default]
    Account,
    /// Only the orders placed on that connection: the drop's reach over an earlier connection's
    /// orders fails (decision 0132 item 4).
    Own,
    /// Only the orders placed on earlier connections: the order placed on it outlives it.
    Earlier,
}

/// How the model answers the probe's read of an account's trades before a session, its pages
/// asked from `start_ts` 0 ([`QfexModel::before_trades`], FBC-qc6y).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum BeforeTrades {
    /// Its first page answered a `RateLimited` err echoing it: a provider rate refusal.
    Limited,
    /// Every page full, of rows made up from its offset and limit, without end, as
    /// [`Endless::Trades`] answers.
    Endless,
    /// As [`BeforeTrades::Endless`], each page answered the given time after it was asked, so a
    /// read is still paging when its patience runs out (FBC-cz6w).
    Slow(Duration),
}

/// A provider rate refusal the model answers in place of one request ([`QfexModel::rate_limit`]).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Limited {
    /// The run's first `add_order`, answered a `RateLimited` err echoing it; nothing rests.
    PlaceErr,
    /// The run's first `add_order`, answered an `order_response` whose status is `RATE_LIMITED`.
    PlaceOrder,
    /// The run's first `cancel_order`, answered a `RateLimited` err echoing it.
    Cancel,
    /// The `n`th `get_user_orders` page on a read socket after the first `add_order`, from 0,
    /// answered a `RateLimited` err echoing it.
    ReadSocket(usize),
    /// The `n`th `GET /user/positions` after the first `add_order`, from 0, answered HTTP 429.
    Rest(usize),
    /// The first `get_user_orders` page on a read socket once an armed connection ended,
    /// answered a `RateLimited` err echoing it: the after-session read's.
    ReadSocketAfterSession,
    /// The first `GET /user/positions` once an armed connection ended, answered HTTP 429.
    RestAfterSession,
    /// The first `GET /user/positions` once an armed connection dropped, with no close,
    /// answered HTTP 429: the first read's after the drop (FBC-77r8).
    RestAfterDrop,
    /// The `n`th trade-socket authentication after the first `add_order`, from 0, answered a
    /// `RateLimited` err that echoes nothing. A session's authentication is counted too, since
    /// a connection shows itself a session only by subscribing after it: aimed at a read socket
    /// after a session authenticated, `n` counts that session's authentication.
    ReadAuth(usize),
    /// The `n`th trade-socket authentication after the first `add_order`, from 0, counted as
    /// [`Limited::ReadAuth`] counts them, answered a `RateLimited` err echoing it, which the
    /// journal keeps whole (decision 0134 item 2), so the adapter reads no hold from it.
    ReadAuthEcho(usize),
    /// The `n`th `get_user_orders` page on a read socket after the first `add_order`, from 0,
    /// answered a `RateLimited` err echoing it whose `message` holds a JSON escape, which the
    /// journal keeps whole (decision 0134 item 2), so the adapter reads neither a hold nor a
    /// refusal from it.
    PageKeptWhole(usize),
    /// The first `get_user_orders` page on a read socket before any `add_order`, answered a
    /// `RateLimited` err echoing it: the reads' before drop session one, or those that clear a
    /// stop marker.
    ReadSocketBefore,
    /// The first `GET /user/positions` before any `add_order`, answered HTTP 429.
    RestBefore,
    /// The first `get_user_orders` page on a read socket before any `add_order`, answered as
    /// [`Limited::PageKeptWhole`] answers one.
    PageKeptWholeBefore,
    /// The first `get_user_trades` page on a read socket, answered a `RateLimited` err echoing
    /// it.
    Trades,
    /// The `n`th `get_user_trades` page of the run, from 0, as
    /// [`QfexModel::fill_on_trades_page`] counts them, answered a `RateLimited` err echoing it
    /// (FBC-77r8's review).
    TradesPage(usize),
    /// The first `GET /user/historic-orders` once an armed connection dropped, with no close,
    /// answered HTTP 429 (FBC-77r8's review).
    HistoricAfterDrop,
    /// The second `GET /user/historic-orders` once an armed connection dropped, with no close,
    /// answered HTTP 429: with [`QfexModel::historic_lag`], the first read again of the read after
    /// the drop, which waits for X and Y to be listed (FBC-wwoo).
    HistoricAgainAfterDrop,
    /// The first `get_user_orders` page on a read socket once the run's first limit IOC came,
    /// answered as [`Limited::ReadSocket`] answers one: the read of the comparison after a
    /// flatten IOC, counted from a frame the session sends only once it read the fill it
    /// answers, so a comparison begun before that fill reached the session is never the one
    /// refused (FBC-ou9g).
    ReadSocketAfterIoc,
    /// The first trade-socket authentication once the run's first limit IOC came, answered as
    /// [`Limited::ReadAuthEcho`] answers one, counted as [`Limited::ReadSocketAfterIoc`] is.
    ReadAuthEchoAfterIoc,
    /// The `n`th `get_user_orders` page of the run asked at a limit of 1 on a read socket, from
    /// 0, answered a `RateLimited` err echoing it: stage three's pager's `n`th page, when the
    /// run's `--page-size` is not 1 (FBC-4plj).
    PagerPage(usize),
    /// The `n`th `get_user_trades` page of the run asked by order id, from 0, answered a
    /// `RateLimited` err echoing it (FBC-cz6w).
    ByOrderPage(usize),
}

/// What [`QfexModel::stray_on_pager_page`] lists on its page in place of the account's orders
/// (PR #284's review).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum PagerStray {
    /// One open order no run placed, under [`STRAY_CID`], as another trader's would be.
    Order,
    /// A TWAP, beside the account's orders.
    Twap,
    /// The account's order cancelled last, listed as if it still rested, in place of the
    /// account's orders: a stale listing of an order whose end the streams showed.
    Ended,
}

/// The order a read socket's `get_user_orders` pages list an account's open orders in
/// ([`QfexModel::page_order`]; FBC-4plj).
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub enum PageOrder {
    /// The order placed first is listed first.
    #[default]
    OldestFirst,
    /// The order placed last is listed first.
    NewestFirst,
}

/// What an account's reads answer while [`QfexModel::rest_lag`] holds them back: its open orders
/// and positions before the change, and how many pages and REST reads are left to answer so.
#[derive(Clone, Debug)]
pub(super) struct Stale {
    orders: Vec<Order>,
    positions: String,
    pages: usize,
    rest: usize,
}

/// One instrument `/refdata` lists, in its REST reference's shape.
#[derive(Clone, Debug)]
pub struct Listed {
    pub symbol: &'static str,
    pub base: &'static str,
    /// `ACTIVE`, `INACTIVE` or `DELISTED`.
    pub status: &'static str,
    /// `order_types` and `order_time_in_force`, each an array of names or null.
    pub types: Value,
    pub tifs: Value,
    pub tick: &'static str,
    pub lot: &'static str,
    pub min: &'static str,
}

impl Listed {
    /// [`SYMBOL`], trading, listing both a post-only (`ALO`) GTC and a limit IOC, on a cent grid
    /// with a minimum of one lot of 0.01.
    pub fn trading() -> Listed {
        Listed {
            symbol: SYMBOL,
            base: "SYN",
            status: "ACTIVE",
            types: json(r#"["LIMIT","ALO"]"#),
            tifs: json(r#"["GTC","IOC"]"#),
            tick: "0.01",
            lot: "0.01",
            min: "0.01",
        }
    }

    /// Its `/refdata` entry.
    fn entry(&self) -> Value {
        serde_json::json!({
            "symbol": self.symbol, "clobPairId": "1", "tick_size": self.tick,
            "lot_size": self.lot, "min_quantity": self.min, "max_quantity": "1000",
            "base_asset": self.base, "quote_asset": "USD", "margin_asset": "USDC",
            "order_time_in_force": self.tifs, "order_types": self.types, "status": self.status
        })
    }
}

/// The touch the MDS answers a `bbo` subscribe with: each side's price and size, or none, and
/// how many seconds before its answer QFEX stamps it.
#[derive(Clone, Debug)]
pub struct Touch {
    pub bid: Option<(&'static str, &'static str)>,
    pub ask: Option<(&'static str, &'static str)>,
    /// Its age when answered: each frame is stamped this many seconds before the time it is
    /// answered at, so a fresh touch is fresh however long a test ran before it.
    pub age_secs: i64,
}

impl Touch {
    /// A fresh touch, 100.00 bid and 100.10 asked, stamped as it is answered.
    pub fn fresh() -> Touch {
        Touch {
            bid: Some(("100.00", "1.00")),
            ask: Some(("100.10", "2.00")),
            age_secs: 0,
        }
    }

    /// Its `bbo` frame for `symbol`, in the bbo channel page's shape, stamped
    /// [`Touch::age_secs`] before now.
    fn frame(&self, symbol: &str) -> String {
        let side = |level: Option<(&str, &str)>| match level {
            Some((px, qty)) => serde_json::json!([[px, qty]]),
            None => serde_json::json!([]),
        };
        let time = evidence::utc(now_secs() - self.age_secs).replacen(' ', "T", 1);
        serde_json::json!({
            "type": "bbo", "symbol": symbol, "bid": side(self.bid), "ask": side(self.ask),
            "sequence": 1, "time": time
        })
        .to_string()
    }
}

/// The seconds since the epoch now.
pub fn now_secs() -> i64 {
    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
    i64::try_from(now.unwrap().as_secs()).unwrap()
}

/// One request or connection the model saw, in arrival order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Event {
    /// `GET <path>` with the selected account for positions, `trade <n> <type>`, or
    /// `mds <n> <type>`.
    pub what: String,
    /// Whether the probe had printed its `CAPS` line by then.
    pub caps_printed: bool,
    /// For a trade socket's authentication: whether every trade socket before it had closed, no
    /// MDS connection had opened and no `/refdata` been read. `None` for every other event.
    pub alone: Option<bool>,
    /// How many sessions' ends the probe had printed by then ([`QfexModel::ends_printed`]).
    pub ends: usize,
}

/// QFEX, as the place stages' tests model it.
pub struct QfexModel {
    /// What `/refdata` lists.
    pub listed: Vec<Listed>,
    /// Each account's positions by its selection header, and what a lagging read answers.
    pub positions: HashMap<Option<String>, String>,
    pub stale: HashMap<Option<String>, String>,
    /// The lag knob: each account's first `lag` reads answer its stale body.
    pub lag: usize,
    /// Each account's reads so far.
    pub reads: HashMap<Option<String>, usize>,
    /// Whether a trade socket's authentication goes unanswered, so a read waits on it for
    /// `--read-wait-ms`, as a test pressing Ctrl-C during the reads needs.
    pub reads_silent: bool,
    /// What `/refdata` answers in place of the listing, when set: a status and a body.
    pub refdata: Option<(u16, &'static str)>,
    /// The touch, and whether the MDS answers a subscribe with an err instead, or with nothing
    /// (`mds_silent`: the preflight then waits for a touch, as a test pressing Ctrl-C during it
    /// needs).
    pub touch: Touch,
    pub mds_err: bool,
    pub mds_silent: bool,
    /// When set, the MDS is reached through a relay that pings each connection, closes one whose
    /// pings go unanswered too long, and streams the touch before each ping
    /// ([`super::mds_pings`], FBC-kllr); unset, the MDS stub is reached directly.
    pub mds_pings: Option<super::mds_pings::Pings>,
    /// Set, the next read socket's `get_user_orders` page is held unanswered, logged as `trade
    /// <n> page held`, until the test releases it ([`Venue::release_held`]), and the knob clears:
    /// a test sets it as the probe prints a line, so the read after that line holds the run there
    /// (FBC-kllr: a gap between two sessions made as long as the test moves the clock).
    pub hold_page: bool,
    pub log: Vec<Event>,
    /// What the probe printed, to stamp each event with whether `CAPS` came first.
    pub printed: Printed,
    /// The trade and MDS stubs' connections, once both are up ([`Venue::start`]).
    pub views: Option<(ConnectionsView, ConnectionsView)>,
    /// The trade stub's push handle, once it is up: the knobs that answer later or close.
    pub pusher: Option<Pusher>,
    /// The MDS stub's push handle, once it is up ([`QfexModel::touch_moves`],
    /// [`QfexModel::touch_moves_at_arm`], [`QfexModel::touch_on_place`]).
    pub mds_pusher: Option<Pusher>,
    /// Each trade connection seen, by its number.
    pub conns: HashMap<usize, Conn>,
    /// Every order rested and every fill made, in order.
    pub orders: Vec<Order>,
    pub fills: Vec<Filled>,
    /// Whether a session's connection subscribed while another session's was open.
    pub overlapped: bool,
    /// Graceful close and drop: whether an armed connection's end cancels its account's open
    /// orders (decision 0121's account-wide cancel-on-disconnect), and which of them it reaches.
    pub cod_on_close: bool,
    pub cod_on_drop: bool,
    pub cod_reach: Reach,
    /// Whether the arm cancels its account's open orders, and whether a frame reports it.
    pub arm_cancels_open: ArmCancels,
    /// The first `add_order`'s answer and its knobs' frames are pushed this long after it, past
    /// the request's deadline if need be, instead of answering it at once.
    pub ack_delay: Option<Duration>,
    /// Which `add_order` of the run, from 0, [`QfexModel::ack_delay`] delays (the first by
    /// default): its answer alone, pushed later.
    pub ack_delay_on: usize,
    /// The `n`th arm of the run, from 0, fills every open order of its account whole, as a
    /// maker, its `fill_response` and `FILLED` `order_response` pushed after the arm's ack.
    pub fill_at_arm: Option<usize>,
    /// As [`QfexModel::fill_at_arm`], but the fills' frames are pushed in the answer to that
    /// connection's next `get_user_orders` page, before the page: what a session reads when
    /// QFEX's frames after the arm's ack reach it only once it asked for its resync's pages, as
    /// a kernel holding them for the client's acknowledgement sends them (FBC-ou9g).
    pub fill_in_resync: Option<usize>,
    /// With [`QfexModel::fill_in_resync`], the page its fills go before is held, as
    /// [`QfexModel::hold_trades`] holds an answer, until the test releases it
    /// ([`Venue::release_held`]): the fills are sent at once and the session's resync, which
    /// that short page ends, stays open until then.
    pub resync_page_held: bool,
    /// An armed connection's drop fills the open orders placed on it whole, as a maker, before
    /// its cancel-on-disconnect; no frame says so, since nothing is open to hear it.
    pub fill_on_drop: bool,
    /// `GET /user/historic-orders` leaves out the run's last-placed order, ended or not: the last
    /// an `add_order` placed, whatever order the model made itself after it.
    pub historic_omits_last: bool,
    /// The run's first `GET /user/historic-orders` answered HTTP 500, as a read that fails with
    /// no provider rate refusal.
    pub historic_fails: bool,
    /// With `Some(n)` (FBC-wwoo), `GET /user/historic-orders` leaves an ended order out of the
    /// first `n` reads of its account the model answers after it saw it end, and lists it from
    /// the next on, as QFEX's history lagged its cancels on FBC-9sk2's third place-stage run. The
    /// lag is counted in reads, never in time, so which read lists an order does not rest on how
    /// fast the run goes (FBC-ydat). The model sees an end at the first request or trade-socket
    /// frame it answers after it ([`QfexModel::settle`]).
    pub historic_lag: Option<usize>,
    /// With `Some(delay)` (FBC-wwoo), every `GET /user/historic-orders` reaches the model only
    /// `delay` after it came, on the clock the test runs on, as a slow history answers: the probe
    /// reaches REST through [`RestRelay`], which holds each such request back for that long and
    /// hands every other one on at once ([`Venue::rest_url`]).
    pub historic_delay: Option<Duration>,
    /// How every place's `ACK` writes its client id (FBC-su9i).
    pub ack_echo: Echo,
    /// How a post-only order priced through the touch is answered, when set: `CANCELLED` by
    /// default, as [`QfexModel::cancel_place`] says QFEX ends a post-only order that would
    /// cross; with `None` it rests like any other (FBC-su9i).
    pub alo_cross: Option<AloCross>,
    /// Set, a post-only order priced through the touch is answered, in place of
    /// [`QfexModel::alo_cross`]'s answer, as one QFEX did not see cross on arrival: its `ACK`,
    /// then it fills whole as a maker, hit by an order on the other side, its `fill_response`
    /// (its `aggressor_side` the other side) and `FILLED` `order_response` naming its client id,
    /// logged as `cross rests and is hit` (FBC-erp4: what FBC-9sk2's fourth place-stage run saw
    /// of a post-only priced at the far touch).
    pub alo_rests_and_is_hit: bool,
    /// Every `cancel_order` answered `NO_SUCH_ORDER`, the order it names left open, so it still
    /// rests after the session (FBC-su9i: an order left resting).
    pub cancel_misses: bool,
    /// Every `cancel_order` from the `n`th of the run, from 0, answered `NO_SUCH_ORDER`, the order
    /// it names left open, as [`QfexModel::cancel_misses`] answers every one (the restack's
    /// review: a flatten's cancel ends its order, the Stop's cancel of a flatten IOC misses).
    pub cancel_misses_from: Option<usize>,
    /// Every `cancel_order` of an open order answered `CANCELLED` naming its client id, the order
    /// left open, so the registry holds it ended while the reads list it (FBC-su9i: an order left
    /// resting that only a read shows).
    pub cancel_lies: bool,
    /// Once the `n`th post-only order through the touch, from 0, arrived, every later
    /// authentication naming no subaccount (the primary account's) is left unanswered, so each
    /// read of the primary account after it waits out `--read-wait-ms` and fails (FBC-su9i).
    pub silent_after_cross: Option<usize>,
    /// How every limit IOC is answered (FBC-ou9g): filled whole against the touch by default.
    pub ioc: IocAnswer,
    /// How every sell limit IOC, the flatten IOC after a taker buy, is answered when set, in place
    /// of [`QfexModel::ioc`] (FBC-ou9g's restack); none by default.
    pub ioc_sells: Option<IocAnswer>,
    /// The run's first sell limit IOC, the flatten IOC after a taker buy, has its answer, or under
    /// [`IocAnswer::Close`] the close of its connection, held until the test releases it
    /// ([`Venue::release_held`]), so a test can press Ctrl-C while the flatten waits for it (the
    /// restack onto FBC-su9i's review fixes).
    pub hold_ioc_sell: bool,
    /// With [`QfexModel::hold_ioc_sell`]'s IOC, a `RateLimited` err echoing nothing is sent at
    /// once, holding the shared budget for a second: a provider rate refusal the session meets
    /// while the flatten waits for that IOC's answer.
    pub rate_with_ioc_sell: bool,
    /// The run's first `cancel_order` of an open order finds it filled whole as a maker as it
    /// arrives (FBC-ou9g): its `fill_response` and `FILLED` `order_response`, then the cancel
    /// answered `NO_SUCH_ORDER`, as QFEX answers a cancel landing after its order ended.
    pub fill_on_cancel: bool,
    /// With [`QfexModel::fill_on_cancel`], that fill's `fill_response` is pushed this long after
    /// the cancel's answer instead of with it, the `FILLED` `order_response` that ended the order
    /// still answered at once (FBC-ou9g: a fill that reaches the session after the Stop's cancels
    /// ended, while its close waits for room).
    pub fill_on_cancel_after: Option<Duration>,
    /// The run's first `cancel_order` of an open order is answered `CANCELLED`, and that order's
    /// maker fill, made as the cancel arrived, reaches the session this long after the answer:
    /// its `fill_response` alone (FBC-ou9g's restack: a fill of ours that reaches the session
    /// after its Stop's cancels ended, each accepted, as the comparison after them reads).
    pub fill_behind_cancel: Option<Duration>,
    /// As the `n`th `add_order` of the run, from 0, arrives, the oldest other open order of its
    /// account is filled whole as a maker, its `fill_response` and `FILLED` `order_response`
    /// the only answer, and that `add_order`'s order rests unanswered (FBC-ou9g).
    pub fill_other_on_place: Option<usize>,
    /// Whether, and where among the fill's frames, a `position_response` with the account's new
    /// position follows each fill the model makes (FBC-ou9g); none by default.
    pub position_push: Option<PositionPush>,
    /// Whether a `position_response` with the account's position follows the `ACK` of each
    /// order the model rests, as one followed each `ACK` the place stages captured on QFEX
    /// production (`fixtures/qfex/exec-recorded/`): the frame the adapter gives a place's final
    /// phase from (FBC-jdj7). On by default.
    pub position_after_ack: bool,
    /// As the `n`th `add_order` of the run, from 0, arrives, the model's touch becomes the one
    /// given and the MDS pushes it on every MDS connection open; that `add_order`'s answer, its
    /// knobs' frames with it, and every later answer on its connection follow once the probe
    /// read the push, so it reads the new touch no later than the answer (FBC-ou9g; held as
    /// [`QfexModel::gate_on_mds`] holds them, FBC-ydat).
    pub touch_on_place: Option<(usize, Touch)>,
    /// As the `n`th `add_order` of the run, from 0, arrives, the model's touch becomes the one
    /// given before that order is judged against it, as a quote moved between the probe's read
    /// of the touch and the order's arrival; the MDS then pushes it on every MDS connection open,
    /// and that `add_order`'s answer follows once the probe read the push (FBC-erp4; held as
    /// [`QfexModel::gate_on_mds`] holds it, FBC-ydat).
    pub touch_before_place: Option<(usize, Touch)>,
    /// The sign of the fee in the `fill_response` of every limit IOC the model fills
    /// (FBC-ou9g): paid by default.
    pub fee_sign: FeeSign,
    /// Which of a filled limit IOC's two frames comes first, its `fill_response` or its final
    /// `order_response` (FBC-ou9g, for FBC-tfxk), or whether its `fill_response` is withheld:
    /// its `fill_response` first by default.
    pub ioc_frame_order: IocFrameOrder,
    /// With a limit IOC the model fills whole, its final `order_response` pushed this long after
    /// its `fill_response` and not with it (FBC-ou9g, for FBC-tfxk's frame order).
    pub ioc_order_after: Option<Duration>,
    /// Every limit IOC the model fills is answered `ACK` first, before every frame of its fill
    /// (PR #277's review: an `ACK` is no final `order_response`); none by default.
    pub ioc_acked: bool,
    pub rate_limit: Option<Limited>,
    /// After the first `ACK`: an `order_response` naming an order no run placed, with
    /// [`STRAY_CID`] (decision 0151 item 13's stray order). With it, as with
    /// [`QfexModel::cid_absent_update`], the read sockets' pages wait for the end of the
    /// placing connection ([`QfexModel::knob_frames_unread`]).
    pub stray_order: bool,
    /// After the first `ACK`: an `order_response` naming that order with no client id.
    pub cid_absent_update: bool,
    /// After the first `ACK`: that order filled whole, its `fill_response` naming no client id.
    pub stray_fill: bool,
    /// After the first `ACK`: that order filled whole as a maker, its `fill_response` and its
    /// `FILLED` `order_response` naming its client id. With [`QfexModel::rest_lag`], the read
    /// sockets' pages wait from then until that connection's client writes again or its end is
    /// seen ([`QfexModel::knob_frames_unread`]).
    pub maker_fill: bool,
    /// After the first `add_order`'s answer: the server closes that connection.
    pub server_close: bool,
    /// With the first `add_order`, which it rests and leaves unanswered: the server closes that
    /// connection, so the session is still waiting for the answer as it closes.
    pub close_on_place: bool,
    /// Whether the cancel-on-disconnect arm is answered an err echoing it, which rejects it,
    /// instead of its ack.
    pub arm_err: bool,
    /// The `n`th arm of the run, from 0, answered such an err alone (FBC-77r8).
    pub arm_err_on: Option<usize>,
    /// The `n`th `add_order` of the run, from 0: what the model does to its order right after
    /// its `ACK`, in the same answer (FBC-77r8). With [`OnAck::MakerFill`], the read sockets'
    /// pages wait from then until that connection's client writes again or its end is seen
    /// ([`QfexModel::knob_frames_unread`]).
    pub on_ack: Option<(usize, OnAck)>,
    /// After each change to an account's orders or position, its next `rest_lag` read-socket
    /// pages and REST positions each answer what it was before the change.
    pub rest_lag: usize,
    /// With `Some(n)`, [`QfexModel::rest_lag`] holds back only the changes made once the run's
    /// `n`th `add_order`, from 0, arrived, so a test can lag one session's reads alone and leave
    /// the drop tests before it read as they are (FBC-ou9g); `None`, every change.
    pub rest_lag_from: Option<usize>,
    /// `(n, lag)`: after the `n`th drop of an armed connection of the run, from 0, cancels an
    /// account's orders on its cancel-on-disconnect, the account's next `lag` read-socket pages
    /// and REST positions each answer what it was before the drop, as QFEX cancels on a drop
    /// only once it learns of it, which a read made at once can precede (FBC-su9i).
    pub drop_lag: Option<(usize, usize)>,
    /// The `GET /user/positions` reads after the first `add_order`, from 0, answered HTTP 500.
    pub rest_fails: Vec<usize>,
    /// The first `get_user_orders` page on a read socket once an armed connection ended,
    /// answered as it says (FBC-gisx): the after-session read of the account read first.
    pub page_after_session: Option<PageFault>,
    /// The first `get_user_orders` page on a read socket once the trade connection the run's
    /// first limit IOC arrived on ended ([`QfexModel::first_ioc_on`]), answered as it says: the
    /// read of the account after a session that sent a flatten IOC (FBC-gisx's restack).
    pub page_after_ioc_end: Option<PageFault>,
    /// Once an armed connection dropped abruptly, the first `GET /user/positions` after a
    /// `GET /user/historic-orders` answered HTTP 500 (FBC-gisx): the read of the account after
    /// drop session two, which follows the reads of X's and Y's trades and historic orders after
    /// the drop, however many reads the wait after the drop made.
    pub rest_fails_after_drop_reads: bool,
    /// The first `GET /user/positions` after the run's first `GET /user/historic-orders`
    /// answered HTTP 500 (PR #278's review): the first account's read before drop session two,
    /// which follows the reads of X's trades and historic orders after drop session one, however
    /// many reads the comparison after X's place made.
    pub rest_fails_after_historic: bool,
    /// Once an armed connection dropped abruptly, the first authentication naming a subaccount
    /// after a `GET /user/historic-orders` left unanswered (FBC-8mwz): the subaccount's read after
    /// the primary account's drop session two, which follows the reads of X's and Y's trades and
    /// historic orders after the drop on the primary account, waits out `--read-wait-ms` and
    /// fails. Every later authentication is answered.
    pub silent_sub_after_drop_reads: bool,
    /// Once an armed connection dropped abruptly and a `GET /user/historic-orders` came, every
    /// subaccount's `GET /user/positions` counts one open order on [`SYMBOL`] that no page lists,
    /// as a stop order would (FBC-8mwz): the subaccount's read after the primary account's drop
    /// session two, which follows the reads of X's and Y's trades and historic orders after the
    /// drop on the primary account, shows an order resting.
    pub stop_order_after_drop_reads: bool,
    /// Which read is answered without end (FBC-8o7a): each page it asks for full, its rows made
    /// up from the page's own offset and limit, so no two pages are alike and none is short, as
    /// a venue answering new rows for ever would.
    pub endless: Option<Endless>,
    /// How many trades of orders no run placed, earlier than the run, every `get_user_trades`
    /// page of every account lists after the account's own fills, whatever its `start_ts` says,
    /// each with its own `trade_id` and, as QFEX production's rows on FBC-9sk2's first
    /// place-stage run, no `timestamp` and no `client_order_id`; with any, every page leaves its
    /// `start_ts` unread (FBC-qc6y).
    pub earlier_trades: usize,
    /// With [`QfexModel::earlier_trades`], the last of them carries no `trade_id`.
    pub earlier_unnumbered: bool,
    /// Trades of orders no run placed (FBC-cz6w; decision 0164 item 11), each order id with its
    /// trade ids in the order the pages list them, on every account: listed on every
    /// `get_user_trades` page after the account's own fills and [`QfexModel::earlier_trades`],
    /// and answered by order id as QFEX's get_user_trades page documents its `order_id` filter
    /// ([`QfexModel::trades_by_order`]). Each row names its order and trade, [`HISTORY_PRICE`]
    /// and [`HISTORY_SIZE`], and, as QFEX production's rows, no `timestamp` and no
    /// `client_order_id`.
    pub history: Vec<(String, Vec<String>)>,
    /// A page asked by order id answered with every row of [`QfexModel::history`], whatever
    /// order it names, paged by its offset: a venue ignoring `order_id`.
    pub by_order_ignores_id: bool,
    /// A page asked by order id answered from offset 0, whatever offset it names: a venue
    /// ignoring the offset.
    pub by_order_ignores_offset: bool,
    /// A page asked by an order id [`QfexModel::history`] does not hold answered with every row
    /// of it, paged by its offset, in place of an empty page.
    pub never_placed_rows: bool,
    /// Each page asked by order id answered in the `user_trades` envelope beside a whole
    /// `count`, as the get_user_trades page documents it, in place of the AsyncAPI's
    /// `user_trades_response` with none.
    pub documented_envelope: bool,
    /// The `n`th page asked by order id of the run, from 0, answered an `InvalidParameter` err
    /// (a code the errors page documents) echoing it.
    pub by_order_err: Option<usize>,
    /// The `n`th page asked by order id of the run, from 0, held unanswered until the test
    /// releases it.
    pub hold_by_order: Option<usize>,
    /// Each page asked by order id answered without that order's last row, as a venue whose
    /// filtered read misses a trade its whole history lists would.
    pub by_order_omits_last: bool,
    /// Once a page is asked by order id, every account's positions answer [`LONG`].
    pub long_after_by_order: bool,
    /// Every trade-socket authentication from the `n`th of the run on, from 0, answered a
    /// failure.
    pub auth_fails_from: Option<usize>,
    /// Called once, as the first page asked by order id is answered: a test's own step taken
    /// then, such as filling the run's shared limiter.
    pub on_by_order: Option<Arc<dyn Fn() + Send + Sync>>,
    /// How many ended orders no run placed, a day older than the model, `GET /user/historic-orders`
    /// lists on every account after the account's own (FBC-qc6y).
    pub earlier_historic: usize,
    /// The run's first `GET /user/historic-orders` answered HTTP 400, [`PROBLEM_WITH_IDS`].
    pub historic_problem: bool,
    /// How the probe's read of an account's trades before a session is answered, when not as
    /// every other page is (FBC-qc6y).
    pub before_trades: Option<BeforeTrades>,
    /// The first `cancel_order`'s answer is pushed this long after it, instead of at once.
    pub cancel_delay: Option<Duration>,
    /// Once an armed connection ended, its account's positions show a position on [`SYMBOL`]
    /// that no order or fill of the model made, as a hand trade would.
    pub position_after_close: bool,
    /// From the first `add_order` on, its account's positions show that position too.
    pub position_on_place: bool,
    /// Once an armed connection ended, its account also holds an open order no run placed, under
    /// [`STRAY_CID`], which its pages list and no frame names, as another trader's would.
    pub foreign_after_close: bool,
    /// With the first `add_order`, its account also holds an open order it did not place, under
    /// [`STRAY_CID`], which its pages list and no frame names, as another trader's would.
    pub foreign_order: bool,
    /// With the `n`th `add_order` of the run, from 0, its account also holds such an order
    /// (FBC-77r8's review: `n` 1, beside Y, so the read before the drop lists it).
    pub foreign_order_on: Option<usize>,
    /// With the `n`th `add_order` of the run, from 0, its account's positions show a position on
    /// [`SYMBOL`] that no order or fill of the model made, and no frame says so (FBC-77r8's
    /// review: `n` 1, beside Y, so the read before the drop shows it).
    pub position_on_place_on: Option<usize>,
    /// As an armed connection's drop is settled, after its cancel-on-disconnect, its account
    /// holds such an order, so the reads after the drop list it (FBC-77r8's review).
    pub foreign_on_drop: bool,
    /// Once an armed connection ended, its account's read sockets' pages list one TWAP
    /// (FBC-77r8's review).
    pub twap_after_close: bool,
    /// Once an armed connection ended, the read sockets' pages of every account but its own
    /// list one TWAP (FBC-gisx's restack: what another account's read shows beside the session's
    /// own account not read).
    pub twap_elsewhere_after_close: bool,
    /// What the first `GET /user/historic-orders` after an armed connection's drop changes on
    /// its account, once answered ([`AfterHistoric`]; FBC-77r8's review).
    pub after_drop_historic: Option<AfterHistoric>,
    /// The accounts whose read sockets' pages list a TWAP.
    pub(super) twaps: Vec<Option<String>>,
    /// The account whose armed connection's end made every other account list a TWAP
    /// ([`QfexModel::twap_elsewhere_after_close`]).
    pub(super) twap_beside: Option<Option<String>>,
    /// Whether the trade connection the run's first limit IOC arrived on ended
    /// ([`QfexModel::page_after_ioc_end`]).
    pub(super) ioc_conn_ended: bool,
    /// As it reads the first `add_order`, before answering it, the model holds this limiter's
    /// every frame budget for the time given, as a provider refusal echoing nothing would: the
    /// run's shared limiter, under the run's provider user.
    pub hold_on_place: Option<(fbc_runtime::RateLimiter, Duration)>,
    /// As it reads the run's first `cancel_order`, before answering it, the model holds this
    /// limiter's every frame budget for the time given, as [`QfexModel::hold_on_place`] does:
    /// the cancel is still answered, so only what the probe sends after it is held.
    pub hold_on_cancel: Option<(fbc_runtime::RateLimiter, Duration)>,
    /// What the model changes on an account, each in turn, once the trade connection the run's
    /// first post-only through the touch arrived on ended, after its cancel-on-disconnect, so
    /// only the reads after the crossing session see it ([`AfterHistoric`]; FBC-su9i, carrying
    /// FBC-77r8's review).
    pub after_cross_end: Vec<AfterHistoric>,
    /// What the model changes on an account, each in turn, once the trade connection the run's
    /// first limit IOC arrived on ended, after its cancel-on-disconnect, so only the reads after
    /// that session see it ([`AfterHistoric`]; FBC-ou9g, carrying FBC-77r8's review to the
    /// taker IOC session).
    pub after_take_end: Vec<AfterHistoric>,
    /// `(n, ok)`: once the `n`th drop of an armed connection of the run, from 0, is seen, its
    /// account's `GET /user/positions` answers its next `ok` reads, then HTTP 500 to every one
    /// after them, as a read that fails with no provider rate refusal (FBC-su9i's review: a
    /// later round of the reads after a crossing session's drop that cannot read the account).
    pub rest_fails_after_drop: Option<(usize, usize)>,
    /// With the `n`th `add_order` of the run, from 0, its account's `GET /user/positions`
    /// counts one more open order on [`SYMBOL`] than its pages list, as a stop order would, and
    /// no frame says so (FBC-su9i's review: an order REST alone counts after a crossing session).
    pub stop_order_on: Option<usize>,
    /// Whether every authentication is answered a failure.
    pub auth_fails: bool,
    /// The `n`th trade-socket authentication after the first `add_order`, from 0, a session's
    /// included (as [`Limited::ReadAuth`] counts), left unanswered, so its read waits on it for
    /// `--read-wait-ms`, as a test pressing Ctrl-C during that read needs.
    pub silent_auth: Option<usize>,
    /// Whether every `get_user_orders` page is answered from offset 0, whatever its offset, as
    /// a venue that ignored it would.
    pub stuck_pages: bool,
    /// The first `add_order` answered an `order_response` `CANCELLED` naming its client id, the
    /// order never resting, as QFEX ends a post-only order that would cross.
    pub cancel_place: bool,
    /// The `n`th `add_order` of the run, from 0, answered as [`QfexModel::cancel_place`] answers
    /// the first: an `order_response` `CANCELLED` naming its client id, with no `ACK` (PR #284's
    /// review: a stage-three order ended with no `ACK` of its own).
    pub cancel_place_on: Option<usize>,
    /// After the first `ACK`: that order cancelled by QFEX itself, its `order_response`
    /// `CANCELLED` naming its client id.
    pub venue_cancel: bool,
    /// The first `cancel_order` left unanswered, and the server closes its connection, so the
    /// session is still waiting for the answer as it ends.
    pub close_on_cancel: bool,
    /// Every `get_user_trades` page is held unanswered until the test releases it
    /// ([`Venue::release_held`]).
    pub hold_trades: bool,
    /// The first `cancel_order`'s answer, or with [`QfexModel::close_on_cancel`] the close of its
    /// connection, held until the test releases it ([`Venue::release_held`]), so a test can
    /// press Ctrl-C while the cancels wait for it (FBC-su9i's review).
    pub hold_cancel: bool,
    /// This long after the first `add_order`, an `order_response` naming an order no run placed
    /// is pushed on its connection ([`QfexModel::stray_order`]'s frame, later).
    pub stray_after: Option<Duration>,
    /// With the first `add_order`, half of that order fills as a maker, the rest left open, its
    /// `fill_response` and its `FILLED` `order_response` (`quantity_remaining` above zero, a
    /// partial fill) pushed on its connection this long after it, naming its client id; the
    /// model's positions and pages show the fill at once.
    pub part_fill_after: Option<Duration>,
    /// With the first `add_order`, that order fills whole as a maker, its `fill_response` and
    /// its `FILLED` `order_response` pushed on its connection this long after it, naming its
    /// client id; the model's positions and pages show the fill at once (FBC-ou9g).
    pub fill_after: Option<Duration>,
    /// This long after the first `add_order`, the MDS pushes the model's touch again on every
    /// MDS connection then open, stamped as it is pushed (FBC-ou9g), the paused clock held until
    /// the probe read it ([`QfexModel::touch_later`], FBC-ydat).
    pub touch_after: Option<Duration>,
    /// With the first `add_order`, the server closes that connection this long after it.
    pub close_after: Option<Duration>,
    /// As the first `get_user_trades` page is asked, the run's first order fills whole as a
    /// maker, no frame telling any socket: a fill after the reads that showed its account flat.
    pub fill_on_trades: bool,
    /// As the `n`th `get_user_trades` page of the run is asked, from 0, the run's first order
    /// fills whole as a maker, no frame telling any socket: [`QfexModel::fill_on_trades`] on a
    /// later read (FBC-77r8: `n` 1, the read of X's and Y's trades after a drop session two that
    /// failed, the first being X's after drop session one).
    pub fill_on_trades_page: Option<usize>,
    /// With the first trade-socket authentication, the touch becomes this one, pushed on every
    /// MDS connection open, the authentication's answer held until the probe read the push
    /// ([`QfexModel::gate_on_mds`], FBC-ydat): a touch that moved after the preflight read it.
    pub touch_moves: Option<Touch>,
    /// Once an armed connection ended, a read socket's page lists each order with an empty
    /// `client_order_id`, its `order_id` as before: a row naming X's venue id alone.
    pub blank_cid_after_session: bool,
    /// The order a read socket's pages list an account's open orders in: oldest first by
    /// default (FBC-4plj's knob, which stage three's pager reads at a page size of 1).
    pub page_order: PageOrder,
    /// The `n`th `get_user_orders` page of the run asked at a limit of 1 on a read socket, from
    /// 0 (stage three's pager's `n`th page), lists what [`PagerStray`] names, in that answer
    /// alone: the account holds no such order, so no other read or frame shows it, as one gone
    /// before the next comparison would be (PR #284's review).
    pub stray_on_pager_page: Option<(usize, PagerStray)>,
    /// How many `get_user_orders` pages a read socket has asked for at a limit of 1, as
    /// [`Limited::PagerPage`] counts them.
    pub(super) pager_pages: usize,
    /// Whether a read socket's `get_user_trades` pages are each answered as if asked from offset
    /// 0, whatever offset they name, as a venue ignoring it would.
    pub stuck_trades: bool,
    /// Once an armed connection of an account the model placed nothing on ended, that account's
    /// `GET /user/positions` counts one open order on [`SYMBOL`] that no page lists, as a stop
    /// order would (FBC-77r8: an order resting after a drop session one that failed).
    pub stop_order_after_close: bool,
    /// At the `n`th arm of the run, from 0, the touch becomes this one, pushed on every MDS
    /// connection open, the arm's answer and every later answer on its connection held until the
    /// probe read the push ([`QfexModel::gate_on_mds`], FBC-ydat): a touch that moved before a
    /// later session's place (FBC-77r8: Y's, at drop session two's arm, `n` 1).
    pub touch_moves_at_arm: Option<(usize, Touch)>,
    /// Once an armed connection closed gracefully, as the model settles that close and before
    /// any answer after it, that connection's account's first open order fills whole as a
    /// maker, no frame telling any socket: a fill after the close and before the read after it.
    /// With [`QfexModel::part_fill_after_close`], half of it fills instead, and with
    /// [`QfexModel::cod_on_close`] the close then cancels the rest.
    pub fill_after_close: bool,
    pub part_fill_after_close: bool,
    /// Whether every read socket's `get_user_trades` page is answered an `InvalidRequest` err
    /// echoing it, which is no rate refusal: X's trades are not read.
    pub trades_err: bool,
    /// The `n`th `get_user_trades` page of the run, from 0, as [`QfexModel::fill_on_trades_page`]
    /// counts them, answered an `InvalidRequest` err echoing it, which is no rate refusal
    /// (FBC-4plj: the taker IOC's trades read after its session, its read not made).
    pub trades_err_page: Option<usize>,
    /// The `n`th `get_user_trades` page of the run, from 0, counted so, held unanswered until
    /// the test releases it ([`Venue::release_held`]), its hold logged `trades page held`
    /// (FBC-4plj: the owner's Ctrl-C during the taker IOC's trades read).
    pub hold_trades_page: Option<usize>,
    /// As the `n`th `get_user_trades` page of the run is asked, from 0, counted so, two trades
    /// on its account of an order the model never had, one each way, so its position does not
    /// move: rows naming another order, or none, as [`StrayTrade`] says, which only a trades
    /// read shows (PR #284's review: `n` 2 on one named account, the taker IOC's trades read).
    pub netting_on_trades_page: Option<(usize, StrayTrade)>,
    /// Once an armed connection closed gracefully, as the model settles that close, a trade on
    /// that connection's account of an order the model never had, the size of the account's
    /// first order, which moves its position: a trade after X's send naming another order, or
    /// none, as [`StrayTrade`] says.
    pub trade_after_close: Option<StrayTrade>,
    /// Once an armed connection closed gracefully, as the model settles that close, two trades
    /// on its account of an order the model never had, as [`QfexModel::trade_on_drop`]'s, so its
    /// position does not move: rows since X's send naming another order, or none, on an account
    /// still flat after drop session one (FBC-77r8).
    pub netting_after_close: Option<StrayTrade>,
    /// As an armed connection's drop is settled, two trades on its account of an order the model
    /// never had, one each way at the size of the account's first order, so its position does
    /// not move: rows since X's send naming another order, or none, as [`StrayTrade`] says, on
    /// an account still flat (FBC-77r8).
    pub trade_on_drop: Option<StrayTrade>,
    /// The trades whose `get_user_trades` rows carry neither `order_id` nor `client_order_id`
    /// ([`StrayTrade::Unnamed`]), by trade id.
    pub unnamed: Vec<String>,
    /// The answers [`QfexModel::hold_trades`], [`QfexModel::resync_page_held`],
    /// [`QfexModel::hold_cancel`] and [`QfexModel::hold_ioc_sell`] held: each connection and frame.
    pub(super) held: Vec<(usize, Frame)>,
    /// The connections [`QfexModel::hold_cancel`] or [`QfexModel::hold_ioc_sell`] holds a close
    /// of, closed once released.
    pub(super) held_closes: Vec<usize>,
    /// The connection each order was placed on, by its id ([`Reach::Own`]).
    pub(super) placed_on: HashMap<String, usize>,
    /// When each order was placed, in Unix seconds, by its id, which `start` reads
    /// (FBC-qc6y): an order the model made itself, with none, is listed whatever `start` says.
    pub(super) placed_at: HashMap<String, i64>,
    /// When the model was made, in Unix seconds: [`QfexModel::earlier_historic`]'s orders are a
    /// day older.
    pub(super) started: i64,
    /// The connection the first `add_order` came on.
    pub(super) first_placed_on: Option<usize>,
    /// The connection [`OnAck::MakerFill`]'s fill came on, or [`QfexModel::maker_fill`]'s with
    /// [`QfexModel::rest_lag`], and how many data frames its client had sent by then, as the
    /// stub's record shows.
    pub(super) fill_after_ack_on: Option<(usize, usize)>,
    /// The read sockets' pages [`QfexModel::knob_frames_unread`] held: each connection and
    /// frame.
    pub(super) held_pages: Vec<(usize, Frame)>,
    /// The limit IOCs that came so far ([`Limited::ReadSocketAfterIoc`]).
    pub(super) iocs: usize,
    /// [`QfexModel::fill_in_resync`]'s frames, with the connection whose next page they go
    /// before.
    pub(super) resync_fills: Option<(usize, Vec<Frame>)>,
    pub(super) lagging: HashMap<Option<String>, Stale>,
    /// The accounts [`QfexModel::position_after_close`] moved.
    pub(super) moved: Vec<Option<String>>,
    pub(super) places: usize,
    pub(super) cancels: usize,
    /// The arms answered so far ([`QfexModel::fill_at_arm`]).
    pub(super) arms: usize,
    /// The `CANCELLED` frames [`ArmCancels::Late`] holds for the next `add_order`'s answer.
    pub(super) late_cancels: Vec<Frame>,
    /// Read-socket pages and REST positions answered since the first `add_order`.
    pub(super) pages_after: usize,
    /// How many drops of an armed connection were seen, for [`QfexModel::drop_lag`].
    pub(super) drops: usize,
    pub(super) rest_after: usize,
    /// Whether a `GET /user/historic-orders` came once an armed connection dropped abruptly
    /// ([`QfexModel::rest_fails_after_drop_reads`], [`QfexModel::silent_sub_after_drop_reads`],
    /// [`QfexModel::stop_order_after_drop_reads`]).
    pub(super) historic_after_drop: bool,
    /// Whether a `GET /user/historic-orders` came ([`QfexModel::rest_fails_after_historic`]).
    pub(super) historic_asked: bool,
    /// The `GET /user/historic-orders` reads once an armed connection dropped abruptly
    /// ([`Limited::HistoricAgainAfterDrop`]).
    pub(super) historic_reads_after_drop: usize,
    /// Each order the model saw ended, by its id, with how many history reads have left it out
    /// since ([`QfexModel::historic_lag`]).
    pub(super) seen_ended: HashMap<String, usize>,
    /// When each `GET /user/historic-orders` came to [`RestRelay`], before its delay, and
    /// whether an armed connection's drop had been seen by then ([`QfexModel::historic_delay`]).
    pub(super) historic_came: Vec<(tokio::time::Instant, bool)>,
    /// Trade-socket authentications answered since the first `add_order`, a session's included
    /// ([`Limited::ReadAuth`]).
    pub(super) auths_after: usize,
    /// The `get_user_trades` pages asked so far ([`QfexModel::fill_on_trades_page`]).
    pub(super) trades_asked: usize,
    /// The `get_user_trades` pages asked by order id so far ([`QfexModel::by_order_err`],
    /// [`Limited::ByOrderPage`]).
    pub(super) by_order_asked: usize,
    /// The trade-socket authentications of the run so far ([`QfexModel::auth_fails_from`]).
    pub(super) auths_seen: usize,
    /// The post-only orders through the touch that arrived ([`QfexModel::silent_after_cross`]).
    pub(super) crossings: usize,
    /// The trade connections a post-only through the touch arrived on
    /// ([`QfexModel::after_cross_end`]).
    pub(super) crossed_on: Vec<usize>,
    /// The trade connection the run's first limit IOC arrived on
    /// ([`QfexModel::after_take_end`]).
    pub(super) first_ioc_on: Option<usize>,
    /// The account [`QfexModel::rest_fails_after_drop`] fails, once its drop was seen, and how
    /// many of its reads are still answered.
    pub(super) failing: Option<(Option<String>, usize)>,
    /// The accounts [`QfexModel::stop_order_on`] gave a stop order.
    pub(super) stop_ordered: Vec<Option<String>>,
    pub(super) next_id: u64,
    /// How the model orders what it pushes and holds (FBC-ydat): [`Venue::start`] sets it from
    /// the process's variables ([`Ordering::from_env`]); a test never sets it.
    pub(super) ordering: Ordering,
    /// The answers held back on each trade connection a gate holds ([`Deferred`]), shared with
    /// the task that releases them.
    pub(super) deferred: Arc<Mutex<Deferred>>,
    /// Each armed trade connection, by its number, with how many sessions' ends the probe had
    /// printed as its arm was answered ([`QfexModel::ends_printed`]): the next end it prints is
    /// that connection's session's (FBC-ydat, [`QfexModel::hold_for`]).
    pub(super) armed_at: HashMap<usize, usize>,
    /// How many of the model's timed pushes ([`QfexModel::later`] and
    /// [`QfexModel::touch_later`] past a wait) are done: ordered, each counted once its client
    /// read it, or once the stub's record shows the end of a connection it closed (FBC-ydat,
    /// [`Venue::timed_read`]).
    pub(super) timed_read: Arc<std::sync::atomic::AtomicUsize>,
    /// How many of those timed pushes the model has set, each at its instant on the probe's
    /// clock from the moment it set it (FBC-ydat, [`Venue::timed_set`]).
    pub(super) timed_set: Arc<std::sync::atomic::AtomicUsize>,
    /// How many trade-socket data frames the model has computed an answer to (FBC-ydat,
    /// [`Venue::answers_written`]).
    pub(super) trade_frames: usize,
    /// The frames the answer being computed sends after itself, behind a read gate
    /// ([`QfexModel::gate_reads`], FBC-ydat): the knobs' frames after a place's `ACK`
    /// ([`QfexModel::venue_cancel`], [`QfexModel::stray_fill`]) and [`PositionPush::After`]'s
    /// `position_response` after a limit IOC's fill. [`QfexModel::maker_fill`]'s go with the
    /// `ACK`: no read can agree before the session reads them, since the reads show X filled
    /// from then on ([`QfexModel::knob_frames_unread`] holds them where [`QfexModel::rest_lag`]
    /// hides the fill), and so a touch gated on the place ([`QfexModel::gate_on_mds`]) is read
    /// before the fill the flatten prices from it on.
    pub(super) trailing: Vec<Frame>,
}

impl Default for QfexModel {
    fn default() -> QfexModel {
        let flat = HashMap::from([
            (None, FLAT.to_owned()),
            (Some(SUB.to_owned()), FLAT.to_owned()),
        ]);
        QfexModel {
            listed: vec![Listed::trading()],
            positions: flat.clone(),
            stale: flat,
            lag: 0,
            reads: HashMap::new(),
            reads_silent: false,
            refdata: None,
            touch: Touch::fresh(),
            mds_err: false,
            mds_silent: false,
            mds_pings: None,
            hold_page: false,
            log: Vec::new(),
            printed: Printed::default(),
            views: None,
            pusher: None,
            mds_pusher: None,
            conns: HashMap::new(),
            orders: Vec::new(),
            fills: Vec::new(),
            overlapped: false,
            cod_on_close: false,
            cod_on_drop: true,
            cod_reach: Reach::Account,
            arm_cancels_open: ArmCancels::No,
            ack_delay: None,
            ack_delay_on: 0,
            fill_at_arm: None,
            fill_in_resync: None,
            resync_page_held: false,
            fill_on_drop: false,
            historic_omits_last: false,
            historic_fails: false,
            historic_lag: None,
            historic_delay: None,
            ack_echo: Echo::Exact,
            alo_cross: Some(AloCross::Cancelled),
            alo_rests_and_is_hit: false,
            cancel_misses: false,
            cancel_misses_from: None,
            cancel_lies: false,
            silent_after_cross: None,
            ioc: IocAnswer::Full,
            ioc_sells: None,
            hold_ioc_sell: false,
            rate_with_ioc_sell: false,
            fill_on_cancel: false,
            fill_on_cancel_after: None,
            fill_behind_cancel: None,
            fill_other_on_place: None,
            position_push: None,
            position_after_ack: true,
            touch_on_place: None,
            touch_before_place: None,
            fee_sign: FeeSign::Paid,
            ioc_frame_order: IocFrameOrder::FillFirst,
            ioc_order_after: None,
            ioc_acked: false,
            rate_limit: None,
            stray_order: false,
            cid_absent_update: false,
            stray_fill: false,
            maker_fill: false,
            server_close: false,
            close_on_place: false,
            arm_err: false,
            arm_err_on: None,
            on_ack: None,
            rest_lag: 0,
            rest_lag_from: None,
            drop_lag: None,
            drops: 0,
            rest_fails: Vec::new(),
            page_after_session: None,
            page_after_ioc_end: None,
            rest_fails_after_drop_reads: false,
            rest_fails_after_historic: false,
            silent_sub_after_drop_reads: false,
            stop_order_after_drop_reads: false,
            endless: None,
            earlier_trades: 0,
            earlier_unnumbered: false,
            history: Vec::new(),
            by_order_ignores_id: false,
            by_order_ignores_offset: false,
            never_placed_rows: false,
            documented_envelope: false,
            by_order_err: None,
            hold_by_order: None,
            by_order_omits_last: false,
            long_after_by_order: false,
            auth_fails_from: None,
            on_by_order: None,
            earlier_historic: 0,
            historic_problem: false,
            before_trades: None,
            historic_after_drop: false,
            historic_asked: false,
            historic_reads_after_drop: 0,
            seen_ended: HashMap::new(),
            historic_came: Vec::new(),
            cancel_delay: None,
            position_after_close: false,
            position_on_place: false,
            foreign_after_close: false,
            foreign_order_on: None,
            position_on_place_on: None,
            foreign_on_drop: false,
            twap_after_close: false,
            twap_elsewhere_after_close: false,
            after_drop_historic: None,
            twaps: Vec::new(),
            twap_beside: None,
            ioc_conn_ended: false,
            foreign_order: false,
            hold_on_place: None,
            hold_on_cancel: None,
            after_cross_end: Vec::new(),
            after_take_end: Vec::new(),
            rest_fails_after_drop: None,
            stop_order_on: None,
            failing: None,
            stop_ordered: Vec::new(),
            auth_fails: false,
            silent_auth: None,
            stuck_pages: false,
            cancel_place: false,
            cancel_place_on: None,
            venue_cancel: false,
            close_on_cancel: false,
            hold_trades: false,
            hold_cancel: false,
            stray_after: None,
            part_fill_after: None,
            fill_after: None,
            touch_after: None,
            close_after: None,
            fill_on_trades: false,
            fill_on_trades_page: None,
            touch_moves: None,
            blank_cid_after_session: false,
            page_order: PageOrder::OldestFirst,
            stray_on_pager_page: None,
            pager_pages: 0,
            stuck_trades: false,
            stop_order_after_close: false,
            touch_moves_at_arm: None,
            fill_after_close: false,
            part_fill_after_close: false,
            trades_err: false,
            trades_err_page: None,
            netting_on_trades_page: None,
            hold_trades_page: None,
            trade_after_close: None,
            netting_after_close: None,
            trade_on_drop: None,
            unnamed: Vec::new(),
            held: Vec::new(),
            held_closes: Vec::new(),
            placed_on: HashMap::new(),
            placed_at: HashMap::new(),
            started: now_secs(),
            first_placed_on: None,
            fill_after_ack_on: None,
            held_pages: Vec::new(),
            iocs: 0,
            resync_fills: None,
            lagging: HashMap::new(),
            moved: Vec::new(),
            places: 0,
            cancels: 0,
            arms: 0,
            late_cancels: Vec::new(),
            pages_after: 0,
            rest_after: 0,
            auths_after: 0,
            trades_asked: 0,
            by_order_asked: 0,
            auths_seen: 0,
            crossings: 0,
            crossed_on: Vec::new(),
            first_ioc_on: None,
            next_id: 0,
            ordering: Ordering::default(),
            deferred: Arc::default(),
            armed_at: HashMap::new(),
            timed_read: Arc::default(),
            timed_set: Arc::default(),
            trade_frames: 0,
            trailing: Vec::new(),
        }
    }
}

impl QfexModel {
    /// Logs `what`, stamped with whether `CAPS` was printed by then and how many sessions' ends
    /// were.
    fn event(&mut self, what: String, alone: Option<bool>) {
        let caps_printed = self.printed.text().contains("CAPS ");
        let ends = self.ends_printed();
        self.log.push(Event {
            what,
            caps_printed,
            alone,
            ends,
        });
    }

    /// The answer to a REST request.
    pub fn rest(&mut self, req: &HttpRequest) -> HttpReply {
        self.settle();
        let account = req.header("x-qfex-requested-account-id").map(str::to_owned);
        let shown = account
            .as_deref()
            .map_or(String::new(), |a| format!(" {a}"));
        self.event(format!("GET {}{shown}", req.path), None);
        if req.path == "/user/historic-orders" && self.dropped() {
            self.historic_after_drop = true;
            self.historic_reads_after_drop += 1;
        }
        self.historic_asked |= req.path == "/user/historic-orders";
        match req.path.as_str() {
            "/refdata" if self.refdata.is_some() => {
                let (status, body) = self.refdata.expect("set");
                HttpReply {
                    status,
                    body: body.as_bytes().to_vec(),
                }
            }
            "/refdata" => {
                let data: Vec<Value> = self.listed.iter().map(Listed::entry).collect();
                ok(&serde_json::json!({"type": "refdata", "data": data}).to_string())
            }
            "/user/positions" => {
                let after = self.places > 0;
                let n = self.rest_after;
                self.rest_after += usize::from(after);
                if after && self.rate_limit == Some(Limited::Rest(n)) {
                    return status(429, r#"{"error":"Too Many Requests"}"#);
                }
                if !after && self.rate_limit == Some(Limited::RestBefore) {
                    self.rate_limit = None;
                    return status(429, r#"{"error":"Too Many Requests"}"#);
                }
                if self.rate_limit == Some(Limited::RestAfterSession) && self.session_ended() {
                    self.rate_limit = None;
                    return status(429, r#"{"error":"Too Many Requests"}"#);
                }
                if self.rate_limit == Some(Limited::RestAfterDrop) && self.dropped() {
                    self.rate_limit = None;
                    return status(429, r#"{"error":"Too Many Requests"}"#);
                }
                if after && self.rest_fails.contains(&n) {
                    return status(500, r#"{"error":"synthetic failure"}"#);
                }
                if let Some(failing) = self.failing.as_mut().filter(|f| f.0 == account) {
                    if failing.1 == 0 {
                        return status(500, r#"{"error":"synthetic failure"}"#);
                    }
                    failing.1 -= 1;
                }
                if self.rest_fails_after_drop_reads && self.historic_after_drop {
                    self.rest_fails_after_drop_reads = false;
                    return status(500, r#"{"error":"synthetic failure"}"#);
                }
                if self.rest_fails_after_historic && self.historic_asked {
                    self.rest_fails_after_historic = false;
                    return status(500, r#"{"error":"synthetic failure"}"#);
                }
                let sub = account.is_some();
                if sub && self.stop_order_after_drop_reads && self.historic_after_drop {
                    return ok(&serde_json::json!({"balance": {}, "positions": [
                        {"symbol": SYMBOL, "position": 0, "open_orders": 1}
                    ]})
                    .to_string());
                }
                ok(&self.positions_of(account))
            }
            "/user/subaccounts" => listing_refused(),
            _ if query_number(req, "offset").unwrap_or(0) >= 1000 => status(400, PAST_LATEST),
            _ if self.endless == Some(Endless::Historic) => ok(&endless_historic(req)),
            _ if std::mem::take(&mut self.historic_problem) => status(400, PROBLEM_WITH_IDS),
            _ if std::mem::take(&mut self.historic_fails) => {
                status(500, r#"{"error":"synthetic failure"}"#)
            }
            _ if self.rate_limit == Some(Limited::HistoricAfterDrop) && self.dropped() => {
                self.rate_limit = None;
                status(429, r#"{"error":"Too Many Requests"}"#)
            }
            _ if self.rate_limit == Some(Limited::HistoricAgainAfterDrop)
                && self.historic_reads_after_drop == 2 =>
            {
                self.rate_limit = None;
                status(429, r#"{"error":"Too Many Requests"}"#)
            }
            _ => {
                let body = self.historic(account.clone(), req);
                let dropped = self.dropped();
                if let Some(change) = self.after_drop_historic.take_if(|_| dropped) {
                    self.after_historic(account, change);
                }
                ok(&body)
            }
        }
    }

    /// Makes `change` on `account` ([`QfexModel::after_drop_historic`]).
    fn after_historic(&mut self, account: Option<String>, change: AfterHistoric) {
        match change {
            AfterHistoric::Position => {
                self.before_change(&account);
                if !self.moved.contains(&account) {
                    self.moved.push(account);
                }
            }
            AfterHistoric::Foreign => {
                self.foreign_beside(&account, "33333333-3333-4333-8333-333333333333");
            }
            AfterHistoric::Twap => self.twaps.push(account),
        }
    }

    /// Rests an open order no run placed on `account`, under [`STRAY_CID`] and the venue id
    /// `id`, shaped as the account's first order: none when the account has none, or when `id`
    /// is held already.
    fn foreign_beside(&mut self, account: &Option<String>, id: &str) {
        let first = self.orders.iter().find(|o| o.account == *account).cloned();
        let foreign = first.map(|first| Order {
            id: id.to_owned(),
            cid: STRAY_CID.to_owned(),
            filled: Decimal::ZERO,
            state: State::Open,
            ..first
        });
        let new = |f: &Order| self.orders.iter().all(|o| o.id != f.id);
        let foreign = foreign.filter(new);
        if foreign.is_some() {
            self.before_change(account);
        }
        self.orders.extend(foreign);
    }

    /// `account`'s ended orders, as `GET /user/historic-orders` lists them for `req`: those at or
    /// after its `start`, then [`QfexModel::earlier_historic`]'s when it is no later than they
    /// are, the latest 1000 alone, whole whatever its `limit` and `offset` say below offset 1000,
    /// as a venue paging no further would answer (the history reads' repeated-page tests rest on
    /// it).
    fn historic(&mut self, account: Option<String>, req: &HttpRequest) -> String {
        let start = query_value(req, "start").map_or(i64::MIN, start_secs);
        // The last order an add_order placed, whatever order the model made itself after it, so
        // a read again after such an order still leaves it out (FBC-wwoo).
        let placed = |o: &&Order| self.placed_on.contains_key(&o.id);
        let last = (self.orders.iter().rev().find(placed)).filter(|_| self.historic_omits_last);
        let shown = |o: &&Order| last.is_none_or(|last| last.id != o.id);
        let since = |o: &&Order| self.placed_at.get(&o.id).is_none_or(|at| *at >= start);
        // QFEX's history lagging its cancels (FBC-wwoo): an order fewer reads than the lag have
        // left out since its end is left out of this one too, which counts it (FBC-ydat).
        let lagged = |o: &&Order| match (self.historic_lag, self.seen_ended.get(&o.id)) {
            (Some(lag), Some(left)) => *left < lag,
            _ => false,
        };
        let ended = (self.orders.iter()).filter(|o| o.account == account && o.state != State::Open);
        let ended: Vec<&Order> = ended.filter(shown).filter(since).collect();
        let left: Vec<String> = (ended.iter())
            .filter(|o| lagged(o))
            .map(|o| o.id.clone())
            .collect();
        let ended = ended.into_iter().filter(|o| !lagged(o));
        let earlier = (self.started - 86_400 >= start).then_some(self.earlier_historic);
        let earlier = (0..earlier.unwrap_or(0)).map(|n| {
            serde_json::json!({
                "order_id": format!("55555555-5555-4555-8555-{n:012x}"),
                "client_order_id": format!("earlier-{n}"), "terminal_status": "CANCELLED",
                "symbol": SYMBOL, "side": "BUY", "type": "LIMIT", "time_in_force": "GTC",
                "quantity": 1, "price": "100.00", "filled_qty": 0
            })
        });
        let data: Vec<Value> = ended
            .map(|o| {
                let terminal = match o.state {
                    State::Filled => "FILLED",
                    _ => "CANCELLED",
                };
                serde_json::json!({
                    "order_id": o.id, "client_order_id": o.cid, "terminal_status": terminal,
                    "symbol": SYMBOL, "side": o.side, "type": o.kind, "time_in_force": o.tif,
                    "quantity": number(o.quantity), "price": o.price, "filled_qty": number(o.filled)
                })
            })
            .chain(earlier)
            .take(1000)
            .collect();
        for id in left {
            *self.seen_ended.entry(id).or_default() += 1;
        }
        match data.is_empty() {
            true => NO_HISTORIC.to_owned(),
            false => serde_json::json!({"count": data.len(), "data": data}).to_string(),
        }
    }

    /// `account`'s positions: its stale body for its first [`QfexModel::lag`] reads, then, while
    /// [`QfexModel::rest_lag`] holds them back, what they were before its last change, then its
    /// current ones ([`QfexModel::current`]).
    pub fn positions_of(&mut self, account: Option<String>) -> String {
        let read = self.reads.entry(account.clone()).or_default();
        *read += 1;
        if *read <= self.lag {
            return self.stale[&account].clone();
        }
        if let Some(stale) = self.stale_of(&account, |s| &mut s.rest) {
            return stale.positions;
        }
        let ended = (self.conns.values()).any(|c| c.armed && c.settled && c.account == account);
        let placed = self.orders.iter().any(|o| o.account == account);
        if self.stop_order_after_close && ended && !placed {
            return serde_json::json!({"balance": {}, "positions": [
                {"symbol": SYMBOL, "position": 0, "open_orders": 1}
            ]})
            .to_string();
        }
        self.current(&account)
    }

    /// `account`'s positions now: what its orders and fills make them once the model touched
    /// it, its body in [`QfexModel::positions`] otherwise.
    pub fn current(&self, account: &Option<String>) -> String {
        let touched = self.orders.iter().any(|o| o.account == *account);
        let moved = self.moved.contains(account);
        if !touched && !moved {
            return self.positions[account].clone();
        }
        let position = self.position(account);
        let stop = usize::from(self.stop_ordered.contains(account));
        let open = self.open_of(account).len() + stop;
        serde_json::json!({"balance": {}, "positions": [
            {"symbol": SYMBOL, "position": number(position), "open_orders": open}
        ]})
        .to_string()
    }

    /// `account`'s position on [`SYMBOL`] as its fills make it, a hand trade
    /// ([`QfexModel::position_after_close`]) included.
    fn position(&self, account: &Option<String>) -> Decimal {
        let filled: Decimal = (self.fills.iter())
            .filter(|f| f.account == *account)
            .map(|f| match f.order.side.as_str() {
                "SELL" => -f.quantity,
                _ => f.quantity,
            })
            .sum();
        let moved = self.moved.contains(account);
        filled + if moved { Decimal::ONE } else { Decimal::ZERO }
    }

    /// The frames of one fill on `account`: `fill` and `order`, the fill's `fill_response` and
    /// its `order_response`, with a `position_response` showing the account's position after
    /// it before or after them, as [`QfexModel::position_push`] says.
    fn filled_frames(&self, account: &Option<String>, fill: Frame, order: Frame) -> Vec<Frame> {
        let position = || self.position_frame(account);
        match self.position_push {
            None => vec![fill, order],
            Some(PositionPush::Before) => vec![position(), fill, order],
            Some(PositionPush::After) => vec![fill, order, position()],
        }
    }

    /// A `position_response` showing `account`'s position on the model's symbol as it stands.
    fn position_frame(&self, account: &Option<String>) -> Frame {
        let frame = serde_json::json!({"position_response": {
            "id": "66666666-6666-4666-8666-666666666666", "symbol": SYMBOL,
            "position": number(self.position(account)), "margin_alloc": 0.0,
            "realised_pnl": 0.0, "unrealised_pnl": 0.0, "net_funding": 0.0,
            "open_orders": self.open_of(account).len(), "average_price": 100.0
        }});
        Frame::text(frame.to_string())
    }

    /// `account`'s open orders, oldest first.
    fn open_of(&self, account: &Option<String>) -> Vec<Order> {
        let open = (self.orders.iter()).filter(|o| o.account == *account && o.state == State::Open);
        open.cloned().collect()
    }

    /// What `account`'s reads still answer from before its last change, one read of the kind
    /// `left` counts spent; `None` once none is left.
    fn stale_of(
        &mut self,
        account: &Option<String>,
        left: impl Fn(&mut Stale) -> &mut usize,
    ) -> Option<Stale> {
        let stale = self.lagging.get_mut(account)?;
        let n = left(stale);
        if *n == 0 {
            return None;
        }
        *n -= 1;
        Some(stale.clone())
    }

    /// Keeps what `account`'s reads answer now, for its next [`QfexModel::rest_lag`] reads of
    /// each kind, as a change to it is made.
    fn before_change(&mut self, account: &Option<String>) {
        if self.rest_lag == 0 || self.rest_lag_from.is_some_and(|n| self.places <= n) {
            return;
        }
        let stale = Stale {
            orders: self.open_of(account),
            positions: self.current(account),
            pages: self.rest_lag,
            rest: self.rest_lag,
        };
        self.lagging.insert(account.clone(), stale);
    }

    /// The answer to frame `frame` on trade socket `conn`, computed as it arrives
    /// ([`QfexModel::answer_trade`]); while a gate holds `conn` ([`Deferred`], FBC-ydat), held
    /// behind that connection's earlier answers and sent when the gate releases them, so the
    /// stub sends nothing for it now.
    ///
    /// While a read gate is open ([`QfexModel::gate_reads`]), a connection that is not a
    /// session's is held so too, its answers sent once the gate closes. With frames the answer
    /// sends after itself ([`QfexModel::trailing`]) it opens a read gate, but in a model the test
    /// drives by hand, with no stub, which answers with them at once.
    pub fn trade(&mut self, conn: usize, frame: &Frame) -> Responded {
        self.trade_frames += 1;
        let mut answer = self.answer_trade(conn, frame)?;
        let trailing = std::mem::take(&mut self.trailing);
        if !trailing.is_empty() && self.pusher.is_some() {
            return Ok(self.gate_reads(conn, answer, trailing));
        }
        answer.extend(trailing);
        let session = self.conns.get(&conn).is_some_and(|c| c.session);
        let mut deferred = self.deferred.lock().unwrap();
        if !session {
            deferred.gate_read(conn);
        }
        Ok(deferred.hold_back(conn, answer))
    }

    /// Answers on `conn` with `answer`, then `trailing` after it, as [`Ordering`] says (FBC-ydat).
    /// Ordered, a read gate opens: until the client's pong to a barrier after `trailing` says
    /// the session read them, every answer on a connection that is not a session's (a read
    /// socket's: a comparison's, an account read's, a pager's) waits ([`Deferred::gate_read`]),
    /// and so does every REST request ([`QfexModel::rest_held`]), the paused clock held meanwhile
    /// ([`Inhibit`]); `answer` goes at once, through the gate's task, and `trailing` after the
    /// lateness if one is set. So a read after `answer` shows what `trailing` did only once the
    /// session has read it. Unordered, `trailing` goes after the lateness with nothing held, so a
    /// read can show what it did first.
    fn gate_reads(&mut self, conn: usize, answer: Vec<Frame>, trailing: Vec<Frame>) -> Vec<Frame> {
        let trade = self.pusher.clone().expect("the stub is up");
        let ordering = self.ordering;
        if !ordering.ordered {
            push_ordered(trade, ordering, vec![conn], trailing, false);
            return self.deferred.lock().unwrap().hold_back(conn, answer);
        }
        let deferred = Arc::clone(&self.deferred);
        {
            let mut held = deferred.lock().unwrap();
            held.hold(conn);
            held.hold_back(conn, answer);
            held.reads_gated += 1;
        }
        let release = Release::inhibiting();
        tokio::spawn(async move {
            let _release = release;
            Deferred::release(&deferred, &trade, conn).await;
            pushed(&trade, ordering, &[conn], trailing, false).await;
            Deferred::open_reads(&deferred, &trade).await;
        });
        Vec::new()
    }

    /// The answer to frame `frame` on trade socket `conn`: its authentication, a subscription,
    /// the arm, a place, a cancel and the two pages; anything else refused.
    fn answer_trade(&mut self, conn: usize, frame: &Frame) -> Responded {
        self.settle();
        let v = parsed(frame)?;
        let kind = kind_of(&v);
        let alone = (kind == "auth").then(|| self.alone(conn));
        // The probe's read of an account's trades before a session asks from start_ts 0
        // (FBC-qc6y): logged apart, so no count of the run's pages counts it.
        let before = kind == "get_user_trades" && v["params"]["start_ts"] == 0;
        // A page asked by order id (decision 0164 item 5, FBC-cz6w) names no start_ts.
        let by_order = kind == "get_user_trades" && v["params"].get("order_id").is_some();
        let logged = match (before, by_order) {
            (true, _) => "trades before",
            (false, true) => "trades by order",
            (false, false) => kind.as_str(),
        };
        self.event(format!("trade {conn} {logged}"), alone);
        let Frame::Text(text) = frame else {
            unreachable!("parsed")
        };
        match kind.as_str() {
            "auth" => {
                let account = v["params"]["account_id"].as_str().map(str::to_owned);
                self.conns.entry(conn).or_default().account = account;
                self.auths_seen += 1;
                if self.auth_fails_from.is_some_and(|n| self.auths_seen > n) {
                    return Ok(vec![Frame::text(r#"{"type":"auth","result":"failure"}"#)]);
                }
                let n = self.auths_after;
                self.auths_after += usize::from(self.places > 0);
                if self.places > 0 && self.silent_auth == Some(n) {
                    return Ok(Vec::new());
                }
                let crossed = self.silent_after_cross.is_some_and(|n| self.crossings > n);
                if crossed && v["params"]["account_id"].as_str().is_none() {
                    return Ok(Vec::new());
                }
                let sub = v["params"]["account_id"].as_str().is_some();
                if sub && self.historic_after_drop && self.silent_sub_after_drop_reads {
                    self.silent_sub_after_drop_reads = false;
                    return Ok(Vec::new());
                }
                if self.places > 0 && self.rate_limit == Some(Limited::ReadAuth(n)) {
                    let err = r#"{"type":"Err","error_code":"RateLimited","message":"Rate limit exceeded, retry after 3 seconds"}"#;
                    return Ok(vec![Frame::text(err)]);
                }
                if self.places > 0 && self.rate_limit == Some(Limited::ReadAuthEcho(n)) {
                    return Ok(vec![Frame::text(limited(text, 3))]);
                }
                if self.iocs > 0 && self.rate_limit == Some(Limited::ReadAuthEchoAfterIoc) {
                    self.rate_limit = None;
                    return Ok(vec![Frame::text(limited(text, 3))]);
                }
                if let Some(touch) = self.touch_moves.take() {
                    self.move_touch(conn, touch);
                }
                match (self.reads_silent, self.auth_fails) {
                    (true, _) => Ok(Vec::new()),
                    (false, true) => Ok(vec![Frame::text(r#"{"type":"auth","result":"failure"}"#)]),
                    (false, false) => Ok(vec![Frame::text(AUTH_OK)]),
                }
            }
            "subscribe" => {
                self.subscribed(conn);
                confirmation(frame)
            }
            "cancel_on_disconnect" if self.arm_err || self.arm_err_on == Some(self.arms) => {
                self.arms += 1;
                Ok(vec![Frame::text(format!(
                    concat!(
                        r#"{{"type":"Err","error_code":"InvalidRequest","message":"synthetic","#,
                        r#""incoming_message":{text}}}"#,
                    ),
                    text = text
                ))])
            }
            "cancel_on_disconnect" => {
                self.conns.entry(conn).or_default().armed = true;
                let ends = self.ends_printed();
                self.armed_at.insert(conn, ends);
                let mut frames = self.arm_cancels(conn);
                frames.push(Frame::text(format!(
                    r#"{{"ack":{{"incoming_message":{text}}}}}"#
                )));
                let n = self.arms;
                self.arms += 1;
                if let Some((_, touch)) = self.touch_moves_at_arm.take_if(|(at, _)| *at == n) {
                    self.move_touch(conn, touch);
                }
                if self.fill_at_arm == Some(n) || self.fill_in_resync == Some(n) {
                    let open = self.open_of(&self.account_of(conn));
                    let mut fills = Vec::new();
                    for order in open {
                        let filled = self.fill(&order.id);
                        let fill = fill_response(&filled, true);
                        let update = order_response(&filled.order, "FILLED", true);
                        fills.extend(self.filled_frames(&filled.account, fill, update));
                    }
                    match self.fill_in_resync == Some(n) {
                        true => self.resync_fills = Some((conn, fills)),
                        false => frames.extend(fills),
                    }
                }
                Ok(frames)
            }
            "add_order" => Ok(self.add_order(conn, &v, text)),
            "cancel_order" => Ok(self.cancel_order(conn, &v, text)),
            "get_user_orders" => {
                let session = self.conns.get(&conn).is_some_and(|c| c.session);
                let fault = self
                    .page_after_session
                    .filter(|_| !session && self.session_ended());
                let ioc_fault = (self.page_after_ioc_end)
                    .filter(|_| fault.is_none() && !session && self.ioc_conn_ended);
                if fault.is_some() {
                    self.page_after_session = None;
                }
                if ioc_fault.is_some() {
                    self.page_after_ioc_end = None;
                }
                if let Some(fault) = fault.or(ioc_fault) {
                    return Ok(match fault {
                        PageFault::Undecodable => vec![Frame::text(r#"{"type":"synthetic"}"#)],
                        PageFault::Close => {
                            self.later(conn, Vec::new(), Duration::ZERO, true);
                            Vec::new()
                        }
                    });
                }
                let page = Frame::text(self.orders_page(conn, &v));
                if let Some((on, fills)) = self.resync_fills.take() {
                    match on == conn {
                        true if self.resync_page_held => {
                            self.held.push((conn, page));
                            return Ok(fills);
                        }
                        true => return Ok(fills.into_iter().chain([page]).collect()),
                        false => self.resync_fills = Some((on, fills)),
                    }
                }
                if !session && self.knob_frames_unread() {
                    self.held_pages.push((conn, page));
                    return Ok(Vec::new());
                }
                if !session && std::mem::take(&mut self.hold_page) {
                    self.event(format!("trade {conn} page held"), None);
                    self.held.push((conn, page));
                    return Ok(Vec::new());
                }
                Ok(vec![page])
            }
            "get_user_trades" if before => {
                let page = Frame::text(self.trades_before(conn, &v));
                let Some(BeforeTrades::Slow(after)) = self.before_trades else {
                    return Ok(vec![page]);
                };
                self.later(conn, vec![page], after, false);
                Ok(Vec::new())
            }
            "get_user_trades" if by_order => Ok(self.trades_by_order(conn, &v, text)),
            "get_user_trades" if self.trades_err => Ok(vec![Frame::text(format!(
                r#"{{"type":"Err","error_code":"InvalidRequest","message":"synthetic","incoming_message":{text}}}"#
            ))]),
            "get_user_trades" if self.trades_err_page == Some(self.trades_asked) => {
                self.trades_asked += 1;
                Ok(vec![Frame::text(format!(
                    r#"{{"type":"Err","error_code":"InvalidRequest","message":"synthetic","incoming_message":{text}}}"#
                ))])
            }
            "get_user_trades" if self.hold_trades_page == Some(self.trades_asked) => {
                self.trades_asked += 1;
                self.event(format!("trade {conn} trades page held"), None);
                let page = Frame::text(self.trades_page(conn, &v));
                self.held.push((conn, page));
                Ok(Vec::new())
            }
            "get_user_trades"
                if self.rate_limit == Some(Limited::TradesPage(self.trades_asked)) =>
            {
                self.rate_limit = None;
                self.trades_asked += 1;
                let echo = serde_json::json!({"type": "get_user_trades", "params": v["params"]});
                Ok(vec![Frame::text(limited(&echo.to_string(), 1))])
            }
            "get_user_trades" if self.rate_limit == Some(Limited::Trades) => {
                self.rate_limit = None;
                let echo = serde_json::json!({"type": "get_user_trades", "params": v["params"]});
                Ok(vec![Frame::text(limited(&echo.to_string(), 1))])
            }
            "get_user_trades"
                if self.endless == Some(Endless::Trades)
                    && !self.conns.get(&conn).is_some_and(|c| c.session) =>
            {
                Ok(vec![Frame::text(endless_trades(&v))])
            }
            "get_user_trades" if self.hold_trades => {
                let page = Frame::text(self.trades_page(conn, &v));
                self.held.push((conn, page));
                Ok(Vec::new())
            }
            "get_user_trades" => {
                let asked = self.trades_asked;
                self.trades_asked += 1;
                let later = self.fill_on_trades_page == Some(asked);
                if std::mem::take(&mut self.fill_on_trades) || later {
                    let id = self.orders.first().map(|o| o.id.clone());
                    self.fill(&id.expect("an order to fill"));
                }
                let netting = self.netting_on_trades_page.filter(|(at, _)| *at == asked);
                if let Some((_, stray)) = netting {
                    let account = self.account_of(conn);
                    self.netting_trades(account, stray);
                }
                Ok(vec![Frame::text(self.trades_page(conn, &v))])
            }
            _ => Err(format!("the model answers no {kind}")),
        }
    }

    /// The connection whose recorded end trade connection `conn`'s first answer waits for, as
    /// [`Responder::hold_first`] holds it, the model ordered (FBC-ydat): the session the probe
    /// last printed the end of, when it armed on a connection before `conn` and the stub's
    /// record does not show that end yet ([`QfexModel::unrecorded_end`]); the paused clock is
    /// held until it does. The probe prints a session's end once it closed or dropped its
    /// connection and before it reads anything after it, so every read after a session, and the
    /// next session, is answered only once [`QfexModel::settle`] can see that end: each knob
    /// keyed on a close or a drop has acted by then. A read made during a session is not held.
    /// So, too, before the preflight, the connection before `conn` whose close the stub's record
    /// does not show yet ([`QfexModel::unrecorded_close`]), so [`QfexModel::alone`] judges the
    /// hold's authentication on the record of every close the probe made before it.
    pub(super) fn hold_for(&mut self, conn: usize) -> Option<usize> {
        let k = (self.unrecorded_end(conn)).or_else(|| self.unrecorded_close(conn))?;
        let (trade, _) = self.views.clone().expect("the stubs are up");
        Inhibit::until_ended(trade, k);
        Some(k)
    }

    /// Whether [`RestRelay`] holds a REST request back now, before the model answers it
    /// (FBC-ydat): ordered, while a session's end is printed and not yet in the stub's record,
    /// as [`QfexModel::hold_for`] holds a trade socket's first answer, and while a read gate is
    /// open ([`QfexModel::gate_reads`]).
    pub(super) fn rest_held(&mut self) -> bool {
        let gated = self.deferred.lock().unwrap().reads_gated > 0;
        self.ordering.ordered && (gated || self.unrecorded_end(usize::MAX).is_some())
    }

    /// The latest armed trade connection before `conn` whose session's end the probe printed,
    /// when the stub's record shows neither its client's close frame nor its end yet. Sessions
    /// run one after another, and each one's first answer waited for the one before's end, so
    /// every earlier session's end is in the record by then.
    fn unrecorded_end(&self, conn: usize) -> Option<usize> {
        let (trade, _) = self.views.as_ref()?;
        let before = (self.armed_at.iter()).filter(|(k, _)| **k < conn);
        let (k, ends) = before.max_by_key(|(k, _)| **k)?;
        let records = trade.connections();
        let open = records.get(*k).is_some_and(|r| r.open && !r.client_closed);
        (open && *ends < self.ends_printed()).then_some(*k)
    }

    /// In a place run (its `CAPS` line printed) before its preflight (no MDS connection and no
    /// `/refdata` read), the latest trade connection before `conn` that the stub's record shows
    /// neither closed by its client nor ended (FBC-ydat). Until then such a run opens its trade
    /// sockets one at a time, each once the one before it closed (the reads, then the hold), so
    /// the first answer on `conn` waits for that close in the record, which a lateness
    /// ([`TransitRelay`]) holds back. A test's own sockets, which may overlap, are not held.
    fn unrecorded_close(&self, conn: usize) -> Option<usize> {
        let (trade, mds) = self.views.as_ref()?;
        let refdata = self.log.iter().any(|e| e.what == "GET /refdata");
        let place_run = self.printed.text().contains("CAPS ");
        if !place_run || refdata || !mds.connections().is_empty() {
            return None;
        }
        let records = trade.connections();
        let open = |k: &usize| records[*k].open && !records[*k].client_closed;
        (0..conn.min(records.len())).rev().find(open)
    }

    /// How many sessions' ends the probe printed: its `SESSION` lines saying what ended each.
    fn ends_printed(&self) -> usize {
        let text = self.printed.text();
        let end = |l: &&str| l.starts_with("SESSION ") && l.contains(", ended by ");
        text.lines().filter(end).count()
    }

    /// Whether an armed connection's end was seen.
    fn session_ended(&self) -> bool {
        self.conns.values().any(|c| c.armed && c.settled)
    }

    /// Whether a read socket's `get_user_orders` page waits: with [`QfexModel::stray_order`] or
    /// [`QfexModel::cid_absent_update`], from the first `add_order` until the end of the
    /// connection it came on is seen (its client's close frame read, or the connection ended).
    /// Neither knob changes what a read shows, so nothing else orders a comparison's reads after
    /// the knob's frame. The stub writing that frame does not put it on the session's socket:
    /// the stub's socket does not set `TCP_NODELAY`, so the kernel can hold a frame written right
    /// after the `ACK` until the client acknowledges the `ACK` (about 40 ms on Linux). The
    /// session ends its connection only after drop session one's steps end, so a comparison
    /// held this way ends by the stop the knob's frame raises or by the end of its wait, never
    /// by agreeing before the session read that frame.
    ///
    /// So, too, with [`OnAck::MakerFill`] (FBC-77r8), from its fill until the placing
    /// connection's client writes again or its end is seen: the read before drop session two's
    /// drop shows nothing of a fill of Y, and the stop the fill's frames raise is what sends the
    /// next frame, the cancels (0151 item 2), so a read held this way cannot end before the
    /// session heard the fill. The drop comes only after that read, so its end never releases
    /// the hold first.
    ///
    /// So, too, with [`QfexModel::maker_fill`] and [`QfexModel::rest_lag`] (FBC-ou9g), whose
    /// reads do not show the fill yet: the flatten the fill raises sends the next frame, so a
    /// comparison after X's place cannot agree before the session heard the fill.
    pub(super) fn knob_frames_unread(&self) -> bool {
        let knob = self.stray_order || self.cid_absent_update;
        let stray = knob && self.first_placed_on.is_some_and(|n| !self.conn_ended(n));
        let fill = (self.fill_after_ack_on).is_some_and(|(n, sent)| !self.conn_wrote(n, sent));
        stray || fill
    }

    /// Whether trade connection `n`'s client wrote a data frame past its `sent`th, as the
    /// stub's record shows, or the end of `n` was seen ([`QfexModel::conn_ended`]).
    fn conn_wrote(&self, n: usize, sent: usize) -> bool {
        let records = self.views.as_ref().map(|(trade, _)| trade.connections());
        let record = records.and_then(|r| r.get(n).cloned());
        self.conn_ended(n) || record.is_some_and(|r| r.received.len() > sent)
    }

    /// How many data frames trade connection `n`'s client has sent, as the stub's record shows.
    fn sent_on(&self, n: usize) -> usize {
        let records = self.views.as_ref().map(|(trade, _)| trade.connections());
        let record = records.and_then(|r| r.get(n).cloned());
        record.map_or(0, |r| r.received.len())
    }

    /// Whether the end of trade connection `n` was seen: its client's close frame read, or the
    /// connection ended, as the stub's record shows, or its cancel-on-disconnect settled.
    fn conn_ended(&self, n: usize) -> bool {
        let settled = self.conns.get(&n).is_some_and(|c| c.settled);
        let records = self.views.as_ref().map(|(trade, _)| trade.connections());
        let record = records.and_then(|r| r.get(n).cloned());
        settled || record.is_some_and(|r| r.client_closed || !r.open)
    }

    /// Answers each page [`QfexModel::knob_frames_unread`] held, in order, on its connection,
    /// once none waits. A comparison that asked for them has ended by then, so a push to a
    /// connection that is gone fails, and nothing reads that failure.
    fn release_pages(&mut self) {
        if self.held_pages.is_empty() || self.knob_frames_unread() || self.pusher.is_none() {
            return;
        }
        for (conn, page) in std::mem::take(&mut self.held_pages) {
            self.later(conn, vec![page], Duration::ZERO, false);
        }
    }

    /// Whether an armed connection's drop was seen: its end, with no close of the client's.
    fn dropped(&self) -> bool {
        self.conns
            .values()
            .any(|c| c.armed && c.settled && c.dropped)
    }

    /// `conn`'s account.
    fn account_of(&self, conn: usize) -> Option<String> {
        self.conns.get(&conn).and_then(|c| c.account.clone())
    }

    /// Marks `conn` a session's, noting whether another session's connection was still open.
    fn subscribed(&mut self, conn: usize) {
        let open = |n: usize| {
            let records = self.views.as_ref().map(|(trade, _)| trade.connections());
            let record = records.and_then(|r| r.get(n).cloned());
            record.is_some_and(|r| r.open && !r.client_closed)
        };
        let others = (self.conns.iter()).any(|(n, c)| *n != conn && c.session && open(*n));
        self.overlapped |= others;
        self.conns.entry(conn).or_default().session = true;
    }

    /// The arm on `conn`, as [`QfexModel::arm_cancels_open`] says: every open order of its
    /// account cancelled, logged, and, when reported, each one's `CANCELLED` `order_response`,
    /// which the arm's ack follows.
    fn arm_cancels(&mut self, conn: usize) -> Vec<Frame> {
        let account = self.account_of(conn);
        let open = self.open_of(&account);
        if self.arm_cancels_open == ArmCancels::No || open.is_empty() {
            return Vec::new();
        }
        self.before_change(&account);
        let how = self.arm_cancels_open;
        let mut frames = Vec::new();
        for order in &mut self.orders {
            if order.account == account && order.state == State::Open {
                order.state = State::Cancelled;
                let report =
                    (how != ArmCancels::Silent).then(|| order_response(order, "CANCELLED", true));
                frames.extend(report);
            }
        }
        let how = match how {
            ArmCancels::Reported => "reported",
            ArmCancels::Late => {
                self.late_cancels.append(&mut frames);
                "reported late"
            }
            _ => "silently",
        };
        self.event(format!("arm {conn} cancels {} {how}", open.len()), None);
        frames
    }

    /// Applies cancel-on-disconnect to each armed connection whose end the stub has seen since
    /// ([`QfexModel::ended`]), in the order the connections opened.
    fn settle(&mut self) {
        let Some((trade, _)) = &self.views else {
            return;
        };
        let records = trade.connections();
        let mut ended = Vec::new();
        for (n, conn) in &self.conns {
            let Some(record) = records.get(*n) else {
                continue;
            };
            if conn.armed && !conn.settled && (record.client_closed || !record.open) {
                ended.push((*n, record.client_closed));
            }
        }
        ended.sort_by_key(|(n, _)| *n);
        for (n, graceful) in ended {
            self.ended(n, graceful);
        }
        self.release_pages();
        // Each order seen ended, for the history's lag (FBC-wwoo).
        for order in self.orders.iter().filter(|o| o.state != State::Open) {
            self.seen_ended.entry(order.id.clone()).or_insert(0);
        }
    }

    /// Trade connection `n`'s end, gracefully (the client's close frame read) or by a drop: once
    /// armed, a graceful close cancels its account's open orders with
    /// [`QfexModel::cod_on_close`], and a drop with [`QfexModel::cod_on_drop`], every one or only
    /// those placed on it, as [`QfexModel::cod_reach`] says; logged as `cod <n> <close|drop>
    /// <cancels|keeps>`. A connection that never armed, or whose end was seen, changes nothing.
    pub(super) fn ended(&mut self, n: usize, graceful: bool) {
        let Some(conn) = self.conns.get_mut(&n).filter(|c| c.armed && !c.settled) else {
            return;
        };
        conn.settled = true;
        conn.dropped = !graceful;
        let account = conn.account.clone();
        if self.fill_on_drop && !graceful {
            let own = (self.orders.iter())
                .filter(|o| o.state == State::Open && self.placed_on.get(&o.id) == Some(&n));
            let own: Vec<String> = own.map(|o| o.id.clone()).collect();
            for id in own {
                self.fill(&id);
            }
        }
        let (how, cancels) = match graceful {
            true => ("close", self.cod_on_close),
            false => ("drop", self.cod_on_drop),
        };
        let fills = self.fill_after_close || self.part_fill_after_close;
        if graceful && fills {
            let whole = !std::mem::take(&mut self.part_fill_after_close);
            self.fill_after_close = false;
            let open = (self.orders.iter())
                .find(|o| o.account == account && o.state == State::Open)
                .map(|o| (o.id.clone(), o.quantity - o.filled));
            if let Some((id, left)) = open {
                match whole {
                    true => self.fill(&id),
                    false => self.fill_part(&id, left / Decimal::TWO),
                };
            }
        }
        if let Some(stray) = self.trade_after_close.take_if(|_| graceful) {
            self.stray_trade(account.clone(), stray);
        }
        if let Some(stray) = self.netting_after_close.take_if(|_| graceful) {
            self.netting_trades(account.clone(), stray);
        }
        if let Some(stray) = self.trade_on_drop.take_if(|_| !graceful) {
            self.netting_trades(account.clone(), stray);
        }
        if cancels {
            self.before_change(&account);
            let lag = self
                .drop_lag
                .filter(|(on, _)| !graceful && *on == self.drops);
            if let Some((_, lag)) = lag {
                let stale = Stale {
                    orders: self.open_of(&account),
                    positions: self.current(&account),
                    pages: lag,
                    rest: lag,
                };
                self.lagging.insert(account.clone(), stale);
            }
            let reach = self.cod_reach;
            let placed_on = &self.placed_on;
            let reached = |o: &Order| match reach {
                Reach::Account => true,
                Reach::Own => placed_on.get(&o.id) == Some(&n),
                Reach::Earlier => placed_on.get(&o.id) != Some(&n),
            };
            let open = self.orders.iter_mut();
            let open = open.filter(|o| o.account == account && o.state == State::Open);
            open.filter(|o| reached(o))
                .for_each(|o| o.state = State::Cancelled);
        }
        if self.position_after_close && !self.moved.contains(&account) {
            self.moved.push(account.clone());
        }
        if self.foreign_on_drop && !graceful {
            self.foreign_beside(&account, "99999999-9999-4999-8999-999999999999");
        }
        if self.twap_after_close && !self.twaps.contains(&account) {
            self.twaps.push(account.clone());
        }
        if self.foreign_after_close {
            let first = self.orders.iter().find(|o| o.account == account).cloned();
            let foreign = first.map(|first| Order {
                id: "44444444-4444-4444-8444-444444444444".to_owned(),
                cid: STRAY_CID.to_owned(),
                filled: Decimal::ZERO,
                state: State::Open,
                ..first
            });
            let new = |f: &Order| self.orders.iter().all(|o| o.id != f.id);
            let foreign = foreign.filter(new);
            self.orders.extend(foreign);
        }
        if self.crossed_on.contains(&n) {
            for change in std::mem::take(&mut self.after_cross_end) {
                self.after_historic(account.clone(), change);
            }
        }
        if self.twap_elsewhere_after_close && self.twap_beside.is_none() {
            self.twap_beside = Some(account.clone());
        }
        if self.first_ioc_on == Some(n) {
            self.ioc_conn_ended = true;
            for change in std::mem::take(&mut self.after_take_end) {
                self.after_historic(account.clone(), change);
            }
        }
        let failing = self
            .rest_fails_after_drop
            .filter(|(on, _)| !graceful && *on == self.drops);
        if let Some((_, ok)) = failing {
            self.failing = Some((account.clone(), ok));
        }
        self.drops += usize::from(!graceful);
        let did = if cancels { "cancels" } else { "keeps" };
        self.event(format!("cod {n} {how} {did}"), None);
    }

    /// Rests the order `v`, whose frame is `text`, on `conn`'s account and answers it, with the
    /// knobs' frames after its `ACK` on the run's first.
    fn add_order(&mut self, conn: usize, v: &Value, text: &str) -> Vec<Frame> {
        let n = self.places;
        if let Some((_, touch)) = self.touch_before_place.take_if(|(at, _)| *at == n) {
            self.touch = touch;
            self.touch_pushed(conn);
        }
        let frames = self.answer_order(conn, v, text);
        if let Some((_, touch)) = self.touch_on_place.take_if(|(at, _)| *at == n) {
            self.touch = touch;
            self.touch_pushed(conn);
        }
        frames
    }

    /// Pushes the model's touch on every MDS connection open, logged as `mds touch`, with trade
    /// connection `conn`'s answers, this one's included, held behind it
    /// ([`QfexModel::gate_on_mds`]): the probe reads the new touch no later than the answer.
    fn touch_pushed(&mut self, conn: usize) {
        let frame = Frame::text(self.touch.frame(SYMBOL));
        self.event("mds touch".to_owned(), None);
        self.gate_on_mds(conn, vec![frame]);
    }

    /// [`QfexModel::add_order`]'s answer.
    fn answer_order(&mut self, conn: usize, v: &Value, text: &str) -> Vec<Frame> {
        self.places += 1;
        let first = self.places == 1;
        if first {
            self.first_placed_on = Some(conn);
        }
        if let Some((limiter, held)) = self.hold_on_place.as_ref().filter(|_| first) {
            let now = tokio::time::Instant::now();
            let on = fbc_core::ConnKey {
                conn: u16::MAX,
                epoch: 0,
            };
            limiter.provider_rejected(now, on, None, Some(*held));
        }
        match self.rate_limit {
            Some(Limited::PlaceErr) if first => return vec![Frame::text(limited(text, 1))],
            Some(Limited::PlaceOrder) if first => {
                let order = r#"{"order_response":{"symbol":"SYN-USD","status":"RATE_LIMITED"}}"#;
                return vec![Frame::text(order)];
            }
            _ => {}
        }
        let account = self.account_of(conn);
        self.before_change(&account);
        let params = &v["params"];
        let text_of = |key: &str| params[key].as_str().unwrap_or_default().to_owned();
        let quantity = Decimal::from_str(&params["quantity"].to_string()).unwrap_or_default();
        let id = self.mint_id();
        self.placed_on.insert(id.clone(), conn);
        self.placed_at.insert(id.clone(), now_secs());
        let order = Order {
            id,
            account: account.clone(),
            cid: text_of("client_order_id"),
            side: text_of("side"),
            kind: text_of("order_type"),
            tif: text_of("order_time_in_force"),
            price: params["price"].clone(),
            quantity,
            filled: Decimal::ZERO,
            state: State::Open,
        };
        self.crossings += usize::from(self.crosses(&order));
        if self.crosses(&order) {
            self.crossed_on.push(conn);
        }
        // The knobs on the nth place apply to a post-only through the touch too, whichever way it
        // is answered.
        let moved = self.position_on_place_on == Some(self.places - 1);
        if moved && !self.moved.contains(&account) {
            self.moved.push(account.clone());
        }
        if self.foreign_order_on == Some(self.places - 1) {
            self.foreign_beside(&account, "88888888-8888-4888-8888-888888888888");
        }
        if self.stop_order_on == Some(self.places - 1) && !self.stop_ordered.contains(&account) {
            self.before_change(&account);
            self.stop_ordered.push(account.clone());
        }
        if self.alo_rests_and_is_hit && self.crosses(&order) {
            return self.rests_and_is_hit(order);
        }
        if let Some(how) = self.alo_cross.filter(|_| self.crosses(&order)) {
            return self.cross(order, how, text);
        }
        if order.kind == "LIMIT" && order.tif == "IOC" {
            return self.ioc(conn, order, text);
        }
        if (first && self.cancel_place) || self.cancel_place_on == Some(self.places - 1) {
            let ended = Order {
                state: State::Cancelled,
                ..order
            };
            self.orders.push(ended.clone());
            return vec![order_response(&ended, "CANCELLED", true)];
        }
        self.orders.push(order.clone());
        if self.fill_other_on_place == Some(self.places - 1) {
            let other = (self.orders.iter())
                .find(|o| o.account == account && o.state == State::Open && o.id != order.id)
                .map(|o| o.id.clone());
            if let Some(other) = other {
                let filled = self.fill(&other);
                let fill = fill_response(&filled, true);
                let update = order_response(&filled.order, "FILLED", true);
                return self.filled_frames(&account, fill, update);
            }
        }
        let mut frames = std::mem::take(&mut self.late_cancels);
        frames.push(echoed(&order, "ACK", self.ack_echo));
        if self.position_after_ack {
            frames.push(self.position_frame(&account));
        }
        match self.on_ack {
            Some((n, OnAck::VenueCancel)) if n + 1 == self.places => {
                let at = self.orders.len() - 1;
                self.before_change(&account);
                self.orders[at].state = State::Cancelled;
                frames.push(order_response(&self.orders[at], "CANCELLED", true));
            }
            Some((n, OnAck::MakerFill)) if n + 1 == self.places => {
                self.fill_after_ack_on = Some((conn, self.sent_on(conn)));
                let filled = self.fill(&order.id);
                let fill = fill_response(&filled, true);
                let update = order_response(&filled.order, "FILLED", true);
                frames.extend(self.filled_frames(&account, fill, update));
            }
            _ => {}
        }
        if let Some(after) = self.stray_after.filter(|_| first) {
            let stray = Order {
                id: "77777777-7777-4777-8777-777777777777".to_owned(),
                cid: STRAY_CID.to_owned(),
                ..order.clone()
            };
            self.later(
                conn,
                vec![order_response(&stray, "ACK", true)],
                after,
                false,
            );
        }
        if first {
            // A maker fill the reads do not show yet ([`QfexModel::rest_lag`]) leaves a
            // comparison free to agree before the session read it, so the read sockets' pages
            // wait until this connection's client writes again, the flatten's first frame, or
            // its end is seen ([`QfexModel::knob_frames_unread`]).
            if self.maker_fill && self.rest_lag > 0 {
                self.fill_after_ack_on = Some((conn, self.sent_on(conn)));
            }
            frames.extend(self.knobs(&order));
            if self.position_on_place && !self.moved.contains(&account) {
                self.moved.push(account.clone());
            }
            if self.foreign_order {
                let foreign = Order {
                    id: "66666666-6666-4666-8666-666666666666".to_owned(),
                    cid: STRAY_CID.to_owned(),
                    ..order.clone()
                };
                self.orders.push(foreign);
            }
        }
        if let Some(after) = self.part_fill_after.filter(|_| first) {
            let filled = self.fill_part(&order.id, order.quantity / Decimal::TWO);
            let frames = vec![
                fill_response(&filled, true),
                order_response(&filled.order, "FILLED", true),
            ];
            self.later(conn, frames, after, false);
        }
        if let Some(after) = self.fill_after.filter(|_| first) {
            let filled = self.fill(&order.id);
            let frames = vec![
                fill_response(&filled, true),
                order_response(&filled.order, "FILLED", true),
            ];
            self.later(conn, frames, after, false);
        }
        if let Some(after) = self.touch_after.filter(|_| first) {
            self.touch_later(after);
        }
        if let Some(after) = self.close_after.filter(|_| first) {
            self.later(conn, Vec::new(), after, true);
        }
        if first && self.close_on_place {
            self.trailing.clear();
            self.later(conn, Vec::new(), Duration::ZERO, true);
            return Vec::new();
        }
        // A late answer, and a close, go through the pusher alone, so the close follows every
        // frame of the answer, the knobs' after the ACK included.
        let close = first && self.server_close;
        let delayed = self.places == self.ack_delay_on + 1;
        match (self.ack_delay.filter(|_| delayed), close) {
            (None, false) => frames,
            (after, _) => {
                frames.extend(std::mem::take(&mut self.trailing));
                self.later(conn, frames, after.unwrap_or_default(), close);
                Vec::new()
            }
        }
    }

    /// Whether `order` is a post-only order priced through the model's touch: a buy at or above
    /// its ask, or a sell at or below its bid.
    fn crosses(&self, order: &Order) -> bool {
        let price = Decimal::from_str(&order.price.to_string()).ok();
        let level = |side: Option<(&str, &str)>| side.and_then(|(px, _)| px.parse().ok());
        let through = match order.side.as_str() {
            "BUY" => price.zip(level(self.touch.ask)).map(|(p, ask)| p >= ask),
            _ => price.zip(level(self.touch.bid)).map(|(p, bid)| p <= bid),
        };
        order.kind == "ALO" && through == Some(true)
    }

    /// The answer to `order`, a post-only order through the touch whose frame is `text`, as `how`
    /// says, logged as `cross <how>`.
    fn cross(&mut self, order: Order, how: AloCross, text: &str) -> Vec<Frame> {
        self.event(format!("cross {how:?}"), None);
        let ended = |state| Order {
            state,
            ..order.clone()
        };
        match how {
            AloCross::Cancelled => {
                self.orders.push(ended(State::Cancelled));
                vec![refused(&ended(State::Cancelled))]
            }
            AloCross::Unmapped => {
                self.orders.push(ended(State::Cancelled));
                vec![order_response(&ended(State::Cancelled), UNMAPPED, true)]
            }
            AloCross::Rejected => {
                self.orders.push(ended(State::Cancelled));
                vec![order_response(&ended(State::Cancelled), "REJECTED", true)]
            }
            AloCross::AckedCancelled => {
                self.orders.push(ended(State::Cancelled));
                vec![
                    echoed(&order, "ACK", self.ack_echo),
                    refused(&ended(State::Cancelled)),
                ]
            }
            AloCross::Err => {
                self.placed_on.remove(&order.id);
                vec![Frame::text(format!(
                    concat!(
                        r#"{{"type":"Err","error_code":"InvalidOrder","message":"synthetic","#,
                        r#""incoming_message":{text}}}"#,
                    ),
                    text = text
                ))]
            }
            AloCross::Fills => {
                self.orders.push(order.clone());
                let filled = self.fill(&order.id);
                let fill = taker_fill(&filled);
                let update = order_response(&filled.order, "FILLED", true);
                self.filled_frames(&filled.account, fill, update)
            }
        }
    }

    /// The answer to `order`, a post-only order through the touch, under
    /// [`QfexModel::alo_rests_and_is_hit`]: its `ACK`, then its fill as a maker's.
    fn rests_and_is_hit(&mut self, order: Order) -> Vec<Frame> {
        self.event("cross rests and is hit".to_owned(), None);
        self.orders.push(order.clone());
        let mut frames = vec![echoed(&order, "ACK", self.ack_echo)];
        let filled = self.fill(&order.id);
        let fill = fill_response(&filled, true);
        let update = order_response(&filled.order, "FILLED", true);
        frames.extend(self.filled_frames(&filled.account, fill, update));
        frames
    }

    /// The touch level a limit IOC `order` crosses, when it crosses one: the ask for a buy at or
    /// above it, the bid for a sell at or below it.
    fn crossed_level(&self, order: &Order) -> Option<Decimal> {
        let price = Decimal::from_str(&order.price.to_string()).ok()?;
        let level = |side: Option<(&str, &str)>| side.and_then(|(px, _)| px.parse().ok());
        match order.side.as_str() {
            "BUY" => level(self.touch.ask).filter(|ask| price >= *ask),
            _ => level(self.touch.bid).filter(|bid| price <= *bid),
        }
    }

    /// The answer to `order`, a limit IOC whose frame is `text`, as [`QfexModel::ioc`] says, or,
    /// for a sell, [`QfexModel::ioc_sells`] when set, logged as `ioc <how>`; the first sell's
    /// held, with a `RateLimited` err sent in its place, as [`QfexModel::hold_ioc_sell`] and
    /// [`QfexModel::rate_with_ioc_sell`] say.
    fn ioc(&mut self, conn: usize, order: Order, text: &str) -> Vec<Frame> {
        let sell = order.side == "SELL";
        if !(sell && self.hold_ioc_sell) {
            return self.ioc_answer(conn, order, text);
        }
        self.hold_ioc_sell = false;
        let close = self.ioc_sells.unwrap_or(self.ioc) == IocAnswer::Close;
        // The connection's close is held in place of the one the answer would push at once.
        let answer = match close {
            true => {
                let how = IocAnswer::Close;
                self.iocs += 1;
                self.first_ioc_on.get_or_insert(conn);
                self.event(format!("ioc {how:?}"), None);
                self.placed_on.remove(&order.id);
                self.held_closes.push(conn);
                Vec::new()
            }
            false => self.ioc_answer(conn, order, text),
        };
        self.held
            .extend(answer.into_iter().map(|frame| (conn, frame)));
        match self.rate_with_ioc_sell {
            true => {
                let err = concat!(
                    r#"{"type":"Err","error_code":"RateLimited","#,
                    r#""message":"Rate limit exceeded, retry after 1 seconds"}"#,
                );
                vec![Frame::text(err)]
            }
            false => Vec::new(),
        }
    }

    /// The answer to `order`, a limit IOC whose frame is `text`, as [`QfexModel::ioc`] gives it.
    fn ioc_answer(&mut self, conn: usize, order: Order, text: &str) -> Vec<Frame> {
        let sells = self.ioc_sells.filter(|_| order.side == "SELL");
        let how = sells.unwrap_or(self.ioc);
        self.iocs += 1;
        self.first_ioc_on.get_or_insert(conn);
        self.event(format!("ioc {how:?}"), None);
        let level = self.crossed_level(&order);
        let account = order.account.clone();
        match (how, level) {
            (IocAnswer::Rest, _) => {
                self.orders.push(order.clone());
                vec![echoed(&order, "ACK", self.ack_echo)]
            }
            (IocAnswer::Silent, _) => {
                self.placed_on.remove(&order.id);
                Vec::new()
            }
            (IocAnswer::Close, _) => {
                self.placed_on.remove(&order.id);
                self.later(conn, Vec::new(), Duration::ZERO, true);
                Vec::new()
            }
            (IocAnswer::Refuse, _) => {
                self.placed_on.remove(&order.id);
                vec![Frame::text(format!(
                    concat!(
                        r#"{{"type":"Err","error_code":"InvalidOrder","message":"synthetic","#,
                        r#""incoming_message":{text}}}"#,
                    ),
                    text = text
                ))]
            }
            (IocAnswer::Expire, _) | (_, None) => {
                self.before_change(&account);
                let ended = Order {
                    state: State::Cancelled,
                    ..order
                };
                self.orders.push(ended.clone());
                vec![order_response(&ended, "IOC_CANCELLED", true)]
            }
            (how, Some(px)) => {
                self.before_change(&account);
                // Its ACK first, when the knob asks, before every frame of its fill.
                let mut frames: Vec<Frame> = (self.ioc_acked)
                    .then(|| echoed(&order, "ACK", self.ack_echo))
                    .into_iter()
                    .collect();
                let lot = (self.listed.first())
                    .and_then(|l| Decimal::from_str(l.lot).ok())
                    .unwrap_or(order.quantity);
                let qty = match how {
                    IocAnswer::Partial => lot.min(order.quantity),
                    _ => order.quantity,
                };
                let whole = qty == order.quantity;
                let ended = Order {
                    filled: qty,
                    state: if whole {
                        State::Filled
                    } else {
                        State::Cancelled
                    },
                    ..order.clone()
                };
                self.orders.push(ended.clone());
                let filled = Filled {
                    account: account.clone(),
                    trade_id: format!("55555555-5555-4555-8555-{:012x}", self.fills.len() + 1),
                    // The order as its fill leaves it: all of `qty` filled, nothing remaining,
                    // since an IOC rests no remainder.
                    order: Order {
                        quantity: qty,
                        filled: qty,
                        price: number(px),
                        ..order
                    },
                    quantity: qty,
                    at: now_secs(),
                };
                self.fills.push(filled.clone());
                let status = if whole {
                    "FILLED"
                } else {
                    "IOC_PARTIALLY_FILLED"
                };
                let update = order_response(&ended, status, true);
                let fill = with_fee(taker_fill(&filled), self.fee_sign);
                if let Some(after) = self.ioc_order_after.filter(|_| whole) {
                    self.later(conn, vec![update], after, false);
                    frames.push(fill);
                    return frames;
                }
                frames.extend(match self.ioc_frame_order {
                    IocFrameOrder::FillFirst => self.filled_frames(&account, fill, update),
                    IocFrameOrder::OrderFirst => self.filled_frames(&account, update, fill),
                    IocFrameOrder::Withheld => vec![update],
                });
                // [`PositionPush::After`]'s `position_response`, after the last frame the
                // session waits on, goes behind a read gate ([`QfexModel::gate_reads`]).
                let after = self.position_push == Some(PositionPush::After);
                if after && self.ioc_frame_order != IocFrameOrder::Withheld {
                    self.trailing.extend(frames.pop());
                }
                frames
            }
        }
    }

    /// The frames the knobs send after the run's first `ACK`, `order`'s.
    fn knobs(&mut self, order: &Order) -> Vec<Frame> {
        let mut frames = Vec::new();
        if self.stray_order {
            let stray = Order {
                id: "77777777-7777-4777-8777-777777777777".to_owned(),
                cid: STRAY_CID.to_owned(),
                ..order.clone()
            };
            frames.push(order_response(&stray, "ACK", true));
        }
        if self.cid_absent_update {
            frames.push(order_response(order, "ACK", false));
        }
        // The frames after the ACK that change what a read shows go behind a read gate
        // ([`QfexModel::gate_reads`]), but a maker fill's, which go with it
        // ([`QfexModel::trailing`]).
        if self.venue_cancel {
            let at = self.orders.iter().position(|o| o.id == order.id);
            let at = at.expect("the order");
            self.before_change(&order.account);
            self.orders[at].state = State::Cancelled;
            let cancelled = order_response(&self.orders[at], "CANCELLED", true);
            self.trailing.push(cancelled);
        }
        if self.stray_fill || self.maker_fill {
            let named = self.maker_fill;
            let filled = self.fill(&order.id);
            let fill = fill_response(&filled, named);
            match named {
                true => {
                    let update = order_response(&filled.order, "FILLED", true);
                    frames.extend(self.filled_frames(&filled.account, fill, update));
                }
                false => self.trailing.push(fill),
            }
        }
        frames
    }

    /// Fills the open order `id` whole, as a maker.
    fn fill(&mut self, id: &str) -> Filled {
        let n = self
            .orders
            .iter()
            .position(|o| o.id == id)
            .expect("an order");
        let quantity = self.orders[n].quantity - self.orders[n].filled;
        self.fill_part(id, quantity)
    }

    /// A trade on `account` of an order the model never had, the size of the account's first
    /// order, its row naming that made-up order or none ([`QfexModel::trade_after_close`]).
    fn stray_trade(&mut self, account: Option<String>, stray: StrayTrade) {
        let first = self.orders.iter().find(|o| o.account == account).cloned();
        let template = first.expect("an order on the account");
        self.before_change(&account);
        let order = Order {
            id: "77777777-7777-4777-8777-777777777777".to_owned(),
            cid: STRAY_CID.to_owned(),
            filled: template.quantity,
            state: State::Filled,
            ..template
        };
        let filled = Filled {
            account,
            trade_id: format!("55555555-5555-4555-8555-{:012x}", self.fills.len() + 1),
            quantity: order.quantity,
            order,
            at: now_secs(),
        };
        if stray == StrayTrade::Unnamed {
            self.unnamed.push(filled.trade_id.clone());
        }
        self.fills.push(filled);
    }

    /// Fills `quantity` of the open order `id` as a maker, which ends it once nothing is left.
    fn fill_part(&mut self, id: &str, quantity: Decimal) -> Filled {
        let n = self
            .orders
            .iter()
            .position(|o| o.id == id)
            .expect("an order");
        let account = self.orders[n].account.clone();
        self.before_change(&account);
        let order = &mut self.orders[n];
        order.filled += quantity;
        if order.filled >= order.quantity {
            order.state = State::Filled;
        }
        let filled = Filled {
            account,
            trade_id: format!("55555555-5555-4555-8555-{:012x}", self.fills.len() + 1),
            order: order.clone(),
            quantity,
            at: now_secs(),
        };
        self.fills.push(filled.clone());
        filled
    }

    /// Makes `touch` the touch, pushed on every MDS connection open with trade connection
    /// `conn`'s answers, this one's included, held behind it ([`QfexModel::touch_moves`],
    /// [`QfexModel::touch_moves_at_arm`]; [`QfexModel::gate_on_mds`]).
    fn move_touch(&mut self, conn: usize, touch: Touch) {
        let frame = Frame::text(touch.frame(SYMBOL));
        self.touch = touch;
        self.gate_on_mds(conn, vec![frame]);
    }

    /// Pushes the model's touch again after `after` on the probe's clock on every MDS connection
    /// then open, its frame stamped as it is pushed ([`QfexModel::touch_after`]), as
    /// [`pushed`] pushes: ordered, the paused clock held until the client read it, and the push
    /// then counted read ([`QfexModel::timed_read`]).
    fn touch_later(&mut self, after: Duration) {
        let touch = self.touch.clone();
        let pusher = self.mds_pusher.clone().expect("the MDS stub is up");
        let mds = self.views.as_ref().map(|(_, mds)| mds.clone());
        let mds = mds.expect("the stubs are up");
        let (ordering, read) = (self.ordering, Arc::clone(&self.timed_read));
        let at = self.timed_at(after);
        tokio::spawn(async move {
            tokio::time::sleep_until(at).await;
            let _release = Release::of(ordering);
            let frame = Frame::text(touch.frame(SYMBOL));
            pushed(&pusher, ordering, &open_on(&mds), vec![frame], false).await;
            read.fetch_add(1, SeqCst);
        });
    }

    /// Pushes `frames` on every MDS connection open as [`Ordering`] says (FBC-ydat). Ordered,
    /// trade connection `conn`'s answers, the one being computed included, are held
    /// ([`Deferred`]) while the frames go, after the lateness if one is set, and until the
    /// client's pong to a barrier on each MDS connection says it read them, the paused clock held
    /// meanwhile ([`Inhibit`]); then they are sent in order. Unordered, nothing is held and the
    /// frames go after the lateness, so an answer can reach the probe before them.
    fn gate_on_mds(&mut self, conn: usize, frames: Vec<Frame>) {
        let mds = self.mds_pusher.clone().expect("the MDS stub is up");
        let open = self.views.as_ref().map(|(_, mds)| open_on(mds));
        let open = open.expect("the stubs are up");
        let ordering = self.ordering;
        if !ordering.ordered {
            push_ordered(mds, ordering, open, frames, false);
            return;
        }
        let trade = self.pusher.clone().expect("the stub is up");
        let deferred = Arc::clone(&self.deferred);
        deferred.lock().unwrap().hold(conn);
        let release = Release::inhibiting();
        tokio::spawn(async move {
            let _release = release;
            pushed(&mds, ordering, &open, frames, false).await;
            Deferred::release(&deferred, &trade, conn).await;
        });
    }

    /// Two trades on `account` of an order the model never had, one each way at the size of the
    /// account's first order, so its position does not move ([`QfexModel::trade_on_drop`],
    /// [`QfexModel::netting_after_close`]).
    fn netting_trades(&mut self, account: Option<String>, stray: StrayTrade) {
        self.stray_trade(account.clone(), stray);
        self.stray_trade(account, stray);
        let last = self.fills.last_mut().expect("the second stray trade");
        last.order.side = match last.order.side.as_str() {
            "SELL" => "BUY".to_owned(),
            _ => "SELL".to_owned(),
        };
    }

    /// Half of the last order placed fills as a maker now, the rest left open, its
    /// `fill_response` and its `FILLED` `order_response` pushed on the connection it was placed
    /// on: [`QfexModel::part_fill_after`]'s fill, on a later order and at a moment a test
    /// chooses by a line the probe prints, so no timer orders it (FBC-77r8).
    pub fn part_fill_last(&mut self) {
        let order = self.orders.last().cloned().expect("an order placed");
        let conn = *self
            .placed_on
            .get(&order.id)
            .expect("the connection it was placed on");
        let filled = self.fill_part(&order.id, order.quantity / Decimal::TWO);
        let frames = vec![
            fill_response(&filled, true),
            order_response(&filled.order, "FILLED", true),
        ];
        self.later(conn, frames, Duration::ZERO, false);
    }

    /// Pushes `frames` on `conn` after `after` on the probe's clock, and once no gate holds
    /// `conn` ([`Deferred::let_go`]), so they follow every answer held there; then, with `close`,
    /// closes it, as [`pushed`] pushes (FBC-ydat): ordered, the paused clock held from then until
    /// the client read them, or, with `close`, until the stub's record shows the connection's end.
    /// One past a wait is then counted read ([`QfexModel::timed_read`]), so a test that moved the
    /// clock past it can wait for its client to have read it before moving the clock again.
    fn later(&self, conn: usize, frames: Vec<Frame>, after: Duration, close: bool) {
        let pusher = self.pusher.clone().expect("the stub is up");
        let (ordering, read) = (self.ordering, Arc::clone(&self.timed_read));
        let view = self.views.as_ref().map(|(trade, _)| trade.clone());
        let deferred = Arc::clone(&self.deferred);
        let at = self.timed_at(after);
        tokio::spawn(async move {
            tokio::time::sleep_until(at).await;
            let _release = Release::of(ordering);
            Deferred::let_go(&deferred, conn).await;
            pushed(&pusher, ordering, &[conn], frames, close).await;
            if let Some(view) = view.filter(|_| close && ordering.ordered) {
                let ended = |c: &fbc_conformance::ConnRecord| c.client_closed || !c.open;
                let shown = || view.connections().get(conn).is_none_or(ended);
                super::until("a closed connection's end recorded", shown).await;
            }
            if !after.is_zero() {
                read.fetch_add(1, SeqCst);
            }
        });
    }

    /// The instant on the probe's clock `after` from now, at which a push set now goes, counted
    /// set ([`QfexModel::timed_set`]) when it is past a wait: fixed as it is set, not when the
    /// task that pushes it first runs, so a test that moves the clock once the push is set moves
    /// it from the push's own start.
    fn timed_at(&self, after: Duration) -> tokio::time::Instant {
        if !after.is_zero() {
            self.timed_set.fetch_add(1, SeqCst);
        }
        tokio::time::Instant::now() + after
    }

    /// Cancels the order `v` names, whose frame is `text`, when it is open on `conn`'s account.
    fn cancel_order(&mut self, conn: usize, v: &Value, text: &str) -> Vec<Frame> {
        self.cancels += 1;
        let first = self.cancels == 1;
        if let Some((limiter, held)) = self.hold_on_cancel.as_ref().filter(|_| first) {
            let on = fbc_core::ConnKey {
                conn: u16::MAX,
                epoch: 0,
            };
            limiter.provider_rejected(tokio::time::Instant::now(), on, None, Some(*held));
        }
        if self.cancels == 1 && self.rate_limit == Some(Limited::Cancel) {
            return vec![Frame::text(limited(text, 1))];
        }
        if self.cancels == 1 && self.close_on_cancel {
            match self.hold_cancel {
                true => self.held_closes.push(conn),
                false => self.later(conn, Vec::new(), Duration::ZERO, true),
            }
            return Vec::new();
        }
        let account = self.account_of(conn);
        let id = v["params"]["order_id"].as_str().unwrap_or_default();
        let at = (self.orders.iter())
            .position(|o| o.id == id && o.account == account && o.state == State::Open);
        let missing = || {
            let missing = serde_json::json!({"order_response": {
                "order_id": id, "status": "NO_SUCH_ORDER"
            }});
            Frame::text(missing.to_string())
        };
        if let Some(n) = at.filter(|_| self.fill_on_cancel && self.cancels == 1) {
            let order_id = self.orders[n].id.clone();
            let filled = self.fill(&order_id);
            let fill = fill_response(&filled, true);
            let update = order_response(&filled.order, "FILLED", true);
            if let Some(after) = self.fill_on_cancel_after {
                self.later(conn, vec![fill], after, false);
                return vec![update, missing()];
            }
            let mut frames = self.filled_frames(&account, fill, update);
            frames.push(missing());
            return frames;
        }
        if let Some(n) = at.filter(|_| self.cancels == 1)
            && let Some(after) = self.fill_behind_cancel
        {
            let told = Order {
                state: State::Cancelled,
                ..self.orders[n].clone()
            };
            let order_id = told.id.clone();
            let filled = self.fill(&order_id);
            self.later(conn, vec![fill_response(&filled, true)], after, false);
            return vec![order_response(&told, "CANCELLED", true)];
        }
        let misses =
            self.cancel_misses || self.cancel_misses_from.is_some_and(|n| self.cancels > n);
        let Some(n) = at.filter(|_| !misses) else {
            return vec![missing()];
        };
        if self.cancel_lies {
            let told = Order {
                state: State::Cancelled,
                ..self.orders[n].clone()
            };
            return vec![order_response(&told, "CANCELLED", true)];
        }
        self.before_change(&account);
        self.orders[n].state = State::Cancelled;
        let answer = vec![order_response(&self.orders[n], "CANCELLED", true)];
        if self.cancels == 1 && self.hold_cancel {
            self.held
                .extend(answer.into_iter().map(|frame| (conn, frame)));
            return Vec::new();
        }
        match self.cancel_delay.filter(|_| self.cancels == 1) {
            Some(after) => {
                self.later(conn, answer, after, false);
                Vec::new()
            }
            None => answer,
        }
    }

    /// The `get_user_orders` page `v` asks of `conn`'s account: a read socket's answered from
    /// before the account's last change while [`QfexModel::rest_lag`] holds it back, or refused
    /// as [`Limited::ReadSocket`] says.
    fn orders_page(&mut self, conn: usize, v: &Value) -> String {
        let session = self.conns.get(&conn).is_some_and(|c| c.session);
        let account = self.account_of(conn);
        if !session && self.places == 0 && self.rate_limit == Some(Limited::ReadSocketBefore) {
            self.rate_limit = None;
            let echo = serde_json::json!({"type": "get_user_orders", "params": v["params"]});
            return limited(&echo.to_string(), 3);
        }
        if !session && self.places == 0 && self.rate_limit == Some(Limited::PageKeptWholeBefore) {
            self.rate_limit = None;
            let echo = serde_json::json!({"type": "get_user_orders", "params": v["params"]});
            return limited(&echo.to_string(), 3).replace("exceeded,", "exceeded\\u002c");
        }
        let mut stray = None;
        if !session && v["params"]["limit"] == 1 {
            let n = self.pager_pages;
            self.pager_pages += 1;
            stray = (self.stray_on_pager_page).and_then(|(at, what)| (at == n).then_some(what));
            if self.rate_limit == Some(Limited::PagerPage(n)) {
                self.rate_limit = None;
                let echo = serde_json::json!({"type": "get_user_orders", "params": v["params"]});
                return limited(&echo.to_string(), 3);
            }
        }
        if !session && self.places > 0 {
            let n = self.pages_after;
            self.pages_after += 1;
            if self.rate_limit == Some(Limited::ReadSocket(n)) {
                let echo = serde_json::json!({"type": "get_user_orders", "params": v["params"]});
                return limited(&echo.to_string(), 3);
            }
            if self.rate_limit == Some(Limited::PageKeptWhole(n)) {
                let echo = serde_json::json!({"type": "get_user_orders", "params": v["params"]});
                return limited(&echo.to_string(), 3).replace("exceeded,", "exceeded\\u002c");
            }
            if self.rate_limit == Some(Limited::ReadSocketAfterIoc) && self.iocs > 0 {
                self.rate_limit = None;
                let echo = serde_json::json!({"type": "get_user_orders", "params": v["params"]});
                return limited(&echo.to_string(), 3);
            }
            if self.rate_limit == Some(Limited::ReadSocketAfterSession) && self.session_ended() {
                self.rate_limit = None;
                let echo = serde_json::json!({"type": "get_user_orders", "params": v["params"]});
                return limited(&echo.to_string(), 1);
            }
        }
        let stale = match session {
            true => None,
            false => self.stale_of(&account, |s| &mut s.pages),
        };
        let mut open = stale.map_or_else(|| self.open_of(&account), |s| s.orders);
        if !session && self.page_order == PageOrder::NewestFirst {
            open.reverse();
        }
        let mut asked = v.clone();
        if self.stuck_pages {
            asked["params"]["offset"] = serde_json::json!(0);
        }
        let mut rows: Vec<Value> = paged(&open, &asked).iter().map(row).collect();
        if !session && self.blank_cid_after_session && self.session_ended() {
            for row in &mut rows {
                row["client_order_id"] = Value::String(String::new());
            }
        }
        let beside = (self.twap_beside.as_ref()).is_some_and(|on| *on != account);
        let twap = beside || stray == Some(PagerStray::Twap);
        let twaps = match !session && (self.twaps.contains(&account) || twap) {
            true => vec![serde_json::json!({"symbol": SYMBOL, "status": "ACTIVE"})],
            false => Vec::new(),
        };
        if stray == Some(PagerStray::Order) {
            let first = self.orders.iter().find(|o| o.account == account).cloned();
            let foreign = first.map(|first| Order {
                id: "77777777-7777-4777-8777-777777777777".to_owned(),
                cid: STRAY_CID.to_owned(),
                filled: Decimal::ZERO,
                state: State::Open,
                ..first
            });
            rows = foreign.iter().map(row).collect();
        }
        if stray == Some(PagerStray::Ended) {
            let ended = (self.orders.iter().rev())
                .find(|o| o.account == account && o.state == State::Cancelled)
                .map(|o| Order {
                    state: State::Open,
                    ..o.clone()
                });
            rows = ended.iter().map(row).collect();
        }
        serde_json::json!({"all_orders_response": {"orders": rows, "twaps": twaps}}).to_string()
    }

    /// The `get_user_trades` page `v` asks of `conn`'s account: its fills from `start_ts`.
    fn trades_page(&self, conn: usize, v: &Value) -> String {
        let account = self.account_of(conn);
        let start = v["params"]["start_ts"].as_i64().unwrap_or(0);
        // With earlier trades, start_ts is left unread, as QFEX production left it (FBC-qc6y).
        let start = if self.earlier_trades > 0 {
            i64::MIN
        } else {
            start
        };
        let fills = (self.fills.iter()).filter(|f| f.account == account && f.at >= start);
        let mut asked = v.clone();
        if self.stuck_trades {
            asked["params"]["offset"] = serde_json::json!(0);
        }
        let row = |f: &Filled| trade_row(f, self.unnamed.contains(&f.trade_id));
        let earlier = (0..self.earlier_trades).map(|n| {
            let mut row = serde_json::json!({
                "trade_id": format!("earlier-{n}"), "symbol": SYMBOL, "price": "100.00",
                "quantity": 1, "side": "BUY", "aggressor_side": "BUY",
                "order_id": format!("22222222-2222-4222-8222-{n:012x}"), "fee": 0.001,
                "order_type": "LIMIT", "tif": "GTC"
            });
            if self.earlier_unnumbered && n + 1 == self.earlier_trades {
                row.as_object_mut().expect("an object").remove("trade_id");
            }
            row
        });
        let history = self.history_rows();
        let rows: Vec<Value> = fills.map(row).chain(earlier).chain(history).collect();
        let rows = paged(&rows, &asked);
        serde_json::json!({"user_trades_response": rows}).to_string()
    }

    /// Every row of [`QfexModel::history`], in its order.
    fn history_rows(&self) -> Vec<Value> {
        let rows = self.history.iter().flat_map(|(order, trades)| {
            trades.iter().map(move |trade| {
                let mut row = serde_json::json!({
                    "trade_id": trade, "symbol": SYMBOL, "price": HISTORY_PRICE,
                    "quantity": Value::from_str(HISTORY_SIZE).expect("a number"), "side": "BUY",
                    "aggressor_side": "SELL", "order_id": order, "fee": 0.000913,
                    "order_type": "LIMIT", "tif": "GTC"
                });
                let members = row.as_object_mut().expect("an object");
                for (member, value) in [("order_id", order), ("trade_id", trade)] {
                    if value.is_empty() {
                        members.remove(member);
                    }
                }
                row
            })
        });
        rows.collect()
    }

    /// The answer to a page asked by order id on `conn`, `v` as written, `text` as sent (decision
    /// 0164 item 5, FBC-cz6w): the rows of [`QfexModel::history`] naming that order, from its
    /// offset, at most its limit, as QFEX's get_user_trades page documents its `order_id`,
    /// `offset` and `limit`, unless a knob says otherwise.
    fn trades_by_order(&mut self, conn: usize, v: &Value, text: &str) -> Vec<Frame> {
        let asked = self.by_order_asked;
        self.by_order_asked += 1;
        if let Some(hook) = self.on_by_order.take() {
            hook();
        }
        if self.rate_limit == Some(Limited::ByOrderPage(asked)) {
            self.rate_limit = None;
            return vec![Frame::text(limited(text, 1))];
        }
        if self.by_order_err == Some(asked) {
            let err = r#"{"type":"Err","error_code":"InvalidParameter","message":"synthetic""#;
            return vec![Frame::text(format!(r#"{err},"incoming_message":{text}}}"#))];
        }
        let id = v["params"]["order_id"].as_str().unwrap_or_default();
        let known = self.history.iter().any(|(order, _)| order == id);
        let every = self.by_order_ignores_id || (!known && self.never_placed_rows);
        if self.long_after_by_order {
            self.positions
                .values_mut()
                .for_each(|body| *body = LONG.to_owned());
        }
        let rows = self.history_rows().into_iter();
        let mut rows: Vec<Value> = rows.filter(|r| every || r["order_id"] == id).collect();
        if self.by_order_omits_last {
            rows.pop();
        }
        let mut at = v.clone();
        if self.by_order_ignores_offset {
            at["params"]["offset"] = serde_json::json!(0);
        }
        let rows = paged(&rows, &at);
        let page = match self.documented_envelope {
            true => serde_json::json!({"user_trades": rows, "count": rows.len()}),
            false => serde_json::json!({"user_trades_response": rows}),
        };
        let frame = Frame::text(page.to_string());
        if self.hold_by_order == Some(asked) {
            self.held.push((conn, frame));
            return Vec::new();
        }
        vec![frame]
    }

    /// The answer to a page of the probe's read of an account's trades before a session, asked
    /// from `start_ts` 0 (FBC-qc6y): as [`QfexModel::before_trades`] says, or as every page is.
    fn trades_before(&mut self, conn: usize, v: &Value) -> String {
        match self.before_trades {
            Some(BeforeTrades::Limited) => {
                self.before_trades = None;
                let echo = serde_json::json!({"type": "get_user_trades", "params": v["params"]});
                limited(&echo.to_string(), 1)
            }
            Some(BeforeTrades::Endless | BeforeTrades::Slow(_)) => endless_trades(v),
            None => self.trades_page(conn, v),
        }
    }

    /// A made-up order UUID, unique in the run.
    fn mint_id(&mut self) -> String {
        self.next_id += 1;
        format!("11111111-1111-4111-8111-{:012x}", self.next_id)
    }

    /// Whether trade socket `conn` opened alone: every trade socket before it closed by the
    /// client, no MDS connection and no `/refdata` read.
    fn alone(&self, conn: usize) -> bool {
        let Some((trade, mds)) = self.views.as_ref() else {
            return false;
        };
        let before = trade.connections();
        let closed = before[..conn].iter().all(|c| c.client_closed);
        let refdata = self.log.iter().any(|e| e.what == "GET /refdata");
        closed && mds.connections().is_empty() && !refdata
    }

    /// The answer to frame `frame` on MDS connection `conn`: the touch of each symbol a
    /// subscribe names, or an err with [`QfexModel::mds_err`].
    pub fn mds(&mut self, conn: usize, frame: &Frame) -> Responded {
        let v = parsed(frame)?;
        self.event(format!("mds {conn} {}", kind_of(&v)), None);
        if self.mds_silent {
            return Ok(Vec::new());
        }
        if self.mds_err {
            let err = r#"{"err":{"error_code":"ServerError","message":"synthetic text"}}"#;
            return Ok(vec![Frame::text(err)]);
        }
        let symbols = v["symbols"].as_array().cloned().unwrap_or_default();
        let named = symbols.iter().filter_map(Value::as_str);
        Ok(named.map(|s| Frame::text(self.touch.frame(s))).collect())
    }
}

/// `quantity` as a JSON number, exactly as written.
fn number(quantity: Decimal) -> Value {
    Value::Number(serde_json::Number::from_str(&quantity.normalize().to_string()).unwrap())
}

/// An HTTP answer of `status` with `body`.
fn status(status: u16, body: &str) -> HttpReply {
    HttpReply {
        status,
        body: body.as_bytes().to_vec(),
    }
}

/// A `RateLimited` err echoing `request`, its hint `secs` seconds, as QFEX's rate page shows one.
fn limited(request: &str, secs: u32) -> String {
    format!(
        r#"{{"type":"Err","error_code":"RateLimited","message":"Rate limit exceeded, retry after {secs} seconds","incoming_message":{request}}}"#
    )
}

/// A full `get_user_trades` page for `v`'s offset and limit ([`Endless::Trades`]): one row for
/// each place on the page, its trade, order and client ids made up from that place, so every
/// page differs from every other.
fn endless_trades(v: &Value) -> String {
    let offset = v["params"]["offset"].as_u64().unwrap_or(0);
    let limit = v["params"]["limit"].as_u64().unwrap_or(1000);
    let rows: Vec<Value> = (offset..offset + limit)
        .map(|n| {
            serde_json::json!({
                "trade_id": format!("endless-{n}"), "symbol": SYMBOL, "price": "100.00",
                "quantity": 1, "side": "BUY",
                "order_id": format!("44444444-4444-4444-8444-{n:012x}"),
                "client_order_id": format!("endless-{n}"), "fee": 0.001, "timestamp": 0,
                "order_type": "LIMIT", "tif": "GTC"
            })
        })
        .collect();
    serde_json::json!({"user_trades_response": rows}).to_string()
}

/// A full `GET /user/historic-orders` page for `req`'s `limit` and `offset` query members
/// ([`Endless::Historic`]): one ended order for each place on the page, its ids made up from
/// that place, so every page differs from every other.
fn endless_historic(req: &HttpRequest) -> String {
    let (offset, limit) = (
        query_number(req, "offset").unwrap_or(0),
        query_number(req, "limit").unwrap_or(1000),
    );
    let data: Vec<Value> = (offset..offset + limit)
        .map(|n| {
            serde_json::json!({
                "order_id": format!("44444444-4444-4444-8444-{n:012x}"),
                "client_order_id": format!("endless-{n}"), "terminal_status": "CANCELLED",
                "symbol": SYMBOL, "side": "BUY", "type": "LIMIT", "time_in_force": "GTC",
                "quantity": 1, "price": "100.00", "filled_qty": 0
            })
        })
        .collect();
    serde_json::json!({"count": data.len(), "data": data}).to_string()
}

/// The value of `req`'s query member `name`, as written.
fn query_value<'r>(req: &'r HttpRequest, name: &str) -> Option<&'r str> {
    let query = req.query.as_deref().unwrap_or_default();
    let found = query.split('&').find_map(|kv| kv.strip_prefix(name));
    found.and_then(|v| v.strip_prefix('='))
}

/// The whole number `req`'s query member `name` holds.
fn query_number(req: &HttpRequest, name: &str) -> Option<u64> {
    query_value(req, name).and_then(|v| v.parse::<u64>().ok())
}

/// A `GET /user/historic-orders` `start`, `YYYY-MM-DDTHH%3AMM%3ASSZ` as the probe writes it, in
/// Unix seconds, read with integer civil-date arithmetic of the model's own (Howard Hinnant's
/// `days_from_civil`), so the probe's writing of it is checked against another reading.
pub fn start_secs(text: &str) -> i64 {
    let text = text.replace("%3A", ":");
    assert_eq!((text.len(), &text[19..]), (20, "Z"), "{text}");
    let n = |at: usize, len: usize| text[at..at + len].parse::<i64>().expect("a start's digits");
    let (month, day) = (n(5, 2), n(8, 2));
    let year = n(0, 4) - i64::from(month <= 2);
    let era = year.div_euclid(400);
    let of_era = year - era * 400;
    let of_year = (153 * ((month + 9) % 12) + 2) / 5 + day - 1;
    let days = era * 146_097 + of_era * 365 + of_era / 4 - of_era / 100 + of_year - 719_468;
    days * 86_400 + n(11, 2) * 3600 + n(14, 2) * 60 + n(17, 2)
}

/// The items of `all` the page `v` asks for: from its `offset`, at most its `limit`.
fn paged<T: Clone>(all: &[T], v: &Value) -> Vec<T> {
    let offset = v["params"]["offset"].as_u64().unwrap_or(0);
    let limit = v["params"]["limit"].as_u64().unwrap_or(1000);
    let from = usize::try_from(offset).unwrap_or(usize::MAX);
    let take = usize::try_from(limit).unwrap_or(usize::MAX);
    all.iter().skip(from).take(take).cloned().collect()
}

/// The made-up `request_id` of the frames that answer `order`'s place, or, not `its_place`, of
/// those that answer a cancel of it, ours or the venue's own (decision 0177).
fn request_id(order: &Order, its_place: bool) -> String {
    let of = if its_place { 'a' } else { 'b' };
    let tail = &order.id[order.id.len() - 12..];
    format!("0000ffff-000{of}-4000-8000-{tail}")
}

/// `order`'s members as an `order_response` and a page's row both give them, its client id
/// among them with `cid`, a `CANCELLED` one's `request_id` a cancel's.
fn order_members(order: &Order, status: &str, cid: bool) -> Value {
    let mut members = serde_json::json!({
        "request_id": request_id(order, status != "CANCELLED"),
        "order_id": order.id, "symbol": SYMBOL, "status": status,
        "quantity": number(order.quantity), "price": order.price, "side": order.side,
        "type": order.kind, "time_in_force": order.tif, "user_id": USER_ID,
        "quantity_remaining": number(order.quantity - order.filled),
        "update_time": now_secs(), "trade_id": null
    });
    if cid {
        members["client_order_id"] = Value::String(order.cid.clone());
    }
    members
}

/// `order`'s `order_response` with `status`, naming its client id with `cid`.
fn order_response(order: &Order, status: &str, cid: bool) -> Frame {
    response(order_members(order, status, cid))
}

/// The `order_response` of `members`.
fn response(mut members: Value) -> Frame {
    members["take_profit"] = serde_json::json!(0.0);
    members["stop_loss"] = serde_json::json!(0.0);
    Frame::text(serde_json::json!({ "order_response": members }).to_string())
}

/// The `CANCELLED` `order_response` by which QFEX refuses `order`'s place, carrying the place's
/// own `request_id` (decision 0177 item 1) and naming its client id.
fn refused(order: &Order) -> Frame {
    let mut members = order_members(order, "CANCELLED", true);
    members["request_id"] = Value::String(request_id(order, true));
    response(members)
}

/// `order`'s `order_response` with `status`, its client id written as `echo` says
/// ([`QfexModel::ack_echo`]).
fn echoed(order: &Order, status: &str, echo: Echo) -> Frame {
    let mut members = order_members(order, status, false);
    members["take_profit"] = serde_json::json!(0.0);
    members["stop_loss"] = serde_json::json!(0.0);
    let cid = &order.cid;
    let written = match echo {
        Echo::Exact | Echo::Escaped => Some(Value::String(cid.clone())),
        Echo::Upper => Some(Value::String(cid.to_uppercase())),
        Echo::Absent => None,
        Echo::Null => Some(Value::Null),
        Echo::Empty => Some(Value::String(String::new())),
    };
    if let Some(written) = written {
        members["client_order_id"] = written;
    }
    let text = serde_json::json!({ "order_response": members }).to_string();
    let first = cid.chars().next().filter(|_| echo == Echo::Escaped);
    let text = match first {
        Some(first) => {
            let plain = format!(r#""client_order_id":"{cid}""#);
            let rest = &cid[first.len_utf8()..];
            let escaped = format!(r#""client_order_id":"\u{:04x}{rest}""#, u32::from(first));
            text.replacen(&plain, &escaped, 1)
        }
        None => text,
    };
    Frame::text(text)
}

/// `order`'s row on a `get_user_orders` page.
fn row(order: &Order) -> Value {
    order_members(order, "ACK", true)
}

/// `filled`'s `fill_response` as a taker's ([`AloCross::Fills`]), naming its client id: its
/// `aggressor_side` its own side.
fn taker_fill(filled: &Filled) -> Frame {
    let Frame::Text(text) = fill_response(filled, true) else {
        unreachable!("a text frame")
    };
    let mut v: Value = serde_json::from_str(&text).expect("the model's own frame");
    v["fill_response"]["execution_type"] = Value::String("TAKER".to_owned());
    v["fill_response"]["aggressor_side"] = Value::String(filled.order.side.clone());
    Frame::text(v.to_string())
}

/// `filled`'s `fill_response`, a maker's, naming the order's client id with `cid`.
fn fill_response(filled: &Filled, cid: bool) -> Frame {
    let order = &filled.order;
    let mut members = serde_json::json!({
        "trade_id": filled.trade_id, "user_id": USER_ID, "symbol": SYMBOL,
        "price": order.price, "quantity": number(filled.quantity), "side": order.side,
        "aggressor_side": if order.side == "BUY" { "SELL" } else { "BUY" },
        "order_id": order.id, "fee": 0.001, "order_type": order.kind, "tif": order.tif,
        "order_price": order.price, "remaining_quantity": number(order.quantity - order.filled),
        "take_profit": 0.0,
        "stop_loss": 0.0, "execution_type": "MAKER", "timestamp": filled.at, "realised_pnl": 0.0
    });
    if cid {
        members["client_order_id"] = Value::String(order.cid.clone());
    }
    Frame::text(serde_json::json!({ "fill_response": members }).to_string())
}

/// `filled`'s row on a `get_user_trades` page, with neither order id when `unnamed`.
fn trade_row(filled: &Filled, unnamed: bool) -> Value {
    let order = &filled.order;
    let mut row = serde_json::json!({
        "trade_id": filled.trade_id, "symbol": SYMBOL, "price": order.price,
        "quantity": number(filled.quantity), "side": order.side, "order_id": order.id,
        "client_order_id": order.cid, "fee": 0.001, "timestamp": filled.at,
        "order_type": order.kind, "tif": order.tif
    });
    if unnamed {
        let members = row.as_object_mut().expect("an object");
        members.remove("order_id");
        members.remove("client_order_id");
    }
    row
}

/// A frame as JSON, refused when it is not a JSON text frame.
fn parsed(frame: &Frame) -> Result<Value, String> {
    let Frame::Text(text) = frame else {
        return Err("a binary frame".to_owned());
    };
    serde_json::from_str(text).map_err(|e| e.to_string())
}

/// A frame's `type`, `none` when it has none.
fn kind_of(v: &Value) -> String {
    v["type"].as_str().unwrap_or("none").to_owned()
}

// ----- FBC-ydat: how the model orders what it pushes and holds -----

/// The variable that makes the model's ordered pushes, and the stub's record of each trade
/// connection's close, late by its whole number of milliseconds (FBC-ydat).
pub const LATE_VAR: &str = "FBC_PROBE_TEST_LATE_MS";

/// The variable that, at 1, turns off every ordering FBC-ydat adds.
pub const UNORDERED_VAR: &str = "FBC_PROBE_TEST_UNORDERED";

/// The longest any wait an ordering makes holds the paused clock, in wall time: a wait that
/// never ends then lets time move, so its test fails instead of hanging.
const WATCHDOG: Duration = Duration::from_secs(60);

/// How the model orders what it pushes and holds (FBC-ydat): the default orders every case;
/// [`UNORDERED_VAR`] at 1 turns each ordering off, and [`LATE_VAR`] at `n` makes the model's
/// ordered pushes, and the stub's record of each trade connection's close, `n` ms late. Both are
/// read once a process, so a whole-binary run flips every case at once; a test cannot set them
/// for itself. Unset, as CI and the check leave them, every test runs ordered with no lateness.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Ordering {
    /// Whether the model orders: a push waits for the client's read of it, and a gate holds the
    /// answers behind a push until then.
    pub ordered: bool,
    /// How late the model's ordered pushes, and the stub's record of each trade connection's
    /// close, are.
    pub late: Option<Duration>,
}

impl Default for Ordering {
    fn default() -> Ordering {
        Ordering {
            ordered: true,
            late: None,
        }
    }
}

impl Ordering {
    /// The ordering the two variables' values give, `None` for one unset, or why a value is
    /// refused, naming its variable and never the value.
    pub fn parse(late: Option<&str>, unordered: Option<&str>) -> Result<Ordering, String> {
        let late = match late.map(str::parse::<u64>) {
            None => None,
            Some(Ok(ms @ 1..)) => Some(Duration::from_millis(ms)),
            Some(_) => {
                let why = "takes a whole number of milliseconds above zero, or is unset";
                return Err(format!("{LATE_VAR} {why}"));
            }
        };
        let ordered = match unordered {
            None => true,
            Some("1") => false,
            Some(_) => return Err(format!("{UNORDERED_VAR} takes 1, or is unset")),
        };
        Ok(Ordering { ordered, late })
    }

    /// The ordering this process's variables give, read once; panics on a value
    /// [`Ordering::parse`] refuses.
    pub fn from_env() -> Ordering {
        static READ: std::sync::OnceLock<Ordering> = std::sync::OnceLock::new();
        *READ.get_or_init(|| {
            // A value that is not Unicode is read as one no rule takes.
            let var = |name: &str| match std::env::var(name) {
                Ok(value) => Some(value),
                Err(std::env::VarError::NotPresent) => None,
                Err(std::env::VarError::NotUnicode(_)) => Some(String::new()),
            };
            let (late, unordered) = (var(LATE_VAR), var(UNORDERED_VAR));
            Ordering::parse(late.as_deref(), unordered.as_deref())
                .unwrap_or_else(|why| panic!("{why}"))
        })
    }
}

/// A lateness: a wait of wall time on a thread of its own (FBC-ydat). It never holds the paused
/// clock, so an unordered run's clock can run past it.
pub(super) struct Late;

impl Late {
    /// Resolves once `late` of wall time has passed from this call.
    pub(super) fn wait(late: Duration) -> impl Future<Output = ()> + Send + 'static {
        let (done, waited) = tokio::sync::oneshot::channel();
        std::thread::spawn(move || {
            std::thread::sleep(late);
            let _ = done.send(());
        });
        async move {
            let _ = waited.await;
        }
    }
}

/// Holds tokio's paused clock while an ordering waits (FBC-ydat): a blocking task, which keeps
/// the clock from moving by itself, polling every millisecond what ends the wait, for
/// [`WATCHDOG`] of wall time at most.
pub(super) struct Inhibit;

impl Inhibit {
    /// Holds the clock until `flag` is set.
    pub(super) fn until(flag: Arc<AtomicBool>) {
        Inhibit::polling(move || flag.load(SeqCst));
    }

    /// Holds the clock until connection `k`'s record in `view` shows its client's close frame
    /// or its end.
    pub(super) fn until_ended(view: ConnectionsView, k: usize) {
        Inhibit::polling(move || {
            let record = view.connections().get(k).cloned();
            record.is_some_and(|c| c.client_closed || !c.open)
        });
    }

    fn polling(done: impl Fn() -> bool + Send + 'static) {
        tokio::task::spawn_blocking(move || {
            let began = std::time::Instant::now();
            while !done() && began.elapsed() < WATCHDOG {
                std::thread::sleep(Duration::from_millis(1));
            }
        });
    }
}

/// Sets its flag when dropped, so the [`Inhibit`] on that flag ends however the task holding it
/// ends, its drop at the runtime's shutdown included.
pub(super) struct Release(Arc<AtomicBool>);

impl Release {
    /// A release whose flag an [`Inhibit`] holds the paused clock on until it drops.
    pub(super) fn inhibiting() -> Release {
        let flag = Arc::new(AtomicBool::new(false));
        Inhibit::until(Arc::clone(&flag));
        Release(flag)
    }

    /// [`Release::inhibiting`] when `ordering` orders, [`Release::free`] otherwise.
    pub(super) fn of(ordering: Ordering) -> Release {
        match ordering.ordered {
            true => Release::inhibiting(),
            false => Release::free(),
        }
    }

    /// A release whose flag nothing waits on.
    fn free() -> Release {
        Release(Arc::new(AtomicBool::new(false)))
    }

    /// Its flag, set once it dropped.
    fn flag(&self) -> Arc<AtomicBool> {
        Arc::clone(&self.0)
    }
}

impl Drop for Release {
    fn drop(&mut self) {
        self.0.store(true, SeqCst);
    }
}

/// The connections `view` shows open, in accept order.
fn open_on(view: &ConnectionsView) -> Vec<usize> {
    let records = view.connections().into_iter().enumerate();
    records.filter(|(_, c)| c.open).map(|(n, _)| n).collect()
}

/// Starts pushing `frames`, then a close with `close`, on each of `conns` through `pusher`, as
/// `ordering` says ([`pushed`]), in a task of its own; ordered, the paused clock is held from now
/// until it is done. The flag returned is set once it is done.
pub(super) fn push_ordered(
    pusher: Pusher,
    ordering: Ordering,
    conns: Vec<usize>,
    frames: Vec<Frame>,
    close: bool,
) -> Arc<AtomicBool> {
    let release = Release::of(ordering);
    let flag = release.flag();
    tokio::spawn(async move {
        let _release = release;
        pushed(&pusher, ordering, &conns, frames, close).await;
    });
    flag
}

/// Pushes `frames`, then a close with `close`, on each of `conns` through `pusher`, after
/// `ordering`'s lateness when one is set; ordered, it then asks a barrier on each and waits for
/// it, from this task, after its pushes: the client's pong says it read them (FBC-4ptk). A push
/// or a barrier refused, the connection closed, orders nothing more and fails nothing.
async fn pushed(
    pusher: &Pusher,
    ordering: Ordering,
    conns: &[usize],
    frames: Vec<Frame>,
    close: bool,
) {
    if let Some(late) = ordering.late {
        Late::wait(late).await;
    }
    for &conn in conns {
        for frame in &frames {
            let _ = pusher.push(conn, frame.clone()).await;
        }
        if close {
            let _ = pusher.close(conn).await;
        }
    }
    if ordering.ordered {
        for &conn in conns {
            let _ = pusher.barrier(conn).await;
        }
    }
}

/// The answers the model holds back on its trade connections while a gate holds them
/// (FBC-ydat): each such connection's count of gates holding it and its answers, in order.
#[derive(Debug, Default)]
pub(super) struct Deferred {
    held: HashMap<usize, (usize, VecDeque<Frame>)>,
    /// How many read gates are open ([`QfexModel::gate_reads`]).
    pub(super) reads_gated: usize,
    /// The connections those gates hold, each once, in the order first held.
    reads_held: Vec<usize>,
}

impl Deferred {
    /// Whether no gate holds any connection, nothing held back.
    pub(super) fn is_empty(&self) -> bool {
        self.held.is_empty()
    }

    /// While a read gate is open, that gate holds `conn` too, once.
    pub(super) fn gate_read(&mut self, conn: usize) {
        if self.reads_gated > 0 && !self.reads_held.contains(&conn) {
            self.hold(conn);
            self.reads_held.push(conn);
        }
    }

    /// One read gate closes: once none is open, each connection they held is let go
    /// ([`Deferred::release`]), in the order first held.
    pub(super) async fn open_reads(deferred: &Mutex<Deferred>, trade: &Pusher) {
        let held = {
            let mut gates = deferred.lock().unwrap();
            gates.reads_gated -= 1;
            if gates.reads_gated > 0 {
                return;
            }
            std::mem::take(&mut gates.reads_held)
        };
        for conn in held {
            Deferred::release(deferred, trade, conn).await;
        }
    }

    /// Until no gate holds `conn`, every answer held there sent: a push on `conn` from then on
    /// follows them.
    pub(super) async fn let_go(deferred: &Mutex<Deferred>, conn: usize) {
        let held = || deferred.lock().unwrap().held.contains_key(&conn);
        if held() {
            super::until("a held connection let go", || !held()).await;
        }
    }

    /// One more gate holds `conn`.
    pub(super) fn hold(&mut self, conn: usize) {
        self.held.entry(conn).or_default().0 += 1;
    }

    /// `answer`, `conn`'s, to send now: all of it when nothing holds `conn`, and otherwise none,
    /// held behind what `conn` holds already.
    pub(super) fn hold_back(&mut self, conn: usize, answer: Vec<Frame>) -> Vec<Frame> {
        match self.held.get_mut(&conn) {
            Some((_, queue)) => {
                queue.extend(answer);
                Vec::new()
            }
            None => answer,
        }
    }

    /// One gate on `conn` ends: once none holds it, what it held is sent through `trade` in
    /// order, and the answers computed meanwhile behind it, before `conn` is let go, so an answer
    /// sent at once afterwards follows every one held.
    pub(super) async fn release(deferred: &Mutex<Deferred>, trade: &Pusher, conn: usize) {
        let mut gate = true;
        loop {
            let sent: Vec<Frame> = {
                let mut held = deferred.lock().unwrap();
                let Some((gates, queue)) = held.held.get_mut(&conn) else {
                    return;
                };
                if std::mem::take(&mut gate) {
                    *gates -= 1;
                }
                if *gates > 0 {
                    return;
                }
                if queue.is_empty() {
                    held.held.remove(&conn);
                    return;
                }
                queue.drain(..).collect()
            };
            for frame in sent {
                let _ = trade.push(conn, frame).await;
            }
        }
    }
}

/// What the probe printed, shared with the model, which stamps each event with it.
#[derive(Clone, Default)]
pub struct Printed(Arc<Mutex<Vec<u8>>>);

impl Printed {
    /// Everything printed so far.
    pub fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}

impl std::io::Write for Printed {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// The model, running: its trade and REST stub and its MDS stub, each on a serving script, and,
/// with [`QfexModel::mds_pings`], the relay the MDS is reached through; the REST relay
/// ([`RestRelay`]) the probe reads REST through, and, with a lateness ([`Ordering::late`]), the
/// relay the trade sockets are reached through ([`TransitRelay`]).
pub struct Venue {
    pub trade: StubServer,
    pub mds: StubServer,
    pub relay: Option<super::mds_pings::Relay>,
    pub rest: RestRelay,
    pub transit: Option<TransitRelay>,
    pub model: Arc<Mutex<QfexModel>>,
}

impl Venue {
    /// `model`, served, ordered as this process's variables say ([`Ordering::from_env`]).
    pub async fn start(mut model: QfexModel) -> Venue {
        let ordering = Ordering::from_env();
        model.ordering = ordering;
        let model = Arc::new(Mutex::new(model));
        let m = Arc::clone(&model);
        let (script, push) = WsScript::serving(move |conn| {
            let (m, held) = (Arc::clone(&m), Arc::clone(&m));
            let answer = Responder::new(move |frame| m.lock().unwrap().trade(conn, frame));
            match ordering.ordered {
                true => answer.hold_first(move |_| held.lock().unwrap().hold_for(conn)),
                false => answer,
            }
        });
        model.lock().unwrap().pusher = Some(push);
        let mut router = HttpRouter::new();
        for path in [
            "/refdata",
            "/user/positions",
            "/user/subaccounts",
            "/user/historic-orders",
        ] {
            let m = Arc::clone(&model);
            let answer = move |req: &HttpRequest| m.lock().unwrap().rest(req);
            router = router.route_fn(Method::GET, PathPattern::exact(path), answer);
        }
        let trade = StubServer::start(script, router).await.unwrap();
        let m = Arc::clone(&model);
        let (script, push) = WsScript::serving(move |conn| {
            let m = Arc::clone(&m);
            Responder::new(move |frame| m.lock().unwrap().mds(conn, frame))
        });
        model.lock().unwrap().mds_pusher = Some(push);
        let mds = StubServer::start(script, HttpRouter::new()).await.unwrap();
        model.lock().unwrap().views = Some((trade.connections_view(), mds.connections_view()));
        let pings = model.lock().unwrap().mds_pings;
        let relay = match pings {
            Some(pings) => {
                let upstream = mds.ws_url("").trim_start_matches("ws://").parse().unwrap();
                let m = Arc::clone(&model);
                let touch = move || m.lock().unwrap().touch.frame(SYMBOL);
                Some(super::mds_pings::Relay::start(upstream, pings, touch).await)
            }
            None => None,
        };
        let rest = RestRelay::start(&trade, Arc::clone(&model)).await;
        let transit = match ordering.late {
            Some(late) => Some(TransitRelay::start(&trade, late, ordering).await),
            None => None,
        };
        Venue {
            trade,
            mds,
            relay,
            rest,
            transit,
            model,
        }
    }

    /// The trade origin the probe connects to: [`TransitRelay`]'s with a lateness, the trade
    /// stub's otherwise.
    pub fn trade_url(&self) -> String {
        match &self.transit {
            Some(transit) => transit.url(),
            None => self.trade.ws_url(""),
        }
    }

    /// Waits for trade connection `conn`'s client to read every frame the stub sent it so far:
    /// true once its pong to a barrier came, false when the connection ended first; unordered,
    /// true at once, waiting for nothing (FBC-ydat).
    pub async fn barrier_trade(&self, conn: usize) -> bool {
        let (ordered, pusher) = {
            let model = self.model.lock().unwrap();
            (model.ordering.ordered, model.pusher.clone())
        };
        !ordered || pusher.expect("the stub is up").barrier(conn).await
    }

    /// Waits until every trade and MDS connection's record shows its end: with a lateness, the
    /// record of the last connection a run closed can come after the run (FBC-ydat).
    pub async fn records_settled(&self) {
        let ended = |records: Vec<fbc_conformance::ConnRecord>| records.iter().all(|c| !c.open);
        let settled = || ended(self.trade.connections()) && ended(self.mds.connections());
        super::until("every connection's end recorded", settled).await;
    }

    /// The REST origin the probe reads: [`RestRelay`]'s.
    pub fn rest_url(&self) -> String {
        format!("http://{}", self.rest.addr)
    }

    /// When each `GET /user/historic-orders` came, before [`QfexModel::historic_delay`]'s delay,
    /// and whether an armed connection's drop had been seen by then; none without that delay.
    pub fn historic_came(&self) -> Vec<(tokio::time::Instant, bool)> {
        self.model.lock().unwrap().historic_came.clone()
    }

    /// The MDS origin the probe connects to: the relay's with [`QfexModel::mds_pings`], the MDS
    /// stub's otherwise.
    pub fn mds_url(&self) -> String {
        match &self.relay {
            Some(relay) => relay.url(),
            None => self.mds.ws_url(""),
        }
    }

    /// What the relay sent and heard on each MDS connection ([`super::mds_pings::Pinged`]): none
    /// without one.
    pub fn pinged(&self) -> Vec<super::mds_pings::Pinged> {
        (self.relay.as_ref()).map_or_else(Vec::new, super::mds_pings::Relay::pinged)
    }

    /// Whether an answer [`QfexModel::hold_page`] or another knob held waits to be released.
    pub fn holding(&self) -> bool {
        !self.model.lock().unwrap().held.is_empty()
    }

    /// How this model orders what it pushes and holds ([`Ordering::from_env`]).
    pub fn ordering(&self) -> Ordering {
        self.model.lock().unwrap().ordering
    }

    /// How many of the model's timed pushes are done ([`QfexModel::timed_read`]): ordered, read
    /// by their client.
    pub fn timed_read(&self) -> usize {
        let read = Arc::clone(&self.model.lock().unwrap().timed_read);
        read.load(SeqCst)
    }

    /// How many timed pushes the model has set ([`QfexModel::timed_set`]).
    pub fn timed_set(&self) -> usize {
        let set = Arc::clone(&self.model.lock().unwrap().timed_set);
        set.load(SeqCst)
    }

    /// Whether the trade stub has written every answer the model computed so far, none held
    /// back ([`Deferred`]): it counts a data frame played once every frame of its answer was
    /// written (FBC-ydat).
    pub fn answers_written(&self) -> bool {
        let model = self.model.lock().unwrap();
        let held = model.deferred.lock().unwrap().is_empty();
        held && self.trade.played() >= model.trade_frames
    }

    /// Every request and connection the model saw, in order.
    pub fn log(&self) -> Vec<Event> {
        self.model.lock().unwrap().log.clone()
    }

    /// Sends each answer [`QfexModel::hold_trades`], [`QfexModel::resync_page_held`],
    /// [`QfexModel::hold_page`], [`QfexModel::hold_cancel`] and [`QfexModel::hold_ioc_sell`] held,
    /// in order, on its connection, then closes each connection whose close
    /// [`QfexModel::hold_cancel`] or [`QfexModel::hold_ioc_sell`] held.
    pub async fn release_held(&self) {
        let (held, closes, pusher, deferred) = {
            let mut model = self.model.lock().unwrap();
            let held = std::mem::take(&mut model.held);
            let closes = std::mem::take(&mut model.held_closes);
            (
                held,
                closes,
                model.pusher.clone(),
                Arc::clone(&model.deferred),
            )
        };
        let pusher = pusher.expect("the stub is up");
        for (conn, frame) in held {
            Deferred::let_go(&deferred, conn).await;
            let _ = pusher.push(conn, frame).await;
        }
        for conn in closes {
            let _ = pusher.close(conn).await;
        }
    }

    /// What the probe printed.
    pub fn printed(&self) -> Printed {
        self.model.lock().unwrap().printed.clone()
    }

    /// Asserts neither stub failed an answer: every frame the probe sent was one the model
    /// answers.
    pub fn assert_served(&self) {
        assert!(
            self.trade.failures().is_empty(),
            "{:?}",
            self.trade.failures()
        );
        assert!(self.mds.failures().is_empty(), "{:?}", self.mds.failures());
    }
}

/// The relay the probe reads REST through, on a loopback port of its own in front of the trade
/// stub's REST: it connects to the stub as it accepts each connection, one at a time, so the stub
/// numbers the requests in the order the probe made them; reads each request's head; holds it
/// while [`QfexModel::rest_held`] says, the paused clock held meanwhile (FBC-ydat); holds a `GET
/// /user/historic-orders` back for [`QfexModel::historic_delay`], recording when it came
/// (FBC-wwoo); and then hands the request and everything after it on to the stub byte for byte,
/// and the stub's answer back. fbc-conformance's REST rules answer at once, and it stays as it
/// is, so the holds are this relay's. It listens and connects on 127.0.0.1 alone.
pub struct RestRelay {
    addr: std::net::SocketAddr,
    accepting: tokio::task::JoinHandle<()>,
}

impl RestRelay {
    /// The relay in front of `trade`'s REST, holding requests as `model` says.
    async fn start(trade: &StubServer, model: Arc<Mutex<QfexModel>>) -> Self {
        let upstream = trade.http_url("");
        let upstream = upstream.trim_start_matches("http://").trim_end_matches('/');
        let upstream: std::net::SocketAddr = upstream.parse().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accepting = tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let Ok(stub) = tokio::net::TcpStream::connect(upstream).await else {
                    continue;
                };
                let model = Arc::clone(&model);
                tokio::spawn(RestRelay::relay(client, stub, model));
            }
        });
        RestRelay { addr, accepting }
    }

    /// One connection: its head read, held as the model says, then relayed.
    async fn relay(
        mut client: tokio::net::TcpStream,
        mut stub: tokio::net::TcpStream,
        model: Arc<Mutex<QfexModel>>,
    ) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut head = Vec::new();
        while !head.windows(4).any(|w| w == b"\r\n\r\n") {
            let mut chunk = [0u8; 1024];
            match client.read(&mut chunk).await {
                Ok(0) | Err(_) => return,
                Ok(n) => head.extend_from_slice(&chunk[..n]),
            }
        }
        RestRelay::unheld(&model).await;
        let delay = model.lock().unwrap().historic_delay;
        if let Some(delay) = delay.filter(|_| head.starts_with(b"GET /user/historic-orders")) {
            {
                let mut m = model.lock().unwrap();
                let dropped = m.dropped();
                m.historic_came.push((tokio::time::Instant::now(), dropped));
            }
            tokio::time::sleep(delay).await;
        }
        if stub.write_all(&head).await.is_ok() {
            let _ = tokio::io::copy_bidirectional(&mut client, &mut stub).await;
        }
    }

    /// Resolves once [`QfexModel::rest_held`] is false, the paused clock held meanwhile; panics
    /// after [`WATCHDOG`] of wall time, so a hold that never ends fails its test.
    async fn unheld(model: &Mutex<QfexModel>) {
        if !model.lock().unwrap().rest_held() {
            return;
        }
        let _release = Release::inhibiting();
        let began = std::time::Instant::now();
        while model.lock().unwrap().rest_held() {
            assert!(
                began.elapsed() < WATCHDOG,
                "a REST read held past the watchdog"
            );
            // A millisecond of wall time on a blocking task, which holds the paused clock too.
            let tick = || std::thread::sleep(Duration::from_millis(1));
            let _ = tokio::task::spawn_blocking(tick).await;
        }
    }
}

impl Drop for RestRelay {
    fn drop(&mut self) {
        self.accepting.abort();
    }
}

/// The relay the probe reaches the trade stub's sockets through when a lateness is set
/// ([`Ordering::late`], FBC-ydat), on a loopback port of its own: it accepts one client,
/// connects to the stub and sets `TCP_NODELAY` on both sockets before it accepts the next, so the
/// stub numbers its connections in the client's order, and hands every byte on both ways at
/// once, but for the client's close frame and the end of what the client sends, each held back
/// the lateness first: so the stub records each close of the client's that much late. Where the
/// model orders, the hold is a blocking task, which holds the paused clock meanwhile, as
/// [`pushed`]'s lateness does under [`Release::inhibiting`]; unordered, it is [`Late::wait`],
/// which holds nothing, so a paused clock runs ahead whenever the runtime idles while the record
/// is late, as it would with nothing ordering it. It listens and connects on 127.0.0.1 alone.
///
/// Built [`TransitRelay::ordered`], it also orders what the lateness would reorder: before it
/// hands on a frame of a connection it is told to order, it reads, never waiting, what the
/// client has sent on each earlier one, and waits until the stub's record shows the close of
/// each that holds the client's close frame or its end, so the stub records every close the
/// client sent before that frame before the frame itself, as the client sent them (a close the
/// client sent first is in the relay's socket before the later frame, both on loopback).
pub struct TransitRelay {
    addr: std::net::SocketAddr,
    accepting: tokio::task::JoinHandle<()>,
}

/// What an ordering relay keeps: the stub's record and each connection's way up, in accept
/// order, which is the stub's.
struct RelayOrder {
    view: ConnectionsView,
    ups: std::sync::Mutex<Vec<Arc<Upward>>>,
    /// The connections whose frames it orders, from 0: those a stub's responder judges by the
    /// closes it recorded, never one behind a connection the stub stopped reading.
    judged: Vec<usize>,
}

/// One connection's bytes from the client, read by its own task and, never waiting, by a later
/// connection's ([`Upward::closes`]).
struct Upward {
    rd: tokio::net::tcp::OwnedReadHalf,
    read: std::sync::Mutex<Taken>,
    woken: tokio::sync::Notify,
}

/// What a connection's client sent that its task has not handed on yet.
#[derive(Default)]
struct Taken {
    bytes: Vec<u8>,
    /// The client's end was read.
    ended: bool,
    /// The upgrade request was handed on, so `bytes` begins at a frame.
    upgraded: bool,
    /// A close frame or the end was taken to hand on.
    closing: bool,
}

impl Upward {
    /// Reads what the client has sent so far, never waiting.
    fn drain(&self, taken: &mut Taken) {
        let mut chunk = [0u8; 4096];
        while !taken.ended {
            match self.rd.try_read(&mut chunk) {
                Ok(0) => taken.ended = true,
                Ok(got) => taken.bytes.extend_from_slice(&chunk[..got]),
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(_) => taken.ended = true,
            }
        }
    }

    /// Whether the client's close frame or its end is among what it has sent so far; its task
    /// is woken to hand on what was read here.
    fn closes(&self) -> bool {
        use super::mds_pings::{CLOSE, head_end, parse};
        let mut taken = self.read.lock().unwrap();
        self.drain(&mut taken);
        let mut at = match taken.upgraded {
            true => Some(0),
            false => head_end(&taken.bytes),
        };
        let mut closes = taken.closing || taken.ended;
        while let Some(frame) = at.and_then(|a| parse(&taken.bytes[a..])) {
            closes |= frame.opcode == CLOSE;
            at = at.map(|a| a + frame.len);
        }
        drop(taken);
        self.woken.notify_one();
        closes
    }
}

impl RelayOrder {
    /// Until the stub's record shows the close of every connection before the `n`th that holds
    /// the client's close frame or its end, on a blocking task, so the paused clock holds, for
    /// [`WATCHDOG`] of wall time at most.
    async fn earlier_closes_recorded(&self, n: usize) {
        let ups: Vec<Arc<Upward>> = self.ups.lock().unwrap()[..n].to_vec();
        let closing: Vec<usize> = (0..n).filter(|k| ups[*k].closes()).collect();
        let recorded = move |view: &ConnectionsView| {
            let conns = view.connections();
            let shown = |k: &usize| conns.get(*k).is_some_and(|c| c.client_closed || !c.open);
            closing.iter().all(shown)
        };
        if recorded(&self.view) {
            return;
        }
        let view = self.view.clone();
        let waited = tokio::task::spawn_blocking(move || {
            let began = std::time::Instant::now();
            while !recorded(&view) && began.elapsed() < WATCHDOG {
                std::thread::sleep(Duration::from_millis(1));
            }
        });
        let _ = waited.await;
    }
}

impl TransitRelay {
    /// The relay in front of `trade`'s sockets, holding each close of the client's `late`, the
    /// paused clock held meanwhile where `ordering` orders.
    pub(super) async fn start(trade: &StubServer, late: Duration, ordering: Ordering) -> Self {
        TransitRelay::with(trade, late, ordering.ordered, None).await
    }

    /// The relay in front of `trade`'s sockets, holding each close of the client's `late`, that
    /// orders each frame of the `judged` connections behind the closes the client sent before
    /// it, as the stub records them.
    pub(super) async fn ordered(trade: &StubServer, late: Duration, judged: Vec<usize>) -> Self {
        let order = RelayOrder {
            view: trade.connections_view(),
            ups: std::sync::Mutex::default(),
            judged,
        };
        TransitRelay::with(trade, late, true, Some(Arc::new(order))).await
    }

    async fn with(
        trade: &StubServer,
        late: Duration,
        hold_clock: bool,
        order: Option<Arc<RelayOrder>>,
    ) -> Self {
        let upstream = trade.ws_url("");
        let upstream = upstream.trim_start_matches("ws://").trim_end_matches('/');
        let upstream: std::net::SocketAddr = upstream.parse().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let accepting = tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let Ok(stub) = tokio::net::TcpStream::connect(upstream).await else {
                    continue;
                };
                let _ = (client.set_nodelay(true), stub.set_nodelay(true));
                let (rd, client_wr) = client.into_split();
                let up = Arc::new(Upward {
                    rd,
                    read: std::sync::Mutex::default(),
                    woken: tokio::sync::Notify::new(),
                });
                let at = match &order {
                    Some(order) => {
                        let mut ups = order.ups.lock().unwrap();
                        ups.push(Arc::clone(&up));
                        let n = ups.len() - 1;
                        order.judged.contains(&n).then(|| (Arc::clone(order), n))
                    }
                    None => None,
                };
                let late = (late, hold_clock);
                tokio::spawn(TransitRelay::relay(up, client_wr, stub, late, at));
            }
        });
        TransitRelay { addr, accepting }
    }

    /// Its `ws://` origin.
    pub fn url(&self) -> String {
        format!("ws://{}", self.addr)
    }

    /// One connection, both ways, until both ends ended: the client's upgrade request handed
    /// on as it came, then its frames, each whole, its close frame and its end held `late`'s
    /// lateness (the paused clock held meanwhile when it says so), and, where the relay orders
    /// (`at`, the order and this connection's place in it), each frame behind the earlier
    /// connections' closes the client sent before it.
    async fn relay(
        up: Arc<Upward>,
        mut client_wr: tokio::net::tcp::OwnedWriteHalf,
        stub: tokio::net::TcpStream,
        (late, hold_clock): (Duration, bool),
        at: Option<(Arc<RelayOrder>, usize)>,
    ) {
        use super::mds_pings::{CLOSE, head_end, parse};
        use tokio::io::AsyncWriteExt;
        let (mut stub_rd, mut stub_wr) = stub.into_split();
        let held = || async move {
            match (late.is_zero(), hold_clock) {
                (true, _) => {}
                (false, true) => {
                    let _ = tokio::task::spawn_blocking(move || std::thread::sleep(late)).await;
                }
                (false, false) => Late::wait(late).await,
            }
        };
        let upward = async move {
            loop {
                // What can be handed on now, in order, each a frame (a close frame or not) or
                // the upgrade request; then whether the client's end was read.
                let mut out: Vec<(Vec<u8>, Option<bool>)> = Vec::new();
                let ended = {
                    let mut taken = up.read.lock().unwrap();
                    up.drain(&mut taken);
                    if !taken.upgraded
                        && let Some(end) = head_end(&taken.bytes)
                    {
                        out.push((taken.bytes.drain(..end).collect(), None));
                        taken.upgraded = true;
                    }
                    while let Some(frame) = parse(&taken.bytes).filter(|_| taken.upgraded) {
                        let close = frame.opcode == CLOSE;
                        taken.closing |= close;
                        out.push((taken.bytes.drain(..frame.len).collect(), Some(close)));
                    }
                    taken.closing |= taken.ended;
                    taken.ended
                };
                for (bytes, frame) in out {
                    if let (Some((order, n)), Some(_)) = (&at, frame) {
                        order.earlier_closes_recorded(*n).await;
                    }
                    if frame == Some(true) {
                        held().await;
                    }
                    if stub_wr.write_all(&bytes).await.is_err() {
                        return;
                    }
                }
                if ended {
                    held().await;
                    let _ = stub_wr.shutdown().await;
                    return;
                }
                tokio::select! {
                    _ = up.rd.readable() => {}
                    _ = up.woken.notified() => {}
                }
            }
        };
        let down = async move {
            let _ = tokio::io::copy(&mut stub_rd, &mut client_wr).await;
            let _ = client_wr.shutdown().await;
        };
        tokio::join!(upward, down);
    }
}

impl Drop for TransitRelay {
    fn drop(&mut self) {
        self.accepting.abort();
    }
}
