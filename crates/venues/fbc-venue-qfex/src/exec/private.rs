//! QFEX's private state frames. The shapes are QFEX's trade AsyncAPI
//! (<https://docs.qfex.com/websocket/trade.yaml>): `order_response` (`OrderResponse`),
//! `fill_response` (`FillResponse`), `all_orders_response`, the trade history pages and
//! `position_response` (`PositionPayload`). Every number is read from its own text, exactly,
//! never through `f64` (FBC-zeb0 (c)); a balance's alone is cut to the nano ([`balance`]).
//!
//! The recording-only codec only inspects them ([`inspect`], [`PrivateState`]), and each still ends
//! its epoch there (FBC-zeb0). Under either probe mode (decision 0143 item 4), and with none
//! (FBC-aecm, decision 0163 item 3), the codec decodes them ([`decode`], FBC-jxau, decision 0132
//! items 5 and 8): an `order_response` into an order update with what may answer a place
//! ([`Echo`], FBC-jdj7), or, of a status [`REJECTS`] lists, into a refusal; a `fill_response` into a fill, a `position_response`
//! into the account's position, each with no venue time (`VenueMeta::NONE`: what kind of time
//! QFEX's timestamps are is unknown, 0132 item 5, the place stages' captures zero every one and no
//! trades row they read carried one, and the probe caps declare no ordering key). A frame on a
//! symbol the consumer's spec table does not hold pushes nothing and is counted, and one on a held
//! symbol whose price is off the grid or whose size is off the step is refused, never rounded
//! (decision 0147 item 2, decision 0120 item 2). An order frame never makes a fill (decision 0005):
//! only a `fill_response` does. The resync (`resync.rs`) reads the rows of the pages it asked for
//! here too: an open order's as an `order_response`'s whose `quantity` is the order's
//! ([`snapshot`]), and a trade's ([`trade`]).
//!
//! A `get_order_response` ([`ORDER_ANSWER`], FBC-1ef2), which QFEX's pages give as the answer to a
//! `get_order` query and no capture shows, is held to an `order_response`'s shape and decodes to
//! nothing ([`answer`], [`Decoded::Answer`]): the modes that decode count it. The recording-only
//! codec does not recognise it.
//!
//! A `FILLED`'s and an `IOC_PARTIALLY_FILLED`'s `quantity` is the trade's (decision 0176), and the
//! filled part of either is the order's own quantity, as the codec placed it, less its
//! `quantity_remaining`. Any other order update's is the frame's `quantity` less its
//! `quantity_remaining`, a `CANCELLED`'s and an `IOC_CANCELLED`'s included, but under
//! `production_supervised` and `production_reconnecting` (decision 0175 item 5), where
//! decision 0166's fence (c) sets a cancel's to zero in `mod.rs` once decision 0162 item 2 has
//! read it there: the committed captures zero every number, so what a live `CANCELLED`'s
//! `quantity_remaining` states is unmeasured.
//!
//! The members the trade socket's authentication redacts (`user_id`, `id` and the rest,
//! `src/auth`) are never read, so a frame reads the same in replay as live.

use std::collections::HashSet;

use fbc_core::{
    AssetSym, CancelReason, CidMatch, DecodeScope, Fee, FillEvent, FillId, FillIdent, FillOrigin,
    InstrumentId, InstrumentSpec, Liquidity3, Lots, Money, OrderUpdate, PxExact, RejectKind, Side,
    SignedLots, SpecTable, Ticks, VenueMode, VenueOrderId, VenueOrderSnapshot, VenueOrderState,
};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;

use super::ids;
use super::json::{self, Kind, Member, Node};

/// The envelope of the answer to a `get_order` query, as QFEX's pages give it, read 2026-12-11:
/// the [get_order page](https://docs.qfex.com/websocket/channels/trade/get_order)'s example, and
/// the trade AsyncAPI's `GetOrderResponse`, whose one member holds an `order_response`'s schema.
/// No capture shows one (FBC-1ef2).
pub(crate) const ORDER_ANSWER: &str = "get_order_response";

/// The envelope of a balance snapshot on the `balances` channel, as QFEX's trade AsyncAPI gives it
/// (`BalanceResponse`, read 2026-12-15), which the codec subscribes and reads under
/// `production_reconnecting` alone (decision 0179). It is none of [`ENVELOPES`], so every other
/// mode leaves it unrecognised.
pub(crate) const BALANCE: &str = "balance_response";

/// A `balance_response`'s body as the account's equity and available balance, in USD nanos
/// (decision 0179 item 4): `available` is its `available_balance`, and `equity` that plus its
/// `order_margin` and `position_margin`, each of the three cut to the nano ([`billionths`]).
/// Its other members may be anything. `None` when one of the three is missing or no number, or
/// an amount is past what its type holds.
pub(crate) fn balance(body: &Node<'_>) -> Option<(Money, Money)> {
    let row = body.members()?;
    let read = |name| match &json::get(row, name)?.kind {
        Kind::Num(raw) => billionths(raw),
        _ => None,
    };
    let available = read("available_balance")?;
    let held = read("order_margin")?.checked_add(read("position_margin")?)?;
    let usd = AssetSym::new("USD")?;
    let equity = available.checked_add(held)?;
    Some((Money::new(equity, usd), Money::new(available, usd)))
}

/// A JSON number's text in billionths, its finer digits dropped. Unlike [`exact`], which refuses
/// what it cannot hold, it reads the remainder a venue's floating-point sums leave near zero
/// (`1.4210854715202004e-14`): a balance is shown, and prices and sizes nothing. `None` past an
/// `i128`.
fn billionths(raw: &str) -> Option<i128> {
    let (mantissa, exponent) = raw.split_once(['e', 'E']).unwrap_or((raw, "0"));
    let unsigned = mantissa.strip_prefix('-');
    let (int, frac) = match unsigned.unwrap_or(mantissa).split_once('.') {
        Some(parts) => parts,
        None => (unsigned.unwrap_or(mantissa), ""),
    };
    let all = format!("{int}{frac}");
    let digits = all.trim_start_matches('0');
    if digits.is_empty() {
        return Some(0);
    }
    // How many of `digits` stand at or above the nano.
    let lead = i64::try_from(all.len() - digits.len()).ok()?;
    let point = i64::try_from(int.len()).ok()?;
    let exponent: i64 = exponent.parse().ok()?;
    let kept = exponent.checked_add(point - lead + 9)?;
    if kept <= 0 {
        return Some(0);
    }
    // An i128 holds 39 digits at most.
    let kept = usize::try_from(kept).ok().filter(|kept| *kept <= 39)?;
    let cut = &digits[..kept.min(digits.len())];
    let value: i128 = format!("{cut:0<kept$}").parse().ok()?;
    Some(if unsigned.is_some() { -value } else { value })
}

/// The private-state envelopes the codec recognises, each the frame's only top-level member:
/// [`ORDER_ANSWER`] in the modes that decode alone.
pub(crate) const ENVELOPES: [&str; 7] = [
    "order_response",
    "fill_response",
    "all_orders_response",
    "user_trades",
    "user_trades_response",
    "position_response",
    ORDER_ANSWER,
];

/// Whether `top`, a frame's top-level members, names any of [`ENVELOPES`].
pub(crate) fn names_state(top: &[Member<'_>]) -> bool {
    top.iter()
        .any(|(name, _)| ENVELOPES.contains(&name.as_ref()))
}

/// An order status the codec has seen QFEX send and reads; no other is read until private
/// conformance establishes what it means.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum OrderStatus {
    Ack,
    Cancelled,
}

/// What the codec read of one private state frame, which still ends its epoch: nothing here is
/// evidence that one of our commands caused it, that a fee has a sign, or that a page or a
/// pulse is the whole account.
#[derive(Clone, Eq, PartialEq, Debug)]
pub enum PrivateState {
    /// An `order_response` with a status read and an order identity.
    Order {
        order: VenueOrderId,
        status: OrderStatus,
        price: Decimal,
        quantity: Decimal,
        remaining: Decimal,
    },
    /// A `fill_response`: its fee as QFEX writes it, a number of unstated currency and sign.
    Fill {
        trade: FillId,
        order: VenueOrderId,
        price: Decimal,
        quantity: Decimal,
        raw_fee: Decimal,
    },
    /// One `all_orders_response` page: open orders only, paginated, with no watermark.
    OpenOrders { orders: Vec<VenueOrderId> },
    /// One trade history page, documented as `user_trades` with a `count` and observed as
    /// `user_trades_response`; it omits our side and states no page boundary.
    Trades { trades: Vec<FillId> },
    /// One symbol's `position_response`, with no account-wide completion marker.
    Position { position: Decimal },
}

/// Inspects `top`, a frame's top-level members, for the recording-only codec, which does not
/// recognise an [`ORDER_ANSWER`]: `None` when it names none of the other [`ENVELOPES`], an error
/// when it names more than one, or when the one it names is not as documented. The error names
/// what was wrong, never a value. That codec ends its epoch on every one of them (FBC-zeb0), so
/// an answer it recognised would end it too.
pub(crate) fn inspect(
    top: &[Member<'_>],
    scope: &DecodeScope<'_>,
) -> Option<Result<PrivateState, &'static str>> {
    let mut found = top
        .iter()
        .filter(|(name, _)| name != ORDER_ANSWER && ENVELOPES.contains(&name.as_ref()));
    let (name, body) = found.next()?;
    if found.next().is_some() {
        return Some(Err("ambiguous private envelope"));
    }
    Some(one(name, body, top, scope))
}

fn one(
    name: &str,
    body: &Node<'_>,
    top: &[Member<'_>],
    scope: &DecodeScope<'_>,
) -> Result<PrivateState, &'static str> {
    match name {
        "order_response" => {
            let row = object(body)?;
            symbol(row)?;
            side(row, "side")?;
            let price = positive(row, "price")?;
            let quantity = positive(row, "quantity")?;
            let remaining = nonnegative(row, "quantity_remaining")?;
            if remaining > quantity {
                return Err("remaining exceeds quantity");
            }
            if json::get(row, "trade_id")
                .is_some_and(|id| !matches!(id.kind, Kind::Literal("null")))
            {
                return Err("order pulse carries a trade id");
            }
            let status = match json::get(row, "status").and_then(Node::str) {
                Some("ACK") => OrderStatus::Ack,
                Some("CANCELLED") => OrderStatus::Cancelled,
                _ => return Err("unverified order status"),
            };
            Ok(PrivateState::Order {
                order: order_id(row, scope)?,
                status,
                price,
                quantity,
                remaining,
            })
        }
        "fill_response" => {
            let row = object(body)?;
            side(row, "side")?;
            nonnegative(row, "timestamp")?;
            Ok(PrivateState::Fill {
                trade: fill_id(row, scope)?,
                order: order_id(row, scope)?,
                price: positive(row, "price")?,
                quantity: positive(row, "quantity")?,
                raw_fee: number(row, "fee")?,
            })
        }
        "all_orders_response" => {
            let page = object(body)?;
            let rows = array(page, "orders")?;
            // TWAPs and stop orders are other open-order classes: a page with them is partial.
            array(page, "twaps")
                .or_else(|_| array(page, "stop_orders"))
                .map_err(|_| "orders page companion")?;
            let mut orders = Vec::with_capacity(rows.len());
            for row in rows {
                let row = object(row)?;
                symbol(row)?;
                side(row, "side")?;
                positive(row, "quantity")?;
                nonnegative(row, "quantity_remaining")?;
                orders.push(order_id(row, scope)?);
            }
            unique(&orders, "a repeated order id in the page")?;
            Ok(PrivateState::OpenOrders { orders })
        }
        "user_trades" | "user_trades_response" => {
            let rows = trade_rows(name, body, top)?;
            let mut trades = Vec::with_capacity(rows.len());
            for row in rows {
                let row = object(row)?;
                symbol(row)?;
                order_id(row, scope)?;
                positive(row, "price")?;
                positive(row, "quantity")?;
                nonnegative(row, "timestamp")?;
                number(row, "fee")?;
                trades.push(fill_id(row, scope)?);
            }
            unique(&trades, "a repeated trade id in the page")?;
            Ok(PrivateState::Trades { trades })
        }
        _ => {
            let row = object(body)?;
            symbol(row)?;
            Ok(PrivateState::Position {
                position: number(row, "position")?,
            })
        }
    }
}

/// The rows of a trade history page, `body` the member `name` names among `top`, a frame's
/// top-level members: the documented `user_trades` beside a whole `count`, or the AsyncAPI's
/// `user_trades_response`, held to a `count` when it states one.
pub(super) fn trade_rows<'n, 'a>(
    name: &str,
    body: &'n Node<'a>,
    top: &[Member<'_>],
) -> Result<&'n [Node<'a>], &'static str> {
    let rows = body.items().ok_or("trades page")?;
    // The documented page states its count; the observed one may, and is held to it.
    if name == "user_trades" || json::get(top, "count").is_some() {
        let count = json::get(top, "count").map(|node| &node.kind);
        let Some(Kind::Num(raw)) = count else {
            return Err("trades count");
        };
        raw.parse::<u64>().map_err(|_| "trades count")?;
    }
    Ok(rows)
}

// ----- Decoding, under either probe mode (FBC-jxau) or with none (FBC-aecm) -----

/// The `order_response` statuses that refuse a new order, each with the kind it maps to: those
/// QFEX's [enums page](https://docs.qfex.com/api-reference/enums) (its OrderStatus table,
/// "returned on any order response", read 2026-12-10) describes as refusing an order, as
/// decision 0132 item 8 asks, in the page's order, each to the closest fbc-core kind (FBC-jdj7,
/// FBC-e0mj). No capture shows any of them: the place stages' run met no reject
/// (`fixtures/qfex/exec-recorded/places-production/README.md`), so the list is the page's alone:
///
/// - `InvalidPrice`: `INVALID_PRICE`, a price below the symbol's minimum
///   (`PRICE_LESS_THAN_MIN_PRICE`) or above its maximum (`PRICE_GREATER_THAN_MAX_PRICE`), off
///   its tick (`INVALID_TICK_SIZE_PRECISION_PRICE`), or outside the permitted price band
///   (`REJECTED_GREATER_THAN_MAX_PRICE_BAND`, `REJECTED_LESS_THAN_MIN_PRICE_BAND`), where QFEX's
///   [risk limits](https://docs.qfex.com/qfex/risk-limits) say an order can be rejected before
///   matching;
/// - `InvalidQty`: `INVALID_QUANTITY`, a quantity off the symbol's lot size
///   (`INVALID_TICK_SIZE_PRECISION_QUANTITY`), below its minimum
///   (`QUANTITY_LESS_THAN_MIN_QUANTITY`) or above its maximum
///   (`QUANTITY_GREATER_THAN_MAX_QUANTITY`);
/// - `REJECTED_LESS_THAN_MIN_NOTIONAL` (notional below the minimum), `MinNotional`, and
///   `FAILED_MARGIN_CHECK`, `Margin`;
/// - `INVALID_ORDER_TYPE` and `INVALID_TIME_IN_FORCE` (one invalid "for this order type"),
///   `Unsupported`;
/// - `REJECTED_MARKET_CLOSED`, the symbol "not accepting orders", `VenueMode(Halted)`;
/// - every other refusal the page describes, `Other`: `REJECTED` ("order rejected"),
///   `USER_NOT_FOUND`, `PERMISSION_DENIED`, `BAD_SYMBOL` (an invalid symbol),
///   `REJECTED_FAILED_TO_PROCESS` (failed to process the order), `INVALID_CLIENT_ORDER_ID`, and
///   those a nearer kind would say something untrue of:
///   - `REJECTED_WOULD_BREACH_MAX_POSITION` and `REJECTED_WOULD_BREACH_MAX_NOTIONAL`, limits on
///     the account's size that no kind names: the quantity is a valid one, and `MinNotional` is
///     the other end of the notional;
///   - `REJECTED_OPEN_INTEREST_LIMIT` and `REJECTED_TOTAL_OPEN_INTEREST_LIMIT`, limits on open
///     interest: neither is a lack of margin, and `VenueMode(ReduceOnly)` would say that a
///     reducing order still passes, which the page does not;
///   - `REJECTED_TOO_MANY_OPEN_ORDERS`, a count of open orders: `RateLimited` would say that
///     waiting clears it, and waiting alone does not;
///   - `USER_IN_LIQUIDATION`: the page states the account's condition, "currently being
///     liquidated", and no refusal. It is read as one of the place whose first answer it is, and
///     later ends no order, as below. The page does not say which orders QFEX still takes, so it
///     is no `VenueMode`, nor that this order lacked margin;
///   - `INVALID_TAKE_PROFIT_PRICE` and `INVALID_STOP_LOSS_PRICE`, the price of an attached stop:
///     the codec sends neither, so the order's own price is not what was refused.
///
/// One rejects a place, and so ends its order in fbc-oms, only as the place's first answer. After
/// the place's `ACK` one is an `AsyncReject`, a position having made the place final or not
/// (decision 0177 item 3); once the place was refused, its order ended or it is final with
/// something filled, or where it echoes no place exactly, it is an `UncorrelatedError` with the
/// same kind and code, counted (`rejects_unmatched`) and told once the stream is authenticated,
/// but on a symbol the spec table does not hold, where it is counted alone (decision 0147 item
/// 2). fbc-oms ends no order on either, so an order refused so keeps counting as resting. Neither
/// is a decode error, which decision 0166 item 10 (c) has the consumer stop on: each is the
/// consumer's to judge, and fbc-live's link notes the second as a problem (FBC-valg).
///
/// QFEX may refuse a place by an err instead: its
/// [errors page](https://docs.qfex.com/websocket/errors) shows one for a price outside the price
/// bands, answering a modify. An err settles no place, which then ends `Unknown` at its deadline
/// (decision 0132 item 8). No capture shows either refusal of a place.
///
/// Not here, each an unmapped status, a decode error that settles nothing, so a place nothing
/// else answers ends `Unknown` at its deadline and keeps counting as resting (decision 0132
/// item 8):
///
/// - `MODIFIED`, which refuses nothing: the codec sends no modify, but QFEX also sends it unasked
///   for a resting order it converts to reduce-only in soft liquidation
///   ([order responses](https://docs.qfex.com/websocket/channels/trade/order)). That order lives
///   on, and the decode error is the consumer's sign of it and, by decision 0166 item 10 (c), its
///   stop;
/// - the statuses that refuse a modify (the `CANNOT_MODIFY_*` ones,
///   `REJECTED_MUST_CHANGE_VALUE_MODIFY`, `NO_CHANGE_NO_UPDATE`), since the codec sends none;
/// - `NOT_FOUND`, "requested order was not found", which answers a request naming an order and
///   refuses no new one (decision 0132 item 8 maps no status that refuses only a request about
///   an existing order);
/// - `CANCELLED_STP`, a self-trade prevention cancel, which ends an order rather than refusing
///   it, and which item 8's order-update rule does not map either until a capture shows it;
/// - and `EXPIRED`, which QFEX's
///   [trade AsyncAPI document](https://docs.qfex.com/websocket/trade.yaml) lists and the enums
///   page does not describe, until a capture shows it.
///
/// Nor the statuses the codec decodes as order updates ([`Status`]), `NO_SUCH_ORDER`
/// ([`Decoded::NoSuchOrder`]) and `RATE_LIMITED` (read before decoding).
pub const REJECTS: [(&str, RejectKind); 29] = [
    ("INVALID_PRICE", RejectKind::InvalidPrice),
    ("INVALID_QUANTITY", RejectKind::InvalidQty),
    ("USER_NOT_FOUND", RejectKind::Other),
    ("PERMISSION_DENIED", RejectKind::Other),
    ("REJECTED", RejectKind::Other),
    ("INVALID_ORDER_TYPE", RejectKind::Unsupported),
    ("BAD_SYMBOL", RejectKind::Other),
    ("PRICE_LESS_THAN_MIN_PRICE", RejectKind::InvalidPrice),
    ("PRICE_GREATER_THAN_MAX_PRICE", RejectKind::InvalidPrice),
    ("FAILED_MARGIN_CHECK", RejectKind::Margin),
    (
        "INVALID_TICK_SIZE_PRECISION_PRICE",
        RejectKind::InvalidPrice,
    ),
    (
        "INVALID_TICK_SIZE_PRECISION_QUANTITY",
        RejectKind::InvalidQty,
    ),
    ("QUANTITY_LESS_THAN_MIN_QUANTITY", RejectKind::InvalidQty),
    ("QUANTITY_GREATER_THAN_MAX_QUANTITY", RejectKind::InvalidQty),
    (
        "REJECTED_GREATER_THAN_MAX_PRICE_BAND",
        RejectKind::InvalidPrice,
    ),
    (
        "REJECTED_LESS_THAN_MIN_PRICE_BAND",
        RejectKind::InvalidPrice,
    ),
    ("INVALID_TIME_IN_FORCE", RejectKind::Unsupported),
    ("REJECTED_WOULD_BREACH_MAX_POSITION", RejectKind::Other),
    ("REJECTED_WOULD_BREACH_MAX_NOTIONAL", RejectKind::Other),
    (
        "REJECTED_MARKET_CLOSED",
        RejectKind::VenueMode(VenueMode::Halted),
    ),
    ("USER_IN_LIQUIDATION", RejectKind::Other),
    ("REJECTED_FAILED_TO_PROCESS", RejectKind::Other),
    ("INVALID_TAKE_PROFIT_PRICE", RejectKind::Other),
    ("INVALID_STOP_LOSS_PRICE", RejectKind::Other),
    ("INVALID_CLIENT_ORDER_ID", RejectKind::Other),
    ("REJECTED_TOO_MANY_OPEN_ORDERS", RejectKind::Other),
    ("REJECTED_OPEN_INTEREST_LIMIT", RejectKind::Other),
    ("REJECTED_TOTAL_OPEN_INTEREST_LIMIT", RejectKind::Other),
    ("REJECTED_LESS_THAN_MIN_NOTIONAL", RejectKind::MinNotional),
];

/// An `order_response` status the probe decodes as an order update, from the
/// [enums page](https://docs.qfex.com/api-reference/enums)'s OrderStatus: `ACK` "Order
/// accepted.", `FILLED` "Order filled, this could be partially filled.", `IOC_PARTIALLY_FILLED`
/// "partially filled and the remainder cancelled", `IOC_CANCELLED` "The unfilled portion of an
/// immediate-or-cancel order was cancelled." and `CANCELLED` "Order successfully cancelled."
/// `NO_SUCH_ORDER` ("Cancel rejected, no such order exists.") is [`Decoded::NoSuchOrder`], each
/// status of [`REJECTS`] is [`Decoded::Refused`], and `RATE_LIMITED` the codec reads before
/// decoding. Every other status is unmapped (decision 0132 item 8). The place stages' captures
/// show `ACK`, `CANCELLED` and `FILLED` only, every order's `ACK` before anything else of it
/// (`fixtures/qfex/exec-recorded/`, FBC-jdj7).
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub(crate) enum Status {
    Ack,
    Filled,
    IocPartiallyFilled,
    IocCancelled,
    Cancelled,
}

/// What one private state frame decodes to under a probe mode or with none.
#[derive(Clone, Debug)]
pub(crate) enum Decoded {
    /// An `order_response`, as an order update, with the status it was read from. Its state:
    /// `ACK` `Open`; `FILLED` and `IOC_PARTIALLY_FILLED` `Filled` when `quantity_remaining` is
    /// zero and otherwise `Open`, a partial fill (decision 0132 item 8; FBC-jdj7 refines
    /// `IOC_PARTIALLY_FILLED` with something left from captures, and none showed one);
    /// `IOC_CANCELLED` `Canceled(Unfilled)`; `CANCELLED` `Canceled(Venue)`, since a cancel
    /// accepted does not show it was ours that ended the order. Its `echo` is what may answer a
    /// place (decision 0132 item 8).
    ///
    /// `left` is the `quantity_remaining` of a `FILLED` or an `IOC_PARTIALLY_FILLED`, whose
    /// `quantity` is the trade's (decision 0176): the update then states no total, and as its
    /// filled part that trade's alone, until `resync.rs` reads both off the order it names.
    Order {
        update: OrderUpdate,
        left: Option<Lots>,
        status: Status,
        echo: Echo,
    },
    /// An `order_response` whose status is one of [`REJECTS`], read for its `client_order_id`
    /// and `symbol` alone, since no page or capture shows a refused order's other members: no
    /// order update, as the order never rested. `unheld` when its symbol is one the spec table
    /// does not hold (decision 0147 item 2), and not when it names none.
    Refused {
        status: &'static str,
        kind: RejectKind,
        echo: Echo,
        unheld: bool,
    },
    /// A `NO_SUCH_ORDER` `order_response`, read for its `order_id` alone: no page shows its
    /// shape, so the other members are not read, and it is no order update. It ends nothing
    /// (decision 0132 item 8).
    NoSuchOrder(VenueOrderId),
    /// A `fill_response`, as a fill of an order, and its `timestamp` rounded down to whole
    /// seconds, from which the resync reads missed fills (decision 0132 item 5).
    Fill { fill: FillEvent, secs: u64 },
    /// A `position_response`: the account's position in a held instrument.
    Position {
        inst: InstrumentId,
        qty: SignedLots,
        avg_entry: Option<PxExact>,
    },
    /// An `all_orders_response` or a trade history page no read of the resync in flight asked
    /// for, inspected as the recording-only codec inspects it.
    Page,
    /// A `get_order_response` ([`ORDER_ANSWER`]), read and carrying nothing, whatever order it
    /// names and whether a query of it is in flight or not (decision 0156's Consequences: it
    /// "pushes nothing"). It is never an order update. No record says which query it answers,
    /// what its `status` and its `quantity_remaining` state of the order by the time it comes,
    /// or how QFEX answers for an order that has ended, so nothing here may end, revive or
    /// shrink an order on it (FBC-39up).
    Answer,
    /// An order, fill or position frame on a symbol the spec table does not hold (decision
    /// 0147 item 2).
    Unheld,
}

/// Why a private state frame was not decoded: a status the probe does not map, or any other
/// shape QFEX's pages do not give. Neither names a value.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub(crate) enum Misread {
    Status,
    Shape,
}

impl From<&'static str> for Misread {
    fn from(_: &'static str) -> Misread {
        Misread::Shape
    }
}

/// Decodes `top`, a frame's top-level members, under a probe mode or with none: `None` when it
/// names none of [`ENVELOPES`], an error when it names more than one, or when the one it names
/// is not as documented.
pub(crate) fn decode(
    top: &[Member<'_>],
    scope: &DecodeScope<'_>,
    specs: &SpecTable,
) -> Option<Result<Decoded, Misread>> {
    let mut found = top
        .iter()
        .filter(|(name, _)| ENVELOPES.contains(&name.as_ref()));
    let (name, body) = found.next()?;
    if found.next().is_some() {
        return Some(Err(Misread::Shape));
    }
    Some(match name.as_ref() {
        "order_response" => order(body, scope, specs),
        "fill_response" => fill(body, scope, specs).map_err(Misread::from),
        "position_response" => position(body, specs).map_err(Misread::from),
        ORDER_ANSWER => answer(body, scope).map_err(Misread::from),
        _ => one(name, body, top, scope)
            .map(|_| Decoded::Page)
            .map_err(Misread::from),
    })
}

/// What an `order_response` echoes of the place it may answer: its `client_order_id` and its
/// `symbol`, each only when it is a string written with no escape, so a place is matched on the
/// echo's own bytes, byte for byte (decision 0132 item 8); and its `request_id`, read alike and
/// only when it is not empty, which QFEX makes: the same on a place's `ACK` and on the `CANCELLED`
/// that refuses it, and another on a cancel's (decision 0177).
#[derive(Clone, Eq, PartialEq, Debug, Default)]
pub(crate) struct Echo {
    pub(crate) cid: Option<String>,
    pub(crate) symbol: Option<String>,
    pub(crate) request: Option<String>,
}

fn echo(row: &[Member<'_>]) -> Echo {
    let plain = |key| {
        json::get(row, key)
            .and_then(Node::plain_str)
            .map(str::to_owned)
    };
    Echo {
        cid: plain("client_order_id"),
        symbol: plain("symbol"),
        request: plain("request_id").filter(|id| !id.is_empty()),
    }
}

fn order(body: &Node<'_>, scope: &DecodeScope<'_>, specs: &SpecTable) -> Result<Decoded, Misread> {
    let row = object(body)?;
    let status = json::get(row, "status")
        .and_then(Node::str)
        .ok_or("status")?;
    let status = match status {
        "NO_SUCH_ORDER" => return Ok(Decoded::NoSuchOrder(order_id(row, scope)?)),
        "ACK" => Status::Ack,
        "FILLED" => Status::Filled,
        "IOC_PARTIALLY_FILLED" => Status::IocPartiallyFilled,
        "IOC_CANCELLED" => Status::IocCancelled,
        "CANCELLED" => Status::Cancelled,
        other => {
            let (status, kind) = REJECTS
                .iter()
                .find(|(code, _)| *code == other)
                .ok_or(Misread::Status)?;
            return Ok(Decoded::Refused {
                status,
                kind: *kind,
                echo: echo(row),
                unheld: matches!(held(row, specs), Ok(None)),
            });
        }
    };
    let fills = matches!(status, Status::Filled | Status::IocPartiallyFilled);
    let read = match fills {
        true => read_fill(row, scope)?,
        false => read_row(row, scope)?,
    };
    trade_named(row)?;
    let Some(spec) = held(row, specs)? else {
        return Ok(Decoded::Unheld);
    };
    let (px, qty, cum_filled, left) = if fills {
        // Decision 0176: its `quantity` is the trade's, not the order's.
        let (traded, left) = (lots(spec, read.quantity)?, lots(spec, read.remaining)?);
        (ticks(spec, read.price)?, None, traded, Some(left))
    } else {
        let (px, qty, cum) = read.on(spec)?;
        (px, Some(qty), cum, None)
    };
    let state = match status {
        Status::Ack => VenueOrderState::Open,
        Status::Filled | Status::IocPartiallyFilled if read.remaining.is_zero() => {
            VenueOrderState::Filled
        }
        Status::Filled | Status::IocPartiallyFilled => VenueOrderState::Open,
        Status::IocCancelled => VenueOrderState::Canceled(CancelReason::Unfilled),
        Status::Cancelled => VenueOrderState::Canceled(CancelReason::Venue),
    };
    let update = OrderUpdate {
        cid: read.cid,
        vid: Some(read.vid),
        inst: spec.id,
        side: read.side,
        state,
        cum_filled,
        px: Some(px),
        qty,
        post_only: read.post_only,
        reduce_only: read.reduce_only,
    };
    Ok(Decoded::Order {
        update,
        left,
        status,
        echo: echo(row),
    })
}

/// Reads a `get_order_response` ([`ORDER_ANSWER`]), held to the shape of an `order_response`: a
/// symbol, what [`read_row`] reads, or [`read_fill`] for the two statuses whose `quantity` is a
/// trade's (decision 0176), and its `trade_id`. It is read more loosely in three ways, since
/// nothing of it is pushed:
///
/// - its `status` need not be there, as the get_order page's example, an excerpt, names none,
///   and no status is unmapped;
/// - a status that says the order was not found, or that refuses the query, is not held to the
///   order's members, since no page shows what such an answer carries: `NOT_FOUND` ("requested
///   order was not found" on the enums page) and `NO_SUCH_ORDER` are read for the `order_id`
///   alone, as [`Decoded::NoSuchOrder`] is, and one of [`REJECTS`] for nothing more, since an
///   `order_response` with one is not held to them either;
/// - its numbers are not read on the symbol's grid, nor is what it leaves held to the quantity the
///   codec placed, and the symbol may be one the spec table does not hold, as in a page no read
///   asked for.
fn answer(body: &Node<'_>, scope: &DecodeScope<'_>) -> Result<Decoded, &'static str> {
    let row = object(body)?;
    let status = match json::get(row, "status") {
        Some(status) => Some(status.str().ok_or("status")?),
        None => None,
    };
    match status {
        Some("NOT_FOUND" | "NO_SUCH_ORDER") => {
            order_id(row, scope)?;
        }
        Some(refusal) if REJECTS.iter().any(|(code, _)| *code == refusal) => {}
        _ => {
            symbol(row)?;
            match status {
                Some("FILLED" | "IOC_PARTIALLY_FILLED") => read_fill(row, scope)?,
                _ => read_row(row, scope)?,
            };
            trade_named(row)?;
        }
    }
    Ok(Decoded::Answer)
}

/// `FILLED` names its trade (the changelog of 12 Nov 2025), so a row's `trade_id` is absent, null
/// or a UUID; it is never read further.
fn trade_named(row: &[Member<'_>]) -> Result<(), &'static str> {
    let named = json::get(row, "trade_id").filter(|id| !matches!(id.kind, Kind::Literal("null")));
    match named {
        Some(id) if !id.str().is_some_and(ids::uuid_form) => Err("trade_id"),
        _ => Ok(()),
    }
}

/// What an `order_response` and a page's order row both name: the order, its side, its price and
/// quantity, each positive, what is left of it, never negative, its client id, and the flags it
/// echoes ([`flags`]). The quantity is the order's, and no less than what is left, where
/// [`read_row`] reads it, and one trade's where [`read_fill`] does.
struct Row {
    vid: VenueOrderId,
    side: Side,
    price: Decimal,
    quantity: Decimal,
    remaining: Decimal,
    cid: Option<CidMatch>,
    post_only: Option<bool>,
    reduce_only: Option<bool>,
}

/// The flags an order row echoes, each `None` where the row does not state it (FBC-jdj7): its
/// `type`, `ALO` post-only and `LIMIT` or `MARKET` not (the enums page's OrderType), and its
/// `reduce_only` boolean. Every `order_response` and page row the place stages captured
/// carries both, `ALO` or `LIMIT` and `false` (`fixtures/qfex/exec-recorded/`); any other
/// value, a number among them, is read as not stated.
fn flags(row: &[Member<'_>]) -> (Option<bool>, Option<bool>) {
    let post_only = match json::get(row, "type").and_then(Node::str) {
        Some("ALO") => Some(true),
        Some("LIMIT" | "MARKET") => Some(false),
        _ => None,
    };
    let reduce_only = match json::get(row, "reduce_only").map(|node| &node.kind) {
        Some(Kind::Literal("true")) => Some(true),
        Some(Kind::Literal("false")) => Some(false),
        _ => None,
    };
    (post_only, reduce_only)
}

/// Reads a row whose `quantity` is the order's, so never less than what is left of it.
fn read_row(row: &[Member<'_>], scope: &DecodeScope<'_>) -> Result<Row, &'static str> {
    let read = read_fill(row, scope)?;
    if read.remaining > read.quantity {
        return Err("quantity_remaining");
    }
    Ok(read)
}

/// Reads a row whose `quantity` is one trade's (decision 0176), so it bounds nothing left.
fn read_fill(row: &[Member<'_>], scope: &DecodeScope<'_>) -> Result<Row, &'static str> {
    let vid = order_id(row, scope)?;
    let side = read_side(row, "side")?;
    let price = positive(row, "price")?;
    let quantity = positive(row, "quantity")?;
    let remaining = nonnegative(row, "quantity_remaining")?;
    let (post_only, reduce_only) = flags(row);
    Ok(Row {
        vid,
        side,
        price,
        quantity,
        remaining,
        cid: cid(row, scope)?,
        post_only,
        reduce_only,
    })
}

impl Row {
    /// Its price on `spec`'s grid, its quantity and its filled part in `spec`'s lots, each
    /// exactly or refused: the filled part `quantity` less `quantity_remaining`, which `mod.rs`
    /// sets to zero for a cancel under either production mode (decision 0166's fence (c),
    /// decision 0175 item 5).
    fn on(&self, spec: &InstrumentSpec) -> Result<(Ticks, Lots, Lots), &'static str> {
        Ok((
            ticks(spec, self.price)?,
            lots(spec, self.quantity)?,
            lots(spec, self.quantity - self.remaining)?,
        ))
    }
}

/// One `orders` row of a page the resync asked for (decision 0132 item 5), as an open order of
/// its snapshot, read as an `order_response` is but for its status, which is not read, its
/// `quantity` always the order's (decision 0176 item 4): `None` on a symbol the spec table does not
/// hold, whatever else the row holds, since it is left out of the bracket (decision 0147 item 2).
pub(super) fn snapshot(
    row: &[Member<'_>],
    scope: &DecodeScope<'_>,
    specs: &SpecTable,
) -> Result<Option<VenueOrderSnapshot>, &'static str> {
    let Some(spec) = held(row, specs)? else {
        return Ok(None);
    };
    let read = read_row(row, scope)?;
    let (px, qty, cum_filled) = read.on(spec)?;
    Ok(Some(VenueOrderSnapshot {
        cid: read.cid,
        vid: read.vid,
        inst: spec.id,
        side: read.side,
        state: VenueOrderState::Open,
        px: Some(px),
        qty,
        cum_filled,
        post_only: read.post_only,
        reduce_only: read.reduce_only,
    }))
}

/// One row of a trade history page the resync asked for (decision 0132 item 5), as the
/// [get_user_trades page](https://docs.qfex.com/websocket/channels/trade/get_user_trades) and
/// the AsyncAPI's `TradePayload` show it: its `trade_id`, `order_id`, positive `price` and
/// `quantity` and `fee`, and, where the row names them, its `client_order_id` and its
/// `timestamp` (the page's, in seconds; the AsyncAPI's row has neither). The rows the place
/// stages read on QFEX production carried `aggressor_side`, `fee`, `order_id`, `order_type`,
/// `price`, `quantity`, `side`, `symbol`, `tif` and `trade_id`, and neither of those two
/// (`fixtures/qfex/exec-recorded/drop-production/README.md`, FBC-jdj7), so such a row is matched
/// by the venue id its order's `ACK` bound. Its side is not read: a replayed fill takes our side
/// from the order the codec placed. On a symbol the spec table does not hold, only its two ids
/// are read, `cid` and `at` are `None`, and the row is evidence alone (decision 0147 item 2).
pub(super) struct Trade {
    pub(super) fill: FillId,
    pub(super) vid: VenueOrderId,
    pub(super) cid: Option<CidMatch>,
    pub(super) at: Option<TradeAt>,
}

/// A trade row on a held symbol: its instrument, its price on the grid, its quantity in lots
/// and its fee through the scope, each exactly or refused.
pub(super) struct TradeAt {
    pub(super) inst: InstrumentId,
    pub(super) px: Ticks,
    pub(super) qty: Lots,
    pub(super) fee: Fee,
}

pub(super) fn trade(
    row: &Node<'_>,
    scope: &DecodeScope<'_>,
    specs: &SpecTable,
) -> Result<Trade, &'static str> {
    let row = object(row)?;
    let fill = fill_id(row, scope)?;
    let vid = order_id(row, scope)?;
    let Some(spec) = held(row, specs)? else {
        return Ok(Trade {
            fill,
            vid,
            cid: None,
            at: None,
        });
    };
    let price = positive(row, "price")?;
    let quantity = positive(row, "quantity")?;
    let fee = number(row, "fee")?;
    // Read as a `fill_response`'s is where the row names it; not kept.
    json::get(row, "timestamp")
        .map(|_| seconds(row))
        .transpose()?;
    let cid = cid(row, scope)?;
    let at = Some(TradeAt {
        inst: spec.id,
        px: ticks(spec, price)?,
        qty: lots(spec, quantity)?,
        fee: scope.fee(nanos(fee)?, spec.settle_ccy).map_err(|_| "fee")?,
    });
    Ok(Trade { fill, vid, cid, at })
}

/// A `fill_response`, keyed by its `trade_id` (decision 0132 item 5), as an execution of the
/// order it names whatever its `execution_type`, which is not read (decision 0120 item 1): its
/// side as the account's, its fee through the scope as QFEX writes it, a cost when positive
/// (decision 0004), exact to the nano or refused. The place stages' captures settle the key and
/// the sign (FBC-jdj7, `fixtures/qfex/exec-recorded/places-production/`): each
/// `get_user_trades` row naming an order of ours carried a `trade_id` one of our
/// `fill_response`s carried, exactly, so a fill read live and the same trade replayed share
/// `FillKey::Venue`; each taker fill's `fee` kept its sign, `1`, a fee paid. Every captured fill
/// was `execution_type` `NEW`; no liquidation was captured, so none is read as one.
fn fill(
    body: &Node<'_>,
    scope: &DecodeScope<'_>,
    specs: &SpecTable,
) -> Result<Decoded, &'static str> {
    let row = object(body)?;
    let trade = fill_id(row, scope)?;
    let vid = order_id(row, scope)?;
    let side = read_side(row, "side")?;
    let price = positive(row, "price")?;
    let quantity = positive(row, "quantity")?;
    let fee = number(row, "fee")?;
    let secs = seconds(row)?;
    let cid = cid(row, scope)?;
    let Some(spec) = held(row, specs)? else {
        return Ok(Decoded::Unheld);
    };
    let fill = FillEvent {
        ident: FillIdent::Venue {
            fill: trade,
            vid: Some(vid),
            cum_after: None,
        },
        origin: FillOrigin::Order {
            cid,
            px: ticks(spec, price)?,
        },
        inst: spec.id,
        side,
        qty: lots(spec, quantity)?,
        liquidity: Liquidity3::Unknown,
        fee: scope.fee(nanos(fee)?, spec.settle_ccy).map_err(|_| "fee")?,
        realized_pnl: None,
        realized_funding: None,
        replay: false,
    };
    Ok(Decoded::Fill { fill, secs })
}

/// A fee in nanos of its currency, exactly, or refused.
fn nanos(fee: Decimal) -> Result<i128, &'static str> {
    fee.checked_mul(Decimal::from(1_000_000_000_u32))
        .filter(|n| n.fract().is_zero())
        .and_then(|n| n.to_i128())
        .ok_or("fee")
}

/// The row's `timestamp`, at least zero, rounded down to whole seconds (the AsyncAPI's
/// "Timestamp in seconds with fractional part").
fn seconds(row: &[Member<'_>]) -> Result<u64, &'static str> {
    nonnegative(row, "timestamp")?
        .floor()
        .to_u64()
        .ok_or("timestamp")
}

/// A `position_response`: `position` in whole size steps, positive long, and its
/// `average_price` as the entry price only while the position is open and the price positive.
/// The members it does not read (`margin`, `margin_mode`, the spanned `id`) may be anything.
fn position(body: &Node<'_>, specs: &SpecTable) -> Result<Decoded, &'static str> {
    let row = object(body)?;
    let position = number(row, "position")?;
    let average = json::get(row, "average_price")
        .map(|_| nonnegative(row, "average_price"))
        .transpose()?;
    let Some(spec) = held(row, specs)? else {
        return Ok(Decoded::Unheld);
    };
    let qty = SignedLots(steps(spec, position).ok_or("position")?);
    let avg_entry = match average {
        Some(price) if qty.0 != 0 && price > Decimal::ZERO => {
            Some(PxExact::from_decimal(price).ok_or("average_price")?)
        }
        _ => None,
    };
    Ok(Decoded::Position {
        inst: spec.id,
        qty,
        avg_entry,
    })
}

/// The spec of the row's `symbol`, `None` when the table holds none.
fn held<'s>(
    row: &[Member<'_>],
    specs: &'s SpecTable,
) -> Result<Option<&'s InstrumentSpec>, &'static str> {
    let symbol = json::get(row, "symbol")
        .and_then(Node::str)
        .filter(|symbol| !symbol.is_empty())
        .ok_or("symbol")?;
    Ok(specs.by_symbol(symbol))
}

/// The row's `client_order_id`: `None` when absent, null or empty, as QFEX answers an order
/// that names none (decision 0132 item 5), so the order is routed by its venue id; otherwise
/// ours, another namespace's or not canonical, through the scope.
fn cid(row: &[Member<'_>], scope: &DecodeScope<'_>) -> Result<Option<CidMatch>, &'static str> {
    match json::get(row, "client_order_id") {
        None => Ok(None),
        Some(node) if matches!(node.kind, Kind::Literal("null")) => Ok(None),
        Some(node) => {
            let wire = node.str().ok_or("client_order_id")?;
            Ok((!wire.is_empty()).then(|| scope.client_order_id(wire)))
        }
    }
}

/// `price` on the spec's grid, exactly, or refused (decision 0120 item 2).
fn ticks(spec: &InstrumentSpec, price: Decimal) -> Result<Ticks, &'static str> {
    PxExact::from_decimal(price)
        .and_then(|px| spec.price_grid.ticks_exact(px))
        .ok_or("price")
}

/// `size` in whole size steps, or refused.
fn lots(spec: &InstrumentSpec, size: Decimal) -> Result<Lots, &'static str> {
    steps(spec, size).and_then(Lots::new).ok_or("quantity")
}

/// `size` divided by the spec's size step, when that is a whole number an `i64` holds.
pub(super) fn steps(spec: &InstrumentSpec, size: Decimal) -> Option<i64> {
    let step = spec.size_step.get();
    let n = size.checked_div(step)?;
    (n.fract().is_zero() && n.checked_mul(step) == Some(size))
        .then(|| n.to_i64())
        .flatten()
}

fn object<'n, 'a>(node: &'n Node<'a>) -> Result<&'n [Member<'a>], &'static str> {
    node.members().ok_or("private envelope")
}

fn array<'n, 'a>(row: &'n [Member<'a>], key: &'static str) -> Result<&'n [Node<'a>], &'static str> {
    json::get(row, key).and_then(Node::items).ok_or(key)
}

fn unique<T: Eq + std::hash::Hash>(ids: &[T], what: &'static str) -> Result<(), &'static str> {
    let mut seen = HashSet::new();
    ids.iter()
        .all(|id| seen.insert(id))
        .then_some(())
        .ok_or(what)
}

/// The id `key` names, when `rule` accepts it.
fn id<'n>(
    row: &'n [Member<'_>],
    key: &'static str,
    rule: fn(&str) -> bool,
) -> Result<&'n str, &'static str> {
    let id = json::get(row, key).and_then(Node::str).ok_or(key)?;
    rule(id).then_some(id).ok_or("a UUID")
}

/// An order id, by the one order-id rule the encoder's cancels and queries share.
fn order_id(row: &[Member<'_>], scope: &DecodeScope<'_>) -> Result<VenueOrderId, &'static str> {
    scope
        .venue_order_id(id(row, "order_id", ids::is_venue_order_id)?)
        .map_err(|_| "order_id")
}

/// A trade id, in a UUID's wire form.
fn fill_id(row: &[Member<'_>], scope: &DecodeScope<'_>) -> Result<FillId, &'static str> {
    scope
        .fill_id(id(row, "trade_id", ids::uuid_form)?)
        .map_err(|_| "trade_id")
}

fn symbol(row: &[Member<'_>]) -> Result<(), &'static str> {
    json::get(row, "symbol")
        .and_then(Node::str)
        .is_some_and(|symbol| !symbol.is_empty())
        .then_some(())
        .ok_or("symbol")
}

fn side(row: &[Member<'_>], key: &'static str) -> Result<(), &'static str> {
    read_side(row, key).map(|_| ())
}

/// The side `key` names: `BUY` or `SELL`, the enums page's OrderDirection as the frames write
/// it.
fn read_side(row: &[Member<'_>], key: &'static str) -> Result<Side, &'static str> {
    match json::get(row, key).and_then(Node::str) {
        Some("BUY") => Ok(Side::Buy),
        Some("SELL") => Ok(Side::Sell),
        _ => Err(key),
    }
}

/// The number `key` names, exactly as written: a plain decimal, or one with an exponent, each
/// refused rather than rounded when a `Decimal` cannot hold it.
fn number(row: &[Member<'_>], key: &'static str) -> Result<Decimal, &'static str> {
    let Some(Kind::Num(raw)) = json::get(row, key).map(|node| &node.kind) else {
        return Err(key);
    };
    exact(raw).ok_or(key)
}

/// A JSON number's text as a `Decimal`, exactly: an exponent moves the decimal point in the
/// text itself, and `Decimal::from_str_exact` refuses what it cannot hold without rounding.
pub(crate) fn exact(raw: &str) -> Option<Decimal> {
    let Some((mantissa, exponent)) = raw.split_once(['e', 'E']) else {
        return Decimal::from_str_exact(raw).ok();
    };
    // A Decimal holds at most 28 places, so a larger shift could only overflow or round. The
    // range is checked as a range: `i32::MIN` has no absolute value (Codex P2, PR #226).
    let exponent: i32 = exponent.parse().ok().filter(|e| (-64..=64).contains(e))?;
    let (sign, unsigned) = match mantissa.strip_prefix('-') {
        Some(rest) => ("-", rest),
        None => ("", mantissa),
    };
    let (int, frac) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    let digits = format!("{int}{frac}");
    let point = i32::try_from(int.len()).ok()?.checked_add(exponent)?;
    let text = if point <= 0 {
        format!(
            "{sign}0.{}{digits}",
            "0".repeat(point.unsigned_abs() as usize)
        )
    } else if point as usize >= digits.len() {
        format!(
            "{sign}{digits}{}",
            "0".repeat(point as usize - digits.len())
        )
    } else {
        let (whole, part) = digits.split_at(point as usize);
        format!("{sign}{whole}.{part}")
    };
    Decimal::from_str_exact(&text).ok()
}

fn positive(row: &[Member<'_>], key: &'static str) -> Result<Decimal, &'static str> {
    number(row, key).and_then(|n| (n > Decimal::ZERO).then_some(n).ok_or(key))
}

fn nonnegative(row: &[Member<'_>], key: &'static str) -> Result<Decimal, &'static str> {
    number(row, key).and_then(|n| (n >= Decimal::ZERO).then_some(n).ok_or(key))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn members(text: &str) -> (Option<bool>, Option<bool>, Echo) {
        let node = json::parse(text).unwrap();
        let row = node.members().unwrap();
        let (post_only, reduce_only) = flags(row);
        (post_only, reduce_only, echo(row))
    }

    /// FBC-jdj7: the flags an order row echoes, each read only where the row states it as the
    /// captures show it, and the echo a place is matched on, only as written with no escape.
    #[test]
    fn flags_and_the_echo_are_read_only_where_the_row_states_them_plainly() {
        for (text, post_only, reduce_only) in [
            (
                r#"{"type":"ALO","reduce_only":false}"#,
                Some(true),
                Some(false),
            ),
            (
                r#"{"type":"LIMIT","reduce_only":true}"#,
                Some(false),
                Some(true),
            ),
            (r#"{"type":"MARKET"}"#, Some(false), None),
            (r#"{"type":"TAKE_PROFIT","reduce_only":0}"#, None, None),
            (r#"{"reduce_only":"false"}"#, None, None),
        ] {
            let (p, r, _) = members(text);
            assert_eq!((p, r), (post_only, reduce_only), "{text}");
        }
        let (.., plain) =
            members(r#"{"client_order_id":"abc-1","symbol":"XMPL-USD","request_id":"r-1"}"#);
        assert_eq!(plain.cid.as_deref(), Some("abc-1"));
        assert_eq!(plain.symbol.as_deref(), Some("XMPL-USD"));
        assert_eq!(plain.request.as_deref(), Some("r-1"));
        for request in [r#""\u0072-1""#, r#""""#, "null", "17"] {
            let (.., none) = members(&format!(
                r#"{{"client_order_id":"\u0061bc-1","symbol":5,"request_id":{request}}}"#
            ));
            assert_eq!(none, Echo::default(), "{request}");
        }
    }

    /// Every reject status is one of the enums page's, once, and none is a status the codec
    /// reads otherwise.
    #[test]
    fn each_reject_status_is_listed_once_and_none_is_read_as_an_update() {
        let mut seen = HashSet::new();
        for (status, _) in REJECTS {
            assert!(seen.insert(status), "{status}");
            let read = [
                "ACK",
                "FILLED",
                "IOC_PARTIALLY_FILLED",
                "IOC_CANCELLED",
                "CANCELLED",
                "NO_SUCH_ORDER",
                "RATE_LIMITED",
            ];
            assert!(!read.contains(&status), "{status}");
        }
    }
}
