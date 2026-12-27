//! One command as one signed request (decision 0181). Every check comes before the signature, so
//! a command refused costs no signature, sends nothing and leaves nothing held.
//!
//! Bodies are written in a fixed order. The fields are those of Monaco's order fields page,
//! <https://docs.0xmonaco.com/reference/details/order-fields.md>, and its OpenAPI document, each
//! read 2026-12-17.

use core::time::Duration;

use fbc_core::{
    CancelOrder, Channel, DeadManTimer, Effect, Effects, EncodeCtx, EncodeReceipt, HttpMethod,
    HttpTag, InstrumentId, InstrumentSpec, NewOrder, NotSentReason, OpKind, OrderKind, PathStage,
    PathStamps, QueryOrder, RateCharge, RpcId, Side, SpecTable, Tif, VenueCommand, VenueNativeId,
    VenueOrderId, WireSlice, encode_cid,
};
use rust_decimal::Decimal;

use super::caps::{CLIENT_ID, TIMER};
use super::{Asked, Awaited, MonacoOrders, ORDER_TAGS};
use crate::auth::Session;
use crate::md::canonical_uuid;

/// The highest price Monaco takes: "at most `100000000`" (order fields, Common fields).
const MAX_PRICE: Decimal = Decimal::from_parts(100_000_000, 0, 0, false, 0);

/// A request checked and ready to be signed.
struct Ask {
    op: OpKind,
    inst: InstrumentId,
    method: HttpMethod,
    path: String,
    body: WireSlice,
    asked: Asked,
}

impl MonacoOrders {
    /// `cmd` as request `rpc`: one [`Effect::Http`] carrying it, signed by `session` at `ctx`'s
    /// time, or why it was not sent, with nothing asked for and nothing held.
    ///
    /// [`Unsupported`](NotSentReason::Unsupported) is a form [`caps`](super::caps) does not
    /// declare, a cancel or query with no venue id among them, every place once Monaco has refused
    /// the region ([`Self::region_refused`]), and one above the pair's smallest order under
    /// [`MODE_PRODUCTION_PROBE`](super::MODE_PRODUCTION_PROBE) (decision 0193).
    /// [`FlagConflict`](NotSentReason::FlagConflict) is a post-only IOC.
    /// [`Unencodable`](NotSentReason::Unencodable) is a value that cannot be written exactly: an
    /// instrument with no pair id, no quantity, a price not above zero or past Monaco's highest,
    /// a venue id that is no UUID, a timer Monaco does not take or a request id past 62 bits.
    ///
    /// The receipt is always empty: Monaco's signature takes no nonce.
    #[allow(clippy::too_many_arguments)]
    pub fn encode(
        &mut self,
        session: &Session,
        cmd: &VenueCommand,
        rpc: RpcId,
        specs: &SpecTable,
        ctx: &EncodeCtx,
        t: &mut PathStamps<'_>,
        fx: &mut Effects,
    ) -> Result<EncodeReceipt, NotSentReason> {
        if rpc.0 >= ORDER_TAGS {
            return Err(NotSentReason::Unencodable);
        }
        let ask = match cmd {
            VenueCommand::Place(order) => self.place(order, specs),
            VenueCommand::Cancel(cancel) => cancel_order(cancel),
            VenueCommand::RefreshDeadMan {
                timer: DeadManTimer::Instrument(inst),
                ttl,
            } => timer(*inst, *ttl, specs),
            VenueCommand::Query(query) => query_order(query, specs),
            VenueCommand::PlaceBatch(_)
            | VenueCommand::Amend(_)
            | VenueCommand::CancelMany(_)
            | VenueCommand::CancelAll(_)
            | VenueCommand::ArmCancelOnDisconnect(_)
            // A delegated session sets a pair's timer alone (decision 0196 item 2).
            | VenueCommand::RefreshDeadMan {
                timer: DeadManTimer::Account,
                ..
            }
            | VenueCommand::FeeQuery => Err(NotSentReason::Unsupported),
        }?;
        let req = t.span(PathStage::Sign, || {
            session.request(ctx, ask.method, &ask.path, ask.body)
        });
        let charge = RateCharge::one(ask.op, Some(ask.inst));
        self.forget_unanswerable(ctx.mono);
        self.awaited.insert(
            rpc,
            Awaited {
                at: ctx.mono,
                session: session.number(),
                charge,
                asked: ask.asked,
            },
        );
        fx.push(Effect::Http {
            tag: HttpTag(ORDER_TAGS + rpc.0),
            req,
            rpc: Some(rpc),
            timeout: self.settings.rest_timeout,
            class: cmd.traffic_class(),
            charge,
        });
        Ok(EncodeReceipt::new())
    }

    fn place(&self, order: &NewOrder, specs: &SpecTable) -> Result<Ask, NotSentReason> {
        let (OrderKind::Limit { px }, Channel::Public, false) =
            (order.kind, order.channel, self.region_refused)
        else {
            return Err(NotSentReason::Unsupported);
        };
        let tif = match order.tif {
            Tif::Gtc => "GTC",
            Tif::Ioc if order.post_only => return Err(NotSentReason::FlagConflict),
            Tif::Ioc => "IOC",
            Tif::Fok => return Err(NotSentReason::Unsupported),
        };
        let side = match order.side {
            Side::Buy => "BUY",
            Side::Sell => "SELL",
        };
        let (spec, pair) = market(order.inst, specs)?;
        if self.settings.smallest_only && order.qty > spec.min_size {
            return Err(NotSentReason::Unsupported);
        }
        let price = spec.price_grid.px_of(px).and_then(|px| px.to_decimal());
        let price = price.filter(|px| *px > Decimal::ZERO && *px <= MAX_PRICE);
        let quantity = Decimal::from(order.qty.get()).checked_mul(spec.size_step.get());
        let quantity = quantity.filter(|qty| *qty > Decimal::ZERO);
        let cid = encode_cid(&CLIENT_ID, order.cid).ok();
        let (Some(price), Some(quantity), Some(cid)) = (price, quantity, cid) else {
            return Err(NotSentReason::Unencodable);
        };
        // "Required unless `reduceOnly` is `true`", an order that opens nothing.
        let leverage = match order.reduce_only {
            true => String::new(),
            false => format!(r#""leverage":"{}","#, self.settings.leverage),
        };
        // Every value is a decimal, a UUID, a word of ours or a client id of letters and digits,
        // so none needs an escape.
        let body = format!(
            concat!(
                r#"{{"tradingPairId":"{}","orderType":"LIMIT","side":"{}","price":"{}","#,
                r#""quantity":"{}","tradingMode":"MARGIN","marginMode":"{}",{}"#,
                r#""timeInForce":"{}","postOnly":{},"reduceOnly":{},"#,
                r#""clientOrderId":"{}","idempotencyKey":"{}"}}"#,
            ),
            pair,
            side,
            price,
            quantity.normalize(),
            self.settings.margin_mode,
            leverage,
            tif,
            order.post_only,
            order.reduce_only,
            cid,
            cid,
        );
        let asked = Asked::Place {
            cid: order.cid,
            inst: order.inst,
            side: order.side,
            tif: order.tif,
        };
        Ok(post(OpKind::Place, order.inst, "", body, asked))
    }
}

/// A cancel needs nothing of its instrument, so it is never refused for what the spec table lacks.
fn cancel_order(cancel: &CancelOrder) -> Result<Ask, NotSentReason> {
    let vid = order_id(cancel.target.venue())?;
    let body = format!(r#"{{"orderId":"{}"}}"#, vid.as_str());
    let asked = Asked::Cancel {
        cid: cancel.target.client(),
        vid: vid.clone(),
    };
    Ok(post(OpKind::Cancel, cancel.inst, "/cancel", body, asked))
}

/// The timer is charged as a cancel-all, whose budget it spends (`limits`), and not as control: a
/// control charge would count the private stream's frames against the account's budget, and a 429's
/// hold of it would stop them.
fn timer(inst: InstrumentId, ttl: Duration, specs: &SpecTable) -> Result<Ask, NotSentReason> {
    let (_, pair) = market(inst, specs)?;
    let [least, most] = TIMER;
    let millis = ttl.as_millis() as u64;
    // A length that is no whole number of milliseconds is refused, never rounded.
    if !(least..=most).contains(&ttl) || Duration::from_millis(millis) != ttl {
        return Err(NotSentReason::Unencodable);
    }
    let body = format!(r#"{{"timeoutMs":{millis},"tradingPairId":"{pair}"}}"#);
    let asked = Asked::Timer { pair, millis };
    let path = "/cancel-all-after";
    Ok(post(OpKind::CancelAll, inst, path, body, asked))
}

fn query_order(query: &QueryOrder, specs: &SpecTable) -> Result<Ask, NotSentReason> {
    let vid = order_id(query.target.venue())?;
    let (_, pair) = market(query.inst, specs)?;
    Ok(Ask {
        op: OpKind::Query,
        inst: query.inst,
        method: HttpMethod::Get,
        path: format!("{ORDERS}/{}", vid.as_str()),
        body: WireSlice::plain(Vec::new()),
        asked: Asked::Query {
            target: query.target.clone(),
            inst: query.inst,
            pair,
        },
    })
}

const ORDERS: &str = "/api/v1/orders";

fn post(op: OpKind, inst: InstrumentId, under: &str, body: String, asked: Asked) -> Ask {
    Ask {
        op,
        inst,
        method: HttpMethod::Post,
        path: format!("{ORDERS}{under}"),
        body: WireSlice::plain(body.into_bytes()),
        asked,
    }
}

/// The spec of `inst` and the pair it is, by the UUID discovery keeps as its native id.
fn market(
    inst: InstrumentId,
    specs: &SpecTable,
) -> Result<(&InstrumentSpec, String), NotSentReason> {
    let spec = specs.get(inst).ok_or(NotSentReason::Unencodable)?;
    match &spec.native_id {
        Some(VenueNativeId::Text(id)) => canonical_uuid(id).map(|pair| (spec, pair)),
        _ => None,
    }
    .ok_or(NotSentReason::Unencodable)
}

/// The order's venue id, which goes into a path: a UUID as Monaco writes one, or it is refused.
fn order_id(vid: Option<&VenueOrderId>) -> Result<&VenueOrderId, NotSentReason> {
    let vid = vid.ok_or(NotSentReason::Unsupported)?;
    let canonical = canonical_uuid(vid.as_str()).is_some_and(|id| id == vid.as_str());
    canonical.then_some(vid).ok_or(NotSentReason::Unencodable)
}
