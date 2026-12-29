//! One command as one JSON-RPC frame. Every check comes before the signature, so a command refused
//! costs no signature, sends nothing and leaves nothing held.
//!
//! The fields and their order are those of GRVT's trading API page,
//! <https://api-docs.grvt.io/trading_api/>, read 2026-12-26, in its full form.

use core::ops::{Range, RangeInclusive};
use core::time::Duration;

use fbc_core::{
    CancelOrder, Channel, ClientOrderId, DeadManTimer, Effect, Effects, EncodeCtx, EncodeReceipt,
    InstrumentId, NewOrder, NotSentReason, OpKind, OrderKind, OrderRef, PathStage, PathStamps,
    QueryOrder, RateCharge, RpcCall, RpcId, Side, SigningParams, SpecTable, Tif, VenueCommand,
    VenueNativeId, WallNs, WireSlice, encode_cid,
};
use rust_decimal::Decimal;
use serde_json::Value;

use super::caps::{CLIENT_ID, TIMER};
use super::unsettled::Held;
use super::{Asked, Awaited, GrvtOrders, ORDER_STREAM, fence};
use crate::sign::{AssetId, Order, OrderSig, TimeInForce};

/// How long a cancel by our id stands against a create that arrives after it: the longest GRVT
/// takes, "capped at 5 seconds (i.e., '5000')". Of cancels of one order whose times overlap "only
/// the first request will be considered", so a repeat inside it extends nothing.
const CANCEL_TTL_MS: &str = "5000";

/// The ids the codec's own requests take, the top sixteenth of the 32 bits GRVT gives one. No command
/// is sent under any of them, so an answer to one is never taken for an answer to the other.
pub(super) const OWN_IDS: RangeInclusive<u32> = 0xf000_0000..=u32::MAX;

/// A frame being written, with the parts of it to redact.
struct Frame {
    text: String,
    secret: Vec<Range<u32>>,
}

impl Frame {
    fn new(method: &str) -> Frame {
        Frame {
            text: format!(r#"{{"jsonrpc":"2.0","method":"{method}","params":{{"#),
            secret: Vec::new(),
        }
    }

    fn put(&mut self, text: &str) {
        self.text.push_str(text);
    }

    /// `text`, which is not empty, marked for redaction.
    fn hide(&mut self, text: &str) {
        // A frame of a few hundred bytes is addressed by a u32.
        let start = self.text.len() as u32;
        self.put(text);
        self.secret.push(start..self.text.len() as u32);
    }

    /// The frame, answered under `id`.
    fn close(mut self, id: u32) -> WireSlice {
        self.put(&format!(r#"}},"id":{id}}}"#));
        WireSlice::redacted(self.text.into_bytes(), self.secret)
            .expect("spans written in order, none empty")
    }
}

/// A request checked and written, but for its id.
struct Ask {
    op: OpKind,
    inst: Option<InstrumentId>,
    frame: Frame,
    asked: Asked,
    /// A place's order, held until its fate is settled.
    order: Option<(ClientOrderId, Held)>,
    receipt: EncodeReceipt,
}

impl GrvtOrders {
    /// `cmd` as request `rpc`: one [`Effect::Send`] on [`ORDER_STREAM`] carrying it, or why it was
    /// not sent, with nothing asked for and nothing held. The receipt names the nonce a place used.
    ///
    /// [`Unsupported`](NotSentReason::Unsupported) is a form [`caps`](super::caps()) does not
    /// declare, every place once GRVT has refused the region ([`Self::region_refused`]), and under
    /// [`MODE_PRODUCTION_PROBE`](crate::MODE_PRODUCTION_PROBE) one past the fence (decision 0200).
    /// [`FlagConflict`](NotSentReason::FlagConflict) is a post-only IOC, which the signer would
    /// sign. [`Unencodable`](NotSentReason::Unencodable) is a value that cannot be written exactly:
    /// an instrument the spec table lacks or whose spec has no `instrument_hash` or base decimals,
    /// no quantity, a price not above zero, either one finer or larger than GRVT signs, a context
    /// with no nonce or one past 32 bits, a venue id not of GRVT's form, a timer it does not take,
    /// or a request id that is zero, which GRVT reads as none, past 32 bits, or one the codec keeps
    /// for its own requests (`OWN_IDS`).
    pub fn encode(
        &mut self,
        cmd: &VenueCommand,
        rpc: RpcId,
        specs: &SpecTable,
        ctx: &EncodeCtx,
        t: &mut PathStamps<'_>,
        fx: &mut Effects,
    ) -> Result<EncodeReceipt, NotSentReason> {
        let id = u32::try_from(rpc.0).ok();
        let id = id.filter(|id| *id != 0 && !OWN_IDS.contains(id));
        let id = id.ok_or(NotSentReason::Unencodable)?;
        let ask = match cmd {
            VenueCommand::Place(order) => self.place(order, specs, ctx, t),
            VenueCommand::Cancel(cancel) => self.cancel(cancel),
            VenueCommand::RefreshDeadMan {
                timer: DeadManTimer::Account,
                ttl,
            } => self.timer(*ttl),
            VenueCommand::Query(query) => self.query(query),
            VenueCommand::PlaceBatch(_)
            | VenueCommand::Amend(_)
            | VenueCommand::CancelMany(_)
            | VenueCommand::CancelAll(_)
            | VenueCommand::ArmCancelOnDisconnect(_)
            // GRVT's one timer is the sub-account's (decision 0196).
            | VenueCommand::RefreshDeadMan {
                timer: DeadManTimer::Instrument(_),
                ..
            }
            | VenueCommand::FeeQuery => Err(NotSentReason::Unsupported),
        }?;
        let charge = RateCharge::one(ask.op, ask.inst);
        self.forget_unanswerable(ctx.mono);
        self.awaited.insert(
            rpc,
            Awaited {
                at: ctx.mono,
                charge,
                asked: ask.asked,
            },
        );
        self.unsettled.extend(ask.order);
        fx.push(Effect::Send {
            stream: ORDER_STREAM,
            frame: ask.frame.close(id),
            rpc: Some(RpcCall {
                id: rpc,
                timeout: self.rpc_timeout,
            }),
            class: cmd.traffic_class(),
            charge,
        });
        Ok(ask.receipt)
    }

    fn place(
        &self,
        new: &NewOrder,
        specs: &SpecTable,
        ctx: &EncodeCtx,
        t: &mut PathStamps<'_>,
    ) -> Result<Ask, NotSentReason> {
        let (OrderKind::Limit { px }, Channel::Public, false) =
            (new.kind, new.channel, self.region_refused)
        else {
            return Err(NotSentReason::Unsupported);
        };
        let time_in_force = match new.tif {
            Tif::Gtc => TimeInForce::GoodTillTime,
            Tif::Ioc if new.post_only => return Err(NotSentReason::FlagConflict),
            Tif::Ioc => TimeInForce::ImmediateOrCancel,
            Tif::Fok => return Err(NotSentReason::Unsupported),
        };
        if self.probe
            && !specs
                .get(new.inst)
                .is_some_and(|spec| fence::admits(new, px, spec))
        {
            return Err(NotSentReason::Unsupported);
        }
        let mut receipt = EncodeReceipt::new();
        let built = || {
            let spec = specs.get(new.inst)?;
            let Some(VenueNativeId::Text(hash)) = &spec.native_id else {
                return None;
            };
            let Some(SigningParams::AssetDecimals { underlying, .. }) = spec.signing else {
                return None;
            };
            let limit_price = spec.price_grid.px_of(px)?.to_decimal()?.normalize();
            let size = Decimal::from(new.qty.get()).checked_mul(spec.size_step.get())?;
            let expires = i64::try_from(self.expiry.as_nanos()).ok()?;
            let order = Order {
                sub_account: self.sub_account,
                time_in_force,
                post_only: new.post_only,
                reduce_only: new.reduce_only,
                asset: AssetId::from_hex(hash).ok()?,
                base_decimals: underlying,
                side: new.side,
                size: size.normalize(),
                limit_price,
                nonce: u32::try_from(receipt.use_nonce(ctx, 0)?).ok()?,
                expires: WallNs(ctx.wall.0.checked_add(expires)?),
            };
            // The signer hashes the order again; this only refuses what it would, before it is
            // asked to sign.
            order.struct_hash().ok()?;
            let cid = encode_cid(&CLIENT_ID, new.cid).ok()?;
            Some((order, spec.venue_symbol.as_wire(), cid))
        };
        let (order, instrument, cid) = { built }().ok_or(NotSentReason::Unencodable)?;
        let sig = t
            .span(PathStage::Sign, || self.signer.sign(&order, ctx.wall))
            .map_err(|_| NotSentReason::SignFailed)?;
        Ok(Ask {
            op: OpKind::Place,
            inst: Some(new.inst),
            frame: self.create(&order, &sig, instrument, &cid),
            asked: Asked::Place {
                cid: new.cid,
                inst: new.inst,
                side: new.side,
                qty: new.qty,
            },
            order: Some((
                new.cid,
                Held {
                    inst: new.inst,
                    side: new.side,
                    sent: ctx.wall,
                    expires: order.expires,
                    named: false,
                    late: None,
                },
            )),
            receipt,
        })
    }

    /// `order` as the page's `v1/create_order`, every signed value written from the `order` that was
    /// signed. Each value is a decimal, a word of ours, a hex number or a symbol GRVT gave, so none
    /// needs an escape.
    ///
    /// Three fields the page marks required are left out, as GRVT's own SDK leaves them out:
    /// `builder` and `builder_fee`, since an order with a builder is signed in another form, and
    /// `chain_id`, whose absence means GRVT's own.
    ///
    /// **`r` and `s` go with their `0x`.** That is a reading, which the first live order settles:
    /// the page's examples and the SDK send it, while error 2006 asks for "exactly 64 characters
    /// long without 0x prefix".
    fn create(&self, order: &Order, sig: &OrderSig, instrument: &str, cid: &str) -> Frame {
        let time_in_force = match order.time_in_force {
            TimeInForce::GoodTillTime => "GOOD_TILL_TIME",
            TimeInForce::ImmediateOrCancel => "IMMEDIATE_OR_CANCEL",
        };
        let mut f = Frame::new("v1/create_order");
        f.put(r#""order":{"sub_account_id":""#);
        f.hide(&order.sub_account.get().to_string());
        f.put(&format!(
            concat!(
                r#"","is_market":false,"time_in_force":"{}","post_only":{},"reduce_only":{},"#,
                r#""legs":[{{"instrument":"{}","size":"{}","limit_price":"{}","#,
                r#""is_buying_asset":{}}}],"signature":{{"signer":""#,
            ),
            time_in_force,
            order.post_only,
            order.reduce_only,
            instrument,
            order.size,
            order.limit_price,
            order.side == Side::Buy,
        ));
        f.hide(self.signer.address().as_str());
        f.put(&format!(
            concat!(
                r#"","r":"{}","s":"{}","v":{},"expiration":"{}","nonce":{}}},"#,
                r#""metadata":{{"client_order_id":"{}"}}}}"#,
            ),
            sig.r_hex(),
            sig.s_hex(),
            sig.v(),
            order.expires.0,
            order.nonce,
            cid,
        ));
        f
    }

    /// A cancel needs nothing of its instrument, so it is never refused for what the spec table
    /// lacks.
    fn cancel(&self, cancel: &CancelOrder) -> Result<Ask, NotSentReason> {
        let mut frame = self.about("v1/cancel_order", &cancel.target)?;
        if cancel.target.venue().is_none() {
            // "cancellation by order_id ignores this field".
            frame.put(&format!(r#","time_to_live_ms":"{CANCEL_TTL_MS}""#));
        }
        Ok(Ask {
            op: OpKind::Cancel,
            inst: Some(cancel.inst),
            frame,
            asked: Asked::Cancel {
                target: cancel.target.clone(),
            },
            order: None,
            receipt: EncodeReceipt::new(),
        })
    }

    fn query(&self, query: &QueryOrder) -> Result<Ask, NotSentReason> {
        Ok(Ask {
            op: OpKind::Query,
            inst: Some(query.inst),
            frame: self.about("v1/order", &query.target)?,
            asked: Asked::Query {
                target: query.target.clone(),
                inst: query.inst,
            },
            order: None,
            receipt: EncodeReceipt::new(),
        })
    }

    /// The timer of the whole sub-account. It is charged as a cancel-all, which counts with the
    /// cancels (`limits`). GRVT rounds a length down to whole seconds, so one that is not whole is
    /// refused, never rounded. The page's table types the length a string and its example sends a
    /// number; the table is followed, as for every other number it types so.
    ///
    /// Sharing the cancels' budget has a cost: a 1006 on a refresh holds that budget for its 10 s
    /// window, and with it every cancel and every later refresh. So a consumer's timer should be
    /// well above 10 s, or one such refusal lets it run out and cancel every order.
    fn timer(&self, ttl: Duration) -> Result<Ask, NotSentReason> {
        let [least, most] = TIMER;
        if !(least..=most).contains(&ttl) || ttl.subsec_nanos() != 0 {
            return Err(NotSentReason::Unencodable);
        }
        let mut frame = self.of_account("v1/cancel_on_disconnect");
        frame.put(&format!(r#","countdown_time":"{}""#, ttl.as_millis()));
        Ok(Ask {
            op: OpKind::CancelAll,
            inst: None,
            frame,
            asked: Asked::Timer,
            order: None,
            receipt: EncodeReceipt::new(),
        })
    }

    /// A request of the sub-account.
    fn of_account(&self, method: &str) -> Frame {
        let mut frame = Frame::new(method);
        frame.put(r#""sub_account_id":""#);
        frame.hide(&self.sub_account.get().to_string());
        frame.put("\"");
        frame
    }

    /// The subscription to `stream` for the whole sub-account, every instrument of it.
    pub(super) fn subscription(&self, stream: &str, id: u32) -> WireSlice {
        let mut frame = Frame::new("subscribe");
        frame.put(&format!(r#""stream":"{stream}","selectors":[""#));
        frame.hide(&self.sub_account.get().to_string());
        frame.put(r#""]"#);
        frame.close(id)
    }

    /// A read of the sub-account's: `method`, and after the account `params`, each written as
    /// `,"name":value`. One that comes in pages names the one it asks for by its `cursor`, empty for the
    /// first. That is GRVT's own text, and may hold the account, so it is hidden whole.
    pub(super) fn read(
        &self,
        method: &str,
        params: &str,
        cursor: Option<&str>,
        id: u32,
    ) -> WireSlice {
        let mut frame = self.of_account(method);
        frame.put(params);
        if let Some(cursor) = cursor {
            frame.put(r#","cursor":""#);
            // A JSON string's text, without its quotes.
            let text = Value::from(cursor).to_string();
            if !cursor.is_empty() {
                frame.hide(&text[1..text.len() - 1]);
            }
            frame.put("\"");
        }
        frame.close(id)
    }

    /// A request about one order, named once: by GRVT's id when `target` holds it, else by ours.
    fn about(&self, method: &str, target: &OrderRef) -> Result<Frame, NotSentReason> {
        let named = match (target.venue(), target.client()) {
            (Some(vid), _) if order_id(vid.as_str()) => {
                format!(r#","order_id":"{}""#, vid.as_str())
            }
            (None, Some(cid)) => {
                let cid = encode_cid(&CLIENT_ID, cid).map_err(|_| NotSentReason::Unencodable)?;
                format!(r#","client_order_id":"{cid}""#)
            }
            _ => return Err(NotSentReason::Unencodable),
        };
        let mut frame = self.of_account(method);
        frame.put(&named);
        Ok(frame)
    }
}

/// Whether `text` is an id GRVT gave an order: "A unique 128-bit identifier", written `0x` and up to
/// 32 hex digits, and not zero, which stands for none.
pub(super) fn order_id(text: &str) -> bool {
    let Some(digits) = text.strip_prefix("0x") else {
        return false;
    };
    (1..=32).contains(&digits.len())
        && digits.bytes().all(|b| b.is_ascii_hexdigit())
        && digits.bytes().any(|b| b != b'0')
}
