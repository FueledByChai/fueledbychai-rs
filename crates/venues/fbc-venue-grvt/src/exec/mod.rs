//! GRVT's order entry (decision 0194): what it can do ([`caps()`], [`limits`]), each command as one
//! JSON-RPC frame and what each answer means ([`GrvtOrders`]), and the codec that drives them with the
//! private streams and the resync ([`GrvtExec`]; `codec.rs` says how an epoch goes).
//!
//! # Requests
//!
//! [`GrvtOrders::encode`] turns a command into one frame on the trading WebSocket, or refuses it
//! with nothing sent, signed or kept:
//!
//! | Command | Method |
//! | - | - |
//! | place | `v1/create_order` |
//! | cancel | `v1/cancel_order` |
//! | dead-man refresh | `v1/cancel_on_disconnect`, for the whole sub-account (decision 0196) |
//! | order query | `v1/order` |
//!
//! The JSON-RPC `id` is the runtime's request id. The codec's own requests take ids no command is sent
//! under, since an acknowledgement names nothing but its id.
//!
//! # Answers
//!
//! [`GrvtOrders::on_answer`] gives each answered request one outcome, or one query result. An
//! answer GRVT's pages do not document is [`Unknown`](fbc_core::SubmitOutcome::Unknown), never an
//! error and never a success, and the Unknown ladder finds the order (decision 0005). Errors are
//! read from one table ([`REFUSALS`]) and an ended order's reason from another ([`REASONS`]), never
//! from a message.
//!
//! **No answer to a cancel ends an order** (decision 0194 item 5): it says only that GRVT received
//! the cancel. An order GRVT never received is ended by its signed expiry instead (decision 0198). It
//! stays `Unknown` and counts as resting until then. [`GrvtOrders::expired`] then names it, and
//! [`GrvtOrders::end_never_received`] ends it once the codec has read that GRVT holds no trace of it.
//!
//! **An order's status says whether it ended, and its reason only why.** One `CANCELLED` or `REJECTED`
//! for a reason GRVT's page does not list has ended all the same. The one exception is a refusal for a
//! client id another active order has, which hides an order that may rest.
//!
//! # What shows an account
//!
//! The sub-account id and the signer's address are marked for redaction in every frame that holds
//! them, so the journal keeps a keyed hash of each and no `Debug` prints them. A signature is kept
//! as it is, since an exact replay compares it (decision 0006), so the `Debug` of a place's frame
//! shows it. GRVT's answers and streams repeat all of them, and the codec names them in
//! [`redact_inbound`](fbc_core::ExecCodec::redact_inbound) (`redact.rs`).

mod account;
mod book;
mod caps;
mod codec;
mod encode;
mod fence;
mod reads;
mod redact;
mod reply;
mod unsettled;

use core::time::Duration;
use std::collections::BTreeMap;

use fbc_core::{
    ClientOrderId, ConfigError, ConfigScope, ExecEvent, ExecSink, FieldSpec, FieldUnit,
    InstrumentId, ItemRef, Lots, MonoNs, OrderRef, RateCharge, RpcId, Side, StreamId,
    SubmitOutcome, VenueConfig, VenueMeta,
};

pub use caps::{caps, limits};
pub use codec::GrvtExec;
pub use fence::probe_fence;
pub use reply::{Ended, Meaning, REASONS, REFUSALS, Reason, Refusal, Request};
pub use unsettled::Expired;

use crate::config::{is_probe, millis};
use crate::sign::{GrvtSigner, SubAccountId};
use unsettled::Held;

/// How long each order stands before its signature expires, in whole milliseconds (`3600000ms`;
/// zero and more than GRVT's 30 days refused). GRVT cancels a resting order then, so it is also the
/// longest an order rests (decision 0194 item 7).
pub const KEY_ORDER_EXPIRY: &str = "grvt.order_expiry";
/// How long an order request waits for its answer, in whole milliseconds (`5000ms`; zero refused).
pub const KEY_RPC_TIMEOUT: &str = "grvt.rpc_timeout";

/// The schema entries of the order requests' own keys, each required with no default where order entry
/// is on.
pub const FIELDS: &[FieldSpec] = &[
    FieldSpec {
        key: KEY_ORDER_EXPIRY,
        scope: ConfigScope::Account,
        unit: FieldUnit::Duration,
        doc: "how long each order stands before GRVT cancels it, in whole milliseconds (e.g. \
              3600000ms; zero and more than 30 days refused)",
    },
    FieldSpec {
        key: KEY_RPC_TIMEOUT,
        scope: ConfigScope::Process,
        unit: FieldUnit::Duration,
        doc: "how long an order request waits for its answer, in whole milliseconds (e.g. 5000ms; \
              zero refused)",
    },
];

/// The furthest expiry GRVT takes: "Must be capped at 30 days"
/// (<https://api-docs.grvt.io/trading_api/>, Signature).
const MAX_EXPIRY: Duration = Duration::from_secs(30 * 86_400);

/// The stream of the trading WebSocket, which each request goes out on and a rate refusal's hold is
/// reported on.
pub const ORDER_STREAM: StreamId = StreamId(0);

/// GRVT's order requests and their answers, for an [`ExecCodec`](fbc_core::ExecCodec) to drive:
///
/// - [`encode`](Self::encode) for each command;
/// - [`on_answer`](Self::on_answer) for each frame that is no stream's;
/// - [`on_rpc_timeout`](Self::on_rpc_timeout) for each request whose deadline passed;
/// - [`on_new_connection`](Self::on_new_connection) when the connection opens;
/// - [`heard`](Self::heard) or [`named`](Self::named) for each order of ours a stream or a read of
///   its own names, and [`expired`](Self::expired) and
///   [`end_never_received`](Self::end_never_received) on a timer, for the orders GRVT never received
///   (decision 0198).
#[derive(Debug)]
pub struct GrvtOrders {
    signer: GrvtSigner,
    sub_account: SubAccountId,
    expiry: Duration,
    rpc_timeout: Duration,
    /// A place past the fence is refused ([`fence`]).
    probe: bool,
    /// The requests sent and not answered yet. The session may refuse a command after its encode
    /// and tell the codec nothing, so one can be here that was never sent; it goes at a later
    /// encode ([`Self::forget_unanswerable`]) or at the next opening.
    awaited: BTreeMap<RpcId, Awaited>,
    /// Every place encoded whose fate nothing has settled. One leaves when its answer refuses it,
    /// ends it or gives it GRVT's id, when GRVT is heard to have it ([`Self::heard`]), or when it is
    /// ended here. A timeout, an unknown answer, a provisional one with no id and a new connection
    /// keep it.
    ///
    /// So is one the session refused after its encode, since nothing tells the codec. Each is due
    /// its expiry and 10 s after its encode, so the limit on places over that time bounds how many
    /// are held, as long as the codec ends those that are due; one that can never be read whole
    /// stays while this lives.
    unsettled: BTreeMap<ClientOrderId, Held>,
    /// How many orders were ended as never received.
    never_received: u64,
    /// GRVT has refused a request for where it came from.
    region_refused: bool,
}

/// A request sent and not answered yet.
#[derive(Debug)]
struct Awaited {
    /// When it was encoded.
    at: MonoNs,
    /// The budget it spent.
    charge: RateCharge,
    asked: Asked,
}

/// What a request asked for, as far as its answer is read against it.
#[derive(Debug)]
enum Asked {
    Place {
        cid: ClientOrderId,
        inst: InstrumentId,
        side: Side,
        qty: Lots,
    },
    Cancel {
        target: OrderRef,
    },
    Timer,
    Query {
        target: OrderRef,
        inst: InstrumentId,
    },
}

impl Asked {
    /// The order it is about, as an outcome names it: none for the timer.
    fn item(&self) -> ItemRef {
        let (cid, vid) = match self {
            Asked::Place { cid, .. } => (Some(*cid), None),
            Asked::Cancel { target } | Asked::Query { target, .. } => {
                (target.client(), target.venue().cloned())
            }
            Asked::Timer => (None, None),
        };
        ItemRef { idx: 0, cid, vid }
    }
}

/// The settings of the order requests, read and checked. A value refused is named by its key alone.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub(crate) struct Settings {
    expiry: Duration,
    rpc_timeout: Duration,
    /// The mode is [`MODE_PRODUCTION_PROBE`](crate::MODE_PRODUCTION_PROBE).
    probe: bool,
}

impl Settings {
    /// Both keys, each checked, and the mode.
    pub fn read(cfg: &VenueConfig) -> Result<Settings, ConfigError> {
        let expiry = millis(cfg, KEY_ORDER_EXPIRY)?;
        if expiry > MAX_EXPIRY {
            return Err(ConfigError::Invalid {
                key: KEY_ORDER_EXPIRY,
                reason: "more than the 30 days GRVT takes",
            });
        }
        Ok(Settings {
            expiry,
            rpc_timeout: millis(cfg, KEY_RPC_TIMEOUT)?,
            probe: is_probe(cfg),
        })
    }
}

impl GrvtOrders {
    /// With nothing sent, for `sub_account`'s orders signed by `signer`, from `cfg`'s two settings
    /// ([`FIELDS`]), and under the fence when its mode is
    /// [`MODE_PRODUCTION_PROBE`](crate::MODE_PRODUCTION_PROBE). A value refused is named by its key
    /// alone.
    pub fn new(
        cfg: &VenueConfig,
        signer: GrvtSigner,
        sub_account: SubAccountId,
    ) -> Result<GrvtOrders, ConfigError> {
        let Settings {
            expiry,
            rpc_timeout,
            probe,
        } = Settings::read(cfg)?;
        Ok(GrvtOrders {
            signer,
            sub_account,
            expiry,
            rpc_timeout,
            probe,
            awaited: BTreeMap::new(),
            unsettled: BTreeMap::new(),
            never_received: 0,
            region_refused: false,
        })
    }

    /// Whether GRVT has refused a request with 451. From then on every place is refused unsent, for
    /// as long as this lives (decision 0194 item 8); cancels, queries and the timer still go out,
    /// since an order may be resting. No page of GRVT's gives a refusal by region a code. The
    /// decision counts HTTP status 451, and that an error whose `code` is 451 says the same is a
    /// reading.
    pub fn region_refused(&self) -> bool {
        self.region_refused
    }

    /// Drops what was awaited: a new connection brings no answer to a request of an earlier one,
    /// and the runtime settles each of those itself ([`Self::on_rpc_timeout`]). A place among them
    /// may have reached GRVT, so its order stays unsettled ([`Self::expired`]).
    pub fn on_new_connection(&mut self) {
        self.awaited.clear();
        for held in self.unsettled.values_mut() {
            held.late = None;
        }
    }

    /// Drops, lowest id first, each request encoded longer before `now` than twice its timeout. The
    /// runtime ends each request it sent at the timeout and says so, so one that old was never sent.
    fn forget_unanswerable(&mut self, now: MonoNs) {
        let longest = self.rpc_timeout.saturating_mul(2);
        while let Some(first) = self.awaited.first_entry()
            && now - first.get().at > longest
        {
            first.remove();
        }
    }

    /// Request `rpc` was not answered in time: what it did is unknown. A later answer to it is never
    /// a success. A later refusal of a place still ends its order ([`Self::on_answer`]).
    pub fn on_rpc_timeout(&mut self, rpc: RpcId, sink: &mut dyn ExecSink) {
        if let Some(Awaited { charge, asked, .. }) = self.awaited.remove(&rpc)
            && let Asked::Place { cid, .. } = asked
            && let Some(held) = self.unsettled.get_mut(&cid)
        {
            held.late = Some((rpc, charge));
        }
        push(sink, rpc, None, SubmitOutcome::Unknown);
    }
}

/// Pushes the outcome of request `rpc`.
fn push(sink: &mut dyn ExecSink, rpc: RpcId, item: Option<ItemRef>, outcome: SubmitOutcome) {
    let outcome = ExecEvent::Outcome { rpc, item, outcome };
    sink.push(VenueMeta::NONE, outcome);
}
