//! Monaco's order entry: what it can do ([`caps`], [`limits`]), each command as one signed HTTP
//! request and what each answer means ([`MonacoOrders`]), and the codec that joins them to the
//! sign-in, the private stream and the resync ([`MonacoExec`], decision 0190).
//!
//! # Requests
//!
//! [`MonacoOrders::encode`] turns a command into one request signed by the sign-in's
//! [`Session`](crate::auth::Session) (decision 0181), or refuses it with nothing sent and nothing
//! kept:
//!
//! | Command | Request |
//! | - | - |
//! | place | `POST /api/v1/orders` |
//! | cancel | `POST /api/v1/orders/cancel` |
//! | dead-man refresh | `POST /api/v1/orders/cancel-all-after`, for one pair (decision 0182) |
//! | order query | `GET /api/v1/orders/{orderId}` |
//!
//! A place's client id is its idempotency key too, and nothing here sends a request twice
//! (decision 0180 item 5). Two fields of a place are left out on purpose:
//!
//! - `selfTradePreventionMode`: the wallet's default applies. "Only your own wallet session can
//!   change it: a delegated-agent session is refused with `403`"
//!   (<https://docs.0xmonaco.com/reference/details/self-trade-prevention.md>, read 2026-12-17).
//! - `expirationDate`: a GTC order then ends 90 days after it was placed, as `EXPIRED`.
//!
//! # Answers
//!
//! [`MonacoOrders::on_http`] gives each answered request one final outcome, or one query result.
//! An answer Monaco's pages do not document is [`Unknown`](fbc_core::SubmitOutcome::Unknown),
//! never an error and never a success, and the Unknown ladder finds the order (decision 0005).
//! A place is accepted by its `status` and `orderId` alone, and what else its answer says only adds
//! to that. Refusals are read from one table ([`REFUSALS`]) by their status and code, never by
//! their message.
//!
//! What only holds us back is done on the status alone, whatever the body says: a 451 stops every
//! later place, a 429 holds a budget, and a 401 says the session was refused, but for the
//! documented one that says the order is another account's.
//!
//! # Configuration
//!
//! [`KEY_EXEC_MODE`] turns order entry on. With it, [`KEY_LEVERAGE`], [`KEY_MARGIN_MODE`] and
//! [`KEY_RECHECK_WAIT`] are required ([`FIELDS`]), beside the sign-in's settings and the origins
//! and REST timeout the rest of the crate reads.

mod account;
mod book;
mod caps;
mod codec;
mod encode;
mod order;
mod reply;

use std::collections::BTreeMap;

use fbc_core::{
    ClientOrderId, ConfigError, ExecEvent, ExecSink, HttpTag, InstrumentId, ItemRef, MonoNs,
    OrderRef, RateCharge, RpcId, Side, StreamId, SubmitOutcome, Tif, VenueConfig, VenueMeta,
    VenueOrderId,
};

pub use crate::config::{
    KEY_EXEC_MODE, KEY_LEVERAGE, KEY_MARGIN_MODE, KEY_RECHECK_WAIT, MODE_ORDERS,
    MODE_PRODUCTION_PROBE, ORDER_FIELDS as FIELDS,
};
pub use caps::{caps, limits};
pub use codec::MonacoExec;
pub use reply::{Meaning, REFUSALS, Refusal};

use crate::auth::SessionNumber;
use crate::config::OrderSettings;

/// The stream of the order-entry connection, which carries the private channels: the one a 429's
/// hold is reported on, and the one the codec's endpoint is planned on.
pub const ORDER_STREAM: StreamId = StreamId(0);

/// The bit every order request's tag has beside its request id. The sign-in's tags have the bit
/// above it ([`SignInCycle::owns_request`](crate::auth::SignInCycle::owns_request)), so the two
/// never meet.
const ORDER_TAGS: u64 = 1 << 62;

/// Monaco's order requests and their answers, for an [`ExecCodec`](fbc_core::ExecCodec) to drive:
///
/// - [`encode`](Self::encode) for each command, with the session the sign-in holds;
/// - [`on_http`](Self::on_http) for each response to a request of ours
///   ([`owns_request`](Self::owns_request)), or the reason none came;
/// - [`on_rpc_timeout`](Self::on_rpc_timeout) for each request whose deadline passed;
/// - [`on_new_connection`](Self::on_new_connection) when the codec's connection opens.
#[derive(Debug)]
pub struct MonacoOrders {
    settings: OrderSettings,
    /// The requests sent and not answered yet. The session may refuse a command after its encode
    /// and tell the codec nothing, so one can be here that was never sent; it goes at a later
    /// encode ([`Self::forget_unanswerable`]) or at the next opening.
    awaited: BTreeMap<RpcId, Awaited>,
    /// Monaco has refused a request for where it came from.
    region_refused: bool,
}

/// A request sent and not answered yet.
#[derive(Debug)]
struct Awaited {
    /// When it was encoded.
    at: MonoNs,
    /// The session that signed it.
    session: SessionNumber,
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
        tif: Tif,
    },
    Cancel {
        cid: Option<ClientOrderId>,
        vid: VenueOrderId,
    },
    Timer {
        pair: String,
        millis: u64,
    },
    Query {
        target: OrderRef,
        inst: InstrumentId,
        pair: String,
    },
}

impl Asked {
    /// The order it is about, as an outcome names it: none for the timer.
    fn item(&self) -> ItemRef {
        let (cid, vid) = match self {
            Asked::Place { cid, .. } => (Some(*cid), None),
            Asked::Cancel { cid, vid } => (*cid, Some(vid.clone())),
            Asked::Timer { .. } => (None, None),
            Asked::Query { target, .. } => (target.client(), target.venue().cloned()),
        };
        ItemRef { idx: 0, cid, vid }
    }
}

impl MonacoOrders {
    /// With nothing sent, from `cfg`'s order settings and REST timeout. A value refused is named
    /// by its key alone.
    pub fn new(cfg: &VenueConfig) -> Result<MonacoOrders, ConfigError> {
        Ok(MonacoOrders {
            settings: OrderSettings::read(cfg)?,
            awaited: BTreeMap::new(),
            region_refused: false,
        })
    }

    /// Whether `tag` is of a request of ours, and so never one of the sign-in's.
    pub fn owns_request(tag: HttpTag) -> bool {
        tag.0 >> 62 == 1
    }

    /// What the request `tag` names asked for, while it is not answered.
    fn asked(&self, tag: HttpTag) -> Option<&Asked> {
        let rpc = RpcId(tag.0 & !ORDER_TAGS);
        self.awaited.get(&rpc).map(|awaited| &awaited.asked)
    }

    /// Whether the place of `cid` is still to be answered.
    fn awaits_place(&self, cid: ClientOrderId) -> bool {
        let places = |a: &Awaited| matches!(a.asked, Asked::Place { cid: ours, .. } if ours == cid);
        self.awaited.values().any(places)
    }

    /// Whether Monaco has refused a request with `REGION_RESTRICTED`. From then on every place is
    /// refused unsent, for as long as this lives (decision 0180 item 6); cancels, the timer and
    /// queries still go out, since an order may be resting.
    pub fn region_refused(&self) -> bool {
        self.region_refused
    }

    /// Drops what was awaited: the runtime gives a new connection epoch no answer to a request of
    /// an earlier one, and settles each of those itself ([`Self::on_rpc_timeout`]).
    pub fn on_new_connection(&mut self) {
        self.awaited.clear();
    }

    /// Drops, lowest id first, each request encoded longer before `now` than twice the REST
    /// timeout. Within an epoch the runtime ends each request at its own timeout and hands the
    /// codec what came of it, so one that old was never sent. Were the session itself held up for
    /// longer, an answer it then handed on would read as [`Unknown`](SubmitOutcome::Unknown), as
    /// any to a request no longer held.
    ///
    /// Ids rise with time, but for a command that waited its turn while the session's own refresh
    /// took a later one. An older request behind such a command goes once that one has gone.
    fn forget_unanswerable(&mut self, now: MonoNs) {
        let longest = self.settings.rest_timeout.saturating_mul(2);
        while let Some(first) = self.awaited.first_entry()
            && now - first.get().at > longest
        {
            first.remove();
        }
    }

    /// Request `rpc` was not answered in time: what it did is unknown. A later answer to it is
    /// one to a request no longer held, so never a success.
    pub fn on_rpc_timeout(&mut self, rpc: RpcId, sink: &mut dyn ExecSink) {
        self.awaited.remove(&rpc);
        push(sink, rpc, None, SubmitOutcome::Unknown);
    }
}

/// Pushes the outcome of request `rpc`.
fn push(sink: &mut dyn ExecSink, rpc: RpcId, item: Option<ItemRef>, outcome: SubmitOutcome) {
    let outcome = ExecEvent::Outcome { rpc, item, outcome };
    sink.push(VenueMeta::NONE, outcome);
}
