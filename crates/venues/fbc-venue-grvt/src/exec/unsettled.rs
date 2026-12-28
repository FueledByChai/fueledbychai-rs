//! The places whose fate GRVT has not told, and the end of one it never received (decision 0198).
//!
//! The answer to a cancel ends no order, and a read that finds nothing proves nothing while a create
//! may still arrive. So a create that never reached GRVT would leave its order `Unknown`, counted as
//! resting, for ever. Its signature bounds that. GRVT refuses a create past its signed expiry (code
//! 2001, "Signature has expired"), and cancels a resting order then ("the order was cancelled as it
//! has expired") [TRADE]. So past that time an order GRVT holds no trace of never reached it. Neither
//! has been seen live.
//!
//! Whether it holds one is for the codec to read ([`GrvtExec`](super::GrvtExec)). This says which
//! orders to read, from when, and ends one on the codec's word. An order GRVT has named is never ended
//! here: from then on only what decision 0194 item 5 lists ends it.
//!
//! TRADE: <https://api-docs.grvt.io/trading_api/>, read 2026-12-26.

use fbc_core::{
    CancelReason, CidMatch, ClientOrderId, ExecEvent, ExecSink, InstrumentId, Lots, OrderUpdate,
    RateCharge, RpcId, Side, VenueMeta, VenueOrderState, WallNs,
};

use super::GrvtOrders;
use super::caps::LAG;

/// A place encoded whose fate is not settled.
#[derive(Copy, Clone, Debug)]
pub(super) struct Held {
    pub inst: InstrumentId,
    pub side: Side,
    /// The wall time of its encode, so no later than it was sent.
    pub sent: WallNs,
    /// When its signature expires.
    pub expires: WallNs,
    /// GRVT has named it, though not so that it is settled.
    pub named: bool,
    /// Its request and the budget that spent, once it timed out: a refusal may still come on the
    /// connection it was sent on.
    pub late: Option<(RpcId, RateCharge)>,
}

impl Held {
    /// Whether `now` is past its expiry by more than the lag bound. One whose bound is past the end
    /// of the clock never is.
    fn due(&self, now: WallNs) -> bool {
        let lag = LAG.as_nanos() as i64;
        let bound = self.expires.0.checked_add(lag);
        bound.is_some_and(|bound| now.0 > bound)
    }
}

/// An order to read for: its signature expired and nothing has settled its fate.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub struct Expired {
    pub cid: ClientOrderId,
    pub inst: InstrumentId,
    /// When it was encoded, by the wall clock of its [`EncodeCtx`](fbc_core::EncodeCtx): it was not
    /// sent before this.
    pub sent: WallNs,
    /// Whether GRVT has named it. Then only what a read shows ends it, and
    /// [`GrvtOrders::end_never_received`] refuses it.
    pub named: bool,
}

impl GrvtOrders {
    /// A stream or a read showed that GRVT has `cid`, or how it ended, and the codec has pushed what
    /// it showed: it is held no more, and its own events end it.
    ///
    /// The codec calls this or [`Self::named`] for every frame and every row that carries the client
    /// id, whatever else it says. The one exception is a row that says it was refused (`REJECTED`)
    /// with nothing traded: when its end cannot be pushed, as for a client id another active order
    /// has, it is told to neither. [`Self::on_answer`] calls them itself for what it reads.
    pub fn heard(&mut self, cid: ClientOrderId) {
        self.unsettled.remove(&cid);
    }

    /// GRVT named `cid`, but it is not settled: the row says it ended and what it traded or when
    /// cannot be read, or gives it no id of GRVT's yet, or its own answer holds a result that names no
    /// order. It is never ended here from now on (decision 0198 item 2). It stays held, so that
    /// [`Self::expired`] goes on naming it: nothing else would, and the codec's reads, the fill
    /// history among them, settle it. Then the codec says so with [`Self::heard`].
    pub fn named(&mut self, cid: ClientOrderId) {
        if let Some(held) = self.unsettled.get_mut(&cid) {
            held.named = true;
        }
    }

    /// Whether `cid` is held, and then whether GRVT has named it.
    pub(super) fn held(&self, cid: ClientOrderId) -> Option<bool> {
        self.unsettled.get(&cid).map(|held| held.named)
    }

    /// How many orders [`Self::end_never_received`] ended. Each is an inference of the codec's, so
    /// they are counted apart from the ends GRVT reported (decision 0198 item 3).
    pub fn never_received(&self) -> u64 {
        self.never_received
    }

    /// The orders not settled whose signed expiry, and the 10 s GRVT's reads may lag, were past at
    /// `now`, in client id order. It ends none: each may have rested or filled unheard.
    ///
    /// `now` is this machine's wall clock, and the expiry is judged by GRVT's. The 10 s also covers
    /// a clock ahead of GRVT's, by less than that. Whoever builds the reads checks the clock against a
    /// time GRVT gives.
    pub fn expired(&self, now: WallNs) -> Vec<Expired> {
        let due = self.unsettled.iter().filter(|(_, held)| held.due(now));
        due.map(|(cid, held)| Expired {
            cid: *cid,
            inst: held.inst,
            sent: held.sent,
            named: held.named,
        })
        .collect()
    }

    /// Ends `cid` as never received, and says whether it did: one order update, cancelled by the
    /// venue with nothing filled, and the order is held no more. An order that is not held, that GRVT
    /// has named ([`Self::named`]), or that was not due at `asked` ([`Self::expired`]) is refused,
    /// with nothing pushed.
    ///
    /// **A filled order must never be called gone**: its position would stay, unknown to every cap.
    /// So the caller must first have read all of these, each asked at `asked` or later, so once the
    /// order could neither arrive nor rest, each answered whole, and none naming the order, except as
    /// refused with nothing traded:
    ///
    /// - **the order by our id** (`v1/order`), answered "nothing found" and nothing else;
    /// - **the order history**, which would show it had it ended;
    /// - **the fill history**, which would show it had it filled.
    ///
    /// Each history reaches back to at least 10 s before [`Expired::sent`], and every page of it was
    /// read. One that failed, was cut short, or does not reach that far back is not whole, and then
    /// the order is not to be ended: it stays held, and is read again.
    ///
    /// The update carries no venue time or sequence, since GRVT sent none, and none is needed: an
    /// end applies in fbc-oms whatever its key, and an order that has ended takes no other. So a real
    /// end heard before this one stands, and this one changes nothing. Nor does an order the session
    /// never sent, which fbc-oms has already ended. Of an order heard live this would be the end all
    /// the same, which is why [`Self::heard`] or [`Self::named`] must be told of it.
    pub fn end_never_received(
        &mut self,
        cid: ClientOrderId,
        asked: WallNs,
        sink: &mut dyn ExecSink,
    ) -> bool {
        let held = self.unsettled.get(&cid);
        let Some(held) = held.filter(|held| !held.named && held.due(asked)) else {
            return false;
        };
        let end = OrderUpdate {
            cid: Some(CidMatch::Ours(cid)),
            vid: None,
            inst: held.inst,
            side: held.side,
            state: VenueOrderState::Canceled(CancelReason::Venue),
            cum_filled: Lots::ZERO,
            px: None,
            qty: None,
            post_only: None,
            reduce_only: None,
        };
        sink.push(VenueMeta::NONE, ExecEvent::Order(end));
        self.unsettled.remove(&cid);
        self.never_received += 1;
        true
    }
}
