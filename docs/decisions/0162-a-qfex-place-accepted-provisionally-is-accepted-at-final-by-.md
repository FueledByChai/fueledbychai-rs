# 0162 — A QFEX place accepted provisionally is accepted at Final by the first position update of its instrument after its ACK, an exception to 0132 item 8 that labels an outcome and moves no order, amending 0132 and augmenting 0085

Status: accepted
Date: 2026-12-02

## Context

- **What 0085 asks.** On a `TwoPhase` venue, `two_phase_ack` requires a place's provisional
  acceptance to be followed, within `risk_reject_window`, by one of two things:
  - a final acceptance: `Accepted` at `AckLevel::Final` for the place's request;
  - an `ExecEvent::AsyncReject` of the place.

  An order update alone does not count. FBC-jdj7's done line requires every check of the named
  suite to pass on QFEX.
- **What QFEX sends.** These come from the place stages' captures
  (`fixtures/qfex/exec-recorded/places-production/` and `drop-production/`, FBC-9sk2).
  - Every place got an `ACK` `order_response` echoing our client id byte for byte. 0132 item 6
    makes QFEX `AckModel::TwoPhase`, and item 8 has `ACK` accept a place at the level that
    model gives, `Provisional`.
  - A crossing post-only place got `ACK`, then `CANCELLED` with no fill. QFEX's enums page says
    an ALO order that would cross is cancelled. The refusal comes after the `ACK`, so the `ACK`
    is not the final phase.
  - A place that rests gets nothing more naming its order until it fills or is cancelled. No
    status says that a resting order passed QFEX's checks; Paradex's OPEN does (0092).
  - A `position_response` came on the same connection after each `ACK`, and after the crossing
    post-only's `CANCELLED`. The scrub wrote every symbol as one placeholder, so the captures
    cannot show that this position was for the order's own instrument. Positions also came with
    no order event before them.
- **Why the window's end cannot be the final phase.**
  - The codec has no clock. It could set a timer for the window's end, but fbc-core's
    `ExecCodec::on_timer` takes no `ExecSink`, so a timer cannot push an outcome.
  - `on_rpc_timeout` does take a sink. But the session calls it only for a request that no event
    answered, and a provisional acceptance counts as an answer.
- **What 0132 item 8 rules out.** "Nothing is matched by arrival order": a reply settles only
  the request it names. A `position_response` names no request and no order.
- **What the level changes.**
  - fbc-oms reads a place's acceptance alike at either level. It opens the order and leaves the
    order's state unchanged on a second acceptance.
  - fbc-live keeps a request accepted provisionally while its order lives, and `Link::forget`
    may drop one accepted at Final.
  - An `AsyncReject` names the order, not the request. fbc-live only notes it, and nothing in
    fbc-oms or fbc-runtime reads it.

## Decision

This amends 0132 item 8 for one case: a place's second phase. It augments 0085 with how QFEX's
codec reports that phase, as 0092 does for Paradex. It holds wherever QFEX's codec settles
places (0132 item 8).

1. **Awaiting.**
   - A place the codec accepted at `Provisional` on an `ACK` awaits its second phase on that
     connection epoch.
   - A new epoch forgets what is still awaiting. The resync and the order updates then settle
     the order, as 0092's Consequences have them for Paradex.
2. **Ended by a frame naming the order.** Each of these ends the wait, pushed before the order
   update:
   - An executed status (`FILLED`, `IOC_PARTIALLY_FILLED` or `IOC_CANCELLED`) naming the
     order's venue id accepts the place at Final.
   - A `CANCELLED` naming the order, with nothing filled and no cancel of ours standing for it,
     refuses the place. That is an `ExecEvent::AsyncReject` of the place: `PostOnlyWouldCross`
     for a post-only place, `Other` otherwise.
     - Something filled means a `fill_response` naming the order since its `ACK`, or a
       `CANCELLED` stating that a part filled and a part was left. The order's
       `quantity_remaining` alone is never read for it.
     - A `CANCELLED` after something filled accepts the place at Final.
     - A cancel of ours stands from its encode until it is answered `NO_SUCH_ORDER`. A
       `CANCELLED` while it stands ends the wait with nothing more.
   - A reject status of the enums page (0132 item 8) refuses the place, with the status as its
     code. The frame must echo the place's client id and symbol byte for byte.
3. **The exception.**
   - If none of item 2's frames has come, the first `position_response` of the place's
     instrument after its `ACK`, on that epoch, accepts the place at Final, for its request and
     item. The acceptance is pushed before the position.
   - This is the only case where the codec settles a request by a frame that does not name it.
     It is allowed only because a wrong reading changes what is reported, never fbc-oms's
     state:
     - With no such position, the place stays provisional, the safe side.
     - After the position, a `CANCELLED` with nothing filled is an order update ending the
       order `Canceled(Venue)`, where awaiting it would also have pushed an `AsyncReject`. The
       order ends either way.
     - After the position, a reject status settles nothing and is counted
       (`rejects_unmatched`), where awaiting it would have pushed an `AsyncReject`. fbc-oms ends
       the order on neither, so the order is left as it would have been.
     - fbc-live may forget the request sooner (Context). A later order update still reaches the
       order by its client id and venue id.
   - Every other reply still settles only the request it names, as 0132 item 8 says.

## Alternatives

- **The window's end as the final phase:** not taken now.
  - It needs a codec timer that can push events. That changes fbc-core's codec contract and
    the runtime's timer, journal and replay paths, and needs a record of its own.
  - It would replace item 3 with no inference. A record superseding this one may take it later.
- **`ACK` final at once (`SinglePhase`):** rejected. It would change 0132 item 6, and the
  crossing post-only's `CANCELLED` after its `ACK` shows that the `ACK` is not final.
- **Leave places provisional, with a record saying why `two_phase_ack` cannot apply** (0085's
  Alternatives): not taken. The ticket's done line asks every check to pass, and the
  provisional level would stand for the order's whole life.
- **Final at the order's next event naming it:** not enough. A resting order may have none for
  hours.

## Consequences

- QFEX passes `two_phase_ack` in the named suite (FBC-jdj7). The conformance stub answers a
  place with an `ACK` followed by a `position_response`, as the captures show.
- `src/exec/mod.rs` in `fbc-venue-qfex` documents the rule under this record's number.
- Tests pin both item 3 and its failure mode: a position between a post-only's `ACK` and its
  `CANCELLED` makes the place final and the `CANCELLED` an order update alone.
- QFEX's `AsyncReject` is something a consumer reads for its metrics, as Paradex's is.

## What would show this was wrong

- A capture of a place refused, by a reject status or by a `CANCELLED` with no fill, after a
  `position_response` of its instrument had followed its `ACK`. The order would still end, but
  the refusal would read as the venue's cancel.
- A capture of an `ACK` with no `position_response` after it, which leaves the place
  provisional.
- QFEX documenting a status or a request id that names a resting order as past its checks. A
  record would then make that the final phase and retire item 3.
