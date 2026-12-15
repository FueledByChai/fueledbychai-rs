# 0177 — QFEX's codec reads a CANCELLED that carries its place's own request_id as the place's refusal, and one CANCELLED accepts every cancel in flight of its order, amending 0132 item 8 and 0162 items 2 and 3

Status: accepted
Date: 2026-12-15

## Context

- FBC-zvaz. Two rules of the QFEX codec make an ordinary event read as a fault, and the consumer then
  stops or starts its session over (0166 item 10's rule (c), 0175 item 6), though no order and no
  position is wrong.
  - **A refused post-only read as a cancel nobody asked for.** QFEX refuses a crossing post-only by an
    `ACK` and then a `CANCELLED` with nothing filled. 0162 item 3 accepts a place at Final on its
    instrument's next `position_response`, and its `CANCELLED` after that is the order's update alone.
    Another order's `position_response` can come between the two.
  - **Two cancels of one order.** 0132 item 8 has a reply that names more than one request in flight
    settle none, so an order's `CANCELLED` ends the order and leaves both cancels `Unknown` at their
    deadline.
- 0162 item 2 errs the other way too. Where no position came first, it reads any unfilled `CANCELLED`
  no cancel of ours asked for as the place's refusal. That hides a cancel QFEX made by itself, which
  0175 item 6 needs to see, since it may be an earlier connection's cancel-on-disconnect.
- The owner's journals of live runs on production in December 2026 show what tells them apart. Every
  `order_response` there carries a `request_id`. QFEX makes it; nothing the codec sends carries one.
  QFEX's trade AsyncAPI lists it as an optional string and does not say what it is, so this record
  rests on these journals:
  - **Every post-only place refused for crossing:** the `CANCELLED` carried the `ACK`'s `request_id`,
    and came under 1 ms after it.
  - **Every order our own cancel ended:** the `CANCELLED` carried another id.
  - **3 orders QFEX cancelled by itself,** 0.5 s to 0.9 s after their `ACK`, unfilled: another id in
    each, two of them sharing one. Each came about 40 s after an earlier connection had dropped.
  - **7 pairs of cancels of one order:** each pair was answered by one `CANCELLED` and then one
    `NO_SUCH_ORDER`.

## Decision

1. **What refuses a place after its `ACK`.** A `CANCELLED` refuses a place (0162 item 2's
   `AsyncReject`, pushed before the order's update) when it names the place's order, carries exactly
   the `request_id` of the `ACK` that accepted the place, and nothing filled. Nothing filled means
   that no `fill_response` and no executed status (0162 item 2) has named the order since its `ACK`,
   and that the `CANCELLED` itself does not state a part filled and a part left. A cancel of ours
   standing for the order does not matter: QFEX gives a cancel an id of its own. This replaces 0162
   item 2's test of a cancel of ours standing.
2. **Every other `CANCELLED` is a cancel**, ours or QFEX's, however soon after the `ACK` it comes: the
   order's update, with no `AsyncReject`. One whose `request_id`, or whose `ACK`'s, is absent or
   empty is read so too. That is the safe side: it can stop a session, never hide a cancel. Where the
   place was still provisional it is accepted at Final first, since its `ACK` stood.
3. **A position ends no wait for a refusal.** A `position_response` still accepts a provisional place
   at Final (0162 item 3), but item 1 holds for the order until it ends, an executed status names it or
   the epoch ends. So on QFEX an `AsyncReject` may follow such an acceptance, and fbc-core's docs of
   `AckLevel::Final` and `risk_reject_window` say so. Nothing in fbc-oms or fbc-live rests on its not
   doing so.
   - A reject status that echoes the place exactly refuses it for as long, with one difference: a
     `fill_response` stops it only once the place is also final. Before that it refuses the place, as
     under 0162.
   - This replaces 0162 item 3's two bullets that begin "After the position", its Consequence that
     tests pin that failure mode, and the first of its falsifiers.
4. **A `CANCELLED` accepts at Final every cancel in flight that names its order**, in the order sent,
   each under its own request: each of them asked for what it reports. One that refuses a place
   (item 1) does so too. A query of the order in flight holds none of them back, and is not settled.
5. **A `NO_SUCH_ORDER` rejects one**: the earliest sent of the cancels in flight that name its order.
   They are one request sent twice, so which of them it answers changes nothing but the request. With
   a query of the order in flight too it settles nothing, as before.
6. **The rest of 0132 item 8 and 0162 stands.** An err settles no place and no cancel, and every other
   reply settles only the request it names.

## Alternatives

- **A time after the `ACK`**, the declared 1.5 s risk window or a few milliseconds. Not taken: the
  window would hide the 3 cancels QFEX made itself, and a shorter one rests on speed. The codec has no
  clock, and `update_time` tells nothing: it was the same on the two frames of the one refusal the
  place-stage run of 0148 saw, and never the same on those of these live runs.
- **The old rule where a frame carries no `request_id`.** Not taken: it would hide a cancel nobody
  asked for on exactly the frames least understood.
- **Accept nothing at Final until the order ends.** Not taken, for 0162's reasons.
- **One `CANCELLED` accepts only the earliest cancel,** leaving the next reply for the second. Not
  taken: a cancel the session's buckets refused after its encode still counts as in flight, and would
  take the answer of the one that was sent.
- **A `NO_SUCH_ORDER` rejects every cancel of the order in flight.** Not taken: a later one may still
  end the order.
- **Leave it to the consumer never to send two.** Not taken: a planner, a sweep and fbc-live's Safety
  cancels can each name one order.

## Consequences

- A refused post-only and a second cancel of one order no longer stop a QFEX session.
- A cancel QFEX makes by itself soon after an `ACK` now always reaches the consumer as one.
- A reject status after a position now reaches the consumer as an `AsyncReject`, where it was an
  `UncorrelatedError`. Its order goes on counting as resting in fbc-oms, as before.
- 0085's `two_phase_ack` asks for a final acceptance or an asynchronous reject, not both. It runs a
  place that rests, which nothing here refuses, so it stands.
- `request_id` is in no committed capture but as its scrubbed placeholder, the same in every frame.
  The tests hold hand-built frames with synthetic ids.
- A cancel refused by the session's buckets after its encode may still take the one `NO_SUCH_ORDER`
  meant for the one sent, which then ends `Unknown`, as before this record.

## What would show this was wrong

- A crossing post-only refused by a `CANCELLED` whose `request_id` is not its `ACK`'s.
- A `CANCELLED` carrying its `ACK`'s `request_id` for an order that had rested.
- Two cancels of one order that QFEX answers with one `NO_SUCH_ORDER` and nothing else, which leaves
  the later one `Unknown`.
