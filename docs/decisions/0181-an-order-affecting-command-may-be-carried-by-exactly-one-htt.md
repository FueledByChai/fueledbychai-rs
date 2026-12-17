# 0181 — An order-affecting command may be carried by exactly one HTTP request, answered within its epoch or Unknown once at its deadline and never made twice, amending 0057 and 0081

Status: accepted
Date: 2026-12-17

## Context

0057 made everything an order-entry session encodes go over the WebSocket. An HTTP request had no
deadline in the RPC table, its result is dropped once its epoch ends (0027), and the rate pre-charge
covered frames only, so a command could be reported sent and never reach `Unknown`. 0081 closed those
gaps for an order query and a fee query and left order-affecting commands to FBC-4nfb, since no venue
then needed them. Monaco does: it takes places and cancels over HTTP or gRPC, and its WebSocket takes
none (0180).

Two things differ from a frame. A frame is ordered with the frames before it on its connection, while
requests on separate connections can arrive in any order. And an answer comes on the request's own
connection, so it can arrive before or after the WebSocket event for the same order.

## Decision

1. **One request.** The session admits an encode of an order-affecting command (a place, a batch, an
   amend, a cancel, a cancel-many or an instrument cancel-all) whose effects carry it as exactly one
   `Effect::Http` naming it, with no frame. It admits the session's own dead-man refresh so too (0182). An
   encode that mixes frames and requests, or makes more than one request, stays `NotSent(Unencodable)`
   with nothing requested. A cancel-on-disconnect arm over HTTP stays refused, the session's own included:
   it would arm no connection the session holds (0081).
2. **Every check stays where it is.** The authorization and its re-check at submit (0060), the gate on
   the epoch (0058, 0080, 0182) and the in-flight limits apply before the request starts, as for a frame.
   The epoch is still the order connection's: with no authenticated epoch a command is
   `NotSent(Disconnected)`, though a request could have been made. A request can also wait for its
   connection to open, as a frame never does. So a place, a batch or an amend is checked again just before
   its first byte: if its authorization no longer holds (0060) or its epoch has ended, nothing is written.
   A cancel is not held by that check.
3. **Charged with the encode.** The request, and the connection it opens if it opens one, are charged
   together as the command's class under 0073: cancels and reducing orders may use the safety reserve,
   and a place that adds may not. Buckets that refuse them leave the command `NotSent(RateBudget)`.
4. **Settled once.** 0081's item 3 applies as it stands. Within its epoch the codec's `on_http` settles
   the request. After it, the result is dropped and the deadline hands the request to `on_rpc_timeout`
   once, which reports `Unknown`.
5. **What a failure means.** 0027's split stands. A failure while the connection was still opening, or
   item 2's last check, is `HttpFailure::NotSent`, and the codec reports `NotSent`, although the handler
   was already told the command was sent. Every later failure is `Unknown`, and so is an answer the codec
   cannot read. Where it is not certain that no byte left, it is `Unknown`.
6. **Never made twice.** The runtime makes a request once. It neither retries one nor follows a
   redirect. A connection kept for reuse changes one thing only: a request of which no byte was written,
   because the kept connection had closed, may go out on a new one within its own deadline. When that is
   not certain, it may not.
7. **No order between requests.** Nothing here, in a codec or in a consumer may rely on one request
   reaching the venue before another written later. What needs an order waits for the first answer. A
   venue whose cancel-all could so miss a place in flight says so in its record.

## Alternatives

- **One HTTP connection for all of a session's orders, one request at a time.** It would restore the
  order, but a slow place would hold every cancel behind it.
- **Give a late answer to the codec on the next epoch.** An accepted place's order id would not be lost.
  0081 rejected it for queries because replay places every input in its epoch, and the next resync shows
  the order in any case.
- **Let a place go out while the WebSocket is down.** Its events would be missed, and 0058 holds places
  until a resync has ended.
- **Retry a place under the venue's idempotency key.** It moves the proof that an order exists once from
  this library to the venue, for a window the venue sets (0005).

## Consequences

- FBC-4nfb builds it, with the conformance toy taking its orders over HTTP in the tests. Paradex and QFEX
  keep their WebSocket order entry and change in nothing.
- Every order costs a TCP and TLS handshake until connections are reused, which is a ticket of its own.
- A codec for such a venue must take an order's event before the answer to its place, and the answer
  after the order has ended.
- A place in flight when the WebSocket drops is `Unknown` even when the venue answered it. The resync or
  the Unknown ladder settles it, as for a frame (0005).

## What would show this was wrong

- A venue receiving one command twice, or a request reported both answered and `Unknown`.
- An order resting that a cancel written later should have covered, where the code relied on the order.
- A request whose bytes left this process reported `NotSent`.
