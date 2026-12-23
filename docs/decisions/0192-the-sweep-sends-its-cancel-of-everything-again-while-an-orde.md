# 0192 — The sweep sends its cancel of everything again while an order of ours rests after a cancel that was not sent or was refused, and no refusal fails it, amending 0155

Status: accepted
Date: 2026-12-23

## Context

fbc-live's sweep cancels every order of ours on a market before a consumer places there and at Stop
(0155 item 5). It built its cancel of everything again only when a cancel was refused for its rate.
Two other answers leave the order resting too, and nothing sent another cancel:

- **Not sent.** An instrument cancel-all whose view an epoch's end took away is refused at submit
  (0161). A cancel carried over HTTP comes back `NotSent(Disconnected)` when its one connection failed
  while opening, although the epoch is healthy and no later one will sweep (0181 item 5). The sweep
  waited until its consumer gave up.
- **Refused for another reason.** Before places this failed the sweep at once, and at Stop the order was
  left resting. On Monaco such a refusal is ordinary: a delegated session's cancel sent moments after its
  place can be answered a plain 400 while the order rests, and a cancel of an order that already ended is
  answered with the same 400 (0190). A halted market's refusal may pass as well.

The order's own state says whether it ended, whatever the refusal says.

## Decision

1. **What makes the cancel of everything due again.** Beside a refusal for its rate, a cancel on the
   sweep's market that came back `NotSent`, or that the venue refused for any reason but `AlreadyTerminal`
   and `NotFound`, whoever sent it: the sweep, the consumer, or the link's Safety cancel (0080). So does a
   cancel of the sweep's that was not handed over, because fbc-oms did not authorize it or the session did
   not take it. It is due only while an order that cancel was to end is still live, or, for one not handed
   over, while any order of ours on the market is. An order that ended needs no other cancel, and
   `AlreadyTerminal` and `NotFound` wait for the order's end or the Unknown ladder as before.
2. **When it is sent.** Never while the consumer's `RateHold` holds. After a stale authorization, at the
   next poll: the next command is built from the registry's state then, by name while the view is lost, so
   it is not refused for the same thing. After any other answer item 1 adds, once the hold's own wait
   (`RateHold::wait`) has passed since the first poll that found it. That wait is the consumer's, with no
   default and never zero (0155 item 8), so while a venue cannot be reached, or keeps refusing, the cancel
   of everything is sent at most once in each. When both kinds are due, one cancel of everything covers
   both, after the wait; once nothing that waits is due any more, the other kind goes at the next poll.
3. **What is sent** is the cancel of everything built afresh: a cancel-all or cancels by name, as at the
   start. By name, it names each order of ours on the market with no cancel in flight or awaiting its
   acknowledgement, and each gone Unknown; an amend in flight keeps no order out, since the order may rest
   whatever comes of the amend. It is a new cancel of an order that still rests, never a request made
   twice (0181 item 6), and no order is placed again (0005).
4. **No refusal fails a sweep.** `SweepState::Failed` is gone. A sweep before places ends only once every
   order of ours on the market ended and the session takes places there, and nothing is placed until then.
   The sweep keeps the latest refusal that was not for its rate, `AlreadyTerminal` or `NotFound`
   (`Sweep::refusal`), so a consumer reads why it has not ended. How long to wait, and whether to stop at
   the first refusal, are the consumer's, as the bound on its wait already was.

Items 1 to 3 for a cancel not sent land with FBC-fcf0, and the rest with FBC-ky8x.

## Alternatives

- **Keep failing before places.** The consumer would have to start another sweep to send another cancel,
  and at Stop there is no failure to read. On Monaco an ordinary early cancel would stop a session.
- **Fail after a number of refusals.** One more number for the consumer to choose, for what its bound on
  the wait already decides.
- **Tell a passing refusal from a lasting one by its kind.** Monaco's two refusals have one kind, and only
  their message, which no code may read, differs.
- **Send again only the cancel that failed.** The cancel of everything already names every order with no
  cancel in flight, and a second path would have to follow it.
- **Wait after a stale authorization too.** The orders would rest that long at Stop for nothing.

## Consequences

- A sweep that cannot cancel keeps trying, once in each wait, until its consumer's bound. A cancel that
  can never work costs that many requests.
- A consumer that matched `SweepState::Failed` no longer compiles, and has to read `Sweep::refusal` and
  bound its wait. `testnet_quote` still stops at the first refusal that is not for its rate, since it
  reads each answer itself.
- A Safety cancel that came back not sent, or refused, is covered by the sweep that runs or by the next
  one. The link sends no second one itself, and the session holds the market meanwhile (0080), so a
  consumer that runs no sweep has to cancel the order itself.
- A cancel answered `Unknown` is still not made due by its answer: the ladder and the next round cover it.

## What would show this was wrong

- An order of ours resting past a sweep's end.
- Two cancels of everything closer together than the consumer's wait, neither after a stale
  authorization nor after a shorter retry time the venue stated. One order can be named twice in less: a
  wait covers every order, so an order whose own cancel was refused late in it is named again at its end.
- A venue that penalises a cancel it refuses, for which a repeat in each wait costs more than the order's
  rest.
