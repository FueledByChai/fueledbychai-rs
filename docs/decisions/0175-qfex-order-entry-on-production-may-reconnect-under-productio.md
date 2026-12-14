# 0175 — QFEX order entry on production may reconnect: under production_reconnecting every connection is a fresh start with no order open and the position the account holds, amending 0166

Status: accepted
Date: 2026-12-13

## Context

- Decision 0166 admits QFEX order entry on production under `production_supervised` alone. Its
  codec serves one connection epoch (item 4, fence (a)), starts empty and flat (fence (b)), and its
  run rules have the consumer never reconnect (rule (a)), end each session within 3600 s (rule
  (l)), restart the proxy after each process (rule (k)), and the owner present throughout (item 9).
- A consumer under it stops for good at the first disconnect, usually holding a position, and
  cannot start again until the owner has closed that position by hand.
- What the runs of 0166 showed still holds: a graceful close and an abrupt drop each cancelled an
  acknowledged resting order on both accounts (item 8); every resync's page agreed with REST, the
  latest first agreeing read ending 2199 ms after its submit (item 7); positions followed the 4
  fills shown (item 6).
- Not measured, and named by 0166 item 16: whether a drop reaches a place not yet acknowledged or
  `Unknown`, pages listing resting orders at a resync, a short position on REST, how long a
  `fill_response` may trail its order's end, and a connection past an hour.

## Decision

1. **The mode.** `qfex.exec.mode` takes a fourth value, `production_reconnecting`. Its guard,
   settings, caps, plan and refusals are `production_supervised`'s (0166 items 2, 3, 5, 7 and 8),
   and it is no probe mode. `production_supervised` is unchanged: a consumer opts in by name.
2. **Every connection epoch is served, each a fresh start.** Fence (a) is lifted. At each opening
   the codec forgets every order an earlier one placed, then authenticates, arms and resyncs as at
   its first. It sends no read of missed fills (0164): the position stated at item 3 already holds
   them.
3. **A start lists no order and may hold a position.** The resync still ends its epoch before
   `ResyncEnd`, counted, when its page lists any row or a positions row, on any symbol, counts an
   open order; the pacing then tries again. A non-zero position no longer ends it: each on a held
   symbol is one `ResyncPosition`, its sign as REST writes it.
4. **The resync is trustworthy under this mode**, as 0166 item 6 has it for one start, now at
   every start: it precedes every place of its epoch, its page is empty, and REST counts no open
   order.
5. **Fence (c) stands**: a cancel's update states no filled part.
6. **What the consumer does, in place of 0166 item 10's rules (a), (a2)'s flat start, (k) and (l)
   and item 9's presence, empty-account check and restart of every run:**
   - At each epoch's end it starts its registry and fill ledger over, before the next resync, so
     that resync seeds the position (0055). It mints client ids on from the same mint, never
     reusing one.
   - Its pacing's floor is at least the 6 s lag bound, so a place in flight at the drop has passed
     the 500 ms speed bump, and its order shown or ended, before the page that must be empty is
     read.
   - After a restart it places only once the resync has ended, and it compares the position stated
     with the one it held. A difference its resting and in-flight orders at the drop cannot
     explain stops quoting until the owner looks.
   - An update or a fill naming an order of an earlier epoch, or an order that is not its own,
     stops quoting: that is the unmeasured case, a place the drop did not reach.
   - A stop the owner or a limit of the consumer's made before the drop holds after it.
   - It sets no span. A connection may live as long as QFEX keeps it.
7. **What still holds of 0166**: one account, one process, one order-entry connection, nothing
   else trading any account of the user, the arm before any place, and rules (b) to (j) and (m),
   a disconnect no longer being a rule (f) stop.
8. **This is not 0166 item 16's admission.** FBC-i6v1 and the measurements it waits for stay open.

## What the owner decided

On 2026-12-13 the owner wrote: "i don't want to have any timelimit on live trading, and we should
just be reconnecting automatically on disconnects, and resuming trading". Told that this replaces
parts of 0166 and asked "OK to open the fueledbychai-rs PR?", the owner answered "yes". Merging the
pull request that carries this record accepts its text.

## Alternatives

- **Change `production_supervised` in place.** Not taken: its one epoch and flat start are what a
  consumer already built on it relies on.
- **Reconcile across the drop on one registry**, with 0164's trades reads and 0174's history reads
  ending each order the drop cancelled. Not taken now: every replayed fill is untimed, so fbc-oms
  refuses it (0132 item 5) and a missed fill would leave the position in disagreement with no way
  on but a restart.
- **Cancel what a start lists.** Not taken: a row may be another client's or a stop order, and
  QFEX's own cancel-on-disconnect normally leaves none.
- **Wait for 0166 item 16's captures.** Not taken, on the owner's word.

## Consequences

- A disconnect costs a pause, and a position is carried through it unquoted.
- A fill missed in the drop reaches the consumer as position alone, with no price or fee: what it
  records of that fill it must take from elsewhere.
- An order left resting, the owner's included, keeps a session from starting until it is gone.
- The unmeasured cases are met by stopping, not by evidence that they cannot happen.

## What would show this was wrong

- An order placed before a drop found resting, or filling, after a later epoch's `ResyncEnd`.
- A `ResyncPosition` that differs from QFEX's app, in size or in sign.
- A page left empty while an order of the account rests.
