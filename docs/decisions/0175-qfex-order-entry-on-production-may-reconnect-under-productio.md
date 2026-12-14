# 0175 — QFEX order entry on production may reconnect and go on trading by itself: under production_reconnecting every connection is a fresh start with no order open and the position the account holds, amending 0166, and 0005, 0012, 0013, 0055, 0139 and 0159 for this mode

Status: accepted
Date: 2026-12-13

## Context

- Decision 0166 admits QFEX order entry on production under `production_supervised` alone. Its
  codec serves one connection epoch (item 4, fence (a)), starts empty and flat (fence (b)), and its
  run rules have the consumer never reconnect (rule (a)), end each session within 3600 s (rule
  (l)), restart the proxy after each process (rule (k)), and the owner present throughout (item 9).
- A consumer under it stops for good at the first disconnect. If it then holds a position, it
  cannot start again until the owner has closed that position by hand.
- What the runs of 0166 showed still holds. A graceful close and an abrupt drop each cancelled an
  acknowledged resting order on both accounts (item 8). Each of the ten place-stage resyncs read an
  empty page beside `open_orders` 0 (its Context). Every comparison agreed at its first read, the
  latest ending 2199 ms after its clock's start (item 7). Positions followed the 4 fills shown.
- Not measured, and named by 0166 item 16: whether a drop reaches a place not yet acknowledged, or
  an order of an earlier connection; what a close by QFEX itself does to resting orders; whether
  the arm cancels what is open; pages listing resting orders at a resync; a short position, on REST
  or the stream; a partial or a maker fill; how long a `fill_response` may trail its order's end;
  and a connection past an hour. The one unplanned end in a committed capture was a server close
  with no code (`fixtures/qfex/exec-recorded/hold-production/README.md`).
- What QFEX's pages say (read 2026-12-13). Enabling cancel-on-disconnect cancels every open order
  of the account, and so does the drop of an armed connection, whichever connection placed them
  (https://docs.qfex.com/websocket/channels/trade/cancel_on_disconnect). `GET /user/positions`
  answers from a cache. Of two changelog entries of 4 December 2026, one says old or partial data
  is still answered and "An empty array can also indicate a cache miss"; the other says a missing,
  incomplete or stale snapshot answers 503 (https://docs.qfex.com/websocket/changelog). The
  positions channel sends each cached position on subscribing and refreshes every 60 s, with no
  promise of a longest delay (https://docs.qfex.com/websocket/channels/trade/positions). None says
  how a short is signed.

## Decision

1. **The mode.** `qfex.exec.mode` takes a fourth value, `production_reconnecting`. Its guard,
   settings, caps, plan and refusals are `production_supervised`'s (0166 items 2, 3, 5, 7, 8 and
   15), and it is no probe mode. `production_supervised` is unchanged: a consumer opts in by name.
2. **Every connection epoch is served, each a fresh start.** Fence (a) is lifted. At each opening
   the codec forgets every order an earlier one placed, then authenticates, arms and resyncs as at
   its first. It sends no read of missed fills (0164): the position stated at item 3 is taken to
   hold them.
3. **A start lists no order and may hold a position.** The resync still ends its epoch before
   `ResyncEnd`, counted, when its page lists any row, or when a positions row, on any symbol,
   counts an open order or states a position on a symbol the spec table does not hold. The pacing
   then tries again. A position on a held symbol no longer ends it: each is one `ResyncPosition`,
   its sign as REST writes it.
4. **The resync is trustworthy under this mode**, as 0166 item 6 has it for one start, now at
   every start: it precedes every place of its epoch, its page is empty, and REST counts no open
   order. Unlike 0166's one start, orders of this process may precede it and it may seed a
   position, so its trust also rests on item 6's floor and position check, which the consumer
   keeps and the codec does not enforce.
5. **Fence (c) stands**: a cancel's update states no filled part.
6. **What the consumer does.** This replaces 0166 item 10's rules (a), (a2)'s flat start, (k)'s
   restart by hand and (l), and item 9's presence, empty-account check and restart of every run.
   - **Starting over.** At each epoch's end it logs every order its registry counts resting, in
     flight or `Unknown`, by client id and venue id. Before the next resync it starts over: a new
     registry and fill ledger, with a new link, planner and all else built on them, and no
     authorization kept. The old ones go first, so that the market lease is free. 0055's "once per
     process" reads "once per registry" here. Client ids go on from the same mint, none used twice.
   - **The floor.** Its pacing's floor is at least the 6 s lag bound, so that a place QFEX had
     received has passed the 500 ms speed bump, and its order shown or ended, before the page that
     must be empty is read. A new session in the same process waits as long. Its pacing keeps
     trying for as long as an outage lasts.
   - **The position.** At an epoch's end, for each market that had passed the check below, it keeps
     the position it held, and the unfilled quantity of each order resting, in flight or `Unknown`,
     or ended within the last 6 s (a cancel states no filled part, item 5). A market that had not
     passed keeps what it already had. While nothing is kept at all, as at a process start, every
     market passes, and the owner's press is the check.
     - A market where it held a position, or kept such an order, first waits until the latest
       `position_response` of this connection equals the position stated. REST may leave a market
       out, which is then seeded flat, so REST alone cannot say "flat".
     - Then, and at once on any other market, the position stated must lie between the one held
       less the sells kept and the one held plus the buys kept. Otherwise it stops.
   - **What else starts over.** On any of these it places nothing more, ends the session by a
     graceful close, and opens a new one after the floor:
     - a market's streamed position that differs from the one stated, before the first place on
       that market. This may repeat as often as it takes: nothing is placed there meanwhile, and
       the alert below covers it;
     - a place or cancel of ours answered `Unknown` while its connection is open. One whose
       connection has ended changes nothing: its order is already kept above;
     - an order of ours ended by a `CANCELLED` that no cancel of ours named, as rule (c) has it (a
       post-only order QFEX refused is not one): it may be an earlier connection's
       cancel-on-disconnect, arriving late;
     - a fill of an earlier epoch's order, whose size it keeps as an unfilled quantity beside the
       position held before it, or an update showing such an order open. This is the unmeasured
       case, an order the drop did not reach, and closing this armed connection asks QFEX to
       cancel it.

     However many of one kind a connection brings, they count once. Any of the last three again on
     a later connection, within a time the consumer sets, is a stop. An update that only shows an
     earlier epoch's order cancelled is logged and changes nothing. An epoch's end is never itself
     a stop, whether by a silence (0160), the authentication deadline or a refused login: the
     consumer cannot tell them apart (FBC-dmlw).
   - **The owner's last press stands.** A new registry starts disarmed and Cancel-only. The
     consumer keeps, outside it, each market's last press by the owner (Start, Flatten, Wind-down
     or Kill), one made while the line is down included, and whether a stop, or the journal's move
     to Cancel-only (0139), has come since. Once a start passes, it repeats that press by itself.
     If a stop has come since, it presses nothing until the owner does. If the journal's move has
     come since, it does not repeat a Start. This amends 0012, 0013 rule 1 and 0139 item 5 for this
     mode: each of them lets no reconnect arm a market. It gives each new registry's trip to the
     journal before arming (0139 item 2). The totals its limits are judged on carry across, a
     change of position with no fill counted at the mark.
   - **A process start is not a reconnect.** 0013 rule 1 stands: nothing is placed until the
     owner's press, made after the owner has seen no open order in QFEX's app and compared the
     position there with the one stated, flat included.
   - **Stops and alerts.** A stop is rule (f)'s sequence, without rule (k)'s restart: Kill, the
     cancels, a graceful close. No connection opens after it until the owner asks for one. What was
     kept is then dropped, and nothing is placed until the owner's press, made as at a process
     start. The consumer alerts the owner at every stop. It also alerts, and repeats the alert,
     whenever it has been unable to place, a lost line included, for longer than a time it sets
     while it holds a position, or cannot say that it holds none. An alert names the position last
     held and the orders last logged. Something outside the process alerts when the process is gone.
   - **The proxy.** Order entry still goes through rule (k)'s proxy. In place of the restart after
     each end, the proxy closes its connection to QFEX within a bounded time once the consumer's
     side has closed or gone dead. The owner sets this on the proxy's host, and checks it once, by
     cutting the path, before the first run without the owner present.
   - **By hand.** The owner may look in QFEX's app at any time. Before placing, cancelling, closing
     or moving funds there, the owner ends the process and restarts the proxy (0159 item 5).
     0159's items 2 to 5 are met once per process, not per connection, and the traded account may
     hold a position at its start.
   - **No span.** A connection may live as long as QFEX keeps it. The fill ledger's bounds, which
     rule (l) set, are the consumer's, and it runs the retention pass (0157).
7. **What still holds of 0166**: one account, one process, one order-entry connection, nothing
   else trading or connecting to any account of the user but the owner's look above, and the arm
   before any place. Of item 10's rules: (a2) but for its flat start, its position check read as
   item 6's; (b), (d), (e), (g) to (j) and (m); and (c) and (f) but for what item 6 changes. Rule
   (d) stands though the tickets 0166 item 11 names have landed: in this mode nothing crosses the
   market to close a position, and 0156's disaster stop waits for the owner.
8. **This admits reconnecting, unattended running for this mode alone, ahead of 0166 item 16's
   list, on the owner's word below.** FBC-vszp, which 0166 item 14 has block it, does not: rule
   (e) keeps other clients off the account, and an update naming no order of ours is a stop.
   FBC-i6v1 and the measurements it waits for stay open. Where 0005's I5 counts an order `Unknown`
   until the ladder resolves it, here one in flight or `Unknown` at a drop stops counting once a
   start's page, read after the floor, is empty.

## What the owner decided

On 2026-12-13 the owner wrote: "i don't want to have any timelimit on live trading, and we should
just be reconnecting automatically on disconnects, and resuming trading". Told that this replaces
parts of 0166 and asked "OK to open the fueledbychai-rs PR?", the owner answered "yes". The owner's
approval of this text is recorded on the epic, as 0149 asks.

## Alternatives

- **Change `production_supervised` in place.** Not taken: its one epoch and flat start are what a
  consumer already built on it relies on.
- **Reconcile across the drop on one registry**, with 0164's trades reads and 0174's history reads
  ending each order the drop cancelled. Not taken now: every replayed fill is untimed, so fbc-oms
  refuses it (0132 item 5) and a missed fill would leave the position in disagreement with no way
  on but a restart.
- **Cancel what a start lists.** Not taken: a row may be another client's or a stop order, and by
  QFEX's page the next start's arm cancels an open order of ours by itself.
- **Take REST's position alone.** Not taken: a market it leaves out would be quoted as flat while
  the account holds a position.
- **Stop at every unexplained event.** Not taken: a request in flight at a drop, or a late
  cancel-on-disconnect, is an ordinary disconnect, and the owner asked to go on.
- **Wait for 0166 item 16's captures.** Not taken, on the owner's word.

## Consequences

- A disconnect costs a pause, and a position is carried through it unquoted.
- A fill missed in the drop reaches the consumer as position alone, with no price or fee: what it
  records of that fill it must take from elsewhere.
- An order left resting, the owner's included, keeps a session from starting until it is gone. By
  QFEX's page each start's arm, and each end of an armed connection, cancels every open order of
  the account, one placed by hand included. No run measured the arm's, and stop orders and TWAPs
  are not known to be covered.
- REST and the stream may answer from one cache. A stale position both state is caught only by rule
  (c)'s stream check, at QFEX's next refresh.
- A short's sign has not been seen. The first short filled on a live connection shows it: rule
  (c)'s stream check stops if the stream states it otherwise. A first short filled during a drop
  would be caught by neither source if both left out the sign.
- A limit that stops trading leaves the position as it is until the owner acts (0012, rule (d)).
- Item 6 is the consumer's. Nothing in this repository tests it.
- The unmeasured cases are met by starting over and then by stopping, not by evidence that they
  cannot happen.

## What would show this was wrong

- An order placed before a drop found resting, or filling, after a later epoch's `ResyncEnd`.
- A `ResyncPosition` that differs from QFEX's app, in size or in sign.
- A page left empty while an order of the account rests.
- An ordinary disconnect that ends in a stop.
