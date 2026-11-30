# 0160 — An order-entry connection that hears nothing within the consumer's silence window ends as a drop, and one whose venue declares an order-entry connection lifetime rotates the consumer's margin before it, amending 0015, 0058 and 0104 and augmenting 0033, 0053, 0056 and 0115

Status: accepted
Date: 2026-11-29

## Context

- **The gap (FBC-ai32, story BT-402).** 0033 gives a market-data socket a silence window and a
  rotation before the venue's connection lifetime. 0056 gave the order-entry session its
  codec's HTTP requests and timers, with the keepalive as the codec's own timer, but no silence
  alarm and no rotation; its Consequences leave both to FBC-ai32. So an order-entry connection
  whose path has died without a close (a half-open TCP connection) stays open. Fills, cancels
  and order events stop arriving while the session still takes places. The write-stall window
  (0036) catches a peer that stops reading only once a write fills the socket's buffers, which a
  quiet session may never do.
- **What a quiet account hears.** Neither Paradex's nor QFEX's order-entry codec sends a client
  keepalive.
  - Paradex: its WebSocket introduction page says the server pings every 55 seconds, a pong is
    owed within 5 seconds, and each pong renews the connection for 60 seconds. It states no
    maximum lifetime, as Paradex's `MdCaps` already cites
    (`crates/venues/fbc-venue-paradex/src/factory.rs`). The order-entry codec sends no ping of
    its own (`src/exec/read_only.rs`); a client ping is FBC-jkly's. Nothing but those pings is
    known to arrive on a quiet account.
  - QFEX: its authenticate page says the server closes a connection not authenticated within a
    minute and, once authenticated, keeps it alive with periodic WebSocket pings. It gives no
    interval and no lifetime. The hour-long hold on production (0146) saw no ping before
    authentication, a ping about every 10 s after it and no server close, and it heard
    `position_response` data frames with nothing traded, whose times it did not record
    (`fixtures/qfex/exec-recorded/hold-production/README.md`). That speaks for production alone
    (0146 item 8); pre-production, a longer lifetime and an armed connection were not measured
    (the same README).
- **What exists.** `Liveness` (0033) does not depend on the market-data session: a window and a
  margin, built by `Liveness::new` with no `Default` and zeros refused, and a check of the
  margin against a declared lifetime. `ExecCaps` (0015) declares no lifetime. `MdCaps`'
  `max_conn_lifetime` covers market data alone, so a venue whose order-entry connections expire
  cannot say so (0003).
- **The nearest precedent.** The resync deadline (FBC-nwpr, which no record decides) ends an
  order-entry epoch as a drop. Its firing calls no codec, takes no stamp and has no journal record
  of its own. The epoch's `Closed` is journaled, the handler is told, and the next epoch is paced.
  It wakes the turn through the request deadlines' wake, so the ways a turn wakes, and the
  deterministic order it polls them in (0107 item 6), stay as they were. It and a failed arm end the
  epoch only once the input being handled and the commands waiting are taken, a cancel among them
  going out (0058 for the arm; the deadline's code does the same). The session lets the socket go
  with no close frame at a drop, a failed arm and a resync deadline. It sends a close frame only at
  a stop or at a reconnect its codec asks for, and then only when the buckets admit a control frame
  (0030 item 6) and the socket takes it at once; the socket is dropped without waiting for the
  venue's reply.
- **What the handler can be told.** 0033 reports a silent market-data stream through
  `MdEvent::Health { Stale }`. Order entry has no such event. `ExecEvent::Conn` is the codec's to
  push. 0039 rejected events the runtime invents in a codec's stream, and a new event variant for
  an epoch's end, since the events are the venue boundary's contract (0014). fbc-live's link
  reads a pushed `Closed` as the codec's own close. `ExecHandler::on_epoch_end` carries no cause;
  FBC-dmlw, open, gives it one.
- **Cancel-on-disconnect.** Paradex cancels the orders placed on a connection when it disconnects
  "unexpectedly", and its caps declare that an arm covers no order already open, since no page says
  one does (0080). An armed QFEX connection's drop cancels every open order of the account, other
  connections' included, and its arm lapses with the connection (0121 item 1). QFEX offers no disarm
  (0141), and whether its graceful close cancels is not measured yet (0132 item 4's drop test
  measures it).

## Decision

This amends 0015, 0058 and 0104 and augments 0033, 0053, 0056 and 0115 (it supersedes
nothing).

1. **The configuration.** `ExecSessionConfig::liveness` is the consumer's `Liveness` (0033): a
   silence window and a rotation margin, with no default (0009) and zeros refused. When it is
   built, before it plans an endpoint, a socket session refuses a margin that is not below the
   venue's order-entry lifetime (item 5), with
   `ExecSessionError::Session(SessionError::Liveness(MarginNotBelowLifetime))`. A venue that
   declares no lifetime takes any margin, and an in-process session is not checked (item 9).
2. **What the window hears.** Each connection of a session has a window of its own: the order
   connection and each other endpoint (0115). It runs from the epoch's open, once its `Opened`
   is journaled and before `on_open`, so it covers the authentication. It starts again at each
   WebSocket message read on that connection: a data frame, decoded or not, a ping, a pong or a
   close frame. Nothing else starts it again: not a codec timer, an HTTP result, a command
   submitted, a frame the session writes (the codec's keepalive among them), or another
   connection's frame. A frame already waiting when the window runs out (a write held the
   session, 0036) counts as heard. A window past the end of the clock never runs out.
3. **A silence.** The window is judged between writes, once a turn has taken its input: while a
   write waits on its peer, timers fire and results come back as 0036 and 0056 have them, and a
   turn that found the window not run out writes what it would, the next turn judging it again.
   Once a connection's window has run out:
   - its turn takes no codec timer of the epoch, so between writes none fires on a silent
     connection, and a frame already waiting is read as heard (item 2);
   - the turn that finds it run out with no frame waiting ends the epoch before it arms,
     resyncs or sends a waiting command there. An HTTP result or another endpoint's frame that
     the turn took first is handed on first, as any input is, and what the codec then asks for
     is executed as any input's is. One that comes at the very instant the window runs out is
     taken before the silence or after it, as the turn's polling order has it, and either is
     correct, as for the resync deadline;
   - the socket is let go with no close frame, as at a failed arm or a resync deadline;
   - the epoch ends as a drop: its `Closed` is journaled, the handler is told (item 4), and the
     next epoch opens after the pacing's floor, within its attempt budget (0023, 0033);
   - it is counted once (`ExecCounters::silences`), whatever fell due with it: a rotation, the
     resync's deadline or the arm's included, and the commands waiting then are not written.

   Its firing calls no codec, takes no stamp or ingest sequence and has no journal record of its
   own. The epoch's codec timers then fire into nothing, dropped and counted (0056).
4. **What the handler is told.** What a drop tells it. `on_epoch_end` is called once for the
   epoch, after its last event (0039, 0053). From the silence or the rotation,
   `ExecOrders::may_place` is false until the next epoch's arm is accepted and its resync has
   ended (0058). Each command still waiting once the epoch has ended is reported
   `NotSent(Disconnected)`, as while the session waits to reconnect (0057). Each request
   written and unanswered reaches `on_rpc_timeout` once, at its own deadline (0057, 0090). No
   cause is told: FBC-dmlw gives an epoch's end its cause, a silence and a rotation among them.
5. **The order-entry lifetime.** `ExecCaps` gains a mandatory
   `max_conn_lifetime: Option<Duration>`: the longest the venue keeps an order-entry connection
   open before it closes it, the same for every connection `plan_exec` plans, and `None` where
   the venue states no limit. It has no `Default` and is not `#[non_exhaustive]` (0003, 0015),
   and each venue's value cites its source (item 11).
6. **A rotation.** Where the venue declares a lifetime, each connection of a socket session
   rotates `lifetime - margin` after its epoch opened. From the turn that finds it due with the
   window not run out, the epoch arms and resyncs nothing more and takes no place, batch of
   places or amend: each is `NotSent(Disconnected)`, as before its arm and resync (0058). That
   turn takes the commands waiting, a cancel or a control command among them going out, as a
   failed arm's does (0058), then ends the epoch and lets the socket go with no close frame, as
   at a silence. It is counted once (`ExecCounters::rotations`), unless the same turn finds the
   arm failed or the resync's deadline passed, which end the epoch as a drop, counted as such.
   It is not a drop: the next epoch opens without waiting the floor, its attempt counted
   against the budget, and the old connection is let go before the new one opens (0033). The
   handler is told as item 4 says. Only a declared lifetime rotates a connection.
7. **Orders across either end.** Either end leaves orders as a drop does, and nothing is resent:
   - a request written and unanswered keeps its deadline across the reconnect and ends
     `Unknown`, which counts as resting until fbc-oms's Unknown ladder or a resync resolves it,
     and is never written again (0005, 0057); an HTTP query's deadline stands once its epoch
     has ended (0081);
   - the armed state and every market's state are unchanged (0012, 0013 rule 1);
   - the next epoch arms again where the protection lapses with the connection, resyncs, and
     takes no place or amend until both are done (0058, 0121);
   - an order of ours that its resync shows resting, on a venue whose arm does not cover the
     orders already open, holds its market until it ends, and the consumer cancels it (0080).
8. **Several connections.** A connection's silence or rotation ends its own epoch alone: it
   reconnects through its own pacing while every other connection's epoch stays open (0115
   item 5). Only the order connection carries commands (0115 item 1), so another's rotation has
   none to take. Another endpoint's outage still holds no place (0115 item 7, FBC-rta5).
9. **An in-process stream.** An in-process session (0104) has no silence window and no
   rotation, as 0033 gives a poll endpoint none. Its peer answers only at its due instants on
   the shard clock, and may stay quiet for as long as the simulation gives it nothing to answer,
   so a quiet simulation is not a silence.
10. **The journal and replay.** No record kind or field is added, and the writer still writes format
    version 10. The journal holds a silent or rotated epoch's last inputs, what a rotation's turn
    sent as any encode, its `Closed` and the next epoch's `Opened`, as for any drop. Decoder replay
    ends the epoch at its `Closed` and hands the handler the events and the epoch ends the live
    session handed it (0138). Exact replay compares nothing new: the session asks the codec for
    nothing at a silence, and what a rotation's turn encodes is compared as any encode (0142
    item 1).
11. **What each venue declares, and the samples' windows.**
    - Paradex: `None`, citing its WebSocket introduction page, which states no maximum and
      renews a connection at each pong.
    - QFEX: `None`, citing its authenticate page, which states only the one-minute
      authentication deadline and the server's periodic pings, and the production hold (0146),
      which saw no server close within its hour; the earlier run's close came during a QFEX
      outage. A longer lifetime is not measured.
    - The conformance toy: `None`.
    - Hibachi and Binance USD-M declare `exec: None` and change nothing (0015).
    - The silence window is the consumer's number (0009) and no capability. Paradex's samples
      fix it at 90 s, above Paradex's 55 s between pings and the 60 s a pong renews, and the
      QFEX probe at a day, as its resync deadline is: its sessions keep one connection attempt
      (0148 item 7), and its own records decide what ends them. Each takes a 1 s margin, fixed
      in code as each sample's pacing, write stall and resync deadline are.

## What it amends and augments

- **0015.** `ExecCaps` is `{ order, fills, max_conn_lifetime }`: an exec block also states how
  long its connections live. Everything else in 0015 stands.
- **0058.** An arm whose deadline falls due as its epoch's window runs out ends the epoch as a
  silence, counted there and not in `arm_failures`, with the commands waiting not taken first,
  where 0058 takes them (item 3); an epoch whose FBC-nwpr resync deadline falls due then ends
  the same way. 0058's gate also holds every place and amend from a rotation on (item 6).
- **0104.** Item 2's "every other path is the socket session's" no longer holds for the window
  and the rotation, which an in-process session has not (item 9).
- **0033.** Order entry takes the same configuration, window and rotation, with four
  differences. A silence is told through `on_epoch_end` alone, since no event reports a stale
  order-entry stream. Neither a silent nor a rotated connection sends a close frame, where
  0033's market data sends one at both. A rotation first takes the commands waiting, and its
  epoch places nothing from then. And between writes no codec timer fires on a connection whose
  window has run out, since an order-entry codec's keepalive is its own timer (0056) and 0033
  writes no keepalive on a silent stream; one may fire while a write waits, as 0036 has it.
  Market data is unchanged.
- **0053.** `ExecSessionConfig` gains `liveness`, and an epoch also ends at a silence or a
  rotation.
- **0056.** Its Consequences left the silence alarm and the rotation to FBC-ai32; this record
  gives them.
- **0115.** Each endpoint of its item 2 has its own window and rotation (item 8).

## What the owner decides

Approving this text (0149) approves items 1 to 11 and the recommended option of each choice
below, which the Decision states; another option changes the items named.

- **What a silent connection writes (item 3).**
  - (a) nothing: every command still waiting is `NotSent(Disconnected)`;
  - (b) what a rotation's turn writes (item 6): cancels and control commands, places and
    amends refused;
  - (c) everything waiting, as at a failed arm or a resync deadline.

  Recommended: (a). Unlike a rotating connection, a silent one is presumed dead. A write into
  it is reported sent and settles only at its deadline, as `Unknown`. `NotSent` lets the
  consumer cancel again as soon as the next epoch authenticates, and the venue's protection
  takes the orders placed on the connection once it sees the drop.
- **How a silent or a rotated connection is let go (items 3 and 6).**
  - (a) with no close frame at either, as at a drop, a failed arm or a resync deadline;
  - (b) none at a silence, and at a rotation a close frame as at a reconnect the codec asks for
    (Context, the nearest precedent);
  - (c) a close frame at both, as 0033's market data sends.

  Recommended: (a). After a close frame the connection's orders may rest unprotected through
  the reconnect: on Paradex, whose protection fires only on an unexpected disconnect, until the
  consumer cancels them (0080); on QFEX, unless its graceful close cancels, until the next arm
  is accepted, since an account-wide arm lapses with its connection (0121 item 1). Without one,
  the venue's protection takes them as at any drop: a rotation costs the consumer its orders
  until the next epoch places, and a connection the window wrongly judged dead leaves none
  resting unprotected.
- **Where the lifetime is declared (item 5).**
  - (a) on `ExecCaps`, one value for every planned connection;
  - (b) on each `ExecEndpoint`;
  - (c) on `OrderCaps`.

  Recommended: (a). No venue declares one today, and it reads as `MdCaps`' does. It describes a
  connection, not an order, so fbc-oms's planner and permits, which read `OrderCaps`, never see
  it. A venue whose connections live differently is a falsifier.

## Alternatives

- **The window from authentication:** rejected. The alarm would not notice a venue that accepts
  the socket and never answers, where the codec keeps no deadline of its own. The window from
  the open also covers QFEX's time to its first ping, about 10 s, which any useful window
  exceeds.
- **Data frames alone as heard:** rejected. On Paradex's quiet account only the server's pings
  are known to arrive, so no finite window would be safe there (0033).
- **A runtime keepalive for order entry:** not taken. 0056 gives the keepalive to the codec's
  own timer; a client ping whose answer starts the window again is FBC-jkly's for Paradex.
- **A declared server heartbeat checked against the window:** not taken. A ping interval is a
  lower bound on a safe window, not a bound: the time to the first ping and its jitter matter
  as much, QFEX states no interval, and its production figure does not speak for
  pre-production.
- **Make before break:** rejected, as in 0033. An overlap buys nothing on either protection. An
  armed account-wide connection's end cancels the account's orders whatever else is open
  (0121), and a per-connection one's end cancels or leaves its own orders.
- **A handler call naming an end's cause, journaled and handed back by decoder replay:** not
  taken. It is FBC-dmlw's change, made once for every cause, and `on_epoch_end` alone tells
  the consumer at once that the connection is gone with no journal change.
- **The runtime pushing `ExecEvent::Conn { state: Closed }`:** rejected. It is the runtime's
  invention in the codec's stream (0039), and fbc-live's link would read it as the codec's own
  close.
- **A rotation that ends before the commands waiting are taken:** rejected. A cancel waiting on
  a connection known alive would be `NotSent`, and its order would rest until the next epoch
  could cancel it, where a failed arm and the resync deadline let it go out (0058).
- **A quiet rotation:** not taken. From `lifetime - margin` it would also wait for the answers
  in flight and read until the venue closes, bounded by the lifetime. No venue declares a
  lifetime, so its steps would serve none; the record for the first venue that declares one can
  take them, with that venue's close in hand.
- **A window on the in-process stream:** rejected (item 9).
- **The order connection's window alone:** rejected. Each endpoint is a connection of its own
  that can die alone (0115 item 5).
- **A flag for each sample's window:** not taken (item 11).
- **The other options of each choice** in What the owner decides.

## Consequences

- Every consumer gives each order-entry session a silence window and a rotation margin; neither
  has a default. A test on tokio's paused clock that moves the clock past the window sets one it
  never reaches (`Duration::MAX`), as 0033 has it.
- The window must exceed the longest gap between frames on the venue's quiet connections: on
  Paradex, the 55 s between pings; on QFEX production, the time from the open to the first ping
  after authentication and the interval between pings; pre-production is not measured. A window
  too short ends healthy connections, and on an armed venue each such end lets the venue's
  protection fire: on QFEX, on every order of the account.
- A half-open connection is noticed one window after its last frame. The venue notices it by its
  own means: on Paradex, the missing pong; on QFEX, after a time the hold could not measure,
  since a pong answered each of its pings. Its protection then takes the connection's orders; on
  QFEX, every order of the account, those the next epoch placed included if it acts on the end
  after that epoch places, and a rotation, whose next epoch opens without the floor, leaves it
  the least time to act first. The consumer sees such cancels as cancels not ours (fbc-live,
  FBC-aoh5).
- On a venue whose protection fires on a drop, each rotation cancels the connection's orders as
  any drop does; with a close frame there (the second choice's (b) or (c)), they would instead
  rest unprotected through the reconnect, as that choice says.
- fbc-live's link notes such an end with `ENDED_UNSAID`, or with a venue error the epoch noted
  before it, neither of which names a silence or a rotation, until FBC-dmlw. Nothing in fbc-oms
  or fbc-live changes.
- No venue declares an order-entry lifetime, so only test factories rotate. A margin that leaves
  a connection less time than its authentication, arm and resync take rotates it before it
  places, and each rotation spends an attempt of the pacing's budget.
- Replay cannot tell a silence or a rotation from another drop; the counts are the live
  session's alone. Journaling an end's cause is FBC-dmlw's, and the market-data alarm's
  FBC-9z0's.
- The change touches every `ExecCaps` literal and every `ExecSessionConfig` literal in the
  workspace.
- Proof: `crates/fbc-runtime/tests/exec_liveness.rs` holds the done line: a silent order
  connection ends its epoch as a drop and reconnects through the pacing, and a connection whose
  venue declares a lifetime rotates before it. `tests/exec_session.rs`, `tests/exec_endpoints.rs`
  and `tests/exec_replay.rs` in fbc-runtime, the gate's unit tests, and
  `crates/fbc-core/tests/ui_caps/`, hold the rest.

## What would show this was wrong

- A connection ended as silent although a frame of any kind arrived on it within the window.
- Between writes, a codec timer fired on a connection whose window had run out; or, once a turn
  found the window run out with no frame waiting, an arm, a resync or a waiting command was
  written there before its epoch ended.
- A rotation whose turn reported a cancel waiting then `NotSent(Disconnected)`, or wrote a place
  or an amend.
- A silence or a rotation after which a command was written again, the armed state or a
  market's state changed, or a place or an amend went out before the next epoch's arm and
  resync.
- A decoder replay of a journal holding an epoch a silence or a rotation ended that hands the
  handler events or epoch ends other than those the live one heard.
- A venue whose order-entry connections live differently from one another, or close at a
  lifetime the venue does not state.
- A venue whose protection takes an armed connection's orders on a graceful close but not when
  its socket is let go, so a silence or a rotation leaves them resting unprotected.
- A consumer that must notice a half-open connection sooner than the venue's quiet gaps allow
  (then a client keepalive the venue answers), or must act on an end's cause before FBC-dmlw.
