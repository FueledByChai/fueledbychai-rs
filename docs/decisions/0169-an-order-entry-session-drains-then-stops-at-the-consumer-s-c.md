# 0169 — An order-entry session drains then stops at the consumer's call, handing on every frame and HTTP result each connection gives without waiting, journaled before its epoch's close, within the consumer's bound, augmenting 0036, 0053, 0056, 0057, 0058, 0078, 0080, 0104, 0115, 0138, 0142 and 0160

Status: accepted
Date: 2026-12-04

## Context

- **The stop today.** A consumer stops an order-entry session by dropping its `ExecControl`, and
  the epoch ends there, even inside the handler (0053):
  - an event the codec pushes after the drop is dropped and counted
    (`ExecSession::stale(Input::Event)`), and no effect is executed (0056);
  - what woke the turn as the control dropped, and a frame already waiting, is stamped but
    reaches no codec, and the epoch's `Closed` is journaled before it, so decoder replay (0138)
    feeds it to no codec either (0078 item 4). On the order connection this is
    `ExecSession::take_stopped` (`crates/fbc-runtime/src/exec_session.rs`); on every other
    planned endpoint it is `Legs::stop` (`crates/fbc-runtime/src/exec_session/legs.rs`, 0115
    item 8);
  - the HTTP requests still in flight are dropped (0056).
- **Where the stop is read.** 0078 item 4: once, where an input is taken, in the session's turn
  or as a write waits. An input taken while the control stood reaches the codec even when the
  control drops before it is handed on; its effects are not executed after the stop.
- **The gap (FBC-s3p2, story BT-402).** Codex r4217056359 and r4217056350 on PR #114.
  - A consumer that audits its account once it has stopped order entry cannot cover a fill, a
    position or an order event that arrived just before the stop. The frame is on the socket, or
    read into the WebSocket layer's buffer, and the stop hands it to no codec.
  - testnet_trade audits before it drops the control (its `DONE` line: every order of ours
    cancelled, the inventory unmoved, no fill and no order not ours). A frame that arrives
    between the audit and the drop is never audited, so `DONE ok` can miss it.
  - 0053's own falsifier names this consumer: one that needs the events of what it was handling
    when it stopped the session.
  - The ticket's first part, a decode error told while the session runs
    (`ExecHandler::on_decode_error`), landed in FBC-elg7.
  - 0166 item 16 lists FBC-s3p2 among what QFEX's unattended admission waits for. 0166 item 10's
    rule (f) is the stop sequence it serves. It ends in a graceful close, which 0166 item 8 shows
    cancelled an acknowledged resting order on QFEX.
- **What "already received" can mean.**
  - The session reads each connection through tokio: a WebSocket over TCP, TLS and SOCKS5 (0019,
    0020). A read takes what the runtime's I/O driver has reported readable. On the pinned tokio
    a yield to the runtime polls that driver before the task resumes; the shard host relies on
    it (0100), and `crates/fbc-runtime/tests/shard_host.rs`
    (`one_yield_to_the_runtime_polls_the_io_driver_before_the_task_resumes`) pins it.
  - tokio's cooperative budget cuts a task's reads short once spent: the read returns as if it
    would wait. `tokio::task::coop::has_budget_remaining` tells the two apart.
  - tungstenite's buffer holds whole frames already read off the socket (a second frame read
    with the first), and the start of a frame whose rest has not come.
  - An HTTP request runs as one future that drives the exchange and its connection together
    (`crates/fbc-runtime/src/http.rs`, `exchange`). A response already in the socket can take
    more than one poll of that future to end it: a kept-alive connection ends only once the
    exchange has dropped its sender, on a later poll than the one that read the response. Each
    connection's requests are kept in one set (`FuturesUnordered`), which polls each request at
    most once per poll of the set and wakes the task again when one woke itself.
  - An in-process stream gives a frame once its peer has made it due on the shard clock (0104).
  - Nothing the session holds says when the venue sent a frame.
- **What the ticket offered.** A drain of what is already received; that plus a round trip per
  connection; or a final REST position read by the consumer, which reads no frame and so does
  not meet its done line.
- **What no cap says.** No capability declares that a venue answers a request on a connection
  only after every frame it sent there earlier, and an account stream (0115) has no request to
  answer.

## Decision

This augments 0036, 0053, 0056, 0057, 0058, 0078, 0080, 0104, 0115, 0138, 0142 and 0160 (item
10). It supersedes nothing. Dropping the `ExecControl` stays the stop at once, as 0053 has it.
"The call" below is the first `drain_then_stop`; where the session reads it is item 2's.

1. **The call.** `ExecControl::drain_then_stop(&self, bound: DrainBound)` asks the session to
   hand on what it has received, then stop.
   - `DrainBound::new(Duration)` refuses zero (`DrainBoundError::Zero`) and has no default
     (0009), as `ResyncDeadline` does. A bound past the end of the clock never passes.
   - The call returns at once. It may be made from the handler, from another task or from
     another thread.
   - The first call's bound counts; a later call changes nothing.
   - The consumer keeps the control until `ExecSession::run` returns. Dropping it stops the
     session at once, a drain under way included (item 7).
   - `run` returns `Ok(())` once the drain has ended every epoch (item 6).
2. **Where the session reads the call, and where the drain begins.**
   - The session reads the call where it reads the stop (0078 item 4), where it takes an input,
     in its turn or as a write waits, and also after each input it hands on and each command it
     sends. The call wakes a waiting turn through the stop's wake, so the order a turn polls its
     wakes in is unchanged (0107 item 6). An input taken before the session read the call
     reaches the codec, and its events the handler, as 0078 item 4 has it for the stop.
   - From its reading of the call on, the session executes no effect a codec call asks for, on
     any connection. No frame is written, no HTTP request started, no timer set, no reconnect or
     provider rate refusal acted on, and nothing routed to another endpoint (0115 item 4). The
     one exception is a command the handler has been told was sent (`on_submitted`), whose
     effects are executed as at any turn (item 5). A write already under way is not
     interrupted.
   - While a write waits after the session read the call, no codec timer fires and no HTTP
     result is taken, where 0036 and 0056 have both go on; the drain takes the result.
   - From its reading of the call on, the session hands no request deadline to the codec
     (`on_rpc_timeout` is not called), sends no cancel-on-disconnect arm and no resync (0058),
     judges no silence and takes no rotation (0160), and sends no command that has not been
     reported sent. An arm failure or a resync deadline it finds then ends no epoch.
   - The drain begins:
     - on the order connection's open epoch, once the input the session is handing on has been
       handed on and the command it is sending has been written. A write under way completes
       first, or the write-stall window ends it and the epoch (0036, counted), and the drain then
       takes the other endpoints alone;
     - while the order connection waits to reconnect, or its attempt is under way, at once. The
       attempt is abandoned and no connection opens;
     - as the order connection opens, before `on_open`. Nothing is read on it, and its epoch,
       journaled opened, ends at once as item 6 ends an epoch (its `Closed` journaled, its socket
       let go as item 6 lets one go, the handler told) before the drain takes the other
       endpoints;
     - before the run connects anything, when the call came before `run`. The run connects and
       takes nothing.
   - When the order connection's epoch ended in the turn that read the call (its connection
     ended, a reconnect of it was asked for before the call, or its write stalled), its end is
     told as any end is, the drain takes the other endpoints alone, and nothing reconnects.
   - Another endpoint with no open epoch when the drain begins makes no attempt. One whose
     connection opens then is let go, not journaled opened, its codec never told.
3. **What the drain takes.**
   - At its beginning it settles the commands waiting (item 5). Then it yields once to the
     runtime (`tokio::task::yield_now`), so the I/O driver may report what the kernel has
     delivered (Context).
   - It reads with the runtime's cooperative budget. Whenever the budget is spent
     (`tokio::task::coop::has_budget_remaining` false), the drain yields before its next read or
     poll, so the shard host's other members (0100) are polled between, and a read or poll that
     the spent budget cut short is tried again.
   - **(a) Each connection with an open epoch**, the order connection first, then each other
     endpoint in plan order:
     - every WebSocket message a read gives without waiting (a data frame, a ping, a pong or a
       close frame). It stops at a read that would wait, at the connection's end, or at an input
       that asked to reconnect that connection's stream, a drained one or one taken before the
       session read the call whose effects it reached after: nothing more is read on it then, as
       its epoch would have ended there, though no reconnect is made. A frame is given once
       whole, which may take several reads of the socket, none of them waiting; the bytes of a
       frame not yet whole are left;
     - then every result that has come back of the HTTP requests that connection's calls asked
       for. The drain polls those requests, again while a poll leaves one of them ready to be
       polled again, and takes each result a poll ends. A request that a poll leaves waiting on
       its socket or a timer has not come back.
   - **(b) An in-process stream:** every frame its peer has made due by each read (0104).
   - Each input is taken as any turn takes it:
     - stamped from the shard's `IngestClock`;
     - journaled at its stamp in its open epoch, under Safety (0078), or under Normal for a
       ping, a pong or a close frame (0041), a ping or a close charged for its answer (0030
       item 6);
     - a data frame or a result decoded inside the venue's decode scope with the consumer's
       engine namespace (0015), its events handed to the handler as the codec pushes them (0053,
       0115 item 7);
     - one the codec cannot decode counted and told (`ExecHandler::on_decode_error`);
     - an HTTP result of an ended epoch journaled hashed whole, dropped and counted
       (`Input::Http`, 0056, 0078).
   - The effects the codec asks for are not executed (item 2). The WebSocket layer's own answer
     to a ping or a close frame it reads is written as at any read. The drain takes no codec
     timer firing, no request deadline, no command and no connection attempt.
   - It counts each message it reads and each result it takes (`ExecCounters::drained`).
4. **The bound.** `bound` runs from the drain's beginning, on the runtime's clock
   (`tokio::time::Instant`), which a paused runtime holds still (0107).
   - The drain checks it before each read and each poll. Once it has passed, nothing more is
     read or taken on any connection.
   - The drain is counted cut (`ExecCounters::drains_cut`) when the bound passed before the
     drain had read each connection it reads to a read that would wait, to its end or to a
     reconnect asked (item 3), and polled each connection's requests until a poll left none
     ready.
   - What it leaves is never stamped, journaled or decoded, as with frames still in a socket a
     drop lets go.
   - The drain waits for nothing the venue has yet to send. Its only waits are its yields.
5. **Commands.**
   - From the drain's beginning, `ExecOrders::submit` and `submit_control` refuse every
     command, `SubmitRefusal::Ended`; an authorization so refused is dropped unspent, releasing
     its orders (0152). From then on `ExecOrders::may_place` and `may_place_on` read false and
     `ExecOrders::unprotected` reads empty. Between the call and the drain's beginning,
     submissions are taken and these read as before.
   - Each command waiting at the drain's beginning, one submitted after the call included, is
     taken over (0152) and reported not sent, `NotSent(Disconnected)` (`on_submitted`), with
     nothing reserved or written, before the drain reads anything. The command the shard host
     keeps (0100) is not reported: the host withdraws it and hands it back, as at the session's
     end (0100 item 7, 0167).
   - A command the handler had been told was sent when the session read the call has its
     effects executed (item 2): its frames are written and its HTTP request started. The drain
     hands on its answer only if a read or a poll gives it (item 3). Otherwise nothing more is
     reported of it, as of any request at the session's end (0057), and the consumer holds it
     unresolved until the venue is read again (0013 rule 1).
   - The epoch's readiness and gate move with the drained events as with any (0058, 0080, 0115
     item 7), as decoder replay moves them. Where an event lets the epoch place, the handler may
     be told the orders held unprotected (`on_unprotected`), as decoder replay tells it. The
     Safety cancels the handler submits for them are refused `Ended`; the next session's resync
     shows those orders again (0080).
6. **The end.** Once the drain has taken what it takes on every connection it reads, each epoch
   it read ends as at a stop, the order connection's first, then each other endpoint's in plan
   order:
   - its `Closed` is journaled after every input the drain took, on it and on every other
     connection;
   - a close frame is sent when the buckets admit a control frame (0030 item 6), and the socket
     is dropped without waiting for the venue's reply;
   - the handler is told its end once (`on_epoch_end`), after every drained event.

   Nothing is stamped or journaled behind a `Closed`. The HTTP requests still in flight and the
   codec's timers are dropped, no deadline is handed on, and each request in flight gives back
   its place in the consumer's `InFlight` table (0105). Nothing reconnects, and `run` returns
   `Ok(())`. An epoch that ended before the drain began (item 2) had its end told then, before
   the other endpoints' drained events.
7. **A stop during the drain.** Dropping the control while the drain runs, from the handler,
   from another task or from another thread, ends the drain at once, as 0053's stop ends an
   epoch:
   - an event the codec pushes after the drop is dropped and counted
     (`ExecSession::stale(Input::Event)`);
   - nothing more is read or taken. If the order connection's epoch is open, its `Closed` is
     journaled, then a frame already waiting on it is stamped behind it, reaching no codec (0078
     item 4);
   - every other endpoint ends as 0115 item 8's stop ends it.
8. **The journal and replay.** No record kind or field is added, and the format version is
   unchanged.
   - The journal holds each input the drain took at its stamp in its open epoch, before that
     epoch's `Closed`, and no record of the call or of the drain. A command reported not sent at
     the drain's beginning has no record, as no command reported `NotSent(Disconnected)` has.
   - So decoder replay (0138) feeds every drained input to its codec and hands its events and the
     epochs' ends to the handler as the live session handed them, with nothing of its own. A
     drain at the order connection's open journals that epoch's `Closed` before the other
     endpoints' drained inputs, so the replay counts no lost context there. The control
     `ExecReplay::new` gives takes `drain_then_stop` and does nothing with it.
   - Exact replay (0142) counts as unwritten what a codec call asked for that the session did
     not execute from its reading of the call on: what a drained input asked for, and the rest of
     a batch under way then. A command reported sent is written, and matched as at any turn.
9. **testnet_trade.** After its Stop (Stop's cancels answered, `GET /positions` compared, the
   market disarmed), the sample:
   - prints the notes it has not printed yet;
   - asks `drain_then_stop` with a bound of 1 s, fixed in code as its other timings are;
   - waits for the run to end, at most 5 s, as it waited after the drop until now;
   - once the run has ended, prints a `DRAIN` line with what the drain handed on
     (`ExecCounters::drained`);
   - then audits: it prints the notes since (an epoch's end among them, which the drain's own
     close makes, is not printed), and checks every order of ours ended cancelled, the inventory
     unmoved, the account's changes, and the frames it could not decode.

   A drain counted cut, or a run that did not end within the wait, is a `NOTE` and fails the run
   (`DONE failed`). mainnet_smoke runs testnet_trade's code (`trade::run_on`) and does the same.
   The other samples keep the drop.
10. **What it augments.**
    - **0036.** While a write waits after the session read the call, no timer fires and no HTTP
      result is taken.
    - **0053.** A second way the session stops. "A stop ends the epoch at once" stays the drop's.
      `run` ends `Ok(())` after a drain as after a stop.
    - **0056.** From the session's reading of the call no effect is executed but a command's
      reported sent, and the HTTP results that have come back are taken by the drain.
    - **0057.** `ExecOrders` refuses from the drain's beginning. The commands waiting then are
      reported not sent, the shard host's kept one handed back instead. A command reported sent
      as the session read the call is written. No deadline is handed on during the drain.
    - **0058.** From the session's reading of the call no arm or resync is sent, and an arm
      failure or a resync deadline ends no epoch. `may_place` reads false from the drain's
      beginning.
    - **0078 item 4.** The call is read where the stop is read. A drain's inputs precede their
      epoch's `Closed`, where a stop's follow it.
    - **0080.** `on_unprotected` may be told during a drain, and the Safety cancels submitted
      for it are refused. `may_place_on` reads false and `unprotected` empty from the drain's
      beginning.
    - **0104.** An in-process frame is received once its peer has made it due.
    - **0115.** Item 4: nothing is routed from the session's reading of the call. Item 5: a
      command submitted while the order connection waits to reconnect is reported not sent at
      the drain's beginning once the call is read. Item 8: every endpoint is drained, then ends
      as at a stop.
    - **0138.** Decoder replay is unchanged; its control's drain does nothing.
    - **0142 item 6.** What the session did not execute because of a drain counts unwritten, as
      what it did not write when its control dropped.
    - **0160.** No silence is judged and no rotation taken from the session's reading of the
      call.

## What the owner decides

Approving this text (0149) approves items 1 to 10 and the recommended option of each choice
below, which the Decision states; another option changes the items named.

- **Where the bound is given (items 1 and 4).**
  - (a) An argument of the call, `drain_then_stop(bound: DrainBound)`, zero refused, no
    default: the consumer's number, given where it asks. Recommended: a consumer that drains at
    a kill and at a shutdown may want different bounds, and no `ExecSessionConfig` literal
    changes.
  - (b) A field `ExecSessionConfig::drain_bound: DrainBound`, as the resync deadline and the
    silence window (0160) are. It changes every `ExecSessionConfig` literal in the workspace,
    and one bound serves every drain of the session.
  - (c) No bound: the drain ends only once every connection's reads wait. A connection whose
    frames keep arriving faster than the session decodes them never lets it end.
- **The commands waiting when the drain begins (item 5).**
  - (a) Dropped unreported, as at the session's end (0057), an authorization released (0152).
    A command accepted between the call and the drain's beginning then comes back `Ok` and is
    never reported.
  - (b) Each taken over and reported not sent, `NotSent(Disconnected)`, nothing written, but the
    shard host's kept command, which the host hands back. Recommended: the session is still
    running and handing on events, so every command it accepted is reported, as one submitted
    while the order connection waits to reconnect is (0115 item 5). It writes nothing, so it
    sends no request whose answer the drain does not wait for, and a consumer that holds a
    request until it is answered (fbc-live's `Link`) is not left holding one never written.
  - (c) The cancels and control commands waiting written first, as a rotation's turn writes them
    (0160 item 6), places and amends `NotSent(Disconnected)`, their answers not waited for.
- **How the drain lets each connection go (item 6).**
  - (a) With a close frame where the buckets admit one, as a stop (0053). Recommended: a
    consumer that changes from the drop to the drain changes nothing the venue sees, and 0166
    item 10's rule (f) ends a QFEX session in a graceful close, which 0166 item 8 shows cancelled
    an acknowledged resting order. Whether a stop should instead leave what rests to the venue's
    protection is a question for both ways to stop at once.
  - (b) With no close frame, as a drop (0160): on Paradex, whose protection fires only on an
    unexpected disconnect, the orders of ours left open are then cancelled by the venue rather
    than left resting; on QFEX an abrupt drop cancelled as the graceful close did (0166 item
    8).

On 2026-12-07, in the main session's chat, asked "Take all 11 recommended record choices?" of the
eleven choices put to the owner that day for FBC-mfcm, FBC-s3p2, FBC-zsfz and FBC-rqz0, the owner
answered, quoted exactly: "Yes, all recommended". The owner chose (a) for where the bound is given,
(b) for the commands waiting when the drain begins, and (a) for how the drain lets each connection
go.

## Alternatives

- **A round trip per connection before the stop** (a request the venue answers, read until its
  answer): not taken. It writes after the consumer asked to stop. It needs, on every connection,
  a request the venue answers only after every frame it sent there earlier, which no cap
  declares (0003) and an account stream does not offer (0115). And it waits for the venue.
- **A final REST read by the consumer:** not taken. It reads no frame, so it cannot meet the done
  line, and testnet_trade already compares `GET /positions` at Stop.
- **Waiting for the HTTP requests in flight, up to their timeouts:** not taken. A result that has
  not come back is not received, and waiting holds the stop for up to a request's timeout. What a
  resync read would have shown is read again by the next session's resync (0013 rule 1).
- **Waiting a quiet time for more frames:** not taken. The ticket asks for no wait on the venue,
  and no quiet time shows that nothing more is on its way.
- **Reading without the yield:** not taken. A frame whose bytes reached the socket after the
  runtime last polled its I/O driver would read as not received, though it arrived before the
  drain began.
- **Reading with the cooperative budget turned off** (`tokio::task::coop::unconstrained`): not
  taken. Under the shard host every member runs on one task (0100), so a drain of a busy
  connection would hold every other member, and the protective cancels their handlers submit,
  for up to its bound.
- **Polling each HTTP request once:** not taken. A kept-alive response already in the socket
  ends only on a later poll (Context), so the drain would leave most venues' REST answers.
- **Executing the drained inputs' effects** (a reply or an acknowledgement the venue awaits): not
  taken. The consumer asked to stop and must not act on what arrives after (0053), a write would
  draw answers the drain does not wait for, and no venue here needs a client to acknowledge a
  fill.
- **Leaving a command already reported sent unwritten**, as 0057 has it at the drop: not taken.
  The consumer was told it was sent and records it so (fbc-live's `Link` marks a cancel pending),
  and no answer or deadline would follow it. Writing it costs at most one write-stall window.
- **Refusing commands from the call itself** rather than from the drain's beginning: not taken.
  The call can come from another thread between the shard host's check that a session has not
  ended and its submission (`crates/fbc-runtime/src/shard.rs`, `Climb::climb`), which the host
  then neither submits nor hands back. Reporting every command accepted before the drain began
  closes the window instead (item 5).
- **Ending each connection's epoch as soon as its own drain is done:** not taken. The handler
  hears every drained event before any epoch's end, and another endpoint's drained events count
  for the order connection's epoch as a live turn's do (0115 item 7), live and in decoder replay
  alike.
- **Interrupting a write under way:** not taken. The write-stall window bounds it (0036), and a
  write cut short leaves a partial frame on the wire.
- **A call that consumes the control, so no stop can follow:** not taken. The drop stays the stop
  at once in every state, as the ticket asks, and a kill during a drain still works.
- **The request sent as a value on the stop's channel:** not taken. A write under way and the
  session's waits read any change on that channel as the stop, the market-data session's
  included, so a drain sent there would end the write and the epoch as a drop.
- **A record of the drain in the journal:** not taken. Replay needs none (item 8).
- **Every sample switched now:** not taken now. testnet_quote, paradex_testnet_acceptance and the
  QFEX probe's sessions keep the drop.
- **The other options of each choice** in What the owner decides.

## Consequences

- A consumer that audits after its last events asks the drain once its own Stop is done and
  audits when `run` returns. One that must stop at once, a kill, still drops the control.
- "Already received" is what a read gives without waiting once the drain has begun, after its
  yield, and what polling a request until it waits ends. A frame whose last packet the kernel
  had not delivered, or the runtime had not reported, by the drain's read is not taken, nor is a
  frame or an HTTP response not yet whole. Each is lost to the session as at a stop, and the
  consumer reads the venue again (0013 rule 1). A frame that arrives while the drain reads, or
  between the call and the drain's beginning, is taken if a read reaches it.
- A drain asked while a write waits on a peer that stopped reading begins only once the write
  ends, within the write-stall window. If that window ends the order connection's epoch, nothing
  is drained there.
- Under the shard host (0100) the other members are polled between the drain's yields. Each run
  of reads between two yields still holds the shard's one task. The host submits nothing to a
  session whose `ExecOrders` has ended and hands its ladder commands back (0100 item 7, 0167).
- The drain ends each connection as a stop does (the third choice), so what a venue's protection
  does at a stop it does here. Paradex's protection fires only on an unexpected disconnect
  (0160), so after either way to stop the orders of ours left open rest. The consumer cancels
  them before it asks the drain. testnet_trade's Stop cancels every acknowledged order and
  reports any still unacknowledged after its step timeout; neither the drop's close nor the
  drain's sets off Paradex's protection for them.
- Exact replay of a session that drained may report unwritten frames and requests (item 8), and is
  then not exact. A caller reads `unwritten` beside the drain's counts.
- No cause is told with a drained epoch's end; FBC-dmlw gives an end its cause.
- The change adds to fbc-runtime a method and a channel to `ExecControl`, `DrainBound` and
  `DrainBoundError`, two fields to `ExecCounters`, and a check of the drain where the session
  core executes effects and waits on a write. `ExecOrders::may_place`, `may_place_on` and
  `unprotected` read the session's end. Under the recommended options no `ExecSessionConfig`
  literal changes.
- Proof:
  - `crates/fbc-runtime/tests/exec_endpoints.rs` holds the done line, on a paused clock against
    the runtime's own test WebSocket and HTTP servers (`tests/common`), with the conformance
    toy's codec planned on two endpoints. The call comes from another thread while the order
    connection's write waits on a peer that stopped reading. Order frames already waiting then,
    account frames and a close frame, and an HTTP result on each connection (one kept alive)
    that arrive while the write waits, are handed on once it completes. Each is journaled before
    its epoch's `Closed`, nothing they ask for is written, no timer due meanwhile fires, and a
    decoder replay of the journal hands on the same events and epoch ends. The same file holds
    items 2 to 7's other cases, each asked from the handler, before the run or with nothing
    pending, where no read can race the call. `crates/fbc-runtime/tests/shard_host.rs` holds
    the shard host's hand-back.
  - `crates/fbc-examples/tests/testnet_trade.rs` holds item 9: the `DRAIN` line follows `STEP
    stop`, and a fill not of our orders is audited after it and fails `DONE`.

## What would show this was wrong

- A frame or HTTP result the session had read, or that a read or a poll gave without waiting
  after the drain's yield and within its bound, that the handler was not handed, or that the
  journal holds after its epoch's `Closed`.
- After the session read the call: a frame written or an HTTP request started other than those
  of a command reported sent; a codec timer or request deadline fired; an arm, a resync or a
  command not reported sent sent; a connection opened.
- A command reported sent that was not written, though the control stood and its write neither
  failed nor stalled.
- A command accepted before the drain began that was neither reported nor handed back to the
  shard host.
- A codec handed a frame of a connection after an input, drained or taken before the call, asked
  to reconnect its stream.
- A decoder replay of a drained session's journal that hands the handler other events or epoch
  ends than the live handler heard.
- A drain that waited for the venue, read on after its bound had passed, or held the shard
  host's other members past a spent budget.
- A venue whose fills or positions reach the session only after a request of the client's, which
  would want the round trip, declared as a capability.
- A consumer left with orders of ours resting after a drain on a venue whose protection a
  graceful close does not set off, their cancels unanswered when it asked the drain, which would
  want the third choice's (b).
