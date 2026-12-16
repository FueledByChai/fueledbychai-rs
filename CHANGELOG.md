# Changelog

What shipped, by release: the commits that carry a ticket id between two tags, with the
ticket text read from Beads (scripts/release-notes.sh --archive).

## v0.0.15 — 2026-12-16 (v0.0.14..8b789c87)

1 ticket, PR #361, decision record 0179. No crate is new. For a consumer that trades QFEX live:
under `production_reconnecting` QFEX's codec now reports the account's equity and available balance,
for display alone, and a balance that is refused, missing or not as documented does not stop trading
but in the cases listed below. Agents never push a tag or create a GitHub release.

### Pin bump from v0.0.14

What a consumer meets when it moves its pin from v0.0.14 to v0.0.15. Nothing public is removed, no
signature changed, no trait method is newly required, and no dependency version or Cargo feature
moved, so nothing here stops a build. A consumer on an earlier pin applies each earlier entry's pin
bump first; this section does not repeat them.

A consumer that does not run `production_reconnecting` has nothing to do: every other mode sends and
reads what it did. One that does has four things to look at before it moves the pin:

- **If you open a new `ExecSession` at every disconnect**, change that first: read "The codec gives
  up" below.
- **A frame that stopped trading may now be passed over**: read "One unexplained frame" below.
- **A balance QFEX sends in a shape it does not document can stop trading**: read "What can still
  stop trading" below. Be there for the first run.
- **A QFEX stub or test of your own** meets one more frame on each connection.

#### fbc-venue-qfex

**The account's balance: FBC-b4l1, PR #361, decision 0179.** Under `production_reconnecting` alone,
with no key to turn it on or off.

- **New events: `ExecEvent::Balance { equity, available }`**, in USD. `available` is QFEX's
  `available_balance`; `equity` is that plus `order_margin` and `position_margin`, unrealised profit
  and loss included, by QFEX's definitions page.
- **How often:** QFEX documents one as soon as its `balances` channel is subscribed, then one every
  60 s, and one on each trade, deposit, withdrawal, funding payment, reward and change of order
  margin. Placing and cancelling change that margin; QFEX says it joins those into about one a
  second. So expect up to about one a second while you quote, each a call of your wake and one more
  journal record.
- **To show it:**
  - read it in your own `ExecHandler::on_exec`, around `LinkHandler`: the link neither keeps nor
    notes it;
  - mark one as old by your own clock. A balance shown before is not withdrawn when a later
    connection brings none;
  - the first of a connection may be all zeros, which nothing tells from an empty account;
  - compare the equity with QFEX's app on the first live run: no capture shows this channel;
  - make no order decision on it. It is for display, and trading never waits for it.
- **If no balance comes, nothing tells you why.** Check first that the API key has QFEX's "View
  balance" (`view_balance`) permission. The session's journal may show QFEX's answer.
- **One more frame on each connection**, sent once the order, fill and position channels are
  confirmed: `{"type":"subscribe","params":{"channels":["balances"]}}`, charged 0.1 as any
  subscription, as Normal traffic. A stub or test that counts or scripts the opening frames must
  expect it. Have the stub answer `{"subscribed":"balances"}` and a `balance_response`: with no
  answer no connection ends, but from the session's third on the codec does not ask.
- **A refusal that quotes that request ends nothing**, whatever its code. A `RateLimited` one still
  holds back every place and is a stop, as from any request (0166 item 10 (c)).
- **One unexplained frame on each connection that asked is taken for the refusal too**, and nothing
  tells you. It is the first one, after the request and before the connection's resync has ended,
  so before any place, that does not say what it answers: an error quoting no request, unless its
  code reads `RateLimited`, or a frame the codec cannot read or does not know. Where an error
  quoting the request came first, none is. In v0.0.14 a frame the codec could not read or did not
  know was a decode error, so your stop rule saw it; an error quoting no request ended the
  connection or, with a code about one request such as `InvalidParameter`, was only counted. The
  frame passed over may have been something else:
  - a garbled fill of an earlier connection's order. You never see that fill. The check of 0175 item
    6, that the position streamed equals the one stated before you place, still covers the position;
  - a `RateLimited` error that the journal blanks. Nothing is then held back until QFEX says it
    again.
- **The codec gives up after two connections in a row that came to nothing**: each asked, and ended
  before both a balance had come and its resync had ended. One that dropped early for any other
  reason counts, and so does one whose request the rate budget had no room for. It then asks no more
  in that order-entry session.
  - **The count is the session's.** Each new `ExecSession` may lose two connections again, one
    opened to start over (0175 item 6) included. If you open a new session at every disconnect, the
    codec never gives up, and should QFEX close the connection at this request you would never
    place. Let one session reconnect by its own pacing, still starting your registry, fill ledger
    and link over at each connection's end, and open a new session only where 0175 item 6 asks for
    one.
  - **A connection that brought a balance and ended its resync starts the count again**, even if the
    balance then ends it, as the next bullet or "What is not known" has it.
- **What can still stop trading or end a connection over it**, beside a `RateLimited` error. Each
  of these two does when it comes after the resync, or before it once the connection has already had
  a frame read as the refusal:
  - a decode error, which is a stop, on a balance that is not readable JSON; on a balance under
    another member than `balance_response`, or a confirmation of another shape than QFEX documents;
    or on a refusal that the journal blanks or the codec does not know;
  - an ended connection, on an error that quotes no request and whose code is about the session,
    `PermissionDenied` for one, or is not documented.

  A `balance_response` that lacks one of the three amounts, gives one that is no number, or repeats
  a member stops nothing: it is counted, and brings no event. One in the same message as an order, a
  fill or a position is passed over, with no event and no count, and the rest is read as ever; only
  if that balance repeats a member is the message a decode error.

  No key turns the channel off. If one of the two keeps stopping you, go back to v0.0.14.
- **The journal holds every amount of a `balance_response` readable**: the balance and margins, and
  deposits, realised and unrealised profit and loss, funding, rewards and fees too. It already did,
  but no codec asked for one. The ids stay keyed hashes. Keep such a journal on your own machines,
  and scrub all of those amounts before it goes to anyone else.
- **A journal of this mode written before v0.0.15** still replays, to the same events unless one of
  its connections met a frame now taken for the refusal. With `compare_outbound` set, `ExecReplay`
  no longer finds it exact: the codec asks for a frame that the journal does not hold.
- **New public items:** `exec::BALANCES`, the channel, `exec::BALANCES_TRIES`, and
  `QfexExecCounts`' fields `balance_replies`, `balance_refusals`, `balances` and `balances_unread`.
  An err taken for the refusal is counted under its code too.

##### What is not known

- How QFEX refuses the channel, whether it does for a key without the permission, and whether it
  then closes the connection. If it sends a balance, lets the resync end, and then closes or refuses
  without quoting the request, the codec goes on asking, and you trade only between the ends.
- An order, a fill or a position QFEX wrapped inside another member, a shape it does not document,
  would be taken for the refusal once (FBC-q0mp).
- The "What is not known" of v0.0.14 and v0.0.12 stands, as v0.0.14's entry has it.

#### The crates with no source change

- **Every other crate.** fbc-journal's format version stays 10, and its reader still reads 2 to 10.

### By crate

| Crate | Ticket | PR | What | Decision |
| --- | --- | --- | --- | --- |
| fbc-venue-qfex | FBC-b4l1 | #361 | The account's balance under `production_reconnecting` | 0179 |

### Every ticket, in landing order (scripts/release-notes.sh)

The generated list: the ticket's first commit, date and title.

- **FBC-b4l1** QFEX: under production_reconnecting the trade codec subscribes the balances channel and pushes the account's balance, and a refused, missing or odd balance does not stop trading — 2026-12-15 · debc0e6b (QFEX's live codec subscribes the balances channel and pushes the account's balance (0179))

### Archived ticket: its text, from Beads

The ticket's text as Beads holds it.

#### FBC-b4l1 QFEX: under production_reconnecting the trade codec subscribes the balances channel and pushes the account's balance, and a refused, missing or odd balance does not stop trading — 2026-12-15 · debc0e6b

The consumer wants to show the account's balance while it trades live. QFEX's trade socket offers a balances channel (subscribe_balance and BalanceResponse in https://docs.qfex.com/websocket/trade.yaml, read 2026-12-15): a confirmation, then at once a balance_response, then one every 60 s and on each trade, deposit, withdrawal, funding, reward and margin change. fbc-core has ExecEvent::Balance, which Paradex's codec pushes and QFEX's does not.

Scope, under qfex.exec.mode = production_reconnecting (0175) alone: the trade codec subscribes the channel and pushes each balance_response as ExecEvent::Balance. Every other mode keeps its three subscriptions and its frames. A new decision record carries the choice, for the owner to approve.

The balance is for display, so nothing about it may cost trading. A first draft (PR 361) broke that in three ways, each shown on its code or read in it:
1. It sends the subscription with the other three, where an err ends the epoch (0134 item 5), so a refused one ends the connection at each reconnect. After the three are confirmed a PermissionDenied still ends it. QFEX documents a view_balance key permission for its REST balance reads and does not say whether the channel needs it.
2. A balance_response not as documented is a decode error, which fbc-live notes as a problem that ends the consumer's trading.
3. A refusal whose message holds a JSON escape is kept whole by the journal (0134 item 2), which the codec reads as undecodable: both of the above at once.

Decisions: 0009, 0058, 0134, 0166, 0175.

**Done when:** In crates/venues/fbc-venue-qfex/tests/balance.rs and tests/supervised_session.rs:

- under production_reconnecting the balances subscription goes out once the three channels are confirmed and never before, as Normal traffic; every other mode sends the three alone and its frames are unchanged;
- a balance_response is pushed as the account's balance in USD, live and in replay alike; one not as documented, or repeating a member, pushes nothing, is no decode error and keeps the epoch;
- a refused subscription ends no epoch and is no decode error: an err echoing the request, whatever its documented or undocumented code, at any time; and, until the epoch's resync has ended, one frame that does not say what it answers, an err naming no request, one the journal keeps whole, plain text and an unknown JSON shape among them, whatever came before it, a balance included;
- after two epochs in a row that asked and ended before both a balance_response had come and their resync had ended, the codec asks no more;
- an err that is not about the balance, a frame naming private state the codec can read, and, past the resync, a frame that is no JSON or not recognised are read exactly as before;
- against the conformance stub refusing the subscription in each of those ways, a production_reconnecting session arms, resyncs, places and fills on its first connection, and the link notes no problem; and where the stub closes the connection at the subscription, the third connection asks for no balance and places.

The decision record and AGENTS.md's Layout say what the code does. scripts/check.sh passes.

## v0.0.14 — 2026-12-15 (v0.0.13..fe86a5e3)

5 tickets, PRs #356, #357, #358, #360 and #362, decision records 0177 and 0178. No crate is new. For
a consumer that trades QFEX: a refused post-only quote and a second cancel of one order no longer
read as faults, a cancel QFEX makes by itself is no longer hidden as a refusal, and a session says
why each connection ended. A market's trading status can be read again while the consumer runs, off
unless two keys are set. v0.0.14 is the first tag that holds v0.0.13's entry, which landed after
that tag was cut. Agents never push a tag or create a GitHub release.

### Pin bump from v0.0.13

What a consumer meets when it moves its pin from v0.0.13 to v0.0.14. Nothing public is removed, no
signature changed, no trait method is newly required, and no dependency version or Cargo feature
moved, so nothing here stops a build. A consumer on an earlier pin applies each earlier entry's pin
bump first; this section does not repeat them.

Three things need a look even so:

- **If you trade QFEX, your rules on refusals and on a cancel nobody asked for.** What reaches them
  changed: read "Refusals and cancels" under fbc-venue-qfex before you move the pin.
- **A handler of your own that wraps `LinkHandler`, or calls the `Link` itself, must hand on
  `on_epoch_cause`.** It compiles without, and the link is then never told why a connection ended.
- **Code that compares `Note::EpochEnd`'s `why`** with `CODEC_CLOSED` or `ENDED_UNSAID` no longer
  matches on a live session.

#### fbc-runtime

FBC-dmlw, PR #356.

- **New: `ExecHandler::on_epoch_cause(key, &EndCause)`**, empty by default. A live session calls it
  once right before each `on_epoch_end`, on every order-entry connection. `EndCause` says which of
  these ended it: the codec asking to connect again, with its reason; the venue's close frame, with
  its code; a lost connection; a failed or stalled write; silence; rotation; a failed
  cancel-on-disconnect arm; a resync past its deadline; no room in the rate limits for its first
  frames; a stop; a drain; the run's error; a dropped run.
- **A stop or a drain is told over anything the connection had heard before it**, and an error or a
  dropped run over both. Otherwise the first cause is told. One exception: a reconnect the codec
  asked of the order connection before the session read the drain call is told as that reconnect.
- **A venue's close reason is free text and may quote a credential.** `EndCause`'s `Debug` and
  `Display` give its code and length. `VenueClose::raw_reason()` gives the text: pass it through
  fbc-live's `shown` before printing it.
- **A refused QFEX start can now be told.** v0.0.12's entry says that it looks like any other lost
  connection. It is now an `EndCause::Reconnect` whose reason says, for one, that the start-up page
  listed an open order. Put it in your alert, since such a start goes on being refused until that
  order is gone. Match the variant, never the reason's text. Decision 0175 item 6 still holds: the
  end of a connection is never itself a stop.
- **A replay tells no cause.** `ExecReplay` calls `on_epoch_end` alone, since the journal does not
  hold the cause (FBC-a733). Make no order decision on a cause that a replay must repeat.

#### fbc-live

FBC-dmlw, PR #356.

- **`Note::EpochEnd`'s `why` now says why**, in `EndCause`'s words, a venue's close reason shown
  through `shown`. A refused login, and a venue error the codec closed the connection on, are named
  as before. On QFEX, where `why` was always `ENDED_UNSAID`, it now gives the cause too.
- **It equals `CODEC_CLOSED` or `ENDED_UNSAID` only where the link was told no cause**: in a replay,
  or behind a handler that does not hand `on_epoch_cause` on. v0.0.10's entry said to compare `why`
  with those constants: match `EndCause` in your own `on_epoch_cause` in their place, and hand the
  call on. `ENDED_UNSAID`'s text changed.
- **New: `Link::on_epoch_cause`**, which `LinkHandler` calls. It notes nothing, and `LinkHandler`
  does not call the wake for it, since the end follows at once.

#### fbc-core

FBC-zvaz, PR #357. Two docs changed, no code: `AckLevel::Final` says that a venue's codec may still
report a refusal of the place afterwards, as QFEX's now does, and `AckModel::TwoPhase` that its
window is how long to wait for a refusal, not a promise that none comes later.

#### fbc-venue-qfex

**Refusals and cancels: FBC-zvaz, PR #357, decision 0177.** In every mode that decodes.

- **A post-only quote refused for crossing is the pair** v0.0.12's entry describes whenever its
  `CANCELLED` carries its acknowledgement's `request_id`: an `AsyncReject` of kind
  `PostOnlyWouldCross`, then the update `Canceled(CancelReason::Venue)`. Another order's position
  update between the two no longer loses the `AsyncReject`. That closes FBC-zvaz in v0.0.12's "What
  is not known".
- **A cancel QFEX makes by itself is never shown as a refusal**, however soon after the
  acknowledgement it comes: it is the update with no `AsyncReject`. Before, one that came before any
  position update read as a refusal. So decision 0166 item 10's rule (c), as 0175 item 6 has it, now
  sees it. Expect it after a disconnect: in the owner's journals each came about 40 s after an
  earlier connection had dropped, long after 0175's 6 s floor. Bear that in mind for the time within
  which a second one is a stop.
- **A place a cancel ends before any position update is now accepted at Final first**, before that
  update, whether the cancel was ours or not; a cancel of ours is answered between the two.
- **One `CANCELLED` accepts every cancel of its order in flight**, so a second cancel of an order
  QFEX cancels no longer ends `Unknown`, an order query in flight or not. A `NO_SUCH_ORDER` rejects
  one, the earliest sent, and still settles nothing while a query of that order is in flight. So a
  cancel can still end `Unknown`: keep your rule for it, and v0.0.11's advice on `Link::ladder`'s
  intent timeout.
- **An `AsyncReject` may follow `Accepted { ack: AckLevel::Final }`** for the same place. fbc-oms
  and fbc-live need nothing for it; a consumer that stops watching for a refusal once a place is
  final must not.
- **A reject status that comes after a position update, with nothing of the order filled,** is now
  an `AsyncReject`, where it was an `ExecEvent::UncorrelatedError`. Through the link it is a
  `Note::AsyncReject`, no longer a `Note::Problem`, so **a consumer that stops on every problem no
  longer stops on it**. Its `venue_code` holds QFEX's status; a refused post-only's holds none. No
  order update follows it: the order still counts as resting, and keeps its level, until an update
  ends it. Judge it as v0.0.10's entry says of a refusal after the `ACK`.
- **`QfexExecCounts`:** `replies_naming_several` counts only a `NO_SUCH_ORDER` that met both a
  cancel and a query of its order, so it reads lower, and so does `rejects_unmatched`.
  `places_final` also counts a place that a cancel ended before any position update, and may count
  one that `places_refused` counts too.
- **What this rests on:** the owner's live journals. QFEX documents no meaning for the `request_id`
  that tells the two apart, and where a frame has none, the codec reads a cancel.

**Trading status: FBC-64hq, PR #358, decision 0178.** Off with neither key set. One key without the
other is refused as a configuration error.

- **New keys `qfex.status_interval` and `qfex.status_max_age`** (`KEY_STATUS_INTERVAL`,
  `KEY_STATUS_MAX_AGE`), in every mode. With neither, the plan, the caps and the refusals are as in
  v0.0.13, and a market's status is the one discovery read. With both, each subscribed market is
  read again from `GET /refdata` every interval, `MdEvent::Status` is reported each time it changes,
  and the caps declare `FeedSource::Poll`.
- **To turn it on:**
  - set both, beside `qfex.rest_url` and `qfex.rest_timeout`. The interval must be longer than the
    timeout, and the maximum age at least three intervals; take more, since at three, two lost reads
    in a row halt a market. A short interval costs the thread that trades a connection and its TLS
    handshake for each market each time: read 0178's Consequences before you choose;
  - give `MdVenueConfig::conns` room for two connections each time the desired set goes from empty
    to not. With too little the venue's run ends with `NoConnectionLeft`, and on a shard host that
    ends the whole run, its order-entry session dropped without a drain or a cancel of its own;
  - let `MdVenueConfig::http_max_body` take an answer, 1 to 2 kB for one market when 0178 was
    written, with room to spare. A longer one counts as a lost read;
  - hand each `MdEvent::Status` on as `PlanVenue::status`. Only fbc-oms's planner reads it: an order
    you authorize through the registry yourself is not held back;
  - keep each market's last status apart from what you rebuild when an order-entry connection ends
    (0175 item 6). A change is reported once, and not again when order entry reconnects.
- **A halt cancels nothing by itself.** The planner refuses every place, so a quote you still want
  as it rests stays on QFEX's book, but one you move is cancelled and not placed again until the
  halt lifts (0178's Context). To take quotes down on a halt, leave them out of the desired book:
  the planner still plans cancels on a halted market.
- **A halt holds back a Flatten too.** fbc-oms plans no place on a halted market, reducing ones
  included; each is in `Plan::refused` as `PlanRefusal::Status`. A lost read halts nothing, but once
  QFEX's REST has shown a market nothing for the maximum age, the market is reported halted until a
  read is answered, though it may trade. Count a halted market as unable to place for the alert 0175
  item 6 asks for. Before closing by hand, do what that item's "By hand" says: a process left
  running places again by itself once a read is answered.
- **Repeated refusals are still a stop** (0166 item 10 (i), 0175 item 7). The poll sees a suspension
  late, so places sent meanwhile are refused.
- **New public item:** `STATUS_STREAM`, the poll endpoint's stream.

**An order query's answer: FBC-5694, PR #360.** A `FILLED` or `IOC_PARTIALLY_FILLED` answer that
leaves more than had traded is read, where it was a decode error. Nothing it holds is reported, as
before.

##### What is not known

- No capture shows a `request_id` on QFEX's refusals and cancels, only the owner's journals do; nor
  what QFEX puts in the answer to an order query.
- What QFEX's status shows while it suspends a market for a stock split, and whether resting orders
  survive a suspension.
- A 429 or 418 QFEX gives a status read is counted nowhere (FBC-ofnw): only the journal shows it,
  and then the halt after the maximum age.
- The "What is not known" of v0.0.12 stands but for FBC-zvaz.

#### fbc-examples (owner-run samples, never run by CI against a venue)

`testnet_trade`, `testnet_quote` and `mainnet_smoke` now print why a connection ended (FBC-dmlw).

#### The crates with no source change

- **fbc-oms, fbc-journal, fbc-book, fbc-sim, fbc-conformance, fbc-venue-paradex, fbc-venue-hibachi
  and fbc-venue-binance-usdm.** fbc-journal's format version stays 10, and its reader still reads 2
  to 10.

### By crate

| Crate | Ticket | PR | What | Decision |
| --- | --- | --- | --- | --- |
| fbc-runtime, fbc-live, fbc-examples | FBC-dmlw | #356 | An order-entry session tells its handler why each connection ended | |
| fbc-venue-qfex, fbc-core | FBC-zvaz | #357 | A refusal is told by its `request_id`; one `CANCELLED` accepts every cancel of its order | 0177 |
| fbc-venue-qfex | FBC-64hq | #358 | Trading status re-read by a poll, with both keys set | 0178 |
| fbc-venue-qfex | FBC-5694 | #360 | An order query's answer reads a partial fill as 0176 does | |
| docs, fixtures | FBC-rbqw | #362 | Two READMEs say the deployment box where they named a server | |

### Every ticket, in landing order (scripts/release-notes.sh)

The generated list: each ticket's first commit, date and title.

- **FBC-dmlw** fbc-runtime: an order-entry session tells its ExecHandler why each connection epoch ended (the codec's reconnect reason, the venue's close code and reason, the transport error, a stalled write, a stop, a drain) — 2026-12-15 · 155c99d2 (an order-entry session tells its handler why each connection epoch ended)
- **FBC-zvaz** QFEX: a refused post-only reads as a cancel nobody asked for, and two cancels of one order both end Unknown — 2026-12-15 · 47ccd300 (a QFEX refusal is told by its request_id, and one CANCELLED accepts every cancel of its order (0177))
- **FBC-64hq** QFEX trading status re-read after discovery: a GET /refdata status poll reporting MdEvent::Status (0130) — 2026-12-15 · 284dd85d (QFEX's adapter re-reads each market's trading status, with both status keys set (0178))
- **FBC-5694** QFEX: an order query's answer still reads a partial fill's quantity as the order's, and 0176's owing is unpinned — 2026-12-15 · e4dad60c (a QFEX order query's answer reads a partial fill as decision 0176 does)
- **FBC-rbqw** Two READMEs say the deployment box where they named the owner's trading server — 2026-12-15 · fe86a5e3

### Archived tickets: the text of each ticket, from Beads

The ticket's text as Beads holds it, the owner named by role.

#### FBC-dmlw fbc-runtime: an order-entry session tells its ExecHandler why each connection epoch ended (the codec's reconnect reason, the venue's close code and reason, the transport error, a stalled write, a stop, a drain) — 2026-12-15 · 155c99d2

Discovered from FBC-x69b (PR #114, the owner's first testnet runs, 2026-10-09). ExecHandler::on_epoch_end(key) carries only the ConnKey: the reason the codec gives in Effect::Reconnect { reason } is consumed by exec_session.rs (execute_together/run_epochs) and never reported, and a socket the venue closed (close frame code and reason), a transport error, a write stall (WriteStall) or a stop are told apart nowhere the consumer can see. testnet_trade can only say 'the session closed it' (the codec pushed ConnState::Closed, after a venue error when there was one) or 'the socket ended and the runtime does not say why'. Add the end's cause to on_epoch_end (or an ExecEvent before it), with no payload, token or credential in it (a close frame's reason text goes through the same withholding as a login refusal), and have testnet_trade print it.

**Done when:** Done when fbc-runtime tests show on_epoch_end (or the event before it) naming, for each of: the codec's Effect::Reconnect, a venue close frame (its code and reason), a transport error, a write stall, a stop and a drain (decision 0169: an epoch the drain ends, on the order connection and on another endpoint, told apart from a stop), which one ended the epoch, with no secret in it (the rehearsal's secret search), testnet_trade prints it on its connection-ended line, and scripts/check.sh passes.

#### FBC-zvaz QFEX: a refused post-only reads as a cancel nobody asked for, and two cancels of one order both end Unknown — 2026-12-15 · 47ccd300

Two rules of the QFEX codec make an ordinary event read as a fault, and each ends or restarts a consumer's session though no order and no position is wrong.

1. A refused post-only reads as a cancel nobody asked for. The codec gives a place its second phase from its instrument's next position_response (0162 item 3). QFEX answers a post-only place that would cross with an ACK and then a CANCELLED. When another order's position_response comes between the two, the place is accepted at Final, and its CANCELLED is then pushed as Canceled(Venue), not as an AsyncReject. Under 0166 rule (c) that is a stop; under 0175 item 6 it starts the session over, and again within the consumer's time it is a stop. Found by the author of FBC-qbrz.

2. Two cancels of one order in flight both end Unknown. 0132 item 8 has a reply that names more than one request in flight settle none of them (QfexExec::settle_cancel), so an order's CANCELLED ends the order and leaves both cancels Unknown at their deadline, which 0166 rule (c) and 0175 item 6 read as a fault.

Decide how the codec tells a refusal from a venue's own cancel, and what a CANCELLED and a NO_SUCH_ORDER naming several cancels in flight settle, in a record amending 0132 item 8 and 0162. The codec has no clock: a timer of its own can end what it holds, and pushes nothing. Decisions: 0132, 0162, 0166, 0175.

**Done when:** Tests in crates/venues/fbc-venue-qfex/tests, under every mode that decodes:
- a post-only place driven through ACK, another order's position_response and then a CANCELLED carrying its ACK's request_id, with nothing filled, is reported as a refused post-only (AsyncReject, PostOnlyWouldCross) before its order's update;
- a CANCELLED carrying another request_id, or none, is Canceled(Venue) with no AsyncReject, however soon after the ACK and whether or not a position came first;
- one filled in part is no refusal;
- one CANCELLED accepts at Final each of two cancels in flight naming its order, a query of it in flight or not, and no other order's; two NO_SUCH_ORDERs reject the two, one each;
- decoder replay of a session's journal gives the same events.
The record amending 0132 item 8 and 0162 lands with the code, with the owner's approval of its text. scripts/check.sh passes.

#### FBC-64hq QFEX trading status re-read after discovery: a GET /refdata status poll reporting MdEvent::Status (0130) — 2026-12-15 · 284dd85d

Intent: fbc-venue-qfex reads each market's trading status once, from discovery's GET /refdata answer, and never again. So a market QFEX suspends or reopens afterwards is never reported to the consumer.

What is wrong:
- crates/venues/fbc-venue-qfex/src/discover.rs:158-163 maps refdata `status` inline in `draft`:
  - ACTIVE to Trading, INACTIVE to Halted, DELISTED to Delisted;
  - any other value refuses the whole answer.
- src/caps.rs:59-61 declares `MdCaps::status: FeedSource::None`, which tests/md.rs:250-251 pins.
- Under 0130 item 2 (0130:52-55), the `PlanVenue::status` the consumer passes the planner (crates/fbc-oms/src/gates.rs:146-150) therefore stays the discovery snapshot until the consumer runs discovery again.
- So a market QFEX makes INACTIVE after discovery is never reported Halted. The enums page's SymbolStatus defines INACTIVE as 'Symbol is temporarily suspended' (https://docs.qfex.com/api-reference/enums). The planner keeps building places for that market (0111 item 2, 0111:31-37).
- And a market that was INACTIVE at discovery stays Halted after it is ACTIVE again.
- QFEX documents two ways trading can stop after discovery:
  - A stock split suspends trading at the close of the post-market session on the day before its effective date (https://docs.qfex.com/qfex/corporate-actions).
  - An Emergency Exit can disable new order entry (https://docs.qfex.com/qfex/architecture).
  - Neither page says which refdata status the symbol shows.

Sources:
- GET /refdata (https://docs.qfex.com/api-reference/rest/market-data/refdata):
  - `status` is a required string of every symbol. That page gives no enum for it; the enums page lists ACTIVE, INACTIVE and DELISTED.
  - The schema has no maintenance window and no advertised open or close.
  - The 200 answer declares a Cache-Control header, whose value the page does not give.
  - The page states no rate limit, and src/caps.rs:68-70 declares no public limit.
- There is no calendar to halt on:
  - Every product trades 24/7, and `market_hours` are reference-price hours, when funding accrues (https://docs.qfex.com/qfex/specification-index). That page also points to reference data for the latest market status.
  - The reference-market holidays are 'not QFEX trading halts' (https://docs.qfex.com/api-reference/rest/market-data/reference-market-holidays).
- The refdata WebSocket channel cannot be declared `Stream` on today's docs:
  - Its page (https://docs.qfex.com/websocket/channels/mds/refdata) says the payloads mirror the REST fields. But its only example has no `status`, and the page gives no subscribe message and no cadence.
  - The MDS AsyncAPI (https://docs.qfex.com/websocket/mds.yaml) has no refdata channel at all.
  - A public capture showing the channel pushes status on change would be needed first (0130:302-303).

What to build: a status poll modelled on Hibachi's (0130 item 4; crates/venues/fbc-venue-hibachi/src/status.rs).
- The endpoint:
  - plan_md plans a poll endpoint (0027) on its own stream, on the `qfex.rest_url` origin, carrying the same subscriptions.
  - It plans one for every set; the empty set gets the poll alone, carrying none.
  - Today plan_md plans nothing for an empty set (src/lib.rs:164-166). 0130 rejected that for a poll (0130:237-243), because a new endpoint's codec starts afresh and forgets halts.
  - `qfex.rest_url` is already covered by FBC-mfey's host guard (0132 item 6), so the poll adds no new origin key.
- Reads: the codec sends GET /refdata from its own timer every `qfex.status_interval` (required, no default, zero refused; 0009). Each read is charged `OpKind::Rest`, as discovery's is (src/discover.rs:51).
- Mapping: factor the status mapping out of discover.rs:158-163 into one function that discovery and the poll both call, so the two cannot drift. If FBC-3r61's duplicate-key refusal lands, it applies to both. If the per-symbol order-list ticket (FBC-99w5) lands first, discovery then requires both order lists on every entry; the poll refuses an answer without them, as it refuses every answer discovery refuses, and the status fixtures carry them.
- Events: the codec reports `MdEvent::Status` once per change (0130 item 1).
- Rules for each read:
  - A market is Trading only on a read that lists it ACTIVE and was sent after its subscription and after every halt of it.
  - A read that leaves a subscribed market out halts that market.
  - A read that fails, or whose answer is refused as discovery refuses it (malformed, or any symbol's status absent or undocumented), halts every subscribed market, as 0130 item 4 does for Hibachi.
- Caps: `MdCaps::status: FeedSource::Poll`.

Decision needed: 0130 items 4 and 5 are written for Hibachi. QFEX differs in three ways:
- There is no schedule for the codec to halt on between reads.
- 0130's read-span reasoning holds that an answer shows the venue at some instant between its read's send and its judged time (0130:94-95). A cached /refdata answer may not.
- No QFEX page says whether a market made ACTIVE again reopens through an auction. That uncertainty is why 0130 item 5 holds a Hibachi market for `hibachi.auction_halt`.
A new decision record, augmenting 0130, states:
- QFEX's status source;
- its read rules;
- how a possibly cached answer is judged;
- whether a reopening window applies, with its required key if so.

Ordering and priority:
- Public data only: no credential, no account, no src/sign or src/auth path. It is independent of the order-entry chain (FBC-77aa through FBC-cnyh) and of FBC-xzsw, which covers the MDS stream.
- No record makes it a gate: 0130 lets a venue declare None (0130:52-55, 0130:154-162), as Paradex and Binance USD-M do (0130:270-271).
- What a stale snapshot costs:
  - Until FBC-jdj7 settles places from captures, every place ends Unknown at its deadline (0132:486-490). A place sent to a suspended market then sits on the Unknown ladder.
  - After FBC-jdj7, a status the enums page describes as refusing a new order is a reject (0132:481-482). REJECTED_MARKET_CLOSED, 'QFEX is currently not accepting orders for this symbol', is one.
  - Either way, each place is charged to the shared provider-user budget (0123).
  - A market reactivated after discovery is not quoted until the consumer rediscovers.
- It does not block FBC-cnyh. If it has not landed when cnyh's record is written, that record can state that QFEX's status on production is the discovery snapshot.
- It edits src/caps.rs, src/lib.rs and src/discover.rs, which FBC-xzsw, FBC-77aa, FBC-mfey and the per-symbol order-list ticket (FBC-99w5) also edit. Whichever lands later rebases.

Who acts: an agent writes the code and drafts the record, which lands with the code as 0130 did with FBC-1632; the owner accepts the record by merging by hand. No owner-review path is touched.

**Done when:** - crates/venues/fbc-venue-qfex/tests/status.rs drives hand-built GET /refdata?ticker= answers under fixtures/qfex/rest/status/ as the runtime drives a poll endpoint; the fixtures' README cites the REST schema and the enums page. It proves, by the record that lands with this:
  - with neither status key no endpoint is planned and the caps declare FeedSource::None, as before; with both, plan_md adds the poll endpoint beside the socket for every set but the empty one and the caps declare Poll; one key alone, a zero, an interval no longer than qfex.rest_timeout and a maximum age under three intervals are each refused naming the key;
  - each subscribed market is read at once and then every interval, one read of it in flight at a time, charged as discovery's;
  - a status is reported once per change: ACTIVE to INACTIVE gives Halted, back to ACTIVE gives Trading at the next answer, DELISTED gives Delisted, an unchanged one nothing, an unknown one Halted for that market alone;
  - one lost read, one refused answer or one empty list changes nothing; a market no read has shown for the maximum age is Halted, that market alone, and the next read that shows it ACTIVE lifts it;
  - discovery and the poll call one status-mapping function.
- tests/status_stub.rs runs the poll in the runtime against the conformance stub on a paused clock: a suspension and a resumption reach fbc-oms's planner and a lost read does not, an outage past the bound halts until an answer comes, and decoder replay gives the same events.
- The decision record augmenting 0130 lands with the owner's approval of its text.
- AGENTS.md's Layout entry for fbc-venue-qfex and README.md name the status poll. scripts/check.sh passes.

#### FBC-5694 QFEX: an order query's answer still reads a partial fill's quantity as the order's, and 0176's owing is unpinned — 2026-12-15 · e4dad60c

An independent review of e22a6b35 (FBC-p4rt, decision 0176) found it sound for a resting order's fills, and these left over.

1. The answer to an order query keeps the old reading. answer() in crates/venues/fbc-venue-qfex/src/exec/private.rs reads a get_order_response with read_row for every status, so one of status FILLED or IOC_PARTIALLY_FILLED whose quantity is the trade's, as 0176 has it on an order_response, with more left than traded, is refused as malformed. A consumer that stops on a frame it cannot read then stops, as before 0176. The caps declare an order query by venue id, and fbc-live's Link::ladder sends one for an Unknown order. No capture shows what QFEX puts in this answer. Nothing it holds is pushed, so reading the two fill statuses as 0176 reads them loses nothing.

2. Two behaviours no test pins: the crate's tests pass with each broken. What makes an order owing (0164 item 3, 0173 item 3) computed from the order's filled part, not the trade's quantity; and read_fill_part looking at the orders held as ended too. Nor does a test show fbc-oms keeping the order's total through a partial fill in a production mode, as 0176's Consequences say.

3. Docs that still say the old thing: private.rs on the query's answer and on Row's remainder, and 'read as an order_response is, but for its status' there and in resync.rs, which no longer says which reading. The test added with 0176 says every mode that decodes and runs four.

Left as it is, for a capture (FBC-89z4): an IOC that trades more than once, whose last part 0176 item 2 understates. fbc-oms keeps the larger part stated before, and its fills still count by fill_response. Decisions: 0132, 0164, 0173, 0176.

**Done when:** In crates/venues/fbc-venue-qfex/tests, under every mode that decodes:
- a get_order_response FILLED with a quantity of 0.2 and 0.8 left, of an order placed for 1, is counted and pushes nothing, with no decode error and the epoch open, as is an IOC_PARTIALLY_FILLED one; one not as documented is still a decode error;
- two partial fills whose frames state their trade's quantity, one fill_response unheard, then a CANCELLED, leave the order owing until the missing fill comes, in the modes that keep one owing;
- a partial fill through an fbc-oms registry in a production mode keeps the order's total and its resting size, and ends nothing;
- each of these fails with the behaviour it names broken.
The docs the description names are true. scripts/check.sh passes.

#### FBC-rbqw Two READMEs say the deployment box where they named the owner's trading server — 2026-12-15 · fe86a5e3

Intent: this repository is public, and two READMEs name the owner's deployment host in three lines: crates/fbc-examples/README.md (two) and fixtures/paradex/exec-recorded/README.md (one). Nothing a reader does depends on the name. The owner decided on 2026-12-15 to replace it with "the deployment box", the words the other documents use.

Scope: those three lines. Older tags and the history keep the text as it was. The second file is under fixtures/*/exec-recorded/, so the pull request waits for the owner.

Serves BT-402. Decisions: 0001, 0009, 0149.

**Done when:** Done when the three lines say the deployment box, git grep for the host's name over the branch's files finds nothing, and scripts/check.sh passes.

## v0.0.13 — 2026-12-15 (v0.0.12..e22a6b35)

1 ticket, PR #355, decision record 0176. No crate is new. A QFEX partial fill of a resting order is
read right: before, a partial fill of less than half an order stopped a consumer that stops on a
frame it cannot read. This entry landed after the tag was cut, so v0.0.14 is the first tag that
holds it.

### Pin bump from v0.0.12

What a consumer meets when it moves its pin from v0.0.12 to v0.0.13. Nothing can stop a build: no
public item is added, removed or changed, and no dependency version or Cargo feature moved. A
consumer that trades no QFEX has nothing to do.

#### fbc-venue-qfex

Everything here is FBC-p4rt, PR #355, decision 0176.

- **A `FILLED` that fills part of an order no longer fails to decode.** QFEX states the trade's
  quantity there, not the order's. Where more was left than had traded, the codec refused the frame
  (`ExecHandler::on_decode_error`); otherwise it stated too small a filled part, and too small a
  total.
- **What the update states now**, for an order the codec holds: `OrderUpdate::qty` is the quantity
  placed, and `cum_filled` that less what QFEX says is left, but on an `IOC_PARTIALLY_FILLED` never
  more than its trade's.
- **For an order it does not hold**, one placed by another client or, under
  `production_reconnecting`, one of ours from an earlier connection, `OrderUpdate::qty` is now
  `None` on a `FILLED` or an `IOC_PARTIALLY_FILLED`, where it was the frame's quantity, and
  `cum_filled` is that trade's alone, the least that has filled.
- **Refused still:** one of these that leaves more than the quantity placed.
- **Not covered:** the answer to an order query, which read the old way until FBC-5694, in v0.0.14.

#### The crates with no source change

- **Every other crate.** fbc-journal's format version stays 10, and its reader still reads 2 to 10.

### By crate

| Crate | Ticket | PR | What | Decision |
| --- | --- | --- | --- | --- |
| fbc-venue-qfex | FBC-p4rt | #355 | A partial fill states its trade's quantity, and is read by the order's | 0176 |

### Every ticket, in landing order (scripts/release-notes.sh)

The generated list: each ticket's first commit, date and title.

- **FBC-p4rt** QFEX: a partial fill's order_response is read by the order's quantity, not the trade's — 2026-12-15 · e22a6b35 (a QFEX partial fill states its trade's quantity, and is read by the order's (0176))

### Archived tickets: the text of each ticket, from Beads

The ticket's text as Beads holds it, the owner named by role.

#### FBC-p4rt QFEX: a partial fill's order_response is read by the order's quantity, not the trade's — 2026-12-15 · e22a6b35

On QFEX production a resting order's partial fill arrives as an order_response FILLED whose quantity is that trade's while quantity_remaining is the order's. The codec takes quantity as the order's: where less than half the order filled it refuses the frame as malformed (a consumer that stops on a decode error stops), and otherwise it states a wrong filled part and a wrong total. Seen in the owner's journals of 2026-12 (six partial fills) and not in any committed capture.

**Done when:** tests/supervised_session.rs shows, in every mode that decodes, partial fills of an order we placed, the first for less than half of it, stating the order's quantity and the part filled so far, through to filled whole or cancelled; tests/probe_settle.rs shows one of an order the codec does not hold.

## v0.0.12 — 2026-12-13 (e805f8cc..873dac85)

1 ticket, PR #353, decision record 0175. No crate is new. QFEX order entry gains a second production
mode, `production_reconnecting`, which a consumer opts into by name. After a disconnect it
reconnects, starts again with the position the account holds, and has no time limit. The mode
`production_supervised` (decision 0166) trades as it did in v0.0.11. Most of what the new mode needs
is the consumer's to do (decision 0175 item 6), and nothing in this library does it or checks it, so
read "Before you set the mode" below first. The range above starts at the last commit of v0.0.11's
notes, which landed after that tag was cut: v0.0.12 is the first tag that holds v0.0.11's entry as
well, once the owner cuts it on a commit that has this one. Agents never push a tag or create a
GitHub release.

### Pin bump from v0.0.11

What a consumer meets when it moves its pin from v0.0.11 to v0.0.12. One change can stop a build,
and only in code that writes out `probe::Supervised` (below). Nothing public is removed, no
function's signature changed, no trait method is newly required, and no dependency version or Cargo
feature moved. Otherwise a consumer that stays on `production_supervised`, or that trades no QFEX,
has nothing to do. A consumer on an earlier pin applies each earlier entry's pin bump first; this
section does not repeat them.

#### fbc-venue-qfex

Everything here is FBC-qbrz, PR #353, decision 0175.

- **New value of `qfex.exec.mode`: `production_reconnecting`** (`probe::PRODUCTION_RECONNECTING`).
  Its guard on the origins, its required keys, its refusals, its capabilities and its one
  order-entry connection are `production_supervised`'s, the request deadline of at least 1.5 s and
  the 6 s snapshot lag bound included. It differs in what its codec does on each connection:
  - Every connection is served. Under `production_supervised` the codec writes nothing on a second
    one and ends it.
  - Each is a fresh start. The codec forgets every order an earlier connection placed, then
    authenticates, arms cancel-on-disconnect and resyncs. It reads no missed fills: a fill that came
    while the line was down reaches the consumer only inside the position stated, with no price and
    no fee.
  - A start is refused while any order is open on the account, one placed by hand or by another
    client included: the codec ends the connection before `ResyncEnd` when QFEX lists any order,
    TWAP or stop order, or counts an open order on any symbol.
  - A start may hold a position. Each one on a symbol in the spec table is an
    `ExecEvent::ResyncPosition`, its sign as QFEX writes it. One on any other symbol ends the
    connection.
  - A cancel's update still states no filled part.
- **A refused start looks like any other lost connection.** The session goes on trying as its pacing
  allows and places nothing meanwhile, for as long as the order rests or the position on a symbol
  missing from the spec table stays. The consumer is not told that a start was refused, nor why: the
  runtime does not pass on the codec's reason for ending a connection (FBC-dmlw, not in this
  release). QFEX's answers are in the session's journal.
- **Required: `probe::Supervised::reconnects: bool`**, false under `production_supervised` and true
  under the new mode. A literal of the struct, or a pattern without `..`, needs it.
  `probe::exec_mode` now answers `ExecMode::Supervised` for both modes, so code that takes that for
  `production_supervised` must now read the field. A consumer that only hands the factory to a
  session meets neither.
- **What the counts mean.** `QfexExecCounts::openings_refused` stays 0 under the new mode.
  `start_listed` counts each start refused for a listed row, as before. `start_not_flat` there
  counts each refused for an open order QFEX counted, or for a position on a symbol missing from the
  spec table, and not a position on any other symbol. Only code that drives `QfexExec` itself sees
  them.
- **Changed texts, under both modes.** The configuration errors about `qfex.exec.mode`, and the one
  for a `qfex.exec.rpc_timeout` under 1.5 s, now cover both modes, and so do the `doc` texts in
  `Qfex::config_schema()`. The reasons the codec gives for a refused start changed too. The keys are
  the same.

##### Before you set the mode

Decision 0175 items 6 and 7, with the items of 0159 and 0166 that they keep, are what the consumer
and the owner must do. Work through them in full, in `docs/decisions/` at this tag, before setting
the value: they are not repeated here, because a shorter copy would leave out a step that matters.
Not all of them are code: some are steps for the owner, the proxy's host and something outside the
process. Do not change the value alone. A consumer written for `production_supervised` keeps one
registry and one link and never reconnects, and the resync can be trusted only while the consumer
keeps item 6 (0175 item 4). What follows is how this library behaves where item 6 relies on it.

- **The floor does not cover a new session.** `ReconnectPacing`'s floor spaces the attempts of one
  `ExecSession`. A new session's first attempt goes at once, whatever its pacing, so the wait item 6
  asks before a new session in the same process is the consumer's own to make. The pacing of 0166
  item 10 (a) would wait a day.
- **Nothing starts over by itself.** A session that reconnects goes on calling the same handler, so
  the consumer puts the new registry, fill ledger and link behind it at each connection's end,
  before the next resync, and attaches the new link to the session (`Link::attach`). Read the old
  link's notes and take its fill refusals first (`Link::notes`, `Link::take_fill_refusals`): a
  decode error, a refused fill or a cancel nobody asked for may have come just before the end. The
  library places nothing again and arms no market: a new registry starts disarmed and Cancel-only.
- **What a new registry knows before item 6's check.** After a refused start it knows no position,
  since no resync reached its end. After a start whose connection ended before the check it knows
  only what REST stated, flat for a market REST left out. Neither is the position held that item 6
  has the consumer keep.
- **The two positions to compare.** The position stated is the start's `ExecEvent::ResyncPosition`,
  or flat for a market QFEX's REST leaves out, which the registry seeds flat. The stream's is the
  latest `ExecEvent::Position` of this connection, which fbc-live's link notes as `Note::Position`.
- **Count what is unfilled against the fills read.** `OrderRecord::filled` follows the part QFEX
  states too, so after a `FILLED` whose `fill_response` the drop cut off it says that nothing is
  left, while the registry's position lacks that fill. For the quantities item 6 keeps, take the
  order's quantity less `OrderRecord::cum_fills`.
- **An `Unknown` can come late.** The session reports a request whose connection has ended at that
  request's deadline all the same, while it waits to reconnect or on the next connection. Both times
  the event carries the next connection's number, not that of the connection the request was sent
  on. Item 6 treats an `Unknown` whose connection has ended apart from one whose connection is open,
  so keep which connection each request was sent on. A link built since then notes such a one as
  `Note::Outcome` with `ours` false.
- **A post-only quote refused for crossing comes as two events**: an `ExecEvent::AsyncReject` of
  kind `PostOnlyWouldCross`, then an order update `Canceled(CancelReason::Venue)` for the same
  order. Item 6 excepts that pair, not an update `Canceled(CancelReason::Venue)` with no such
  `AsyncReject` before it. The consumer's own cancels end as `Canceled(CancelReason::Venue)` too, so
  match them to the cancels sent: fbc-live's `Note::CancelNotOurs` never comes on QFEX.
- **A decode error can end the connection too.** `ExecHandler::on_decode_error` is then called
  before `ExecHandler::on_epoch_end`, and 0166 item 10 (c) still applies to it.
- **The journal's soft limit is told of each registry** by giving its `cancel_only_trip()` to
  `Journal::cancel_only_at_soft_limit`. One given while the journal is at its limit is tripped at
  once, but that does not hold back a Start made afterwards, since the journal moves nothing again
  until it has been back under its limit (decision 0139 item 6). So item 6's rule on a Start after
  such a move is the consumer's to keep, and no call tells it of a move: read
  `CancelOnlyTrip::trips()`, the old registry's before it is dropped and the new one's before a
  Start is repeated.
- **`Link::ladder`** still settles nothing on QFEX, and v0.0.11's advice on its intent timeout
  holds. Where that entry says that a place or cancel answered `Unknown` stops the session, here
  item 6 starts the session over first.

##### What is not known

- Nothing in this repository tests item 6. The tests drive the codec over three connections, and one
  session that places again after a drop, on a registry the test itself starts over.
- Not measured on QFEX, among others that decision 0175's Context lists: whether a drop reaches an
  order sent just before it, whether the next start's arm cancels one left open, how a short
  position is signed, and a connection past an hour. Its Consequences say how it meets the cases not
  measured. The short matters most: if neither QFEX's REST nor its stream shows the sign, a first
  short filled while the line is down is taken for a long, and no check catches it when a buy at
  least as large was resting too.
- A post-only quote that QFEX refuses for crossing can also come as that order update alone, with no
  `AsyncReject`, when any position update of its market comes between its acknowledgement and its
  cancel (FBC-zvaz, not in this release). That errs on the safe side: the session starts over, or
  stops if it comes again.

#### The crates with no source change

- **fbc-core, fbc-runtime, fbc-live, fbc-oms, fbc-journal, fbc-book, fbc-sim, fbc-conformance,
  fbc-examples, fbc-venue-paradex, fbc-venue-hibachi and fbc-venue-binance-usdm: no source changed
  since v0.0.11.** fbc-journal's format version stays 10, and its reader still reads 2 to 10.

### By crate

| Crate | Ticket | PR | What | Decision |
| --- | --- | --- | --- | --- |
| fbc-venue-qfex | FBC-qbrz | #353 | `production_reconnecting`: QFEX order entry that reconnects and starts again holding its position | 0175 |

### Every ticket, in landing order (scripts/release-notes.sh)

The generated list: each ticket's first commit, date and title.

- **FBC-qbrz** QFEX order entry that reconnects: qfex.exec.mode production_reconnecting (decision 0175) — 2026-12-13 · 873dac85 (production_reconnecting, QFEX order entry that reconnects (0175))

### Archived tickets: the text of each ticket, from Beads

The ticket's text as Beads holds it, the owner named by role.

#### FBC-qbrz QFEX order entry that reconnects: qfex.exec.mode production_reconnecting (decision 0175) — 2026-12-13 · 873dac85

The owner asked on 2026-12-13 for live trading with no time limit that reconnects on a disconnect and resumes. Decision 0166's production_supervised serves one connection epoch and starts flat. Add a mode with its guard, settings and caps whose codec serves every epoch, each a fresh start with no order open and the position the account states, and the record that replaces 0166's run rules (a), (a2)'s flat start, (k), (l) and Presence for it. production_supervised is unchanged. FBC-i6v1 stays open for the measurements.

**Done when:** tests/supervised_session.rs shows the codec starting again after a drop with an order resting, refusing a start whose page lists a row or whose positions count an open order, stating a long and a short position, and a session against the stub placing again after a drop on a registry seeded with the position; tests/supervised.rs shows the guard, settings and caps are production_supervised's; scripts/check.sh passes.

## v0.0.11 — 2026-12-13 (0e723303..3ea8c8b8)

2 tickets, PRs #349 and #350. No decision record is new or changed, and no crate is new. Both fix
a supervised QFEX session (decision 0166). By QFEX's pages, `Link::ladder` no longer closes the
session's one connection there. And a drain at Stop now hands on what had already arrived, in any
task of a current-thread runtime, with the limits given below. No v0.0.10 tag was cut: this release
carries everything v0.0.10's entry describes, and the range above starts at the last commit of
v0.0.10's notes. The owner cut the v0.0.11 tag on 3ea8c8b8, the last commit of that range, before
this entry landed. So the tag holds all the code described here but not this entry: its own
CHANGELOG.md ends at v0.0.10, and this one is read on the default branch. Agents never push a tag or
create a GitHub release.

### Pin bump from v0.0.10

What a consumer meets beyond v0.0.10's entry, crate by crate. Nothing here can stop a build: nothing
public is removed, no function's signature changed, no trait method is newly required, and no
dependency version or Cargo feature moved. It is all behaviour. A consumer on v0.0.9 applies "Pin
bump from v0.0.9" in v0.0.10's entry first, where two changes can stop a build, and then this
section, which does not repeat it. A consumer on an earlier pin applies each earlier entry's pin
bump before those.

#### fbc-venue-qfex

Everything here holds in every mode that decodes: `production_supervised`, both probe modes, and the
codec with no mode.

- **The answer to an order query no longer closes the connection** (FBC-1ef2, PR #350, decision
  0156). QFEX's pages, read 2026-12-11, answer `get_order` in an envelope of its own,
  `get_order_response`. Every earlier release would have taken that for a frame it does not know and
  closed the connection. fbc-live's `Link::ladder` sends the query for an acknowledged order whose
  cancel ended `Unknown`, was refused with `NO_SUCH_ORDER` (`RejectKind::NotFound`), or has gone
  unanswered for the Unknown ladder's intent timeout. So on QFEX one such cancel could end a
  supervised session, which has one connection and never reconnects. The answer is now read and the
  connection stays open. A place QFEX never acknowledged has no venue id, so it gets no query.
- **Whether to run `Link::ladder` on QFEX** (FBC-1ef2, PR #350, decisions 0132 items 5 and 8,
  0156, 0166 item 10 and 0171). v0.0.9's entry says to keep running it on your timer. On QFEX that
  was not safe before this release. If QFEX answers as its pages say, it now is. No rule of 0166
  needs it, and it settles no order there:
  - The answer pushes nothing, whatever it states, and the query ends `Unknown` at its deadline.
    After that each pass only asks for a resync, which QFEX's codec does not serve on demand.
    FBC-39up has the work of using the answer.
  - So keep to 0166 item 10 (c): a request, place or cancel answered `Unknown` stops the session.
    Take it from the outcome, not from the order's state, since an order whose cancel ended
    `Unknown` still reads `Open`.
  - Until its deadline the query counts as in flight, answered or not. A cancel of the same order
    that is still unanswered when the query goes, or that is sent before that deadline, is settled
    by no reply and ends `Unknown`, which is a stop too. A `CANCELLED` still ends the order.
  - So a consumer that runs it sets the ladder's intent timeout (`LadderConfig::new`) above
    `qfex.exec.rpc_timeout`. With a shorter one, a cancel that is only slow is queried, and so ends
    `Unknown`. No timeout prevents the query after a `NO_SUCH_ORDER`: it goes at the next pass, and
    0166 item 10 (c) does not name that refusal as a stop, so a session that is still trading can
    send it. Another cancel of that order before the query's deadline then ends `Unknown`, as
    above. Only a consumer that does not run `Link::ladder` sends no query.
  - A query is still refused unsent, `NotSent(Backpressure)`, while a resync's order pages run.
- **An answer the codec cannot use** (FBC-1ef2, PR #350, decision 0166 item 10 (c)). One that is
  not as QFEX documents it is a decode error like any other: the connection stays open, and the
  consumer stops the session on it. One whose status is `RATE_LIMITED` holds every frame budget,
  cancels included, as an `order_response` with that status does, and is a stop too. A frame that is
  no JSON object, or that repeats a member, still closes the connection, as any such frame does.
- **New: `QfexExecCounts::order_answers`** (FBC-1ef2, PR #350) counts the answers read, but none
  that says `RATE_LIMITED` or cannot be read. A session does not give its codec back, so only code
  that drives `QfexExec` itself sees it. From a session, the answer is in the journal alone.
- **What is not known.** No capture shows QFEX's answer to an order query: the probe sends none. The
  shape is QFEX's documentation's alone. If the real answer lacks its side, price, quantity or
  remaining quantity, each query is a decode error, and so a stop. If it comes in another envelope,
  one the codec does not know, it still closes the connection.

#### fbc-runtime

- **What a drain reads** (FBC-0imh, PR #349, decision 0169 item 3). `ExecControl::drain_then_stop`
  hands on, within its bound, every message and HTTP answer the kernel had delivered whole as the
  drain began. That now holds in any task of a current-thread runtime: `Runtime::block_on`'s own
  future, a spawned task, a `LocalSet`'s or a `LocalRuntime`'s. It holds for a session run alone and
  for a member of the shard host.
  - **Run the session on a current-thread runtime**: `#[tokio::main(flavor = "current_thread")]`, or
    one you build. `#[tokio::main]` starts a multi-thread one unless told otherwise. There, in
    `Handle::block_on`, and in a `Runtime::block_on` while another thread drives that runtime, a
    session run alone is not refused, as the shard host is. But its drain may still leave the last
    message unread, as before, and `ExecCounters::drains_cut` does not count it.
  - In v0.0.10 a drain could end with such a message unread, and say nothing of it. A session with
    nothing else in its task lost none. Beside a branch that kept its task awake, in a `select!`
    say, it could lose one everywhere but on `block_on`. As a member of the shard host it could in a
    spawned task, and on `block_on` too with commands left on the shard host's ladder.
  - An HTTP answer could be left in any of these places, `block_on` included, when the task's coop
    budget ran out while the answer was being read. The drain now tries it again.
  - What was lost was the last thing the venue said before Stop: a fill, a cancel's answer or an
    acknowledgement. Look at the accounts after every Stop all the same, since a message can arrive
    after the drain began; in a supervised QFEX session, after the proxy's restart, as 0166 item 10
    (f) and (k) say.
  - Each wait for the runtime counts against the bound, so a bound of a few microseconds may pass
    before anything is read.
  - Two more limits stay, which the comment at the top of `crates/fbc-runtime/src/exec_session.rs`
    gives. Under another runtime's `Handle::enter` guard nothing is promised. And beside a branch of
    its own task that spends the whole coop budget before it at every poll, the drain reads nothing
    until its bound passes, and is counted in `ExecCounters::drains_cut`.

  Nothing else of a drain changed: what it reads and in which order, its bound, the stop, and what
  the journal holds.

#### The crates with no source change

- **fbc-core, fbc-live, fbc-oms, fbc-journal, fbc-book, fbc-sim, fbc-conformance, fbc-examples,
  fbc-venue-paradex, fbc-venue-hibachi and fbc-venue-binance-usdm: no source changed since
  v0.0.10.** fbc-journal's format version stays 10, and its reader still reads 2 to 10. A Paradex
  session's drain reads what fbc-runtime's entry says.

### By crate

Each ticket is listed under the crate it mainly changed. A decision in parentheses is one the ticket
works under but did not add.

| Crate | Ticket | PR | What | Decision |
| --- | --- | --- | --- | --- |
| fbc-venue-qfex | FBC-1ef2 | #350 | QFEX's answer to an order query is read and no longer closes the connection | (0156) |
| fbc-runtime | FBC-0imh | #349 | A drain hands on what the kernel holds as it begins, in any task of a current-thread runtime | (0169) |

### Every ticket, in landing order (scripts/release-notes.sh)

The generated list: each ticket's first commit, date and title.

- **FBC-0imh** fbc-runtime: a session's drain may end with a message the kernel has delivered unread when the session runs in a spawned task (0169 item 3) — 2026-12-11 · 18c46e81 (a drain hands on what the kernel holds as it begins, in any task (0169 item 3))
- **FBC-1ef2** fbc-venue-qfex: the answer to our own order query (get_order_response) ends the connection as an unrecognised frame — 2026-12-11 · 3ea8c8b8 (QFEX's answer to an order query is read, and no longer ends the connection (0156))

### Archived tickets: the text of each ticket, from Beads

Each ticket's text as Beads holds it.

#### FBC-0imh fbc-runtime: a session's drain may end with a message the kernel has delivered unread when the session runs in a spawned task (0169 item 3) — 2026-12-11 · 18c46e81

Intent: decision 0169 item 3 has a session's drain hand on what the kernel has already delivered before the session stops. It begins with one tokio::task::yield_now, "so the I/O driver may report what the kernel has delivered". FBC-y0cj showed from the pinned tokio's source (0019) and by test that one yield is over at the task's next poll, whatever woke the task: in a spawned task that something has already woken, the task is polled again before the I/O driver, so the yield proves no driver poll. The drain then reads a socket tokio still holds not readable, sees that a read would wait, and ends with a delivered message unread. What can be lost to the consumer is the last fill, cancel or acknowledgement before Stop, which its audit after the drain is there to count. The venue's REST reads and the next start's resync still show it, and no order command is affected.

Not shown for the drain itself yet: it was read in the source while FBC-y0cj was built, and a reviewer of that change noted that a sibling in the session's own task that spends the coop budget could cut it short on block_on too.

Work: show first whether a drain in tokio::spawn, in a LocalSet's and a LocalRuntime's spawn_local, and under the shard host (whose own rounds now wait for a driver turn) leaves a delivered message unread; then have the drain's beginning, and its yields when the budget is spent, wait for a driver turn as FBC-y0cj's driver_turn module does, or say why one yield is enough there. 0169 item 3 names yield_now, so a change of what it promises or where the drain may run needs a record augmenting 0169, approved by the owner; a change that only makes the stated purpose hold does not, and the commit says which it is. Decisions: 0019, 0100, 0169.

**Done when:** 1. A test in crates/fbc-runtime/tests/exec_endpoints.rs (or tests/shard_host.rs for the hosted case) puts a message in the kernel before the drain begins, on real loopback sockets with no timer, and drains on block_on, in tokio::spawn, in a LocalSet's and in a LocalRuntime's spawn_local, with the task already awake as the drain begins; the message is handed on before the session ends in each. The test names which cases failed before the change; if none did, the ticket closes with that test and why one yield is enough.
2. The same holds with a sibling in the session's own task spending the coop budget, or the session's documentation says what it cannot guard against.
3. No existing drain, exec_replay or md_replay test changes its expectation.
4. scripts/check.sh passes.

#### FBC-1ef2 fbc-venue-qfex: the answer to our own order query (get_order_response) ends the connection as an unrecognised frame — 2026-12-11 · 3ea8c8b8

Intent: QFEX answers our own order query in a frame the codec does not recognise, and an unrecognised frame ends the connection. The codec encodes ControlCommand::Query as get_order (crates/venues/fbc-venue-qfex/src/exec/order.rs). QFEX's get_order page (https://docs.qfex.com/websocket/channels/trade/get_order) and its trade AsyncAPI (https://docs.qfex.com/websocket/trade.yaml), read 2026-12-11, name the answer's wrapper get_order_response and show one order in it. The codec's list of envelopes (ENVELOPES, src/exec/private.rs) does not hold it, so on_decoded ends the epoch with "an unrecognised QFEX trade frame". Decision 0132 item 5 took the answer to be an all_orders_response, as the page then read.

Who meets it: fbc-live's Link::ladder queries an Unknown order, and an unprotected one, by its venue id, which QFEX's caps declare (query_refs). A supervised session (0166) has one connection and never reconnects, so the query of one Unknown order would end it, with Stop's cancels perhaps still to send. No capture shows the answer: the probe sends no get_order.

Work: recognise the frame in every mode that decodes, keep the epoch open, and read it as documented. Decide and say what is done with what it states: at least what an unasked page of orders does today (counted, pushing nothing: decision 0156's Consequences), or the query's own answer if that needs no new decision (FBC-39up has that as its work). An order not ours, and a shape not as documented, must not end the connection either, beyond what a decode error does today. Check the resync: while its pages run the codec refuses a get_order, since both answers were thought to come in one kind of frame (0132 item 5); say whether that still holds. The recording-only codec stays as it is, or the change to it is argued. Until this lands a consumer does not run Link::ladder on QFEX.

Related: FBC-39up. Decisions: 0132 (items 5 and 8), 0147, 0156, 0163, 0166.

**Done when:** 1. A crate test in crates/venues/fbc-venue-qfex/tests shows, in each mode that decodes, a get_order_response in the documented shape read with the epoch kept open and no decode error, for an order of ours open, part filled and not held, and one for an order that is not ours pushing nothing; each ends the epoch before the change.
2. A supervised session on the conformance stub, through fbc-live's link, leaves one order Unknown, runs Link::ladder, has its get_order answered in that shape, and can still cancel its other orders on the same connection; it loses the connection before the change.
3. A malformed get_order_response is a decode error as any other, and the epoch stays open.
4. The module documentation, caps.rs's citation and AGENTS.md's Layout where a sentence would otherwise be wrong say what the answer is and that no capture shows it; a fixture in the documented shape is marked SYNTHETIC; tests/exec_recorded.rs passes unedited; scripts/check.sh passes.

## v0.0.10 — 2026-12-11 (v0.0.9..735906ef)

No v0.0.10 tag was cut: v0.0.11 is the first tag that holds what this entry describes.

6 tickets, PRs #342 to #345, #346 and #347. No decision record is new or changed, and no crate
is new. Most of this release is for a consumer running a supervised QFEX session (decision 0166):
more of QFEX's refusals are now read as refusals. QFEX's adapter maps 16 more refusal statuses, so
one of them as a place's first answer ends that order and nothing else. v0.0.9 could not decode such
a frame, on which 0166's run rules stop the session. And a QFEX refusal that answers no place, which
v0.0.9 only counted or could not decode, is told to the consumer. A consumer that runs the shard
host reads fbc-runtime's entry first. The host now refuses a multi-thread runtime, and in any task
of a current-thread one it reads what has arrived before each decide pass and between two ladder
commands (0100). Two more faults around a session are fixed. A command that waits while the order
connection reconnects is settled by its report alone (0152). And fbc-live no longer gives an old
venue error as the reason an authenticated connection ended. The owner-run samples `testnet_trade`
and `mainnet_smoke` ask Paradex about a place it never acknowledged before they close. The owner
cuts the tag; agents never push a tag or create a GitHub release.

### Pin bump from v0.0.9

What a consumer meets when it moves its pin from v0.0.9 to v0.0.10, crate by crate. No field,
argument or trait method is newly required, nothing public is removed, no function's signature
changed, and no dependency version or Cargo feature moved. Two changes can stop a build: the new
variant `ShardError::Undriven`, in an exhaustive enum, so a `match` over it needs the new arm; and
the length of the public array `fbc_venue_qfex::exec::REJECTS`. One can stop a program that still
builds: a shard host on a multi-thread runtime is refused (fbc-runtime). The rest is behaviour, most
of it under fbc-venue-qfex. A consumer on an earlier pin applies each earlier entry's pin bump
first; this section does not repeat them.

#### fbc-core

- **Documentation only** (FBC-valg, PR #345): `ExecEvent::UncorrelatedError` is an error that
  answers no request and is tied to no order, whether it names none or names one the codec awaits no
  answer about. The type is unchanged, and so is every other item of the crate.

#### fbc-runtime

- **New variant: `ShardError::Undriven`** (FBC-y0cj, PR #346, decision 0100): the shard host was
  run where it may not run (below). A `match` on `ShardError` with no fallback arm needs it. Its
  text is "the shard host was not run by a current-thread runtime, so it cannot read what arrived
  between two commands".
- **Where the shard host may run** (FBC-y0cj, PR #346, decision 0100). `ShardHost::run` runs in
  any task of a current-thread runtime: `Runtime::block_on`'s own future, a spawned task, or a
  `LocalSet`'s or a `LocalRuntime`'s, alone or beside others in a `select!` or a `join!`. It refuses
  everywhere else with `Undriven`: no member is polled, so nothing connects, and its sessions take
  no command after (`ExecOrders::ended`). That is:
  - on a multi-thread runtime, in its `block_on` or on a worker. `#[tokio::main]` starts one unless
    told otherwise, so a consumer that ran the host there, which v0.0.9 let it do, now writes
    `#[tokio::main(flavor = "current_thread")]` or builds a current-thread runtime;
  - in `Handle::block_on`, or in a `Runtime::block_on` while another thread drives that runtime.

  A run that began well and is then moved to such a thread ends with the same error at its next
  turn: its sessions take no more commands, and the rest of the ladder is handed back through
  `Decide::unsubmitted`. A closed-loop replay runs on the host, so the same holds of it.
- **What the host reads before each decide pass and between two ladder commands** (FBC-y0cj, PR
  #346, decision 0100). What the kernel already holds, an answer, a fill or a touch, is read and
  handed on before `Decide::decide` runs, and again before each ladder command is submitted. So a
  pass decides with it, and a kill or a moved position it brings refuses each place, batch and amend
  left on the ladder (`NotSent(StaleAuthorization)`), while the cancels left still go out.
  - In v0.0.9 that held only when the host was `Runtime::block_on`'s own future. In a spawned task a
    pass could decide on an older book, or before a fill that had already arrived, and the whole
    ladder could go out before an answer was read.
  - A second fault showed on `block_on` too. Where a sibling in the host's own `select!` or `join!`
    had already spent the task's coop budget, the host's turn read nothing, and v0.0.9 still counted
    it as one session's read. It is now made again. Beside no such sibling the host is polled on
    `block_on` at the same points as before, so replay order and a protective cancel's latency do
    not change there.
  - Three limits stay, which `ShardHost`'s documentation gives. Of a backlog longer than a session's
    share of the task's coop budget, only that share is read before the next ladder command. A
    sibling in the host's own task that is polled first every time and always spends the whole
    budget, such as a busy branch ahead of the host in a `biased` `select!`, starves it: give the
    host a task of its own. And under another current-thread runtime's `Handle::enter` guard the run
    is not refused, but these reads are not promised.
  - What is read is what the kernel held as the runtime last polled its I/O driver. On `block_on`
    the host runs right after that poll. In a spawned task the runtime may run other ready tasks in
    between, and a frame that arrives in that gap is read a round later, so one more command can go
    first. A consumer that wants the shortest gap keeps the host on `block_on`.
  - A supervised QFEX session never uses the ladder (0166 item 10 (b)). Run on a shard host, it
    meets two of these changes: where the host may run, and the read before each pass. Run by
    itself, it meets neither.
- **A command taken while the order connection waits to connect or reconnect** (FBC-y065, PR #342,
  decision 0152). What it gets is as before. Each place, batch, amend, cancel or control command is
  told through `ExecHandler::on_submitted` under its own request id, with
  `Err(NotSentReason::Disconnected)`; nothing of it is written, and none is kept for the next epoch,
  a cancel included. What changed is who settles the order. The session now takes the authorization
  over before it reports, so the report alone settles it. In v0.0.9 the session dropped the
  authorization untaken after the report, so a consumer that applied the report later could find the
  order already released, as `StaleAuthorization`, by the registry's next mutating call. fbc-live's
  `Link::on_submitted` applies the report at once, so a consumer on the link changes nothing. A
  consumer with glue of its own must apply every such report to its registry (`Registry::on_outcome`
  with `SubmitOutcome::NotSent`): an order whose report it skips goes on counting as resting. A
  command still waiting when the session ends is dropped unreported and released, as before. Under
  0166 item 10 (a) a supervised QFEX session makes no second attempt, so this is what each command
  gets from the connection's end until the consumer ends the session.

#### fbc-live

- **What `Note::EpochEnd { key, why }` says** (FBC-mecp, PR #347, decisions 0155 and 0160). The
  type is unchanged, and a match on it needs no edit. `why` names a venue error in two cases only:
  the connection never authenticated after that error (a refused login), or the codec closed the
  connection on it, in the call that reported it (Paradex refusing a private channel, say).
  Otherwise `why` is one of two constants of `link`, whose texts both changed:
  - `CODEC_CLOSED`, "the session closed it to log in again, naming no venue error";
  - `ENDED_UNSAID`, "the socket closed or failed, a write stalled, or the session ended it with no
    reason told (fbc-runtime does not say which yet, FBC-dmlw)". That covers a silence, a rotation,
    the resync deadline, a stop, a codec's reconnect with no event, and a venue that closes the
    socket over an error it sent.

  In v0.0.9 the end named the connection's last venue error that answered no request, even one that
  came long before and had ended nothing. Any such error after the login is still a `Note::Problem`
  made as it came, so a consumer that wants it reads the notes before the end. Compare `why` with
  the constants, never with their text. No order state depends on it. Decision 0160 says that the
  end of a silent or rotated connection may carry an earlier venue error; that now holds only where
  the connection never authenticated after the error.

  On QFEX `why` is always `ENDED_UNSAID`, as in v0.0.9 but for its text: the codec reports no close
  of its own, and tells a venue error only once the connection has authenticated. So a refused QFEX
  login gives no `Note::LoginRefused`. It is an end with no `Note::Conn(ConnState::Authenticated)`
  since the connection opened.

#### fbc-venue-qfex

Everything here holds in every mode that decodes: `production_supervised`, both probe modes, and the
codec with no mode. Nothing that is sent changed: the capabilities, the configuration keys, the
encoding and the three fences of `production_supervised` are v0.0.9's.

- **16 more statuses refuse an order** (FBC-e0mj, PR #344, decision 0132 item 8). QFEX's enums page
  now describes them, so each rejects the place it answers, beside the 13 that did:
  - `RejectKind::InvalidPrice`: `PRICE_LESS_THAN_MIN_PRICE`, `PRICE_GREATER_THAN_MAX_PRICE`,
    `INVALID_TICK_SIZE_PRECISION_PRICE`, `REJECTED_GREATER_THAN_MAX_PRICE_BAND` and
    `REJECTED_LESS_THAN_MIN_PRICE_BAND`;
  - `RejectKind::InvalidQty`: `INVALID_TICK_SIZE_PRECISION_QUANTITY`,
    `QUANTITY_LESS_THAN_MIN_QUANTITY` and `QUANTITY_GREATER_THAN_MAX_QUANTITY`;
  - `RejectKind::Other`: `REJECTED_WOULD_BREACH_MAX_POSITION`, `REJECTED_WOULD_BREACH_MAX_NOTIONAL`,
    `USER_IN_LIQUIDATION`, `INVALID_TAKE_PROFIT_PRICE`, `INVALID_STOP_LOSS_PRICE`,
    `REJECTED_TOO_MANY_OPEN_ORDERS`, `REJECTED_OPEN_INTEREST_LIMIT` and
    `REJECTED_TOTAL_OPEN_INTEREST_LIMIT`.

  The 13 keep their kinds: `INVALID_PRICE` is `InvalidPrice`; `INVALID_QUANTITY` `InvalidQty`;
  `FAILED_MARGIN_CHECK` `Margin`; `REJECTED_LESS_THAN_MIN_NOTIONAL` `MinNotional`;
  `REJECTED_MARKET_CLOSED` `VenueMode(Halted)`; `INVALID_ORDER_TYPE` and `INVALID_TIME_IN_FORCE`
  `Unsupported`; and `REJECTED`, `USER_NOT_FOUND`, `PERMISSION_DENIED`, `BAD_SYMBOL`,
  `REJECTED_FAILED_TO_PROCESS` and `INVALID_CLIENT_ORDER_ID` `Other`.
- **What such a refusal does** (FBC-e0mj, PR #344, decisions 0132 item 8, 0162).
  - As the place's first answer it ends that order and nothing else. It is `ExecEvent::Outcome` with
    `SubmitOutcome::Rejected(reject)`, which fbc-live's link notes as `Note::Outcome`. The order is
    `Terminal(Rejected(kind))`, nothing of it counts as resting, the connection stays open and the
    next order goes out on it. In v0.0.9 one of the 16 was a decode error: the place ended `Unknown`
    at its deadline, kept counting as resting, and 0166 item 10 (c) stopped the session.
  - After the place's `ACK`, while its second phase is awaited, it is `ExecEvent::AsyncReject`,
    which the link notes as `Note::AsyncReject`, with the same kind and code. No order update
    follows, and fbc-oms ends no order on it: the order stays open, counts as resting and keeps its
    level in the planner. A cancel that QFEX answers `NO_SUCH_ORDER` does not end it either. So
    Stop's sweep (`SweepEnd::AtStop`) does not end while the order is held so, and the consumer's
    own wait bounds it. 0166 item 10 does not list such a refusal as a stop, so the consumer
    decides. In v0.0.9 one of the 16 was a decode error here too, and so a stop; the 13 were as now.
  - Tell it from a place that QFEX itself cancels unfilled after its `ACK`, a crossing post-only
    say, which is a `Note::AsyncReject` too, as in v0.0.9. That one has no `venue_code`, and the
    order update that ends the order follows it at once. One of the 29 has its status in
    `venue_code`.
- **A consumer that must stop on one of these reads the code** (FBC-e0mj, PR #344, decision 0166
  item 10). None of the 29 is a decode error, so 0166 item 10 (c) no longer stops a session on any
  of them, `USER_IN_LIQUIDATION` among them, and nothing in the library stops it instead. `Other`
  covers many causes, so the kind is not enough. QFEX's own word is in `Reject::venue_code`:
  `reject.venue_code.as_deref() == Some("USER_IN_LIQUIDATION")` tells that one. `Reject::raw`
  repeats it. Read it from the event or the note, since fbc-oms's order record keeps the kind alone;
  a `Reject`'s `Debug` gives the code's length and not the code, and fbc-live's
  `link::described(&reject)` prints it. Look in all three places a refusal can come: the outcome,
  the asynchronous reject, and the error that answers no place (below).
- **Act on a rejected quote** (FBC-e0mj, PR #344, decisions 0110 and 0166 item 10 (i)). Once a
  refusal has ended a quote's order, the planner places the quote again at its next pass, with no
  wait, while the consumer still wants it. In v0.0.9 an order refused by one of the 16 went
  `Unknown` and held its level. So withhold or reprice the quote on a reject, and count the rejects:
  item 10 (i) makes repeated ones a stop, and no crate counts them for it. A crossing intent whose
  order ended so is not tried again: its attempt is spent, so give it a new one to cross again.
- **A refusal that answers no place is told** (FBC-valg, PR #345, decisions 0162 item 3, 0166). One
  of the 29 that names no order, names one inexactly (the client id in another case or escaped, or
  another symbol), or names a place already answered, past its deadline, made final by a position,
  or not sent on this connection is now pushed as `ExecEvent::UncorrelatedError(reject)`, with its
  kind and code. v0.0.9 only counted one of the 13 inside the codec
  (`QfexExecCounts::rejects_unmatched`, which now counts all 29). One of the 16 was a decode error,
  on which 0166 item 10 (c) stopped the session. So for those 16, `USER_IN_LIQUIDATION` among them,
  this takes the place of a stop.
  - It settles nothing, ends no order and leaves the connection open.
  - Through fbc-live's link it is a `Note::Problem`, a text giving the kind and the status:
    `venue error naming no request: Other, USER_IN_LIQUIDATION`. It names no order, by client id,
    venue id or symbol, so the consumer cannot tell from it which order QFEX meant. A consumer that
    wants the `Reject` itself reads the event in its own `ExecHandler` before it hands the event to
    the link. 0166 item 10 does not list it as a stop, so the consumer judges it; one that stops on
    every `Note::Problem` now stops on this too.
  - An order of ours that fbc-oms still holds open, and that it may mean, goes on counting as
    resting until an order event or an accepted cancel ends it. A cancel QFEX answers
    `NO_SUCH_ORDER` does not.
  - Before the connection is authenticated it is held, and pushed right after
    `Conn { Authenticated }`, so the link never reads it as a refused login; an epoch that ends
    first drops it. One on a symbol the codec's spec table does not hold is only counted.
- **Still unmapped, and still a stop** (FBC-e0mj, PR #344, decisions 0132 item 8, 0166 item 10 (c)):
  `MODIFIED`, the `CANNOT_MODIFY_*` statuses, `REJECTED_MUST_CHANGE_VALUE_MODIFY`,
  `NO_CHANGE_NO_UPDATE`, `NOT_FOUND`, `CANCELLED_STP` and `EXPIRED`, and any status QFEX adds. Each
  is a decode error: `ExecHandler::on_decode_error`, counted in `ExecCounters::decode_errors`, and a
  `Note::Problem` through the link. It settles nothing and the connection stays open; a place
  nothing else answers ends `Unknown` at its deadline and counts as resting. QFEX sends `MODIFIED`
  unasked for a resting order it makes reduce-only in soft liquidation, so that decode error is the
  consumer's one sign of it. Neither the call nor the note names the status or the order: the call
  gives the connection alone, and the note says "a frame or HTTP answer the codec could not decode".
  To learn which status it was, read the frame in the session's journal. `RATE_LIMITED`, a hold of
  the rate budget, and `NO_SUCH_ORDER`, a cancel's `Rejected(NotFound)`, are as in v0.0.9.
- **What is not known.** No capture shows QFEX answering a place with any of the 29: the list is
  QFEX's enums page as read on 2026-12-10. QFEX may also refuse a place by an `err` frame: its
  errors page shows one for a price outside the price bands, answering a modify. An `err` settles no
  place, so that place ends `Unknown` at its deadline, as in v0.0.9 (0132 item 8), which is still a
  stop under 0166 item 10 (c).
- **Changed type: `exec::REJECTS`** (FBC-e0mj, PR #344) is `[(&str, RejectKind); 29]`, where it was
  `[(&str, RejectKind); 13]`, and its rows are in the enums page's order. Code that iterates it
  builds as before; code that names its length does not build, and code that takes a row by its
  position may find another.

#### The crates with no source change

- **fbc-oms, fbc-journal, fbc-book, fbc-sim, fbc-conformance, fbc-venue-paradex, fbc-venue-hibachi
  and fbc-venue-binance-usdm: no source changed since v0.0.9.** fbc-journal's format version stays
  10 and its reader still reads 2 to 10, so a tool that only reads journals need not move its pin.
  Paradex's codec is unchanged; what its consumer sees differently is fbc-runtime's and fbc-live's
  changes, above. A market-data-only consumer, of Hibachi or Binance USD-M say, meets only the
  shard host's changes.

#### fbc-examples (owner-run samples, never run by CI against a venue)

- `testnet_trade` and `mainnet_smoke` ask Paradex about a place it never acknowledged (FBC-gkdz, PR
  #343, decision 0005). Stop runs the Unknown ladder (`Link::ladder`) before the session closes, for
  at most the step timeout, and asks once, by client id. An order the answer shows resting is
  cancelled by venue id and waited on until it ends; one shown ended needs nothing; and one left in
  doubt is named in a `NOTE` as possibly live on Paradex, with its side, size, price and client id,
  for the owner to check and cancel by hand. The run ends `DONE failed` whatever the answer, and
  nothing is placed again. In v0.0.9 such an order was left to cancel-on-disconnect, which the
  session's graceful close may not set off. The driver in `trade.rs` shows the wiring.
- The same two wait at Stop for Paradex's answer about an order of ours that had ended here and that
  a reconnect's resync shows resting (FBC-gkdz, PR #343). It is named as possibly live, which fails
  the run, unless an answer shows it ended.
- `qfex_preprod_probe` reads the longer `REJECTS` (FBC-e0mj, PR #344). Its report now gives a
  crossing post-only that one of the 16 statuses answers as rejected, where v0.0.9 called the status
  one the adapter does not map, and no longer marks the 16 so in its lists of statuses. An order
  refused so has ended, so it no longer stops the run as one counted resting.

### By crate

Each ticket is listed under the crate it mainly changed. A decision in parentheses is one the ticket
works under but did not add.

| Crate | Ticket | PR | What | Decision |
| --- | --- | --- | --- | --- |
| fbc-venue-qfex | FBC-e0mj | #344 | 16 more QFEX statuses reject their place instead of failing to decode | (0132) |
| fbc-venue-qfex | FBC-valg | #345 | A QFEX refusal that answers no place is told to the consumer | (0162, 0166) |
| fbc-runtime | FBC-y0cj | #346 | The shard host reads what has arrived before each decide pass and between two ladder commands in any task of a current-thread runtime, and refuses to run elsewhere | (0100) |
| fbc-runtime | FBC-y065 | #342 | A command waiting while the order connection reconnects is taken over before it is reported `Disconnected` | (0152) |
| fbc-live | FBC-mecp | #347 | An authenticated connection's end names a venue error only when the codec closed on it | (0155, 0160) |
| fbc-examples | FBC-gkdz | #343 | `testnet_trade` and `mainnet_smoke` ask Paradex about a place never acknowledged before they close | (0005) |

### Every ticket, in landing order (scripts/release-notes.sh)

The generated list: each ticket's first commit, date and title.

- **FBC-y065** fbc-runtime: Between::apply reports a waiting command NotSent(Disconnected) before it takes the command's authorization over (0152) — 2026-12-10 · ebbf8b60 (take a command over before reporting it Disconnected while the session reconnects (0152))
- **FBC-gkdz** testnet_trade: resolve an order whose place acknowledgement never came before the session closes (query, then explicit cancel) — 2026-12-10 · e180538f (testnet_trade asks Paradex about a place never acknowledged before its session closes)
- **FBC-e0mj** fbc-venue-qfex: the order refusals QFEX's enums page now describes (price band, tick, size, position and open-order limits, liquidation) reject their place instead of going undecoded (0132 item 8) — 2026-12-10 · aeb709a2 (map the 16 order refusals QFEX's enums page now describes to a reject (0132 item 8))
- **FBC-valg** fbc-venue-qfex: a QFEX refusal that matches no place in flight or awaiting is told to the consumer, not only counted (0162 item 3, 0166 item 10) — 2026-12-11 · f7dee7bf (tell the consumer of a QFEX refusal that answers no place (0162 item 3, 0166 item 10))
- **FBC-y0cj** fbc-runtime: the shard host's poll between ladder commands misses answers already in the kernel when the host runs in a spawned task (0100 items 2 and 4) — 2026-12-11 · 067f7708 (the shard host reads what the kernel holds between two commands in any task (0100))
- **FBC-mecp** fbc-live: a connection end is not reported with an earlier venue error that did not end it as its reason — 2026-12-11 · 735906ef (an authenticated connection's end names a venue error only if the codec closed on it)

### Archived tickets: the text of each ticket, from Beads

Each ticket's text as Beads holds it.

#### FBC-y065 fbc-runtime: Between::apply reports a waiting command NotSent(Disconnected) before it takes the command's authorization over (0152) — 2026-12-10 · ebbf8b60

While the order connection reconnects, Between::apply reports each command waiting as NotSent(Disconnected) and drops it. Decision 0152 asks the session to take an authorization over before it reports it not sent, so the registry sees it released exactly once, after the report. begin_drain does this (FBC-s3p2). Between::apply predates it and does not. Take each authorization over before the report, as begin_drain does. Decisions: 0152, 0169.

**Done when:** An fbc-runtime test shows a command waiting while the order connection reconnects reported NotSent(Disconnected), with its authorization taken over before the report and released exactly once after it. The test fails on the code before the change. scripts/check.sh passes.

#### FBC-gkdz testnet_trade: resolve an order whose place acknowledgement never came before the session closes (query, then explicit cancel) — 2026-12-10 · e180538f

Codex r4226645795 (P1) on PR #114 at 08a3673. When a place times out unacknowledged, Stop waits up to the step timeout for the ack. If none comes it leaves the order to Paradex's cancel-on-disconnect, but dropping ExecControl closes the socket gracefully (exec_session.rs close, session_core.rs close frame). Paradex documents cancellation only for an unexpected disconnect, and decision 0054 leaves open whether a local close counts, so the order may stay live. FBC-m8vm (fbc-runtime HTTP-carried ControlCommand::Query) is now on main, so the sample can query the order. Also covers on_unprotected's case of an order the registry holds ended (currently left held).

**Done when:** Done when a testnet_trade integration test against the stub shows a place whose ack never arrives being queried before the socket closes (ControlCommand::Query through the session, by fbc-live's Link::ladder or as it does), and, if the answer shows it resting, an explicit authorized cancel acknowledged and the order shown ended before the close. Also done when a run in which the query fails ends DONE failed, naming the order as possibly live. Carries FBC-ez13's done line: testnet_trade's and mainnet_smoke's texts (unknown_note, the Driver::stop doc, the NOTE about orders still unacknowledged, the README) say that an order unacknowledged at Stop may rest, since a stop closes each connection with a close frame that a venue may read as a graceful close cancelling nothing (0160, 0169), and ask the owner to check the venue and cancel it by hand; the help's Ctrl-C line stays; the test an_unanswered_place_times_out_and_stop_leaves_it_to_cancel_on_disconnect is renamed and asserts the new text. scripts/check.sh passes.

#### FBC-e0mj fbc-venue-qfex: the order refusals QFEX's enums page now describes (price band, tick, size, position and open-order limits, liquidation) reject their place instead of going undecoded (0132 item 8) — 2026-12-10 · aeb709a2

Intent: QFEX can refuse a new order under about 16 order_response statuses this adapter does not map (crates/venues/fbc-venue-qfex/src/exec/private.rs, REJECTS and the list under "Not here"), among them a price outside its price band (REJECTED_LESS_THAN_MIN_PRICE_BAND, REJECTED_GREATER_THAN_MAX_PRICE_BAND), a wrong tick or lot (INVALID_TICK_SIZE_PRECISION_*), a size outside its limits, the position, notional, open-order and open-interest limits, and USER_IN_LIQUIDATION. Each is a decode error today that settles nothing: the place ends Unknown at its deadline and goes on counting as resting, with no resync in that session to clear it, and decision 0166 item 10's rule (c) has the consumer end the session on a message it cannot decode. So one quote or flatten order priced outside the band ends a supervised session, when QFEX only refused an order.

They were left out because the enums page (https://docs.qfex.com/api-reference/enums) listed them with no description when it was read on 2026-12-02. It describes each of them now (read 2026-12-10). Decision 0132 item 8 already decides this case: "A status that QFEX's enums page describes as refusing a new order rejects it", each mapped status citing that page. No new record is needed.

Work: map every status the page now describes as refusing a new order to the closest RejectKind, as the 13 of today are; keep unmapped what item 8 keeps unmapped (a status that refuses only a modify or a cancel, NOT_FOUND, and CANCELLED_STP, which ends an order and does not refuse one), and say so in the list; correct the texts that call the page silent, the reject_coverage fixture's header included. A refusal after an ACK is the AsyncReject it already is for the mapped ones. RATE_LIMITED stays as 0126 has it. No capture shows any of these statuses, and the texts keep saying so.

Decisions: 0126, 0132 (item 8), 0166 (items 5 and 10).

**Done when:** 1. fixtures/qfex/conformance/reject_coverage/table.txt lists every status the enums page describes as refusing a new order, each with its kind, and the suite's reject_coverage passes on it and fails when one is taken out of REJECTS.
2. A crate test shows, for each newly mapped status, the place it names rejected with that kind, before an ACK and after one, the epoch kept open and no decode error counted, under production_supervised and in the other modes that decode; and a status still unmapped settling nothing, as today.
3. A supervised session on the conformance stub has one quote refused for the price band and goes on: its order is ended, nothing of it counts as resting, and the next place is sent.
4. private.rs's list, the fixture's header, README and AGENTS.md's Layout say what is mapped now and that no capture shows these statuses.
5. tests/exec_recorded.rs passes unedited, and scripts/check.sh passes.

#### FBC-valg fbc-venue-qfex: a QFEX refusal that matches no place in flight or awaiting is told to the consumer, not only counted (0162 item 3, 0166 item 10) — 2026-12-11 · f7dee7bf

Intent: an order_response with a status of REJECTS that matches no place of ours in flight, and none awaiting its second phase, is only counted by the QFEX codec (rejects_unmatched in crates/venues/fbc-venue-qfex/src/exec/mod.rs, refused_after_ack). That is the case for a refusal naming an order a position has already made final (decision 0162 item 3), and for one that does not echo our client id and symbol exactly. Nothing reaches the consumer. fbc-oms ends no order on it, rightly, so the order it names goes on counting as resting and nobody is told that QFEX said otherwise. Before FBC-e0mj mapped them, 16 of these statuses were decode errors, on which decision 0166 item 10 (c) has the consumer end a supervised session; mapping them made this case silent, as it already was for the 13 older ones.

Work: beside the count, push the refusal as ExecEvent::UncorrelatedError with its kind and status (an event fbc-core has and fbc-live already notes as a problem once the connection has authenticated), settling nothing and ending no order, so 0162 item 3 and 0132 item 8 hold as they are. Check what each reader of that event does with it: fbc-live's link, the owner-run probe under fbc-examples, the conformance kit. A refusal after an ACK that still names an awaiting place stays the AsyncReject it is.

Decisions: 0132 (item 8), 0162 (items 2 and 3), 0166 (item 10).

**Done when:** 1. A crate test shows, in each mode that decodes, a reject status after a place's ACK and its instrument's position_response, and one echoing another client id, another symbol the spec table holds or none (one on a symbol it does not hold is counted alone, decision 0147 item 2), each pushing exactly one ExecEvent::UncorrelatedError with the mapped kind and the status as its code, counted as today, no outcome, no AsyncReject, no order update and no decode error, the epoch open.
2. A supervised session on the conformance stub, through fbc-live's link, shows such a refusal noted as a problem naming the status, while the order it names still counts as resting in fbc-oms and can still be cancelled.
3. A refusal that answers a place in flight, and one naming an awaiting place after its ACK, reach the sink exactly as today.
4. exec/mod.rs's and private.rs's documentation say what the consumer is told; AGENTS.md's Layout where a sentence would otherwise be wrong; tests/exec_recorded.rs passes unedited; scripts/check.sh passes.

#### FBC-y0cj fbc-runtime: the shard host's poll between ladder commands misses answers already in the kernel when the host runs in a spawned task (0100 items 2 and 4) — 2026-12-11 · 067f7708

Intent: decision 0100 items 2 and 4 promise that between two ladder commands the shard host yields to the runtime, which polls the I/O driver before it resumes the host, so frames already in the kernel are read, decoded and applied before the next command goes. That holds when ShardHost::run is the runtime's root future (Runtime::block_on). It does not hold when the host runs in a spawned task (tokio::spawn or LocalSet's spawn_local) that is already awake as it yields: the pinned tokio may resume the task before it polls the driver, so the round reads nothing new.

Found while studying how an account's order entry can start over beside running market data. On a throwaway test with the conformance toy, on macOS, the venue's answer was already in the kernel when the host moved to the next ladder command: in a spawned task 120 of 120 ladder places went out before that answer was handled, on block_on 0 of 120. Nothing is lost: the answer is handled a little later. What is weakened is 0100's point that a kill switch or a fill which has already arrived refuses the ladder's remaining places.

tests/shard_host.rs pins the yield's behaviour on the root future alone, and neither the module documentation nor 0100 says where the host must run.

Work: make the promise hold wherever the host runs, or make the requirement explicit and refuse or report the other case. Two yields per round gave 0 of 120 in both places in the same study; whoever takes this shows why the number chosen is enough for the pinned tokio (0019) on a current-thread and a multi-thread runtime, or chooses another way. Until it lands, a consumer runs the shard host on block_on.

Related: FBC-tpyv, FBC-0vjl (the ladder's hand-over). Decisions: 0019, 0100.

**Done when:** 1. A test in crates/fbc-runtime/tests/shard_host.rs runs the host on block_on, in tokio::spawn and in LocalSet's spawn_local, with an answer in the kernel before the next ladder command's turn, and shows the answer handled before that command is submitted in each; the spawned cases fail before the change.
2. If the host is instead restricted to the root future, a host run elsewhere is refused or reported, held by a test, and the module documentation and a decision record augmenting 0100 say so.
3. ShardHost's documentation says where it may run.
4. No existing shard-host test changes its expectation, and the clustered-move benchmarks still pass.
5. scripts/check.sh passes.

#### FBC-mecp fbc-live: a connection end is not reported with an earlier venue error that did not end it as its reason — 2026-12-11 · 735906ef

Intent: fbc-live's link keeps the last ExecEvent::UncorrelatedError of a connection as the reason that connection ended (epoch_error in crates/fbc-live/src/link.rs), so a later Note::EpochEnd names a venue error that ended nothing. Since FBC-valg, QFEX's codec pushes that event for a refusal that answers no place and leaves the connection open, so a drop minutes or an hour later would be reported with that refusal as its cause. Paradex's codec also pushes it for an error frame with no id and keeps the connection open. No order state depends on it; the owner and the consumer's log are misled about why a connection ended.

Work: give an epoch's end the venue error as its reason only where the error ended the connection, or state it as the last error before the end, with its time, and not as the cause. A login refused before authentication keeps its reason as today. Check what reads the text: the samples, the tests and the module documentation.

Decisions: 0155.

**Done when:** 1. A crates/fbc-live test shows an UncorrelatedError after authentication, then a connection end with no error of its own, reported without that error as its cause (or as an earlier error with its time, if that form is chosen); a refused login still gives its reason.
2. The module documentation and tests/paths.rs say what holds; the samples' lines that print the note read true.
3. scripts/check.sh passes.

## v0.0.9 — 2026-12-10 (v0.0.8..ba4df75b)

13 tickets, PRs #328 to #340, decision records 0167 to 0174. No crate is new. Most of this
release changes how a consumer exits, checks and stops live order entry. On a venue with a
reduce-only flag, as Paradex has, every place, batch item and amend built in Exit carries it
(0170), and on every venue the planner cancels each order it holds that Exit's admission would
refuse as it rests, at every pass and at every `on_fill` the consumer runs (0168). fbc-live's
new Exit path, which the consumer must call, does the same for the orders of ours the planner
does not hold (0172). Where the venue declares it, as Paradex does, the consumer asks its
order-entry session for a resync mid-epoch, on the session's own login and without a reconnect,
so positions are checked while it trades (0171). An order-entry session can hand on what it has
already received and then stop, so an account is audited after its last events (0169). The shard
host hands the consumer each ladder command with its account and request id (0167), and
fbc-live's link records as its own each one the consumer passes on to it, and names the markets
a fill moved. Also: fbc-oms crosses on a venue with no reduce-only flag by one capped order
(0156), and QFEX's codec holds an order reported filled before its fill under the probe's modes
(0173) and, with no mode, can end an order the venue's history lists cancelled (0174). The owner
cuts the tag; agents never push a tag or create a GitHub release.

### Pin bump from v0.0.8

What a consumer meets when it moves its pin from v0.0.8 to v0.0.9, crate by crate. "Required"
means a new field or argument with no default (0009): the build breaks until the consumer gives
a value. The enums named under "new variant" are exhaustive, so a `match` over one needs the new
arms. A consumer on an earlier pin applies each earlier entry's pin bump first; this section
does not repeat them.

#### fbc-core

- **Required: `OrderCaps::resync_on_demand: Support`** (FBC-rqz0, PR #333, decision 0171):
  whether an order-entry session may ask the venue's codec for a further resync on an epoch
  whose own resync has ended. Every `OrderCaps` literal needs it, a consumer's own for a
  SimVenue or a test included: `Unsupported` keeps v0.0.8's behaviour, and `Native` promises
  the contract below. Paradex and the conformance toy declare `Native`; QFEX declares
  `Unsupported` in every order-entry mode.
- **New variant: `ExecEvent::ResyncFailed { watermark: WallNs }`** (FBC-rqz0, PR #333, decision
  0171): an on-demand resync ended with no snapshot, because an HTTP read of it failed or came
  back with a status other than success. `watermark` is the one its `ResyncBegin` would have
  carried. Only a codec whose caps declare `resync_on_demand` `Native` pushes it, once per
  failed on-demand resync. It answers no request, nothing is applied and the epoch goes on.
- **`ExecCodec::resync`'s contract on a second call in one epoch**, for venue adapter authors
  (FBC-rqz0, PR #333, decision 0171). The signature is unchanged. On a venue declaring `Native`
  the session may call it again once the epoch's first `ResyncEnd` has been pushed. The codec
  then replaces any resync it holds unanswered, and never takes an answer to that one for the
  later one's; asks at least one read at once, all frames on the order connection or all HTTP
  requests, none with a request id, and nothing later for it (no retry, no next page); and
  pushes its answer whole, from one input, under that call's `ctx.wall` as watermark. A failed
  or refused HTTP read pushes one `ResyncFailed` and asks no reconnect, and the answers to its
  other reads are then ignored, not decode errors; an answer that does not decode is a decode
  error with nothing pushed. The codec forgets none of its orders when the resync ends, and
  holds nothing that acts later of a read the session never wrote, since the buckets may refuse
  the reads. A codec declaring `Unsupported` is called once per epoch, as before.

#### fbc-oms

- **Removed: `PlanRefusal::ReduceOnlyUnsupported`** (FBC-a4wm, PR #335, decision 0156): the
  planner now plans a crossing intent on a venue with no reduce-only flag (below). Drop its
  arm from any match that names it.
- **New field: `ResyncReport::on_demand: bool`** (FBC-rqz0, PR #333, decision 0171), true for a
  snapshot applied by `Registry::resync_on_demand`. A literal naming every field, or a pattern
  without `..`, needs it; a literal ending in `..ResyncReport::default()` still builds.
- **New variants:** `ExitRefusal::Unflagged { inst, side }` and
  `ArmRefusal::ReduceOnlyChanged(InstrumentId)` (FBC-zsfz, PR #331, decision 0170), and
  `Downgrade::NoReduceOnly` (FBC-a4wm, PR #335, decision 0156), each explained below.
- **Exit on a venue with a reduce-only flag** (FBC-zsfz, PR #331, decision 0170). On a market
  armed under lease names that declare the flag (`OrderCaps::reduce_only`, as Paradex does),
  Exit builds a place, batch item or amend only when it carries the flag; an amend is judged by
  the flag its order was placed with, which no amend changes. One only classified `reducing` is
  refused `ExitRefusal::Unflagged`, judged after the side and before the size and both caps,
  so a consumer's Exit quotes there set `reduce_only`. On a venue with no flag (QFEX)
  classifying the order is still enough.
- **`LeaseKeys` carries the venue's reduce-only fact** (FBC-zsfz, PR #331, decision 0170).
  `LeaseKeys::new` is unchanged but also keeps `reduce_only` from the `OrderCaps` it is given,
  read back by the new `LeaseKeys::venue_reduce_only()`. Two names are equal only with the same
  fact, and a market keeps the fact it was armed under until it is disarmed. Names given again
  with another fact stop covering an armed market: a place, batch or amend built before is
  refused at submit (`StaleAuthorization::StateChanged`), new places and amends are
  `StateRefusal::Unleased`, and Start, Flatten and Wind-down return
  `ArmRefusal::ReduceOnlyChanged` until the market is disarmed and armed again. Cancels, those
  built before included, still go, by explicit reference only: an instrument cancel-all is
  neither built nor, built before, let through. Build the names and `PlanVenue::caps` from the
  same caps; nothing checks one against the other.
- **The planner in Exit** (FBC-mfcm, PR #330, decision 0168; FBC-zsfz for the flag).
  `ExecutionPlanner::plan` cancels every order the planner holds that Exit's admission would
  refuse as it rests: one on the side that adds, any while the position is flat or unknown, one
  not marked reducing (under names declaring the flag, one placed without it), and every one it
  holds on a side whose orders together pass the position. It does so whether or not the level
  is still wanted, and never amends such an order; a level still wanted is placed again by a
  pass after its order has ended. Orders the planner does not hold are left to the consumer,
  which runs fbc-live's Exit path to cancel each one Exit's admission refuses as it rests
  (0172).
- **`ExecutionPlanner::on_fill` in Exit** (FBC-mfcm, PR #330, decision 0168) builds those
  cancels too, before its check for emulated reduce-only orders. For a market in Exit, run it
  after every fill there and every order update that reports one, and submit what it returns,
  unless the same turn runs `plan` on that market: a pass makes the same checks, and each builds
  again a cancel not yet reported sent. A consumer that cannot tell which market moved runs it
  for every market of the account in Exit. fbc-live names the markets
  (`Link::take_markets_filled`).
- **`ReduceFallback::EmulateReduceOnly` in Exit** (FBC-zsfz, PR #331, decision 0170): on a
  market armed under names declaring the flag, an emulated reduce-only order is refused
  `ExitRefusal::Unflagged`, and one already resting is cancelled at the first pass or
  `on_fill`. A maker exit there is a post-only quote carrying the flag; where the venue refuses
  that pair, `ReduceFallback::KeepReduceOnly` keeps the flag and drops post-only, so its order
  can take.
- **`CrossingIntent` on a venue with no reduce-only flag** (FBC-a4wm, PR #335, decision 0156),
  which v0.0.8 refused, is now one limit order at the intent's cap, without the flag and
  classified reducing: an IOC where the caps take one, a synthetic IOC otherwise, at most one
  per attempt. It is reported `Downgrade::NoReduceOnly`, before `SynthIoc` where both apply. It
  is sized within the position less every other order of ours on that side, waits for emulated
  orders there to be cancelled, and gets no exemption from the inventory cap. The remainder of
  a venue IOC is cancelled at a pass once a fill is reported on it or the venue's risk-reject
  window has passed since its acknowledgement, so keep planning the market until it has ended;
  a consumer that drops the planner first cancels it itself. Withdrawing the intent, or setting
  its quantity to zero, cancels the order at the next pass, inside that window too, and a
  cancel then waiting for the order's acknowledgement still goes out if the intent is set again
  meanwhile. It needs a single cancel by venue id or client id, otherwise
  `PlanRefusal::NoSyntheticIoc`.
- **A live crossing order in Exit** (FBC-mfcm, PR #330, decision 0168), on every venue: one that
  Exit's admission would refuse as it rests, after a fill moved the position, say, is cancelled
  at the next pass or `on_fill`, and its attempt stays spent, so give the intent a new attempt
  to cross again. An intent kept out by an ordinary order on its side is built, for the same
  attempt, once that order has been cancelled and has ended: the planner cancels one it holds,
  and fbc-live's Exit path one it does not (0172). An intent built beside an order still being
  cancelled may be sized down by it and still spends its attempt, so give it a new attempt for
  the rest once that order has ended.
- **New: `Registry::apply_update_at(&OrderUpdate, OrderKey, now: MonoNs) -> Routed`** and
  `OrderRecord::acked_at()` (FBC-a4wm, PR #335, decision 0156): the first applies an order
  event and records its receive time as the order's acknowledgement, unless one is recorded. A
  consumer that applies order events itself on a venue with no reduce-only flag should call it
  with the envelope's `recv_mono`, since the planner measures a crossing IOC's risk-reject
  window from that time. `apply_update` still works: the window then starts at the place's
  accepted outcome, whose time the registry records either way, or, where none has been
  applied, at the first pass that sees the order acknowledged with nothing filled.
- **New: `Registry::resync_on_demand`** (FBC-rqz0, PR #333, decision 0171) applies the snapshot
  of a resync asked mid-epoch, with `resync`'s arguments and result. It compares, seeds and
  runs the Unknown ladder as `resync` does, but never views the account's open orders, so it
  never readies an instrument cancel-all, and it moves no price, total or ordering key of an
  order the registry holds off the ladder unless the row ends it or registers it again as an
  orphan. From a trustworthy source, each such snapshot counts toward the Unknown ladder's
  absent snapshots for an order on the ladder that it does not show, when its watermark is at
  least `LadderConfig::absence_settle` (the consumer's settle time or the venue's snapshot lag
  bound, whichever is longer) after the order's send. So frequent asks reach that count sooner,
  and may reach it while the connection that carried the order is still open: before asking
  any, check that `absence_settle` also covers the time from a send to the venue's receipt.
- **New: `Registry::exit_refused_on(&mut self, InstrumentId) -> Vec<(ClientOrderId, ExitRefusal)>`,
  `Registry::cancel_can_name(&self, ClientOrderId, &OrderCaps) -> bool` and
  `ExecutionPlanner::holds(AccountKey, InstrumentId, ClientOrderId) -> bool`** (FBC-aaeu, PR
  #340, decision 0172): every order of ours on a market in Exit that Exit's admission refuses
  as it rests, with why; whether a cancel built now could name an order, marking nothing; and
  whether the planner holds one. fbc-live's Exit path is built on them. `cancel_many` builds
  what it did.

#### fbc-runtime

- **New fields on counters:** `ExecCounters::{on_demand_resyncs, on_demand_unwritten,
  on_demand_timeouts}` and `ExecReplayCounters::on_demand_resyncs` (FBC-rqz0, PR #333,
  decision 0171), and `ExecCounters::{drained, drains_cut}` (FBC-s3p2, PR #332, decision
  0169). A literal or an exhaustive pattern of either struct needs them; both still derive
  `Default`. The first three count the on-demand resyncs asked, those with nothing of them
  written, and the epochs ended because one went unanswered; `drained` counts the messages and
  HTTP results drains took, and `drains_cut` the drains whose bound passed before everything
  received was read. `ExecReplayCounters::resyncs` includes the on-demand ones.
- **New: `ExecControl::drain_then_stop(bound: DrainBound)`** (FBC-s3p2, PR #332, decision 0169)
  asks an order-entry session to hand on what each connection has already received, then stop,
  so a consumer can audit its account after its last events. The session reads every open
  connection up to a read that would wait, the order connection first, takes each HTTP result
  that has come back, journals and decodes each as any turn does, and then ends every epoch as
  at a stop; `ExecSession::run` returns `Ok(())`. `DrainBound::new(Duration)` refuses zero
  (`DrainBoundError::Zero`) and has no default, `after()` reads it back, and the first call's
  bound counts. The call returns at once, from the handler, another task or another thread.
  Dropping the control still stops the session at once, a drain under way included.
- **What a drain does with commands and requests** (FBC-s3p2, PR #332, decision 0169). When it
  begins, every command still waiting, cancels included, is reported `NotSent(Disconnected)`
  with nothing written (the shard host's own is handed back through `Decide::withdrawn`), so
  cancel and wait for the answers before asking it. From then on `ExecOrders::submit` and
  `submit_control` refuse `SubmitRefusal::Ended`, a Safety cancel submitted from an
  `on_unprotected` told during the drain included, `may_place` and `may_place_on` read false
  and `unprotected` reads empty, as they already do once a session has ended. A command already
  reported sent is written, but an answer that has not come back by then is never handed on,
  so the request stays unresolved until the venue is read again.
- **New: `ExecOrders::resync() -> Result<(), ResyncRefusal>`** (FBC-rqz0, PR #333, decision
  0171) asks the session for a resync on its current epoch, on the session's own login, without
  a reconnect, on a venue that declares `resync_on_demand` `Native`. It is not a command: it has
  no request id or outcome, and it holds no place or amend while it runs. It is refused at once,
  nothing kept, as `Ended`, `Unsupported`, `NotReady` (the epoch does not place), `InFlight`
  (one at a time) or `RateBudget`. The session asks it at the end of a turn, after the commands
  waiting, so a cancel submitted to that session with the request goes out before its reads. A
  command on the shard host's ladder is not waiting in the session yet, so the reads of a
  request made in `Decide::decide` may go before that pass's ladder commands: to have one
  written first, make the request from `Decide::submitted`, when the host hands that command
  over.
- **New trait method with a default: `ExecHandler::on_resync(OnDemandResync)`** (FBC-rqz0, PR
  #333, decision 0171) says what became of each on-demand resync the session asked, unless the
  session stopped first: `OnDemandResync::Asked { at, wall }` as its first read is journaled,
  `at` being the request time fbc-oms's `Registry::resync_on_demand` takes and `wall` the
  snapshot's watermark, or `Unwritten` when nothing of it was written. The answer then comes
  through `on_exec` as `ResyncBegin`, its rows and `ResyncEnd`, or as `ResyncFailed`. It does
  nothing by default, so existing handlers still build, but a handler that wraps another must
  forward it (see fbc-live).
- **An on-demand resync's rate charge and deadline** (FBC-rqz0, PR #333, decision 0171). Its
  reads are charged together as Normal traffic, whatever the codec's label, so they stop at the
  safety reserve. When the buckets refuse them the epoch goes on, the handler is told
  `Unwritten`, and `ExecOrders::resync` is refused `RateBudget` until the buckets would admit
  those reads, or for the rest of the session where they never could.
  `ExecSessionConfig::resync_deadline` now bounds each on-demand resync too: one unanswered at
  the deadline ends its epoch as a drop, counted in `on_demand_timeouts`, so keep the venue's
  HTTP read timeout below it and a hanging read fails first. `resync_timeouts` still counts the
  epoch's own resync alone.
- **New trait methods with defaults: `Decide::submitted(LadderSubmission)` and
  `Decide::withdrawn(LadderWithdrawal)`** (FBC-tpyv, PR #328, decision 0167). The shard host
  hands the consumer each ladder command right after submitting it and before any member runs
  again: `orders()`, `account()`, `rpc()` and `command()`. That is before the session encodes,
  reports or journals anything of it, so a consumer can key the command by account and request
  id, for fbc-live's `Link::host_submitted` or for an order-entry replay. Keep it short, since
  the command's own write waits for it; a command submitted from it is a direct submission,
  taken behind the ladder command on the same session. A command the host submitted and took
  back, because its session or the run ended, or the session's drain began, before it was
  encoded, arrives at `withdrawn` with the same `account()` and `rpc()` and the command, an
  authorization unspent, read by `command()` or taken out by `into_command()`. By default
  `submitted` does nothing and `withdrawn` passes the command to `Decide::unsubmitted` with no
  id, as in v0.0.8, so existing implementors and closures still build. A closure keeps both
  defaults, so a consumer that needs the calls, as one with fbc-live's `Link` does, implements
  `Decide` on a type of its own. Implement both or neither, or what `submitted` recorded waits
  for an answer that never comes. A command never submitted still goes to `unsubmitted` alone,
  and `ShardHost::unsubmitted` counts both kinds.
- **`ExecReplay`** (FBC-rqz0, PR #333, decision 0171; FBC-s3p2, PR #332, decision 0169).
  Decoder replay tells an on-demand resync from the epoch's own by its place in the journal and
  hands the handler `on_resync`, `Asked` or `Unwritten`, where the live session told it; across
  a `Degraded` gap, or where a stop overtook the ask, it may differ. A drain needs nothing of
  its own: what it took is journaled before each epoch's close, and `drain_then_stop` on the
  replay's control does nothing. Exact replay counts as unwritten the reads of an on-demand
  resync the buckets refused, and what a codec asked for that a drain left unexecuted, so read
  `ExactReport`'s unwritten count beside the session's counters. Replay a journal holding an
  on-demand resync with this release.
- **A session's run dropped once polled ends its orders at once** (FBC-aaeu, PR #340, decision
  0172). This changes `ExecSession::run` driven off the shard host: in v0.0.8 the session's
  orders stayed open until its next `run` or `set_journal` ended the epoch the dropped run had
  left open, or the session dropped. Now, as the run's future is dropped after its first poll,
  what waited is dropped unreported with its authorizations released, `submit`, `submit_control`
  and `resync` are refused `Ended`, and `may_place` and `may_place_on` read false. The epoch
  left open is still ended when it was. A future dropped before its first poll started no run
  and ends nothing. A shard host's dropped run already ended its sessions' orders at once, and
  still hands back what its ladder had left.
- **New: `ExecOrders::ended() -> bool`** (FBC-aaeu, PR #340, decision 0172), true from the
  session's end on: its run returned or was dropped once polled, the session was dropped, or its
  drain began.

#### fbc-live

- **A handler that wraps `LinkHandler` or calls the link itself** (FBC-rqz0, PR #333, decision
  0171): the session handler has a sixth entry point, `ExecHandler::on_resync`. `LinkHandler`
  hands it to the link and then calls the wake, but a consumer's own handler must forward it
  to `Link::on_resync`. Its default does nothing, so leaving it out still compiles, and every
  on-demand snapshot is then noted as a problem and not applied.
- **Which snapshots the link applies** (FBC-rqz0, PR #333, decision 0171): the first after the
  order connection's authentication through `Registry::resync`, as before; a later one on the
  same epoch through `Registry::resync_on_demand`, at the ask's own time, only when it answers
  the on-demand resync the link holds. Any other is a `Note::Problem` and changes nothing.
- **`positions::resync_disagreements`** (FBC-rqz0, PR #333, decision 0171) leaves out a position
  mismatch (`PositionCheck::Desync`) found by an on-demand resync, since a fill may be in
  flight mid-epoch; an epoch's own resync, stale or unsettled checks and unsettled fills are
  listed as before. Judge an on-demand mismatch with a `PositionWatch` fed by the new
  `positions::resync_reading(&ResyncReport, inst, landed, registry, fills) -> Reading`,
  reading again with a later on-demand resync. `resync_reading` turns an applied resync's
  check of a market into the `Reading` the watch judges, so a resync can stand in for a
  separate positions read; a check that compared nothing gives an unread reading that says
  why.
- **The resync bound given to `Link::retain_ended`** (FBC-rqz0, PR #333, decision 0171;
  FBC-s3p2, PR #332, decision 0169): size `RetentionConfig`'s resync bound for on-demand resyncs
  too. A bound that already covers the session's `ResyncDeadline` covers one answered in an open
  epoch; where a consumer ends the session with `drain_then_stop`, it must also cover the
  drain's bound, since the drain can hand on a late answer.
- **New: `Link::resync(&ExecOrders)`, `Link::on_resync` and `Link::on_demand() ->
  Option<OnDemand>`** (FBC-rqz0, PR #333, decision 0171). The first asks an on-demand resync
  through the session, the second takes the session's report of one, and the third gives the
  latest one's state: `Requested`, `Asked { at }`, `Answered { at, landed }`, `Failed { at }`,
  `Unwritten` or `Lapsed`, `at` being the ask's time and `landed` the receive time of its
  `ResyncEnd`, which `positions::resync_reading` takes. The link starts none itself, so a
  `LadderPass` that says a resync is wanted can be answered with one. No `Note` variant is
  added: an applied one is a `Note::Resynced` whose report has `on_demand` set. Of the venues
  here only Paradex serves one.
- **New: `Link::host_submitted(&LadderSubmission) -> Result<bool, String>` and
  `Link::host_withdrew(LadderWithdrawal) -> Option<LadderWithdrawal>`** (FBC-0vjl, PR #329,
  decision 0167). On a shard host call the first from `Decide::submitted` and the second from
  `Decide::withdrawn`, both or neither. The link then records a ladder command as `Link::submit`
  records its own (outcomes routed as ours, send time, placement nonce, `live_on`, a cancel's
  coverage, `is_cancel_on`, `sent_counts`) and undoes that record if the host takes the command
  back. `Ok(false)` means nothing was recorded, the command being a control command or another
  account's. An `Err` is a cancel or amend by a venue id alone that the registry does not map,
  which no command an fbc-oms registry built is; the host has already submitted it, so do not
  send it again. `host_withdrew` is `#[must_use]`: it hands back whole what is not the link's,
  for the consumer to pass on.
- **New: `Link::markets_filled()` and `Link::take_markets_filled()`** (FBC-l0y7, PR #334,
  decision 0168) name the markets a fill has moved since the last take, each once and in the
  order first moved: fills the registry counts (the venue's own included), order updates that
  report one first, and an Unknown-ladder answer that does. Resync rows, flagged, duplicate and
  refused fills name none. Run `ExecutionPlanner::on_fill` on each that the same turn does not
  plan, and submit the cancels it returns. On each one in Exit run the Exit path too (below),
  after the `on_fill` or the pass, or at the next turn where `on_fill` ran in a handler's wake:
  the next take no longer names it.
- **Acknowledgement times** (FBC-a4wm, PR #335, decision 0156): the link applies each order
  event at its envelope's receive time, so the planner measures a crossing IOC's risk-reject
  window from the acknowledgement's arrival. A consumer that uses the link changes nothing.
- **New: the Exit path, `fbc_live::exit`** (FBC-aaeu, PR #340, decision 0172). The planner
  cancels only the orders it holds, so one the consumer placed itself, one an earlier run left
  or an orphan could keep its side past the position and stall a Flatten or Wind-down. The path
  ends each order of ours on a market in Exit that the planner given does not hold and Exit's
  admission refuses as it rests, and leaves one it admits. Off the shard host,
  `exit::cancel_unheld` submits each cancel through the link and lists them in
  `ExitRound::sent`. On it, `exit::build_unheld` submits nothing: it returns the cancels
  authorized in `ExitBuild::auths`, for the consumer to push on its `Ladder`. Both take the
  link, the `ExecOrders` of the session that carries the account's orders, an
  `Option<&ExecutionPlanner>` and an `ExitCall { acct, inst, hold, now, skip }`. Neither builds
  a cancel-all.
- **What `ExitCall` takes** (FBC-aaeu, PR #340, decision 0172). `now` is the monotonic half of
  `Link::now()`. `hold` is the consumer's `sweep::RateHold`, in which it records each refusal
  for its rate it reads; it delays only a resend, never an order's first cancel. `skip` names
  the orders of the turn's other cancels that still wait on the shard host's ladder, which the
  link does not hold yet, or every order of ours on the market where an instrument cancel-all is
  among them. The cancels of the planner given, and those sent through `Link::submit`, the
  sweep's included, need no entry.
- **The consumer runs the Exit path itself** (FBC-aaeu, PR #340, decision 0172); nothing calls
  it. Run it once per market in a turn of your own (`Decide::decide` on a shard host), never
  inside a session handler's call or the wake, on each market in Exit: at Flatten or Wind-down,
  with each planner pass, after each `on_fill` and after each resync applied, or, where the
  session did not place yet, at the first turn after it does. Give it the planner that plans
  that market for that account (`None` where none does), or it cancels that planner's orders
  too. It cancels any order of your own that Exit refuses, whatever you meant by it, so mark
  your own exits (`reduce_only` where the venue has the flag, classified `reducing` where it has
  none) and keep each side, the planner's orders included, within the position.
- **The order within a turn** (FBC-aaeu, PR #340, decisions 0168 and 0172). For a market in
  Exit: the sweep, if one runs; the cancels `Registry::cancels_due` names, if you send them, and
  those of `Registry::cancel_orphans`; the planner's `plan`, or its `on_fill` where the turn
  does not plan the market; and the Exit path last. Off the shard host, submit each step's
  commands through `Link::submit` before the path runs. On it, build in that order but push the
  path's cancels on the `Ladder` ahead of the pass's places, and hand every ladder command to
  `Link::host_submitted`: a cancel the link never recorded is not seen in flight, so a later
  turn builds it again.
- **Read what each call returns** (FBC-aaeu, PR #340, decision 0172), since the path keeps no
  state and waits on nothing. `refused` names each order to end, with why (`ExitJudged { cid,
  refusal }`), and `in_flight`, `skipped`, `unsent`, `unnamed` and `held` those this call left
  out. While the session does not place, `placed` is false and nothing is built, with no bound
  of the library's, so raise an alarm when that lasts and `refused` names orders: the sweep,
  your own cancels and the kill switch's do not wait for it. `failed` is the first cancel not
  authorized or not submitted; nothing after it was, and the next call builds them again.
  `held_until` is when a resend may go: a shard host runs `decide` only after an input, so arm a
  timer for it. An order whose cancel is never answered stays in `in_flight` until it ends, so
  keep running `Link::ladder` on your timer. A position that becomes unknown after its seed
  makes Exit refuse every order, flagged exits included, and nothing seeds it again before a
  restart, so raise an alarm on `ExitRefusal::PositionUnknown`.
- **New: `Link::cancel_in_flight(ClientOrderId, MonoNs) -> bool`** (FBC-aaeu, PR #340, decision
  0172): whether a cancel of ours the link recorded may still end an order. Alone it does not
  say that an order may be cancelled again: it reads false for a cancel last answered `Unknown`,
  or reported sent longer ago than the link's intent timeout, while the registry may still hold
  it as `Intent::PendingCancel`, which the Exit path reads too.
- **`link::Coverage` is no longer `Send`, `Sync`, `UnwindSafe` or `RefUnwindSafe`** (FBC-aaeu,
  PR #340, decision 0172), as `Link` already was not: for `cancel_in_flight` it keeps the
  session each cancel went through. A consumer with a `Coverage` of its own can no longer move
  it to another thread; its methods are unchanged.

#### fbc-sim

- **`SimConfig::exec` needs `OrderCaps::resync_on_demand`** (FBC-rqz0, PR #333, decision 0171)
  where it is written out by hand; one taken from a venue's `caps()` carries it. SimVenue
  declares what the consumer gives it: `Native` to ask a SimVenue session for an on-demand
  resync, which its codec now serves, or `Unsupported` to have the session refuse it.
- **`SimCodec::resync`** (FBC-rqz0, PR #333, decision 0171): a call while another is unanswered
  now writes a new request and replaces the earlier one, whose answer is dropped whether it
  comes before or after the later one's. In v0.0.8 the second call asked nothing.

#### fbc-conformance (venue adapter authors)

- **An adapter's `OrderCaps` needs `resync_on_demand`** (FBC-rqz0, PR #333, decision 0171).
  Declare `Native` only where the codec meets `ExecCodec::resync`'s contract for a call after
  the epoch's first `ResyncEnd`, and `Unsupported` otherwise. The named suite does not check a
  `Native` declaration yet (FBC-k2xi, not in this release); no check, `Setup` field or stub
  item changed.
- **The conformance toy serves an on-demand resync** (FBC-rqz0, PR #333, decision 0171). It
  declares `Native`, so a test that runs a session on it can ask one mid-epoch. On its frame
  variant the answer to a resync an on-demand one replaced is skipped, where v0.0.8 refused it
  as a decode error. On `ToyExec::rest_resync` an on-demand read that fails or comes back with
  another status pushes `ExecEvent::ResyncFailed` and is not retried, and one that does not
  decode is a decode error with nothing pushed; the connection's first resync is still retried
  as before.

#### fbc-venue-paradex

- **No public item changed.** Paradex declares `resync_on_demand: Native` (FBC-rqz0, PR #333,
  decision 0171), so `ExecOrders::resync` is served mid-epoch: one `GET /orders` and one
  `GET /positions` with the session's own token, with no second login, their answers pushed
  whole as one resync. A later request replaces an on-demand resync still unanswered, whose
  answers are then ignored. An on-demand resync never views the account's open orders, so the
  kill switch's cancel everything stays explicit, by venue id, as in v0.0.8.
- **A failed on-demand read** (FBC-rqz0, PR #333, decision 0171), one that fails, times out or
  comes back with an error status, pushes `ExecEvent::ResyncFailed` once, asks no reconnect and
  keeps the token and the connection; the other read's answer is then ignored. One that does
  not decode still asks for the connection again, and a failed read of the epoch's own resync
  still ends the epoch, both as in v0.0.8. Keep `paradex.rest.timeout` below the session's
  `ResyncDeadline`, so a hanging on-demand read ends as `ResyncFailed` instead of ending the
  epoch at the deadline.
- **Exit orders carry the reduce-only flag** (FBC-zsfz, PR #331, decision 0170). Paradex's caps
  already declared the flag, and fbc-oms now reads that fact from the lease names a market was
  armed under: set `reduce_only` on every `DesiredQuote`, and every order of your own, built for
  Exit on Paradex, or it is refused `ExitRefusal::Unflagged`, and the planner cancels one it
  holds (see fbc-oms). A `CrossingIntent` has no such field: the planner sets the flag on its
  order, as in v0.0.8. Paradex's caps take post-only with the flag but not RPI with it, so the
  planner sends an RPI quote that carries the flag to the public book, post-only, and reports
  `Downgrade::RpiReduceOnly`, also as in v0.0.8.

#### fbc-venue-qfex

- **Required: `probe::Unprobed::history: Option<HistoryKeys>`** (FBC-dyo3, PR #339, decision
  0174), so a literal or an exhaustive pattern of the struct `probe::unprobed` returns needs
  the field. `probe::unprobed` now also refuses one history key without the other, a value
  that is not a positive whole `<n>ms` or `<n>s`, and a reread longer than the wait. A
  consumer that only hands the factory to a session meets neither.
- **New optional keys, refused under every mode: `qfex.exec.history_reread` and
  `qfex.exec.history_wait`** (FBC-dyo3, PR #339, decision 0174), listed by
  `Qfex::config_schema()`. Leave both out of a consumer's configuration: under every value of
  `qfex.exec.mode`, `production_supervised` included, either one is a configuration error
  naming the key and never its value, so `caps`, `discover` and `plan_md` fail too. With no
  mode the factory accepts them unread, and its market-data-only answer is unchanged.
- **No on-demand resync** (FBC-rqz0, PR #333, decision 0171): QFEX declares
  `resync_on_demand: Unsupported` in every order-entry mode, so `ExecOrders::resync` is
  refused `ResyncRefusal::Unsupported` before any codec call, with nothing written. Under
  `production_supervised`, decision 0166's run rule (c) therefore still stands in for an
  on-demand read. FBC-yf1w, not in this release, would serve one under a record of its own.
- **`production_supervised` is otherwise unchanged**: the caps are v0.0.8's but for
  `resync_on_demand`, the codec writes and decodes as it did, and the required keys are the
  same; the only new refusal is of the two history keys.
- **Crossing on QFEX** (FBC-a4wm, PR #335; FBC-xf9y, PR #336; decision 0156). QFEX's caps still
  declare no reduce-only flag, and fbc-oms's planner now plans a `CrossingIntent` there: one
  limit IOC at the intent's cap without the flag, its remainder cancelled by venue id once a
  fill is reported on it or the 1.5 s risk window has passed since its acknowledgement (see
  fbc-oms). No codec change was needed. One path still holds the next attempt: an
  `IOC_PARTIALLY_FILLED` that states a remainder leaves the order open, and the cancel's
  `NO_SUCH_ORDER` ends nothing (FBC-bd9y, not in this release). In v0.0.8 the planner refused
  every crossing intent on QFEX, and decision 0166 item 10's rule (d) cites that refusal. The
  planner no longer backs the rule, and no record in this release lifts it (0168 leaves it
  standing): under `production_supervised` the rule admits in Exit only post-only orders on the
  reducing side, after its wait. The library does not enforce that, so the consumer sets no
  crossing intent for a market in Exit there. Read item 10's other run rules before a
  supervised session crosses outside Exit.
- **The Exit path under `production_supervised`** (FBC-aaeu, PR #340, decision 0172). Decision
  0166 item 10's run rules stand, and the consumer enforces them. Rule (b) sends every command
  through `Link::submit`, never the shard host's ladder, so run `exit::cancel_unheld` there, not
  `exit::build_unheld`. Rule (d) first cancels every order of ours from before Exit and sees it
  end; the path leaves one Exit admits, so it does not meet that phase alone.
- **The probe's modes hold an order `FILLED` before its `fill_response`** (FBC-tfxk, PR #337,
  decision 0173). Under `preprod_probe` and `production_probe` the codec now keeps an ended
  order while the fills it heard live fall short of the filled part a `FILLED` or
  `IOC_PARTIALLY_FILLED` stated. If the connection drops between that status and the
  `fill_response`, the next finished resync reads trades from no later than the order's send
  time and replays its fill, with no venue time, so fbc-oms's ledger refuses and counts it. In
  v0.0.8 the codec forgot the order at its end, so that resync might read no trades at all, or
  start after the fill, and a row it did read for the fill was only counted
  (`unplaced_trades`). `QfexExecCounts::orders_owing` now counts under the probe's modes too;
  `production_supervised` already held such orders (0164).
- **The codec with no mode, with both history keys** (FBC-dyo3, PR #339, decision 0174), which
  the factory never builds and only this crate's tests run, ends an order of ours that the
  venue cancelled while the connection was down. At its epoch's own `ResyncEnd` it watches each
  order it holds that has a venue id, that it has not seen end and that the resync did not list
  open, and then reads `GET /user/historic-orders` on its own timer, as Normal traffic, until
  each has ended or `history_wait` has passed since that order's first read. An order that
  exactly one row names, as `CANCELLED`, has its trades read again and, once that read
  succeeds, is ended by one `Canceled(CancelReason::Venue)` update carrying its filled part;
  one named under another status or by several rows, or whose trades read fails, stays watched.
  Nothing is cancelled or placed and no fill is pushed. Without the keys that codec acts as in
  v0.0.8, where such an order stayed counted as resting.
- **New exports** (FBC-dyo3, PR #339, decision 0174): in `probe`, `KEY_HISTORY_REREAD`,
  `KEY_HISTORY_WAIT`, `HISTORY_REREAD_FIELD`, `HISTORY_WAIT_FIELD` and `HistoryKeys`
  (`reread()` and `wait()`, no `Default`); on `exec::QfexExec`, `history_keys()` and
  `watched()`, how many orders the history read watches; and on `QfexExecCounts`,
  `history_reads`, `history_failed`, `history_full`, `history_unasked`,
  `history_other_status`, `history_repeated`, `history_trades_failed`, `history_ended` and
  `history_expired`, all zero unless the codec with no mode runs with both keys.

#### fbc-journal, fbc-book, fbc-venue-hibachi and fbc-venue-binance-usdm

- **No source changed since v0.0.8.** fbc-journal's format version stays 10 and its reader
  still reads 2 to 10, so a tool that only reads journals need not move its pin: on-demand
  resyncs, drains and the shard host's hand-over add no record kind or field (decisions 0167,
  0169 and 0171). Hibachi and Binance USD-M stay market data only (`exec: None`), so neither
  has a `resync_on_demand` to declare.

#### fbc-examples (owner-run samples, never run by CI against a venue)

- `testnet_trade` and `mainnet_smoke` drain after Stop (FBC-s3p2, PR #332, decision 0169):
  after `STEP stop` they end the session with `ExecControl::drain_then_stop` and run the
  checks `DONE` reports only then, so a fill or an answer already received when Stop ended is
  counted. A new `DRAIN` line says how many frames and HTTP answers were handed on; a drain
  cut at its bound, or a session that did not end in time, is a `NOTE` and fails the run.
  `drive_then_drain` in `src/testnet.rs` shows the wiring; the other samples still stop at
  once.

### By crate

Each ticket is listed under the crate it mainly changed. A decision in parentheses is one the
ticket works under but did not add.

| Crate | Ticket | PR | What | Decision |
| --- | --- | --- | --- | --- |
| fbc-core + fbc-runtime + fbc-oms + fbc-live | FBC-rqz0 | #333 | The consumer asks its order-entry session for a resync mid-epoch; Paradex serves it | 0171 |
| fbc-oms | FBC-mfcm | #330 | In Exit the planner cancels each order it holds that Exit would refuse as it rests | 0168 |
| fbc-oms | FBC-zsfz | #331 | On a venue with a reduce-only flag, every Exit place, batch item and amend carries it | 0170 |
| fbc-live + fbc-oms + fbc-runtime | FBC-aaeu | #340 | The Exit path, which the consumer calls, cancels each order of ours the planner does not hold that Exit would refuse as it rests | 0172 |
| fbc-oms + fbc-live | FBC-a4wm | #335 | With no reduce-only flag, a crossing intent is one capped IOC, its remainder cancelled | (0156) |
| fbc-runtime | FBC-tpyv | #328 | The shard host hands over each ladder command's account and request id | 0167 |
| fbc-runtime + fbc-examples | FBC-s3p2 | #332 | An order-entry session drains then stops at the consumer's call | 0169 |
| fbc-live | FBC-0vjl | #329 | The link records a shard host's ladder command under the host's request id | (0167) |
| fbc-live | FBC-l0y7 | #334 | The link names the markets a fill moved | (0168) |
| fbc-venue-qfex | FBC-xf9y | #336 | The crossing IOC proved end to end on the codec with no mode (test only) | (0156) |
| fbc-venue-qfex | FBC-tfxk | #337 | Under either probe mode, an order `FILLED` before its fill is held owing | 0173 |
| fbc-venue-qfex | FBC-dyo3 | #339 | With no mode and both history keys, an order history lists `CANCELLED` is ended | 0174 |
| fbc-examples | FBC-ydat | #338 | The QFEX probe's timing-dependent tests ordered by events (test only) | |

### Every ticket, in landing order (scripts/release-notes.sh)

The generated list: each ticket's first commit, date and title.

- **FBC-tpyv** fbc-runtime: the shard host hands back each ladder command's request id with the command, so a consumer can key it for order-entry replay (0138 item 4) — 2026-12-07 · 21447aa2 (shard host hands back each ladder command's account and request id when submitted (0167))
- **FBC-0vjl** fbc-live: a Link method records a shard-host ladder command with the request id FBC-tpyv hands back, as Link::submit records its own — 2026-12-07 · bf780c85 (fbc-live's Link records a shard-host ladder command under the host's request id (0167))
- **FBC-mfcm** Planner in Exit: a reducing-side order resting from before Exit that is unmarked or larger than the position is left as it is — 2026-12-07 · 2c80fc49 (in Exit the planner cancels each order it holds that Exit would refuse as it rests (0168))
- **FBC-zsfz** fbc-oms: in Exit, on a venue that declares reduce-only, every exit place, batch item and amend carries the venue's reduce-only flag, so a fill racing the order in flight cannot take the position across zero — 2026-12-07 · 9fd08643 (on a reduce-only venue, every Exit place, batch item and amend must carry the flag (0170))
- **FBC-s3p2** fbc-runtime: an order-entry consumer cannot stop a session only after the frames it already received are decoded — 2026-12-07 · 42ecf550 (an order-entry session drains then stops at the consumer's call (record 0169))
- **FBC-rqz0** Decision and fbc-runtime: an on-demand resync through the order-entry session, compared by fbc-oms at its watermark, so a consumer reads positions with no login of its own — 2026-12-08 · 78ce4b06 (the consumer asks its order-entry session for an on-demand resync mid-epoch (record 0171))
- **FBC-l0y7** fbc-live: say which market a fill moved, so the consumer runs ExecutionPlanner::on_fill on that market in Exit — 2026-12-08 · 0bf0c772 (fbc-live's Link names the markets a fill moved, so the consumer runs on_fill there)
- **FBC-a4wm** fbc-oms: on a venue with no reduce-only flag, a crossing intent is one capped IOC without it, sized against every order on its side, its remainder cancelled — 2026-12-08 · ec6d69d1 (with no reduce-only flag, fbc-oms crosses by one capped IOC, remainder cancelled (0156))
- **FBC-xf9y** fbc-venue-qfex: the no-probe codec encodes 0156's crossing IOC without reduce_only and cancels its remainder by venue id — 2026-12-09 · 02ff07f4 (prove the no-probe QFEX codec's crossing IOC end to end against the stub (0156))
- **FBC-tfxk** QFEX probe codec: a fill whose order's final order_response arrives first is lost if the connection drops between them (0147 item 3's limit) — 2026-12-09 · 67eb8ee8 (under either probe mode, QFEX's codec holds an order FILLED before its fill owing (0173))
- **FBC-ydat** QFEX model orders every timing-dependent probe test by the conformance stub's barrier or recorded close, never by a timer or a wider margin — 2026-12-09 · 2b96149a (order the QFEX probe's timing-dependent tests by a barrier or a recorded close)
- **FBC-dyo3** QFEX resync ends the orders the account-wide arm cancelled while the connection was down, through GET /user/historic-orders (a record amending 0132 item 5) — 2026-12-09 · ba00db9d (with no QFEX mode and both history keys, end an order history lists CANCELLED (0174))
- **FBC-aaeu** Exit: end the orders of ours the planner does not hold that Exit refuses as they rest (a resync's, the consumer's own) — 2026-12-10 · ba4df75b (in Exit, fbc-live cancels orders of ours the planner lacks that Exit refuses (0172))

### Archived tickets: the text of each ticket, from Beads

Each ticket's text as Beads holds it.

#### FBC-tpyv fbc-runtime: the shard host hands back each ladder command's request id with the command, so a consumer can key it for order-entry replay (0138 item 4) — 2026-12-07 · 21447aa2

Decision 0138 item 4 says a consumer that wants self-contained order-entry journals writes each command it submits as one of 0101's consumer records, keyed by account and the request id ExecOrders::submit or submit_control returned, and supplies them to ExecReplay::set_commands on replay. That covers commands the consumer submits itself. A command a decide pass pushes onto the shard host's Ladder (0100) is submitted by the host, which keeps the returned RpcId: Ladder::push and Decide return none, and the consumer hears the id only in ExecHandler::on_submitted, after the encode, in a SubmitHandle that names no command. So a consumer that decides through the ladder cannot key those commands, and a replay of its journal counts their contexts unsupplied (0138 item 2).

Scope in crates/fbc-runtime: give the consumer each ladder command's account and request id together with the command it pushed, before or at its submission, without changing what the host submits or when (0100's order: one at a time, each once every order-entry session holds nothing, re-checked at encode). The shape (a return from the host's submission, a Decide callback, or a handle on the pushed entry) is the implementer's; a change to Decide's or Ladder's contract is recorded in a decision record augmenting 0100 and 0138. Update 0138's limit only by a new record, never in place. Error paths tested so coverage stays at or above coverage-floor.txt (0.2 points of slack).

Serves BT-202. Decisions: 0057, 0100, 0101, 0138.

**Done when:** Done when a shard-host test whose decide pass pushes places, an amend and a cancel onto the ladder learns, for each command it pushed, its account and request id with the command, journals them as 0101 annotations, and an ExecReplay of that journal supplied from those annotations alone counts no command unsupplied and hands the handler exactly what the live handler heard; a ladder command never submitted (Decide::unsubmitted) is given no request id.

#### FBC-0vjl fbc-live: a Link method records a shard-host ladder command with the request id FBC-tpyv hands back, as Link::submit records its own — 2026-12-07 · bf780c85

Record 0155's Consequences: the link knows only what goes through Link::submit. A command the
shard host submits from a decide pass's ladder (0100) is to the link the session's own: it gets
no send time, a place of it not sent or refused stays PendingNew, and its places are not among
the link's live orders. So until this lands, a consumer using the link submits through
Link::submit only, outside the ladder, and a protective cancel can wait behind a whole decide
pass, giving up 0002's one-signature bound. This ticket adds a Link method that takes a ladder
command and the request id FBC-tpyv hands back at the host's submission, before the session
reports it sent (0100 item 3), and records it as Link::submit records a command it sends.
Decisions: 0002, 0057, 0100, 0155.

**Done when:** A test in crates/fbc-live/tests/ submits a place and a cancel through the shard host's ladder,
hands their request ids to the link's new method, and shows their outcomes routed, the place's
send time recorded and the place among live_on's orders, as for Link::submit; a protective
cancel a handler submits during the pass waits for at most one command in progress (0002);
scripts/check.sh passes.

#### FBC-mfcm Planner in Exit: a reducing-side order resting from before Exit that is unmarked or larger than the position is left as it is — 2026-12-07 · 2c80fc49

Found while fixing RA103-2 on PR #103 (FBC-0j3). In a market in Exit, the ExecutionPlanner now cancels every order it holds on a side that does not reduce the position (decision 0065 rule 8). An order it placed on the reducing side before Exit (an ordinary quote from Quoting) is planned as in any state: when the desired quote is unchanged it is left resting even if it is not marked reduce-only or reducing, or if its remaining quantity plus the side's other exposure exceeds the position, so a fill could cross zero. Exit's admission (0063) only judges new places and amends. Since FBC-01w (0106) the record keeps the reducing classification (OrderRecord::reduces() holds counted_reducing), so 'marked' can be read back from the record, but nothing cancels on it yet.

The same gap opens inside Exit: a fill on no order of that side (a venue-initiated fill under 0120, or an own fill of an order the registry does not track, FillRouted::OursUntracked) can shrink the position under a marked order, leaving it larger than the position. And it blocks the crossing intent: a 0110 cross next to a pre-Exit ordinary order on that side is refused CrossesZero at every pass, because the planner's crossing_room counts only reducers while Exit's admission counts every order's exposure on the side.

Decide whether the planner cancels (or amends to a marked, in-size order) such orders on entering Exit and when a position move inside Exit leaves one oversized.

**Done when:** Done when planner tests in crates/fbc-oms/tests/ (planner.rs, and crossing.rs for the crossing intent) show that, in Exit:
- an order the planner placed on the reducing side before Exit that is unmarked, or whose side exposure would let the position cross zero, is cancelled (or brought within Exit's admission) in the first pass;
- a marked order that a position move inside Exit left oversized (a 0120 venue-initiated fill, or an own fill of an order the registry does not track) is cancelled or brought within Exit's admission, at the next pass and when the fill lands;
- a 0110 crossing intent next to a pre-Exit ordinary order on that side is no longer refused CrossesZero once that order is dealt with;
and a decision record states the rule.

#### FBC-zsfz fbc-oms: in Exit, on a venue that declares reduce-only, every exit place, batch item and amend carries the venue's reduce-only flag, so a fill racing the order in flight cannot take the position across zero — 2026-12-07 · 9fd08643

Codex P1 on PR #106 (FBC-pfds) at 87618ff, https://github.com/FueledByChai/fueledbychai-rs/pull/106#discussion_r4209703265: Authorization::check_at_submit (decision 0066) refuses an Exit command once a fill the process applied moved the position, but a fill can still land after the check (crates/fbc-runtime/src/exec_session.rs:1486-1497 on main aa819b77 checks, then encodes synchronously and writes), and, larger, the venue can execute a fill while the command is in flight to the matching engine, which no client-side check can see. On a venue whose OrderCaps::reduce_only is true, only the venue's reduce-only flag closes that window. Decision 0063 admits an exit marked by NewOrder::reducing alone (the 'venue flag alone' alternative was not taken), so an Exit order sent without the flag can still cross zero in that window. Proposal: in Exit, on a venue declaring reduce_only, refuse (ExitRefusal) a place, batch item or amend whose placement lacks the venue flag; venues without the flag keep 0063's classification and the 0066 check. Needs a decision record superseding part of 0063; owner may prefer to keep 0063.

**Done when:** Done when a test in crates/fbc-oms/tests/ shows, on a market in Exit whose venue declares reduce_only, a place, a batch item and an amend without the venue's reduce-only flag refused with an ExitRefusal and the same with the flag built, while on a venue without the flag the reducing classification still admits them, and a decision record states the rule, including what becomes of 0106's emulated reduce-only orders in Exit on such a venue and how the registry learns the venue's flag (both put to the owner on 2026-11-17).

#### FBC-s3p2 fbc-runtime: an order-entry consumer cannot stop a session only after the frames it already received are decoded — 2026-12-07 · 42ecf550

Codex r4217056359 and r4217056350 on PR #114 (FBC-x69b, head 06a8c5d). The
ticket had two parts. Part 1, a consumer that could not see a decode error
while the session ran, landed in d75f66f6 (FBC-elg7): ExecHandler gained
on_decode_error, and testnet_trade refuses the place on a decode error. This
ticket is now part 2.

Dropping ExecControl stops the session without decoding frames already waiting
on the socket. On a control drop the epoch ends through take_stopped
(crates/fbc-runtime/src/exec_session.rs), which hands no waiting frame to the
codec, and Legs::stop (exec_session/legs.rs) does the same for each leg, as
0053's "a stop ends the epoch at once" chose. So a consumer's final audit
cannot cover a fill or position frame that arrived just before the stop, and
testnet_trade's DONE ok can miss such a frame.

Wanted: a drain-then-stop beside the drop (which stays the immediate stop),
decoding and handing on every frame and HTTP result already received on every
connection, then stopping; the drained inputs journaled before the epoch's
end, in journal order (0006), so decoder replay (0138) feeds them to its codec.
Options for the barrier: a drain of what is already received; that plus a
round trip per connection; or a final REST position read by the consumer,
which cannot meet the done line. Decisions: 0006, 0053, 0138.

**Done when:** Done when a drain-then-stop decodes and hands on every frame and HTTP result
already received, on the order connection and every leg (the paths that end
through take_stopped and Legs::stop today), proven by a deterministic
fbc-runtime test, then testnet_trade audits after it.

#### FBC-rqz0 Decision and fbc-runtime: an on-demand resync through the order-entry session, compared by fbc-oms at its watermark, so a consumer reads positions with no login of its own — 2026-12-08 · 78ce4b06

The owner's choice of 2026-11-23 on FBC-bddu, recorded in record 0155 point 7: fbc-live holds the
positions comparison and its re-read rule, and the read itself stays the consumer's, so the 24/7
consumer would need an authenticated REST reader of its own (the samples' src/auth_rest.rs does
this with a second login). This ticket adds a venue-generic read instead: a resync the consumer
asks of the session on demand, sent on the session's own login, journaled, its answer compared by
fbc-oms at its watermark (0055). A resync in the middle of an epoch touches 0058's gate (places
held until the epoch's resync ends), so it needs a decision record of its own, which the owner
approves. Decisions: 0055, 0058, 0094, 0155.

**Done when:** A decision record states how an on-demand resync meets 0058's gate; tests in
crates/fbc-runtime/tests/ on the conformance toy show a resync asked mid-epoch sent on the
session's login, journaled and replayed, and its answer compared by fbc-oms at its watermark with
no place refused that 0058 would not refuse; fbc-live's positions comparison can take it as its
reading; scripts/check.sh passes.

#### FBC-l0y7 fbc-live: say which market a fill moved, so the consumer runs ExecutionPlanner::on_fill on that market in Exit — 2026-12-08 · 0bf0c772

FBC-mfcm (its record, 0168, not yet landed) makes ExecutionPlanner::on_fill cancel, in Exit,
each order the planner holds that Exit's admission refuses as it rests once a fill moved the
position, and makes running on_fill the consumer's duty for the market a fill moved. fbc-live's
Note::Fill names no market, so a consumer acting only on the link's notes must run on_fill on
every market of the account in Exit after every fill, or leave an oversized order resting until
the next pass. This ticket makes the link say which market a fill moved: the note names its
instrument, or the Link hands the consumer the markets a fill moved. It covers an order's fill,
a venue-initiated fill (0120), and an order update that reports a fill before its fill event.
Decisions: 0012, 0063, 0120, 0155.

**Done when:** Done when a test in crates/fbc-live/tests/ shows an order's fill, a venue-initiated fill (0120)
and an order update reporting a fill before its fill event each handed to the consumer with the
market it moved, and a consumer acting only on what the link hands it runs ExecutionPlanner::
on_fill on that market alone and gets the cancel FBC-mfcm's record states for an order the fill
left past the position. AGENTS.md's Layout is updated.

#### FBC-a4wm fbc-oms: on a venue with no reduce-only flag, a crossing intent is one capped IOC without it, sized against every order on its side, its remainder cancelled — 2026-12-08 · ec6d69d1

The build record 0156 (FBC-224w) names first; discovered from FBC-224w. On a venue whose
OrderCaps::reduce_only is false (QFEX), the execution planner plans a crossing intent as one
price-capped limit order without the venue flag, classified reducing, never post-only, IOC where
the caps take it (else 0110's synthetic IOC), reported with a new Downgrade::NoReduceOnly (a public
API change), instead of refusing it ReduceOnlyUnsupported. Its size is at most the position's size
on the side it reduces less every other order of ours there at its OrderRecord::exposure, read as
Exposure::admit_exit reads it; an emulated order that would pass the position's size with it is
cancelled and the cross waits (AwaitsEmulatedCancel, judged on that measure). At most one live per
attempt. A venue IOC is cancelled at every pass until terminal once a fill is reported on it or,
on a two-phase venue, once the caps' risk-reject window has passed since its acknowledgement
arrived (a time fbc-oms records), never before either; a synthetic IOC at once. Flagged venues
keep 0110. Waits on FBC-224w's record and FBC-mfcm. Decisions: 0063, 0066, 0106, 0110, 0112, 0153.

**Done when:** crates/fbc-oms/tests/crossing.rs on QFEX-shaped caps (reduce_only false, two-phase), in Exit and
Quoting: the cross planned without the flag and reported NoReduceOnly; sized beside ordinary,
PendingNew, Unknown and emulated orders and unaccounted fills so the side never passes the
position; an emulated order cancelled and waited for; an ACK with no fill cancelled only once the
window has passed since it; a fill's remainder cancelled; refused at submit after a fill moved
the position, then planned again; at most one live; flagged venues unchanged; scripts/check.sh
passes.

#### FBC-xf9y fbc-venue-qfex: the no-probe codec encodes 0156's crossing IOC without reduce_only and cancels its remainder by venue id — 2026-12-09 · 02ff07f4

The second build record 0156 (FBC-224w) names. The QFEX order-entry codec for a configuration with
no probe mode (FBC-aecm) encodes the planner's crossing IOC of 0156 without reduce_only, and its
remainder's cancel by venue id, against the conformance stub. It waits on the fbc-oms build, on
FBC-aecm, and on FBC-jdj7 (an IOC_PARTIALLY_FILLED order ending, so a partial fill frees the next
attempt instead of leaving the IOC on the Unknown ladder). Decisions: 0110, 0132, 0151.

**Done when:** Tests in crates/venues/fbc-venue-qfex/tests/ against the conformance stub show the crossing IOC
encoded without reduce_only as an IOC at its cap, its remainder cancelled by venue id after a
reported partial fill, and a partial fill ending the IOC so the next attempt is planned;
scripts/check.sh passes.

#### FBC-tfxk QFEX probe codec: a fill whose order's final order_response arrives first is lost if the connection drops between them (0147 item 3's limit) — 2026-12-09 · 67eb8ee8

Found fixing Codex's P1 on PR #258 (FBC-jxau, 2026-11-13). The QFEX probe codec forgets an order it placed once a live order_response shows it ended on an epoch whose resync had already ended (decision 0147 item 3 keeps it only while a resync has not yet ended). If QFEX sends an order's final order_response (FILLED with nothing remaining) before that order's fill_response, and the connection drops between the two, the fill is never decoded live, and the next resync neither bounds its trades read by that order's send time nor matches its trade row as ours: the fill is lost. QFEX does not document the order of fill_response and the final order_response.

Once FBC-9sk2's place-stage captures show that order (FBC-jdj7 reads fill timing from them): if fill_response can follow the final order_response, keep an ended order until its fill quantity is accounted for (cum filled reached by fills decoded, or a resync bracket has read its trades), bounded so the set cannot grow during one long epoch; if captures show fill_response always comes first, record that and close this as covered.

**Done when:** Either crates/venues/fbc-venue-qfex/tests/probe_resync.rs shows an order whose FILLED order_response arrived with nothing remaining, its connection then dropping before its fill_response, has that fill replayed by the next resync with our side, with the kept set bounded; or a fixture from FBC-9sk2's captures shows fill_response precedes the final order_response and the codec's doc cites it. scripts/check.sh passes.

#### FBC-ydat QFEX model orders every timing-dependent probe test by the conformance stub's barrier or recorded close, never by a timer or a wider margin — 2026-12-09 · 2b96149a

Split from FBC-4ptk on 2026-11-19. FBC-4ptk now builds the conformance stub's ordering tools: Pusher::barrier, a responder's first answer held until another connection's close is recorded, and TCP_NODELAY on accepted sockets. This ticket uses them in the QFEX model.

Order every timing-dependent probe test by a barrier or a recorded close, never by a timer or a wider margin. The cases are the five kinds in FBC-4ptk's description, plus those its comments add:
1. MDS pushes the session must read before it acts (crossed_on_place, touch_moves, touch_moves_at_arm, touch_on_place).
2. The stub's record of a client's graceful close or drop (the after-close knobs, the reads after a drop, and the knobs keyed on dropped() or on a connection's end).
3. A frame after the last one the session waits on.
4. Timer windows while a close waits for room.
5. maker_fill, and compare_reads's two 150 ms waits.

Where a margin stands in for an ordering today, replace it: wait_past_a_drop (FBC-ou9g's 2500 ms for the reads after a drop) and the 1-or-2 count in a_position_frame_before_or_after_a_fill_leaves_the_flatten_to_the_registry. Do this only if the ordering makes the test exact.

Build it after FBC-4plj, which edits the same files (tests/qfex_preprod_probe/model.rs and place_stages.rs), so neither has to be restacked onto the other twice.

Where it lives: crates/fbc-examples/tests/qfex_preprod_probe/ (model.rs, place_stages.rs, crossing.rs, compare_reads.rs and their siblings). No agent runs anything against QFEX.

**Done when:** The QFEX model orders every case of FBC-4ptk's five kinds, and those its comments add, by a barrier or a recorded close. Each such test fails when the model pushes its frames, or the stub records the close, 50 ms late with the ordering off, and passes with it on. A test that cannot be ordered is rewritten so its outcome does not depend on the order, or removed with its reason. With FBC-qtjn's lease fix in place, the qfex_preprod_probe binary passes 20 runs of 20 with two binaries at once. scripts/check.sh passes, and the binary passes on CI.

#### FBC-dyo3 QFEX resync ends the orders the account-wide arm cancelled while the connection was down, through GET /user/historic-orders (a record amending 0132 item 5) — 2026-12-09 · ba00db9d

Intent: QFEX's account-wide arm cancels every open order of the account when the trade
connection drops. QFEX replays no update for those orders, and the resync ends no order (0132
item 5, missed ends). So after each reconnect every order of ours that rested before the drop
stays counted as resting, holding resting-cap headroom. 0132 item 5 names
GET /user/historic-orders as a possible fourth read for a later record. FBC-be57 built that read
for the probe's drop-test verdict only.

This ticket (updated 2026-12-09 to the record the owner approved that day):

1. A decision record, amending 0132 item 5 for QFEX's codec with no qfex.exec.mode when both of
   the consumer's new keys, qfex.exec.history_reread and qfex.exec.history_wait, are set (every
   mode refuses them). After its epoch's own ResyncEnd, on a timer of its own, the codec reads
   GET /user/historic-orders for the orders of ours the resync did not list open. An order one
   whole page lists CANCELLED, by its exact client id, has its trades read again by its order
   id and ends as one Canceled(Venue) update, its filled part the larger of what was known and
   what that read lists. The reads are Normal traffic, end nothing they cannot judge, count each
   refusal, and stop at the history_wait bound.
2. The code, in fbc-venue-qfex (src/probe.rs for the keys, src/exec/resync.rs and src/exec/mod.rs
   for the watch and the reads, src/account_reads.rs for the shared request), its request signed
   by the read headers src/auth already gives the other reads.

Decisions: 0055, 0132, 0147, 0164.

**Done when:** The record and its index line land, quoting the owner's acceptance. A test against the conformance stub drops a session with two orders of ours resting, reconnects, and the codec's history read, made on its own timer after the resync's ResyncEnd, ends both, with no cancel sent for either. With neither key set, and under every mode, the codec acts as before. The probe's drop-test verdict tests pass unchanged. scripts/check.sh passes.

#### FBC-aaeu Exit: end the orders of ours the planner does not hold that Exit refuses as they rest (a resync's, the consumer's own) — 2026-12-10 · ba4df75b

FBC-mfcm (its record, 0168, not yet landed) has the planner cancel, in Exit, each order it holds
that Exit's admission refuses as it rests, and leaves the orders it does not hold to the
consumer: an earlier run's orders a resync registered after a restart, and orders the consumer
placed itself. While such an order holds its side past the position, or rests unmarked, the
planner's orders on that side are cancelled and its places refused, so a Flatten or Wind-down
stalls, and the order can fill past zero. Nothing in the library ends it today but the kill
switch or a sweep the consumer starts. This ticket gives the consumer a library path to run at
Flatten and Wind-down (an fbc-live sweep, say) that ends every order of ours Exit's admission
refuses as it rests, or a decision record stating the consumer's duty instead.
Decisions: 0012, 0063, 0155, 0157.

**Done when:** Done when a test shows an order of ours the planner does not hold ended in Exit by the new path,
both one a resync registered and one the consumer placed directly, while an order Exit admits as
it rests is left; and the planner's level is placed again within the position once the order
ends. If the owner chooses a record stating the consumer's duty instead, done when that record
lands and AGENTS.md's Layout names the duty.

## v0.0.8 — 2026-12-04 (v0.0.7..58a91d9b)

137 tickets, PRs #186 to #326, decision records 0114 to 0166. This release adds three crates.
fbc-venue-qfex brings QFEX: public market data and discovery, then order entry, first for the
owner-run probe and now admitted on production for owner-supervised sessions on one account
under `qfex.exec.mode = production_supervised` (0166). fbc-live is the order-safety glue the
samples used, as a library a live consumer runs beside its order-entry sessions (0155).
fbc-venue-hibachi brings Hibachi's discovery, market data, trading status and an offline
signer, with no order entry. This release's live-safety fixes: an authorization dropped
unspent releases its orders (0152); a place, batch or amend is refused at submit once a fill
moved its market's position (0153); an open order without a client id, or not ours, keeps its
market unseeded or its adding side shut (0154, 0158); the account's open orders are viewed
only from a trustworthy resync a lag bound after the private stream is live (0161, 0165); the
registry forgets ended orders only at the consumer's retention pass (0157); the journal's
soft limit moves Quoting markets to Cancel-only (0139); an order-entry epoch whose resync
misses its deadline ends as a drop; and an order-entry connection ends on a silence and
rotates before a venue's lifetime (0160). Also: decoder and exact replay of order-entry
journals (0138, 0142), provider-user rate budgets and WebSocket rate refusals (0123, 0126,
0128), venue-initiated fills (0120) and one-side book prunes (0124). The owner cuts the tag;
agents never push a tag or create a GitHub release.

### Pin bump from v0.0.7

What a consumer meets when it moves its pin from v0.0.7 to v0.0.8, crate by crate. "Required"
means a new field or argument with no default (0009): the build breaks until the consumer
gives a value. The enums named under "new variants" are exhaustive, so a `match` over one
needs the new arms. Three crates are new: fbc-live, fbc-venue-hibachi and fbc-venue-qfex.

#### fbc-core

- **Required: `ExecCaps::max_conn_lifetime: Option<Duration>`** (FBC-ai32, PR #310, decision
  0160): the longest the venue keeps an order-entry connection; fbc-runtime rotates each
  connection a margin before it. `None` where the venue states none, as Paradex and QFEX do.
- **Required: `VenueCaps::exec_limits: Option<Vec<RateLimit>>`** (FBC-bg3p, PR #208, decision
  0128): order entry's own rate declaration. An order-entry session uses it when it is
  `Some`, and `limits`, which stays the market-data declaration, otherwise. Paradex, Hibachi
  and Binance USD-M declare `None`; QFEX declares its user-scoped trade buckets.
- **Required: `MdCaps::status: FeedSource`** (FBC-1632, PR #214, decision 0130): where an
  instrument's trading status comes from after discovery. A venue that declares `Poll` or
  `Stream` reports `MdEvent::Status`. Paradex, Binance USD-M and QFEX declare `None`; Hibachi
  declares `Poll`.
- **Required: `offers_disarm: bool` on `CancelOnDisconnect::PerConnection` and
  `CancelOnDisconnect::DeadMan`** (FBC-3ymj, PR #240, decision 0141): whether the venue
  offers a disarm. A struct pattern that names the fields without `..` breaks too. Where it
  is `false`, a codec refuses a disarm `NotSent(Unsupported)` with no effect. Paradex
  declares `true`. New: `CancelOnDisconnect::offers_disarm()`, `false` for `None`.
- **New variant: `CancelOnDisconnect::AccountWide { offers_disarm }`** (FBC-m63n, PR #200,
  decision 0121; its field from FBC-3ymj): when an armed connection drops, the venue cancels
  every order on the account, those placed through other connections after the arm included,
  and each new connection must arm again. fbc-runtime opens a session under it only with the
  consumer's explicit authority for that account (below). QFEX declares `AccountWide {
  offers_disarm: false }`.
- **Required: `InstrumentSpec::{sessions, signing, order_shapes}`**, and the same three on
  `InstrumentSpecDraft`, which the resolver copies unchanged; none is part of `version`
  (FBC-zar, PR #203, decision 0125; FBC-99w5, PR #238, decision 0136). `sessions:
  Option<SessionCalendar>` says when the venue's timetable closes the instrument, `signing:
  Option<SigningParams>` what the venue's signer packs beyond grid, step and `native_id`, and
  `order_shapes: Option<OrderShapes>` the order kinds, post-only form and times in force the
  venue lists for it, which only narrow `OrderCaps`. Each is `None` where the venue states
  nothing: Paradex and Binance USD-M state all three `None`, Hibachi fills `sessions` and
  `signing`, and QFEX fills `order_shapes`.
- **Required: `ExecEndpoint::handshake: Vec<HandshakeHeader>`** (FBC-j8a4, PR #189, decision
  0116): the credential headers fbc-runtime adds to every opening handshake of that
  connection, reconnects and SOCKS5 included. Empty where the connection authenticates in its
  frames, as Paradex's and QFEX's do. `HandshakeHeader { name, secret }` names a header and
  the `Secrets` key whose value it carries, never the value.
- **Removed: `FillEvent::cid` and `FillEvent::px`, replaced by `FillEvent::origin:
  FillOrigin`** (FBC-5uk, PR #194, decision 0120). `FillOrigin::Order { cid, px: Ticks }` is
  an order's execution; `FillOrigin::Venue { kind: VenueFillKind, px: PxExact }` is a change
  the venue made itself (liquidation, transfer, settlement or block trade), with no client id
  and the exact price the venue states, which may be off the grid. Read them with
  `fill.cid()`, `fill.order_px()` (`None` for a venue fill) and `fill.venue_kind()`; literals
  set `origin`.
- **Changed type: `MdEvent::Trade { id: Option<TradeId> }`**, which was `Option<u64>`
  (FBC-e3jy, PR #198, decision 0119). `TradeId` keeps numeric ids and UUIDs apart
  (`as_numeric()`, `as_uuid()`) and is built only through `DecodeScope::trade_id_numeric` and
  `DecodeScope::trade_id_uuid`.
- **New variants:** `Cadence::Unknown`, for a feed whose timing the venue has not established
  (FBC-j9xw, PR #191); `LimitScope::User`, a budget one provider user's keys, connections and
  subaccounts share (FBC-e5bd, PR #204, decision 0123); `Effect::RateLimited { stream,
  charge, retry_after }`, a provider's WebSocket rate refusal, which holds the shared budget
  and never answers, settles or retries a request (FBC-ywjb, PR #205, decision 0126);
  `MdEvent::SidePrune { inst, book, side, lo, hi }` and `MdEvent::SideClear { inst, book,
  side }`, one side of a book pruned to a range or cleared, keeping no state (FBC-n35m, PR
  #202, decision 0124); `MdEvent::Status { inst, status }`, an instrument's trading status
  each time it changes, which the consumer passes to fbc-oms's `PlanVenue::status` in place
  of the discovery snapshot (FBC-1632, decision 0130); `IdError::InvalidFormat`, a formatted
  id off its wire shape (FBC-e3jy).
- **New trait methods, each with a default, so existing implementors still build:**
  `NonceSource::try_reserve`, which the runtime now calls; it refuses with the new exhaustive
  `NonceRefused` (`OutsideWindow`, `ClockBeforeEpoch`, `Exhausted`, `PastLease`), and a
  source that can run out overrides it rather than return a short block (FBC-3bq4, PR #187,
  decision 0114; FBC-ak22, PR #220, decision 0133). `NonceSource::high_water`, the nonce
  every later one lies above, which a session journals under Safety when it is `Some`
  (FBC-3bq4). `VenueFactory::exec_account_key`, `Ok(None)` by default; a venue that returns a
  key binds its configuration to that consumer account (FBC-mu8w, PR #217, decision 0122).
- **Several order-entry endpoints** (FBC-tnsf, PR #188, decision 0115): one session now
  drives every endpoint `plan_exec` returns, the first carrying the orders, the arm and the
  resync; two endpoints on one stream are refused. Today's venues plan one.
- **New exports:** the `calendar` module (`SessionCalendar`, `CalendarParts`, `ClosedWindow`,
  `WeeklyClosure`, `UtcOffsetRule`, `DstRule`, `Transition`, `LocalTime`, `WeekTime`,
  `Weekday`, `Month`, `WeekOfMonth`), a calendar with no clock and no zone data whose
  `is_open(at)` only ever closes, failing closed across daylight-saving edges, and whose
  `next_closed(from)` gives its next close (FBC-zar; FBC-1632); `SigningParams::AssetDecimals
  { underlying, settlement }` and `OrderShapes` with `lists(kind, post_only, tif)`, neither
  with a `Default`; `HandshakeHeader`, `NonceRefused`, `FillOrigin`, `VenueFillKind` and
  `TradeId`; and `fbc_core::Decimal`, the `rust_decimal::Decimal` fbc-core's API hands out,
  so a dependent crate needs no `rust_decimal` of its own (FBC-6r81, PR #298, decision 0155).
- **Asset symbols of up to sixteen bytes** (FBC-e3g7, PR #197, decision 0118): `AssetSym`
  holds sixteen printable ASCII bytes, where it held eight, so a Java-era `BASE/QUOTE` ticker
  with longer assets now parses.
- **Leases** (FBC-qtjn, PR #281), with no API change: dropping a `MarketLease`,
  `AccountLease` or `NamespaceLease` unlocks its file before closing it, so this process can
  take it again at once, even while a child spawned during the hold has not yet run exec.
- **`OrderCaps::snapshot_lag_bound`** also bounds how long a trustworthy snapshot may still
  show open an order its stream ended, and fbc-oms's retention adds it to an ended order's
  age (FBC-6pdo, PR #307, decision 0157). A venue's declared value should cover both.

#### fbc-book

- **New: `L2Book::prune_side(side, lo, hi)` and `L2Book::clear_side(side)`** (FBC-n35m, PR
  #202, decision 0124): each drops one side's levels where a delta would act and keeps no
  state; `prune_side` refuses `lo > hi` with `BookError::InvertedWindow`. `Books::apply`
  routes `MdEvent::SidePrune` and `SideClear` to their book, so an inverted prune is now an
  `Err` where an unknown event was `Unchanged`. A cleared side leaves the book valid with no
  touch on that side. `MdEvent::Status` changes no book.

#### fbc-oms

- **Moved: `Authorization::check_at_submit` is now `Handed::check_at_submit`** (FBC-eeb4, PR
  #287, decision 0152). A gateway calls `Authorization::hand_over(self) -> Handed` before it
  encodes or reports anything of the command, then checks the `Handed`. `Handed` is new:
  `#[must_use]`, not `Clone`, with `command`, `account`, `market`, `generation` and
  `unencoded`. An authorization dropped before a gateway takes it over now releases its
  place's or batch's orders, or its amend's build, at the registry's next mutating call (the
  new `Registry::withdraw(auth) -> bool` releases at once); in v0.0.7 such an order stayed
  PendingNew. A consumer that submits only through fbc-runtime's `ExecSession` meets none of
  this: the session hands over itself.
- **New variants of `StaleAuthorization`:** `CancelOnly` (FBC-8pm, PR #241, decision 0139),
  `EpochEnded` (FBC-vkju, PR #311, decision 0161, widened by FBC-pldq) and `NotOursResting`
  (FBC-7793, PR #308, decision 0158). Through `ExecSession` each is
  `NotSent(StaleAuthorization)`.
- **`StaleAuthorization::PositionMoved`, widened** (FBC-zux3, PR #289, decision 0153): every
  place, batch or amend, not only one built in Exit or under an orphan cooldown, is refused
  at submit once a fill or a resync moved its market's position since its authorization.
  Expect more of these on a busy market; the next planner pass builds the command again.
- **Report each order-entry epoch's end and each authentication** (FBC-9svb, PR #286;
  FBC-vkju; FBC-pldq, PR #324; decisions 0161 and 0165). Call
  `Registry::order_entry_epoch_ended(at)` at every `ExecHandler::on_epoch_end` of a session
  that carries the registry's orders, `at` being the last `recv_mono` that session handed
  over, and `Registry::order_entry_stream_live(at)` at each authentication, before that
  epoch's resync is applied. The account's open orders are now viewed, and an instrument
  cancel-all built, only from a trustworthy resync requested at least
  `OrderCaps::snapshot_lag_bound` after the latest live report. Each end, and each later live
  report, clears the view and voids every instrument cancel-all built before it; meanwhile
  `cancel_everything` and the orphan escalation cancel by explicit reference
  (`CancelAllRefusal::NotViewed`). A consumer that never reports gets only explicit cancels.
  New: `Registry::account_view(caps) -> AccountView` (`Viewed`, `NotLive`, `From(MonoNs)` or
  `Never`) and `Registry::order_entry_epoch_end()`. fbc-live's `Link` makes both calls.
- **An open order without a client id** (FBC-5orj, PR #290, decision 0154): a resync no
  longer seeds a market on which its snapshot shows an open order with no client id under a
  venue id no order the registry holds had. That market's position stays unknown, so nothing
  arms or builds there, until a resync no longer shows one. Each such order is listed in the
  new `ResyncReport::without_cid` for the owner to cancel by hand.
- **An order not ours resting** (FBC-7793, decision 0158): while an order not ours that an
  order event or a snapshot showed open rests on a market, a place, batch item or amend there
  is refused at build, at authorization and at submit, unless it reduces the known, non-zero
  position within its size or carries the venue's reduce-only flag. New variants
  `OmsError::NotOursResting`, `IssueRefusal::NotOursResting` and
  `AmendRefusal::NotOursResting { inst, side }`; new `Registry::not_ours_resting(market)`,
  `Registry::not_ours_shown(market) -> NotOursShown` (the venue ids to cancel by hand) and
  `ResyncReport::not_ours_lifted`. A resync lifts a sighting only once an epoch end or a
  retention pass has stamped it. The planner cancels and re-places an order the refusal would
  block where it would otherwise amend, and under `Batching::Declared` sends a crossing
  intent alone, and a flagged place alone while such an order rests.
- **New `ResyncReport` fields** `without_cid` and `not_ours_lifted`: a literal or an
  exhaustive pattern of `ResyncReport` needs them.
- **Terminal-order retention** (FBC-6pdo, PR #307, decision 0157):
  `Registry::retain_ended(cfg, caps, now) -> Retained` forgets ended orders, and nothing else
  does, so a consumer that never runs it keeps every order, as before.
  `RetentionConfig::new(max_ended, max_age, resync_within)` has no `Default` and refuses each
  zero (`RetentionConfigError`). Once a pass has forgotten orders, a client id in the span
  they covered is refused `OmsError::DuplicateCid` by `place`, `place_batch` and `insert`, so
  mint a fresh id for every place. A late fill under a forgotten order's client id is still
  counted as its held record's would be, an outcome or a sent report under one gets a
  terminal record's answer, and any other late event is handled as for an order never held
  (0157 item 6); fbc-live's link notes a late update or fill as it notes one of an order
  never held (0157 item 8). Record each amend's, cancel's and tombstone's send report before
  the next pass.
- **The journal's soft limit** (FBC-8pm, decision 0139): `Registry::cancel_only_trip() ->
  CancelOnlyTrip` is a handle fbc-runtime's `Journal::cancel_only_at_soft_limit` takes
  (below). At the soft limit it moves every Quoting market of the registry to Cancel-only,
  its armed flag unchanged; Exit stays as it is. A registry whose trip is never handed over
  is never tripped.
- **Venue-initiated fills** (FBC-5uk, decision 0120): `apply_fill` counts a
  `FillOrigin::Venue` fill on the inventory once, through the ledger, on no order, and
  returns the new `FillRouted::Venue { kind, in_snapshot }`. It moves the position too, so
  commands awaiting submit may be refused `PositionMoved`.
- **Probe declarations** (FBC-80xo, PR #260, decision 0140; FBC-qnv1, PR #262, decision
  0148): `CodProbeRun::owner_supervised(market)`, the Hibachi cancel-on-disconnect probe's
  (0140 item 6), and `CodProbeRun::owner_supervised_places(market)`, the QFEX probe's place
  stages' (0148 items 3 and 11), each given to `Registry::for_cod_probe`, admit a flat hand
  seed on the probe's one market; under the latter Start arms only while the position is
  flat. A consumer's registry declares neither (0166 item 9).
- **`PlanVenue::status`** is the latest status the consumer has learnt: the spec's discovery
  snapshot until the venue's market data reports `MdEvent::Status` (FBC-1632, decision 0130).
- **New exports:** `AccountView`, `CancelOnlyTrip`, `CodProbeRun`, `Handed`, `NotOursShown`,
  `Pinned`, `Retained`, `RetentionConfig` and `RetentionConfigError`. The `Display` texts of
  `StaleAuthorization::PositionMoved`, `CancelAllRefusal::NotViewed` and
  `ArmRefusal::SeededByHand` changed.

#### fbc-runtime

- **Required: `ExecSessionConfig::resync_deadline: ResyncDeadline`** (FBC-nwpr, PR #288).
  `ResyncDeadline::new(Duration)` refuses zero (`ResyncDeadlineError::Zero`). An epoch whose
  `ResyncEnd` has not reached the handler that long after the session asked for it ends as a
  drop once the commands waiting have gone out, is counted in `ExecCounters::resync_timeouts`
  and reconnects through the pacing.
- **Required: `ExecSessionConfig::liveness: Liveness`** (FBC-ai32, PR #310, decision 0160):
  the `Liveness::new(silence, rotation_margin)` market data takes, now for every order-entry
  socket. A connection that hears nothing, pings, pongs and close frames included, within the
  silence window ends its epoch as a drop with no close frame (`ExecCounters::silences`);
  choose a window longer than the venue's longest quiet gap, or a healthy connection drops.
  Where the venue declares `ExecCaps::max_conn_lifetime`, each connection rotates the margin
  before it, holding places and amends and sending the cancels waiting
  (`ExecCounters::rotations`); a margin not below the lifetime is refused at build. No
  shipped venue declares one for order entry.
- **Required: `ExecSessionConfig::account_wide_cod_authority:
  Option<AccountWideCodAuthority>`** (FBC-m63n, PR #200, decision 0121). `None` for a venue
  whose cancel-on-disconnect is not account-wide. For one that is (QFEX), the session is
  refused `ExecSessionError::AccountWideCodAuthority` before anything is planned unless this
  is `Some(AccountWideCodAuthority::new(acct))` for the session's own account. Give it only
  once the account holder has authorized an arm that may cancel orders other clients placed.
  The session arms such a venue on every epoch, takes an accepted arm as covering the orders
  already open (0080), and never sends a disarm.
- **New `ExecSessionError` variants:** `SharedStream` (FBC-tnsf), `NonceRefused` (FBC-3bq4,
  FBC-ak22), `AccountBinding` (FBC-mu8w: the venue's configuration names an account other
  than `ExecSessionConfig::acct`), `AccountWideCodAuthority` (FBC-m63n), and `HandshakeHeader
  { stream, name }` and `CleartextHandshake { stream }` (FBC-j8a4: a header no WebSocket
  upgrade can carry, or credential headers over plain `ws://` that is not direct to
  loopback). `Endpoints(n)` is now returned only for no endpoint, or for more than one on an
  in-process stream.
- **Several endpoints per session** (FBC-tnsf, decision 0115): endpoint `i` is stamped
  connection `conn + i`, so leave `conn + 1 ..` free on a shard for a venue that plans more
  than one. `on_epoch_end` fires for each endpoint's epochs, and `counters()` sums them. New:
  `ExecSession::current_on(stream)`.
- **Handshake credentials** (FBC-j8a4, decision 0116): the session reads each header a
  planned endpoint names from `Secrets` at build and sends it on every attempt; a missing or
  empty value is a configuration error naming the key.
- **Rate limits** (FBC-e5bd, decision 0123; FBC-ywjb, PR #205, decision 0126; FBC-bg3p,
  decision 0128): `RateLimiter::for_user(RateUserKey::new(u64), &limits, reserve)` is one
  provider user's budget for the life of the process; limiters built with the same key share
  buckets across sessions, accounts and shard threads. Give one key to a user's primary
  account and every subaccount. `RateLimiter::new` now refuses a `LimitScope::User` limit
  (`RateError::UserKeyRequired`); new `RateError::{MixedUserScopes, UserBudgetMismatch}` and
  `ScopeCounts::user`. `RateLimiter` is now `Send + Sync` and charges at the latest of the
  time passed in, Tokio's clock and its last charge. A codec's `Effect::RateLimited` calls
  the new `RateLimiter::provider_rejected`, which holds the matching buckets until the
  provider's hint. An order-entry session checks its limiter against
  `caps.exec_limits.as_deref().unwrap_or(&caps.limits)`: build it for that, or the session is
  refused `RateError::OtherLimits`.
- **Authorizations** (FBC-eeb4, decision 0152; FBC-zux3, decision 0153): the session takes
  each authorization over at its turn and checks it just before encoding. One refused at
  `ExecOrders::submit` for another account or an ended session, or still waiting when the
  session ends, is dropped unspent and releases its orders. A place, batch or amend whose
  market's position a fill moved since its authorization is `NotSent(StaleAuthorization)`,
  nothing written. `ExecHandler::on_submitted` holds the command it took until it returns, so
  a consumer running fbc-oms's retention records each send report there (FBC-6pdo).
- **`ExecHandler::on_epoch_end`'s contract** now asks the consumer to report each end and
  each authentication to its fbc-oms registry (above). It also fires for silences, rotations
  and every endpoint's epochs.
- **The journal's soft limit** (FBC-8pm, PR #241, decision 0139):
  `Journal::cancel_only_at_soft_limit(trip)` takes the `CancelOnlyTrip` of each registry
  whose order entry runs on the shard, before any of its markets arms. Each time the sink
  drops a record from under the soft limit, those registries' Quoting markets move to
  Cancel-only, and `Marker::CancelOnly` is journaled under Safety. A consumer's own
  `JournalSink`, or a wrapper of one, should forward `open_gap`.
- **Nonces** (FBC-3bq4, decision 0114; FBC-ak22, decision 0133): `WallClockNonces`,
  `WallClock`, `SystemWallClock`, `LeaseStore`, `LeaseFile`, `NonceLease`, `NonceStartError`,
  `last_nonce` and `JournalGap`, a source issuing `max(clock, last + 1)` microseconds for a
  venue whose nonce is a timestamp (Hibachi), within a window and below a persisted lease,
  both the consumer's with no default. `ExecSession::set_journal` first journals a source's
  `high_water`.
- **Replay** (FBC-tgt, PR #236, decision 0138; FBC-qwq, PR #252, decision 0142):
  `ExecReplay`, `ExecReplayConfig` and `ExecReplayCounters` feed one order-entry session's
  journal back to its venue's codec. With `compare_outbound`, `ExecReplay::exact()` gives an
  `ExactReport` (with `OutboundDiff`) of every frame and request asked for against the
  journal's.
- **New:** `ExecOrders::now()` and `ExecOrders::shares_clock()`, read on the session's shard
  clock (FBC-y7lq, PR #295, decision 0155); `ExecCounters::{resync_timeouts, silences,
  rotations}`. `MdBooks` routes `SidePrune` and `SideClear` to their book and gaps it at its
  epoch's end; `MdEvent::Status` feeds no book (FBC-n35m, FBC-1632).

#### fbc-journal

- **Format version 9 to 10; the reader reads 2 to 10** (FBC-8pm, decision 0139). Version 10
  adds `Marker::CancelOnly`, so a `match` over `Marker` needs the arm. Every journal this
  release writes is version 10, which a v0.0.7 reader refuses, naming the version, so tools
  that read new journals must move their pin too. New: `JournalSink::open_gap`, a default
  method returning `None`; a sink that wraps another should forward it.

#### fbc-live (new crate)

- **What it is** (decision 0155): the order-safety glue a live consumer runs beside its
  order-entry sessions, moved from the samples, where v0.0.7 had it only as files included by
  path. Depend on it by tag like the other crates. Its normal dependencies are fbc-core,
  fbc-oms and fbc-runtime; it depends on no venue crate, branches on no venue's name and
  reads no clock but its session's shard clock. Every bound it takes is the consumer's, with
  no default.
- **`link`** (FBC-umqi, PR #293, and the slices after it): `Link::new(registry, ledger, caps,
  ladder_config)` joins one account's order-entry session to its fbc-oms `Registry`, and
  `LinkHandler { link, wake }` is that session's `ExecHandler`, calling the consumer's `wake`
  closure after each call. `Link::submit` is the one path for commands. The link routes
  outcomes, order events and fills (through the `FillLedger`), applies resyncs at
  `ResyncEnd`, reports each authentication live and each epoch's end to the registry, sends a
  Safety cancel for each unprotected order, and records each place's placement nonce
  (FBC-o0f0, PR #305). `Link::notes()` holds what the session reported as `Note`s (15
  variants) and `Link::forget(upto)` hands them over, dropping the requests answered in full
  once their last note has been read (FBC-mu68, PR #303). Also `Link::now`, on the session's
  shard clock (FBC-y7lq); `cancels_not_ours_seen` (FBC-21g6, PR #296); `live_on` and
  `is_cancel_on` (FBC-132g, PR #299); `take_fill_refusals` (FBC-2dr2, PR #304); `ladder`, one
  pass of fbc-oms's Unknown ladder on the consumer's timer, with its own `LadderNote`s
  (FBC-2cv0, PR #306); and `retain_ended`, fbc-oms's retention under the link's caps
  (FBC-6pdo). The module's functions `shown(text)` and `described(reject)` render venue text
  with any word that could hold a secret withheld.
- **`sweep`** (FBC-132g): `Sweep::start` cancels one market's orders of ours at Start, after
  each reconnect and at Stop, by fbc-oms's cancel everything or by explicit cancels, never an
  account cancel-all. `Sweep::observe` takes each note the consumer reads, and `Sweep::poll`
  resends after a rate refusal once the consumer's `RateHold` allows. Stop's order stays the
  consumer's.
- **`not_ours`** (FBC-21g6): `CancelsNotOurs`, one per market under `NotOursConfig::new(span,
  window)`, classifies a cancel of our order that we did not send.
- **`sizing`** (FBC-6r81, PR #298): `UsdCaps::new(resting, inventory)`, each cap positive
  with no ceiling, `caps_in_lots`, `admit_side` and `admit_minimum`, the inventory cap judged
  at no less than the mark the consumer passes.
- **`positions`** (FBC-rujq, PR #300) and **`reconcile`** (FBC-1awz, PR #302):
  `PositionWatch` judges a position the consumer read against the registry's, with one
  re-read; `unreconciled` checks a streamed position against the inventory, and each watched
  or ended order's cumulative fill reported on an order event against the fills read for it.
- **Wiring:** read every note a forget hands over, and hand each to the sweeps, before the
  next forget or release; run `retain_ended` on a journaled timer after a forget. A consumer
  that copied v0.0.7's `crates/fbc-examples/src/link.rs` switches to this crate: `wake` is a
  boxed closure, the event entry point is the public `on_exec`, and `Link::now` returns an
  `Option` read on the shard clock.

#### fbc-sim

- **Account-wide cancel-on-disconnect** (FBC-m63n, decision 0121): SimVenue stands in for
  such a venue, the armed connection's close cancelling every order on the account. New:
  `SimEngine::on_other_order_frame(frame)`, a place from another connection on the same
  simulated account. It writes a disarm only where the stood-in venue offers one (FBC-3ymj).
  Its fills carry `FillOrigin::Order` (FBC-5uk), and a one-side prune or clear moves no
  simulated order in its queue (FBC-n35m). A `SimConfig` needs fbc-core's new required
  fields.

#### fbc-conformance (venue adapter authors)

- **Required: `Setup::venue_order_ids: fn(usize) -> String`** (FBC-6rfe, PR #235): order
  `i`'s venue id in the shape the venue issues; `uuid_venue_order_id` writes one for a venue
  whose ids are UUIDs.
- **`WsScript` has a private field** (FBC-0lng, PR #266, decision 0150), so the literal
  `WsScript { steps }` no longer builds: use `WsScript::new(steps)`.
  `WsScript::serving(responder)` builds the second kind, a script answering every frame of
  every connection, with a `Pusher` that pushes and closes and whose `barrier` orders by the
  client's pong (FBC-4ptk, PR #285). New `PushError`, `ScriptError::{Answer, Listen}`,
  `Responder::hold_first` and `StubServer::failures`.
- **The checks:** probe orders sized inside the instrument's `min_notional` and
  `max_order_size` (FBC-fuis, PR #230; FBC-7y5e, PR #234; FBC-7s2a, PR #237, decision 0137);
  a disarm expected only where the caps offer one (FBC-3ymj); market-data checks driving
  `rest_anchor` book channels from case files with `http` lines (FBC-fhk4, PR #244); a status
  from a venue declaring `MdCaps::status: None` a breach (FBC-1632); order-entry checks
  charged to `exec_limits`, on a keyed user limiter for `LimitScope::User` (FBC-qaoy, PR
  #216; FBC-e5bd); `amend_ack` judging only an order's executions (FBC-5uk). The conformance
  toy now declares trades, mark, index and funding, and stats on a poll endpoint of their
  own, with the configuration key `toy.md.stats_url` (FBC-z2s, PR #232).

#### fbc-venue-paradex

- **No public item changed.** The new caps fields read `exec_limits: None`, `MdCaps::status:
  None`, `max_conn_lifetime: None`, `offers_disarm: true`, an empty `handshake`, and
  `sessions`, `signing` and `order_shapes` all `None`.
- **Venue fills** (FBC-5uk, decision 0120): LIQUIDATION, UNWIND_TRANSFER, SETTLE_MARKET and
  BLOCK_TRADE fills decode as `FillOrigin::Venue` at their exact price, off the grid
  included, and fbc-oms counts them on the position.
- **The kill switch** (FBC-9svb; FBC-pldq, decision 0165): with Paradex's 6 s lag bound, and
  its resync asked at authentication, no resync a session asks views the account, so every
  cancel everything is explicit, by venue id in `order.cancel_batch`, never
  `order.cancel_all`. An order not yet acknowledged waits for its acknowledgement, then for
  cancel-on-disconnect. FBC-f353 and FBC-qdbh, not in this release, follow.
- **Liveness:** Paradex pings every 55 s, and a pong renews the connection for 60 s, so the
  new order-entry silence window must exceed that; the samples use 90 s.

#### fbc-venue-binance-usdm

- Perpetuals whose asset names have nine to sixteen bytes are now discovered (FBC-e3g7,
  decision 0118); a name that is not printable ASCII is still passed over alone. The new caps
  fields read `None`, as Paradex's do.

#### fbc-venue-hibachi (new crate)

- **What it offers** (FBC-jyyl, PR #206, and after): discovery from
  `GET /market/exchange-info`, market data on `/ws/market` (decision 0129), each market's
  trading status from a status poll (decision 0130), funding stated hourly (decision 0131),
  and an offline ECDSA signer that nothing calls yet (FBC-8mzv, PR #211). There is no order
  entry: `exec: None`, `Readiness::Record`, and no Test Connection. `plan_md` plans the
  status poll for every subscription set, the empty one included, so the consumer's `MdVenue`
  keeps it open while the venue's market data runs. It pins `k256` exactly.
- **Configuration, each required with no default:** `hibachi.data_rest_url` and
  `hibachi.data_ws_url` (`https://` and `wss://`, or plain on loopback),
  `hibachi.rest_timeout`, `hibachi.orderbook_depth` (1 to 100),
  `hibachi.orderbook_resubscribe` (how long after finding a book broken the codec
  resubscribes it), `hibachi.status_interval` (how often the poll reads the status) and
  `hibachi.auction_halt` (how long a market stays halted after each reopening, for Hibachi's
  call auction). The signer's key, `hibachi.private.key`, comes only in `Secrets`.

#### fbc-venue-qfex (new crate)

- **What it is:** QFEX public market data and discovery in every configuration, and order
  entry under `qfex.exec.mode`. Add it by tag and hand the factory `Qfex` (id `"QFEX"`) to
  `MdVenue` and to `ExecSessionConfig::venue`. Its `readiness_ceiling` stays
  `Readiness::Record` in every mode (0166 item 5), so a consumer that gates order entry on
  `Readiness::Live` refuses QFEX. Every method that plans anything reads the mode first, so a
  configuration the mode or its guard refuses fails `caps`, `discover` and `plan_md` too. It
  pins `time` (0.3.55, for RFC 3339 timestamps) and `getrandom` (0.3.4, the trade socket's
  authentication nonces) exactly, so a consumer's dependency graph must resolve to those
  versions.
- **The four modes of `qfex.exec.mode`:** absent, market data only (`exec: None`, nothing
  planned for order entry); `preprod_probe` and `production_probe`, the owner-run probe's
  alone (decisions 0132 and 0143); and `production_supervised`, a consumer's order entry on
  QFEX production for owner-supervised sessions on one account (decision 0166). Any other
  value is a configuration error naming the key. Under `production_supervised` the three
  origins must each be exactly QFEX's production origin, or all three a loopback address for
  a test stub; anything else is refused before anything is planned.
- **Configuration keys.** In every mode: `qfex.mds_url`, `qfex.rest_url` and
  `qfex.rest_timeout`. Under any order-entry mode, each required with no default:
  `qfex.trade_url`; `qfex.account_id`, exactly `primary` or a lowercase subaccount UUID,
  never defaulted; `qfex.account_key`, the consumer's decimal `AccountKey`, which
  `Qfex::exec_account_key` returns, so a session for any other account is refused
  (`ExecSessionError::AccountBinding`); `qfex.public_key`; `qfex.exec.page_size` (1 to 1000);
  `qfex.exec.resync_timeout`; and `qfex.exec.rpc_timeout`, longer than QFEX's 500 ms speed
  bump and, under `production_supervised`, at least the 1.5 s risk window (0166 item 3).
  `qfex.exec.production_places` is admitted under `production_probe` alone and refused in
  every other mode. The credentials, `qfex.public_key` (which must match the configured one)
  and `qfex.secret_key`, come only in `Secrets`.
- **Under `production_supervised`** the caps are cited from the production captures: limit
  orders only, GTC and IOC, post-only, no reduce-only flag, no amend, batch or cancel-all,
  cancels by venue id only after the order's acknowledgement, two-phase acknowledgement with
  a 1.5 s risk window, `AccountWide { offers_disarm: false }`, a trustworthy resync with a
  6 s lag bound (0166 items 5 to 7), and user-scoped `exec_limits`. The codec serves one
  connection epoch, starts only from an empty and flat account, and takes no filled part from
  a cancel (0166 item 4).
- **What the consumer wires and keeps:** `ExecSessionConfig::account_wide_cod_authority` for
  the bound account, a `RateLimiter::for_user` shared by every account of the provider user,
  `fbc_venue_qfex::sign::QfexNonces::os()` as the session's nonce source, and a silence
  window longer, with margin, than the gaps between QFEX's server pings (0166 item 10, rule
  (j)), since the codec sends no keepalive of its own. Decision 0166 item 9 lists the
  conditions the library cannot check, and item 10 the run rules (a) to (m) the consumer
  enforces; read both before trading.

#### fbc-examples (owner-run samples, never run by CI against a venue)

- **New:** `qfex_preprod_probe`, the owner-run QFEX probe: stage one's arm on pre-production
  or production, the liveness hold, the place stages on production and the read-only
  trades-by-order capture. No library API.
- `md_watch` shows a Hibachi contract beside Paradex and Binance (FBC-9o7e, PR #213).
- The samples' order-safety glue moved to fbc-live (FBC-umqi to FBC-1awz), the samples'
  `src/link.rs` is gone (FBC-bddu, PR #301), and the Paradex samples' Stop cancels by venue
  id alone (FBC-pldq). The Paradex samples give the new session fields a 60 s resync deadline
  and a 90 s silence window; the QFEX probe gives both a day.

### By crate

Each ticket is listed under the crate it mainly changed. A decision in parentheses is one the
ticket works under but did not add.

| Crate | Ticket | PR | What | Decision |
| --- | --- | --- | --- | --- |
| fbc-core | FBC-zar | #203 | `InstrumentSpec` signing parameters and a clock-free session calendar | 0125 |
| fbc-core | FBC-3ymj | #240 | Each cancel-on-disconnect variant that takes an arm states `offers_disarm` | 0141 |
| fbc-core | FBC-qtjn | #281 | A dropped lease unlocks its file before closing it | |
| fbc-core | FBC-1mvz | #283 | A lease test of a copy a non-owner drops (test only) | |
| fbc-core + fbc-book | FBC-n35m | #202 | One-side book prunes and clears (`MdEvent::SidePrune`, `SideClear`) | 0124 |
| fbc-core + fbc-runtime | FBC-bg3p | #208 | `VenueCaps::exec_limits`, order entry's own rate declaration | 0128 |
| fbc-core + fbc-runtime | FBC-mu8w | #217 | `VenueFactory::exec_account_key`: a session for another account refused before planning | 0122 |
| fbc-core + fbc-oms | FBC-5uk | #194 | Venue-initiated fills carry `FillOrigin` and reach the inventory through the fill ledger | 0120 |
| fbc-core + fbc-venue-qfex | FBC-e3g7 | #197 | Asset symbols of up to sixteen bytes; QFEX discovery from `/refdata` | 0118 |
| fbc-core + fbc-venue-qfex | FBC-e3jy | #198 | `TradeId` keeps numeric and UUID trade ids apart; a public QFEX capture | 0119 |
| fbc-core + fbc-venue-qfex | FBC-99w5 | #238 | `InstrumentSpec::order_shapes`; QFEX refuses a place its symbol does not list | 0136 |
| fbc-oms | FBC-80xo | #260 | `CodProbeRun`: a flat hand seed on a probe's one market | (0140) |
| fbc-oms | FBC-9svb | #286 | A reported epoch end keeps the cancel-all explicit until a trustworthy resync after it | |
| fbc-oms | FBC-eeb4 | #287 | An authorization dropped before a gateway takes it over releases its orders | 0152 |
| fbc-oms | FBC-zux3 | #289 | A place, batch or amend refused at submit once a fill moved its market's position | 0153 |
| fbc-oms | FBC-5orj | #290 | A resync seeds no market showing an open order without a client id | 0154 |
| fbc-oms | FBC-6pdo | #307 | The registry forgets an ended order only at the consumer's retention pass | 0157 |
| fbc-oms | FBC-7793 | #308 | Adding places and amends refused while an order not ours rests on the market | 0158 |
| fbc-oms | FBC-vkju | #311 | An instrument cancel-all built before a reported epoch end is refused at submit | 0161 |
| fbc-oms | FBC-pldq | #324 | The account view restored only from a trustworthy resync a lag bound after live | 0165 |
| fbc-oms + fbc-runtime + fbc-journal | FBC-8pm | #241 | The journal's soft limit moves the shard's Quoting markets to Cancel-only (journal format 10) | 0139 |
| fbc-runtime | FBC-3bq4 | #187 | `WallClockNonces`, a wall-clock nonce source, journaled and replayed | 0114 |
| fbc-runtime | FBC-tnsf | #188 | One order-entry session drives every endpoint `plan_exec` plans | 0115 |
| fbc-runtime | FBC-j8a4 | #189 | Credential headers on the order-entry handshake (review path) | 0116 |
| fbc-runtime | FBC-e5bd | #204 | Provider-user rate budgets shared across accounts (`LimitScope::User`) | 0123 |
| fbc-runtime | FBC-ywjb | #205 | A provider's WebSocket rate refusal holds the shared budget | 0126 |
| fbc-runtime | FBC-l74d | #218 | The write-stall tests hold under load (test only) | |
| fbc-runtime | FBC-ak22 | #220 | `WallClockNonces` issues only under a durable lease | 0133 |
| fbc-runtime | FBC-tgt | #236 | Decoder replay of an order-entry session's journal | 0138 |
| fbc-runtime | FBC-qwq | #252 | Exact replay of an order-entry session's outbound bytes, with a golden in the check | 0142 |
| fbc-runtime | FBC-nwpr | #288 | An epoch whose resync misses its deadline ends as a drop | |
| fbc-runtime | FBC-rq2l | #297 | A closed port a test holds no longer taken by another test (test only) | |
| fbc-runtime | FBC-ai32 | #310 | An order-entry connection's silence alarm, and rotation before a venue's lifetime | 0160 |
| fbc-runtime + fbc-sim | FBC-m63n | #200 | Account-wide cancel-on-disconnect only with explicit account authority | 0121 |
| fbc-runtime + fbc-sim | FBC-ytxo | #200 | FBC-m63n on linear history: a secondary connection's replies kept apart, the suite authorized | |
| fbc-live | FBC-umqi | #293 | The crate, and the samples' link as `fbc_live::link` | (0155) |
| fbc-live | FBC-y7lq | #295 | The link times its sends on its session's shard clock | (0155) |
| fbc-live | FBC-21g6 | #296 | `not_ours`, the classifier of cancels not ours, and `cancels_not_ours_seen` | (0155) |
| fbc-live | FBC-6r81 | #298 | `sizing`; fbc-core re-exports `Decimal` | (0155) |
| fbc-live | FBC-132g | #299 | `sweep`, with the rate hold and its resend | (0155) |
| fbc-live | FBC-rujq | #300 | `positions`: the positions comparison and its re-read rule | (0155) |
| fbc-live | FBC-bddu | #301 | The QFEX probe routes through `fbc_live::link`; the samples' link removed | (0155) |
| fbc-live | FBC-1awz | #302 | `reconcile`: the stream check | (0155) |
| fbc-live | FBC-mu68 | #303 | `Link::forget` drops a request answered in full | |
| fbc-live | FBC-2dr2 | #304 | `Link::take_fill_refusals` | |
| fbc-live | FBC-o0f0 | #305 | The link records each sent place's placement nonce | |
| fbc-live | FBC-2cv0 | #306 | `Link::ladder`: queries and fbc-oms's Unknown ladder | |
| fbc-conformance | FBC-qaoy | #216 | The order-entry checks charge `exec_limits` | |
| fbc-conformance | FBC-fuis | #230 | Probe orders sized inside the instrument's limits; cancel-all compared by stream | |
| fbc-conformance | FBC-z2s | #232 | The toy's trades, funding, mark and index, and stats from a poll endpoint | |
| fbc-conformance | FBC-7y5e | #234 | price_grid sizes its orders inside each instrument's limits | |
| fbc-conformance | FBC-6rfe | #235 | `Setup::venue_order_ids`: venue order ids in the venue's shape | |
| fbc-conformance | FBC-7s2a | #237 | amend_ack amends inside `min_notional` and `max_order_size` | 0137 |
| fbc-conformance | FBC-fhk4 | #244 | The market-data checks drive a `rest_anchor` book channel from case files | |
| fbc-conformance | FBC-mwm6 | #247 | An amend the toy refuses leaves its order resting | |
| fbc-conformance | FBC-z6v | #249 | The audit that the toy exercises every capability it declares | |
| fbc-conformance | FBC-0lng | #266 | Serving scripts: a stub that answers every frame of every connection | 0150 |
| fbc-conformance | FBC-4qot | #275 | The bootstrap's Debug test no longer reads a function's address (test only) | |
| fbc-conformance | FBC-4ptk | #285 | The stub orders by events: a pusher's barrier, a held first answer | |
| fbc-venue-paradex | FBC-p8a | #248 | signbench's Paradex hash held to the Java vector (fixtures) | |
| fbc-venue-hibachi | FBC-jyyl | #206 | The crate: factory, configuration, discovery and cited caps | |
| fbc-venue-hibachi | FBC-2kmp | #210 | The `/ws/market` codec with a bounds-checked, self-recovering book | 0129 |
| fbc-venue-hibachi | FBC-8mzv | #211 | The offline ECDSA signer (review path) | |
| fbc-venue-hibachi | FBC-204c | #212 | Funding stated hourly, capped at 125 bps | 0131 |
| fbc-venue-hibachi + fbc-core | FBC-1632 | #214 | Trading status polled and reported as `MdEvent::Status`; `MdCaps::status` | 0130 |
| fbc-venue-hibachi | FBC-ord5 | #233 | Published maintenance windows on every contract's calendar | |
| fbc-venue-qfex | FBC-j9xw | #191 | Public market data: factory, bbo, book and trades | 0117 |
| fbc-venue-qfex | FBC-nknd | #191 | Batch effects kept atomic; a refused unsubscribe recovered | |
| fbc-venue-qfex | FBC-x7e5 | #197 | A null refdata list accepted | |
| fbc-venue-qfex | FBC-38r7 | #199 | The public capture's provenance recorded | |
| fbc-venue-qfex | FBC-xzsw | #222 | Mark price, the external underlier as the index, and funding | |
| fbc-venue-qfex | FBC-77aa | #224 | HMAC signer and trade-socket authentication (review path) | |
| fbc-venue-qfex | FBC-zeb0 | #226 | A recording-only trade-socket codec | |
| fbc-venue-qfex | FBC-blcw | #227 | Order commands encoded offline | |
| fbc-venue-qfex | FBC-bsou | #228 | Authenticated only once QFEX confirms the three private subscriptions | |
| fbc-venue-qfex | FBC-s8wq | #229 | One client-id format and one order-id rule | |
| fbc-venue-qfex | FBC-mfey | #239 | `preprod_probe`: the host guard, one order-entry endpoint, one arm | (0132) |
| fbc-venue-qfex | FBC-h3z1 | #243 | The probe's account reads | |
| fbc-venue-qfex + fbc-examples | FBC-3prm | #253 | `production_probe`: stage one on production behind `--production` | 0143 |
| fbc-venue-qfex | FBC-291a | #255 | Stage one's production capture: an ack echoing the arm | |
| fbc-venue-qfex | FBC-5d7x | #256 | Under `production_probe` every place and amend refused unsent | 0145 |
| fbc-venue-qfex | FBC-jxau | #258 | The arm answered by its echo; private frames, resync and cancel settlement under either probe mode | 0147 |
| fbc-venue-qfex | FBC-p7rn | #261 | Rate charges and `RateLimited` replies end to end | (0135) |
| fbc-venue-qfex + fbc-oms | FBC-qnv1 | #262 | `qfex.exec.production_places` and `CodProbeRun::owner_supervised_places` | 0148 |
| fbc-venue-qfex | FBC-sbbl | #263 | The production liveness hold's report; no client keepalive | (0146) |
| fbc-venue-qfex | FBC-be57 | #268 | Trades and historic-orders reads under the probe's guard | |
| fbc-venue-qfex | FBC-d8uk | #276 | Clustered-move benchmark of protective cancels | |
| fbc-venue-qfex | FBC-9sk2 | #315 | The production place-stage run's reports and three scrubbed slices | (0148) |
| fbc-venue-qfex | FBC-jdj7 | #316 | Places settle on an exact echo; caps and the conformance suite from the captures | 0162 |
| fbc-venue-qfex | FBC-aecm | #317 | The order-entry codec with no probe mode, on the stub | 0163 |
| fbc-venue-qfex | FBC-evge | #318 | With no probe mode, the resync reads missed fills by order id | 0164 |
| fbc-venue-qfex | FBC-qudu | #323 | A repeated `fill_response` still leaves a short `FILLED` owing (test only) | |
| fbc-venue-qfex | FBC-0hkx | #325 | The production trades-by-order capture's report | |
| fbc-venue-qfex | FBC-cnyh | #326 | `production_supervised`: order entry on production for supervised sessions | 0166 |
| fbc-examples | FBC-9o7e | #213 | `md_watch` shows a Hibachi contract | |
| fbc-examples | FBC-l931 | #245 | `qfex_preprod_probe`: stage one, the arm alone | |
| fbc-examples | FBC-5hif | #250 | The probe's fill-ledger bounds outlast its registries | |
| fbc-examples | FBC-m9rj | #251 | Provider rate refusals counted per session and read socket | |
| fbc-examples | FBC-5ph8 | #254 | The probe reads only the accounts its configuration names | 0144 |
| fbc-examples | FBC-39ks | #257 | `--hold-secs`, the trade socket's liveness hold | 0146 |
| fbc-examples | FBC-4h1p | #259 | Each full resync page recorded | |
| fbc-examples | FBC-oxjs | #265 | The place stages' registries | |
| fbc-examples | FBC-rpjn | #269 | The report writer in a module of its own | |
| fbc-examples | FBC-t45e | #270 | Place frames scrubbed member by member | |
| fbc-examples | FBC-c6kw | #271 | The `--place-stages` preflight | |
| fbc-examples | FBC-23ch | #272 | Drop session one | |
| fbc-examples | FBC-77r8 | #273 | Drop session two and the drop test's verdict | |
| fbc-examples | FBC-su9i | #274 | Stage two's crossing post-only | |
| fbc-examples | FBC-ou9g | #277 | Stage two's taker IOC, and the flatten | |
| fbc-examples | FBC-gisx | #278 | X counted resting when its account cannot be read | |
| fbc-examples | FBC-8mwz | #279 | A run stopped when a named account cannot be read after drop session two | |
| fbc-examples | FBC-kllr | #280 | The MDS touch driven between the sessions | |
| fbc-examples | FBC-8o7a | #282 | History reads cut at a patience bound | |
| fbc-examples | FBC-4plj | #284 | Stage three, decision 0132's answers, the loopback-only gate lifted | |
| fbc-examples | FBC-pr6l | #291 | The client-id high-water write's wait in a test build (test only) | |
| fbc-examples | FBC-yepi | #309 | A probe run beside a subaccount its configuration does not name | 0159 |
| fbc-examples | FBC-qc6y | #312 | Trades judged by ids new since a session; historic orders as QFEX takes them | |
| fbc-examples | FBC-wwoo | #313 | Historic orders read again until they list the orders | |
| fbc-examples | FBC-erp4 | #314 | `--cross-through-bps`; a maker fill told from a taker fill | |
| fbc-examples | FBC-cz6w | #319 | `--trades-by-order`, the read-only per-order trades capture | (0164) |
| fbc-examples | FBC-uply | #320 | A report test's mint start fixed (test only) | |
| fbc-examples | FBC-zqae | #321 | Three wording faults in the probe's output | |
| fbc-examples | FBC-beva | #322 | The trades-by-order step draws again an id the read names (test only) | |
| docs and process | FBC-q3cj | #186 | Epic F: Hibachi in the product backlog | |
| docs and process | FBC-jqpk | #207 | An exact-head Codex review is the external gate | 0127 |
| docs and process | FBC-nda8 | #209 | The loop kit synced to v0.23.0 | |
| docs and process | FBC-oymn | #215 | Editor history copies ignored and refused by path | |
| docs and process | FBC-n7kc | #219 | How a QFEX order-entry session meets 0058, as a host-guarded probe | 0132 |
| docs and process | FBC-mjj7 | #221 | BT-702, QFEX order entry, joins Epic G | |
| docs and process | FBC-qyqw | #223 | What an echoing QFEX err or ack keeps in clear | 0134 |
| docs and process | FBC-q49i | #231 | CI frees runner disk before the check | |
| docs and process | FBC-jw1b | #242 | How the Hibachi cancel-on-disconnect probe's sessions run | 0140 |
| docs and process | FBC-sjht | #246 | QFEX rate limits proved on synthetic evidence | 0135 |
| docs and process | FBC-ftg0 | #264 | Agents review and merge each pull request by hand | 0149 |
| docs and process | FBC-fqv5 | #267 | The QFEX place stages' readings of 0132 and 0148 | 0151 |
| docs and process | FBC-h64h | #292 | The samples' order-safety glue moves into fbc-live | 0155 |
| docs and process | FBC-224w | #294 | A crossing intent on a venue with no reduce-only flag | 0156 |

### Every ticket, in landing order (scripts/release-notes.sh)

The generated list: each ticket's first commit, date and title.

- **FBC-3bq4** fbc-runtime: a production NonceSource issuing monotonic wall-clock microseconds, journaled and replayed, for a venue whose nonce is a timestamp near server time (Hibachi) — 2026-10-19 · 97de0830 (failing tests: a wall-clock nonce source issues monotonic microseconds, resumes from a journal's last nonce, refuses a clock behind it past the caller's window, and its nonces journal and replay byte-identically without the clock)
- **FBC-tnsf** fbc-runtime: an order-entry session over every connection plan_exec plans, one ExecCodec routing each stream's frames and effects — 2026-10-20 · 022a77e1 (failing tests: an order-entry session over two planned endpoints opens each epoch of each with exactly its nonces, writes a frame on the endpoint its effect names, reconnects one alone through its pacing while the other's epoch stays open, and stamps both in one ingest order)
- **FBC-j8a4** fbc-runtime src/auth: a WebSocket handshake carries the venue's credential headers (Hibachi's Authorization: &lt;apiKey&gt;), redacted from the journal, logs and errors, with a decision record (review path) — 2026-10-20 · ff669ef4 (failing tests: a planned order-entry endpoint's credential header goes on every upgrade, directly and through SOCKS5, and a market-data socket sends none; the key and the URL's account id are in no journal byte, log line or error)
- **FBC-j9xw** QFEX public market-data adapter: factory, BBO, depth snapshots and trades — 2026-10-20 · abfd471e (publish the reviewed QFEX public market-data adapter)
- **FBC-nknd** Publish the reviewed QFEX adapter through a linear replacement PR — 2026-10-20 · 40c27c28 (keep QFEX batch effects atomic and recover rejected unsubscribe)
- **FBC-5uk** fbc-oms and fbc-venue-paradex: venue-initiated fills (liquidation, transfer, settlement, block trade) reach inventory as the owner decides — 2026-10-20 · 8d4f7922 (venue-initiated fills carry FillOrigin and reach inventory through the fill ledger; Paradex venue fills keep their exact price; decision 0120)
- **FBC-e3g7** QFEX instrument discovery from public /refdata — 2026-10-20 · 4609d40f (discover QFEX perpetuals from public refdata)
- **FBC-x7e5** Publish QFEX discovery through a linear replacement PR — 2026-10-21 · d3b4fdcb (accept nullable QFEX refdata list)
- **FBC-e3jy** QFEX market-data live capture: validate cadence, snapshot semantics and trade IDs — 2026-10-20 · 7f45042d (preserve QFEX UUID trades and verify a public MDS capture)
- **FBC-38r7** Publish linear QFEX capture replacement after merged prerequisites — 2026-10-21 · adebf5ac (record QFEX capture publication provenance)
- **FBC-m63n** Model account-wide cancel-on-disconnect truthfully in venue caps and runtime — 2026-10-21 · 472b6423 (model account-wide cancel-on-disconnect with explicit authority)
- **FBC-ytxo** Publish account-wide COD on linear main with decision 0121 — 2026-10-21 · 93df881e (document account-wide COD authority on linear main ancestry)
- **FBC-q3cj** docs/PRODUCT_BACKLOG.md: Epic F Hibachi with its stories: market data, the offline signer, runtime prerequisites, and order entry gated on the cancel-on-disconnect probe — 2026-10-22 · afc35369 (docs/PRODUCT_BACKLOG.md gains Epic F: Hibachi, before Epic G, with BT-601 market data and md_watch, BT-602 the offline signer, BT-603 runtime prerequisites and BT-604 order entry gated on the cancel-on-disconnect probe)
- **FBC-n35m** fbc-core and fbc-book: a side-aware book window and a one-side clear, so a venue whose book Update bounds or clears one side never prunes the other — 2026-10-23 · a7715d6f (add stateless one-side book prune and clear events (0124))
- **FBC-zar** InstrumentSpec gains signing params and a session calendar — 2026-10-23 · 4675b223 (give InstrumentSpec signing parameters and a clock-free session calendar (0125))
- **FBC-e5bd** Share QFEX trade rate budgets across primary and subaccounts — 2026-10-22 · c0531e40 (share provider-user rate budgets across accounts)
- **FBC-jyyl** fbc-venue-hibachi: crate skeleton, factory and config, discover from /market/exchange-info into InstrumentSpec, VenueCaps with exec: None and Readiness::Record, every value cited — 2026-10-25 · 11e204f3 (add fbc-venue-hibachi with discovery from exchange-info and cited market-data caps)
- **FBC-ywjb** Build QFEX WebSocket RateLimited budget-feedback foundation — 2026-10-25 · ade60bb4 (add QFEX WebSocket rate-refusal feedback)
- **FBC-jqpk** Update external-review policy for exact-head Codex reviews — 2026-10-25 · cb365f0c (make exact-head Codex review the external gate)
- **FBC-bg3p** Separate QFEX public and private rate declarations for user-scoped trading — 2026-10-26 · 0487c9e4 (separate public and private rate declarations)
- **FBC-nda8** Sync the loop kit to v0.23.0, adopt its dropped-ticket and merge-profile contract, and record FBC-omhd, FBC-ue2q, FBC-vgl and FBC-89f5 as dropped — 2026-10-27 · b541641f (sync the loop kit to v0.23.0 and record the four drops)
- **FBC-2kmp** fbc-venue-hibachi: market-data codec and book over /ws/market: orderbook (Unsequenced, bounds-checked, snapshot-only recovery), ask_bid_price, trades, mark, funding and spot, md conformance on hand-built fixtures — 2026-10-27 · a45b757f (decode Hibachi's /ws/market with a bounds-checked, self-recovering orderbook)
- **FBC-8mzv** fbc-venue-hibachi src/sign: the offline ECDSA secp256k1 signer for place, modify, cancel and cancel-all, golden vectors from the Java library and the docs' worked example (review path) — 2026-10-27 · d0b9c129 (Hibachi's offline ECDSA signer, held to Java's vectors)
- **FBC-9o7e** md_watch: a Hibachi market beside Paradex and Binance (ETH/USDT-P first), from the anonymous feed — 2026-10-27 · c1691b03 (show a Hibachi contract in md_watch beside Paradex and Binance)
- **FBC-204c** fbc-venue-hibachi: settle from the owner's evidence what Hibachi's funding rate is a rate for, then state FundingSpec::Known and per-interval Funding events — 2026-10-27 · dfd24a5c (state Hibachi funding Known hourly, capped at 125 bps, and carry the streamed estimate's exact eighth per hour)
- **FBC-1632** fbc-venue-hibachi: re-read each market's trading status after discovery from /market/exchange-info on a required interval, so a contract PAUSED for the FX weekend or an exchange in maintenance reaches the ExecutionPlanner's PlanVenue — 2026-10-27 · 44f341e9 (re-read each Hibachi market's trading status on a poll endpoint and report it as MdEvent::Status)
- **FBC-mu8w** Generic exec AccountKey binding: VenueFactory::exec_account_key checked before planning (0122) — 2026-10-29 · ecf8fc8e (refuse an order-entry session whose venue is bound to another account (0122))
- **FBC-n7kc** Decision: how a QFEX session meets 0058 (cancel-on-disconnect arm and resync) and how a pre-production probe sends orders through fbc-oms — 2026-10-30 · 6e24e6f2 (record 0132, a QFEX order-entry session as a host-guarded pre-production probe)
- **FBC-ak22** fbc-runtime: a WallClockNonces resumed after a restart never reissues a nonce the journal had not yet written — 2026-10-30 · 7f335944 (a WallClockNonces issues only under a durable lease renewed ahead of use, so a restart never reissues a nonce its journal had not yet written)
- **FBC-qaoy** Conformance live harness builds its rate limiter from exec_limits — 2026-10-29 · a43ff900 (charge the conformance suite's order entry to the venue's exec_limits)
- **FBC-oymn** Ignore editor history that can copy credential files — 2026-10-29 · cc1748ea (ignore editor .history copies and refuse any published by path)
- **FBC-l74d** Write-stall tests in fbc-runtime's exec_session.rs fail under load: the peer hears no frame — 2026-10-29 · d678537d (narrow the scripted peer's window and play again a stalled write the kernel refused)
- **FBC-mjj7** docs/PRODUCT_BACKLOG.md: a QFEX order-entry story under Epic G, and its story: label on the order-entry tickets — 2026-11-04 · 30f12570 (BT-702, QFEX order entry, joins Epic G in docs/PRODUCT_BACKLOG.md, and BT-701's last criterion names it)
- **FBC-xzsw** QFEX mark price, underlier (as index) and funding from the public MDS stream, a public capture settling the funding rate's unit — 2026-11-04 · 1555a08b (QFEX mark price, external underlier as the index, and funding from the public MDS stream)
- **FBC-qyqw** Decision: what an echoing QFEX RateLimited err or ack keeps in clear, so replay decodes as live (0126, 0028) — 2026-11-04 · 4e6973a4 (decision 0134, what an echoing QFEX err or ack keeps in clear, and what a request's err does)
- **FBC-77aa** QFEX HMAC signer and private authentication in src/sign and src/auth, recording-only — 2026-11-04 · 5822bc5a (QFEX HMAC signer and trade-socket authentication in src/sign and src/auth, recording-only)
- **FBC-zeb0** QFEX private trade-stream codec, recording-only: authenticate, subscribe, rate feedback, inspect private state — 2026-11-04 · 3df1b8b5 (QFEX recording-only trade-socket codec: authenticate, subscribe, rate feedback, inspect private state)
- **FBC-blcw** QFEX order commands encoded offline: limit GTC, post-only (ALO) and IOC places; cancel and get_order by venue UUID — 2026-11-04 · 34e951db (QFEX order commands encoded offline: limit GTC, ALO and IOC places; cancel and get_order by venue UUID)
- **FBC-bsou** QFEX codec reports Authenticated only once QFEX confirms its private subscriptions (0132 item 1) — 2026-11-04 · 271fcae9 (QFEX trade codec reports Authenticated only once QFEX confirms its three private subscriptions)
- **FBC-s8wq** QFEX ids: one cited client-id format for encoder and caps; one order-id rule for decode, cancel and get_order — 2026-11-04 · 942fa664
- **FBC-fuis** fbc-conformance suite: probe orders sized above min_notional, cancel-all requests compared with their stream, and amend variants with no nameable reference — 2026-11-04 · e0911de2 (size the suite's probe orders inside the instrument's limits, compare cancel-alls by stream, accept Unsupported for unnameable amends)
- **FBC-q49i** CI: free runner disk before scripts/check.sh so the coverage build fits — 2026-11-05 · 46a32524 (CI frees runner disk before scripts/check.sh so the coverage build fits)
- **FBC-z2s** fbc-conformance: the conformance toy's trades, funding, mark and index feeds, and stats from a connectionless poll endpoint — 2026-11-04 · ea514856 (the conformance toy's trades, funding, mark and index, and stats from a poll endpoint)
- **FBC-ord5** fbc-venue-hibachi: discovery maps exchange-info's published maintenance windows into each contract's SessionCalendar as ClosedWindows — 2026-11-04 · 2aeb36b2 (Hibachi discovery puts each published maintenance window on every contract's calendar as a ClosedWindow)
- **FBC-7y5e** fbc-conformance price_grid: size its post-only orders inside each instrument's min_notional and max_order_size — 2026-11-05 · 14628deb (price_grid sizes each post-only order inside its instrument's min_notional and max_order_size)
- **FBC-6rfe** fbc-conformance: the suite's synthetic venue order ids take a shape a venue's order-id rule accepts — 2026-11-05 · e53911ac (the suite's venue order ids come from the setup, in the shape the venue issues)
- **FBC-tgt** fbc-runtime: decoder replay drives the order-entry session from a journal — 2026-11-04 · 27405339 (decoder replay drives an order-entry session's codec from its journal)
- **FBC-7s2a** fbc-conformance amend_ack: amend the probe order to a price whose notional still reaches min_notional — 2026-11-05 · f30809a9 (amend_ack amends one price step up where one step down falls short of min_notional)
- **FBC-99w5** QFEX reads each symbol's refdata order_types and order_time_in_force and refuses an unlisted place unsent — 2026-11-04 · f6fc5d91 (QFEX reads each symbol's refdata order_types and order_time_in_force into its spec, and refuses an unlisted place unsent)
- **FBC-mfey** QFEX preprod_probe mode: host guard, one order-entry endpoint, the one-arm rule and the arm-echo journal exception (0132) — 2026-11-04 · 99bb4e18 (QFEX preprod_probe mode: host guard, one order-entry endpoint, the one-arm rule and the arm-echo journal exception)
- **FBC-3ymj** Capability for an account-wide cancel-on-disconnect with no disarm, so caps_truthful holds the QFEX probe to 0132 item 1 — 2026-11-05 · 2cc9b7c4 (each cancel-on-disconnect variant that takes an arm states whether a disarm is offered, and caps_truthful holds the QFEX probe to 0132 item 1)
- **FBC-8pm** fbc-runtime and fbc-oms: the journal's soft limit moves the shard's markets to Cancel-only, as the owner decides — 2026-11-05 · 2a68312e (the journal's soft limit moves every Quoting market of the shard to Cancel-only, journaled from the reserve)
- **FBC-jw1b** Decision record: how the Hibachi cancel-on-disconnect probe's places and cancels go through fbc-oms, and its arm and unarmed places pass the session, while 0058 still refuses Hibachi order entry — 2026-11-05 · 1e164d88 (decision 0140, how the Hibachi cancel-on-disconnect probe's sessions run while 0058 refuses Hibachi order entry)
- **FBC-h3z1** QFEX probe account reads before FBC-l931: GET /user/subaccounts, GET /user/positions, get_user_orders (0132) — 2026-11-05 · 70dec864 (QFEX probe account reads: GET /user/subaccounts, GET /user/positions and a get_user_orders page, built under the guard and decoded exactly)
- **FBC-fhk4** fbc-conformance: the market-data checks drive a rest_anchor book channel from case files carrying its anchor's HTTP answer — 2026-11-05 · f8b7827e (the market-data checks drive a rest_anchor book channel from case files carrying its anchor's HTTP answer)
- **FBC-l931** Owner-run QFEX pre-production stage one: capture what answers the cancel-on-disconnect arm (0132) — 2026-11-05 · ee32ebd6 (qfex_preprod_probe, the QFEX pre-production probe's arm-only stage one (0132 items 1, 3, 6, 7))
- **FBC-sjht** Decision: what proves QFEX rate-limit handling for FBC-lqa8, and how lqa8, draft PR #196 and its branch close — 2026-11-04 · 7398070d (decision 0135, QFEX rate limits proved on synthetic evidence, and FBC-lqa8 closes superseded by FBC-cnyh)
- **FBC-mwm6** fbc-conformance: an amend the toy refuses leaves its order resting (AmendCaps::reject_keeps_original) — 2026-11-05 · ea25c096 (an amend the conformance toy refuses leaves its order resting (reject_keeps_original))
- **FBC-p8a** signbench: its starknet-core oracle cannot parse Paradex's domain type — 2026-11-05 · 9444eec9 (signbench holds its Paradex hash to the Java buy_limit vector and to starknet-core under its own domain)
- **FBC-z6v** Conformance toy venue that exercises every declared capability — 2026-11-06 · 6313b544 (the audit that every capability the conformance toy declares, and every Codex thread the ticket lists, maps to a named test)
- **FBC-5hif** QFEX probe: fill-ledger age and count bounds that outlast each registry's sessions and fills (0132 item 5) — 2026-11-06 · 77d1b783 (qfex_preprod_probe holds each registry's fill ledger to bounds that outlast its sessions and fills (0132 item 5))
- **FBC-m9rj** qfex_preprod_probe reports how many provider rate refusals each session met (0135 item 2) — 2026-11-06 · 907ea841 (qfex_preprod_probe reports how many provider rate refusals each session and read socket met (0135 item 2))
- **FBC-qwq** fbc-runtime: exact replay of an order-entry journal reproduces its outbound bytes modulo redaction spans, as a golden in the check — 2026-11-06 · 5730fa8f (exact replay reproduces a journaled order-entry session's outbound bytes outside redaction spans, as a golden only --refresh-goldens rewrites)
- **FBC-3prm** QFEX probe: stage one may run on production behind --production, a production_probe mode admitting exactly QFEX's production origins (new record augmenting 0132) — 2026-11-10 · 40c5c10a (stage one of the QFEX probe may run on production behind --production, under a production_probe mode admitting exactly QFEX's production origins (decision 0143))
- **FBC-5ph8** The QFEX probe reads the accounts its configuration names and sends no GET /user/subaccounts, under a new record amending 0132 item 7 — 2026-11-12 · 836399f1 (the QFEX probe reads the accounts its configuration names and sends no GET /user/subaccounts (decision 0144, amending 0132 item 7))
- **FBC-291a** Owner-run QFEX stage one, on production under --production (0143): run qfex_preprod_probe and commit what answered the arm (0132) — 2026-11-12 · 64f2231c (QFEX production answered the cancel-on-disconnect arm with an ack echoing it on the primary account and the subaccount; the scrubbed capture and its report are committed)
- **FBC-5d7x** QFEX: under production_probe the codec refuses every place and amend unsent until a record admits places on production (0143) — 2026-11-13 · 5535e726 (under production_probe the QFEX probe codec refuses every place, batch place and amend unsent until a record admits places on production, its caps unchanged (decision 0145))
- **FBC-39ks** QFEX trade socket liveness: a probe hold phase that records server pings and closes, admitted on production (0146), and the trade codec's liveness test — 2026-11-13 · 09762c96 (qfex_preprod_probe can hold one authenticated trade connection that never arms, places or reads, recording each server ping and close, on production behind --production (decision 0146))
- **FBC-jxau** QFEX arm answer, untrustworthy resync, cancel settlement and private-frame decoding under either probe mode (0132, 0143) — 2026-11-13 · cc543d31 (under either probe mode the QFEX codec answers the arm by its own echo, settles a cancel by the order_response naming its order, decodes order, fill and position frames with the epoch kept open, and resyncs over one signed positions read and the order and trade pages into one bracket that seeds no position (decisions 0132, 0143, 0147))
- **FBC-4h1p** qfex_preprod_probe records each full get_user_orders page its sessions' resyncs read, with page size and offset (0132 item 5) — 2026-11-13 · b1cf6db9 (qfex_preprod_probe records in its report and evidence each full get_user_orders page each session's resync read, by its page size and offset, read from the session's journal (decision 0132 item 5))
- **FBC-80xo** fbc-oms: CodProbeRun, a flat hand seed on the probe's one market — 2026-11-13 · a24e2f91 (a registry declared an owner-supervised probe run arms a flat hand seed on the one market its CodProbeRun names, and refuses every other hand seed as before (decision 0140 item 6))
- **FBC-p7rn** QFEX rate limits end to end: each written frame's charge, and RateLimited replies across a primary and a subaccount session on one provider-user limiter (0135) — 2026-11-13 · 563ba219 (every frame the QFEX codec writes under preprod_probe carries its documented weight in the bucket trade_rate.rs maps, and a primary and a subaccount session on one provider user's limiter hold what each RateLimited reply names, decoder replay of each journal alike (decision 0135))
- **FBC-qnv1** Decision 0148 lands: the QFEX production_places key and the codec's fence for the production place stages, and the place stages' CodProbeRun with its Flatten and Start rules (0145 item 5) — 2026-11-13 · f1e42ded (decision 0148 lets the QFEX probe's place stages run on production under production_probe with the production_places key, whose codec encodes only a post-only GTC or limit IOC at the instrument's minimum size, and the place stages' CodProbeRun arms Start only while its market is flat)
- **FBC-sbbl** Owner-run QFEX liveness hold on production: commit its report, and settle the trade codec's keepalive from it (FBC-39ks steps 2 and 3, 0146) — 2026-11-14 · c5c44096 (the owner's hour-long liveness hold on QFEX production saw server pings about every 10 s after authentication and no server close, so the trade codec sends no client keepalive, for production only (decision 0146 item 8))
- **FBC-ftg0** Decision record: pull requests here are merged by the owner after ci:run, superseding 0009's 'every other pull request auto-merges when green' — 2026-11-16 · ca00d4df (decision 0149 has agents review and merge each pull request by hand after the gates, the owner keeping review-path pull requests and decision-record approvals, amending 0009's auto-merge clause)
- **FBC-oxjs** QFEX probe place-stage registries each declare owner_supervised_places on one market, with caps, lease keys, a MayPlace list under one shared flatten budget, and fills through Link's ledger — 2026-11-16 · 3d8ab8b9 (the QFEX probe's place stages have four registries per account on production, each declared owner_supervised_places on its one market with its caps, lease names, a MayPlace list under the account's one flatten budget and its fills through one Link's ledger, which lists each fill it refuses for its time)
- **FBC-0lng** Conformance stub: a serving WsScript answers every frame of every connection through a responder, and pushes and closes on demand, with a record augmenting 0025 and 0047 — 2026-11-16 · 75bb3c88 (a serving script, the conformance stub's second kind of WsScript, answers every data frame of every connection through the responder made for that connection, several open at once, and its Pusher sends an open connection unsolicited frames and closes it on demand (decision 0150))
- **FBC-fqv5** A decision record augmenting 0132 and 0148 lands with the QFEX place stages' readings, owner-accepted, before the probe's first place-stage session is built — 2026-11-16 · b2bdf776 (decision 0151 settles the QFEX place stages' thirteen readings of 0132 and 0148 as the owner ruled, production only, cancels inside the drop test only at Ctrl-C or a fill of ours, X and Y counted ended on three post-drop reads, a stop carried to the next run and the caps' values on stdout alone)
- **FBC-be57** QFEX account_reads reads a get_user_trades page with each row's fields present or absent, and a signed GET /user/historic-orders, both only under the probe guard — 2026-11-16 · aa819b77 (QFEX account_reads reads a get_user_trades page with each row's fields present or absent, and a signed GET /user/historic-orders, both only under the probe guard (decision 0132 items 4 and 5))
- **FBC-rpjn** QFEX probe report writer moved from capture.rs into its own report.rs module, with no change in behaviour — 2026-11-16 · a4b3430c (the QFEX probe's report writer (report.md, evidence.json and the privacy-checked outputs) lives in its own report.rs module, moved unchanged from capture.rs, which re-exports it)
- **FBC-t45e** QFEX probe capture scrub for place frames: id members blanked, decimal strings zeroed, symbol placeheld, fee kept as its sign; arm window fixed — 2026-11-16 · 000cea0e (the QFEX probe's place stages scrub their captures member by member, every id and *_id blanked at its length, every number and decimal string zeroed, each fee kept as its sign and every symbol one placeholder, and an arm's window ends at its own deadline alone, never a place's)
- **FBC-c6kw** QFEX probe --place-stages preflight, production and loopback only: flags and fences, same-run discovery, the MDS touch and caps, placing nothing — 2026-11-16 · 87fda797 (the QFEX probe's --place-stages runs its preflight on production's loopback stand-in alone, its flags fenced, the instrument read from this run's /refdata, the MDS touch judged and the caps checked against three minimum sizes, then stops before any account connects, placing nothing)
- **FBC-23ch** QFEX probe places X in drop session one on loopback only, stopping on every condition that applies to X, with leases, the Tee sink, read comparisons, Ctrl-C and a stop marker — 2026-11-17 · e4d84a03 (the QFEX probe's place stages place X in drop session one on loopback only, under the run's namespace and market leases, through a Tee on the journal, with read comparisons after each step, Ctrl-C and every stop that applies to X, and a stop marker the next run must reconcile)
- **FBC-77r8** QFEX probe completes each named account's drop test on loopback only: drop session two, the read admitting X alone, the abrupt drop and a per-account verdict — 2026-11-17 · e8aa3d95 (the QFEX probe's place stages run each named account's whole drop test on loopback only: drop session one, the read admitting X alone, drop session two placing Y and dropping abruptly, the reads after the drop and a verdict per account)
- **FBC-su9i** QFEX probe places stage two's crossing post-only on loopback only, only behind the per-run exact-echo gate and with no other order of ours on any named account — 2026-11-17 · 5fdbb40f (the QFEX probe places stage two's crossing post-only on loopback only, on each named account whose drop test passed, behind the run's exact-echo gate and with no other order of ours open or Unknown on any named account)
- **FBC-4qot** fbc-conformance: a_bootstrap_shows_its_replies_by_kind_only fails when the Setup's Debug prints a function pointer whose address contains 900 — 2026-11-18 · 95d86d00 (the bootstrap's Debug test compares the Setup's Debug with and without its bootstrap, so no address can fail it)
- **FBC-d8uk** QFEX clustered-move benchmark: the kernel-receive-to-write-done tick-to-trade of protective cancels, as Paradex's measures it — 2026-11-18 · aa1df78f (QFEX gets a clustered-move benchmark that measures the tick-to-trade of protective cancels as Paradex's does)
- **FBC-ou9g** QFEX probe places stage two's taker IOC on loopback only and flattens any fill through Exit from every registry under one per-account budget, with the flatten stops — 2026-11-17 · 2d774d2e (the QFEX probe places stage two's taker IOC on loopback only, after each account's crossing session, and flattens any fill of ours through Exit from every registry under one per-account budget, each flatten stop marked not flat)
- **FBC-gisx** QFEX probe: when X's account cannot be read after drop session one, for a reason other than a rate refusal, the run ends with no stop and writes no marker, though X may still rest — 2026-11-18 · 0b76dd65 (the QFEX probe counts X as resting when X's account cannot be read after drop session one, a marked LeftResting stop for the owner's hand cancel whose report says the account was not read)
- **FBC-8mwz** QFEX probe stops the run, marked, when a named account cannot be read after drop session two — 2026-11-18 · 19707e38 (the QFEX probe stops the run LeftResting, marked, when a named account cannot be read after a drop session two that reached its end, said as counted resting, not seen resting)
- **FBC-kllr** QFEX probe drives the MDS touch between the place stages' sessions, so no gap leaves its pings unanswered — 2026-11-18 · 1fbae83b (the QFEX probe drives its MDS touch from the preflight's first touch until the place stages end, between the sessions too, so their pings are answered)
- **FBC-qtjn** QFEX probe: under load a place-stage registry's Start can find the previous registry's market lease still held, which would stop a production run — 2026-11-18 · 8bdd3068 (a dropped lease unlocks its lock file before closing it, so a child spawned while it was held never keeps it from a retake)
- **FBC-8o7a** QFEX probe: X's history reads after drop session one page until a short page, bounded only by a repeated page, so a venue that keeps answering new full pages holds the run open — 2026-11-19 · 2f92e6e1 (the QFEX probe cuts each read of the drop test's history at AFTER_PATIENCE from its start, so endless full pages leave X unjudged instead of holding the run open)
- **FBC-1mvz** fbc-core: a lease test drops a bare File copy of the lock, so a sibling test's fork can keep the lock past its drop and fail the test — 2026-11-19 · c92f349c (the lease test of a copy a non-owner drops releases its parent copy through a HeldLock, so a sibling test's fork cannot keep the lock past its drop)
- **FBC-4ptk** fbc-conformance: a Pusher barrier, a responder's first answer held until another connection's close is recorded, and TCP_NODELAY on accepted sockets — 2026-11-19 · c5e33570 (the conformance stub orders by events: a pusher's barrier, a held first answer, NODELAY)
- **FBC-4plj** QFEX probe stage three pages at size one between places and cancels, with the full report and the run guide, and the loopback-only gate lifted once every stop has landed — 2026-11-19 · 03a1c63f (the QFEX probe runs stage three, answers decision 0132's list and lifts its loopback gate)
- **FBC-9svb** fbc-oms: an order-entry connection epoch's end leaves the foreign view unviewed until a trustworthy resync requested after it, so a foreign order placed during the gap cannot be swept by an instrument cancel-all — 2026-11-19 · fc8f67d2 (an order-entry epoch's end the consumer reports keeps the cancel-all explicit until a later trustworthy resync)
- **FBC-eeb4** fbc-oms: a place or an amend whose Authorization is dropped before submit is never stranded — 2026-11-19 · ff2db527 (an authorization dropped before a gateway takes it over releases its place's orders or its amend's build, and only the handed form is checked at submit)
- **FBC-nwpr** fbc-runtime: an epoch's resync unanswered by a deadline ends the epoch as a drop, so it never waits for places forever — 2026-11-19 · fde0da7e (an order-entry epoch whose resync has not ended by its deadline ends as a drop, counted)
- **FBC-zux3** fbc-oms: a place, batch or amend authorized before a fill moved its market's position is judged again or refused at submit — 2026-11-23 · ccadfffd (a place, batch or amend authorized outside Exit is refused at submit once a fill moved its market's position since its authorization)
- **FBC-5orj** fbc-oms: a resync's open order without a client id that the registry does not hold: the market not seeded while one rests — 2026-11-23 · 8207088f (a resync seeds no market on which its snapshot shows an open order without a client id that no order of ours had, and reports each)
- **FBC-pr6l** Samples' tests: the client-id mint's high-water write gives up after a fixed wall-clock wait, which a loaded test machine can exceed (QFEX probe and Paradex acceptance) — 2026-11-23 · 6592ea0f (in a test build only a client-id high-water write a test holds is bounded by the run's wait, so no sample's test depends on how long the machine takes to write)
- **FBC-h64h** Decision record: the samples' order-safety glue moves into a new library crate, fbc-live (FBC-bddu's record, first of its PRs) — 2026-11-23 · f579a58a (decision record 0155: the samples' order-safety glue moves into fbc-live, a library that depends on no venue crate and reads only its session's shard clock)
- **FBC-umqi** fbc-live: the crate and the link, moved from fbc-examples with its tests, the std clock kept, behind a re-export shim for the QFEX probe — 2026-11-23 · f5bea9b4 (crates/fbc-live holds the samples' link as fbc_live::link, its std clock kept, the Paradex samples use it and the QFEX probe reaches it through a re-export shim)
- **FBC-224w** Decision: how a QFEX market in Exit flattens with no venue reduce-only, since 0110's crossing exits are refused there and FBC-zsfz does not apply — 2026-11-23 · e50623f0 (decision record 0156: on a venue with no reduce-only flag, a crossing intent is one price-capped IOC without it, sized against every order on its side, its remainder cancelled)
- **FBC-y7lq** fbc-live: the link times its sends on its session's shard clock (ExecOrders::now), and the crate reads no other clock — 2026-11-24 · 0dd245ae (fbc-live's link times its sends on its session's shard clock through ExecOrders::now, and the crate's clippy.toml refuses a std clock read)
- **FBC-21g6** fbc-live: FBC-aoh5's classifier of cancels not ours (not_ours), classifying only, with the link's sticky cancels_not_ours_seen — 2026-11-24 · f8dc5614 (fbc-live holds FBC-aoh5's classifier of cancels not ours as not_ours, and the link's cancels_not_ours_seen holds once one is noted)
- **FBC-rq2l** fbc-runtime md_journal a_frame_read_as_the_control_drops_is_journaled_but_reaches_no_codec flakes under coverage instrumentation — 2026-11-24 · d2b05ec2 (fbc-runtime's closed_port released the port it returned, so another test's server could take it; it now holds the port, refused, while the test keeps it)
- **FBC-6r81** fbc-live: mark-aware sizing (0096, 0113), with fbc-core re-exporting rust_decimal::Decimal — 2026-11-24 · ca76eaa6 (fbc-live holds the samples' mark-aware sizing as sizing, and fbc-core re-exports rust_decimal's Decimal)
- **FBC-132g** fbc-live: the sweep of a market's orders of ours, with the rate hold and its resend, for Start, each reconnect and Stop — 2026-11-24 · 020e11eb (fbc-live holds the sweep of a market's orders of ours with the consumer's rate hold, the link gains live_on and is_cancel, and testnet_quote's sweep and Stop delegate to it)
- **FBC-rujq** fbc-live: the positions comparison and its re-read rule (FBC-hpg6, 0094's condition), the read itself left to the consumer — 2026-11-25 · 29fec9c0 (fbc-live holds the samples' positions comparison and its re-read rule as positions)
- **FBC-bddu** Promote the samples' order-safety glue into a library: ExecHandler-to-Registry link, the positions check, the Start sweep, mark-price sizing, the rate-limited cancel retry and the cancel-not-ours detection — 2026-11-25 · 39382aa1 (the QFEX probe routes its sessions through fbc_live::link and the samples' link shim is deleted)
- **FBC-1awz** fbc-live: 0094's stream check and the cumulative-fill check (testnet_quote's unreconciled) move into the library — 2026-11-25 · f1b87c3b (fbc-live holds testnet_quote's stream check as reconcile, and the sample calls it)
- **FBC-mu68** Link: drop a request's items once every item is answered, outcome_of still answering — 2026-11-25 · b21b55b4 (Link::forget drops a request answered in full once an earlier forget took its last note)
- **FBC-2dr2** fbc-live: Link::fill_refusals is bounded or forgotten, so a 24/7 consumer's link does not keep every refused fill for life — 2026-11-25 · 0b53a992 (fbc-live's link hands over and forgets its fill refusals through take_fill_refusals)
- **FBC-o0f0** fbc-live: the link passes each send receipt's placement nonces to Registry::placement_nonce_used — 2026-11-25 · 40f93735 (fbc-live's link records each sent place's placement nonce in the registry)
- **FBC-2cv0** Link: the samples' glue queries an unprotected or Unknown order and runs fbc-oms's Unknown ladder, now that FBC-m8vm built the order query — 2026-11-25 · 00c61000 (fbc-live's link queries unprotected and Unknown orders and runs fbc-oms's Unknown ladder)
- **FBC-6pdo** fbc-oms: a long-running consumer's Registry keeps every terminal order — 2026-11-26 · cc55a366 (fbc-oms's registry forgets a terminal order only at the consumer's retention pass)
- **FBC-7793** fbc-oms: a place or amend is refused on a seeded market while an open order not ours that the caps do not count rests there (FBC-5orj's residual) — 2026-11-27 · 3fd06420 (fbc-oms refuses adding places and amends while an order not ours rests on the market)
- **FBC-yepi** Decision: the QFEX probe may run beside a subaccount of the user its configuration does not name, on the owner's confirmation that it is idle (amending 0144 item 2), and the probe's report says so — 2026-11-29 · 8c04bad3 (record 0159 and the QFEX probe's text on subaccounts the configuration does not name)
- **FBC-ai32** fbc-runtime: the order-entry session's silence alarm, and rotation before a venue's order-entry connection lifetime — 2026-11-29 · 4b2b0634 (fbc-runtime ends a silent order-entry connection as a drop and rotates one before its declared lifetime)
- **FBC-vkju** fbc-oms: an instrument cancel-all authorized before an order-entry epoch's end and submitted after the next authentication passes check_at_submit before the resync — 2026-11-30 · 975dc66b (an instrument cancel-all built before a reported epoch end is refused at submit)
- **FBC-qc6y** QFEX probe: judge trades since an order's send by trade ids new since a read before its session (production ignores start_ts), and read historic-orders as QFEX accepts it — 2026-11-30 · 7fc493e9 (the QFEX probe judges trades by ids new since a session, historic orders from a start)
- **FBC-wwoo** QFEX probe: re-read GET /user/historic-orders until it lists the orders it judges, within a bound, since QFEX's history lags its cancels — 2026-11-30 · 7a6bc78b (the QFEX probe re-reads historic orders until they list its orders, within a bound)
- **FBC-erp4** QFEX probe: the crossing post-only priced --cross-through-bps through the far touch, its fill told maker from taker — 2026-12-01 · 8cf9d6e9 (the QFEX probe prices its crossing post-only through the far touch and tells maker fills)
- **FBC-9sk2** Owner-run QFEX place stages on production under 0148: the run on the primary and a subaccount, its report and three scrubbed fixture slices (0132) — 2026-12-01 · abec8b93 (the owner's QFEX production run of the place stages passed on both named accounts; its three scrubbed slices, report and evidence are committed)
- **FBC-jdj7** QFEX place settlement, fill timing and ExecCaps from the place stages' evidence, on pre-production or on production under 0148 — 2026-12-02 · a1463b2e (QFEX places settle on an exact client id and symbol; fills, caps and suite from captures)
- **FBC-aecm** QFEX order-entry codec for a configuration with no probe mode, tested ahead of admission, for FBC-cnyh to wire into the production factory — 2026-12-02 · accc2447 (QFEX order-entry codec with no probe mode, tested on the stub; the factory builds none)
- **FBC-evge** fbc-venue-qfex: the order-entry codec's resync reads only the trades it needs on QFEX production, which ignores get_user_trades' start_ts — 2026-12-02 · 5c9ac275 (with no probe mode, QFEX resync reads missed fills one order at a time by order_id (0164))
- **FBC-cz6w** QFEX probe: a read-only step sending decision 0164 item 5's per-order get_user_trades read and reporting item 11's counts — 2026-12-03 · f7cbeb44 (the QFEX probe's read-only capture of decision 0164 item 5's per-order trades read)
- **FBC-uply** QFEX probe test the_report_answers_each_item_for_both_accounts fails at some times of day: the mint is seeded from the wall clock — 2026-12-03 · a28590fc (the report test fixes its mint's start, so its digit classes never follow the wall clock)
- **FBC-zqae** QFEX probe: three wording faults in run 5's output (the flatten line after the taker IOC, the taker IOC's ACK time, "shown resting") — 2026-12-03 · 507edefc (the probe's flatten line, the taker IOC's ACK time and "acknowledged by an order event")
- **FBC-beva** QFEX probe: prove the trades-by-order step redraws a never-placed id that the whole read names — 2026-12-03 · 4325f4da (a test proves the trades-by-order step draws again a never-placed id the read names)
- **FBC-qudu** QFEX codec with no probe mode: a test hears the same fill_response twice and the order still goes owing on a short FILLED — 2026-12-03 · 3c758e16 (a test hears one fill_response twice and the short FILLED order still goes owing)
- **FBC-pldq** fbc-oms: a trustworthy resync restores the account's view only once it can show every order not ours placed while the private stream was down — 2026-12-03 · a204c71a (restore the account view only from a trustworthy resync a lag bound after live (0165))
- **FBC-0hkx** Owner-run QFEX read-only capture on production of the per-order trades read (decision 0164 item 11): run FBC-cz6w's step, commit its report — 2026-12-03 · 259bb588 (commit the owner's trades-by-order capture on QFEX production, history sizes blanked)
- **FBC-cnyh** Decision: admit QFEX order entry on production from the place stages' evidence (either environment, 0148): a trustworthy resync with a measured snapshot_lag_bound, and ExecCaps on the production factory (0117, 0132) — 2026-12-04 · 58a91d9b (admit QFEX order entry on production for supervised sessions (production_supervised, 0166))

### Archived tickets: the text of each ticket, from Beads

Each ticket's text as Beads holds it, but for a few passages reworded for this public file.

#### FBC-3bq4 fbc-runtime: a production NonceSource issuing monotonic wall-clock microseconds, journaled and replayed, for a venue whose nonce is a timestamp near server time (Hibachi) — 2026-10-19 · 97de0830

Intent: the library has no production NonceSource; every impl is a test Counting source (crates/fbc-examples/src/testnet.rs:812-814 and the conformance and runtime tests), which is enough for Paradex's NonceScope::None (0054) but not for Hibachi, where every place, modify, cancel, cancel-all and the cancel-on-disconnect arm consumes a nonce. The owner, 2026-10-19 (to the coordinator), asked "while that is going on, can we start implementing hibachi in FBC?" and, to "What should the Hibachi round build now?", chose "MD + signer + runtime prep (Recommended)": "Market data, the md_watch sample, signing parameters, the offline signer, and the runtime's WS auth headers, two-socket session and nonce source. Order entry waits for the cancel-on-disconnect decision." To "Which Hibachi account should the Rust stack use?" the owner chose "Separate account + key (Recommended)": "A new Hibachi account only Rust uses, so nonces, the account-wide cancel-all and rate limits never collide with the Java instances."

Hibachi facts it must respect:
- Docs (api-doc.hibachi.xyz Signing > Nonce): a ms or microsecond Unix timestamp within +-15 s of server time, unique per account (the intro says per sub-account); no monotonic rule; modify needs a new unique nonce; /exchange/utc-timestamp returns server time (Java: seconds or ms).
- Java (HibachiBroker.java:63-76): an AtomicLong seeded from currentTimeMillis()*1000, next = max(wall-micros, prev+1), strictly increasing within a process, not persisted; the venue rejects a reuse with "Invalid input: Nonce already used"; the max() fixed same-millisecond BUY+SELL collisions.
- Declaring monotonic wall-clock microseconds (NonceScope::PerAccountMonotonic, crates/fbc-core/src/caps.rs:598-607) is conservative and satisfies the docs' rule. With the owner's separate account there is no Java nonce history to stay above; one process per account still holds because cancel-all is account-wide and rate limits are per sub-account (0007's reasoning restated by the research, not changed here).
- Every reservation is already journaled by the order-entry session (one Nonce record per value, crates/fbc-runtime/src/exec_session.rs:43) and replay reads them back (EncodeCtx), so replay never consults the clock.

The NonceSource trait is crates/fbc-core/src/codec.rs:750 (reserve(len) -> NonceBlock). The +-15 s window is the venue's documented value passed in by the caller, not a runtime default. Sources (2026-10-19 read-only research round): the public Java library github.com/FueledByChai/FueledByChaiTrading (commons/hibachi-common-api, implementations/*/hibachi-*), the public SDK github.com/hibachi-xyz/hibachi_sdk at 14a76b9 (python/hibachi_xyz), https://api-doc.hibachi.xyz/ and docs.hibachi.xyz, and the owner's private notes. Fixtures are hand-built from these shapes (SYNTHETIC, 0009): never a recorded production frame, a credential or an account id. No test or agent sends anything to Hibachi. Decisions: 0006, 0007, 0016, 0054.

**Done when:** Done when fbc-runtime has a NonceSource over an injected wall clock whose tests show nonces of a block increasing in item order, every nonce above every earlier one when the clock stalls or steps back, a source built from the last nonce an earlier journal holds never reissuing one, and a clock fallen further behind its last nonce than the caller's window refused (an error the session surfaces, never a nonce outside the window), and an exec-session test journals this source's nonces and replays them byte-identically without the clock.

#### FBC-tnsf fbc-runtime: an order-entry session over every connection plan_exec plans, one ExecCodec routing each stream's frames and effects — 2026-10-20 · 022a77e1

Intent: FBC-oaz's ExecSession (decision 0052) drives exactly one order-entry connection and refuses a plan of more (ExecSessionError::Endpoints). Paradex order entry is one WebSocket, but a venue whose order entry and account events arrive on separate connections (Hibachi's trade and account streams) plans two, and VenueFactory::plan_exec returns a Vec. This ticket lets one session drive every planned endpoint: one connection number, epochs and pacing per endpoint, one ExecCodec for the account, each frame decoded with its own stream, a codec's Send or Reconnect routed to the endpoint whose stream it names, and on_open called per endpoint's epoch with exactly the nonces it asks for. Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack). Serves BT-402. Decisions: 0002, 0014, 0023.

**Done when:** Done when tests in crates/fbc-runtime/tests/ run the conformance toy's order-entry codec planned on two endpoints against local WebSocket servers and show each endpoint's on_open called once per its own epoch with exactly the nonces asked for, a frame written to the endpoint its effect names, a drop of one endpoint reconnecting it through the pacing while the other's epoch stays open, and events of both stamped in one ingest order.

#### FBC-j8a4 fbc-runtime src/auth: a WebSocket handshake carries the venue's credential headers (Hibachi's Authorization: &lt;apiKey&gt;), redacted from the journal, logs and errors, with a decision record (review path) — 2026-10-20 · ff669ef4

Intent: Hibachi's private sockets cannot connect today. fbc-runtime's WebSocket upgrade sends only Host, Connection, Upgrade and the Sec-WebSocket headers (crates/fbc-runtime/src/ws.rs:42-57) and ExecEndpoint is only {stream, url} (crates/fbc-core/src/venue.rs:243-247), so no codec can add a credential header to an opening handshake. The owner, 2026-10-19 (to the coordinator), asked "while that is going on, can we start implementing hibachi in FBC?" and, to "What should the Hibachi round build now?", chose "MD + signer + runtime prep (Recommended)": "Market data, the md_watch sample, signing parameters, the offline signer, and the runtime's WS auth headers, two-socket session and nonce source. Order entry waits for the cancel-on-disconnect decision." To "Which Hibachi account should the Rust stack use?" the owner chose "Separate account + key (Recommended)": "A new Hibachi account only Rust uses, so nonces, the account-wide cancel-all and rate limits never collide with the Java instances."

Hibachi facts it must respect: /ws/account and /ws/trade on api.hibachi.xyz need a raw "Authorization: &lt;apiKey&gt;" handshake header (no Bearer, no request signature) plus ?accountId=&lt;id&gt;&hibachiClient=&lt;tag&gt; in the URL; /ws/market is anonymous (SDK api_ws_trade.py:162-169, api_ws_account.py:114-117; Java HibachiWebSocketClient.java:14-46). Hibachi does not answer pongs reliably, so Java disabled its lost-pong watchdog (setConnectionLostTimeout(0)).

Design points for the record: the endpoint names which credential goes in which header and the value comes from Secrets, never from config or a URL; the header is sent on every connection and reconnect, through SOCKS5 as well; the journal, logs and errors carry it only as a redacted span (0024's HMAC span hashing, 0028's named credentials); whether the accountId in the URL is redacted too (it is private account data, 0009) is settled in the record. Placement: the header code lives under crates/fbc-runtime/src/auth, which .loop.toml's review_paths pattern crates/*/src/auth already covers (its comment names runtime header injection), so the PR waits for the owner. FBC-96h (zeroing credential-bearing outbound bytes) stays deferred and separate. Synthetic credentials only. Sources (2026-10-19 read-only research round): the public Java library github.com/FueledByChai/FueledByChaiTrading (commons/hibachi-common-api, implementations/*/hibachi-*), the public SDK github.com/hibachi-xyz/hibachi_sdk at 14a76b9 (python/hibachi_xyz), https://api-doc.hibachi.xyz/ and docs.hibachi.xyz, and the owner's private notes. Fixtures are hand-built from these shapes (SYNTHETIC, 0009): never a recorded production frame, a credential or an account id. No test or agent sends anything to Hibachi. Decisions: 0009, 0024, 0028.

**Done when:** Done when a runtime test against a local WebSocket server shows a planned endpoint's credential header sent on the upgrade request of its first connection and of a reconnect (a synthetic key), a market-data socket still sends none, a test finds the synthetic key in none of the journal's bytes, log lines or errors of those handshakes (each carries a redacted span), the header code lives under crates/fbc-runtime/src/auth with scripts/check.sh's placement check passing, and a new decision record states the design.

#### FBC-j9xw QFEX public market-data adapter: factory, BBO, depth snapshots and trades — 2026-10-20 · abfd471e

Start the QFEX venue in an isolated public-data slice while Hibachi is developed separately. Implement a sans-IO VenueFactory/MdCodec for the documented public MDS WebSocket; keep order entry unavailable until a separate ticket proves authentication, command outcomes, resync and safety behavior. Add the QFEX backlog story and a decision updating venue sequencing.

**Done when:** A fixture-driven test proves planned subscriptions, exact BBO and 20-level depth snapshot decoding, trade side and timestamp decoding, rejected malformed/off-grid frames with no emitted events, and read-only factory capabilities. scripts/check.sh passes.

#### FBC-nknd Publish the reviewed QFEX adapter through a linear replacement PR — 2026-10-20 · 40c27c28

PR #190 has a reviewed, locally checked and CI-green QFEX adapter tree, but the repository allows rebase merges only and GitHub refused to rebase its published history. Rebuild the exact tested tree from current main on a fresh ticket branch without rewriting or force-pushing PR #190. Preserve FBC-j9xw provenance and link the replacement PR.

**Done when:** A new linear ticket branch has the same tree as PR #190 head bbc2777f, an exact-head clean review and successful scripts/check.sh CI, and a rebase merge on main. Both this publication ticket and FBC-j9xw have naming commits on main and reconcile cleanly.

#### FBC-5uk fbc-oms and fbc-venue-paradex: venue-initiated fills (liquidation, transfer, settlement, block trade) reach inventory as the owner decides — 2026-10-20 · 8d4f7922

Intent: Paradex's FillEvent carries a fillType (FILL, LIQUIDATION, UNWIND_TRANSFER, SETTLE_MARKET, RPI, BLOCK_TRADE; paradex_1_0.xml at the commit 0022 cites), and a transfer has no seq. A venue-initiated fill carries no client id of ours, so under I4 it would be flagged and not counted while the venue's position moves: a desync. How such fills reach inventory is the owner question OQ-venue-fills; this ticket is blocked until it is answered.

Scope: as the answer decides, in fbc-oms and in how FBC-uiy's decoder reports such fills (fbc-core gains a fill-origin field only if the answer needs one, with every fixture updated).
Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack).

Decides, in a new decision record augmenting 0005: the owner's answer.

Serves BT-402. Decisions: 0004, 0005, 0022.

**Done when:** Done when a test in crates/fbc-oms/tests/ applies a hand-built Paradex LIQUIDATION fill and a position transfer for the account's market and shows inventory and the venue's position agreeing afterwards as the owner's answer to OQ-venue-fills and its record define, with no desync reported.

#### FBC-e3g7 QFEX instrument discovery from public /refdata — 2026-10-20 · 4609d40f

Replace Qfex::discover NoDiscovery with a public GET /refdata HttpPlan. Parse every active perpetual into a complete InstrumentSpecDraft using documented tick_size, lot_size, base/quote/margin assets, min/max quantity and status; state the Java-era ticker rule from verified QFEX symbols. Keep private account data out.

**Done when:** Hand-built public refdata fixtures prove exact grids, quantities, assets, status mapping, missing-field refusal and alias resolution; focused tests and scripts/check.sh pass.

#### FBC-x7e5 Publish QFEX discovery through a linear replacement PR — 2026-10-21 · d3b4fdcb

PR #193 contains the reviewed FBC-e3g7 public /refdata discovery implementation, but main advanced through PR #194 and GitHub refused the sanctioned rebase-only branch update because docs/decisions/README.md conflicts. Rebuild the discovery commits from current main on a fresh claimed ticket branch without force-pushing or rewriting #193; preserve FBC-e3g7 provenance, resolve the decision index with 0118 and 0120, and link a replacement PR.

**Done when:** A fresh linear ticket branch from current main contains the FBC-e3g7 discovery proof and both decision-index entries 0118 and 0120; focused tests and full scripts/check.sh pass on its final source; exact-head Codex review and independent review/CI gate the replacement PR; both publication and FBC-e3g7 naming commits land on main and reconcile cleanly.

#### FBC-e3jy QFEX market-data live capture: validate cadence, snapshot semantics and trade IDs — 2026-10-20 · 7f45042d

The first public adapter uses documentation-shaped fixtures. QFEX documents BBO as pulsed but gives no interval; it documents level2 as 500 ms and sends UUID trade IDs while MdEvent::Trade currently accepts only u64. Capture scrubbed public MDS frames and verify BBO cadence, level2 full-window replacement, sequence behavior and trade identity. Reconcile any mismatch in capabilities/codec and decide how to preserve UUID trade IDs without venue-name branches in core.

**Done when:** A recorded public capture and fixture tests establish BBO cadence, level2 replacement and sequence behavior; QFEX trade IDs retain usable identity or a documented core decision explains the representation; scripts/check.sh passes.

#### FBC-38r7 Publish linear QFEX capture replacement after merged prerequisites — 2026-10-21 · adebf5ac

PR #192 for FBC-e3jy cannot be rebased by GitHub after merged FillOrigin and QFEX discovery. Publish a linear replacement from current main, preserving FBC-e3jy implementation and proof provenance, and resolve the decision index conflict without changing decision 0016.

**Done when:** Replacement PR has the FBC-e3jy capture, TradeId, and review fixes; decision index is correct; focused and full checks pass on final source; old PR is closed as superseded.

#### FBC-m63n Model account-wide cancel-on-disconnect truthfully in venue caps and runtime — 2026-10-21 · 472b6423

QFEX documents that a connection with cancel-on-disconnect armed cancels every open order for the account if that connection drops, including orders from other connections. Current CancelOnDisconnect::PerConnection with covers_open_orders describes orders placed on that connection plus orders already open when armed, not the ongoing account-wide scope. Add a distinct capability or other explicit model; make runtime, OMS safety gates, conformance and simulator honor its scope and rearm behavior. Do not infer account exclusivity or promote QFEX order entry until this is proven.

**Done when:** A decision record, core capability tests, runtime/conformance fault tests and simulator tests prove that disconnecting an armed QFEX-style connection cancels orders opened through other connections after arming, while reconnect requires a new arm and no scope is silently widened.

#### FBC-ytxo Publish account-wide COD on linear main with decision 0121 — 2026-10-21 · 93df881e

PR #195 for FBC-m63n cannot use the sanctioned rebase-only refresh after main gained FBC-5uk decision 0120 (FillOrigin), QFEX decisions 0118/0119, and the published branch has a conflicting decision index. Rebuild the FBC-m63n implementation from current main on a fresh claimed ticket branch without rewriting or force-pushing #195. Renumber the unmerged account-wide COD decision and all its references to 0121, preserve main decisions, prove FillOrigin/COD integration, and link the replacement PR. Keep order-entry readiness Record; no live provider action.

**Done when:** A fresh linear branch from current main contains nonempty FBC-m63n and publication naming commits, the accepted FillOrigin decision 0120 and COD decision 0121 with a clean index; focused integration tests and full scripts/check.sh pass on final source; exact-head review and independent review/CI gate its draft replacement PR; both naming commits eventually land on main and reconcile.

#### FBC-q3cj docs/PRODUCT_BACKLOG.md: Epic F Hibachi with its stories: market data, the offline signer, runtime prerequisites, and order entry gated on the cancel-on-disconnect probe — 2026-10-22 · afc35369

Intent: decision 0016 orders Hibachi (fbc-venue-hibachi) after Paradex order entry has traded live, which it did on 2026-10-17/18, but docs/PRODUCT_BACKLOG.md has no Hibachi epic (its epics are A-E). This docs-only ticket adds "Epic F: Hibachi" with four stories in the file's format (Status, User story, Acceptance criteria), so the Hibachi tickets have stories to serve.

The owner, 2026-10-19 (to the coordinator), asked "while that is going on, can we start implementing hibachi in FBC?" and, to "What should the Hibachi round build now?", chose "MD + signer + runtime prep (Recommended)": "Market data, the md_watch sample, signing parameters, the offline signer, and the runtime's WS auth headers, two-socket session and nonce source. Order entry waits for the cancel-on-disconnect decision." To "How do we settle Hibachi's cancel-on-disconnect, which decision 0058 still refuses?" the owner chose "Probe only": "Skip asking. Rely on a supervised probe's evidence for the record." To "Which Hibachi account should the Rust stack use?" the owner chose "Separate account + key (Recommended)": "A new Hibachi account only Rust uses, so nonces, the account-wide cancel-all and rate limits never collide with the Java instances." To "First Hibachi market for Rust?" the owner answered "ETH" (the other options offered, and why, are in the owner's private notes).

The stories:
- BT-601 Hibachi market data: discover from /market/exchange-info (contractId as native_id, the book granularity as quote_grid), the anonymous /ws/market JSON feed (orderbook Snapshot/Update with no sequence numbers on a 250 ms pulse, ask_bid_price, trades, mark_price, funding_rate_estimation (settled hourly in the venue's history against its docs' eight hours, the rate's meaning unconfirmed, FBC-204c), spot_price), exec: None, and the md_watch sample on ETH first. Coordinator default the owner was told and did not object to (2026-10-19): Hibachi's MM-partner-only book topic (said to be MM-partner only) stays OUT of this public repository until its entitlement is clear.
- BT-602 the offline Hibachi signer: ECDSA secp256k1 over SHA-256 of the big-endian pack (40 bytes for a limit order), 65-byte r||s||v with v in {0,1}, cancels and cancel-all signed too, golden vectors from the Java library and the docs' worked example. Coordinator default the owner was told and did not object to (2026-10-19): ECDSA secp256k1 signing only at first (the Java library's scheme; HMAC later if ever).
- BT-603 runtime prerequisites for a two-socket venue: WebSocket handshake credential headers with journal redaction, one order-entry session over Hibachi's trade and account sockets (FBC-tnsf), and a production NonceSource issuing monotonic wall-clock microseconds.
- BT-604 Hibachi order entry, gated: its first criterion is the owner-run cancel-on-disconnect probe on the separate account and a merged record superseding 0058's Hibachi sentence from its evidence; ExecCaps, the private codecs, conformance and the acceptance run follow. Coordinator default the owner was told and did not object to (2026-10-19): no public Hibachi testnet is confirmed, so the cancel-on-disconnect probe is planned as an owner-run, supervised, minimum-size post-only order on Hibachi MAINNET from the separate account unless the owner obtains testnet access. Decision 0058's refusal of venues without per-connection cancel-on-disconnect stands for Hibachi order entry until a new record, based on the probe's evidence, supersedes its Hibachi sentence.

Cite Java and SDK facts by file in the criteria, never a credential or an account id. Sources (2026-10-19 read-only research round): the public Java library FueledByChaiTrading (github.com/FueledByChai/FueledByChaiTrading; commons/hibachi-common-api, implementations/*/hibachi-*), the public SDK github.com/hibachi-xyz/hibachi_sdk at 14a76b9 (python/hibachi_xyz), https://api-doc.hibachi.xyz/ and docs.hibachi.xyz, and the owner's private notes. Fixtures are hand-built from these shapes (SYNTHETIC, 0009): never a recorded production frame, a credential or an account id. No test or agent sends anything to Hibachi. Decisions: 0016, 0058, 0080, 0009.

**Done when:** Done when docs/PRODUCT_BACKLOG.md has an 'Epic F: Hibachi' section with stories BT-601 to BT-604 in the file's heading format, each with a user story and acceptance criteria (BT-604's first criterion a merged record superseding 0058's Hibachi sentence from the owner-run probe's evidence, before any order-entry ticket), scripts/reference-check.sh passes, and once the PR has merged the Hibachi tickets carry their story labels (story:BT-601 market data and md_watch, BT-602 the signer, BT-603 the runtime tickets, BT-604 the probe, the record and the order-entry tickets) with reference-check passing again.

#### FBC-n35m fbc-core and fbc-book: a side-aware book window and a one-side clear, so a venue whose book Update bounds or clears one side never prunes the other — 2026-10-23 · a7715d6f

Intent: Hibachi's orderbook Update frames carry a window per side (each side's startPrice and endPrice, levels outside them removed before the listed levels apply) and may send one side as null to clear it, an absent side being malformed (BT-601 in docs/PRODUCT_BACKLOG.md, Hibachi's WebSocket market docs; Java HibachiQuoteEngine.java onOrderBookUpdate and pruneOutsideWindow). The common contract cannot say this: fbc-core's MdEvent::Window has no BookSide and bounds both sides at once, fbc-book's L2Book::set_window prunes the bid and ask maps together, and no event clears only one side, so mapping a one-sided Update onto Window deletes valid levels on the other side, while omitting it leaves stale levels that can become the touch (Codex r4323052671 on PR #186, FBC-q3cj). This ticket adds to MdEvent, under a new decision record, a window or prune of one side to a price range (an inverted range refused, as Window's is) and a clear of one side, each carrying inst and book, applied to the book and to a snapshot in progress as set_window is, and leaving the other side, any both-sides window and the book's state as they were; Window keeps its both-sides meaning for the venues that use it (Binance partial depth). The record decides whether the one-side event keeps Window's 'outside is unknown' meaning or is a stateless prune after which the side reads as any side reads (a price better than its touch empty, one past its deepest level unknown): the first would make a price better than a side's touch unknown, so fbc-sim would refuse a simulated order that improves the touch. The codec standing in with zero-quantity Levels was rejected: a level that only left a side's window is unknown, not emptied, and fbc-sim's engine reads a level set to zero as public cancels ahead of a simulated order (SimEngine::level_changed, QueueModel::level_cancel_wide). Every router of book events handles both new events, several having a fallback arm that would silently drop a new variant: fbc-book Books::apply, fbc-runtime books.rs book_of (which feeds 0039's end_epoch), fbc-sim engine.rs on_market and book_of, fbc-conformance's suite/continuity.rs and suite/book_channels.rs, and md_watch's watch.rs. No journal format change: fbc-journal records frames, never MdEvent, and decoder replay decodes them again. Decisions: 0003, 0006, 0014, 0039.

**Done when:** Done when a new decision record in docs/decisions (listed in its README) states the side-aware window and one-side clear, MdEvent and fbc-book's L2Book carry them, a test shows a window on one side prunes only that side, a one-side clear empties only that side and leaves the book valid, and the both-sides Window keeps its current behaviour, a prune of one side in a snapshot in progress prunes only that side there and an inverted range is refused, a test shows what L2Book::level reads on a pruned or cleared side as the record states, L2Book::canonical_bytes writes any per-side window or clear state the record keeps, its layout version raised from 1 when the layout changes, and a test shows two books differing only in a one-side window or clear serialize differently (so decoder replay's byte-identical book proves what it claims, 0006), crates/fbc-runtime/tests/md_books.rs shows MdBooks routes each event to its (instrument, BookId) only and counts it as feeding that book so an epoch's end gaps it (0039), an fbc-sim test shows a level a prune or a clear removes moves no simulated order in its queue under any bracket, fbc-conformance's continuity and book_channels checks and md_watch treat both as events of their book, and scripts/check.sh passes (the codec that emits them, FBC-2kmp, proves decoder replay of them).

#### FBC-zar InstrumentSpec gains signing params and a session calendar — 2026-10-23 · 4675b223

Intent: finish design §4.4's InstrumentSpec. FBC-4 landed every field except signing (Option&lt;SigningParams&gt;: the per-instrument values a venue signer needs, such as Hibachi's contract id and decimals or a GRVT asset id) and sessions (Option&lt;SessionCalendar&gt;: when an instrument trades, for FX and stock perps that close, such as Hibachi's FX weekends). Their shape depends on the first signer and the first venue with sessions, so they were left out rather than guessed. Add both as mandatory fields (no Default), with SessionCalendar answering whether an instrument trades at a WallNs. Serves BT-102. Decisions: 0003, 0004.

**Done when:** Done when InstrumentSpec has signing and sessions fields with no Default, a unit test proves SessionCalendar reports open and closed instants across a closed window (a weekend), across a close that never reopens (open before it, closed at and after it) and around an earliest open (closed before it, open at it), and the synthetic spec in crates/fbc-core/tests/instrument_spec.rs declares both.

#### FBC-e5bd Share QFEX trade rate budgets across primary and subaccounts — 2026-10-22 · c0531e40

QFEX documents two EMA rate buckets per user across API keys and WebSocket connections, including the selected primary account and subaccounts. Core LimitScope::Account and separately constructed RateLimiters can give each AccountKey an independent budget. Add an explicit shared user scope or a fail-closed equivalent so QFEX general and cancel traffic from every account of one provider user is charged together. Preserve isolation between different provider users and the consumer-configured SafetyReserve. This is a prerequisite to promoting FBC-lqa8 beyond Record. Official source: https://docs.qfex.com/websocket/rate .

**Done when:** Synthetic multi-session tests prove primary and two subaccounts under one provider user share general/cancel budgets even with distinct AccountKeys/API keys, separate users stay isolated, SafetyReserve and RateLimited handling remain correct, and scripts/check.sh passes.

#### FBC-jyyl fbc-venue-hibachi: crate skeleton, factory and config, discover from /market/exchange-info into InstrumentSpec, VenueCaps with exec: None and Readiness::Record, every value cited — 2026-10-25 · 11e204f3

Intent: the first Hibachi crate, market data only, on the fbc-venue-binance-usdm template (caps.rs with exec: None and Readiness::Record, config.rs, discover.rs). The owner, 2026-10-19 (to the coordinator), asked "while that is going on, can we start implementing hibachi in FBC?" and, to "What should the Hibachi round build now?", chose "MD + signer + runtime prep (Recommended)": "Market data, the md_watch sample, signing parameters, the offline signer, and the runtime's WS auth headers, two-socket session and nonce source. Order entry waits for the cancel-on-disconnect decision." To "First Hibachi market for Rust?" the owner answered "ETH".

Hibachi facts it must respect:
- Hosts: market-data REST https://data-api.hibachi.xyz, trading REST https://api.hibachi.xyz; /ws/market is on the data host and anonymous (Java HibachiConfiguration.java:64-75; SDK helpers.py DEFAULT_*_URL). The testnet hosts are unconfirmed (docs' variables name api-staging, Java api-test), so config takes the base URLs; no test reaches any of them.
- Discover: GET /market/exchange-info, futureContracts[] (Java also accepts contracts[]): id (the contractId the signer packs) -> native_id VenueNativeId::Number; symbol such as ETH/USDT-P; underlyingDecimals and settlementDecimals -> SigningParams (FBC-zar); tickSize -> price_grid; stepSize, minOrderSize, minNotional; status, a required ContractStatus of LISTED|PRE_OPEN|LIVE|PAUSED|CLOSED, none of them described (Hibachi Market API spec, https://hibachi-docs.redocly.app/marketapi/market); orderbookGranularities; marketOpen/Close; maintenanceWindow[] and maintenanceStatus (Java HibachiRestApi.java:286-435; api-doc.hibachi.xyz Exchange Listings).
- Status, explicit and conservative (BT-601; Codex r4350290598 on PR #186): only LIVE is TradingStatus::Trading; LISTED, PRE_OPEN, PAUSED and CLOSED are each TradingStatus::Halted, never PostOnly, ReduceOnly or Delisted on a guess at a state the spec does not describe (Hibachi's FX trading docs, https://docs.hibachi.xyz/hibachi-docs/trading/fx-trading, say a pair's weekend halt "transitions to PAUSED"). A contract whose status is absent or null refuses the answer as missing, and any other value, matched exactly, as malformed, as fbc-venue-binance-usdm's and fbc-venue-qfex's discover.rs refuse an undocumented status; marketOpenTimestamp and the session calendar never make a contract Trading. While the answer's exchange-level status is anything but NORMAL (the spec lists SCHEDULED_MAINTENANCE and UNSCHEDULED_MAINTENANCE; the SDK's types.py comment says NORMAL or MAINTENANCE), every contract is Halted. fbc-oms's ExecutionPlanner plans no place or amend on a market whose status, in the PlanVenue the consumer passes it, is Halted, and still plans its cancels (src/gates.rs venue_refusal, called only from src/planner.rs; 0111); a command authorized through the registry directly is not checked against status, and discovery's status is a snapshot nothing in this ticket refreshes: FBC-1632 re-reads it (Reviewer B RB186F-3 on PR #186). The SDK keeps status as a str (types.py) and Java stores it without reading it (HibachiRestApi.java parseContract), so neither is a precedent.
- The raw tick is absurdly fine (SOL 1e-7), so the quoting grid is the finest orderbookGranularity at or above tickSize (Java HibachiRestApi.java:362-371, HibachiRestApiTickTest.java:17-24): quote_grid is that granularity, never the raw tick (parameters expressed in raw ticks come out far too small on Hibachi).
- Sessions: FX contracts trade 24/5 (halted Friday 17:00 ET to Sunday 17:00 ET, docs fx-trading.md) and maintenance windows exist (one seen 18:00-20:00 UTC 2026-06-02), so InstrumentSpec.sessions comes from FBC-zar's SessionCalendar; ETH is always open.
- The orderbook is aggregated (BT-601; Reviewer B RB186F-2 on PR #186): the WS market docs (https://hibachi-docs.redocly.app/wsapi/market) take optional granularity and depth per orderbook subscription and refer to REST /market/data/orderbook, whose depth the SDK bounds to 1 to 100 (api.py get_orderbook); FBC-2kmp subscribes at the quote grid with the depth of a required config key this ticket adds, so the levels are buckets of the quote grid while orders rest on tickSize, which no capability says yet (FBC-jwn9 adds one); meanwhile the orderbook BookCaps declares max_depth as the configured depth, windowed: true and QueueModelQuality::BracketOnly.
- parse_fbc_common_symbol: X/USDT is X/USDT-P (the rule already written in crates/fbc-core/src/venue.rs:541).
- MdCaps declared here with a source on every value (0003): Encoding::Json; the orderbook channel Cadence::Pulsed at Hibachi support's 250 ms (2026-05-27; the measured wire lag is in the owner's private notes), cited, or Cadence::Unknown if the owner judges decisive the disagreement of the owner's capture of the public feed, 2026-10-22, which showed a steady venue tick a little slower than that (its measurements are in the owner's private notes, never here), never a value measured from the capture (Codex r4350290563 on PR #186), and Continuity::Unsequenced (no sequence numbers; Java HibachiQuoteEngine.java:78-106); FundingCaps { source: FeedSource::Stream (funding_rate_estimation), interval_reported: false, next_time_reported: false until a fixture shaped after evidence pins nextFundingTimestamp's unit }, MdCaps carrying no funding interval, which is InstrumentSpec::funding's (the Funding bullet below); ts_precision honest per BT-601 (ms on the book, s on trades, none on ask_bid_price and mark_price). FBC-2kmp (the codec) may correct a value with evidence.
- Funding (BT-601; Codex r4350290583 on PR #186): Hibachi's trading docs (https://hibachi-docs.redocly.app/docs/trading) say funding is paid every eight hours (00:00, 08:00, 16:00 UTC), with the rate's formula over that period and a -10% to 10% limit that names no interval. The public settled history, GET /market/data/funding-rates?symbol=ETH%2FUSDT-P on the market-data host (not in the published Market API spec; contractId, fundingTimestamp in epoch seconds, fundingRate and indexPrice, as Java's FundingSources.java reads them), read by the owner on 2026-10-22, lists consecutive settlements, each on the UTC hour and 3600 s after the one before; Java market-data-collector FundingSources.java derives hourly from the same spacing. Its first page (offset 0) did not end at the latest settlement, so nothing here reads the current rate from it. The crate states the settlement interval as one hour (a constant cited to that history and FundingSources.java), records the docs' eight hours as contradicted, and pins it with a hand-built SYNTHETIC funding-rates fixture in fixtures/hibachi/rest and a test deriving the interval from consecutive settlements. What a record's fundingRate, and the stream's estimatedFundingRate, is a rate FOR (per hour, or an eight-hour rate settled in hourly slices) is not shown, and Java reads it both ways (HibachiQuoteEngine.java onFundingRateUpdate divides the estimate by a default of 8 h; FundingSources.java annualizes each settled rate as hourly). FundingSpec::Known carries a cap per interval and MdEvent::Funding's rate_e12 is per interval (fbc-core instrument.rs, event.rs), so each perpetual's funding is FundingSpec::Unknown until FBC-204c records the owner's evidence.
- No Hibachi's MM-partner-only book topic anywhere. Coordinator default the owner was told and did not object to (2026-10-19): Hibachi's MM-partner-only book topic (said to be MM-partner only) stays OUT of this public repository until its entitlement is clear.
- A venue crate depends only on fbc-core and protocol crates (scripts/check-deps.sh, 0017 licence gate).

Fixtures: fixtures/hibachi/rest/ with a hand-built exchange-info response (SYNTHETIC, a README citing each field's source) holding ETH/USDT-P (LIVE), an FX contract (EUR/USDT-P) and a contract in each non-live status (LISTED, PRE_OPEN, PAUSED, CLOSED), with variants for a contract status absent, null and undocumented and for each exchange-level maintenance status, and a hand-built funding-rates response whose consecutive settlements are 3600 s apart, each on the UTC hour. Needs FBC-zar merged first (same lane). Sources (2026-10-19 read-only research round): the public Java library github.com/FueledByChai/FueledByChaiTrading (commons/hibachi-common-api, implementations/*/hibachi-*), the public SDK github.com/hibachi-xyz/hibachi_sdk at 14a76b9 (python/hibachi_xyz), https://api-doc.hibachi.xyz/ and docs.hibachi.xyz, and the owner's private notes. Fixtures are hand-built from these shapes (SYNTHETIC, 0009): never a recorded production frame, a credential or an account id. No test or agent sends anything to Hibachi. Decisions: 0003, 0004, 0015, 0016, 0017.

**Done when:** Done when crates/venues/fbc-venue-hibachi builds in the workspace with a VenueFactory whose caps(cfg) declares exec: None and Readiness::Record with a source comment on every value, tests in its tests/ decode the hand-built fixtures/hibachi/rest exchange-info fixture into InstrumentSpecDrafts (ETH/USDT-P with native_id its contract id, price_grid its tickSize, quote_grid the finest orderbookGranularity at or above tickSize (one fixture contract whose finest qualifying granularity is coarser than its tickSize gets that granularity, and one listing its tickSize among its granularities gets a quote grid equal to its price grid, and one with no granularity at or above its tickSize (none listed, malformed, or all finer) is refused with a typed error or quoted on its tickSize as Java's HibachiRestApi.resolveEffectiveTickSize does, as the crate docs state), size_step, min_size and min_notional from stepSize, minOrderSize and minNotional (never a placeholder), signing params and an FX weekend session calendar from FBC-zar's fields), map each contract's status conservatively, as this ticket's notes give BT-601 [2] at 6cf9d751 verbatim (ETH/USDT-P's LIVE to TradingStatus::Trading; a fixture contract in each of LISTED, PRE_OPEN, PAUSED and CLOSED to Halted; every contract to Halted while the exchange-level status is anything but NORMAL, a fixture in each of SCHEDULED_MAINTENANCE and UNSCHEDULED_MAINTENANCE; a contract status absent or null refusing the answer as missing, and an undocumented one, matched exactly so a lowercase live is refused too, as malformed naming status, never read as trading; marketOpenTimestamp and the session calendar never making a contract Trading), read each contract's marketCloseTimestamp and marketOpenTimestamp as decimal Unix seconds, closing the contract's session calendar from an advertised close on and before an advertised open (a fixture LIVE contract with a close, its calendar closed from that instant on; one with both null and one with both absent, advertising nothing; a close in milliseconds, so after 2100-01-01 UTC read as seconds, and one not a number each refusing the answer as malformed naming the field), state each perpetual's funding as FundingSpec::Unknown until FBC-204c records the owner's evidence, with the crate's one-hour settlement interval a constant cited to Hibachi's settled funding history and Java's FundingSources.java, the redocly trading page's eight hours noted as contradicted by the settled history and by docs.hibachi.xyz's Funding page (hourly payments), both pages cited, and a test showing the hand-built SYNTHETIC funding-rates fixture's consecutive settlements (fundingTimestamp in epoch seconds, each on the UTC hour) spaced by that constant, declare FundingCaps { source: Stream, interval_reported: false, next_time_reported: false } with no funding interval in MdCaps and the orderbook cadence as Hibachi support's 250 ms or Cadence::Unknown, never a value measured from the owner's capture, declare Encoding::Json, the orderbook channel's Continuity::Unsequenced and a ts_precision no finer than the coarsest exchange timestamp the streamed frames carry (unless a decision record gives each topic its own), each cited (Java HibachiQuoteEngine.java; 0003, 0015), take the orderbook depth from a required venue config key in whole levels with no default, refused when absent or outside 1 to 100 (the SDK's api.py get_orderbook bound), and declare the orderbook channel's max_depth as that depth, windowed: true and queue_model: QueueModelQuality::BracketOnly, each cited, the crate docs stating that its levels are buckets of the subscription's granularity, the quote grid, while orders rest on the finer tickSize (BT-601; FBC-jwn9 adds the capability that says so), refuse a contract missing a required field, map X/USDT to X/USDT-P, and scripts/check-deps.sh and the licence gate pass.

#### FBC-ywjb Build QFEX WebSocket RateLimited budget-feedback foundation — 2026-10-25 · ade60bb4

Implement a standalone QFEX RateLimited classifier and redaction helper plus a generic runtime effect that holds the shared provider-user general or cancel budget for the retry hint. Only an unambiguous echoed operation selects one bucket; absent or ambiguous echoes hold all frame budgets. The effect carries no RPC identity and cannot settle or retry a sent command. This foundation is separately reviewable while the private QFEX codec remains on draft FBC-lqa8. FBC-lqa8 must integrate the helper into actual private decoding and inbound redaction, bind its explicit provider-user limiter, and verify scaled wire charges before any execution promotion. Official source: https://docs.qfex.com/websocket/rate .

**Done when:** Synthetic QFEX error fixtures and runtime primary/subaccount fault tests show known general and cancel replies hold the one shared user budget for their retry hint, an ambiguous echo holds every frame budget, the safety reserve remains effective, and no RPC is settled or resent. Redaction tests include credential-bearing and malformed echoed frames. Decision 0126 records the boundary; scripts/check.sh passes. End-to-end private codec wiring remains in FBC-lqa8.

#### FBC-jqpk Update external-review policy for exact-head Codex reviews — 2026-10-25 · cb365f0c

After PR #205 merges under the owners explicit one-PR Codex-review exception, reconcile AGENTS.md and the loop review prompts with the active external review service. The DeepSeek workflow is disabled_manually despite AGENTS.md naming its github-actions[bot] comment as mandatory. State the trusted Codex connector identity, exact-head completion and finding-resolution proof, fallback behavior if the service is unavailable, and keep independent reviewer and CI gates. Do not silently treat an in-progress Codex marker as complete or enable DeepSeek as a side effect.

**Done when:** A decision record and AGENTS.md/loop policy change make the active review gate unambiguous, with focused self-tests for exact-head completed Codex evidence and rejection of stale/running or look-alike comments. Full scripts/check.sh passes, independent review and final-head CI pass, and the ticket commit lands on main. PR #205 exception and its exact-head evidence are recorded in the issue.

#### FBC-bg3p Separate QFEX public and private rate declarations for user-scoped trading — 2026-10-26 · 0487c9e4

QFEX public MDS has no documented numeric limit, while authenticated trade WebSocket traffic has two provider-user buckets. Both MdSession and ExecSession currently require their limiter to match one VenueCaps.limits list. Giving Qfex user-scoped trade limits in caps would make anonymous public MDS require a provider-user key and charge its subscriptions against the private budget; leaving caps.limits empty makes ExecSession reject the required keyed limiter. Establish a truthful per-traffic declaration and binding before QFEX private execution is enabled, preserving public read-only access and decision 0123's per-user sharing.

**Done when:** A decision record and runtime/venue tests show public QFEX MDS starts without a provider-user key or private rate charge, while primary and subaccount ExecSessions for one attested provider user share the declared scaled general/cancel limits and safety reserve; distinct provider users stay isolated, limiter mismatch fails closed, and scripts/check.sh passes.

#### FBC-nda8 Sync the loop kit to v0.23.0, adopt its dropped-ticket and merge-profile contract, and record FBC-omhd, FBC-ue2q, FBC-vgl and FBC-89f5 as dropped — 2026-10-27 · b541641f

On 2026-10-24, scripts/backlog-status.sh --reconcile failed four tickets the owner closed on purpose with no commit: FBC-omhd, an owner decision; FBC-ue2q, a duplicate; FBC-vgl, retired; and FBC-89f5, fixed under FBC-840's commit. The kit had no way to record such a close (kit decision 0012's 'What would show this was wrong'). The owner asked for it fixed. Kit v0.23.0 (2026-10-27) ships kit decision 0030, LK-3ni: a ticket closed without landing reads as dropped when it carries a duplicates or supersedes link, or the loop:dropped label with a reason, and --reconcile checks drops. It also ships kit decision 0028, LK-ddt: each retained contract carries one 'Merge profile:' line, defaulting to legacy. loop-kit-sync.sh brings the scripts and prompts to the tag. AGENTS.md's loop section is the project's own copy and is updated by hand (the kit README says to copy the new Tickets and Merge profile bullets). This project merges by hand with ci:run, so its Project rules declare Merge profile: legacy. The four drops: bd duplicate FBC-ue2q --of FBC-goci. bd dep remove FBC-89f5 FBC-840, then bd supersede FBC-89f5 --with FBC-840. bd supersede FBC-vgl --with FBC-p0aa, adding vgl's story:BT-402 to FBC-p0aa. The loop:dropped label on FBC-omhd, whose reason quotes the owner's 2026-10-05 decision.

**Done when:** .loop.toml's kit_ref is v0.23.0, and scripts/loop-kit-sync.sh --check passes. AGENTS.md's loop section matches kit v0.23.0's, and its Project rules carry exactly one 'Merge profile: legacy' line. The four tickets are dropped in Beads as the description gives. scripts/backlog-status.sh --reconcile on main exits 0, reading each of them as dropped. scripts/check.sh passes.

#### FBC-2kmp fbc-venue-hibachi: market-data codec and book over /ws/market: orderbook (Unsequenced, bounds-checked, snapshot-only recovery), ask_bid_price, trades, mark, funding and spot, md conformance on hand-built fixtures — 2026-10-27 · a45b757f

Intent: Hibachi's public market data decoded into normalized events and a book a consumer can trust as far as the feed allows. The owner, 2026-10-19 (to the coordinator), asked "while that is going on, can we start implementing hibachi in FBC?" and, to "What should the Hibachi round build now?", chose "MD + signer + runtime prep (Recommended)": "Market data, the md_watch sample, signing parameters, the offline signer, and the runtime's WS auth headers, two-socket session and nonce source. Order entry waits for the cancel-on-disconnect decision." To "First Hibachi market for Rust?" the owner answered "ETH".

Hibachi facts it must respect:
- Subscribe frame: {"method":"subscribe","parameters":{"subscriptions":[{"symbol":"ETH/USDT-P","topic":"orderbook"}]}}; the key is "parameters", not "params" (Java HibachiMarketSubscribeMessage.java:13-19; SDK api_ws_market.py). For orderbook the WS market docs (https://hibachi-docs.redocly.app/wsapi/market) allow optional granularity and depth, one set per subscription, a subscribe with another set replacing the earlier, and refer to REST /market/data/orderbook, whose depth the SDK bounds to 1 to 100 and whose granularity to the contract's orderbookGranularities, its levels 'aggregated based on the specified granularity' (api.py get_orderbook); every orderbook frame carries depth and granularity (the docs' example frame); Java and the SDK's WebSocketSubscription send neither, so their books came at the venue's default. Levels are buckets of that granularity while orders rest on the finer tickSize (BT-601; Reviewer B RB186F-2 on PR #186). Public topics: mark_price, spot_price, funding_rate_estimation, trades, klines, orderbook, ask_bid_price (SDK types.py WebSocketSubscriptionTopic).
- Frames carry root-level topic, symbol and data, and timestamp_ms on book frames. orderbook: messageType Snapshot (full state) then Update (changed levels only); data.bid.levels / data.ask.levels as [{price, quantity}] absolute sizes, quantity 0 removes a level; startPrice/endPrice bounds per side; NO sequence number (Continuity::Unsequenced), so the post-apply bounds check is its only gap detector (notes, EVIDENCE 2026-10-22) and recovery is a fresh Snapshot only; an empty Snapshot was seen on reconnect, where Java cleared its book and so rebuilt it from Updates alone, the delta-only book its BookState comment calls a bug; here a Snapshot with no level never makes a book valid (see the acceptance) (Java HibachiQuoteEngine.java:78-106, 588-640, 740-819).
- ask_bid_price data: bidPrice, bidSize, askPrice, askSize, no server timestamp, re-sent every pulse (long runs of byte-identical frames) and seen frozen for long stretches; mark_price: markPrice (or price), no timestamp; trades: {trade:{...}} or {trades:[...]} with price, quantity, takerSide (or side) and a timestamp in SECONDS; funding_rate_estimation: estimatedFundingRate or fundingRateEstimation.estimatedFundingRate, with nextFundingTimestamp (int64, unit unstated, in the Market API spec's FundingRateEstimation); Hibachi's settled history lists funding hourly against its docs' eight hours, and what the rate is a rate for is unconfirmed (BT-601; FBC-jyyl; FBC-204c), so the rate goes into MdEvent::Funding exactly as the frame carries it, with interval: None and never rescaled, and next stays None until a fixture shaped after evidence pins nextFundingTimestamp's unit; spot_price per the SDK (Java HibachiQuoteEngine.java:516-586, 840-925; the owner's private notes).
- Cadence: a pulse on orderbook, ask_bid_price, trades and mark_price: 250 ms per Hibachi support (2026-05-27), while the owner's capture of the public feed, 2026-10-22, showed the orderbook on a steady venue tick a little slower than that, sent even when nothing changed (its measurements are in the owner's private notes, never here); FBC-jyyl declares support's 250 ms, or Cadence::Unknown, never a value measured from the capture (Codex r4350290563 on PR #186).
- Trades print strictly inside the cached book by construction (intra-pulse misalignment, seen routinely). Never use a trades-versus-book check to reject or hold book updates: Java's HibachiL1SanityChecker did and froze the book for a large share of a session (deleted, FBC 463425a3).
- Timestamps differ by topic, and MdCaps.ts_precision is one field: declare the honest value (the coarsest streamed, or add a per-topic field with a decision record if the codec needs one). No exchange timestamp is synthesized where a frame has none (no_exch_ts_synthesized).
- Reconnect must replay every subscription (a Java reconnect once logged "replayed 0 subscription(s)").
- Coordinator default the owner was told and did not object to (2026-10-19): Hibachi's MM-partner-only book topic (said to be MM-partner only) stays OUT of this public repository until its entitlement is clear.

Conformance: tests/conformance.rs runs suite!{...} with fixtures/hibachi/conformance (continuity, no_exch_ts_synthesized, book_channels, subscriptions_idempotent, legacy_symbols, price_grid, decoder_deterministic, caps_truthful); the order-entry checks skip by name for exec: None. Decoder replay per 0006. Sources (2026-10-19 read-only research round): the public Java library github.com/FueledByChai/FueledByChaiTrading (commons/hibachi-common-api, implementations/*/hibachi-*), the public SDK github.com/hibachi-xyz/hibachi_sdk at 14a76b9 (python/hibachi_xyz), https://api-doc.hibachi.xyz/ and docs.hibachi.xyz, and the owner's private notes. Fixtures are hand-built from these shapes (SYNTHETIC, 0009): never a recorded production frame, a credential or an account id. No test or agent sends anything to Hibachi. Decisions: 0003, 0006, 0015, 0018, 0022, 0023, 0039.

**Done when:** Done when fbc-venue-hibachi's md codec plans /ws/market subscriptions with the 'parameters' key, each orderbook subscription naming granularity, quote_grid.unwrap_or(tick) from the instrument's InstrumentSpec (quote_grid is Some, exactly as its contract lists it among orderbookGranularities, only where that granularity is coarser than the tick, and None where the tick itself is listed or no granularity qualifies: the owner's decision of 2026-10-25 on FBC-jyyl, PR #206), so never the venue's default, a level whose price is not on that granularity counted and gapping the book as a frame failing the bounds check does (a hand-built fixture of a contract with no qualifying granularity whose levels sit off its tick), and depth, from the required venue config key FBC-jyyl adds, a resubscribe naming the same, and decodes hand-built SYNTHETIC fixtures under fixtures/hibachi (a Snapshot then Updates with a zero-quantity removal, an Update whose startPrice..endPrice window excludes a resting level, an Update side with levels and no bound, an Update side of levels: [] with one bound, a Snapshot with no level on either side, ask_bid_price with and without sizes, both trades shapes, mark_price, funding_rate_estimation in both shapes, spot_price, a frame whose granularity or depth differs from its subscription's or lacks either (counted, and gapping the book as a frame failing the bounds check does), a locked book with its best bid equal to its best ask (not crossed: it passes the bounds check and is counted apart), and the order-book cases below) into normalized events with no exchange timestamp synthesized where the frame has none, and tests on hand-built SYNTHETIC fixtures (shaped after what the owner's capture of the public feed, 2026-10-22, showed, as this ticket's notes state it qualitatively, never its frames or counts) show, through the side-aware window and one-side clear FBC-n35m adds and never through zero-quantity levels or the both-sides MdEvent::Window: an Update with levels: [] and unchanged bounds changes nothing; an Update with "bid": null beside ask changes emits the bid's one-side clear (FBC-n35m) and counts the null side, applies the ask side and bounds-checks it like any side carrying bounds, and leaves the book valid with no bid touch, with no gap and no resubscribe (Hibachi's WebSocket market docs make null an authoritative clear; Codex r4354155576 on PR #186); a side cleared by null stays empty and unchecked until a frame sends that side with both bounds, from which frame on it is checked like any side; a Snapshot with one side null and the other passing the bounds check makes the book valid with the null side empty; an Update with an absent side, and an Update side that is not null but lacks either bound, with or without levels (levels: [] with one bound or none included), is malformed, never read as unchanged or left unchecked, counted, reports Health Gap for that book's feed and pushes nothing else of the frame or that book until a resubscribe brings a Snapshot with a level that passes the bounds check; levels outside the min..max of a side's two bounds are removed before its listed levels apply, so a stale out-of-window level never becomes the touch, and a level so removed that the frame does not itself set to zero gaps the book; a downward bid window whose zero-quantity removals of scrolled-out levels lie beyond endPrice is pruned by min..max, only outside it, and those removals of levels already gone raise no error; a frame where applying one side alone would cross the book is emitted with the windows and every removal of both sides before any level it sets, so MdBooks' book is never crossed between two of its events; an Update arriving with no book is ignored; and the post-apply bounds check, run on the codec's own copy of the book before any event of the frame is emitted (on each side that carries bounds, its best level at startPrice, exactly the subscription's depth levels within the min..max of its bounds with the last of them at endPrice and none outside, the book not crossed), passes Updates and Snapshots shaped as the capture's, catches a dropped frame and gaps the book as a malformed side does, emitting the gap and nothing else of that frame, and fails a side thinner than depth (an assumption no frame has shown, counted apart) and a Snapshot with an absent or thin side, or a side that is not null but lacks either bound, which never makes a book valid (a Snapshot with no level on either side stays the empty-Snapshot gap below). A test shows a book rebuilt from a fresh Snapshot after a reconnect equals that Snapshot, that a trade printing inside the book changes no book state and never holds or rejects a book update (the Update after it is applied as if the trade had not printed), a test against the conformance stub on a paused clock (two instruments' orderbook on one connection, the retry interval from a required venue config key in whole milliseconds with no default, refused when absent or zero) shows that a Snapshot with no level on either side, on a first subscription, a resubscribe and a reconnect, reports Health Gap for that book's feed and pushes no level or window of it, so the book reads not valid (no touch) through the Updates after it while the other instrument's book stays valid, that after the interval the codec writes an unsubscribe and then a subscribe of that instrument's orderbook with the same granularity and depth, each an Effect::Send charged RateCharge::one(OpKind::Subscribe, Some(inst)) (0018), again at each interval while Snapshots come back empty or failing the bounds check, a thin side included, and never once the consumer removes the subscription, that an Update whose bounds disagree with the book (a dropped frame) likewise reports Health Gap for that book only and brings the same unsubscribe and subscribe after the interval, that a Snapshot with a level then makes the book equal to it and the Updates after it, and that when the stub answers a resubscribe with no Snapshot within the interval the codec asks for one Effect::Reconnect (paced by ReconnectPacing, 0023), after which the replayed subscription's populated Snapshot makes the book valid, that after any reconnect, the codec's own or a close by the venue, every subscription on the connection is replayed (both instruments' orderbook with the same granularity and depth, and every other topic), decoder replay of that test's journal giving the same book states (0006), and a decision record listed in docs/decisions/README.md states the empty-Snapshot rule, the other gaps the codec finds itself (an absent side, a side that is not null but lacks either bound, a frame failing the bounds check), a null side as a one-side clear that leaves the book valid, that a stale ask_bid_price touch is invalidated by Health Gap on its touch feed, and why this codec writes its own unsubscribe and subscribe frames for each where 0022 rejected that for Paradex, its conformance test passes the market-data checks (the order-entry checks skipped by name for exec: None), decoder replay of a journal rebuilds the book byte-identically, ask_bid_price becomes a Touch only when it carries each side's price and size, and a frame with a price but no size produces no Touch and is counted (no size is ever synthesized), and once a fully sized frame has produced a Touch, a later frame missing either side's size never leaves that Touch in force: the codec counts it, reports MdEvent::Health { feed: Feed::Touch(the ask_bid_price source), h: FeedHealth::Gap } for that instrument and pushes no Touch until the next fully sized frame, whose Touch restores it (never a Touch with a synthesized or zero size: fbc-core's Lvl carries a mandatory qty, so no Touch can say a size is unknown), a hand-built SYNTHETIC sequence (sized, price-only, sized) pinning it (Codex r4354155572 on PR #186), funding_rate_estimation (data.estimatedFundingRate and data.fundingRateEstimation.estimatedFundingRate) becomes MdEvent::Funding with the rate exactly as the frame carries it in 1e-12 units (a finer rate refused as malformed), interval: None and next: None, never rescaled by an interval until FBC-204c records what the rate is for, the crate docs state that the orderbook's levels are buckets of the subscription's granularity while orders rest on the finer tickSize (BT-601; FBC-jwn9 adds the capability that says so), and Hibachi's MM-partner-only book topic is neither planned nor decoded; and a fully sized ask_bid_price frame whose bid is at or above its ask (a crossed touch, as Hibachi's call auctions after a maintenance or the FX weekend can show) produces no Touch and gaps the touch feed (MdEvent::Health { feed: Feed::Touch, h: FeedHealth::Gap }) until a sized frame that is not crossed, pinned by a hand-built SYNTHETIC fixture.

#### FBC-8mzv fbc-venue-hibachi src/sign: the offline ECDSA secp256k1 signer for place, modify, cancel and cancel-all, golden vectors from the Java library and the docs' worked example (review path) — 2026-10-27 · d0b9c129

Intent: Hibachi's signer, offline, as Paradex's came first (0016): it opens no connection and needs only fbc-core and FBC-zar's SigningParams. The owner, 2026-10-19 (to the coordinator), asked "while that is going on, can we start implementing hibachi in FBC?" and, to "What should the Hibachi round build now?", chose "MD + signer + runtime prep (Recommended)": "Market data, the md_watch sample, signing parameters, the offline signer, and the runtime's WS auth headers, two-socket session and nonce source. Order entry waits for the cancel-on-disconnect decision." Coordinator default the owner was told and did not object to (2026-10-19): ECDSA secp256k1 signing only at first (the Java library's scheme; HMAC later if ever). To "Which Hibachi account should the Rust stack use?" the owner chose "Separate account + key (Recommended)": "A new Hibachi account only Rust uses, so nonces, the account-wide cancel-all and rate limits never collide with the Java instances."

Hibachi facts it must respect (Java HibachiPayloadPacker.java:12-152, EcdsaHibachiSigner.java:11-53; docs Signing; SDK api.py __sign_payload, __create_or_update_order_payload, __cancel_order_payload):
- Place and modify sign the same big-endian pack: nonce u64 | contractId u32 | quantity u64 = trunc(qty*10^underlyingDecimals) | side u32 (ASK=0, BID=1) | price u64 = trunc(price*2^32*10^(settlementDecimals-underlyingDecimals)), omitted for MARKET | maxFeesPercent u64 = trunc(pct*1e8): 40 bytes for a limit, 32 for a market order. The SDK never packs the documented market-order price limit, so neither does this.
- A cancel signs 8 bytes, the orderId as u64, or the clientId's ASCII bytes (docs and SDK; Java has no by-clientId path); cancel-all (orders.cancel) signs the 8-byte nonce. Cancels are signed, unlike Paradex.
- creationDeadline, orderFlags, triggerPrice/Direction, twapConfig and parentOrder are JSON-only and never signed (Java and the SDK; the docs' claim that creationDeadline is signed is wrong in production).
- Signature: ECDSA secp256k1 over SHA-256(pack), 65 bytes r||s||v with v in {0,1} (not 27/28), 130 lowercase hex chars. HMAC is rejected for orders on a trustless account ("expected 64-byte signature and a recovery ID"), so no HMAC path now.
- Java truncates (RoundingMode.DOWN) while the JSON carries the full-precision string, so an off-grid price would sign a different value than the JSON says: the signer refuses a price or quantity not on the instrument's grid instead of truncating.
- Crypto crate: k256 (Apache-2.0 OR MIT, on deny.toml's allowlist), not rust-secp256k1 (CC0-1.0, not on it); sha2 =0.10.9 is already a pinned workspace dependency. The prototype in fixtures/paradex/signing/signbench/main.rs:201-243 (pack, SHA-256, recoverable sign, a golden payload from the Java HibachiPayloadPackerTest) seeds the port and gives sign_cost_hint_us.
- Never log the signed payload or the key: Java's synchronous INFO log of raw signed messages before send measurably slowed cancels and leaked signed request material (the owner's private notes). The private key comes from Secrets inside src/sign only and is wiped after use.

Golden vectors: a Java oracle (fixtures/hibachi/signing/, mirroring fixtures/paradex/signing/ParadexHashOracle.java) running the Java library's packer and EcdsaHibachiSigner on a SYNTHETIC key, plus the docs' worked example buffer (40 bytes, as the docs print it). Review path: crates/venues/*/src/sign (.loop.toml), so the PR waits for the owner. Sources (2026-10-19 read-only research round): the public Java library github.com/FueledByChai/FueledByChaiTrading (commons/hibachi-common-api, implementations/*/hibachi-*), the public SDK github.com/hibachi-xyz/hibachi_sdk at 14a76b9 (python/hibachi_xyz), https://api-doc.hibachi.xyz/ and docs.hibachi.xyz, and the owner's private notes. Fixtures are hand-built from these shapes (SYNTHETIC, 0009): never a recorded production frame, a credential or an account id. No test or agent sends anything to Hibachi. Decisions: 0009, 0016, 0017.

**Done when:** Done when crates/venues/fbc-venue-hibachi/src/sign packs and signs place (limit buy and sell), market, modify, cancel by orderId, cancel by placement nonce, cancel-all and the cancel-on-disconnect arm's 8-byte nonce (each with a golden vector), and a test shows for every vector the SYNTHETIC Java oracle in fixtures/hibachi/signing emits the packed bytes equal Java's, the docs' worked example buffer is reproduced byte for byte from max fees 0.00005, and a vector with that example's other inputs and max fees 0.0005 packs the fee as 0x000000000000c350 (Hibachi's signing docs state rate fees x 10^8 but pack the example's 0.0005 as 5000, 0x1388, which is x 10^7; the SDK and Java scale by 10^8 and so does the signer, with no 10^7 path), each 65-byte signature equals the oracle's (or, if the Java signer's nonce is shown not to be RFC 6979, verifies and recovers to the synthetic public key with v in {0,1}), a decimal price off tickSize or quantity off stepSize is refused before packing, the scaled price is truncated toward zero as the SDK's price_to_bytes does while quantity and max fees must scale exactly, a non-exact golden vector pins that truncation (2500.01 on underlying 9 / settlement 6 packs to price 10737461189), the signer takes max fees as an input of each place and modify and holds no value and no default for it, a test shows creationDeadline, orderFlags and the trigger, TWAP and parent-order fields (JSON-only) change neither the pack nor the signature, the signer is ECDSA secp256k1 only with no HMAC path, the venue crate's src/auth (a review path) takes the private key from Secrets, refuses an invalid key with a typed error and hands an initialized signer to the codec as Paradex's auth::order_signer does, src/sign holding only the cryptographic signer, a test with a SYNTHETIC key finds neither the key nor a signed payload in any log line or error, and the licence gate passes with k256.

#### FBC-9o7e md_watch: a Hibachi market beside Paradex and Binance (ETH/USDT-P first), from the anonymous feed — 2026-10-27 · c1691b03

Intent: the owner-run md_watch sample (crates/fbc-examples/examples/md_watch) gains Hibachi, so the owner can watch Hibachi's live touch and book through fbc-runtime before anything else is built on it. The owner, 2026-10-19 (to the coordinator), asked "while that is going on, can we start implementing hibachi in FBC?" and, to "What should the Hibachi round build now?", chose "MD + signer + runtime prep (Recommended)": "Market data, the md_watch sample, signing parameters, the offline signer, and the runtime's WS auth headers, two-socket session and nonce source. Order entry waits for the cancel-on-disconnect decision." To "First Hibachi market for Rust?" the owner answered "ETH".

Facts it must respect: the market feed is anonymous, so the sample still never reads a credential and never sends an order; Hibachi's ask_bid_price can sit frozen for long stretches with no server timestamp, so the sample prints the venue's ask_bid_price touch and the book-derived touch separately (as --paradex-touch both does) with each line's receive time; an FX market closed for the weekend or a maintenance window is reported as closed, not as a disconnect (the owner's private notes; docs fx-trading.md). Coordinator default the owner was told and did not object to (2026-10-19): Hibachi's MM-partner-only book topic (said to be MM-partner only) stays OUT of this public repository until its entitlement is clear. Sources (2026-10-19 read-only research round): the public Java library github.com/FueledByChai/FueledByChaiTrading (commons/hibachi-common-api, implementations/*/hibachi-*), the public SDK github.com/hibachi-xyz/hibachi_sdk at 14a76b9 (python/hibachi_xyz), https://api-doc.hibachi.xyz/ and docs.hibachi.xyz, and the owner's private notes. Fixtures are hand-built from these shapes (SYNTHETIC, 0009): never a recorded production frame, a credential or an account id. No test or agent sends anything to Hibachi. Decisions: 0016, 0023.

**Done when:** Done when md_watch takes --hibachi &lt;symbol&gt; (the usage text and crates/fbc-examples/README.md show cargo run -p fbc-examples --example md_watch -- --hibachi ETH/USDT-P --binance ETHUSDT), tests/md_watch.rs drives its Hibachi wiring against a local stub server with hand-built frames and shows both touches and the top of book printed, and nothing in the repository runs it against Hibachi.

#### FBC-204c fbc-venue-hibachi: settle from the owner's evidence what Hibachi's funding rate is a rate for, then state FundingSpec::Known and per-interval Funding events — 2026-10-27 · dfd24a5c

Intent: BT-601 (docs/PRODUCT_BACKLOG.md) states each Hibachi perpetual's funding as FundingSpec::Unknown, and the codec's MdEvent::Funding with interval: None and the rate exactly as the frame carries it, until evidence settles what Hibachi's funding rate is a rate for. This ticket gets that evidence and then states funding as it is.

What is known:
- Hibachi's trading docs (https://hibachi-docs.redocly.app/docs/trading) say funding is paid every eight hours (00:00, 08:00 and 16:00 UTC), give the rate's formula over that eight-hour period, and limit the rate to -10% to 10% without naming an interval.
- The public settled history, GET https://data-api.hibachi.xyz/market/data/funding-rates?symbol=ETH%2FUSDT-P (on the market-data host, not in the published Market API spec), read by the owner on 2026-10-22, lists consecutive settlements, each on the UTC hour and each fundingTimestamp (epoch seconds) exactly 3600 s after the one before. BT-601 states the settlement interval as one hour from that spacing and records the docs' eight hours as contradicted.
- The Java library reads the rate both ways: market-data-collector FundingSources.java derives hourly from the same spacing and annualizes each settled rate as hourly, while HibachiQuoteEngine.java onFundingRateUpdate divides the streamed estimate by a funding interval that defaults to eight hours.
- That endpoint's first page (offset 0) did not end at the latest settlement, so nothing may take its last record as the newest.

What is not known: whether a payment follows each hourly record, and whether a record's fundingRate, and funding_rate_estimation's estimatedFundingRate, is a rate for its hour or an eight-hour rate settled in hourly slices. fbc-core's MdEvent::Funding rate_e12 is per interval and FundingSpec::Known carries a cap per interval, so a wrong reading misstates funding by a factor of eight, in fbc-sim's funding accrual too (FBC-uki4).

OWNER QUESTION. Options:
(A) On an account you hold a position on, compare its funding payments over several hourly settlements (the venue's UI, or the SDK's Position.unrealizedFundingPnl) with position x that hour's settled fundingRate x its indexPrice from the public funding-rates endpoint, on your machine. Record here only the conclusion (payments hourly or eight-hourly, and each equal to the product or an eighth of it) and the date, never an account id, position, rate or price. Optionally, the anonymous, documented GET /market/data/prices?symbol=ETH%2FUSDT-P shows fundingRateEstimation.nextFundingTimestamp's unit and whether the next funding is the next UTC hour.
(B) Ask Hibachi support and record the answer here.
(C) Leave Hibachi's funding Unknown.
Recommendation: (A), the only one that shows what the venue actually pays. No agent connects to Hibachi, and no account data enters the repository or this queue (0009).

Discovered on PR #186 (FBC-q3cj), Codex r4350290583. Decisions: 0003, 0009.


**Done when:** Done when this ticket's notes record the owner's conclusion (the payment interval, and what a settled fundingRate and a streamed estimatedFundingRate are rates for, with its date and source, never an account id, position, rate or price), and fbc-venue-hibachi follows it: discovery states each perpetual's funding as FundingSpec::Known with that interval and the cap per interval the docs' -10% to 10% limit then implies; the codec's MdEvent::Funding carries the rate per that interval (rescaled where the evidence shows the venue's rate is for another period), with interval set where the evidence fixes it; next is filled from nextFundingTimestamp, and next_time_reported is true, only once its unit is evidenced; hand-built SYNTHETIC fixtures and tests pin each; the crate docs cite the evidence; and scripts/check.sh passes.

#### FBC-1632 fbc-venue-hibachi: re-read each market's trading status after discovery from /market/exchange-info on a required interval, so a contract PAUSED for the FX weekend or an exchange in maintenance reaches the ExecutionPlanner's PlanVenue — 2026-10-27 · 44f341e9

Intent: Reviewer B RB186F-3 on PR #186 (FBC-q3cj, review 5620232411) found that BT-601's "fbc-oms refuses every place and amend on a halted market" overstated what fbc-oms does, and that nothing refreshes a Hibachi market's trading status after discovery. What is true today: only fbc-oms's ExecutionPlanner reads trading status (src/gates.rs venue_refusal, called only from src/planner.rs, with the PlanVenue::status the consumer passes it, 0111); a command the consumer authorizes through the registry directly is not checked against status; and InstrumentSpec::status is a snapshot of the discovery answer. BT-601 (docs/PRODUCT_BACKLOG.md once PR #186 merges) maps a contract's status from GET /market/exchange-info conservatively (only LIVE is Trading; LISTED, PRE_OPEN, PAUSED and CLOSED are Halted; every contract Halted while the exchange-level status is not NORMAL; an absent, null or undocumented status refused), and now requires this ticket before any Hibachi order path quotes.

Hibachi facts it must respect:
- A contract changes status after discovery: Hibachi's FX trading docs (https://docs.hibachi.xyz/hibachi-docs/trading/fx-trading) say a pair's weekend halt "transitions to PAUSED", every Friday 17:00 ET to Sunday 17:00 ET, and the exchange-level status is a required ExchangeStatus, one of NORMAL, SCHEDULED_MAINTENANCE and UNSCHEDULED_MAINTENANCE (Hibachi Market API spec, https://hibachi-docs.redocly.app/marketapi/market); the answer also carries maintenanceWindow, a list of { begin, end, note } with begin and end in Unix seconds (SDK types.py ExchangeInfo and MaintenanceWindow; helpers.py check_maintenance_window formats them with datetime.fromtimestamp).
- A scheduled halt is known before it starts: a maintenance window the last read published, and the end of an FX contract's session in the weekend calendar BT-601's discovery gives it (the sessions field InstrumentSpec gains under BT-102). Polling alone would report either up to one interval late (Reviewer B RB186F-3 on PR #186), so the codec also halts the market at its time from a timer it asks the runtime for (0002), never reporting Trading on a schedule alone.
- /ws/market carries no status topic (SDK types.py WebSocketSubscriptionTopic: mark_price, spot_price, funding_rate_estimation, trades, klines, orderbook, ask_bid_price), so the status comes only from re-reading /market/exchange-info on the public market-data host (Java HibachiConfiguration.java; SDK helpers.py).
- fbc-core has no market-data event for a status change: ExecEvent::Mode { scope, mode } is an order-entry event (fbc-core event.rs), and an MdCodec pushes MdEvents only, so the event that carries the status is chosen under a decision record (0003).
- A venue crate owns no socket, thread or clock (0002): the re-read is a market-data poll endpoint (0027) the runtime runs on the interval of a required venue configuration key.
Fixtures are hand-built from the documented shapes (SYNTHETIC, 0009): never a recorded production frame, a credential or an account id. No test or agent sends anything to Hibachi. Decisions: 0002, 0003, 0009, 0027, 0111.

**Done when:** Done when fbc-venue-hibachi's plan_md includes a poll endpoint (0027) that re-reads GET /market/exchange-info at the interval of a required venue configuration key in whole seconds with no default, zero refused, and its codec reports each subscribed market's TradingStatus, mapped exactly as discovery maps it (FBC-jyyl: only LIVE Trading, every contract Halted while the exchange-level status is not NORMAL, an absent, null or undocumented status refused), each time it differs from the status last reported, and reports every market Halted while a read fails or its answer is refused, until a read succeeds; between reads it reports a market Halted, without waiting for the next read, at the begin of each maintenance window the last read published (maintenanceWindow, decimal Unix seconds as a number or a string: the spec types begin and end as strings, the SDK's types.py MaintenanceWindow and its test data as numbers), at the end of a contract's session in its calendar, and at the earlier of that end and the close (marketCloseTimestamp) its last read advertised, on a timer it asks the runtime for; since only MdCodec::on_timer carries the wall time (on_open and on_http carry none; 0002), it sends each read from a timer and judges each answer at the wall time of a timer it asks for once the answer arrives; it reports a market Halted on any read sent before its advertised open (marketOpenTimestamp) or judged at or after its advertised close, whatever its status, and a subscribed market Halted when a read no longer lists it; it refuses an answer whose close, open or window bound is not a decimal count of Unix seconds or, read as seconds, lies after 2100-01-01 UTC; and it never reports Trading on a schedule alone, only on a read listing the contract LIVE and the exchange NORMAL, advertising no open after the read's send and no close at or before the answer's judged time, with no halt of that market reported between the read's send and its answer (on a schedule, or by another read's answer or failure), so a read in flight across a halt never lifts it; fbc-core's MdEvent gains a variant carrying an instrument and its TradingStatus, under a new decision record listed in docs/decisions/README.md that states why no existing event fits (an MdCodec pushes only MdEvents and ExecEvent::Mode is an order-entry event; 0003), and the codec reports each status, a scheduled halt included, through that variant to the consumer's MdHandler and through no other path; every match on MdEvent with a fallback arm handles the variant explicitly (fbc-runtime's book routing, fbc-sim's engine, fbc-conformance's suite and md_watch, as FBC-n35m lists them for its events); decoder replay of the poll's journaled HTTP answers and timer firings gives the same status events (0006, 0027); tests against the conformance stub on a paused clock, on hand-built SYNTHETIC exchange-info answers under fixtures/hibachi, show a contract going LIVE to PAUSED and back, the exchange entering and leaving SCHEDULED_MAINTENANCE, a failed read and a refused answer, each reported once at the poll that sees it, a maintenance window starting between two reads and an FX session ending between two reads, each reported Halted at its time and not Trading again before a read shows it, a LIVE contract whose marketCloseTimestamp falls between two reads reported Halted at that instant and still Halted on the next read though it shows the contract LIVE with the same close, a read sent before that close, one sent before a maintenance window's begin and one sent before an FX session's end, each answered after its halt fired and showing the contract LIVE and the exchange NORMAL, still reported Halted, a read answered after a close it is the first to advertise reported Halted, a subscribed market a later read leaves out reported Halted, a window bound read alike as a number and as a string, an answer with a close in milliseconds, one with a close that is not a number and one with a window bound in milliseconds each refused, and a consumer's MdHandler passing each reported status into PlanVenue::status, fbc-oms's ExecutionPlanner then planning no place or amend on the Halted market while still planning its cancels; and the crate docs state that a command authorized through fbc-oms's registry directly is not checked against status, and that a change no schedule announces reaches the consumer up to one interval late; and until FBC-vg2n records from evidence what status a Hibachi market shows during a call auction, the market is reported Halted for a required consumer-configured window (no default) after each scheduled maintenance window's end and each FX session's open, shown by a test.

#### FBC-mu8w Generic exec AccountKey binding: VenueFactory::exec_account_key checked before planning (0122) — 2026-10-29 · ecf8fc8e

Lands item 2 of decision 0122 from draft PR #196 (ticket/FBC-lqa8 at 39d4e09f) on a fresh linear branch from main, the first of the slices the owner chose on 2026-10-29 for landing #196's recording-only work. fbc-core's VenueFactory gains exec_account_key(cfg), defaulting to Ok(None); ExecSession checks a returned key against ExecSessionConfig.acct before caps or endpoint planning and refuses with ExecSessionError::AccountBinding. Decision 0122 and its index line land with it. No venue changes here: QFEX's override arrives with its sign/auth slice. Rebuild from the net diff of the paths involved, never by cherry-picking: #196 carries merge commit 69d51ce3, whose lines a rebase merge would drop.

**Done when:** crates/fbc-runtime/tests/exec_ready.rs proves that a factory whose exec_account_key names a different AccountKey refuses with AccountBinding before caps and before plan_exec is called (zero plans), that a matching key plans once, and that a factory returning Ok(None) behaves exactly as before; no existing venue's behaviour changes; decision 0122 is in the decisions index; scripts/check.sh passes.

#### FBC-n7kc Decision: how a QFEX session meets 0058 (cancel-on-disconnect arm and resync) and how a pre-production probe sends orders through fbc-oms — 2026-10-30 · 6e24e6f2

0058 refuses every place and amend until the epoch's cancel-on-disconnect arm has a Final answer and its requested resync has ended, and ExecSession refuses CancelOnDisconnect None and DeadMan. QFEX's cancel_on_disconnect page documents no arm reply (its AsyncAPI lists a generic ack without saying which commands produce it) and says enabling may itself cancel every open order of the account; its open-order and position reads give no documented snapshot boundary (get_user_orders has no has-more field and excludes terminal orders, and live updates are not replayed after a reconnect). So no QFEX ExecSession can place, not even an owner-run probe, until a record decides: (1) what answers the arm (a captured reply, or a capability for a venue that sends none) and whether an arm that cancels the account's orders is acceptable under 0121's account-wide authority; (2) what QFEX's resync is (get_user_orders pages, REST /user/positions with its per-symbol open_orders counts, trades and historic orders since a watermark) and whether its snapshot is Trustworthy; (3) how an owner-run probe on QFEX pre-production sends places, cancels and the arm through fbc-oms while 0117 and 0122 keep exec None (Hibachi's open FBC-jw1b asks the same); (4) whether an ACK echoing our exact client id may settle a place, or every request ends Unknown. The owner chose QFEX's pre-production environment with QFEX-supplied primary and subaccount credentials on 2026-10-29. This record is the owner's to decide.

**Done when:** A decision record answers (1) to (4), cites the QFEX pages and any capture it relies on, states what would show it wrong, and is in the decisions index; scripts/decisions.sh --check passes.

#### FBC-ak22 fbc-runtime: a WallClockNonces resumed after a restart never reissues a nonce the journal had not yet written — 2026-10-30 · 7f335944

Codex P2 r4321890282 on PR #187 (FBC-3bq4, decision 0114): when the process dies after a request carrying a nonce reached the venue but before the journal's writer thread persisted that Nonce record, the journal on disk holds neither the nonce nor a Degraded marker, so last_nonce reads the truncated journal as complete. If the clock at restart reads at or behind the missing value (a restart within microseconds, or a clock stepped back), WallClockNonces::resuming reissues a nonce the venue already took, and the venue refuses the request ('Nonce already used'). That could be a cancel. Options: resume after max(last_nonce, clock + window), which costs one window (15 s on Hibachi) before the first nonce; persist a high-water mark ahead of use (reserve nonces in leases written synchronously); or have the session wait for the journal to flush a Nonce record before it sends the request (which 0006 forbids for cancels). Hibachi order entry stays gated on the cancel-on-disconnect decision (0058), so no live session is exposed until then.

**Done when:** Done when a test shows a source resumed from a journal whose last written Nonce record is below a nonce the previous process sent (a record queued but never written) issues no nonce at or below the sent one, whatever the restart clock reads (a clock stepped back past the window included), a test shows no cancel waiting on a journal or other durable write for its nonce (0006), and a new decision record, made with scripts/decisions.sh new "&lt;title&gt;" --supersedes 0114 and listed in docs/decisions/README.md, supersedes 0114's item 2 (Restart), says which of 0114's other items stay in force, and states the policy: a durable pre-send reservation (a high-water lease persisted before any nonce under it is sent, renewed ahead of use so no cancel waits on its write) or another mechanism it shows passes both tests; resuming after the clock plus the window alone does not, since a clock stepped back past the window reissues the sent nonce.

#### FBC-qaoy Conformance live harness builds its rate limiter from exec_limits — 2026-10-29 · a43ff900

The named suite's live checks build their RateLimiter from caps.limits (crates/fbc-conformance/src/suite/live.rs), while ExecSession requires the order-entry limiter to equal caps.exec_limits when a venue declares them (0128). A venue that declares its private limits only in exec_limits, as QFEX does with two user-scoped buckets, therefore fails every live check at construction. Build the limiter from exec_limits, falling back to limits, and give it the shared provider-user key where the setup names one. Found while scoping FBC-lqa8 on 2026-10-29.

**Done when:** A conformance test with a toy venue that declares user-scoped limits only in exec_limits passes the live checks; Paradex's conformance, rehearsal and sample tests are unchanged; scripts/check.sh passes.

#### FBC-oymn Ignore editor history that can copy credential files — 2026-10-29 · cc1748ea

A local editor created untracked .history/.env_&lt;timestamp&gt; copies of the ignored root .env. One copy contained live QFEX credentials and had mode 0644. The generated copies were removed and this checkout locally excludes .history/, but other worktrees and clones are not protected. Add a repository-level ignore for .history/ and verify that the public-repo privacy workflow cannot accidentally include editor backups of credential files. Do not commit any real credential or backup.

**Done when:** git check-ignore -v .history/.env_20261023065831 succeeds from a fresh checkout; a synthetic editor-history credential fixture is refused or ignored by the privacy gate; scripts/check.sh passes.

#### FBC-l74d Write-stall tests in fbc-runtime's exec_session.rs fail under load: the peer hears no frame — 2026-10-29 · d678537d

Two tests in crates/fbc-runtime/tests/exec_session.rs that write a 64 MiB frame to a peer that has stopped reading (heard_behind_a_stalled_write, from FBC-bnl) failed once in scripts/check.sh's coverage step (cargo llvm-cov, instrumented build) on 2026-10-29, while a second full check ran on the same machine: a_reconnect_behind_a_waiting_write_ends_the_epoch_before_a_timers_frame heard [None] where it expects [Some(67108864), None], and a_frame_an_http_result_asks_for_while_a_write_waits_goes_behind_the_rest_of_the_batch heard [None] where it expects [Some(67108864), Some(4), Some(9)]. The peer saw the connection end before any frame, so the session ended the epoch before its write reached the socket. The tests run on a paused tokio clock over real loopback sockets, so a likely cause is the paused clock auto-advancing past the WriteStall window while the write is blocked on real I/O and the reader has not yet been scheduled. The same tests passed in that check's plain test step and 3 of 3 times in isolation. Found while landing FBC-mu8w, whose change does not touch the write path.

**Done when:** The write-stall tests in crates/fbc-runtime/tests/exec_session.rs pass deterministically: a loop running them under cargo llvm-cov while the machine is loaded (for example, two workspace test runs at once) passes every iteration, and the fix states why the stall window can no longer elapse before the peer reads; scripts/check.sh passes.

#### FBC-mjj7 docs/PRODUCT_BACKLOG.md: a QFEX order-entry story under Epic G, and its story: label on the order-entry tickets — 2026-11-04 · 30f12570

Intent: decision 0117 says "QFEX order entry is a separate story and ticket" (0117:16-17). It is admitted only after evidence exists for its signer/authentication, order outcomes, cancel-on-disconnect, resync and conformance (0117:17-18). That story does not exist. Epic G in docs/PRODUCT_BACKLOG.md (:371-388) holds only BT-701, QFEX public market data. BT-701's last criterion says only that "Instrument discovery and private order entry are separate tickets" (:387-388).

Tickets name the story they serve with a story: label (docs/PRODUCT_BACKLOG.md:4-5, AGENTS.md:21). No QFEX order-entry ticket carries one: not the umbrella FBC-lqa8, not the chain (FBC-77aa, FBC-zeb0, FBC-blcw, FBC-mfey, FBC-l931, FBC-jxau, FBC-9sk2, FBC-jdj7, FBC-cnyh), and not FBC-siz1. So scripts/backlog-status.sh --stories shows BT-701 as done and has no row for QFEX order entry. The chain's progress counts toward no story, and FBC-cnyh's admission record has no story criteria to measure its evidence against.

This docs-only ticket does for QFEX order entry what FBC-q3cj did for Hibachi's Epic F.

1. Add one story under '## Epic G: QFEX', after BT-701, in the file's format:
   - a heading '### &lt;ID&gt; — &lt;title&gt;' with the em dash both scripts parse (scripts/backlog-status.sh:231, scripts/reference-check.sh:124);
   - '**Status:** Proposed';
   - a user story;
   - a plain 'Depends on ...' line like BT-402's and BT-604's (:143, :346), naming BT-701 (QFEX discovery, FBC-e3g7, serves it) and BT-502 (the conformance kit);
   - acceptance criteria.

   Pick no id now. Take the next free id when the change is written, checked against main and every open ticket/* branch and pull request, because reference-check fails a duplicate id (scripts/reference-check.sh:126).

   Write the story the way the owner had BT-601 to BT-604 written: what it delivers and how that is proven, with the detailed rules left to the tickets (docs/PRODUCT_BACKLOG.md:241-243). Cite records by number and never restate them (AGENTS.md:788-789). Give one criterion for each piece of evidence 0117 names, plus the run and the production gate:
   - Signer and authentication: the HMAC signer and private authentication live in src/sign and src/auth, both review paths (0009). They are proven on SYNTHETIC vectors, and credentials arrive only as Secrets (0043). No credential or account identifier appears in clear in a journal record, log line or error. The provider account is chosen explicitly and bound to the consumer's AccountKey, with no fallback to the primary account (0122 items 1 to 3).
   - Commands and outcomes:
     - the owner's v1 scope: limit GTC, post-only (ALO) and IOC places, with native modify refused until a capture settles it (0132:19-24);
     - cancels and queries by the venue's order id only (0132 item 6);
     - every place and cancel through an fbc-oms authorization (0013);
     - a reply settles only the request it names, and a place unanswered at its deadline ends Unknown and is never resent (0005, 0132 item 8);
     - a rate refusal holds the shared provider-user budget and settles nothing (0123, 0126, 0128);
     - a redacted journal replays to the same events and effects (0006), except where a record narrows that for echoing frames (the echo-redaction decision (FBC-qyqw)).
   - Cancel-on-disconnect: each epoch's account-wide arm, under the consumer's explicit authority, is answered only as the pre-production capture shows. The drop test shows what a graceful close, the arm and an abrupt drop each cancel (0058, 0121; 0132 items 1, 2 and 4).
   - Resync: one bracket of order pages, positions and missed fills. It is declared untrustworthy and seeds no position until a later record (0132 item 5).
   - The run: order entry opens only under the host-guarded pre-production probe mode (0132 item 6). It runs as owner-assisted runs (0067; 0132 item 7) on QFEX's pre-production environment, with QFEX-supplied primary and subaccount credentials. The runs' report answers 0132's report list (0132:584-608) for the primary account and a subaccount, and scrubbed evidence lands under fixtures/qfex/exec-recorded/.
   - Conformance: every ExecCaps value cites a QFEX page or a captured fixture (0054), and the named conformance suite passes on the QFEX factory (0025).
   - Production: production stays exec: None and Readiness::Record until a merged record admits QFEX order entry under 0117 on that evidence, for the accounts the evidence covered (0132:245-246). That record also makes the resync trustworthy with a measured snapshot_lag_bound (0109; 0132 items 4 and 5, and its Consequences at 0132:551-556).

   Then change BT-701's last criterion (:387-388) so it names the new story for private order entry.

2. After the pull request has merged, and not before, add story:&lt;the new id&gt; to the tickets below. The wait matters because Beads is shared: reference-check reads each checkout's backlog and fails every ticket whose story: label names a story that backlog lacks (scripts/reference-check.sh:131-135), and scripts/check.sh runs it (loop/templates/check/common.sh:19). FBC-q3cj's done line had the same step.
   - The umbrella FBC-lqa8. It is claimed, so tell its holder; a label neither takes nor drops a ticket.
   - The chain: FBC-77aa, FBC-zeb0, FBC-blcw, FBC-mfey, FBC-l931, FBC-jxau, FBC-9sk2, FBC-jdj7, FBC-cnyh.
   - FBC-siz1: QFEX's speed-bump and self-trade-prevention MatchingCaps, which a production admission declares. It is deferred, so the story stays open until it is resolved.
   - The landed prerequisites, each 'done' in scripts/backlog-status.sh --show, counted the way BT-603 counts the runtime tickets Hibachi needed:
     - FBC-n7kc (0132);
     - FBC-m63n and FBC-ytxo (0121);
     - FBC-ywjb, FBC-bg3p and FBC-e5bd (rate budgets);
     - FBC-mu8w (0122 item 2);
     - FBC-qaoy (the conformance harness's exec_limits).
   - Every other ticket still open at the merge whose work is QFEX order entry, including those filed from the same review of the chain's gaps (FBC-bsou, FBC-qyqw, FBC-h3z1, FBC-5hif, FBC-s8wq, FBC-39ks, FBC-sjht and FBC-99w5).

   Leave three tickets unlabelled:
   - FBC-wfrk, which is dropped and superseded by FBC-e5bd;
   - FBC-xzsw, which is public mark, index and funding data, not order entry;
   - the coordination epic FBC-n2l5.

Order: nothing blocks this ticket, so it can land now, beside FBC-77aa. It blocks FBC-cnyh, whose record admits QFEX order entry under 0117 and should measure its evidence against this story's criteria.

P2: 0117 makes the story part of how QFEX order entry is admitted, it gates FBC-cnyh, and its Hibachi counterpart FBC-q3cj was P2.

Who acts: an agent alone. docs/PRODUCT_BACKLOG.md is not a review path (.loop.toml:21), and the change touches nothing under crates/, so the proof gate asks for no test. The owner merges the pull request by hand, as with every pull request here. The scope the story writes down is the owner's own, already recorded (0132:19-24), so no new owner decision is needed.

**Done when:** docs/PRODUCT_BACKLOG.md has one new QFEX order-entry story under '## Epic G: QFEX', after BT-701. It has:
- a '### &lt;ID&gt; — &lt;title&gt;' heading;
- **Status:** Proposed;
- a user story;
- a 'Depends on' line naming BT-701 and BT-502;
- acceptance criteria, each citing records by number, that cover:
  - the signer, authentication and account binding (0009, 0043, 0122);
  - the v1 commands and their outcomes (0005, 0013, 0126, 0132);
  - cancel-on-disconnect with the drop test (0121, 0132);
  - the untrustworthy resync (0132);
  - the host-guarded pre-production probe, and the owner-assisted run's report for the primary account and a subaccount (0067, 0132);
  - cited ExecCaps and the named conformance suite on the QFEX factory (0025, 0054);
  - production staying exec: None and Readiness::Record until a record admits it under 0117 (0109).

The new story's id duplicates no story on main or on any open ticket/* branch or pull request. BT-701's last criterion names the new story. scripts/reference-check.sh reports one story more than main had when the change was written, and scripts/check.sh passes.

After the merge:
- every ticket the description lists carries story:&lt;the new id&gt;;
- this ticket's close reason names each ticket labelled;
- scripts/reference-check.sh passes;
- scripts/backlog-status.sh --stories lists the new story as open with those tickets counted, and scripts/backlog-status.sh --show &lt;the new id&gt; lists each one.

#### FBC-xzsw QFEX mark price, underlier (as index) and funding from the public MDS stream, a public capture settling the funding rate's unit — 2026-11-04 · 1555a08b

Intent: a trading program quoting QFEX's perpetuals needs each market's mark price, the underlier price QFEX funds against, and the live funding rate. fbc-venue-qfex decodes only bbo, level2 and trade. Its caps declare mark, index and funding FeedSource::None. fbc-core already has Feed::Mark, Feed::Index and Feed::Funding with MdEvent::Mark, MdEvent::Index and MdEvent::Funding, and Hibachi's codec uses them, so no core change is expected. Public data only: no credential, no account.

What QFEX documents (read 2026-10-30):
- mark_price (https://docs.qfex.com/websocket/channels/mds/mark_price):
  - Subscribe channel: `mark_price`.
  - Frame: {type: "mark_price", symbol, price, time}, with the price as a decimal string.
  - The example has no `sequence`. The codec's metadata() already treats sequence as optional.
- funding (https://docs.qfex.com/websocket/channels/mds/funding_rate):
  - Subscribe channel: `funding`, not `funding_rate`.
  - Frame: {type: "funding", sequence, time, symbol, time_remaining, funding_rate}.
  - The rate is the one that would apply if the window ended now.
  - Pulsed during the calculation window; 0 outside the symbol's market hours.
- underlier (https://docs.qfex.com/websocket/channels/mds/underlier):
  - Subscribe channel: `underlier`.
  - Frame: {type: "underlier", sequence, time, symbol, price, source}.
  - Pulsed and aggregated across exchanges; it is the input to funding.
  - Outside extended hours it arrives with `source: internal`.
- Funding (https://docs.qfex.com/qfex/funding): settled every 60 minutes, only within the symbol's refdata `market_hours`. It has no interest component, and the page states no cap.
- The rate's unit conflicts between pages:
  - The funding page gives F_final = P̄/100 with P̄ in basis points, which reads as a percent.
  - market_stats (https://docs.qfex.com/websocket/channels/mds/market_stats) says rates are "decimal strings, not percentage strings".
  - Its example's annualised_funding_rate (0.0876) is its funding_rate (0.00001) x 8760, which is an hourly decimal fraction.
  - market_stats carries both values in one message, so a public capture settles the unit.
- market_stats gives `time_remaining` in seconds. The funding page gives no unit.

What to do:
1. Decode the three channels into exact events:
   - mark_price into MdEvent::Mark and underlier into MdEvent::Index, as PxExact, never rounded to the grid.
   - funding into MdEvent::Funding, with rate_e12 exact. A value finer than 1e-12 or outside i64 refuses the frame.
   - Each frame is atomic. A symbol or channel not subscribed is refused, as the existing feeds are.
   - md.rs's channel() maps Feed::Mark to `mark_price`, Feed::Index to `underlier` and Feed::Funding to `funding` for subscribe and unsubscribe.
2. Capture:
   - Extend fixtures/qfex/capture_public.mjs to take these three channels and market_stats.
   - Commit a short read-only capture of one symbol on wss://mds.qfex.com, with a README entry and digests as the 2026-10-20 public capture has.
   - From the capture, state the rate's unit:
     - If market_stats' annualised rate equals the rate x 8760, the rate is a decimal fraction per hour.
     - If not, rescale exactly into the event's units.
   - Also state whether time plus time_remaining lands on a settlement boundary.
3. Caps:
   - mark and index are FeedSource::Stream.
   - funding is FundingCaps { source: Stream, interval_reported: false }, since no frame states the interval.
   - next_time_reported is true, and MdEvent::Funding.next is filled from time + time_remaining, only if the capture shows that sum is the settlement time. Otherwise next_time_reported is false and next is None.
4. Underlier source:
   - MdEvent::Index has no field for `source`, and a consumer cannot tell an internal price from an external one.
   - Emit Index only for `source: external`. An `internal` frame emits no event and is counted on the codec, as Hibachi's `counts` does, so the consumer sees the index pause rather than a price it cannot classify.
   - Carrying the source in fbc-core is a separate ticket if the owner wants it. Do not grow fbc-core here.
5. Out of scope:
   - Discovery's FundingSpec stays Unknown. No cap is documented, and funding runs only within market_hours. Stating it is a separate question.
   - open_interest and market_stats as Stats events.

**Done when:** fbc-venue-qfex tests prove the following. Each documented example and each captured frame of mark_price, underlier and funding decodes to the exact MdEvent::Mark, Index or Funding, with venue time and sequence where present. The funding rate is scaled as the committed capture's README shows its unit to be. An internal underlier emits no event and is counted. A malformed or out-of-range number refuses the whole frame. Subscribe and unsubscribe frames name mark_price, underlier and funding. Caps declare mark and index as Stream and funding as Stream with interval_reported false, and next_time_reported only as the capture supports. The capture under fixtures/qfex/live/ carries its README entry and digests and records what it showed about the unit and time_remaining. scripts/check.sh passes.

#### FBC-qyqw Decision: what an echoing QFEX RateLimited err or ack keeps in clear, so replay decodes as live (0126, 0028) — 2026-11-04 · 4e6973a4

Intent: FBC-zeb0 cannot meet its done line under the records as they stand, and only the owner can say which record gives way. This ticket is that record. It must land before FBC-zeb0.

The conflict:
- 0126:16-19 has the codec emit Effect::RateLimited with the parsed retry hint, and with an operation 'only when the echo names a known bucket'. 0126:21 says: 'The entire inbound frame is redacted when it can echo a request.'
- 0028 item 4 (0028:41-44) and ExecCodec::redact_inbound's contract (crates/fbc-core/src/codec.rs:1124-1135) hand replay the frame with its spans blanked. So the codec must decode the same events and effects whatever bytes the spans hold. 0028:92-93: a codec whose decoding depends on a span's bytes 'must keep the value elsewhere or the spans must shrink'.
- On main, crates/venues/fbc-venue-qfex/src/rate.rs takes the bucket from incoming_message.type (rate.rs:27-46) and the hint from the free-text message (rate.rs:49-52, 67-78).
  - Its echoed_frame_spans (rate.rs:80-89) puts one span over the whole frame whenever the frame names incoming_message, with JSON escapes decoded. So even the rate page's own example, which echoes only {}, is blanked whole.
  - The journal reads a span back as the byte '2' (0028 item 5), so replay loses the envelope, the error_code, the echo's type and the hint alike.
  - Nothing on main decodes a private frame yet (crates/venues/fbc-venue-qfex/src/lib.rs:180-190: plan_exec is empty and exec_codec is None). The defect stays latent until FBC-zeb0.
- Draft PR #196 wires this. On its branch (ticket/FBC-lqa8, 39d4e09f):
  - crates/venues/fbc-venue-qfex/src/exec/mod.rs:251-253 pushes the effect from the parsed frame, and redact_inbound (:303-310) returns the whole-frame span first.
  - Its src/auth.rs:206-210 says a redacted frame 'replays as undecodable'.
  - Live holds the budget. Replay reconnects, at :265-266, or at :215-219 when the blanked frame does not parse.
- The same rule reaches the generic ack that FBC-zeb0 (d) must recognise. QFEX's AsyncAPI (https://docs.qfex.com/websocket/trade.yaml, AckResponse) defines it as {"ack":{"incoming_message":{...}}}. It is blanked whole too, so replay ends an epoch that live kept open.
- 0132 item 3 (0132:180-199) narrows 0126 only in the arm's window. Every other echoing frame stays redacted whole (0132:198-199), and 0132:499-501 says no decoding may rest on such frames.
- Even the arm's window keeps part of the gap.
  - A RateLimited err whose echo equals the arm holds the budget (0132 item 1, 0132:154-156). Item 3 keeps that frame but redacts its message as a span (0132:187), and the message is where QFEX puts the hint. Replay then holds for the fallback window where live held for the hint. rate.rs:44-45 maps the arm's echo to no bucket, so only the hint differs.
  - Any other echoing frame in the arm's window has every scalar inside incoming_message redacted, the echo's type included (0132:193-195). For a RateLimited frame, replay loses the bucket as well.
  - FBC-mfey's journal test ('with the same effects in decoder replay') and FBC-jxau's done line ('an err echoing the arm gives Rejected, or RateLimited with no settlement'; 'replaying the redacted journal gives the same events and effects') inherit this.

What QFEX documents (read 2026-11-04):
- The rate page (https://docs.qfex.com/websocket/rate):
  - It shows a flat frame: {"type":"Err","error_code":"RateLimited","message":"Rate limit exceeded, retry after N seconds","incoming_message":{}}.
  - It names two per-user buckets, general and cancel.
- The errors page (https://docs.qfex.com/websocket/errors) and the AsyncAPI use the nested {"err":{...}} envelope.
  - The envelope example is a RateLimited err whose message carries no hint ('You have exceeded the allowed message rate.'). Its echo is an add_order with its params.
  - The RateLimited example's message is 'Too many requests. Please retry after 200ms.', and it echoes {"type":"cancel_all_orders","params":{}}.
  - message is optional and may be null.
  - incoming_message is an echo 'when available', in the request's {type, params} form. The AsyncAPI also allows a string.
- So a hint exists only in the message text, in two forms, and a bucket only in the echo's type.
- An echo carries the request's params; one example shows a masked to_api_key. 0126:8-9 already treats an echo as untrusted and possibly holding credentials.

Options. Each changes 0126 or 0028, so each needs a record:
- A. Narrow 0126:21 for a RateLimited err and the generic ack, as 0132 item 3 did for the arm.
  - Keep in clear, in either envelope:
    - the envelope, member names and nesting;
    - error_code;
    - the echo's type, only when it is exactly a request type the codec maps to a bucket (never auth);
    - message, only when it is exactly one of the two documented hint forms.
  - Redact as spans: every other scalar in incoming_message (every params value), a string echo, any other message, and the value of every undocumented member.
  - Keep redacted whole: an echo of auth, a frame with JSON escapes or a repeated key, and a malformed frame.
  - The codec decides only from the bytes it keeps in clear.
- B. Narrow 0126:21 less, and stop reading the echo and the hint.
  - Keep only the envelope, member names and error_code in clear.
  - Every RateLimited frame, live and replayed, holds every frame budget for at least the declared window. That is the fallback 0126:18-19 already uses for a missing hint and an absent echo.
  - Less stays in clear, at two costs:
    - every refusal also holds cancels (0126:34-35);
    - a hint longer than the declared window is ignored, so the local hold can end before QFEX's.
- C. Keep 0126:21 and accept that replay diverges.
  - A new record narrows 0028 item 4 for QFEX's echoing frames. It states what replay gives instead (a reconnect where live held the budget or kept the epoch open) and what that means for decoder replay of such a session (0006).
  - The same-effects clauses in the done lines of FBC-zeb0, FBC-mfey and FBC-jxau are dropped for these frames.

Under A or B the record must also say:
- what the codec does live with an echoing frame that still stays redacted whole, such as an echo of auth or a malformed frame, so that live and replay agree, since replay sees only blank bytes;
- whether the record narrows 0132 item 3 in the arm's window, so that a RateLimited err echoing the arm keeps its hint, or whether the codec ignores the hint there too.

Out of scope: an order_response whose status is RATE_LIMITED (FBC-zeb0 (b)) echoes no request. Its account fields fall under FBC-77aa (e)'s span redaction.

Order:
- This record lands before FBC-zeb0, which implements what the record takes. Through the chain it also precedes FBC-mfey's item-3 work and FBC-jxau's RateLimited arm case.
- The tickets on when the codec reports Authenticated (FBC-bsou) and on the probe's own account reads (FBC-h3z1) classify errs and acks under this record too.
- FBC-77aa may land first. Its span-level redaction of frames that echo nothing is unaffected, and echoing frames keep 0126's whole-frame rule until this record lands.

Who acts: owner decision. Once the owner has chosen, an agent drafts the record, quoting that choice. No code changes, and no review path is touched.

**Done when:** Done when:
- A new decision record and its index line land under docs/decisions. The record quotes the owner's choice, as 0132's Context does.
- The record names option A, B or C, or another option the owner states. It says which sentences of 0126 it narrows, and under C which part of 0028 item 4.
- Under A or B, it lists for each documented envelope (flat and nested) which bytes stay in clear and which are spans, for a RateLimited err and for a generic ack. It says what the codec gives live for an echoing frame that stays redacted whole. It says whether it narrows 0132 item 3 for a RateLimited err echoing the arm.
- Under C, it states what replay gives instead for these frames.
- These tickets cite the record wherever it changes them: FBC-zeb0's (a), (d) and done line; FBC-mfey's (5) and journal test; FBC-jxau's RateLimited-arm clause and replay clause.
- scripts/check.sh passes, decisions.sh --check and reference-check included.

The change is under docs/ only, so the proof gate needs no test and no 'No new test' line.

#### FBC-77aa QFEX HMAC signer and private authentication in src/sign and src/auth, recording-only — 2026-11-04 · 5822bc5a

Lands the signing and authentication part of draft PR #196 (ticket/FBC-lqa8 at 39d4e09f) on a fresh linear branch from main, with the defects its 2026-10-29 review found fixed. (a) HMAC-SHA256 over '<32 lowercase hex nonce>:&lt;unix seconds&gt;' in src/sign.rs (https://docs.qfex.com/websocket/channels/trade/authenticate). (b) QfexNonces must not keep every nonce it has ever issued: the runtime reserves nonces on every encode, so the branch's set grows for the whole session; keep uniqueness with bounded memory. (c) Every credential is taken, stored and applied inside src/auth or src/sign: the branch's src/exec/mod.rs takes and holds the raw HMAC secret, which the placement rule forbids even though the word-based grep does not catch it; the codec should hold an opaque handle from src/auth. (d) Explicit primary or subaccount selection and qfex.account_key bound through VenueFactory::exec_account_key (0122), refusing a missing or invalid selection with no fallback to the primary account. (e) Inbound redaction names every account-identifying field QFEX's private frames carry, user_id included (order_response, all_orders rows and fill_response carry it), without blanking whole frames the codec must still decode, so a redacted journal replays to the same events and effects as live. caps.exec stays None and Readiness::Record; plan_exec stays empty and exec_codec None until the codec slice. src/sign.rs and src/auth.rs are review paths: the owner reviews them.

**Done when:** tests/signing.rs: synthetic vectors in fixtures/qfex/signing (marked SYNTHETIC) equal an independent HMAC computation, including nonce 0, nonce u64::MAX (zero padding) and the whole-second floor; a nonce-source test reserves far more nonces than its bound while its memory stays bounded and no nonce repeats inside the window; account selection refuses missing, malformed and non-canonical values with no primary fallback; exec_account_key returns the configured key; a redaction test shows the public key, subaccount UUID, signature and user_id never reach a journal record in clear and that the redacted record replays to the same decode; no credential is read or stored outside src/auth or src/sign; scripts/check.sh passes; the owner has reviewed src/sign.rs and src/auth.rs.

#### FBC-zeb0 QFEX private trade-stream codec, recording-only: authenticate, subscribe, rate feedback, inspect private state — 2026-11-04 · 3df1b8b5

Lands the codec core of draft PR #196 (QfexExec: on_open with its two nonces, the documented and the observed auth replies, subscriptions, rate-limit feedback that never settles a sent request (0126), and inspection of order, fill, page and position shapes) on a fresh linear branch from main, with the defects its 2026-10-29 review found fixed. (a) Replay contract (decision 0134): the branch derives Effect::RateLimited from a frame the journal redacts whole (any frame echoing incoming_message), so replay sees an undecodable frame and reconnects where live held the budget; fbc-core's redact_inbound contract requires what the codec decodes not to depend on redacted bytes. redact_inbound keeps every err, flat and nested, and the generic ack as 0134 items 1 to 4 list: the envelope, member names, nesting, "Err" and a documented error_code in clear; the echo's type only when the codec maps it to a bucket (never auth); a RateLimited err's message only when it is exactly one of the two documented hint forms; every other value a span, a string's inside its quotes. An echo of auth, a frame with a backslash or a repeated member name, and a malformed frame stay redacted whole. The codec decides only from the bytes kept in clear (0134 item 5), and answers a frame it keeps whole exactly as it answers any input that is not a JSON object, which is what replay hands it (0134 item 6). Once authenticated, an err with a documented code other than AlreadyAuthenticated, PermissionDenied, KycRequired and TncRequired is counted by its code and leaves the epoch open, its request Unknown at its deadline and never resent; those four, an undocumented code and every non-rate err before authentication end the epoch (0134 item 5). (b) Both documented rate-limit envelopes (top level and nested {"err":{...}}, https://docs.qfex.com/websocket/rate and the errors page) and an order_response whose status is RATE_LIMITED hold the shared provider-user budget. (c) Private numbers parse exactly, never through f64. (d) The generic ack frame QFEX's AsyncAPI documents is recognised from the bytes 0134 keeps in clear rather than ending the epoch, and settles nothing (0134 item 5). (e) The documented 60-second authentication deadline is the codec's own timer and fires only in its epoch. (f) correlation.rs, which sits outside the module tree on the branch, is either compiled and tested or kept as test code only. (g) The positions channel is subscribed beside order_responses and fills. Valid private state still ends the epoch without emitting an Order, Fill, Position or Resync event until the normalization ticket; caps.exec stays None and Readiness::Record. The factory keeps plan_exec empty and exec_codec None, as on main, unless a decision record amends VenueFactory's documented contract (None for a venue without order entry); tests may construct the codec directly.

**Done when:** tests/private_codec.rs: authentication then the three subscriptions for a primary and for a subaccount selection; a rate-limit frame in either documented envelope, with each of the two documented hint forms (0134 item 3), and a RATE_LIMITED order status each give Effect::RateLimited with that hint and no settlement or reconnect; a RateLimited err whose message is in neither form gives no hint, and one whose echo's type the codec maps to no bucket gives no operation; once authenticated, an err with each documented request code (InvalidJSONFormat, InvalidParameter, ServerError, InvalidOrder, InvalidOrderId) is counted by its code, settles nothing and keeps the epoch open, while AlreadyAuthenticated, PermissionDenied, KycRequired, TncRequired and an undocumented code each reconnect within their own epoch only (0134 item 5); a generic ack is recognised and keeps the epoch open; the journal keeps each such frame as 0134 items 2 to 4 list, and replaying the redacted journal of that session gives the same events, effects and counts; a frame kept whole (an echo of auth, a backslash, a repeated member name) gives live exactly what its blanked bytes give in replay (0134 item 6); an auth failure, an auth reply missing past 60 s and a malformed frame each reconnect within their own epoch only; a private quantity with 20 significant digits parses exactly; every recognised private state frame ends the epoch with no Order, Fill, Position or Resync event; scripts/check.sh passes.

#### FBC-blcw QFEX order commands encoded offline: limit GTC, post-only (ALO) and IOC places; cancel and get_order by venue UUID — 2026-11-04 · 34e951db

Lands draft PR #196's order encoder, widened to the owner's v1 scope of 2026-10-29: limit orders with GTC, ALO (post-only) and IOC time in force (https://docs.qfex.com/websocket/channels/trade/add_order, https://docs.qfex.com/api-reference/enums); cancel_order and get_order by the venue's order UUID only, since a cancel by client id may cancel several orders of the symbol; charges in tenths of QFEX weight units on the shared provider-user buckets (0123, 0128). What QFEX leaves undocumented or contradictory is refused, not guessed: modify_order stays Unsupported until a capture settles whether its quantity is the total or the remaining quantity and how a partially filled order is modified (the enums page names CANNOT_MODIFY_PARTIAL_FILL); reduce_only is refused until its semantics are captured; no decode assumes an ALO's crossing outcome (the enums page says rejected, the order-types page cancelled). No reply settles a request: each sent command ends Unknown at its deadline unless a later decision, on evidence, says otherwise; reply correlation stays candidate-only. caps.exec stays None and Readiness::Record.

**Done when:** tests/private_orders.rs: each supported place (GTC, ALO, IOC) encodes the documented add_order frame for the selected account with its charge; an off-grid price, an out-of-range quantity, reduce-only, modify, a client-id cancel or query, batches, cancel-many, cancel-all and the cancel-on-disconnect arm (true and false) each refuse with nothing written; cancel and get_order by venue UUID encode exactly; an rpc timeout gives Unknown; no reply frame settles a request; scripts/check.sh passes.

#### FBC-bsou QFEX codec reports Authenticated only once QFEX confirms its private subscriptions (0132 item 1) — 2026-11-04 · 271fcae9

Decision 0132 item 1 (docs/decisions/0132-a-qfex-order-entry-session-meets-0058-only-on-a-captured-arm.md:145-147) sets when QFEX's codec may report the stream authenticated. Two things must both have happened: authentication has succeeded, and QFEX's `subscribed` frames have confirmed the order_responses and fills subscriptions. The record's reason: "So, if QFEX reports what the arm cancels, the session hears it." QFEX's note says enabling cancel-on-disconnect cancels the account's open orders (0132:55-57), and the page's only example response is one CANCELLED order_response per order cancelled (0132:50-51). Whether QFEX reports arm-time cancels at all is what FBC-9sk2's drop test measures (0132 item 4).

No open ticket carries item 1:
- 0132's Consequences list of what FBC-mfey lands (0132:558-564) leaves it out.
- FBC-zeb0's done line tests "authentication then the three subscriptions" but not when Authenticated is reported.
- FBC-blcw, FBC-mfey, FBC-l931, FBC-jxau, FBC-9sk2 and FBC-jdj7 do not mention it.

Draft PR #196 (ticket/FBC-lqa8 at 39d4e09f), which FBC-zeb0 re-lands, does the opposite:
- crates/venues/fbc-venue-qfex/src/exec/mod.rs:228-238: on the auth reply it pushes ConnState::Authenticated (231-237), then queues subscribe frames for order_responses and fills only (238; 121-133).
- mod.rs:255-257: it ignores every `subscribed` frame.
- tests/private_codec.rs:135-145: its test pins Authenticated on the auth reply alone.

Main's Paradex codec reports Authenticated first and subscribes after (crates/venues/fbc-venue-paradex/src/exec/read_only.rs:331-341). Copying that pattern brings the defect back.

Why it matters: the runtime acts on Authenticated in the same turn.
- On that event it marks the epoch ready (crates/fbc-runtime/src/exec_session.rs:2345-2352).
- It then writes the frame's effects and sends ArmCancelOnDisconnect(true) and the resync (exec_session.rs:1165-1183, 1591-1655; 0058:24-30).
- So in the draft's order the arm goes out right behind the subscribe frames, before QFEX has confirmed any of them.
- If QFEX refuses a subscription or never confirms it, the epoch is armed, and after FBC-jxau it resyncs and places, with no order_responses channel at all. The registry then keeps counting an order the account no longer holds (0132:625-626).
- Confirming every subscription first also means nothing that answers a subscribe can arrive in the arm's window (0132:188-199).

What to build, in crates/venues/fbc-venue-qfex/src/exec/ (no src/auth or src/sign change expected):

(1) Hold Authenticated until the subscriptions are confirmed.
- After a successful auth reply, documented or observed shape, the codec sends one subscribe frame each for order_responses, fills and positions and pushes no Conn event. The positions channel is FBC-zeb0 (g), and the three are separate commands in https://docs.qfex.com/websocket/trade.yaml.
- It pushes ConnState::Authenticated once per epoch, on the last of the three `{"subscribed":"<channel>"}` confirmations, in any order (https://docs.qfex.com/websocket/channels/trade/order, https://docs.qfex.com/websocket/channels/trade/fills, https://docs.qfex.com/websocket/channels/trade/positions).
- Waiting for positions goes further than item 1, which names two channels. It leaves none of the epoch's subscriptions outstanding when the arm goes out. The positions page says the acknowledgement is sent even when no position is cached, so waiting for it cannot stall on missing data.
- Only a `subscribed` frame naming a channel this epoch subscribed, the first time, confirms that channel. These confirm nothing: a confirmation of balances or stop_orders, a repeat, and a generic `ack` (FBC-zeb0 (d)). The channel a subscribe names sits in its params. 0126:21 redacts an echoing `ack` whole, and every option the decision ticket FBC-qyqw lists (what an echoing RateLimited err or ack keeps in clear) keeps params values redacted, so an `ack` names no channel the codec may read.

(2) Frames between the auth reply and the last confirmation.
- They are expected: on subscribe, QFEX immediately queues one position_response per cached position (positions page).
- They confirm nothing and take the same path as frames after Authenticated: FBC-zeb0's rule that a private state frame ends the epoch, and FBC-mfey's item (6) once it lands.
- They do not take the unauthenticated-stream path, which reconnects on any frame (draft mod.rs:245-247).

(3) Refusals.
- QFEX documents no subscription-specific refusal, but "All websocket channels may return an error frame instead of the expected response" (https://docs.qfex.com/websocket/errors).
- An err between the auth reply and the last confirmation ends the epoch (Effect::Reconnect).
- The exception is RateLimited: it gives Effect::RateLimited (0126), and the confirmation stays pending until the deadline in (4).
- An `unsubscribed` frame for a channel the epoch subscribed ends the epoch, before or after Authenticated. The codec never unsubscribes, and without order_responses or fills the session stops hearing cancels and fills. This rule also goes further than item 1.
- None of these outcomes may read a redacted byte. Main's crates/venues/fbc-venue-qfex/src/rate.rs:80-89 redacts every frame naming incoming_message whole (0126:21; crates/fbc-core/src/codec.rs:1036-1039). Classify an err as FBC-zeb0 (a) and (b) do, under what that decision's record keeps in clear.

(4) Deadline.
- QFEX documents no subscription deadline, and the runtime's attempt deadline covers only opening (crates/fbc-runtime/src/pacing.rs:5).
- So a confirmation that never comes would leave the epoch open and unready. Until Authenticated the session refuses every submission, cancels included, as NotSent(Disconnected) (exec_session.rs:84-92, 1455-1471).
- This ticket's choice: FBC-zeb0 (e)'s 60-second authentication timer (https://docs.qfex.com/websocket/channels/trade/authenticate) runs from on_open until the last confirmation, not only until the auth reply. If any confirmation is missing when it fires, it ends that epoch only (Effect::Reconnect).
- QFEX documents the 60 seconds for authentication only. The alternative is a configured key alongside FBC-mfey's qfex.exec.* settings.

Landing order:
- After FBC-zeb0, whose auth reply, subscriptions, timer and tests this changes; so also after the echo-redaction decision (FBC-qyqw), which lands before FBC-zeb0.
- Before FBC-mfey, the first ticket that lets an ExecSession open this codec (under preprod_probe). Its one-arm and arm-window tests depend on when the arm goes out.
- That puts it ahead of FBC-l931's first pre-production connection.

Who acts: agent only. The owner reviews only if the change reaches crates/*/src/auth* or crates/venues/*/src/sign*.

**Done when:** crates/venues/fbc-venue-qfex/tests/private_subscribe.rs constructs the codec directly and shows the following, for a primary and a subaccount selection:
- The auth reply, in its documented and its observed shape, sends the order_responses, fills and positions subscribe frames and pushes no Conn event.
- ConnState::Authenticated is pushed exactly once, on the third confirmation, for at least two different confirmation orders.
- A confirmation of balances, a repeated confirmation and an `ack` confirm nothing.
- A position_response before the last confirmation takes the after-authentication path and confirms nothing.
- Before the last confirmation, a non-rate err ends the epoch with Effect::Reconnect, and a RateLimited err gives Effect::RateLimited with Authenticated still withheld.
- An `unsubscribed` frame for a subscribed channel ends the epoch, both before and after Authenticated.
- With only two confirmations, the 60-second timer from on_open ends that epoch, and an earlier epoch's timer does nothing.
- Each case's frames, fed to a fresh codec with their redact_inbound spans blanked as decoder replay hands them, give the same events and effects as live, except where the echo-redaction decision's record says replay of an echoing frame diverges.
- No test in the crate asserts Authenticated on the auth reply alone, as the draft's tests/private_codec.rs:135-145 on ticket/FBC-lqa8 did.
- scripts/check.sh passes.

#### FBC-s8wq QFEX ids: one cited client-id format for encoder and caps; one order-id rule for decode, cancel and get_order — 2026-11-04 · 942fa664

Nothing ties the wire format of QFEX client ids to the caps that decode them. Separately, the draft encoder refuses to cancel or query order ids that its own decoder accepts.

Why it matters:
- OrderCaps.client_id is mandatory (crates/fbc-core/src/caps.rs:103; no Default, AGENTS.md:1004). Adapters supply only the wire format (0004:28-31). DecodeScope reads every client id a venue echoes with that field (crates/fbc-core/src/scope.rs:68-70). Paradex's encoder takes its format from the same field (crates/venues/fbc-venue-paradex/src/exec/encode.rs:269-270).
- Draft PR #196 (ticket/FBC-lqa8 at 39d4e09f) holds the encoder FBC-blcw re-lands. It hard-codes encode_cid(&ClientIdFormat::Uuid, ..) (crates/venues/fbc-venue-qfex/src/exec/order.rs:29; crates/venues/fbc-venue-qfex/tests/private_orders.rs:205), while its caps stay exec: None (crates/venues/fbc-venue-qfex/src/caps.rs:16).
- FBC-mfey's probe ExecCaps must set OrderCaps.client_id under 0132 item 6's rule (0132:358-359). Item 6's fixed list (0132:360-368) names no format, and neither blcw's done line nor mfey's ('declares item 6's ExecCaps') ties the encoder's format to the caps.
- If the two differ, every client id QFEX echoes decodes Unparseable. fbc-oms sees that as an event without our client id, which is 0132 item 7's first stop condition (0132:442-443).
- 0132's report list asks whether QFEX accepts 'the client ids the probe mode's ClientIdFormat produces' (0132:593-595), so the format must be fixed before FBC-9sk2's first place.

What QFEX documents (read 2026-11-04):
- add_order's client_order_id is a string: 'Optional client-assigned ID for tracking orders. If empty, one is generated.' (https://docs.qfex.com/websocket/channels/trade/add_order). The AsyncAPI gives only type: string, with no format, maxLength or pattern (https://docs.qfex.com/websocket/trade.yaml). No page states a length or a character set, yet the enums page lists INVALID_CLIENT_ORDER_ID, 'Client order ID is invalid.' (https://docs.qfex.com/api-reference/enums).
- The get_order and get_user_orders example responses carry client_order_id 7a257796-a9c1-49bd-a80b-bcccdc81c103, a lowercase, hyphenated, 36-character UUID (https://docs.qfex.com/websocket/channels/trade/get_order, https://docs.qfex.com/websocket/channels/trade/get_user_orders). It may be an id QFEX generated, since the add_order, cancel_order and modify_order example responses carry "".
- The other examples are short hyphenated labels: my-client-oid-123 (cancel_order), my-order-001 (https://docs.qfex.com/websocket/errors) and maker-sell-001 (https://docs.qfex.com/websocket/channels/trade/order).
- fbc-core's ClientIdFormat::Uuid has the shape of that example: an RFC 9562 version 8 UUID, lowercase and hyphenated, 36 characters (crates/fbc-core/src/cid.rs:14-17). Paradex declares it too (crates/venues/fbc-venue-paradex/src/exec/caps.rs:162-164). Under 0054's rule that each value cites its page, it is the format the pages show in that field. Whether QFEX accepts it when we send it, at full length, is what 0132:593-596 asks the run.
- Under it, the shapes other systems send QFEX decode Unparseable (crates/fbc-core/src/cid.rs:137-147). That covers QFEX's example ids above and the decimal millisecond counter the public Java library's QFEX broker writes (https://github.com/FueledByChai/FueledByChaiTrading/blob/88c30a2da25e282e06ca42fed2bc88b45a339b35/implementations/broker-api/qfex-broker-api-impl/src/main/java/com/fueledbychai/broker/qfex/QfexBroker.java#L62 and #L124-L126).

Venue order ids, in the same draft:
- The encoder sends cancel_order and get_order only for an id that passes valid_uuid_v4, which requires version nibble 4 and variant 8, 9, a or b (crates/venues/fbc-venue-qfex/src/exec/order.rs:141-157).
- The private decoder accepts any 36-character 8-4-4-4-12 hex id as an order or fill id (crates/venues/fbc-venue-qfex/src/exec/private.rs:164-193).
- So the codec can decode an order's id and then refuse that order's cancel as Unencodable. The probe caps declare no cancel-all (0132:364), so fbc-oms, the kill switch included, cancels only by explicit reference (AGENTS.md:431). That order could not be cancelled.
- QFEX calls order_id a UUID v4 (https://docs.qfex.com/websocket/channels/trade/cancel_order, https://docs.qfex.com/websocket/channels/trade/modify_order). Yet modify_order's own example response carries 88888888-4444-4444-4444-1234567890ab, whose variant nibble is 4, so valid_uuid_v4 refuses it. The errors page asks only for 'a valid order UUID' (InvalidOrderId). No capture exists yet.

The change, in crates/venues/fbc-venue-qfex:
1. One public crate constant for the client-id format, ClientIdFormat::Uuid, with the pages above cited beside it. The encoder spells every client_order_id with it, and no other ClientIdFormat literal remains in src/. FBC-mfey's probe ExecCaps then declare it as OrderCaps.client_id.
2. One venue order-id rule: 36 characters in the 8-4-4-4-12 hex form, any version or variant, either case. The private decoder's order ids and the encoder's cancel_order and get_order all use it. The probe account-reads ticket (FBC-h3z1) decodes get_user_orders rows by the same rule. FBC-jdj7 may narrow every side together on captured ids.
3. fixtures/qfex/conformance/ids_roundtrip/java_era.txt: made-up ids in the shapes other systems send QFEX, as fixtures/paradex/conformance/ids_roundtrip/java_era.txt does for Paradex. A README line says the values are made up. FBC-jdj7's named-suite run reads the file later (crates/fbc-conformance/src/suite/ids.rs:14-19, :58).

Order: after FBC-blcw, so the encoder this ticket changes exists and the test can hold it to the constant and the rule. Before FBC-mfey, so the probe caps declare the constant. That also puts it before FBC-jxau decodes order updates through DecodeScope and before FBC-9sk2 sends the first place. blcw's interim literal and v4-only check reach no run, because blcw and zeb0 keep caps.exec None, plan_exec empty and exec_codec None until mfey's probe mode. The per-symbol order-list ticket (FBC-99w5) also edits the encoder after blcw; whichever lands second rebases.

If FBC-9sk2's run shows QFEX refusing these ids (INVALID_CLIENT_ORDER_ID) or echoing them altered (0132:593-596), the format change is a follow-up ticket citing the capture. An altered echo also stops the probe until a new record or the owner's reconciliation decides (0132:439-443).

Who acts: agent only. Nothing here is under src/sign* or src/auth*. No new record is needed, because 0132 item 6 already governs this cap value through 0054's rule.

**Done when:** crates/venues/fbc-venue-qfex/tests/ids.rs proves the following:
- The crate's client-id format constant is ClientIdFormat::Uuid.
- For a CidMint's first ids and for one of the last ids a namespace can issue, the encoder's add_order frame carries as client_order_id exactly encode_cid under the constant: 36 characters of [0-9a-f-]. decode_cid under the constant reads each as ours in our namespace and as foreign in another.
- Every id in fixtures/qfex/conformance/ids_roundtrip/java_era.txt decodes Unparseable under the constant. The file lists made-up ids in the shapes of QFEX's documented example client ids (a version 4 UUID and hyphenated labels) and of a decimal millisecond counter, and its README line says they are made up.
- The shared venue order-id rule accepts every example order_id in the responses on QFEX's add_order, get_order, cancel_order and order pages, modify_order's 88888888-4444-4444-4444-1234567890ab, a version 7 UUID and an upper-case UUID.
- It refuses an empty id, a 35-character id, a 37-character id, a non-hex character and a misplaced hyphen.
- cancel_order and get_order encode for every id the rule accepts, modify_order's example and the version 7 UUID included. They refuse an id the rule refuses, with nothing written.
- An order_response and a fill_response naming 88888888-4444-4444-4444-1234567890ab pass the private codec's inspection.

scripts/check.sh passes.

#### FBC-fuis fbc-conformance suite: probe orders sized above min_notional, cancel-all requests compared with their stream, and amend variants with no nameable reference — 2026-11-04 · e0911de2

Follow-up to FBC-8ew (PR #77), from its last Codex review (head 9f5ace0), beyond FBC-8ew's done line and left after its three review rounds:
- r4189398089: the suite's probe orders use the instrument's min_size and a grid-valid price but ignore InstrumentSpec::min_notional and max_order_size, so a codec that validates them refuses the positive controls; choose a price and quantity that satisfy both (or refuse a setup where none does, by name).
- r4189398084: caps_truthful's cross-instrument cancel-all comparison compares frame bytes without Effect::Send::stream, so an adapter whose per-instrument exec streams carry identical connection-scoped cancel-alls is reported as widened; compare (stream, bytes).
- r4189398073: amend variant probes on caps whose AmendCaps.refs name no usable reference (empty, or PlacementNonce only) expect only the shape's refusal; accept Unsupported as the alternative there (or skip them).
Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack).

Serves BT-502. Decisions: 0003, 0014.

**Done when:** Done when tests in crates/fbc-conformance/tests/ show caps_truthful and commands_selfcontained passing a codec that refuses orders below min_notional or above max_order_size on a setup whose min_size at the probe price is below min_notional, caps_truthful passing a toy variant whose identical cancel-all frames go to per-instrument streams, and caps_truthful accepting Unsupported for a flag-conflict amend variant when AmendCaps.refs names no usable reference.

#### FBC-q49i CI: free runner disk before scripts/check.sh so the coverage build fits — 2026-11-05 · 46a32524

CI run 42002300979 on PR #230 (head 8ba83d3c) failed in its last step, the coverage ratchet: the instrumented cargo llvm-cov build of fbc-runtime's test binaries died with 'rustc-LLVM ERROR: IO failure on output stream: No space left on device'. Every earlier step passed, and the change only touched fbc-conformance's suite and tests; #229's run passed coverage an hour earlier at the same size, so every PR's check now sits near the ubuntu-latest runner's free disk and will fail again as the workspace grows. Fix it in .github/workflows/loop.yml, which this project owns (loop-kit-sync copies only scripts, prompts, templates and loop.toml.example): a step before the check that prints df -h /, removes preinstalled toolchains the check never uses (for example /usr/share/dotnet, /usr/local/lib/android, /opt/ghc, /opt/hostedtoolcache/CodeQL) with plain shell, no new third-party action, and prints df -h / again. If that is not enough, deleting target/release after the release build belongs in scripts/check.sh, a kit copy, so it is a kit change and a ticket of its own. Keep ruleset-check.sh passing on loop.yml.

**Done when:** scripts/ruleset-check.sh passes on ci/ruleset.json and .github/workflows/loop.yml; the ticket's own PR's CI run prints df -h / before and after the new step, shows the space it freed, and passes the full check including the coverage ratchet; no third-party action is added.

#### FBC-z2s fbc-conformance: the conformance toy's trades, funding, mark and index feeds, and stats from a connectionless poll endpoint — 2026-11-04 · ea514856

Intent: FBC-z6v's fourth slice: Codex r4172917344 and r4172649862 (MdCaps sources checked against the codec's transport: Stream feeds only on a socket codec, Poll feeds only on a poll codec), r4172456290 and r4172752101 (an MdTransport::Poll endpoint, 0014 item 9), r4172917328 (polling stops when the last subscription is removed), r4172917318 (negative open interest or volume refused).

Scope in crates/fbc-conformance/src/toy/ and crates/fbc-conformance/tests/: trades, funding, mark and index decoded into their MdEvents; stats polled over HTTP under the codec's own timer.
Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack).

Serves BT-502. Decisions: 0003, 0014, 0027.

**Done when:** Done when tests in crates/fbc-conformance/tests/ show the conformance toy decoding trades, funding, mark and index into their MdEvents, refusing a Stream feed on its poll codec and a Poll feed on its socket codec, polling stats over HTTP under its own timer until the last stats subscription is removed, and refusing negative open interest or volume with nothing pushed.

#### FBC-ord5 fbc-venue-hibachi: discovery maps exchange-info's published maintenance windows into each contract's SessionCalendar as ClosedWindows — 2026-11-04 · 2aeb36b2

Decision 0125's Consequences say Hibachi's crate maps its published maintenance windows to ClosedWindows. FBC-jyyl's discovery left them out: it reads marketOpenTimestamp and marketCloseTimestamp into first_open and final_close and gives FX contracts the New York weekend, but sets no ClosedWindow. FBC-1632's re-read halts a market at the begin of each window the last read published, through TradingStatus, so the effect on order entry is covered there. The calendar is still incomplete for any reader of is_open, such as SimVenue honouring the calendar (0125's follow-up). maintenanceWindow (and currentMaintenanceWindow) bounds are decimal Unix seconds, a number or a string: the spec types them as strings, and the SDK's types.py MaintenanceWindow and its test data as numbers. Sources: the Market API spec's ExchangeInfo schema, the public SDK at 14a76b9 (python/hibachi_xyz/types.py), and api-doc.hibachi.xyz's Exchange Listings.

**Done when:** fbc-venue-hibachi's discovery maps each maintenanceWindow in GET /market/exchange-info into a ClosedWindow on every contract's sessions calendar (begin inclusive, end exclusive, rounded toward closed). A window whose bound is not a decimal Unix second no later than 2100-01-01 UTC, or whose end is not after its begin, refuses the answer as malformed naming maintenanceWindow. A hand-built SYNTHETIC fixture in fixtures/hibachi/rest with two windows (one bound a number, one a string) is decoded in tests/discover.rs, showing is_open false inside each window and true just outside, and a contract with no other calendar (ETH) gaining one.

#### FBC-7y5e fbc-conformance price_grid: size its post-only orders inside each instrument's min_notional and max_order_size — 2026-11-05 · 14628deb

Follow-up to FBC-fuis. price_grid (crates/fbc-conformance/src/suite/grid.rs, send()) places every price it quantizes, on every instrument of the setup, as a post-only order of the instrument's min_size (one lot at least), ignoring InstrumentSpec::min_notional and max_order_size. A codec that validates them refuses those orders, and price_grid reports the grid as broken. FBC-fuis sized the orders the harness builds (caps_truthful, commands_selfcontained, encode_deterministic and the order-entry checks) inside the first instrument's limits, at one price; price_grid's prices are many and fixed by the grid's boundaries, so each needs a size of its own (the least within max_order_size reaching min_notional at that price), or the setup refused by name where none fits. The harness's probe() search can be reused. Error paths are tested too, so the workspace stays above the coverage floor.

Serves BT-502. Decisions: 0003, 0004.

**Done when:** Done when a test in crates/fbc-conformance/tests/ shows price_grid passing a codec that refuses orders below min_notional or above max_order_size, on a setup whose min_size at the probed prices is below min_notional, and failing by name a setup where no size within max_order_size reaches min_notional at a probed price.

#### FBC-6rfe fbc-conformance: the suite's synthetic venue order ids take a shape a venue's order-id rule accepts — 2026-11-05 · e53911ac

The named conformance suite builds every command that names a venue order id from Harness::vids (crates/fbc-conformance/src/suite/harness.rs:319-327), which spells them conformance-0, conformance-1 and so on. caps_truthful, commands_selfcontained, the grid checks and the encode helpers send cancels, amends and queries by those ids (Ids::carrying, harness.rs:525). A venue whose encoder holds venue order ids to a documented form refuses them as Unencodable before any capability is probed. QFEX is one: FBC-s8wq makes its one venue order-id rule a UUID's 8-4-4-4-12 hex form (crates/venues/fbc-venue-qfex/src/exec/ids.rs, is_venue_order_id), shared by its private decoder and its cancel_order and get_order encoder. So when FBC-jdj7 runs the named suite on the QFEX factory, the checks that send by venue id would report breaches that are about the suite's made-up ids, not about QFEX's caps. The suite needs venue order ids in a shape the venue under test accepts: for example a UUID-shaped default, or ids the adapter's setup supplies, read by the checks in place of conformance-&lt;i&gt;. Paradex and the conformance toy must keep passing with whatever is chosen.

**Done when:** fbc-conformance's suite builds its venue order ids so that an adapter whose encoder accepts only UUID-shaped venue order ids passes caps_truthful and commands_selfcontained: a test in crates/fbc-conformance/tests/ runs those checks against a toy whose cancels and queries refuse any venue id that is not a UUID's 8-4-4-4-12 hex form, and they report no breach; the Paradex suite (crates/venues/fbc-venue-paradex/tests/conformance.rs) still passes; scripts/check.sh passes.

#### FBC-tgt fbc-runtime: decoder replay drives the order-entry session from a journal — 2026-11-04 · 27405339

Intent: 0006's replay for order entry, which FBC-3kz leaves out of scope: journaled inbound frames, HTTP results and timer firings fed to a fresh ExecCodec in journal order with their recorded stamps, nonce blocks and encode contexts, through the same session code as live; effects are not executed.

Scope in crates/fbc-runtime, beside FBC-3kz's market-data replay.
Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack).

Serves BT-202. Decisions: 0006, 0014.

**Done when:** Done when a test in crates/fbc-runtime/tests/ replays a journal the runtime wrote from a conformance-toy order-entry session spanning two epochs, an HTTP result and a timer, and shows the replayed execution events (stamps, venue meta and bodies) equal the live session's on two replays.

#### FBC-7s2a fbc-conformance amend_ack: amend the probe order to a price whose notional still reaches min_notional — 2026-11-05 · f30809a9

Follow-up to FBC-fuis. amend_ack's amended() (crates/fbc-conformance/src/suite/orders.rs) amends the harness's order to the valid price one step below its own where the price is amendable, keeping its size. FBC-fuis sizes that order to the least that reaches the instrument's min_notional at the harness's price, so one step below it is under the minimum, and a codec (or the stub's venue) that validates min_notional refuses the amend: amend_ack then reports the venue's amend acknowledgement as broken. Choose an amended price and size that still reach min_notional (the price one step above, or a size raised within max_order_size), or skip by name where none does. Error paths are tested too, so the workspace stays above the coverage floor.

Serves BT-502. Decisions: 0003, 0014.

**Done when:** Done when a test in crates/fbc-conformance/tests/ shows amend_ack passing a toy whose stub or codec refuses an amend below its instrument's min_notional, on a setup where the harness's order is sized to just reach min_notional at its price.

#### FBC-99w5 QFEX reads each symbol's refdata order_types and order_time_in_force and refuses an unlisted place unsent — 2026-11-04 · f6fc5d91

Intent: QFEX states, per symbol, the order types and times in force its reference data lists, and nothing here reads them. FBC-blcw's encoder will send limit GTC, ALO (post-only) and limit IOC places on every symbol. A place whose type or time in force a symbol does not list can be expected to be refused: the enums page has INVALID_ORDER_TYPE and INVALID_TIME_IN_FORCE. No page says in words that the lists are enforced. A refused place has still been sent and charged to the shared provider-user buckets (0123, 0128), and until captures show our client id echoed it ends Unknown.

What QFEX documents (read 2026-11-04):
- GET /refdata (https://docs.qfex.com/api-reference/rest/market-data/refdata, OpenAPI contract 2026-10-30):
  - RefdataSymbol has 20 required fields and additionalProperties false.
  - `order_types` and `order_time_in_force` are each an array of strings or null, with no enum, description or example.
- The refdata channel page (https://docs.qfex.com/websocket/channels/mds/refdata) says its payloads mirror the REST fields. Its example has `"order_types": ["LIMIT", "MARKET", "ALO"]` and `"order_time_in_force": ["GTC", "IOC", "FOK"]`, the OrderType and OrderTimeInForce names on https://docs.qfex.com/api-reference/enums.
- In QFEX's terms, post-only is the ALO order type, not a time in force. The Instruction Availability Table on https://docs.qfex.com/qfex/order-types admits:
  - ALO with GTC only;
  - limit with GTC, IOC and FOK;
  - market with IOC only.
- No page says what a null list means.

What main has (e2902afd):
- crates/venues/fbc-venue-qfex/src/discover.rs:154-215 reads nine fields of each entry, neither list among them. fixtures/qfex/rest/refdata.json, hand-built (FBC-e3g7), carries neither list, and fixtures/qfex/README.md has no entry for it.
- A list can reach an encoder only through the spec:
  - ExecCodec::encode sees the instrument only through `specs: &SpecTable` (crates/fbc-core/src/codec.rs:1074-1082).
  - Discovery's only output is InstrumentSpecDraft (crates/fbc-core/src/venue.rs:558-564).
  - Neither InstrumentSpec (crates/fbc-core/src/instrument.rs:51-108) nor InstrumentSpecDraft (crates/fbc-core/src/resolve.rs:327-349) has such a field.
  - OrderCaps' kinds, tifs and post_only (crates/fbc-core/src/caps.rs:66-74) are venue-wide, and caps() is built before discovery.
- 0003:29-30: a behaviour the model cannot express grows it, by a new mandatory field and a decision record. 0125 item 1 added sessions and signing to both types that way, in FBC-zar's own commit.
- 0132:365 fixes the probe's "limit GTC or IOC, and post-only GTC" venue-wide. Draft PR #196's encoder writes LIMIT/GTC with no per-symbol check (ticket/FBC-lqa8, crates/venues/fbc-venue-qfex/src/exec/order.rs:19-41).

What to do:
1. Write a new decision record, augmenting 0003, 0035 and 0125. It says:
   - InstrumentSpec and InstrumentSpecDraft gain one mandatory field: the order kinds, the post-only form, and the times in force the venue lists for the instrument.
   - The field is named by shape, never by venue (0003). Its type has no Default and is not non_exhaustive.
   - It is `None` where the venue states no per-instrument list, so the venue-wide OrderCaps alone govern. A venue that does state lists may treat a `None` spec as stating nothing admitted, and QFEX does (item 4).
   - InstrumentResolver::spec copies the field, as resolve.rs:311-312 copies sessions and signing.
   - It states whether the field is part of `version` (0125 item 6 left sessions and signing out).
   - It states each QFEX list exactly, including a symbol that lists ALO without LIMIT and one that lists LIMIT without ALO.
   - It names its readers: the venue's encoder now; fbc-oms and SimVenue in later tickets.
   - It weighs and rejects these alternatives:
     - the codec reading /refdata itself, which repeats discovery's read, arrives after the epoch opens, and is invisible to fbc-oms and fbc-sim;
     - discovery dropping, or marking Halted, the symbols lacking the v1 shapes, which loses their market data or misstates their status;
     - leaving the check to QFEX's reject.
   - It states that a missing list refuses the whole discovery answer under VenueFactory::discover's contract (venue.rs:558-562), market data included, as every required field discovery reads does.
2. Every InstrumentSpec and InstrumentSpecDraft literal in the workspace states the field:
   - Paradex, Binance USD-M, Hibachi, the toys and the tests state `None`.
   - crates/fbc-core/tests/ui_caps/instrument_spec_draft_missing_field.rs still fails for its size step alone.
3. QFEX discovery reads both lists:
   - Order types: LIMIT is a plain limit, ALO a post-only limit, MARKET a market order.
   - Times in force: GTC, IOC and FOK.
   - Any other name is ignored, since this adapter never sends it. That covers the enums page's stop and TWAP types, and anything unknown.
   - An empty or null list admits nothing of its kind on that symbol. That is 0054's conservative value where the pages are silent. Read the field without `required`, which takes null as missing (discover.rs:221-225).
   - A missing field is refused as Missing.
   - A value that is neither null nor an array of strings is refused as malformed, as for every field discovery reads (discover.rs:5-6).
   - Every hand-built GET /refdata answer a test decodes through discovery gains both lists: fixtures/qfex/rest/refdata.json, and any answer the status-poll (FBC-64hq) or md_watch (FBC-4d8o) tickets have added under fixtures/qfex/rest/ by then.
4. FBC-blcw's encoder refuses a place with NotSent(Unsupported), pushing no effect, when the instrument's spec:
   - does not list the place's QFEX order_type (LIMIT, or ALO for post-only);
   - does not list its order_time_in_force (GTC or IOC);
   - or is `None`.
   QFEX signs no order: the add_order frame has no signature field (https://docs.qfex.com/websocket/channels/trade/add_order), and its HMAC signs only authentication (FBC-77aa (a)). So the refusal comes before any frame is written. An amend a later ticket admits takes the same check. The encoder tests already in the crate, FBC-blcw's and the client-id and order-id ticket's, build their specs with lists admitting the shapes they place.
5. AGENTS.md's crates/fbc-core Layout entry (line 210, the InstrumentSpec fields) and README.md's fbc-core row name the new field.

Out of scope:
- Refdata's min_price and max_price. They are absolute bounds that change (discover.rs:8-9), published on https://docs.qfex.com/websocket/channels/mds/minmax_price.
- Refreshing the lists after discovery. The spec is discovery's snapshot, as its status is.
- fbc-oms or SimVenue reading the field. Until the planner reads it, it re-places a refused level each pass under a new client id: the churn FBC-fto2 describes for OrderCaps.

Order:
- After FBC-blcw, whose encoder this extends. The client-id and order-id ticket (FBC-s8wq) also edits the encoder after blcw; whichever lands second rebases.
- Before FBC-9sk2:
  - Until client ids are echoed, each place-stage session has one place (0132:412-414), and every place ends Unknown (0132:486-490).
  - The stage's capture of how QFEX refuses a crossing post-only order (0132:415-418) must not be an unlisted-type refusal instead, since FBC-jdj7 maps rejects from those captures.
  - The probe runs discovery on the same configuration (0132 item 7), so the encoder sees pre-production's lists.
- Before FBC-cnyh. Production ExecCaps declared venue-wide would claim shapes QFEX may not list on every symbol.
- FBC-jdj7's conformance setup for QFEX then needs specs that list the v1 shapes.

Who acts: agent only. No file under crates/venues/*/src/sign* or crates/*/src/auth* changes: the Hibachi and Paradex signers take InstrumentSpec by reference and build no literal. The record lands with the code, as 0125 did with FBC-zar; the owner accepts it by merging by hand.

**Done when:** Discovery: crates/venues/fbc-venue-qfex/tests/discover.rs.
- fixtures/qfex/rest/refdata.json, plus any variant files beside it and every other /refdata answer under fixtures/qfex/rest/ that a test decodes through discovery, carries order_types and order_time_in_force on every entry as arrays of strings in the refdata channel page's example shape.
- A fixtures/qfex/README.md entry for rest/refdata.json says the file is hand-built and cites the REST refdata, refdata channel and enums pages. If the QFEX docs ticket (FBC-1azx) has already written that entry, this ticket extends it to name the two lists.
- The fixtures include symbols that list:
  - LIMIT, MARKET and ALO with GTC, IOC and FOK;
  - LIMIT without ALO;
  - ALO without LIMIT;
  - no IOC;
  - empty arrays;
  - null for both.
- Each symbol decodes to exactly its set.
- A name outside the mapping (TAKE_PROFIT, an unknown string) is ignored.
- A missing list refuses the answer as PlanError::Missing.
- A value that is neither null nor an array of strings, or a non-string item, refuses the answer as malformed.
- Every existing discovery assertion still holds.

fbc-core:
- crates/fbc-core/tests/toy_venue.rs: InstrumentResolver::spec copies the field from the draft, beside the 0125 test for sessions and signing.
- A trybuild case under crates/fbc-core/tests/ui_caps/ shows the field's type has no Default.
- instrument_spec_draft_missing_field.rs still fails only for size_step.

Encoder: crates/venues/fbc-venue-qfex/tests/private_orders.rs, FBC-blcw's file.
- A limit GTC, an ALO (post-only GTC) and a limit IOC place each encode on a spec that lists their type and time in force.
- Each refuses NotSent(Unsupported), with no effect pushed, on a spec that:
  - omits its type;
  - omits its time in force;
  - lists empty or null;
  - or states None.
- At least one case uses a spec discovered from the fixture through InstrumentResolver::spec, not a hand-built literal.

Also:
- The new decision record and its line in docs/decisions/README.md land.
- AGENTS.md's fbc-core Layout entry and README.md's fbc-core row name the field.
- scripts/check.sh passes.

#### FBC-mfey QFEX preprod_probe mode: host guard, one order-entry endpoint, the one-arm rule and the arm-echo journal exception (0132) — 2026-11-04 · 99bb4e18

Lands what decision 0132 says must come before the arm-only stage, FBC-l931 (0132 Consequences: the ticket filed with the record). (1) qfex.exec.mode is absent or preprod_probe, any other value a configuration error; absent keeps exec None and no order-entry codec, as on main. (2) preprod_probe's guard (0132 item 6): every QFEX origin exactly a pre-production origin (qfex.trade_url wss://trade.qfex.io, qfex.rest_url https://api.qfex.io, qfex.mds_url wss://mds.qfex.io, a trailing / ignored) or every origin loopback (127.0.0.0/8, [::1]); a mixed set, any qfex.com host and any other origin refused before anything is planned; qfex.exec.page_size (1 to 1000), qfex.exec.resync_timeout and qfex.exec.rpc_timeout required with no default, rpc_timeout refused unless longer than the 500 ms speed bump; and a venue-crate function that applies the guard and 0122 item 1's account check, for the probe's own connections. (3) Under the mode, the ExecCaps item 6 fixes, each value citing its page (0054), and plan_exec with exactly one order-entry endpoint. (4) The codec encodes one ArmCancelOnDisconnect(true) per epoch and refuses, unsent, any later arm and every disarm (item 1); no frame answers the arm yet, so every arm is unanswered at its deadline. (5) Item 3's journal exception to 0126, as decision 0134 item 7 narrows it: an ack or err envelope whose incoming_message equals the encoded arm is kept, its message redacted as a span unless the frame is a RateLimited err whose message is exactly one of the two documented hint forms, which stays in clear; any other frame that can echo a request and arrives while the arm is the only request in flight keeps its envelope, member names and nesting, with every scalar inside incoming_message, a string echo, the message, an undocumented error_code and every undocumented member's value redacted as spans placed as 0134 item 4 places them, except that an err or an ack there also keeps in clear an echo type the codec maps to a bucket and a RateLimited err's message in one of the two hint forms; an echo of authentication stays redacted whole, and every other echo is redacted as 0126 and 0134 say. (6) The codec keeps its epoch open on the private frames stage one brings. (7) The private REST reads' HMAC headers, built in src/auth (a review path). FBC-blcw's refusal of the arm and FBC-zeb0's exec_codec None then hold only outside preprod_probe. Production stays exec None and Readiness::Record.


**Done when:** tests/probe_mode.rs: the guard admits exactly the three pre-production origins (with and without a trailing /) and an all-loopback set, and refuses a mixed set, a qfex.com host, any other origin, an unknown mode, a missing page_size, resync_timeout or rpc_timeout, a page_size of 0 or 1001 and an rpc_timeout of 500 ms, each before anything is planned; an absent mode gives exec None and no codec; under the mode the factory declares item 6's ExecCaps and one order-entry endpoint; the codec writes one arm per epoch, refuses a second arm and a disarm with nothing written, and leaves the arm unanswered at its deadline; a journal test shows an equal arm echo kept but its message, and a RateLimited err echoing the arm kept with a documented hint form in clear (0134 item 7); a non-equal echo in the arm's window kept as its shape with every value a keyed hash, except that an err or ack there keeps a documented error_code, a bucketed echo type and a RateLimited err's documented hint form in clear (0134 item 7); and every other echo redacted as 0126 and 0134 say, with the same events and effects in decoder replay; the REST headers come from src/auth and no credential is read or stored outside src/auth or src/sign; scripts/check.sh passes; the owner has reviewed the src/auth change.

#### FBC-3ymj Capability for an account-wide cancel-on-disconnect with no disarm, so caps_truthful holds the QFEX probe to 0132 item 1 — 2026-11-05 · 2cc9b7c4

Decision 0132 items 1 and 6 make the QFEX probe declare CancelOnDisconnect::AccountWide and refuse every ArmCancelOnDisconnect(false) unsent; QFEX's cancel_on_disconnect page documents no disable request. fbc-conformance's caps_truthful (src/suite/caps_truthful.rs, operations()) treats AccountWide as protection with a disarm and expects the disarm sent, so the named suite on the QFEX factory breaches it and FBC-jdj7's done line (every suite check passes on the QFEX factory) cannot be met. Decide in a record (next free number) whether the cancel-on-disconnect capability grows a mandatory field saying whether a disarm is offered (no Default, per 0003), or caps_truthful treats the disarm as optional for AccountWide. Implement in fbc-core and fbc-conformance, update the existing venues' and the conformance toy's caps, and declare the QFEX probe as offering no disarm. Found while implementing FBC-mfey.

**Done when:** A decision record; caps_truthful expects the disarm refused NotSent(Unsupported) with no effect where the caps declare none, and sent where they do; a toy and a broken toy prove both; the QFEX probe's ExecCaps declare no disarm and a QFEX test runs that check on it; scripts/check.sh passes.

#### FBC-8pm fbc-runtime and fbc-oms: the journal's soft limit moves the shard's markets to Cancel-only, as the owner decides — 2026-11-05 · 2a68312e

Intent: design §5.4 says that at the journal's soft limit the market enters Cancel-only, journaled from the reserve. 0012 lists the transitions between market states and says only the owner leaves Cancel-only; it does not list a journal-triggered entry. Whether and how is owner question OQ-journal-cancel-only; this ticket is blocked until it is answered.

Scope: as the answer decides.
Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack).

Decides, in a new decision record augmenting 0012: the owner's answer.

Serves BT-202. Decisions: 0006, 0012.

**Done when:** Done when a test in crates/fbc-runtime/tests/ fills the journal to its soft limit during an order-entry session and shows the market's state change exactly as the owner's answer to OQ-journal-cancel-only and its record define, with cancels still written.

#### FBC-jw1b Decision record: how the Hibachi cancel-on-disconnect probe's places and cancels go through fbc-oms, and its arm and unarmed places pass the session, while 0058 still refuses Hibachi order entry — 2026-11-05 · 1e164d88

Intent: Codex r4321744527 on PR #186 (FBC-q3cj) found that the owner-run probe FBC-xvtr, as planned, would need a live write path to arm Hibachi's orders.enableCancelOnDisconnect and to place and cancel its test orders while decision 0058 refuses an ExecSession for a venue without per-connection cancel-on-disconnect, and AGENTS.md requires every order command to take the one path fbc-oms checks (single-use authorization re-checked at submit, the resting-order cap, the inventory cap and the per-market kill switch; cancels never blocked, 0012). BT-604 (docs/PRODUCT_BACKLOG.md once PR #186 merges) now requires a record merged before the probe is built stating how the probe's session runs. This record states it: for example a probe-only session mode whose refusal 0058 keeps for every other caller, or the probe driving fbc-oms's authorization and caps over the runtime with an explicit, owner-supervised flag. If the choice is the owner's (it lifts part of a refusal the owner set), the lane blocks this ticket with the options and a recommendation. No test or agent sends anything to Hibachi. Reviewer B RB186F-1 on PR #186 added a silent-loss scenario to the probe (FBC-xvtr): the session stops every write on the armed connection without closing it and ends no epoch of its own until Hibachi's idle close, which this record also states how to do. Decisions: 0012, 0013, 0033, 0036, 0052, 0055, 0058, 0067, 0080.

**Done when:** Done when a new decision record in docs/decisions, listed in docs/decisions/README.md, states how hibachi_cod_probe's places and cancels take fbc-oms (single-use authorization re-checked at submit, resting cap, inventory cap and kill switch from the operator's required --resting-cap-usd and --inventory-cap-usd, cancels never blocked), that its cancel-on-disconnect arm is a control command never held by a cap or the kill switch, and how the scenarios that place with no accepted arm (the control, an order placed before arming, a reconnect without re-arming) pass 0058's arm gate (crates/fbc-runtime/src/exec_gate.rs); which ExecCodec the probe's session runs (its place, cancel by order id, arm, order query by placement nonce and REST resync) and which ticket builds it ahead of the probe: a probe-scoped ticket the same change files, blocking FBC-xvtr and so one of the probe's tickets under BT-604's gate, never FBC-x7bi or FBC-btjh, which wait behind FBC-mtck's record (naming either would make a cycle through FBC-mtck and FBC-xvtr); how the session's own reconnect, re-arm and unprotected-order handling (0080; crates/fbc-examples/src/link.rs on_unprotected cancels such an order at once) are held off for a scenario's order until the probe has read its REST state after the observation window; how the silent-loss scenario stops every write on the armed connection, the codec's orders.status keepalive and the runtime's WebSocket pings, pongs and close reply included (fbc-runtime's WebSocket is tokio-tungstenite over tungstenite 0.30, whose read writes pong and close replies itself, tungstenite src/protocol/mod.rs WebSocket::read, so the record says how the session reads without them: below that read, or holding its writes), without closing it, and keeps the session from ending that epoch itself (its silence alarm, rotation and write-stall bound, 0033, 0036) until Hibachi closes the connection or the probe's --silent-secs passes, and how an operator interrupt, a fill a poll reads or an error ends the silence at once, the order's cancel sent through fbc-oms without waiting for either; which open-order snapshot source the session declares and on what evidence, since only a resync from a source declared trustworthy seeds fbc-oms and a market seeded by hand is refused at arming outside a declared testnet run (0055, 0067), while FBC-yvmv plans Hibachi's snapshot untrustworthy until evidence, the owner having answered the OWNER QUESTION in this ticket's notes and the record citing the owner's answer; and over which transport the scenario that places an order on another connection sends it (a second order-entry session on its own /ws/trade connection under the same account lease with a nonce source both sessions share, so no nonce repeats on the account, or a REST place, POST /trade/order, through fbc-oms; today's order-entry session carries every order on its first connection and no ticket builds either), naming the ticket that builds it (probe-scoped and filed by the same change as the codec's, never FBC-x7bi or FBC-btjh), or that the probe drops the scenario and which scope FBC-mtck's record then cannot declare; while 0058 still refuses Hibachi order entry for every other caller, and FBC-xvtr's notes point at it.

#### FBC-h3z1 QFEX probe account reads before FBC-l931: GET /user/subaccounts, GET /user/positions, get_user_orders (0132) — 2026-11-05 · 70dec864

Decision 0132 item 7 has the pre-production probe read every account of the provider user before it starts (0132:384-388):
- the primary account, which GET /user/subaccounts leaves out;
- every subaccount that endpoint lists, each read with credentials that reach it, its REST reads selecting a subaccount as item 5's do.
The traded account must be the primary or a listed subaccount. If any account cannot be read, the probe does not start.

Before every session, each account must show get_user_orders empty, on a connection that sends only authentication and that read, and flat REST positions (0132:389-391). Every connection and request the probe makes outside ExecSession takes its origin from the guarded VenueConfig, through a venue-crate function (0132:373-383).

FBC-l931, the first owner-run stage, must refuse to start a session on an open order or on a position that is not flat (its done line). Nothing lands these reads before it:
- No ticket builds or decodes GET /user/subaccounts. Only l931's description names it, and l931 is an fbc-examples ticket.
- On main, crates/venues/fbc-venue-qfex has no private code. Its src/ holds caps, discover, lib, md, rate and trade_rate, and lib.rs:180-198 plans no exec endpoint.
- Draft PR #196 (ticket/FBC-lqa8) has no private REST read. Its auth module is private to the crate (src/lib.rs:8 on that branch), so nothing outside the crate can build an authentication frame through it.
- Of what these reads need, FBC-mfey lands only the guard function (its item 2) and the REST reads' HMAC headers in src/auth (its item 7, 0132:564).
- The positions read and the page and position decoding land in FBC-jxau (its items 2 and 4, 0132:568-574), and l931 blocks jxau.
- FBC-zeb0 only inspects those shapes inside its codec, and still ends the epoch on them.
So l931 would either write QFEX wire and credential code in fbc-examples, or wait on jxau, which waits on l931.

This ticket lands these in fbc-venue-qfex as functions the probe calls outside ExecSession. Each takes its origin only from a VenueConfig that passed FBC-mfey's guard function, so they work only under preprod_probe. Otherwise exec stays None and plan_exec is unchanged.

1. Requests, each for an account the caller names as the primary or as an id the decoded listing returned, with that account's credentials:
- GET /user/subaccounts on qfex.rest_url (https://docs.qfex.com/api-reference/rest/user/list-subaccounts). It carries the four HMAC headers from src/auth (x-qfex-public-key, x-qfex-hmac-signature, x-qfex-nonce, x-qfex-timestamp), each redact: true (0024, 0122 item 3), signed from a nonce and time the caller supplies, and no account header.
- GET /user/positions on qfex.rest_url (https://docs.qfex.com/api-reference/rest/user/user-positions). The primary gets no account header. A subaccount gets x-qfex-requested-account-id, redact: true, as 0132:253-256 does for the resync's read.
- Both REST requests are charged RateCharge::one(OpKind::Rest, None), which no declared bucket counts (0132:256-259, 0128).
- On qfex.trade_url, the connection's authentication for that account, built in src/auth as FBC-77aa's codec builds its own (account_id omitted only for the primary, 0122 item 3) and charged as that codec charges it.
- Then the frame {"type":"get_user_orders","params":{"limit":N,"offset":M}} with no symbol (https://docs.qfex.com/websocket/channels/trade/get_user_orders). N runs from 1 to 1000, item 6's page_size range (0132:333-334). It is charged OpKind::Query at weight 50, QFEX's 5.0 in tenths (https://docs.qfex.com/websocket/rate, 0128:27-29).

2. Exact decoders. Every number is read from its JSON text through the exact parsing FBC-zeb0 lands (its item c), never as f64: the workspace serde_json has no arbitrary_precision (Cargo.toml:33), and PR #196's private.rs:209-211 parses through f64. Each REST decoder refuses:
- a non-2xx status, named by its status only, never its body;
- malformed JSON;
- a missing required member;
- an undocumented top-level member. QFEX documents both bodies with additionalProperties false, and a cursor or count it added would make the answer partial.

The four decodes:
- The listing: account_ids, an array or null (null and [] both mean none), beside an optional $schema. Each id must be a canonical lowercase UUID, and a repeated id is refused. A check tells whether a 0122 selection is the primary or a listed subaccount (0132:386-387).
- The positions answer: positions, an array or null. It is flat only when every row's position is exactly zero, and a symbol listed twice is refused. open_orders is kept per symbol as evidence for 0132:319-320's cross-check, and is not judged here. balance is required, but none of its values is kept, so no report or error can carry one (0009).
- An all_orders_response page: each order's order_id, read by the crate's one venue order-id rule (which the client-id and order-id ticket (FBC-s8wq) lands before FBC-mfey), symbol, side, quantity, quantity_remaining and client_order_id, plus the TWAP count. A page is empty only when both arrays are empty, and full when orders and TWAPs together equal the limit (0132:263-264, 276-277). A repeated order_id is kept for the caller to deduplicate (0132:264); PR #196's inspection refused one (private.rs:116-117). Any other frame, including an Err envelope or a RateLimited one, is no page, never an empty one. A RateLimited err is also handed back as src/rate.rs classifies it, so the caller holds the shared provider-user budget and settles nothing (0126); its redaction follows 0126:21 as the echo-redaction decision (FBC-qyqw) narrows it.
- The authentication reply: it is success only where FBC-zeb0's codec recognises success. Anything else, or no reply, is not success, so the read is sent only after success.

3. Redaction. The account ids in the listing, user_id in page rows and every balance value are named as InboundSpans (0028, 0122 item 3), as FBC-77aa (e) names them on the trade stream. An answer the probe journals or keeps as evidence then holds them only as keyed hashes.

FBC-l931 then sends these through fbc-runtime, charged to the run's shared limiter, and judges the answers. FBC-jxau reuses the positions request and decoder in the resync's signed first round, and the frame and page decoder for its paging. jxau adds the bracket, deduplication across pages, the full-page rules, trades and the events. The trade-socket liveness ticket (FBC-39ks) authenticates its hold connection through the same builder.

Order: this lands after FBC-mfey, which brings the guard function and the REST headers; FBC-77aa's signer and authentication, FBC-zeb0's exact parsing and the shared order-id rule land before mfey. It lands before FBC-l931.

Who acts: an agent writes and tests it. The owner reviews its src/auth change (a review path, 0009): building the trade socket's authentication and the REST headers for an account and credentials the caller names, beyond the configured qfex.account_id, unless FBC-77aa and FBC-mfey already expose exactly that. Nothing here is owner-run.

**Done when:** crates/venues/fbc-venue-qfex/tests/account_reads.rs passes on hand-built answers in fixtures/qfex/private/, marked SYNTHETIC: every account id and user_id is made up. If FBC-zeb0 has not re-landed the directory, this ticket creates it with its SYNTHETIC file. The test shows each of the following:
- A config without preprod_probe builds no request, and neither does one FBC-mfey's guard refuses (a qfex.com host, a mixed set).
- The listing request carries the four HMAC headers from src/auth, each redact: true, and no account header.
- The positions request carries no x-qfex-requested-account-id for the primary, and carries that header, redact: true, for a subaccount.
- Both REST requests are charged OpKind::Rest.
- The authentication for a subaccount names its account_id, and the primary's names none.
- get_user_orders encodes exactly at limits 1 and 1000 and offsets 0 and 1000. It is refused, with nothing built, at limits 0 and 1001. It is charged OpKind::Query at weight 50.
- The listing decodes two ids, and decodes null and [] to none. It refuses a 401 (naming the status only), malformed JSON, a missing account_ids, an uppercase or repeated id, and an undocumented member.
- The membership check passes the primary and a listed id, and fails an unlisted one.
- Positions of 0, 0.0 and -0.0, and positions null, decode flat. 1e-12 and a position of 20 significant digits decode exactly and not flat.
- A missing or string position, a repeated symbol, a missing balance and an undocumented top-level member are refused.
- An empty page decodes empty. A page holding one TWAP and no order is not empty. A page of exactly the limit is full.
- Rows decode exactly, with a repeated order_id kept. quantity_remaining above quantity and an order_id the shared order-id rule refuses are refused.
- An Err frame, including a RateLimited one, is no page, and the RateLimited one is also classified as a rate refusal.
- The authentication reply decode accepts only what FBC-zeb0's codec takes as success.
- The redaction spans cover every listed account id, every user_id and every balance value.
- No Debug, Display or error of these types shows a header value, an account id, a user_id or a balance value.

No credential is read or stored outside src/auth or src/sign. scripts/check.sh passes. The owner has reviewed the src/auth change.

#### FBC-fhk4 fbc-conformance: the market-data checks drive a rest_anchor book channel from case files carrying its anchor's HTTP answer — 2026-11-05 · f8b7827e

Discovered in FBC-vmw. The market-data checks it adds (continuity, subscriptions_idempotent, no_exch_ts_synthesized, book_channels) hand each declared book channel a fresh MdCodec built from the factory and feed it the frames of a case file. A book channel whose BookCaps.rest_anchor is true takes its snapshot in an HTTP answer to an Effect::Http the codec asks for; the market-data case files carry frames only, and the conformance toy's factory builds its ToyMd with no anchor URL (FBC-ja3 reads it from the configuration), so FBC-vmw skips such channels by name in all four checks rather than model more. This ticket adds an HTTP-answer line to the market-data case format (answering the codec's outstanding request by its tag) and drives the anchored channels through the four checks, the toy's rpi_book (ANCHORED_BOOK, includes Public and Rpi) among them. FBC-vmw must land first (it adds the checks).

Scope in crates/fbc-conformance and fixtures/conformance-toy. Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack).

Serves BT-502.

**Done when:** Done when continuity, subscriptions_idempotent, no_exch_ts_synthesized and book_channels check the conformance toy's rpi_book (ANCHORED_BOOK) through the suite macro from case files that carry its anchor's HTTP answer, rather than skipping it by name, and a test shows continuity failing on that channel against a toy variant that ignores its sequence break.

#### FBC-l931 Owner-run QFEX pre-production stage one: capture what answers the cancel-on-disconnect arm (0132) — 2026-11-05 · ee32ebd6

The first, arm-only stage of FBC-9sk2's program, split from it by decision 0132 (items 4 and 7). An owner-run sample in crates/fbc-examples, modelled on examples/paradex_testnet_acceptance, run only as an owner-assisted run (0067) on QFEX's pre-production environment with QFEX-supplied primary and subaccount credentials. Before anything connects it refuses any origin 0132 item 6's guard refuses, any account 0122 item 1 refuses, missing or empty credentials, and a proxy other than Direct with a loopback origin; every connection it makes outside ExecSession takes its origin from the guarded VenueConfig. It reads the primary account and every subaccount GET /user/subaccounts lists, and does not start if any cannot be read; before each session every account must hold no open order (get_user_orders on a connection that never arms) and flat REST positions. It runs one ExecSession at a time with one arm in flight across the user, gives AccountWideCodAuthority for the traded account, and places nothing: the session arms, and at the first arm failure ends through its stop control, its reconnect pacing allowing no second attempt. It journals every frame in the arm's window as 0132 item 3 keeps it, and writes a report, evidence and a scrubbed fixture slice of what answered the arm under fixtures/qfex/exec-recorded/, for the primary account and a subaccount. If the capture shows no reply, or a shape other than an ack echoing the arm, a new record decides what answers the arm (0132 item 1).


**Done when:** tests/ against a QFEX-shaped conformance stub prove the program refuses a production host, an invalid account and a proxied loopback origin before connecting, refuses to start a session on an open order or a position that is not flat, sends no command but the session's arm and its reads, stops at the first arm failure with no second attempt, and writes the report, evidence and a scrubbed fixture slice that pass scripts/privacy-check.sh; the owner's stage-one run records what answers the arm on the primary account and a subaccount; scripts/check.sh passes.

#### FBC-sjht Decision: what proves QFEX rate-limit handling for FBC-lqa8, and how lqa8, draft PR #196 and its branch close — 2026-11-04 · 7398070d

FBC-lqa8, the QFEX order-entry umbrella (in progress, held by actor claude), cannot close as its done line is written. Nothing plans how it, draft PR #196 or branch ticket/FBC-lqa8 retire once the slice tickets re-land #196's code.

1. Rate-limit evidence.

lqa8's done line asks for three things: the private codec integrates FBC-ywjb's RateLimited effect and echoed-frame redaction; its scaled general/cancel charges bind to the shared provider-user limiter from FBC-bg3p; and "synthetic and provider fault evidence verify this end-to-end".

The only ticket that places on QFEX is FBC-9sk2. Its description says it "provokes no rate limit without QFEX's written consent", though that rule is not in its done line. The rule is this project's own caution. QFEX's client agreement (https://docs.qfex.com/legal/client-agreement, section 10, Prohibited Uses) bars "message flooding, excessive order submissions and cancellations" and says nothing about testing rate limits. The rate page (https://docs.qfex.com/websocket/rate) describes no test environment or procedure. No ticket asks QFEX for consent or plans a consented capture, and 0132's report list (0132:584-608) has no rate-limit item. So the provider half may never exist.

The records do not name the evidence:
- 0123:35-36 keeps the QFEX order-entry adapter at Readiness::Record ("Record market data only", crates/fbc-core/src/caps.rs:568) "until its charges, RateLimited replies and acceptance are proved".
- 0126:35-36 and 0128:49-51 tie promotion to provider acceptance gates in general.
- 0132:16-17 says lqa8 needs provider evidence that only a session that places can gather.
- FBC-cnyh's record names evidence for the signer, outcomes and settlement, cancel-on-disconnect, the resync and the conformance suite, but none for charges or RateLimited. Yet that record states the readiness ceiling QFEX declares, and any trading ceiling is a promotion that 0123:35-36 gates.

Synthetic evidence exists or is planned:
- FBC-ywjb: the tests in crates/venues/fbc-venue-qfex/src/rate.rs (module at :123, e.g. synthetic_primary_and_subaccount_faults_share_general_and_cancel_holds at :239).
- FBC-e5bd: crates/fbc-runtime/src/ratelimit.rs, one_provider_user_budget_covers_primary_and_subaccounts_across_threads (:940), with a RateLimited reply reaching every account's counters (:1014).
- FBC-zeb0's done line: tests/private_codec.rs. Both rate-limit envelopes and a RATE_LIMITED order status give Effect::RateLimited with no settlement, and redacted replay gives the same effects, as the decision on what an echoing RateLimited err or ack keeps in clear (FBC-qyqw) settles.
- FBC-blcw's done line: each supported place encoded with its charge.
- FBC-jxau's done line: an err echoing the arm gives RateLimited with no settlement.

2. How lqa8 closes.

A ticket is done only when a commit whose subject starts with its id is on main (AGENTS.md:22-23). Otherwise it leaves the queue only as dropped (AGENTS.md:29-44), and only its holder or the owner drops it (AGENTS.md:43-44).
- No FBC-lqa8 commit is on main, and each slice lands under its own id.
- lqa8's done line ends "A new decision records any promotion beyond Readiness::Record". That record would be FBC-cnyh's, but FBC-cnyh is not among lqa8's blockers. cnyh's only blocker is FBC-jdj7.
- lqa8 blocks nothing. Only closed discovered-from edges (FBC-oymn, FBC-ywjb, FBC-e5bd) point at it, so a drop re-points nothing.
- Its description still promises modify outcomes and request/reply matching. Both were narrowed: 0132:24 refuses native modify until a capture settles its quantity semantics, and 0132 item 8 (0132:467) settles a reply only against the request it names.

3. PR #196 and its branch.

The owner's direction of 2026-10-29 (lqa8's comment of that date) is that #196 closes as superseded once replaced. FBC-77aa, FBC-zeb0 and FBC-blcw say they land its sign and auth, codec core and order encoder. Its fbc-core, fbc-runtime and 0122 changes are already on main (ecf8fc8e, FBC-mu8w).

#196 must never merge, for two reasons:
- All twelve of its commits start "FBC-lqa8:", so merging it would mark lqa8 done.
- It carries merge commit 69d51ce3, which this repository's rebase-only merge refuses (FBC-wfrk records this for PR #201).

The branch also constrains lqa8's own landing. scripts/open-ticket-pr.sh refuses --claim while origin/ticket/&lt;id&gt; exists (:114-116), pushes without force (:134) and reuses an open PR from that branch (:136-139). So a fresh linear FBC-lqa8 commit cannot go out on ticket/FBC-lqa8 until #196 is closed and the branch released (--release, :184-190).

Another route has precedent: FBC-j9xw's commit (abfd471e) landed through FBC-nknd's PR #191. PR #190 then closed as superseded, and its branch ticket/FBC-j9xw was kept.

Either way the closing commit must not be empty: a rebase merge dropped FBC-38r7's empty commit (its notes, PR #198). GitHub keeps refs/pull/196/head after #196 closes, whether or not the branch is released.

The record decides, for the owner:

(a) Evidence. One of two paths:
- The owner asks QFEX for written consent to provoke a rate limit on pre-production. If QFEX grants it, a new owner-run ticket gathers a provoked RateLimited within the consent's bounds, and lqa8's done line names that ticket.
- Or lqa8's done line accepts the synthetic evidence above as proving 0123:35-36's charges and RateLimited replies. A named follow-up ticket records as provider evidence any RateLimited that a later owner-run or production session meets. 0123:56-59 and 0126:40-41 say what such evidence would reopen.
The record also says whether this bar gates FBC-cnyh's production admission or only a readiness ceiling above Record, and what FBC-cnyh's record cites for it.

(b) The close. One of three options:
- (i) lqa8 lands its own non-empty commit after its last blocker. It goes out on its own branch once #196 is closed and the branch released, or on another ticket's branch as FBC-nknd did. If the promotion sentence stays, FBC-cnyh becomes a blocker of lqa8.
- (ii) Once FBC-cnyh lands, lqa8's holder or the owner runs bd supersede FBC-lqa8 --with FBC-cnyh.
- (iii) A loop:dropped label with the owner's reason. AGENTS.md:33 keeps that for work nothing carries, and here the slices carry lqa8's work.

(c) #196. Decided by the owner on 2026-11-04: #196 was closed that day as superseded, with a comment naming the slices that carry its work (https://github.com/FueledByChai/fueledbychai-rs/pull/196). ticket/FBC-lqa8 is kept at 39d4e09f, the source FBC-77aa and FBC-zeb0 reuse, until FBC-blcw lands, and is then released by lqa8's holder or the owner. The record quotes this decision rather than making it.

Order: this ticket blocks FBC-lqa8 and FBC-cnyh. It does not block FBC-9sk2, since a consented capture would be its own owner-run ticket. Settle it before FBC-9sk2's runs, so that a request to QFEX can go out in time.

Who acts: the owner decides. An agent drafts the record, which lands once the owner has chosen and quotes that choice, as 0132 does, and the amended lqa8 text. Under (a)'s first path, the owner asks QFEX. After acceptance:
- lqa8's holder or the owner applies the edits to lqa8; any other agent reports them to the holder;
- any agent files the follow-ups;
- only lqa8's holder or the owner drops lqa8, closes #196 or releases its branch.
Nothing under crates/ changes, so the proof gate does not apply.

**Done when:** A new decision record and its index line land under docs/decisions, quoting the owner's choice. The record states:
(1) whether QFEX's written consent to provoke a rate limit on pre-production is sought, and, if granted, which follow-up ticket gathers that evidence;
(2) otherwise, that the synthetic evidence of FBC-ywjb, FBC-e5bd, FBC-zeb0, FBC-blcw and FBC-jxau proves 0123:35-36's charges and RateLimited replies for FBC-lqa8, and which follow-up ticket records provider evidence when it occurs;
(3) whether that bar gates FBC-cnyh's production admission or only a readiness ceiling above Readiness::Record, and what FBC-cnyh's record cites for it;
(4) how FBC-lqa8 closes (its own non-empty commit and on which branch, bd supersede --with FBC-cnyh, or a label drop with a reason), and whether FBC-cnyh blocks it;
(5) the owner's 2026-11-04 decision on draft PR #196 (closed as superseded that day) and on ticket/FBC-lqa8 (kept until FBC-blcw lands, then released), quoted.
In Beads, FBC-lqa8's description and acceptance_criteria say what the record decides, FBC-cnyh's description names the rate-limit evidence the record says it cites, and every follow-up ticket the record names exists. scripts/decisions.sh --check, scripts/backlog-status.sh --reconcile and scripts/check.sh pass.

#### FBC-mwm6 fbc-conformance: an amend the toy refuses leaves its order resting (AmendCaps::reject_keeps_original) — 2026-11-05 · ea25c096

The conformance toy declares AmendCaps.reject_keeps_original true, but no test in crates/fbc-conformance/tests/ amends an order of the toy's, has the amend refused, and shows the original order still resting: toy_events' reject test decodes a reject|rpc=.. frame alone with no amend before it, and suite_orders' rejected-amend test asserts only that amend_ack fails. FBC-z6v's capability audit holds the key as waiting on this ticket.

Scope in crates/fbc-conformance/tests/: a test that places an order on the toy through the order-entry session against the conformance stub, fbc-oms authorizing, amends it by its venue id, and has the stub answer the amend's rpc with a non-terminal refusal from the toy's code table; it shows the amend's outcome Rejected, no order update, and the order still Open in the registry at its original price, quantity and venue id. Coverage stays at or above coverage-floor.txt (0.2 points of slack).

Serves BT-502. Found in FBC-z6v's audit. Decisions: 0005, 0014, 0044.

**Done when:** Done when such a test is in crates/fbc-conformance/tests/, and FBC-z6v's audit entry for exec.order.amend.reject_keeps_original names it as tested (whichever of the two lands second makes the entry tested).

#### FBC-p8a signbench: its starknet-core oracle cannot parse Paradex's domain type — 2026-11-05 · 9444eec9

fixtures/paradex/signing/signbench/main.rs asserts its hand-written Paradex hash equals starknet-core's TypedData message hash, feeding TypedData Paradex's domain type StarkNetDomain(name, chainId, version). starknet-core 0.16.0 accepts only its own revision 0 domain StarkNetDomain(name, version, chainId) (type_definition.rs is_v0_domain) and refuses Paradex's with 'invalid domain type definition for revision 0', so the benchmark panics before benchmarking. Found in FBC-6, whose second done-line test works around it by giving the Rust hasher starknet-core's domain separator (ParadexHasher::with_domain_hash); the Java vectors hold Paradex's own domain order. The benchmark should do the same, or compare against paradex-vectors.tsv instead.

**Done when:** Done when cargo run --release in fixtures/paradex/signing/signbench completes on the pinned toolchain, its Paradex section compares the hand-written hash either with starknet-core under starknet-core's domain separator or with the buy_limit hash in paradex-vectors.tsv, and the comment there says which and why.

#### FBC-z6v Conformance toy venue that exercises every declared capability — 2026-11-06 · 6313b544

Re-scoped in sprint-3 planning (2026-10-04): as first written this was one unbounded ticket homed in crates/fbc-core/tests/, where fbc-conformance's suite cannot run it (a dev-dependency back on fbc-core's tests would build two fbc-core instances). Its capability list moved into six slices homed in crates/fbc-conformance/src/toy/: FBC-7lx (order entry, signing, amend, cancel-many, batches, TIF and channel caps), FBC-7ce (order updates, fills, rejects, modes, optional quantities), FBC-sal (queries, batch outcomes, resync, authentication), FBC-u1d (books, REST anchor, gap health, MdCodec::keepalive), FBC-z2s (trades, funding, mark, index, poll endpoint) and FBC-ja3 (REST resync with retry, exec ping, configured URLs, required fill fields). This ticket is the audit that the split covered everything.

Scope in crates/fbc-conformance/tests/: a table mapping each VenueCaps field the conformance toy declares true or non-empty, and each Codex thread listed below, to the named test that exercises it, and a test that fails when a declared field or a listed thread has no entry or its entry names a test that does not exist.

The original list, kept for the audit:
- Book channels: two BookIds on one connection (r4172231010), snapshot atomicity (r4172835744), book ids outside the declared channels refused (r4172917339), REST anchor when BookCaps.rest_anchor (r4172835757), gap/health events per feed.
- Trades, funding, mark and index feeds; MdCaps sources checked against the codec's transport: Stream feeds only on a socket codec, Poll feeds only on a poll codec (r4172917344, r4172649862).
- A connectionless poll endpoint (MdTransport::Poll, r4172456290, r4172752101): stats polled over HTTP under its own timer, polling stops when the last subscription is removed (r4172917328), open interest and volume refuse negative values (r4172917318).
- HTTP on the exec side: resync over REST with retry on HttpFailure, envelope validated before any push (r4172917335).
- Timers and keepalive: an exec ping armed on open and re-armed on each firing (r4172835747), MdCodec::keepalive.
- Signing: OrderSigner place/amend/cancel seeing only the reference the request carries (CancelRef r4172586688, AmendRef r4172649856), signed cancels.
- Amend (AmendQty::Remaining via AmendOrder::wire_qty, client-only reference refused r4172456284), cancel, cancel-many, batch placement with max_items (r4172586686) and the batch traffic-class rule on the wire.
- Order queries by venue id and by placement nonce (r4172456271), decoded into QueryResult carrying the query's rpc (r4172835741; library fix r4172917321 landed in FBC-5).
- Order updates with echoed flags and Amended{new_vid}, venue mode events, rejects, fills without a fill id keyed by FillKey::Derived (r4172835753).
- Optional quantities distinguished from invalid negative ones wherever a frame field is optional (r4172917318).
- VenueConfig-derived URLs: a base URL from configuration keeps its redaction spans into WireUrl, or a credential-bearing one is refused (r4172917294); with FBC-b3b (credentials under src/auth).
- TIF and channel caps checked before encode (r4172752096), every declared FillCaps field required on the wire (r4172917309).

Serves BT-502. Decisions: 0003, 0025.

**Done when:** Done when a table in crates/fbc-conformance/tests/ maps every VenueCaps field the conformance toy declares true or non-empty, and every Codex thread this ticket lists, to a named test there, and a test fails when a declared field or listed thread has no entry or its entry names a test that does not exist.

#### FBC-5hif QFEX probe: fill-ledger age and count bounds that outlast each registry's sessions and fills (0132 item 5) — 2026-11-06 · 77d1b783

Decision 0132 item 5 (0132:290-293) sets two bounds on the pre-production probe's fill ledger. Its age bound must be longer than all the sessions its registry serves. Its count bound must be above the fills those sessions can see. The reason is that every fill the ledger forgets, by age or by count, moves its horizon. If the forgotten fill had no matching-engine or publish time, the horizon becomes Horizon::Lost (crates/fbc-oms/src/ledger.rs:284-299).

No done line carries this rule:
- Neither FBC-l931 nor FBC-9sk2 names a ledger bound.
- FBC-l931's program is modelled on examples/paradex_testnet_acceptance, which builds each phase's ledger with fixed bounds tied to nothing (crates/fbc-examples/examples/paradex_testnet_acceptance/accept.rs:1229-1236). crates/fbc-examples/examples/testnet_trade/trade.rs:301-305 and crates/fbc-examples/examples/testnet_quote/quote.rs:977-981 do the same.
- FBC-j2uh (deferred P3) would take these settings from configuration in every example that opens an ExecSession. It states no link between them and a registry's sessions or fills, so it does not carry the rule.

Why it matters:
- The resync reads get_user_trades from the earlier of two times: the latest fill time the codec decoded, and the send time of the oldest order it placed that has not ended, rounded down to whole seconds. So it can read again fills already heard live (0132:282-289; the start_ts parameter on https://docs.qfex.com/websocket/channels/trade/get_user_trades).
- Both reads key a fill by trade_id, and the ledger judges a duplicate before it judges time (0132:297-299; ledger.rs:216-229).
- Until FBC-jdj7, replayed fills carry no matching-engine time, so a replay the ledger does not hold is refused Untimed (0132:300-304; ledger.rs:263-267).

So a fill heard live, forgotten, and then read again is refused Untimed instead of judged a duplicate. That refusal is one of item 7's stop conditions (0132:444). It ends an owner run on QFEX pre-production for no real fault, before the rest of its evidence is gathered. No inventory moves twice, because the ledger refuses the replay (BeyondHorizon once fills are timed). The cost is a wasted owner run, not a breached cap.

Where:
- The probe program that FBC-l931 adds and FBC-9sk2 extends builds its registry as 0132 item 7 says (0132:371-372).
- A registry serves one session, or the drop test's two sessions, which run on one registry (0132:392-395, 609-610). So the ledger its fills pass through must live as long as the registry.
- FillLedger takes LedgerConfig { max_age, max_entries } with no default, and max_age runs from when a fill was applied (ledger.rs:28-35, 284-289).
- The Project rules take such numbers from the consumer's configuration (AGENTS.md Layout on fbc-oms's FillLedger, and the privacy rule that a mechanism that needs a number takes it from the consumer's configuration).

Scope, in the probe program:
(1) Required flags for the ledger's max_age and max_entries, with no defaults. There is one ledger per registry, kept across every session the registry serves.
(2) A required bound on a registry's span, from the start of its first session to the end of its last. The drop test's two sessions run on one registry and count as one (0132:392, 452). max_age is refused unless it is longer than this bound. A session that reaches the bound stops placing and ends. In stage one, which places nothing, it ends through its stop control. FBC-9sk2 applies the bound to its place stages as item 7 ends sessions:
- every session but the drop test's two cancels our orders by venue id as fbc-oms Authorizations, then uses its stop control (0132:453-455);
- a drop-test session sends no cancel of X or Y (0132:237-241, 454-455); the drop test is recorded as not passed, so nothing more is placed (0132:209-210), and item 7's read after the session applies (0132:456-460).
(3) A fill ceiling, computed from the orders a registry's sessions may place, each counted at its largest size in size steps, since every fill moves at least one step. max_entries is refused unless it is above the ceiling. Stage one places nothing (0132:405-409), so its ceiling is zero. FBC-9sk2 adds its place limits, size caps and flattening attempts (0132:410-433, 425-426) to this computation.
(4) The report and evidence state, for each registry, its ledger bounds, its horizon at each session's end (FillLedger::horizon, ledger.rs:321-324) and its replay counts (FillLedger::replays, ledger.rs:326-329), so a run shows the bounds held.

Order: after FBC-l931, whose program and flags this extends, and before FBC-9sk2, the first stage in which a fill can reach the ledger. It can land beside FBC-jxau, because its tests drive the program's ledger directly, not through the codec. The trade-socket liveness ticket (FBC-39ks) also extends FBC-l931's program; whichever lands second rebases on the other.

Who acts: agent only. No change under crates/venues/*/src/sign* or crates/*/src/auth* is expected. A change to crates/fbc-examples/src/auth* would need the owner's review.

**Done when:** A test in crates/fbc-examples/tests/, the probe's test against FBC-l931's QFEX-shaped conformance stub, proves the following:
- Before connecting, the program refuses each of these, naming the flag: a missing, zero or malformed ledger age, ledger count or registry span bound; a ledger age not longer than the span bound; a ledger count not above the fill ceiling.
- Over synthetic place limits, the fill ceiling is the sum of each order's largest size in size steps. For stage one it is zero.
- With the accepted bounds, a live fill applied at the start of a registry's first session is judged Apply. The same FillKey replayed (FillEvent::replay, no matching-engine time) at the end of the span bound, in a second session on the same registry, is judged Duplicate, not Untimed, and FillLedger::horizon() is still Full. With max_age equal to the span, the same replay is refused Untimed.
- A stage-one session that reaches the span bound stops and ends through its stop control.
- The report and evidence carry each registry's ledger bounds, its horizon at each session's end and its replay counts, and pass scripts/privacy-check.sh.

scripts/check.sh passes.

#### FBC-m9rj qfex_preprod_probe reports how many provider rate refusals each session met (0135 item 2) — 2026-11-06 · 907ea841

Decision 0135 item 2 (FBC-sjht) has the owner-run QFEX probes' reports state how many provider rate refusals each session met, so that a count above zero un-defers FBC-s5ox, the ticket that records the first RateLimited as provider evidence. FBC-l931's qfex_preprod_probe (crates/fbc-examples/examples/qfex_preprod_probe, PR #245) does not count them yet. Scope: its report.md and evidence.json state, per session and per read socket, the limiter's counts().rejected and the journaled errs whose error_code is RateLimited and order_responses whose status is RATE_LIMITED; a count above zero is named in the report as provider rate-limit evidence to record under FBC-s5ox. It provokes no limit (0135 item 1). No new credential handling (src/auth unchanged). Serves BT-702. Decisions: 0123, 0126, 0132, 0134, 0135.

**Done when:** Done when a qfex_preprod_probe stub test in crates/fbc-examples/tests/qfex_preprod_probe.rs answering one read with a RateLimited err reports one provider rate refusal for that session in report.md and evidence.json, a clean run reports zero, and scripts/check.sh passes.

#### FBC-qwq fbc-runtime: exact replay of an order-entry journal reproduces its outbound bytes modulo redaction spans, as a golden in the check — 2026-11-06 · 5730fa8f

Intent: 0006's exact replay: outbound bytes reproduced modulo redaction spans, signatures included, which becomes a golden test once the journal and an exec codec exist. AGENTS.md's last TODO in scripts/check.sh, the golden-refresh flag, waits on it.

Scope in crates/fbc-runtime and scripts/check.sh: FBC-tgt's replay with encode contexts and nonces from the journal, and the consumer's commands from the caller by request id, which the journal does not hold (0138 items 1 and 2); outbound bytes compared outside redaction spans; spans a Degraded marker covers excluded; a committed golden from the conformance toy's session, rewritten only by the check's golden-refresh flag; AGENTS.md updated.
Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack).

Serves BT-202. Decisions: 0006, 0014, 0028, 0138.

**Done when:** Done when a test in crates/fbc-runtime/tests/ replays a journaled order-entry session of the conformance toy through its codec with the journaled encode contexts and nonces, and the consumer's commands supplied by request id through ExecReplay::set_commands (decision 0138 item 1), and shows every outbound byte outside redaction spans, signatures included, equal to the journal's on two replays, and scripts/check.sh's golden-refresh flag rewrites that golden only when it is passed.

#### FBC-3prm QFEX probe: stage one may run on production behind --production, a production_probe mode admitting exactly QFEX's production origins (new record augmenting 0132) — 2026-11-10 · 40c5c10a

The owner chose on 2026-11-10 to run QFEX's probe on production rather than pre-production, keeping a minimal balance on the accounts it reads and arms. QFEX's docs say pre-production credentials are supplied by QFEX, and the owner's keys are production keys: the first run (FBC-291a) was refused HTTP 401 at GET /user/subaccounts on https://api.qfex.io before anything armed. This ticket brings a new decision record augmenting 0132 items 1, 6 and 7, and the code for stage one (the arm only, placing nothing).

- The adapter (crates/venues/fbc-venue-qfex/src/probe.rs): qfex.exec.mode gains a second value, production_probe. Under it every QFEX origin the configuration names must be exactly its production origin, a trailing / ignored: qfex.trade_url wss://trade.qfex.com (the trade AsyncAPI's production server), qfex.rest_url https://api.qfex.com (the REST reference's server) and qfex.mds_url wss://mds.qfex.com (the origin the adapter's public market data names); or all three loopback, as preprod_probe admits for a test stub. A mix of sides, any pre-production origin and any other origin is refused before anything is planned, and preprod_probe still refuses every qfex.com host. The settings, caps, Readiness::Record and everything else 0132 item 6 fixes are unchanged; no path but the owner-assisted probe opens a QFEX order-entry session.
- The probe (crates/fbc-examples/examples/qfex_preprod_probe): --production selects production_probe and the production origins as the defaults; without it nothing changes. A production run builds each registry without the owner-assisted testnet declaration (0067), since stage one seeds and arms no market. Its report and evidence name the environment it ran on. Its fixtures are scrubbed exactly as a pre-production run's (0009), read by the owner before they are committed, and their README says which environment they came from.
- Stage two (FBC-9sk2) on production is not decided here. Its place stages need a hand seed, which 0067 admits only for a declared owner-assisted testnet run; a record with FBC-9sk2 decides it. The owner has said those stages would use the smallest sizes and a minimal balance.
- The record restates what 0132's pre-production wording means for a production run: item 1's capture that the codec decodes from, and item 7's hand cancel on QFEX's site.
- Docs: crates/fbc-examples/README.md (how the owner runs it on production), AGENTS.md's Layout, and FBC-291a's run text once the record is on main.

Serves BT-702. Decisions: 0009, 0067, 0121, 0122, 0132.

**Done when:** Done when crates/venues/fbc-venue-qfex/tests/probe_mode.rs shows production_probe admitting exactly the three production origins (and all three loopback) and refusing a pre-production origin, a mix of sides and any other origin, each refusal naming the key and never the value, while preprod_probe still refuses every qfex.com host; crates/fbc-examples/tests/qfex_preprod_probe.rs runs the probe with --production against the QFEX-shaped stub to a complete stage one whose report and evidence name production, refuses --production with a pre-production origin and a run without --production that names a production origin before anything connects, and shows a production run's registries carry no testnet declaration; the new record is in docs/decisions and its index; and scripts/check.sh passes.

#### FBC-5ph8 The QFEX probe reads the accounts its configuration names and sends no GET /user/subaccounts, under a new record amending 0132 item 7 — 2026-11-12 · 836399f1

FBC-291a's first production run of stage one stopped at its first request: GET /user/subaccounts on https://api.qfex.com answered HTTP 403 "insufficient API key permissions" to the primary account's key. That key is scoped to the one account, as the owner chose (one key per account, so each can be revoked alone), and it already holds every permission a single-account key can. QFEX's managed-account page says All accounts access "grants the required subaccount_ops permission", and its subaccounts API page groups the listing with POST /user/subaccounts and POST /user/transfer, so listing appears to need an All-accounts key, which may also be able to create subaccounts and move funds between the user's own accounts. The Java library's QFEX adapter trades one configured account and lists none. On 2026-11-12 the owner chose to drop the listing: the probe reads the accounts its configuration names, and the owner confirms in QFEX's app that the user has no other subaccount.

This ticket brings a new decision record amending 0132 item 7's "Its credentials" clause, and the code for it.

- The record: the probe reads the primary account and each subaccount its configuration names (today the one QFEX_SUBACCOUNT_ID names; FBC-e937 would add more), each with credentials that reach it, as now. It never sends GET /user/subaccounts. The account it arms is the primary account or a named subaccount. The owner confirms before each run that the user has no other subaccount, which the probe cannot check. The report and evidence say the account set came from the configuration and not from QFEX, and the report's answer on whether every other account stayed flat with no open order covers the named accounts only. Every other part of item 7 is unchanged: before every session, no open order and flat REST positions on every account it reads; one arm at a time; a run whose credentials for any account it reads are missing refused before anything connects. The adapter's GET /user/subaccounts reader (src/account_reads.rs) stays, unused by the probe.
- The probe (crates/fbc-examples/examples/qfex_preprod_probe): the listing removed from stage.rs; the evidence's subaccounts_listed replaced by what names the accounts; the report's text and --help; tests in crates/fbc-examples/tests/qfex_preprod_probe.rs.
- Docs: crates/fbc-examples/README.md's qfex_preprod_probe section (the run, the owner's confirmation, the key recipe), the doc comments in crates/fbc-examples/src/auth_qfex.rs that name the listing (a review path, so the owner reviews it), and AGENTS.md's Layout lines on the probe.

Decisions: 0009, 0067, 0122, 0132, 0143.


**Done when:** Done when crates/fbc-examples/tests/qfex_preprod_probe.rs runs stage one against the QFEX-shaped stub, both on pre-production and with --production, to a complete run that sends no GET /user/subaccounts (the stub records no such request, and a stub that would answer it 403 does not stop the run), that still reads the primary account and the configured subaccount (no open order, flat REST positions) before every session, and whose report and evidence say the accounts came from the configuration and not from QFEX; a run whose configured subaccount cannot be read still stops before anything arms; the new record is in docs/decisions and its index; and scripts/check.sh passes.

#### FBC-291a Owner-run QFEX stage one, on production under --production (0143): run qfex_preprod_probe and commit what answered the arm (0132) — 2026-11-12 · 64f2231c

The owner-run half of FBC-l931's done line. FBC-l931 landed qfex_preprod_probe (crates/fbc-examples/examples/qfex_preprod_probe, PR #245) and its stub tests. This ticket is the owner's run of it, arming once per account (the primary account and a subaccount) and placing nothing. No agent or test runs it against QFEX.

Where it runs: the owner chose on 2026-11-10 to run it on QFEX production with a minimal balance on the accounts it reads and arms (decision 0143), since a first run on pre-production was refused HTTP 401 at its first request with production keys. FBC-3prm landed the production_probe mode and the probe's --production flag (PR #253). A run on pre-production with QFEX-supplied credentials, as a declared testnet run (0067), still satisfies this ticket.

What it reads: the accounts its configuration names, the primary account and the subaccount QFEX_SUBACCOUNT_ID names, and no others. It lists no subaccounts (decision 0144, FBC-5ph8, PR #254): the first production run was refused HTTP 403 at GET /user/subaccounts with the primary account's single-account key. Before each run the owner confirms in QFEX's app that the user has no subaccount the configuration does not name; the probe can neither check nor record it, and its report says so.

How: as crates/fbc-examples/README.md says, with --production, using production keys in QFEX_PUBLIC_KEY and QFEX_SECRET_KEY (the primary account's), QFEX_SUBACCOUNT_ID (a subaccount's UUID, never primary), and the subaccount's own pair in QFEX_SUBACCOUNT_PUBLIC_KEY and QFEX_SUBACCOUNT_SECRET_KEY. Without that pair the probe reads the subaccount with the primary account's key, which a key scoped to the primary account cannot reach, so the run stops before anything arms. One key per account, each scoped to that one account, with Execute orders, View orders, View positions and View balance, none with Deposit and withdraw, and no All-accounts key. The run writes report.md, evidence.json, its journal and a scrubbed fixtures slice into the owner's evidence directory. The owner reads every fixture file for identifying strings (the report lists the fields whose string values are kept), then commits fixtures/ as fixtures/qfex/exec-recorded/arm-production/ (a pre-production run's as fixtures/qfex/exec-recorded/arm/; 0143 item 4). The run's report.md is committed beside the fixtures, as crates/fbc-examples/README.md says (the owner's choice of 2026-11-12); evidence.json and the journal stay owner-local, and nothing private reaches this repository (0009). On the owner's direction of 2026-11-12, every position_response symbol in the committed frames is one fixed placeholder of 2s, since together they named the markets the primary account has position rows in.

If the capture shows no reply, or a shape other than an ack echoing the arm, a new record decides what answers the arm (0132 item 1) before FBC-jxau proceeds. A run whose capture is partial (a journal loss) is run again. Serves BT-702. Decisions: 0009, 0067, 0121, 0122, 0132, 0143, 0144.

**Done when:** Done when fixtures/qfex/exec-recorded/arm-production/ (or, for a pre-production run, fixtures/qfex/exec-recorded/arm/) holds the scrubbed capture of a complete run (the report says 'Result: complete' and no session partial) for the primary account and a subaccount, it passes scripts/privacy-check.sh, its README names the environment and says what answered the arm on each account, and scripts/check.sh passes; a capture showing no reply or another shape has a decision ticket filed (0132 item 1).

#### FBC-5d7x QFEX: under production_probe the codec refuses every place and amend unsent until a record admits places on production (0143) — 2026-11-13 · 5535e726

Decision 0143 lets the QFEX probe's stage one (the cancel-on-disconnect arm, placing nothing) run on production under qfex.exec.mode production_probe. Under that mode the factory still declares the same place-capable ExecCaps as preprod_probe and builds QfexExec::probe, a codec that encodes places and amends. Today the unanswered arm (0132 item 1, 0058) holds every place under either mode. Once FBC-jxau decodes the arm, the only bars to a place on production are fbc-oms refusing to arm a market and the consumer's own registry construction (0067 is a rule a consumer follows, not a check the library makes). 0143's Consequences leave to FBC-9sk2's record whether the adapter itself refuses places under production_probe first.

This ticket adds that refusal in the adapter, as defence in depth, until a record admits places on production. Under Environment::Production, QfexExec::probe refuses every place, batch place and amend NotSent(Unsupported) with nothing written, and cancels, cancel-many, cancel-all, queries, the resync and the cancel-on-disconnect arm are unchanged. preprod_probe is unchanged. The caps stay identical in both modes, as 0143 keeps them, so the refusal is the codec's. If FBC-9sk2's record later admits places on production, that record's ticket lifts this refusal.

It lands before FBC-jxau, so FBC-jxau's decoding never runs on production without it.

**Done when:** crates/venues/fbc-venue-qfex/tests/probe_mode.rs (or a test beside it) shows a production_probe codec refusing every place, batch place and amend NotSent(Unsupported) with no effect, and sending its cancels, queries, resync and arm as before; and a preprod_probe codec encoding the same commands unchanged. The adapter's conformance suite still passes. scripts/check.sh passes.

#### FBC-39ks QFEX trade socket liveness: a probe hold phase that records server pings and closes, admitted on production (0146), and the trade codec's liveness test — 2026-11-13 · 09762c96

Intent: nothing in this repository says how QFEX's trade WebSocket stays alive, whether QFEX closes an idle one, or how long one may live.
- No decision record covers it: 0117, 0122, 0126 and 0132 name no ping, keepalive or connection lifetime.
- No open ticket covers it: FBC-jkly is Paradex's client ping, and FBC-ai32 is the runtime-wide order-entry silence alarm and rotation.
- 0132's report list (0132:584-608) does not ask.
It must be settled before FBC-9sk2's first armed session rests orders.

What QFEX documents (read 2026-11-04):
- The authenticate page (https://docs.qfex.com/websocket/channels/trade/authenticate) says a connection must authenticate within 1 minute or the server closes it. After a successful authentication, the server keeps the connection alive by sending WebSocket ping frames from time to time. The page states no interval, no idle timeout and no connection lifetime.
- The overview (https://docs.qfex.com/websocket/main) documents no keepalive, and its Python, Node and Go examples send no client ping.
- One language's code samples on the trade and MDS channel pages set a 20-second client ping interval. That is a client ping the text never asks for.
- The AsyncAPI files define no application-level ping, and https://docs.qfex.com/websocket/rate lists no weight for one.
- QFEX's CLI (https://github.com/QFEX-org/cli, internal/daemon/trade_ws.go:174 and :214 at 61bdb5dc) dials with gorilla's default dialer, then loops on ReadMessage. It sends no client ping and sets no read deadline.

What main and the draft do:
- ExecCodec has no keepalive declaration. An order-entry codec keeps its stream alive with its own timer and cannot ask for a WebSocket-protocol ping (0056:35-39, 0056:57-62; crates/fbc-runtime/src/exec_session.rs:77-79). A venue whose order entry needs client protocol pings wants a new record (0056:82-83). FBC-jkly takes that question up for Paradex only.
- The order-entry session has no silence alarm or rotation (0056:78, FBC-ai32). ExecSessionConfig carries no Liveness (crates/fbc-runtime/src/exec_session.rs:371-409), and ExecCaps carries no connection lifetime. MdCaps::max_conn_lifetime is for market data only (crates/fbc-core/src/caps.rs:308-310).
- The WebSocket layer answers each server ping with a pong. The session charges for that pong and journals the ping with its stamp, and a received close keeps its code (crates/fbc-runtime/src/session_core.rs:731-746; crates/fbc-journal/src/record.rs:79-98).
- Draft PR #196's codec arms no keepalive timer: its on_timer is empty (crates/venues/fbc-venue-qfex/src/exec/mod.rs:285 on ticket/FBC-lqa8). Nothing records why none is needed.

Why it matters:
- With cancel-on-disconnect armed, a connection that drops unexpectedly makes the trade engine cancel every open order of the account (https://docs.qfex.com/websocket/channels/trade/cancel_on_disconnect).
- A server close for idleness or lifetime on an armed FBC-9sk2 session would therefore cancel its resting orders.
- 0132 item 4's drop test attributes each cancel to the arm, the graceful close or the drop. It can do that only because nothing reconnects from the second session's arm to the final read (0132:237-241). An unseen server close breaks that condition.
- Whether a graceful close also cancels is what the drop test measures (0132 item 4). If it does, a rotation before a lifetime under 0033's break-before-make (0033:32-36) would cancel resting orders on production too. FBC-cnyh's production record therefore needs the lifetime.
- Venues do close order connections on their own: Paradex closes one with no active subscriptions with code 4031 (crates/fbc-conformance/src/script.rs:42-44).

What to do, after FBC-l931 lands and before FBC-9sk2:
1. Gather the evidence. FBC-291a's committed production report records no ping, and each of its sessions (about 11 s) held one server ping, which settles no interval. So add a hold phase to FBC-l931's stage-one sample in crates/fbc-examples (decision 0146).
   - The hold runs only while no session is open, so no arm is in flight (0132:396-398).
   - It opens one authenticated trade connection on one account the configuration names (decision 0144), on the run's environment: pre-production under preprod_probe, or production under production_probe behind --production (decision 0146). That connection never arms and places nothing. It subscribes to the private channels a session subscribes to (FBC-zeb0 (g)), then sends nothing more.
   - It is held for an owner-set duration: a required flag with no default, long enough to show at least three server pings.
   - It takes its origin and credentials as FBC-l931's never-arming connections do (0132:373-377; 0144 item 1; 0143 item 2's guard under --production), authenticating through the venue-crate functions the probe account-reads ticket (FBC-h3z1) lands.
   - The sample records each ping, pong and close the connection receives, with its time since the connection opened and a close's code. Its report and evidence then state:
     - whether any ping came before authentication;
     - the intervals between pings after authentication;
     - each server close, with its code and time since open, or that none came within the hold.
   - The report carries this evidence because FBC-l931's sessions end at the first arm failure and set no hold, so their journals may show no ping. Those journals also stay local, as the Paradex acceptance run's did (crates/fbc-examples/README.md:471-472).
   - The owner runs the hold as an owner-assisted run (0067). On production it is not 0067's declared testnet run (0143 item 4), and it builds no registry.
   - A README beside the owner's committed report, under fixtures/qfex/exec-recorded/hold-production/ (hold/ for pre-production; decision 0146 item 6), records the result. It also says that a lifetime longer than the hold was not measured.
2. If the report shows server pings after authentication and no server close, the trade codec sends no client keepalive. A doc comment on it cites the authenticate page and the README.
3. If the report shows a server close for idleness or lifetime, or no server ping within the hold:
   - A new liveness decision record (not 0146), landing once the owner accepts it and quoting that acceptance, says how a QFEX order-entry session stays alive or is bounded under cancel-on-disconnect. The options are a client protocol ping (as FBC-jkly decides for Paradex), order-entry rotation (FBC-ai32), or sessions kept shorter than the lifetime.
   - FBC-9sk2 is made to depend on each ticket the record names.

Split on 2026-11-13: this ticket lands step 1's code and tests, the venue-crate liveness test and decision 0146, which admits the hold on production. The owner's run, its committed report and README, and step 2 or 3 move to FBC-sbbl, which waits on this ticket and which FBC-9sk2 waits on.

The fill-ledger ticket (FBC-5hif) also extends FBC-l931's program; whichever lands second rebases on the other.

Out of scope:
- The public MDS socket: QfexMd::keepalive is None with no cited reason (crates/venues/fbc-venue-qfex/src/md.rs:493-495), and max_conn_lifetime is None (src/caps.rs:89). These gate no order and can be captured from public market data, so they belong to their own ticket.

Who acts:
- An agent writes the hold phase, its stub tests and the venue-crate test here (fbc-venue-qfex already takes fbc-conformance as a dev-dependency). The doc comment or the record, and the README, come with FBC-sbbl.
- The owner runs the hold.
- The owner accepts any record step 3 needs.
- No change under src/sign* is expected. Any change under crates/*/src/auth*, for example if the hold's authentication does not reuse the venue-crate builder, is the owner's review.

**Done when:** Done when all of the following hold.

crates/venues/fbc-venue-qfex/tests/liveness.rs runs an authenticated QFEX trade session under preprod_probe against the conformance stub, the stub confirming each of the session's subscriptions so that the codec reports Authenticated (as the Authenticated-timing ticket (FBC-bsou) requires), and shows:
- it answers each of several stub pings (Step::Barrier) with a pong and stays in its epoch;
- once its open has settled, its codec writes no frame of its own while the stub pings it.

Tests under crates/fbc-examples/tests/, against FBC-l931's QFEX-shaped stub, show that the hold phase (decision 0146):
- runs while no session is open, after the named accounts are read;
- never arms, never places, and sends nothing after its subscriptions;
- ends at its duration or at a server close;
- runs under --production with its origins guarded as 0143 item 3 says, its report and evidence naming the environment;
- writes a report that passes scripts/privacy-check.sh.

Decision 0146 and its index line land under docs/decisions, quoting the owner's acceptance, and crates/fbc-examples/README.md says how the owner runs the hold.

The owner's run and its result are FBC-sbbl's.

scripts/check.sh passes.

#### FBC-jxau QFEX arm answer, untrustworthy resync, cancel settlement and private-frame decoding under either probe mode (0132, 0143) — 2026-11-13 · cc543d31

The second ticket decision 0132 files, between the arm-only stage (FBC-l931) and FBC-9sk2's place stages. Once the stage-one capture of what answers the arm has landed under fixtures/qfex/exec-recorded/ (arm/ or arm-production/, 0143 item 4), and under either probe mode only (preprod_probe, 0132; production_probe, 0143, where FBC-5d7x first makes the codec refuse every place and amend): (1) Decode the arm's answer as 0132 item 1 says: Accepted at AckLevel::Final only by an ack whose incoming_message, parsed as JSON, equals the arm encoded on that epoch (member order and whitespace ignored, a member added not equal); an err with that echo is Rejected unless RateLimited, which holds every frame budget for the hint its message gives when that message is one of the two documented forms decision 0134 keeps in clear (0134 item 7), otherwise for at least the declared window, and settles nothing (0126); nothing else answers it. If the capture shows another shape, this ticket waits for a new record. (2) Item 5's resync, in one ResyncBegin ... ResyncEnd bracket: the signed GET /user/positions read made in the resync call (charged OpKind::Rest, its credential and account headers redact: true); then get_user_orders pages at qfex.exec.page_size until a short page, deduplicated by order_id, every full page counted, a full page adding no new id asking to reconnect; get_user_trades from the start time item 5 gives, rows for orders this codec placed pushed as replayed fills with our side from that order, keyed by trade_id and untimed until captures show the timestamp kind; one reply of a kind in flight; the codec's own resync_timeout timer asking to reconnect; open orders pushed before fills; TWAPs and stop orders left out; SnapshotSource::Untrustworthy and SnapshotReads::Separate, so no resync seeds a position. (3) Item 8's cancel settlement by venue id: CANCELLED accepts, NO_SUCH_ORDER rejects and ends nothing, an err settles nothing and, once authenticated, leaves the epoch open unless its code is one decision 0134 item 5 says ends it. (4) order_response, fill_response, page and position frames decoded into order updates, fills and resync events in their documented shapes; a live FILLED ends an order only when quantity_remaining is zero; places still end Unknown at their deadline. FBC-zeb0's rule that a private state frame ends the epoch then holds only outside either probe mode (0143 item 4).

**Done when:** tests/probe_resync.rs and tests/probe_settle.rs: the captured arm answer under fixtures/qfex/exec-recorded/ decodes to Accepted at Final, an echo with a member added or of another type answers nothing, and an err echoing the arm gives Rejected, or RateLimited with no settlement and, when its message is one of the two documented hint forms, that hint (0134 item 7); a resync against a stub pages get_user_orders across boundaries at page sizes 1 and 1000, deduplicates, counts full pages, reconnects on a full page with no new id and on its own timer, reads positions and trades with their headers redacted, pushes orders before fills inside one bracket and seeds no position; CANCELLED and NO_SUCH_ORDER settle a cancel by venue id and an err settles nothing, an InvalidOrderId err keeping the epoch open (0134 item 5); order, fill, page and position frames decode to the expected events while every place ends Unknown; replaying the journal, redacted as 0132 item 3 and 0134 say, gives the same events and effects, a RateLimited arm echo holding for the same hint; scripts/check.sh passes.

#### FBC-4h1p qfex_preprod_probe records each full get_user_orders page its sessions' resyncs read, with page size and offset (0132 item 5) — 2026-11-13 · b1cf6db9

Found reviewing FBC-jxau (2026-11-13). Decision 0132 item 5 says every full get_user_orders page is flagged: "the codec counts it, and the probe records each one with its page size and offset". FBC-jxau's codec counts full pages and keeps them in its ResyncEvidence (crates/venues/fbc-venue-qfex/src/exec/resync.rs), but that evidence cannot be reached from inside an ExecSession, so qfex_preprod_probe (crates/fbc-examples/examples/qfex_preprod_probe/) records none. FBC-9sk2's stage three pages get_user_orders at page size 1 and needs those records in its report.

Record, for each session the probe runs, every full page its resync read, with the page size and offset, in report.md and evidence.json: either from the outbound get_user_orders frames the session's journal holds (their limit and offset) paired with the answers, or through a handler path that hands the codec's ResyncEvidence out. Keep the privacy rules of the probe's report (no id or amount).


**Done when:** crates/fbc-examples/tests/qfex_preprod_probe.rs: a session against the QFEX-shaped stub whose resync reads full pages at page size 1 has each full page recorded with its size and offset in report.md and evidence.json, a short page recorded as none, and the report passing scripts/privacy-check.sh; scripts/check.sh passes.

#### FBC-80xo fbc-oms: CodProbeRun, a flat hand seed on the probe's one market — 2026-11-13 · a24e2f91

The decision record FBC-jw1b lands (0140, item 6, the owner's option B of 2026-10-21) arms the owner-run Hibachi cancel-on-disconnect probe's registry on a flat hand seed of its one market, since Hibachi's snapshot is not declared trustworthy.

Scope in crates/fbc-oms: CodProbeRun::owner_supervised(market) and Registry::for_cod_probe(run). On that market only, a flat seed_position is not refused SeededByHand. Everything else stays as it is: Registry::for_testnet_run is unchanged, and a later resync still reports a desync. Error paths tested so coverage stays at or above the floor.

Serves BT-604. Decisions: 0012, 0055, 0067, 0140.

**Done when:** Done when tests show a flat seed on the named market arming at Start, Flatten and Wind-down; a non-flat seed, or a seed on another market, refused; an unknown position, the kill switch and missing leases refusing as before; a registry without the declaration refusing a flat hand seed; for_testnet_run unchanged; a later resync reporting a desync; and scripts/check.sh passes.

#### FBC-p7rn QFEX rate limits end to end: each written frame's charge, and RateLimited replies across a primary and a subaccount session on one provider-user limiter (0135) — 2026-11-13 · 563ba219

Intent: decision 0135 item 2 accepts synthetic evidence as proving 0123's charges and RateLimited replies, and FBC-lqa8's done line asks that evidence to verify the private codec's charges and RateLimited handling end to end on the shared provider-user limiter. No other ticket runs the QFEX order-entry codec inside an ExecSession: FBC-ywjb's done line left that wiring to FBC-lqa8, which lands no commit (0135 item 4). Only FBC-blcw's done line names a charge, each place's. This ticket carries both, offline, against the conformance stub, with no provider connection and no limit provoked (0135 item 1).

1. Charges. For every frame the codec writes under preprod_probe, the test reads its RateCharge: the op, and the weight in tenths of QFEX's weight units (0128) that https://docs.qfex.com/websocket/rate gives its message type, each value cited. Where the page gives a type no weight, the codec's conservative weight is cited and named in the test. The frames: authentication, each subscription, each place (GTC, ALO, IOC), cancel_order, get_order, the cancel-on-disconnect arm, each get_user_orders page (5.0, 0132) and each get_user_trades page. Each lands in the bucket crates/venues/fbc-venue-qfex/src/trade_rate.rs maps its op to: cancel_order in the cancel bucket, the arm (Control) in both. The signed GET /user/positions read stays OpKind::Rest, which no declared bucket counts (0132).
2. Faults end to end. Two ExecSessions of the codec under preprod_probe on loopback origins, one for a primary and one for a subaccount selection, on a paused clock. Each has its own RateLimiter::for_user built from caps.exec_limits under one RateUserKey (0123, 0128), beside a limiter of another RateUserKey. The stub answers: a place with a flat RateLimited err echoing add_order with a seconds hint; a place with a nested {"err":{...}} RateLimited err with a milliseconds hint; a place with an order_response whose status is RATE_LIMITED; a cancel with a RateLimited err echoing cancel_order; a frame with a RateLimited err whose echo is {}, which names no bucket; and a RateLimited err echoing auth. After each refusal, the other account's next frame of each bucket the refusal holds (0134 item 5; for RATE_LIMITED, what FBC-zeb0's codec holds) is NotSent(RateBudget) with nothing written, until the hint, or the declared window where none is kept, has passed. Meanwhile a frame of a bucket it does not hold goes out. The other user's limiter stays free, and counts().rejected shows each refusal. The auth echo is kept whole, holds no budget and ends its epoch (0134 item 6). No other refusal settles, resends or reconnects. Each refused place ends Unknown at its deadline (0057, 0132 item 8) and is never resent (0005).
3. Decoder replay of each session's journal gives the same events, effects and counts.

Order: after FBC-jxau, by which time the probe mode, the encoder and the resync have all landed; before FBC-cnyh and FBC-lqa8, both of which it blocks (0135 item 4). caps.exec stays None outside preprod_probe.

**Done when:** crates/venues/fbc-venue-qfex/tests/rate_end_to_end.rs: every frame the codec writes under preprod_probe (authentication, subscriptions, GTC, ALO and IOC places, cancel_order, get_order, the arm, get_user_orders and get_user_trades pages) carries its documented weight in tenths, each cited, in the bucket trade_rate.rs maps (cancel_order the cancel bucket, the arm both). In a primary and a subaccount preprod_probe ExecSession against the conformance stub, on one RateUserKey limiter from caps.exec_limits: a flat RateLimited err with a seconds hint, a nested one with a milliseconds hint and a RATE_LIMITED order status each hold what the refusal names for the other account, NotSent(RateBudget) with nothing written until the hint passes, while frames of an unheld bucket go out; a RateLimited err echoing cancel_order holds the cancel bucket and leaves places free; an err echoing {} holds every frame budget for at least the declared window; an err echoing auth holds nothing and ends its epoch (0134 item 6); another user's limiter stays free; counts().rejected shows each refusal; no other refusal settles, resends or reconnects, and each refused place ends Unknown at its deadline and is never resent; decoder replay of each session's journal gives the same events, effects and counts; scripts/check.sh passes.

#### FBC-qnv1 Decision 0148 lands: the QFEX production_places key and the codec's fence for the production place stages, and the place stages' CodProbeRun with its Flatten and Start rules (0145 item 5) — 2026-11-13 · f1e42ded

Intent: land decision record 0148, which the owner accepted on 2026-11-13 ("Approve 0148") and on 2026-11-14 kept Start's rule QFEX-only ("Keep it QFEX-only"), together with the code it needs, in one change, since 0145 item 5 says only a record lifting its refusal of places does so "in the same change". 0148 lets stages two and three of the QFEX probe (0132 items 4, 7 and 8) run on QFEX production under production_probe, behind --production and --sole-trader. The stages themselves are FBC-9sk2's; this ticket lands only the record and the two mechanisms they need.

The record's accepted text is this ticket's design field, verbatim. Copy it into docs/decisions/ as 0148 with its index line (scripts/decisions.sh index). If another record reaches main first, renumber it to the next free number, changing its title and every self-reference, and nothing else.

Scope:
1. fbc-venue-qfex, 0148 item 4. A new configuration key, qfex.exec.production_places, takes one value, probe_place_stages.
   - With it, under production_probe, the codec encodes a single place only as a post-only GTC or a limit IOC at exactly the instrument's min_size. Any other place is refused unsent with NotSent(Unsupported), before the epoch is read, as 0145 refuses; a place below the minimum stays Unencodable. Batches, amends and reduce-only stay refused.
   - Without the key, 0145 stands as written. The key under preprod_probe, or with no probe mode, is a configuration error that names the key and never its value.
   - The caps are unchanged (0143 item 2), and the minimum is the venue's, so no number enters the repository.
2. fbc-oms, 0148 item 3, on FBC-80xo's CodProbeRun: a second constructor, CodProbeRun::owner_supervised_places(market), for the place stages. Under it, on the declared market, after a fill has moved the position off the flat hand seed, Flatten and Wind-down still reach Exit, and Start arms only while the position is flat. CodProbeRun::owner_supervised keeps every rule FBC-80xo gave it, Start included (the owner kept Start's rule QFEX-only on 2026-11-14), and for_testnet_run is unchanged.
3. Docs:
   - AGENTS.md's Layout gains the key and the fence.
   - README.md's QFEX adapter row and docs/PRODUCT_BACKLOG.md's BT-702 read either environment for the place stages (0148, Consequences).
   - The examples' README follows with FBC-9sk2, which builds the stages.

Out of scope: the probe's place stages, their flags and fences, the flatten IOCs, the stops and the report (FBC-9sk2); FBC-cnyh's admission.

Order: after FBC-80xo, before FBC-9sk2.

Decisions: 0003, 0012, 0063, 0067, 0132, 0140, 0143, 0145


**Done when:** docs/decisions holds record 0148 (or the next free number), the design field's text verbatim with Status accepted and the owner's answer quoted, and its index line; scripts/decisions.sh --check passes.
crates/venues/fbc-venue-qfex/tests/probe_mode.rs proves:
- the key is admitted only under production_probe, and is otherwise a configuration error naming the key and never its value;
- with the key, a post-only GTC and a limit IOC at exactly min_size encode, and every other place (another kind, another time in force, another size, reduce-only, a batch, an amend) is refused NotSent(Unsupported) unsent, one below the minimum staying Unencodable;
- without the key, 0145's refusals are unchanged.
crates/venues/fbc-venue-qfex/tests/conformance.rs names the caps_truthful probes the key breaches under production_probe.
fbc-oms tests prove that, under CodProbeRun::owner_supervised_places, Flatten and Wind-down reach Exit after a fill moved the declared market's position off its flat seed and Start is refused while that position is not flat; that under CodProbeRun::owner_supervised Start still arms such a seed; and that a registry keeps its first declaration's Start; every other CodProbeRun and for_testnet_run test unchanged.
scripts/check.sh passes.

#### FBC-sbbl Owner-run QFEX liveness hold on production: commit its report, and settle the trade codec's keepalive from it (FBC-39ks steps 2 and 3, 0146) — 2026-11-14 · c5c44096

FBC-39ks lands the hold phase in qfex_preprod_probe: one authenticated trade connection that never arms, places or reads, held for a duration the owner sets, recording each ping, pong and close it receives (decision 0146). This ticket is the owner's run of it on production and what follows from the result.

- The owner runs the hold on production (--production --hold-secs &lt;S&gt;, no --arm), as crates/fbc-examples/README.md says, for a duration the owner picks, long enough to show at least three server pings. FBC-291a's production sessions each held one server ping about 10 s after their first frame and ended about 11 s in, which settles no interval, idle timeout or lifetime.
- The owner reads the report before it is committed. An agent commits it under fixtures/qfex/exec-recorded/hold-production/ (decision 0146 item 6) with a README recording, from that report:
  - whether any ping came before authentication;
  - the intervals between server pings after it;
  - every server close, with its code and its time since the connection opened, or that none came within the hold;
  - that a lifetime longer than the hold was not measured.
  fixtures/qfex/README.md names the directory.
- Then FBC-39ks's step 2 or step 3:
  - If the report shows server pings after authentication and no server close, the trade codec sends no client keepalive. A doc comment on it (crates/venues/fbc-venue-qfex/src/exec/mod.rs) cites the authenticate page (https://docs.qfex.com/websocket/channels/trade/authenticate) and that README.
  - Otherwise, a new decision record, landing once the owner accepts it and quoting that acceptance, says how a QFEX order-entry session stays alive or is bounded under cancel-on-disconnect: a client protocol ping (as FBC-jkly decides for Paradex), order-entry rotation (FBC-ai32), or sessions kept shorter than the lifetime. FBC-9sk2 is made to depend on each ticket the record names.

A result measured on production speaks for production only (decision 0146 item 8).

Who acts:
- The owner runs the hold, reads its report, and accepts any record the result needs.
- An agent commits the report and writes the README and the doc comment or the record.


**Done when:** fixtures/qfex/exec-recorded/hold-production/ holds the owner's report of a production hold and a README recording whether any ping came before authentication, the intervals between server pings after it, every server close with its code and time since open (or that none came within the hold), and that a lifetime longer than the hold was not measured; fixtures/qfex/README.md names the directory. Then either the trade codec's doc comment cites the authenticate page and that README for sending no keepalive (when the report shows server pings and no server close), or a new decision record and its index line land under docs/decisions quoting the owner's acceptance, and FBC-9sk2 depends on every ticket it names. scripts/check.sh passes.

#### FBC-ftg0 Decision record: pull requests here are merged by the owner after ci:run, superseding 0009's 'every other pull request auto-merges when green' — 2026-11-16 · ca00d4df

Found reviewing FBC-nda8 (the kit v0.23.0 sync). Kit v0.23.0 (kit decision 0028) makes a legacy project's own pull-request procedure the handoff the prompts follow. FBC-nda8 states that procedure under AGENTS.md's '### Merge profile': open as a draft, verify auto-merge is disabled, mark ready, CI on the ci:run label, and the owner merges each PR by hand. PRs #204, #205, #207 and #208 all went that way, with autoMergeRequest null. AGENTS.md's Rules ('every other pull request auto-merges when green') and decision 0009 (lines 12 and 44) still say otherwise, and open-ticket-pr.sh arms gh pr merge --auto on a non-draft PR. OWNER QUESTION: confirm that pull requests here are merged by the owner by hand after ci:run (as practised), or say that green non-review-path PRs should auto-merge (then the Merge profile paragraph changes instead).

**Done when:** A new decision record, superseding 0009's auto-merge clause only, states the owner's choice. AGENTS.md's Rules line and the Merge profile paragraph say the same with no contradiction. scripts/decisions.sh --check passes.

#### FBC-oxjs QFEX probe place-stage registries each declare owner_supervised_places on one market, with caps, lease keys, a MayPlace list under one shared flatten budget, and fills through Link's ledger — 2026-11-16 · 3d8ab8b9

Intent: 0148 items 3 and 7 and FBC-5hif ask each production place-stage registry for its own CodProbeRun declaration, MayPlace list, ledger bounds and CancelOnlyTrip, with every fill routed through the ledger of the registry that authorized its order. This slice builds those registries and the glue they need; nothing places yet.

Design (crates/fbc-examples/examples/qfex_preprod_probe/ledger.rs):
- MayPlace lists, in size steps (min_size is already Lots in steps from discovery). The drop registry's list holds X and Y, one each, and --flatten-attempts flatten IOCs. The cross registry's holds the post-only through the touch, one, and --flatten-attempts flatten IOCs. The take registry's holds the taker IOC, one, and --flatten-attempts flatten IOCs. The pages registry's holds stage three's three post-onlys and --flatten-attempts flatten IOCs. The non-flatten entries sum to 0148 item 7's per-account maximum. Every list carries --flatten-attempts flatten IOCs because an unexpected fill may need a flatten from any registry (0151 item 9); the account's flatten IOCs across its registries share one budget of --flatten-attempts (the driver's Allowance, FBC-23ch), so the account's total never exceeds it.
- PlaceBounds::accept(parsed, lists): --ledger-max-entries must be above each list's fill ceiling, refused naming the flag.
- PlaceRegistry, beside RegistryLedger, which stage one keeps. new(step, account, acct, bounds, opened, inst, caps, keys) builds the registry with Registry::with_caps (crates/fbc-oms/src/registry.rs), then declares for_cod_probe(CodProbeRun::owner_supervised_places(inst)) (crates/fbc-oms/src/entry.rs) and applies with_lease_keys and bind_account. No TestnetRun, and no pre-production path (0151 item 1). into_link(order_caps, ladder) -> (Link, RegistryRun) hands its registry and its one FillLedger to one Link that lives as long as the registry. trip_on(&Journal) calls journal.cancel_only_at_soft_limit(reg.cancel_only_trip()) (0139). session_ended(&Link, session, now) copies the ledger's horizon, length and replays into AtEnd as RegistryLedger does. RegistryRun gains the step and the declaration's name for the report.
- ledger.rs's module doc: its "Extension points" paragraph, which names FBC-9sk2 as the builder of what this slice builds, is rewritten to say what PlaceRegistry provides and what the driver (FBC-23ch) still does with it.
- crates/fbc-examples/src/link.rs, additive only, since the Paradex samples share it: pub fn ledger(&self) -> &FillLedger, and pub fn fill_refusals(&self) -> &[FillRefusal], recording each fill the ledger refused other than Duplicate or BeforeWatermark with its admission's name (today only a string in Note::Fill). Note and src/testnet.rs are unchanged.
- Items unused until FBC-c6kw or FBC-23ch carry #[allow(dead_code)] naming the slice that uses them.
No fbc-oms, fbc-runtime or src/auth* change.

Where the proof lives: crates/fbc-examples/tests/qfex_preprod_probe/place_registries.rs, which crates/fbc-examples/tests/qfex_preprod_probe.rs declares by an explicit path (#[path = "qfex_preprod_probe/place_registries.rs"] mod place_registries;), so the MayPlace lists' proof sits in the file 0148's Consequences name (0151 item 12) and Cargo builds no target of its own for it.

Independent of the other slices; FBC-c6kw builds on it.

Decisions: 0012, 0082, 0132, 0139, 0140, 0148

**Done when:** crates/fbc-examples/tests/qfex_preprod_probe/place_registries.rs, declared by path in qfex_preprod_probe.rs, proves:
- place-stage registries carry owner_supervised_places of their one market and no TestnetRun (place_stage_registries_carry_owner_supervised_places_of_their_market), and stage-one production registries still carry no declaration (stage_one_production_registries_still_carry_none);
- each registry is bound to its account (each_place_stage_registry_is_bound_to_its_account) and carries its caps and lease keys;
- the lists' non-flatten entries equal 0148 item 7's per-account maximum, each list carries --flatten-attempts flatten IOCs, and the account's one flatten budget of --flatten-attempts is stated for FBC-23ch's Allowance to spend (the_lists_hold_decision_0148s_per_account_maximum_with_one_flatten_budget);
- each registry's ceiling is its list in steps (the_ceiling_of_each_place_stage_registry_is_its_list_in_steps), and a count bound at a ceiling is refused naming --ledger-max-entries;
- a fill replayed in a second session through the Link is a Duplicate, not Untimed (a_replayed_fill_in_a_second_session_through_the_link_is_a_duplicate_not_untimed); an Untimed refusal with max age equal to the span, and a BeyondHorizon one, are listed in fill_refusals();
- session_ended records the horizon, length and replays, and the registry's trip moves a Quoting market to Cancel-only (a_place_registry_hands_its_trip_to_the_journal).
The Paradex sample tests in crates/fbc-examples/tests/ pass unchanged.
The existing tests in crates/fbc-examples/tests/qfex_preprod_probe.rs pass unchanged.
AGENTS.md's Layout names the place registries, and ledger.rs's module doc no longer names FBC-9sk2 as the builder of what this slice built.
scripts/check.sh passes.

#### FBC-0lng Conformance stub: a serving WsScript answers every frame of every connection through a responder, and pushes and closes on demand, with a record augmenting 0025 and 0047 — 2026-11-16 · 75bb3c88

Intent: the QFEX place stages' stub tests (FBC-c6kw to FBC-4plj) need a stub venue whose frame count and order no timeline can know: several connections open at once (a trade session beside never-arming read sockets and a pager), each answered according to the frame it receives, and unsolicited frames (order updates, fills) and a server close sent on an open connection. Today a WsScript plays one timeline of Steps (0025), and a responder that needs state keeps it itself (0047). This slice adds a second kind of script beside the Step timeline.

Design (crates/fbc-conformance/src, script.rs and server.rs):
- WsScript::serving(f: impl Fn(usize) -> Responder + Send + Sync + 'static) -> (WsScript, Pusher). It accepts every connection and answers each data frame of connection n with f(n)'s frames until the stub is dropped, recording every connection as Step scripts do.
- Pusher::push(conn, frame) sends an unsolicited frame on an open connection and refuses one on a closed connection.
- Pusher::close(conn) and Pusher::close_with(conn, code, reason) send a close frame, the latter carrying a code and a reason, as Step::Close and Step::CloseWith do; the stub keeps recording until the client's close reply. Each is refused on a closed connection.
- A responder's refusal fails only that answer and is reported as a script failure.
- client_closed still tells a client close from a drop. Step scripts are unchanged.
- fbc-conformance stays venue-free: the QFEX model that uses this mode lives in fbc-examples' tests (FBC-c6kw).

The record: a new decision record (the next free number) augments 0025 ("one timeline of Steps") and 0047 ("a function that needs state keeps it itself"). It says a serving script is a second kind of WsScript, for venue models whose frame count and order no timeline can know, and that this meets 0025's falsifier, since concurrent connections cannot be expressed as one timeline. The owner approves its text in this PR, recorded as an OWNER APPROVAL entry naming the file's blob (0149), not quoted in the record.

Independent of the other slices; FBC-c6kw builds on it.

Decisions: 0025, 0047

**Done when:** crates/fbc-conformance/tests/serving.rs proves:
- two connections served at once, each answered in its own order;
- a responder's refusal fails only that answer and is reported as a script failure;
- a push reaches an open connection and is refused on a closed one;
- Pusher::close and Pusher::close_with close an open connection, the latter with its code and reason, the client's close reply recorded, and each is refused on a closed connection;
- client_closed still tells a close from a drop.
Every existing fbc-conformance test passes unchanged (Step scripts unchanged).
docs/decisions holds the record augmenting 0025 and 0047, numbered after 0149, with Status accepted and its index line, and the owner has approved its text: an OWNER APPROVAL entry on the coordination epic names the record file's blob (0149). The record itself does not quote that approval, since a quote would change the blob approved. scripts/decisions.sh --check passes.
AGENTS.md's Layout names the serving mode in fbc-conformance's entry.
scripts/check.sh passes.

#### FBC-fqv5 A decision record augmenting 0132 and 0148 lands with the QFEX place stages' readings, owner-accepted, before the probe's first place-stage session is built — 2026-11-16 · b2bdf776

Intent: the QFEX probe's place stages (FBC-9sk2, built by FBC-0lng, FBC-be57, FBC-oxjs, FBC-t45e, FBC-rpjn, FBC-c6kw, FBC-23ch, FBC-77r8, FBC-su9i, FBC-ou9g and FBC-4plj) rest on readings of 0132 and 0148 where the records leave a choice or two items pull apart. Each reading is put to the owner as a decision in one new record under docs/decisions/ (the next free number, scripts/decisions.sh new), augmenting 0132 and 0148, each item with what would show it wrong. Docs only. It lands before FBC-23ch, the first slice that places. The record keeps the items numbered 1 to 13 as below, so the slice tickets, which cite "item n of FBC-fqv5's record", stay right once it lands.

The readings the owner is asked to approve; items 5 and 10 decide the most:
1. Production only, with the fences alike in every place-stage run. 0148 item 1 keeps pre-production as 0132 has it, but for item 5. There, 0132 item 7 has the probe list every account of the user through GET /user/subaccounts; 0144 replaced that listing for stage one only (0144 item 6), and 0148 item 6 rests other accounts on the named accounts' reads on production alone. No record decides the place stages' listing on pre-production, so the probe refuses --place-stages without --production, naming the reason, and builds no pre-production place-stage path. 0148 item 7's lease directory "apart from pre-production's" is then met by a production place-stage lease directory that is tagged production on first use: a directory tagged for another environment is refused, and so is the testnet samples' default lease directory.
2. Which stops cancel inside the drop test. 0132 item 7 says the drop test's sessions send no Stop cancels, and 0132 item 4 says nothing cancels X or Y from the first arm to the final read; 0148 item 8 says Ctrl-C stops with cancels by venue id. Proposed: inside the drop test, only Ctrl-C and a fill of ours cancel, by venue id; either one ends the measurement, and the drop test is not passed. Every other stop in a drop session sends no cancel and ends the session by a graceful close; the after-session read of every named account follows, and an order of ours still resting is reported for the owner's hand cancel (0132 item 7). The span bound inside the drop test cancels nothing (FBC-5hif) and fails the test.
3. The fill ledger's count bound (--ledger-max-entries) is checked against each place-stage registry's ceiling after the public /refdata read gives the minimum size, and before any account connects (0132 item 5).
4. One wait and one cadence for every read. --agree-wait-ms bounds how long a never-arming read may lag the streams, and the post-drop reads' wait. --read-interval-ms (at least 1000) spaces two reads of one comparison, and a comparison makes at most 10 reads. That cadence also bounds REST GET /user/positions, which no declared bucket charges (0132 item 5's cost; 0135 item 1).
5. Registries per step, and what "seen to end" means across them (0148 item 6). Each account gets four registries: drop, cross, take and pages. X and Y stay counted resting on the drop registry after the drop, since their ends come only from reads. Proposed: X and Y count as ended, for later registries' crossing orders and flatten IOCs, once the post-drop reads show them absent from get_user_orders, named by no get_user_trades row, and terminal in GET /user/historic-orders. This applies to X and Y only. Any other order of ours on the market, open or Unknown in any registry of any named account (a crossing post-only left Unknown included), still blocks a crossing order or a flatten IOC. If the owner rejects this, X and Y never count as ended, so 0148 item 6 refuses every crossing order and every flatten IOC on that account, and stage two's crossing post-only and taker IOC are never placed.
6. A stop persists across runs. On any stop but NoEcho the run writes a stop marker in its lease directory. A later --place-stages run refuses to start without --reconciled &lt;hand-cancel|hand-close|both|none&gt;, and refuses --reconciled when no marker exists. With it, the run reads every named account first, clears the marker only if those reads are clean, and reports the declaration as unchecked. This carries 0132 item 7's "places nothing more until ... the owner's reconciliation" and 0148 item 9 across runs.
7. The fixture slices are named drop-production/, places-production/ and pages-production/ (0148 item 10), and a fee kept in a scrubbed capture is written as -1, 0 or 1 by its sign.
8. A taker IOC left Open with a fill (QFEX decodes IOC_PARTIALLY_FILLED with a remainder as Open) stops the run not flat, with no adapter change, until FBC-jdj7.
9. Unexpected fills. Any fill of ours but the taker IOC's (a maker fill of X, Y or a stage-three order, or a crossing post-only that fills) stops the run. While its session is open, every other order of ours is cancelled by venue id and seen to end, then the owner's Flatten into Exit and flatten IOCs follow, under one per-account budget of --flatten-attempts shared by the account's registries (0148 item 5). A fill seen only after the drop, with no session open, stops the run not flat, and the position is the owner's (0148 items 5 and 9).
10. What is said of the caps and the other fences. Both cap values are printed on stdout, in the CAPS line before the first request (0148 item 7; 0113 item 2). The report, the evidence and the fixture slices state the caps, the distance from the touch, the flatten cap and the attempts only as fences met (set, positive and admitting three minimum sizes; at least 20 bps; below the distance; 1 to 3), never as values. This reads 0148 item 10's "the caps" against its "No amount" and 0009.
11. Held Stop cancels. When a session's Stop cancels are held by a RATE_LIMITED hold or refused locally, the session ends by an abrupt drop if this account's drop test passed in this run (the drop is then shown to cancel), and by a graceful close otherwise. Either way the after-session read follows and the run stops.
12. The proof files. place_stages.rs and place_registries.rs under crates/fbc-examples/tests/qfex_preprod_probe/, each a submodule that tests/qfex_preprod_probe.rs declares by path and so part of its test binary, meet 0148's Consequences, which name tests/qfex_preprod_probe.rs.
13. The drop verdict and stray orders, beyond 0132 items 4 and 7. Proposed: the drop test passes only if GET /user/historic-orders also shows X and Y terminal, besides 0132 item 4's two reads (a stricter verdict can only place less); and an order_response naming no order of ours, on accounts --sole-trader declares ours alone, stops the run (StrayOrder). The alternative is historic-orders as evidence only, and a stray order_response recorded rather than a stop.

Which slices rely on which item: 1, FBC-oxjs and FBC-c6kw; 2, FBC-23ch and FBC-77r8; 3, FBC-c6kw; 4, FBC-c6kw and FBC-23ch; 5, FBC-su9i and FBC-ou9g; 6, FBC-23ch; 7, FBC-t45e and every slice that writes a fixture slice; 8, FBC-ou9g; 9, FBC-oxjs, FBC-23ch, FBC-77r8 and FBC-ou9g; 10, FBC-c6kw, FBC-ou9g and FBC-4plj; 11, FBC-23ch and FBC-su9i; 12, FBC-oxjs and FBC-c6kw; 13, FBC-23ch and FBC-77r8. FBC-oxjs, FBC-t45e and FBC-c6kw may land before this record, built to the proposed readings; the loopback-only gate (FBC-c6kw to FBC-ou9g) keeps every place off QFEX meanwhile.

Out of scope: code; whether the place stages should ever run on pre-production (a record deciding their account listing there would come first; it does not block the build); FBC-0lng's record augmenting 0025 and 0047, which FBC-0lng carries.

Decisions: 0009, 0113, 0132, 0135, 0144, 0148

**Done when:** docs/decisions holds a new record (the next free number) augmenting 0132 and 0148 that states items 1 to 13 above, so numbered and in that order, each as a decision with what would show it wrong, with Status accepted and the owner's rulings on the readings quoted, and its index line in docs/decisions/README.md (scripts/decisions.sh index).
Where the owner rules otherwise than proposed on an item, the record states the ruling. Each slice ticket not yet started that relies on that item is updated in Beads to match before it starts, and each slice already landed that was built to an overruled item gets a new ticket, created when the record lands, that blocks FBC-23ch.
Once the record lands, each slice ticket's "item n of FBC-fqv5's record" is updated in Beads to cite the record by its number.
The owner has approved the record's text: an OWNER APPROVAL entry on the coordination epic names the record file's blob (0149). The record does not quote that approval, since a quote would change the blob approved.
scripts/decisions.sh --check passes.
scripts/check.sh passes.

#### FBC-be57 QFEX account_reads reads a get_user_trades page with each row's fields present or absent, and a signed GET /user/historic-orders, both only under the probe guard — 2026-11-16 · aa819b77

Intent: the drop test needs "no get_user_trades row naming" X or Y and historic-orders' terminal_status (0132 items 4 and 5), and the report needs which fields a trades row carries. Today the trades frame and its decoder exist only inside the resync (crates/venues/fbc-venue-qfex/src/exec/resync.rs, src/exec/private.rs), whose reader does not read the side and expects no client_order_id or timestamp; nothing reads GET /user/historic-orders.

Design (crates/venues/fbc-venue-qfex/src/account_reads.rs):
- Trades: TradesAsk { start_ts, limit, offset } and user_trades(cfg, ask), built only under the probe guard and charged as the resync charges a trades page. decode_trades_page(reader, frame) reads a user_trades_response's rows, an array of objects, into TradeRow, each of trade_id, order_id, client_order_id, side, aggressor_side, timestamp and fee an Option, and records the set of member names each row carries (names only). A row missing a field is read, not refused; only a frame that is not a user_trades_response holding an array of objects is refused. The resync's reader is unchanged.
- Historic orders: HistoricAsk { limit, offset } and historic_orders(cfg, reader, ctx, ask) build GET /user/historic-orders, signed by ReadAuth::rest_headers (src/auth.rs, pub(crate), called inside the crate as the positions read does), naming the requested account only for a subaccount. decode_historic reads terminal_status and client_order_id.
- No word the credential placement check looks for appears in account_reads.rs; no file under src/auth* or src/sign* changes.
- Hand-built answers go in fixtures/qfex/private/, whose SYNTHETIC file cites each shape from QFEX's trade AsyncAPI and REST reference.
- From FBC-9sk2's comment (PR #263's review), which asks it of the next change to these lines, and this is the next slice that changes fbc-venue-qfex: AGENTS.md's fbc-venue-qfex Layout entry names both modes, preprod_probe and production_probe, for tests/liveness.rs, and that test's module doc's line over 100 columns is rewrapped.

Out of scope: the probe's use of these reads (FBC-23ch, FBC-77r8).

Independent of the other slices; FBC-23ch and FBC-77r8 use these reads.

Decisions: 0009, 0132, 0144, 0146

**Done when:** crates/venues/fbc-venue-qfex/tests/account_reads.rs proves:
- a trades page is built only under the guard and charged as the resync's (a_trades_page_is_built_only_under_the_guard);
- its rows are read with each field's presence (a_trades_page_is_asked_and_its_rows_read_with_each_fields_presence), a row missing a field is read, not refused (a_row_missing_a_field_is_read_not_refused), and a frame that is not an array of objects is refused;
- historic orders are built only under the guard (historic_orders_are_built_only_under_the_guard), signed with ReadAuth's headers, each redacted, and decoded exactly, terminal_status included (historic_orders_are_signed_and_decoded_exactly);
- a subaccount read names the requested account (a_subaccount_read_names_the_requested_account).
crates/venues/fbc-venue-qfex/tests/probe_resync.rs passes unchanged; no file under src/auth* or src/sign* changes; fixtures/qfex/private/SYNTHETIC cites each new shape; the credential placement check passes.
AGENTS.md's Layout names both modes for tests/liveness.rs, and its module doc has no line over 100 columns.
scripts/check.sh passes.

#### FBC-rpjn QFEX probe report writer moved from capture.rs into its own report.rs module, with no change in behaviour — 2026-11-16 · a4b3430c

Intent: the place stages add many report sections (FBC-23ch, FBC-77r8, FBC-su9i, FBC-ou9g, FBC-4plj). The report writer in crates/fbc-examples/examples/qfex_preprod_probe/capture.rs moves first, unchanged, into a new probe module report.rs, so that later slices stay reviewable.

Scope: a pure move. No output byte changes; the evidence's "ticket" stays "FBC-l931" for stage one (the place stages write "FBC-9sk2" from FBC-23ch). If the move adds no test, the commit body says so with a line "No new test: &lt;reason&gt;" (the existing report tests hold it).

Independent of the other slices; FBC-23ch builds on it.

Decisions: 0132

**Done when:** crates/fbc-examples/examples/qfex_preprod_probe/report.rs holds the report writer, and capture.rs no longer does.
The existing report tests in crates/fbc-examples/tests/qfex_preprod_probe.rs pass unchanged, byte for byte.
scripts/check.sh passes.

#### FBC-t45e QFEX probe capture scrub for place frames: id members blanked, decimal strings zeroed, symbol placeheld, fee kept as its sign; arm window fixed — 2026-11-16 · 000cea0e

Intent: 0148 item 10 scrubs the place stages' captures as FBC-291a's were, except that each fee keeps its sign. Stage one's scrub (crates/fbc-examples/examples/qfex_preprod_probe/capture.rs) sees only arm and resync frames. An ack or err echo's values are already redaction spans (crates/venues/fbc-venue-qfex/src/exec/echo.rs), but order_response, fill_response, position_response and page rows carry ids, the symbol and numbers in clear, and some amounts are strings. Separately, the arm window closes on any RpcTimeout, which a place's deadline would trip.

Design (capture.rs):
- A top-level ack or err echo stays as kept.
- Every other frame: every JSON number is zeroed; every decimal-shaped string (optional sign, digits, optional fraction or exponent) becomes "0"; a member named fee becomes -1, 0 or 1 by its sign, whether a number or a string (0151 item 7); every member named id or ending in _id (order_id, trade_id, client_order_id, user_id, a position's id) is blanked to 2s at its length, at any depth; every symbol becomes one fixed placeholder.
- The arm window closes only on the arm's own RpcTimeout { rpc }.

Independent of the other slices; FBC-23ch builds on it.

Decisions: 0009, 0132, 0143, 0148

**Done when:** Tests in crates/fbc-examples/tests/qfex_preprod_probe.rs prove:
- a fill_response holding user_id and a position id has both blanked, whether or not src/auth's inbound spans already cover them;
- a price given as a string is zeroed, and a fee given as a string or a number is kept as -1, 0 or 1 by its sign;
- every id or *_id member at any depth is blanked at its length, and every symbol becomes the placeholder;
- a place's deadline does not close the arm window (a_place_deadline_does_not_close_the_arm_window);
- a scrubbed slice of hand-built place frames passes scripts/privacy-check.sh.
Stage one's captures are unchanged, and the existing tests in qfex_preprod_probe.rs pass unchanged.
scripts/check.sh passes.

#### FBC-c6kw QFEX probe --place-stages preflight, production and loopback only: flags and fences, same-run discovery, the MDS touch and caps, placing nothing — 2026-11-16 · 87fda797

Intent: the first slice of the place stages (FBC-9sk2) in qfex_preprod_probe: everything before an account connects for a place stage. The run ends after the preflight with outcome not ok, its line saying the place stages after the preflight are not built yet, so nothing authenticated connects for a place stage.

Where it lives: the probe is crates/fbc-examples/examples/qfex_preprod_probe/. Its place-stage tests are crates/fbc-examples/tests/qfex_preprod_probe/place_stages.rs, and its QFEX model is crates/fbc-examples/tests/qfex_preprod_probe/model.rs, which the conformance stub serves through FBC-0lng's serving script; this slice creates both files. crates/fbc-examples/tests/qfex_preprod_probe.rs declares each by an explicit path, as it already declares the probe's modules (#[path = "qfex_preprod_probe/place_stages.rs"] mod place_stages; and the same for model), since a bare mod in that crate root would resolve to tests/place_stages.rs, which Cargo would also build as a test target of its own. So the proof sits in the file 0148's Consequences name (0151 item 12), and Cargo builds neither file as a target of its own. No agent runs anything against QFEX: every proof is a stub test on loopback origins under production_probe, as the existing production tests in qfex_preprod_probe.rs are.

Loopback-only gate: from FBC-c6kw until FBC-4plj lands, --place-stages is refused, naming the reason, unless every origin the run uses (trade, REST and MDS) is loopback, so main can never place on QFEX while a stop that 0132 item 7 or 0148 item 8 requires is missing. This slice keeps the loopback-only gate; FBC-4plj lifts it once every stop has landed.

Flags (probe_args.rs), each refused before anything connects, naming the flag and never echoing its value:
- --place-stages: runs the drop test, stage two and stage three on each named account in turn. Refused with --arm; refused without --production, naming the reason (0151 item 1); allowed with --hold-secs, the hold running first and alone. A --place-stages run needs no --arm: the rule that --arm or --hold-secs is required becomes --arm, --hold-secs or --place-stages.
- --symbol: required; shape-checked only (non-empty, ASCII graphic, at most 32 bytes); never written to a fixture, the report or the evidence.
- --side buy|sell: required, no default. X, Y, the crossing post-only, the taker IOC and stage three take it; the flatten takes the other side.
- --sole-trader: required (0148 item 7).
- --resting-cap-usd and --inventory-cap-usd: required, positive (testnet::positive), no default (0113 items 1 to 3).
- --away-bps: required integer, 20 to 10000 (0148 item 7; 0113 item 4).
- --flatten-cap-bps: required integer, at least 1 and below --away-bps. --flatten-attempts: required, 1 to 3.
- --namespace: required, the client-id namespace.
- --lease-dir: optional absolute path, default testnet::lease_dir_named(HOME, "qfex_probe_production"); refused when it is the testnet samples' default lease directory (testnet::default_lease_dir). No QFEX pre-production lease directory exists, since no pre-production place path is built; the directory's environment tag is written and checked from FBC-23ch (0151 item 1).
- --agree-wait-ms: required, 1 to 60000. --read-interval-ms: required, 1000 to 60000. The pair is refused, naming both flags, when one read plus one read per --read-interval-ms within --agree-wait-ms comes to more than 10 (0151 item 4).
- --touch-max-age-ms: required, 1 to 60000, kept apart from the MDS connection's liveness.
- --registry-span, --ledger-max-age and --ledger-max-entries: required with --place-stages as with --arm, each missing one refused naming it; --registry-span at most 3600 s with --place-stages (0148 item 7). ledger_bounds keeps its parse-time checks, but with --place-stages the span floor covers the drop test's two sessions, each --connect-wait-ms plus QFEX's 60 s authentication deadline (AUTH_DEADLINE) plus the larger of --rpc-timeout-ms and RESYNC_TIMEOUT plus --agree-wait-ms, and the reads of every named account between them, each within --read-wait-ms. Bounds are checked against the place-stage lists (FBC-oxjs's PlaceBounds) after discovery, not against stage_one() (0151 item 3).
- The CAPS line is printed at program start, before any request, the hold's reads included. It gives the environment and both cap values on stdout (0148 item 7; 0113 item 2). No cap value, distance, flatten cap or attempt count is written to the report, the evidence or a slice (0151 item 10). A run with --hold-secs holds before the preflight, so the MDS touch is not open during the hold (0146).

Preflight (a new probe module, market.rs):
- discover_spec(run, cfg, symbol) calls the adapter's discovery (Qfex::discover, crates/venues/fbc-venue-qfex/src/lib.rs) on the guarded configuration with KEY_REST_TIMEOUT set from --read-wait-ms, sends each HTTP effect through the connector within its timeout, charged to the shared limiter, decodes it, resolves an InstrumentSpec and inserts it into the SpecTable (crates/fbc-examples/examples/md_watch/hibachi.rs is the template). It refuses a symbol that is not listed, not Trading, or whose order_shapes do not list both post-only GTC and limit IOC (0148 item 4), and returns the specs, the instrument, min_size and the tick.
- The touch: an MdVenue on the guarded configuration's MDS origin with the discovered SpecTable, subscribed to bbo on its own RateLimiter, with no silence alarm tied to the touch's age. touch_now() refuses a touch older than --touch-max-age-ms, a crossed one, and one from before the MDS connection's current epoch.
- Pricing, pure and unit-tested: the rest price --away-bps behind the touch on --side; the crossing post-only and the taker IOC at the far touch; a flatten IOC at most --flatten-cap-bps through the touch it crosses (the bid for a sell); each snapped to the grid on the safe side with InstrumentSpec::quantize.
- Caps: testnet::cap_lots(usd, testnet::inventory_price(px, bid, ask), step); each cap is refused below three times min_size at the touch (stage three's three resting orders), before any account connects.
- The count bound is checked against each place registry's ceiling after the /refdata read and before any account connects (0151 item 3).
- place_config(account) is base_config plus qfex.exec.production_places=probe_place_stages, set on place-stage sessions only and never on base_config (0148 item 4).

The model, first part (model.rs): QfexModel behind Arc<Mutex<..>>, served through FBC-0lng's serving script, answering /refdata, /user/positions per requested account with a lag knob, /user/subaccounts with 403, /user/historic-orders and never-arming read sockets, with MDS on a StubServer of its own at its own loopback origin. place_stages.rs gets its own assert_no_listing, admitting only positions, refdata and historic-orders requests.

This slice updates AGENTS.md's Layout, the probe's --help, usage() and its PROBE line for what it lands.

Builds on FBC-0lng and FBC-oxjs.

Decisions: 0113, 0132, 0143, 0144, 0146, 0148

**Done when:** place_stages.rs proves:
- every new flag is refused naming it and never echoing its value (place_stage_flags_are_refused_naming_the_flag, table-driven), including --place-stages without --production (place_stages_without_production_are_refused_naming_the_reason), --read-interval-ms with --agree-wait-ms allowing more than 10 reads, the testnet samples' default lease directory (a_testnet_lease_directory_is_refused_for_place_stages), and a span over an hour (a_span_over_an_hour_is_refused_with_place_stages);
- a --place-stages run needs no --arm (a_place_stage_run_needs_no_arm), each of --registry-span, --ledger-max-age and --ledger-max-entries missing with --place-stages is refused naming it (each_ledger_flag_is_required_with_place_stages), and a span below the drop test's floor is refused (the_place_stage_span_floor_counts_both_drop_sessions_and_the_reads_between_them);
- the CAPS line is printed before the first request and before the hold (caps_are_printed_before_the_first_request_and_before_the_hold), both cap values reach stdout and neither reaches the report or the evidence (the_cap_values_reach_stdout_alone), and a run with --hold-secs holds before the preflight with nothing else open (a_hold_runs_before_the_preflight_with_nothing_else_open);
- the spec comes from this run's /refdata (the_spec_comes_from_this_runs_refdata), and an unlisted, halted or one-shape symbol is refused before any account connects (a_halted_unlisted_or_one_shape_symbol_is_refused_before_any_account_connects);
- discovery and the touch take the guarded origins (preflight_discovery_and_touch_take_the_guarded_origins), and a stale or crossed touch is refused (a_stale_or_crossed_touch_is_refused);
- the pricing unit tests hold, the flatten cap measured from the touch the IOC crosses;
- caps below three minimum sizes refuse the run before any account connects (caps_below_three_minimum_sizes_refuse_the_run_before_any_account_connects), and fbc-oms admits three resting minimum-size orders at caps of exactly three minimum sizes (caps_of_three_minimum_sizes_admit_three_resting_orders);
- a count bound at a ceiling is refused before any account connects (a_count_bound_at_the_ceiling_is_refused_before_any_account_connects);
- the key is set only on place-stage sessions (the_key_is_set_only_on_place_stage_sessions), and a stage-one production run sets none (a_stage_one_production_run_sets_no_key);
- no GET /user/subaccounts is sent;
- --place-stages is refused on every origin that is not loopback (place_stages_refuse_a_non_loopback_origin_until_built passes).
The existing tests in crates/fbc-examples/tests/qfex_preprod_probe.rs pass.
AGENTS.md's Layout, --help, usage() and the PROBE line name what this slice lands.
scripts/check.sh passes.

#### FBC-23ch QFEX probe places X in drop session one on loopback only, stopping on every condition that applies to X, with leases, the Tee sink, read comparisons, Ctrl-C and a stop marker — 2026-11-17 · e4d84a03

Intent: the first session that places: drop session one of 0132 item 4's drop test on each named account, with every stop that applies to X landing with it. The run ends after session one's reads with outcome not ok, its line naming FBC-77r8 as the ticket that builds session two. It relies on 0151 items 2, 4, 6, 9, 11 and 13 and on FBC-be57, FBC-t45e, FBC-rpjn and FBC-c6kw.

Where it lives: the probe is crates/fbc-examples/examples/qfex_preprod_probe/. Its place-stage tests are crates/fbc-examples/tests/qfex_preprod_probe/place_stages.rs, and its QFEX model is crates/fbc-examples/tests/qfex_preprod_probe/model.rs, which the conformance stub serves through FBC-0lng's serving script; both were created in FBC-c6kw. crates/fbc-examples/tests/qfex_preprod_probe.rs declares each by an explicit path, as it already declares the probe's modules (#[path = "qfex_preprod_probe/place_stages.rs"] mod place_stages; and the same for model), since a bare mod in that crate root would resolve to tests/place_stages.rs, which Cargo would also build as a test target of its own. So the proof sits in the file 0148's Consequences name (0151 item 12), and Cargo builds neither file as a target of its own. No agent runs anything against QFEX: every proof is a stub test on loopback origins under production_probe, as the existing production tests in qfex_preprod_probe.rs are.

Loopback-only gate: from FBC-c6kw until FBC-4plj lands, --place-stages is refused, naming the reason, unless every origin the run uses (trade, REST and MDS) is loopback, so main can never place on QFEX while a stop that 0132 item 7 or 0148 item 8 requires is missing. This slice keeps the loopback-only gate; FBC-4plj lifts it once every stop has landed.

Leases and mint (a new probe module, places.rs), as crates/fbc-examples/examples/paradex_testnet_acceptance/accept.rs opens and mints: one NamespaceLease held for the run in the lease directory; one CidMint per run, across accounts; the high-water mark from HighWater::at(dir, ns), written off-thread before an order goes out; a MarketLease for Start and Flatten; no account lease (NonceScope::None). The lease directory holds an environment file, written on first use, holding production; a directory whose tag names another environment is refused (0151 item 1).

Session configuration: place_config (FBC-c6kw) with the discovered SpecTable, the run's --namespace (not the constant NS), one RpcIds shared by the run, the run's next session number, an AccountWideCodAuthority per session whose account matches qfex.account_key (0121, 0122), and stage one's pacing: one connection attempt, and a connection's end ends the session (0148 item 7). Each registry's CancelOnlyTrip goes to the journal (trip_on) before any market arms (0139).

Handler: PlaceHandler wraps LinkHandler (crates/fbc-examples/src/link.rs) as accept.rs's Tap does, noting the instants the driver waits on and the connection's close. FBC-oxjs's fill_refusals() feeds the Untimed and BeyondHorizon stop. Every place and cancel is an fbc-oms Authorization submitted through Link::submit to an unchanged ExecSession.

Drop session one: read every named account clean, build the drop registry, trip_on, seed flat (0148 item 3). Session: wait for authentication, an Accepted arm and Resynced; Start under the market lease; place X (post-only GTC, min_size, --away-bps behind the touch); wait for X's ACK or its deadline; close gracefully, as accept.rs does; session_ended; compare; read X and the trades since X's send (FBC-be57). Until an ACK echoes our client id, a session places at most one post-only GTC far from the touch (0132 item 7). The run then ends: the after-session read of every named account, and X still resting is reported for the owner's hand cancel (0132 item 7), with the marker written, until FBC-77r8 builds session two.

Allowance: each registry's list as remaining counts by kind, and one flatten budget per account. A place whose kind has none left is not built, and the run stops "beyond the registry's list".

Tee (a new probe module, tee.rs): Tee&lt;S: JournalSink&gt; wraps the run's queue sink and delegates every method, open_gap included, so 0139's trip still works. Before delegating, it blanks each record's redaction spans (as refusals::kept does) and parses only the blanked text; it never formats a frame into an error or a line and keeps no frame. It keeps:
- from an outbound add_order, its client_order_id text, in memory, and whether the frame carried take_profit, stop_loss or reduce_only (FBC-blcw);
- from an inbound order_response, the status text and whether client_order_id is absent, empty, or exactly one we sent (the raw bytes between the quotes; an escape never matches);
- from a fill_response, the same check, its order, whether trade_id is present, and the fee's sign;
- from an err or ack echo of an add_order, whether the client-id span's raw bytes are exact, differ or are absent, for the report only (an echo never opens FBC-su9i's exact-echo gate).
An order_response naming one of our orders with an absent client id stops NotOurCid; one naming no order of ours stops StrayOrder (0151 item 13); an err with code RateLimited or an order_response with status RATE_LIMITED is a provider refusal and a stop. No Secrets passes through the Tee, and src/auth_qfex.rs is unchanged. The after-run refusal counts still come from the journal (refusals.rs).

Comparisons (a new probe module, compare.rs; 0109, 0132 item 7): after each place, cancel and fill, one never-arming socket per comparison reads get_user_orders from offset 0 until a short page, plus REST positions, at --read-interval-ms, at most 10 reads, within --agree-wait-ms, every frame charged to the shared provider-user limiter first (a local refusal skips that read and is not waited for; 0135 item 1). Agreement: every listed order is ours and open or in flight, every open order of ours is listed, and the REST position equals the registry's; the time to the first agreeing read is recorded. At the end of the wait, a listed order not ours or ended in the streams, or a position that still differs, is a stop (ReadDisagrees; 0148 item 8); a read still missing one of our orders is recorded as lag. Reads decode under --namespace. check_accounts_allowing(Option<&AllowedOrder>) generalizes check_accounts and AccountRead::refusal; this slice passes None (FBC-77r8 admits X).

Stops (enum Stop in places.rs; 0132 item 7, 0148 item 8): NotOurCid, StrayOrder, ReplayRefused, ResyncDesync, ResyncUnsettled, NotFlat, LeftResting, RateRefused { on: Session | ReadSocket | Pager | Rest } (a RateLimited on a read socket, REST 429 or 418, or any rise in the limiter's rejected.user count), ReadDisagrees, Interrupted, SpanBound, ConnectionEnded (an unplanned end: a server close, the codec's end(), a transport error), UnexpectedFill (a fill of X), and NoEcho (not a fault; used from FBC-su9i). Each is reported by name, with no id and no amount. In a drop session (0151 item 2; 0132 item 7: the drop test's sessions send no Stop cancels), only Ctrl-C or a fill of ours cancels: Kill, cancel_everything by venue id, wait for ends up to --rpc-timeout-ms, disarm, as accept.rs does. Every other stop sends no cancel and ends the session by a graceful close. When the Ctrl-C or fill cancels are held by a RATE_LIMITED hold or refused locally, the session ends by a graceful close, since no drop test has passed yet (0151 item 11; FBC-su9i adds the drop after a passed test). After any stop: the after-session read of every named account, an order of ours still resting reported for the owner's hand cancel, the report and the marker; no further session. A fill of X stops the run not flat; FBC-ou9g adds the flatten (0151 item 9).

Ctrl-C: main.rs wires interrupt::wire for --place-stages runs with a consumer that never calls exit(130). A press during reads, the preflight, a session or a Stop's cancels (a second press included) is Stop::Interrupted. The hold's handling is unchanged.

Stop marker (0151 item 6): on any stop but NoEcho the run writes &lt;lease-dir&gt;/stopped with the stop's name and the run's start time. A later --place-stages run checks the named and the default production lease directory, refuses to start without --reconciled &lt;hand-cancel|hand-close|both|none&gt;, and refuses --reconciled when no marker exists; with it, the run reads every account first, clears the marker only if those reads are clean, and reports the declaration as unchecked (0148 item 9). Stage one and the hold ignore the marker.

Report, evidence and slice: evidence "ticket" is "FBC-9sk2" for place-stage runs. report.rs gains drop session one's items (what answers the arm, whether a graceful close cancels, any stop by name); refusals.rs, pages.rs and ledger.rs's writers extend to many sessions per account (refusals per session and per read socket, ledger bounds with horizon and replays). stage::write_slice writes drop-production/ with a probe-written README, scrubbed by FBC-t45e. No synthetic credential, id, amount, symbol or namespace value reaches the report, the evidence or the slice, and stdout shows no such value but the two cap values on its CAPS line.

Also: pages.rs's assumption of an empty spec table is fixed (sessions now hold the traded spec, so place and cancel frames no longer reach pages.sent); usage()'s "sends no command but each session's arm" sentence and its assertion in qfex_preprod_probe.rs are rewritten.

The model gains trade sockets: each connection's account learned from its auth frame, the arm, add_order, cancel and order_response, cancel-on-disconnect on a graceful close, and the knobs ack_delay (past the rpc deadline included), rate_limit (place, read socket, REST: a RateLimited err, RATE_LIMITED, HTTP 429), stray_order, stray_fill, maker_fill, server_close (through FBC-0lng's Pusher::close), rest_lag and rest_fails.

This slice updates AGENTS.md's Layout, the probe's --help, usage() and its PROBE line for what it lands.

Builds on FBC-be57, FBC-t45e, FBC-rpjn, FBC-c6kw and FBC-fqv5.

Decisions: 0006, 0009, 0012, 0109, 0121, 0122, 0132, 0135, 0139, 0144, 0148

**Done when:** place_stages.rs proves:
- drop session one's steps and reads in order on the model's log (drop_session_one_steps_and_reads_run_in_order); X at min_size as an Authorization (every_place_is_the_minimum_size, every_place_and_cancel_is_an_authorization); ids minted under one lease with the mark surviving a second run (ids_are_minted_under_one_lease_and_the_mark_survives_a_second_run); a held namespace lease refusing a second run (a_held_namespace_lease_refuses_a_second_run); a lease directory tagged for another environment refused (a_lease_directory_tagged_for_another_environment_is_refused); Start holding the market lease (start_holds_the_market_lease); each session's AccountWideCodAuthority naming its own account (each_session_arms_under_an_authority_for_its_own_account); the registry's trip reaching the journal before any market arms (a_registrys_trip_reaches_the_journal_before_any_market_arms); the seed following clean reads of every named account (the_seed_follows_clean_reads_of_every_named_account); no two sessions ever open (no_two_sessions_are_ever_open); no reconnect (a_place_stage_session_never_reconnects); at most one place before the echo (before_the_echo_each_session_places_at_most_one_order); no place beyond a registry's list, the Allowance refusing a place whose kind has none left and the run stopping (the_probe_authorizes_no_place_beyond_a_registrys_list); the Allowance holding the account's flatten IOCs across its four registries to --flatten-attempts in total, a flatten IOC past that budget refused in whichever registry asks for it, before FBC-ou9g places any (the_allowance_holds_an_accounts_flatten_iocs_to_one_budget_across_its_registries);
- a graceful close that cancels X is recorded (a_graceful_close_that_cancels_x_is_recorded), and X still resting when the run ends after session one is reported for the owner's hand cancel and marked (x_resting_after_session_one_is_reported_for_a_hand_cancel_and_marked);
- each stop, with its after-session read, report and marker: stop_on_an_order_event_without_our_client_id, stop_on_a_fill_without_our_client_id, stop_on_a_stray_order_response, stop_on_an_untimed_replayed_fill, stop_on_a_beyond_horizon_replayed_fill, stop_on_a_resync_desync, stop_on_a_resync_unsettled, stop_on_positions_not_flat_at_session_end, a_rate_limited_place_is_reported_as_one_refusal_and_stops_the_run (a stub answering one place with a RateLimited err reports one refusal; 0135 item 2), a_rate_limited_read_socket_stops_the_run, a_rest_429_stops_the_run, stop_on_a_read_listing_an_order_the_streams_never_showed, stop_on_a_read_showing_a_position_the_streams_did_not, ctrl_c_during_the_preflight_stops_with_a_report, a_second_ctrl_c_during_the_stops_cancels_is_recorded, a_server_close_mid_session_stops_the_run_with_its_reads_and_report, the_span_bound_in_the_drop_test_cancels_nothing_and_fails_it, ctrl_c_in_a_drop_session_cancels_by_venue_id_and_fails_it, a_maker_fill_of_x_in_drop_session_one_stops_with_cancels_not_flat;
- a stop in a drop session other than Ctrl-C or a fill sends no cancel, ends by a graceful close and reports X resting (a_stop_in_a_drop_session_sends_no_cancel_and_reports_x_resting), and Ctrl-C cancels held by a RateLimited err end the session by a graceful close (held_stop_cancels_end_by_a_graceful_close_before_a_passed_drop_test);
- every read and page is charged to the shared limiter (every_read_and_page_is_charged_to_the_shared_limiter), reads keep the interval (reads_keep_the_read_interval), and comparisons time the first agreeing read and read no more than their cap (each_step_is_compared_and_the_first_agreeing_read_is_timed, a_comparison_reads_no_more_than_its_cap);
- the marker: a_stopped_run_leaves_a_marker_the_next_place_stage_run_refuses_without_reconciled, a_stopped_run_needs_the_reconciled_flag_and_clean_reads_to_clear_its_marker and reconciled_is_refused_when_no_marker_exists;
- a resync page listing X is paired and counted right (a_resync_page_listing_x_is_paired_and_counted);
- the drop-production/ slice, the report and the evidence pass scripts/privacy-check.sh; no synthetic credential, id, amount, symbol or namespace value reaches the report, the evidence or the slice, and none but the two cap values on the CAPS line reaches stdout (no_synthetic_value_reaches_an_output_but_the_journal);
- --place-stages is refused on every origin that is not loopback (place_stages_refuse_a_non_loopback_origin_until_built passes).
The usage test in qfex_preprod_probe.rs asserts the rewritten sentence, and the existing tests pass.
AGENTS.md's Layout, --help, usage() and the PROBE line name what this slice lands.
scripts/check.sh passes.

#### FBC-77r8 QFEX probe completes each named account's drop test on loopback only: drop session two, the read admitting X alone, the abrupt drop and a per-account verdict — 2026-11-17 · e8aa3d95

Intent: complete 0132 item 4's drop test on each named account in turn, with its verdict judged per account in the run (0148 item 2). The run ends after every account's drop test, its line naming FBC-su9i as the ticket that builds stage two. It relies on 0151 items 2, 9 and 13.

Where it lives: the probe is crates/fbc-examples/examples/qfex_preprod_probe/. Its place-stage tests are crates/fbc-examples/tests/qfex_preprod_probe/place_stages.rs, and its QFEX model is crates/fbc-examples/tests/qfex_preprod_probe/model.rs, which the conformance stub serves through FBC-0lng's serving script; both were created in FBC-c6kw. crates/fbc-examples/tests/qfex_preprod_probe.rs declares each by an explicit path, as it already declares the probe's modules (#[path = "qfex_preprod_probe/place_stages.rs"] mod place_stages; and the same for model), since a bare mod in that crate root would resolve to tests/place_stages.rs, which Cargo would also build as a test target of its own. So the proof sits in the file 0148's Consequences name (0151 item 12), and Cargo builds neither file as a target of its own. No agent runs anything against QFEX: every proof is a stub test on loopback origins under production_probe, as the existing production tests in qfex_preprod_probe.rs are.

Loopback-only gate: from FBC-c6kw until FBC-4plj lands, --place-stages is refused, naming the reason, unless every origin the run uses (trade, REST and MDS) is loopback, so main can never place on QFEX while a stop that 0132 item 7 or 0148 item 8 requires is missing. This slice keeps the loopback-only gate; FBC-4plj lifts it once every stop has landed.

Design (places.rs):
- Before session two, every named account is read with check_accounts_allowing(Some(X)): only X's client_order_id text may be open, with open_orders 1 on its symbol (0132 item 7, 0144 item 4); any other open order stops the run.
- Session two on the same Link and registry, with no seed (0148 item 3): arm, recording any CANCELLED of X in the arm window, reported or not; place Y (post-only GTC, min_size, --away-bps behind the touch) once the arm is accepted; wait for Y's ACK; a never-arming read before the drop, beside the session's run(); drop abruptly by dropping the run future; session_ended. An abrupt drop may journal no Closed control, so the capture treats the session's end as its close.
- Post-drop reads at --read-interval-ms until X and Y are absent or --agree-wait-ms ends; then get_user_trades since X's send and GET /user/historic-orders (FBC-be57). The DropVerdict passes when both are absent, no trade row names either, and historic-orders shows both terminal (0151 item 13). X already absent before the drop leaves the reach over X not measured. An arm-time cancel of X not reported is recorded and stops the run after the drop.
- From the first arm to the final read: no cancel of X or Y, no reconnect, no later arm (0132 item 4). Ctrl-C or a fill while a session is open cancels by venue id and fails the test; every other stop sends no cancel and ends the session by a graceful close; the span bound cancels nothing and fails the test (0151 item 2). A fill of X or Y during session two stops with cancels (FBC-ou9g adds the flatten; until then a stop not flat). A fill of Y seen after the drop stops the run not flat, and the position is the owner's (0151 item 9).
- Ctrl-C between the two sessions reads every account, reports X as resting for the owner's hand cancel (0132 item 7), and writes the marker.
- Verdicts are per account, in memory only, never carried to another run. A failed drop test places nothing more on that account.
- Report: per account, whether enabling cancels open orders and whether it is reported, the drop test's verdict, whether a graceful close cancels, whether the other named accounts stayed clean, historic-orders' terminal_status, and the fields a trades row carries.
- The model gains cancel-on-disconnect on a drop, and the knobs arm_cancels_open (no, reported, silent) and cod (on close, on drop, reach).

This slice updates AGENTS.md's Layout, the probe's --help, usage() and its PROBE line for what it lands.

Builds on FBC-23ch.

Decisions: 0132, 0144, 0148

**Done when:** place_stages.rs proves:
- the read before session two admits X alone (the_read_before_session_two_admits_x_alone), and any other open order stops the run (any_other_open_order_before_session_two_stops_the_run);
- the whole drop test's order on the model's log, with no cancel and no reconnect between the first arm and the final read (the_drop_tests_steps_run_in_order_with_no_cancel_or_reconnect), and the two sessions sharing one registry, seeded once (the_drop_tests_sessions_share_one_registry_and_seed_once);
- each verdict: the drop cancels X and Y and the test passes (the_drop_cancels_x_and_y_and_the_test_passes); a graceful close that cancelled X is recorded and Y is still judged (a_graceful_close_that_cancelled_x_is_recorded_and_y_still_judged); the arm cancelling X, reported, is recorded (the_arm_cancelling_x_reported_is_recorded); an arm cancelling X silently is recorded and stops the run after the drop (an_arm_that_cancels_x_silently_is_recorded_and_stops_after_the_drop); X absent before the drop leaves the reach over X not measured (x_absent_before_the_drop_leaves_the_reach_over_x_not_measured); Y still open after the wait fails (y_still_open_after_the_wait_fails_the_drop_test); a trade row naming Y fails (a_trade_row_naming_y_fails_the_drop_test); historic-orders not showing Y terminal fails (historic_orders_not_terminal_fails_the_drop_test);
- an abrupt drop that journals no Closed control ends the capture at the session's end (an_abrupt_drop_with_no_closed_control_ends_the_capture_at_the_sessions_end);
- a fill of X during session two stops with cancels, not flat (a_fill_of_x_in_drop_session_two_stops_with_cancels_not_flat); a fill of Y seen after the drop stops not flat (a_fill_of_y_seen_after_the_drop_stops_not_flat);
- Ctrl-C between the sessions reports X resting and stops (ctrl_c_between_the_drop_sessions_reports_x_resting_and_stops), and the span bound in session two cancels nothing and fails the test (the_span_bound_in_drop_session_two_cancels_nothing_and_fails_it);
- a failed drop test places nothing more on that account (a_failed_drop_test_places_nothing_more_on_that_account), and a passed verdict is not carried into a second run (a_passed_verdict_is_not_carried_into_a_second_run);
- the report's drop items for both accounts, and the drop-production/ slice, report and evidence pass scripts/privacy-check.sh;
- --place-stages is refused on every origin that is not loopback (place_stages_refuse_a_non_loopback_origin_until_built passes).
AGENTS.md's Layout, --help, usage() and the PROBE line name what this slice lands.
scripts/check.sh passes.

#### FBC-su9i QFEX probe places stage two's crossing post-only on loopback only, only behind the per-run exact-echo gate and with no other order of ours on any named account — 2026-11-17 · 5fdbb40f

Intent: stage two's first crossing order (0132 item 7; 0148 items 2 and 6): one minimum-size post-only through the touch, to capture how QFEX refuses it, placed only after this account's drop test passed and an ACK in this run echoed one of our client ids byte for byte. The run ends after the crossing post-only, its line naming FBC-ou9g as the ticket that builds the taker IOC. It relies on 0151 items 5 and 11.

Where it lives: the probe is crates/fbc-examples/examples/qfex_preprod_probe/. Its place-stage tests are crates/fbc-examples/tests/qfex_preprod_probe/place_stages.rs, and its QFEX model is crates/fbc-examples/tests/qfex_preprod_probe/model.rs, which the conformance stub serves through FBC-0lng's serving script; both were created in FBC-c6kw. crates/fbc-examples/tests/qfex_preprod_probe.rs declares each by an explicit path, as it already declares the probe's modules (#[path = "qfex_preprod_probe/place_stages.rs"] mod place_stages; and the same for model), since a bare mod in that crate root would resolve to tests/place_stages.rs, which Cargo would also build as a test target of its own. So the proof sits in the file 0148's Consequences name (0151 item 12), and Cargo builds neither file as a target of its own. No agent runs anything against QFEX: every proof is a stub test on loopback origins under production_probe, as the existing production tests in qfex_preprod_probe.rs are.

Loopback-only gate: from FBC-c6kw until FBC-4plj lands, --place-stages is refused, naming the reason, unless every origin the run uses (trade, REST and MDS) is loopback, so main can never place on QFEX while a stop that 0132 item 7 or 0148 item 8 requires is missing. This slice keeps the loopback-only gate; FBC-4plj lifts it once every stop has landed.

Design (places.rs):
- Exact-echo gate: it opens when the Tee saw an order_response with status ACK whose raw client_order_id bytes equal an id this run sent. CidMatch cannot judge this, since decode_cid accepts either case (crates/fbc-core/src/cid.rs). The exact-echo gate is per run, in memory, never carried to another run. Upper-cased and escaped client ids keep the exact-echo gate shut; an ack or err echo's exactness is recorded but never opens it. With the exact-echo gate shut, every account still runs its own drop test, and the run then ends Stop::NoEcho, which is not a fault. An ACK whose client id is absent, null or empty names no order of ours, so it is a stray order_response, Stop::StrayOrder, marked (0151 item 13): the run stops in drop session one before the gate is judged.
- Crossing post-only, on the cross registry, only with this account's verdict passed and the exact-echo gate open: read every account clean, build the registry, trip_on, seed flat; session: arm, resync, Start; no_other_order(); place the post-only GTC at the far touch, min_size; wait until it ends or its deadline; compare; Stop. A refusal by CANCELLED, by an unmapped status or by an err echo is recorded. A fill is Stop::UnexpectedFill (FBC-ou9g adds its flatten). An Unknown outcome (a place ends Unknown at its deadline unless an echoed ACK already routed it by client id) is recorded and reported, never resent (the probe runs no Unknown ladder; 0005), stays counted resting, and blocks the taker IOC.
- no_other_order(): every registry of every named account built in the run holds no order on the market open or Unknown (Registry::resting_on, both sides zero), each named account's never-arming read shows none of our orders, and X and Y count as ended only as 0151 item 5 rules (proposed: once the post-drop reads showed them absent, named by no trade row and terminal in historic-orders). This keeps any order of ours from meeting another of ours on any account (0148 item 6: QFEX's client agreement bars wash trading through one or more accounts).
- Session Stop for non-drop sessions (0132 item 7; 0148 item 8): cancel every order of ours by venue id as Authorizations, then Stop; at the span bound the cancels begin one --rpc-timeout-ms early; an order still resting after a session stops the probe. When the Stop's cancels are held by a RATE_LIMITED hold or refused locally, the session ends by an abrupt drop if this account's drop test passed in this run, else by a graceful close; either way the after-session read follows and the run stops (0151 item 11). Ctrl-C in such a session takes this path (0148 item 8).
- Report: the characters the run's client ids exercised, the rest named as not measured; whether QFEX accepted add_order as encoded, without take_profit, stop_loss or reduce_only (FBC-blcw); whether ACK, rejects and fills echo our client id exactly; which statuses are rejects and ends, and how the crossing post-only was refused. The places-production/ slice for this step.
- The model gains the knobs ack_echo (exact, upper-cased, escaped, absent, null, empty) and alo_cross (cancelled, unmapped status, err, fills).

This slice updates AGENTS.md's Layout, the probe's --help, usage() and its PROBE line for what it lands.

Builds on FBC-77r8.

Decisions: 0005, 0132, 0148

**Done when:** place_stages.rs proves:
- the exact-echo gate opens on an exact ACK echo in this run (an_exact_echo_opens_the_gate) and stays shut for upper-cased and escaped client ids, absent, null and empty ones never opening it (an_upper_cased_or_escaped_echo_does_not_open_the_gate), an echo's exactness recorded but never opening it;
- with the exact-echo gate shut by upper-cased or escaped echoes, every account's drop test still runs and the run ends NoEcho, and an absent, null or empty ACK client id stops the run StrayOrder in drop session one, before the gate is judged (0151 item 13) (an_absent_echo_ends_the_run_after_every_accounts_drop_test);
- the crossing post-only is refused and recorded under each of the model's answers, CANCELLED, an unmapped status and an err echo (the_crossing_post_only_is_refused_and_recorded);
- an Unknown place is never resent and is reported (an_unknown_place_is_never_resent_and_is_reported), and an Unknown crossing post-only blocks the taker IOC (an_unknown_crossing_post_only_blocks_the_taker_ioc: no_other_order() refuses);
- no crossing order while any registry of the account or the read shows another order of ours (a_crossing_order_waits_for_no_other_order_of_ours), nor while any registry or read of another named account shows an order of ours (a_crossing_order_waits_for_no_order_of_ours_on_any_named_account);
- each session cancels by venue id before it stops (each_session_cancels_by_venue_id_before_it_stops), Ctrl-C in such a session stops with cancels by venue id (stop_on_ctrl_c_cancels_by_venue_id), the span bound begins the cancels one --rpc-timeout-ms early (the_span_bound_begins_cancels_one_rpc_timeout_early), an order still resting after a session stops the probe (stop_on_an_order_left_resting), and held Stop cancels end by a drop after a passed drop test (held_stop_cancels_end_by_a_drop_after_a_passed_drop_test);
- the report lists the characters exercised (the_report_lists_the_characters_exercised), says whether add_order was accepted as encoded (the_report_says_whether_add_order_was_accepted_as_encoded), and an upper-cased echo reads "not byte for byte" (an_upper_cased_echo_reads_not_byte_for_byte);
- the places-production/ slice, report and evidence pass scripts/privacy-check.sh;
- --place-stages is refused on every origin that is not loopback (place_stages_refuse_a_non_loopback_origin_until_built passes).
AGENTS.md's Layout, --help, usage() and the PROBE line name what this slice lands.
scripts/check.sh passes.

#### FBC-4qot fbc-conformance: a_bootstrap_shows_its_replies_by_kind_only fails when the Setup's Debug prints a function pointer whose address contains 900 — 2026-11-18 · 95d86d00

PR #274's CI run 44367075789 (head 37d98837, FBC-su9i, which changes no fbc-conformance code) failed one test: crates/fbc-conformance/tests/suite_bootstrap.rs's a_bootstrap_shows_its_replies_by_kind_only, at its assert!(!shown.contains("900")). The test formats the whole Setup with {:?}, and the Setup's Debug prints its venue_order_ids function pointer as an address (this run: 0x626bcd390010), which ASLR changes each run; any address containing the digits 900 fails the test, a few runs in a thousand. The assertion means that the bootstrap's HTTP reply body (the 900 it carries) never reaches the Debug output. Check that against the bootstrap's own Debug, or make the Setup's Debug print the function pointer as a fixed word, so no address can match.

**Done when:** The test asserts on the bootstrap's replies' Debug (or a Setup Debug with no address in it), and a unit test shows a Setup whose function pointer's address would contain 900 still passes, failing first at the old assertion. scripts/check.sh passes.

#### FBC-d8uk QFEX clustered-move benchmark: the kernel-receive-to-write-done tick-to-trade of protective cancels, as Paradex's measures it — 2026-11-18 · aa1df78f

Intent: measure the QFEX tick-to-trade the owner will compare with the Java library. That is the time from the kernel receiving a market-data frame to a protective cancel being written on the order socket, measured as Paradex's clustered-move benchmark measures it (FBC-vgm, crates/venues/fbc-venue-paradex/tests/clustered_move.rs; decisions 0002, 0031, 0100; fbc-runtime's TickToWire, FBC-qfm). Nothing measures QFEX's today.

On every Linux CI run, the Paradex benchmark reports p50 about 0.86 to 1.1 ms and p99 about 1.0 to 1.3 ms, in the dev profile, on a shared runner. Every cancel there waited for a Paradex STARK signature already in progress. QFEX signs no order frame (src/exec/order.rs: the HMAC signs only the authentication), so its number shows the runtime's and codec's own path, which is what the comparison needs.

Build crates/venues/fbc-venue-qfex/tests/clustered_move.rs on the Paradex benchmark's shape:
- One shard on fbc-runtime's shard host runs two sessions:
  - QFEX's market data (MdVenue on the adapter's MDS codec, bbo), from a reference server of the test's own on a thread of its own;
  - QFEX's order entry (an unchanged ExecSession on the adapter's codec under its pre-production probe mode with every origin loopback, which encodes places and cancels), against fbc-conformance's stub server answering the arm, the resync, add_order and cancel_order in QFEX's shapes (tests/probe_harness/ may hold what it needs).
- It is wired to fbc-oms as a consumer wires it, every place and cancel an fbc-oms Authorization.
- The decide pass puts a ladder of resting orders on the host's ladder, round after round.
- While the shard is placing, the reference server sends bursts of bbo frames, the market moving a tick a frame. The market-data handler answers each frame with a protective cancel of the oldest order still resting.
- On Linux every cancel's frame has a kernel receive time. The benchmark reports, on one line beginning "QFEX clustered move", the count of protective cancels and places and the kernel-receive-to-write-done p50, p99 and max in microseconds, and how many cancels were submitted while a place was in progress. Elsewhere it says kernel_rx is absent and reports none, as Paradex's does.
- Where the test can measure it with no change outside the venue crate's tests, it also reports, on every platform, the time from the frame's ingest stamp to write done, labelled as excluding the kernel-to-user hop.

Bounds fail a hang. Nothing connects to any venue: loopback stubs only. Values are synthetic. The doc comment states how to run it on the owner's Linux box in release (cargo test --release -p fbc-venue-qfex --test clustered_move -- --nocapture), and that CI runs it in the dev profile, which overstates the runtime's share.

No change to fbc-runtime, fbc-oms, fbc-core or the adapter's src is expected; if one is needed, say why and keep it out of auth and sign paths.

**Done when:** crates/venues/fbc-venue-qfex/tests/clustered_move.rs runs in scripts/check.sh. On Linux it asserts:
- every protective cancel is written;
- every cancel and place is an fbc-oms Authorization;
- every cancel's frame has a kernel receive time.

It prints one "QFEX clustered move (Linux): ..." line with the protective cancels, the places, the kernel-receive-to-write-done p50, p99 and max in microseconds, and the count submitted while a place was in progress. Off Linux it prints that kernel_rx is absent.

It passes 20 runs of 20 on the developer Mac, with no timer-ordered step. Its doc comment gives the release command for the owner's box.

CI's log for its PR shows the Linux line. scripts/check.sh passes.

#### FBC-ou9g QFEX probe places stage two's taker IOC on loopback only and flattens any fill through Exit from every registry under one per-account budget, with the flatten stops — 2026-11-17 · 2d774d2e

Intent: stage two's taker fill (0132 item 7), needed for the taker fee's sign, the IOC statuses and FBC-tfxk's fill ordering, and 0148 item 5's flatten, which replaces 0132 item 7's reduce-only crossing intent. The flatten is reached from every registry, so every unexpected fill is flattened. The run ends after stage two, its line naming FBC-4plj as the ticket that builds stage three. It relies on 0151 items 5, 8, 9 and 10.

Where it lives: the probe is crates/fbc-examples/examples/qfex_preprod_probe/. Its place-stage tests are crates/fbc-examples/tests/qfex_preprod_probe/place_stages.rs, and its QFEX model is crates/fbc-examples/tests/qfex_preprod_probe/model.rs, which the conformance stub serves through FBC-0lng's serving script; both were created in FBC-c6kw. crates/fbc-examples/tests/qfex_preprod_probe.rs declares each by an explicit path, as it already declares the probe's modules (#[path = "qfex_preprod_probe/place_stages.rs"] mod place_stages; and the same for model), since a bare mod in that crate root would resolve to tests/place_stages.rs, which Cargo would also build as a test target of its own. So the proof sits in the file 0148's Consequences name (0151 item 12), and Cargo builds neither file as a target of its own. No agent runs anything against QFEX: every proof is a stub test on loopback origins under production_probe, as the existing production tests in qfex_preprod_probe.rs are.

Loopback-only gate: from FBC-c6kw until FBC-4plj lands, --place-stages is refused, naming the reason, unless every origin the run uses (trade, REST and MDS) is loopback, so main can never place on QFEX while a stop that 0132 item 7 or 0148 item 8 requires is missing. This slice keeps the loopback-only gate; FBC-4plj lifts it once every stop has landed.

Design (places.rs):
- Taker IOC, on the take registry, only with this account's verdict passed and the exact-echo gate open: read every account clean, build the registry, trip_on, seed flat; session: Start, no_other_order(); place the limit IOC at the far touch, min_size; wait until it ends and its fills settle; compare. If filled: the owner's Flatten into Exit (under CodProbeRun::owner_supervised_places, Flatten reaches Exit after a fill and Start arms only while flat; 0148 item 3), then flatten(); REST positions flat; Stop; the after-session read. An IOC that expires unfilled is recorded and flattens nothing. An IOC left Open with a fill (QFEX decodes IOC_PARTIALLY_FILLED with a remainder as Open) stops the run not flat (0151 item 8, until FBC-jdj7).
- flatten(), reached from every registry (0151 item 9): cancel every other order of ours on the market by venue id and see each end, or stop not flat; the owner's Flatten into Exit; then, while the account's flatten budget lasts: no_other_order() (FBC-su9i: no order of ours open or Unknown on the market in any registry or read of any named account), a fresh touch_now(), and one reducing limit IOC at min_size, classified reducing (NewOrder reducing) with no reduce-only flag, priced at most --flatten-cap-bps through the touch it crosses, built through the registry's one pre-trade path outside the planner as paradex_testnet_acceptance's flatten is, judged by Exit and both caps (0012, 0063), waited until it ends and its fills settle, the position re-read from the registry; then REST flat. A residual below min_size, a refusal, a capped price or the budget used up is Stop::Flatten(BelowMinimum | Refused | Capped | UsedUp), not flat (0148 items 5, 8 and 9).
- Unexpected fills now flatten before the stop: a maker fill of X in drop session one, a fill of X during drop session two, and a crossing post-only that fills.
- Report (0148 item 10): the taker fee's sign as paid, zero or received; the order of the IOC's final order_response and its fill_response (FBC-tfxk); the key; the CodProbeRun declarations; the caps, the distance, the flatten cap and the attempts as fences met, never as values (0151 item 10); --sole-trader and the owner's confirmations as unchecked; every hand action.
- The model gains the knobs ioc (full, partial, expire), fee_sign, ioc_frame_order (order_response first or fill_response first) and position_push.

This slice updates AGENTS.md's Layout, the probe's --help, usage() and its PROBE line for what it lands.

Builds on FBC-su9i.

Decisions: 0009, 0012, 0063, 0132, 0140, 0148

**Done when:** place_stages.rs proves:
- the taker IOC fills at the touch (the_taker_ioc_fills_at_the_touch) and its fill is flattened through Exit by reducing IOCs within the cap, REST flat before Stop (the_taker_fill_is_flattened_through_exit, the_flatten_prices_within_its_cap);
- an IOC that expires unfilled is recorded and flattens nothing (an_ioc_that_expires_unfilled_is_recorded_and_flattens_nothing);
- each flatten stop leaves the run not flat: a_flatten_past_its_cap_is_not_sent_and_stops_capped, flatten_attempts_used_up_stop_the_run_not_flat, a_refused_flatten_stops_not_flat, a_partial_taker_fill_stops_the_run_not_flat;
- the flatten budget is shared by an account's registries (the_flatten_budget_is_shared_by_an_accounts_registries), and an Unknown order blocks a flatten IOC (an_unknown_order_blocks_a_flatten_ioc);
- a maker fill of X in drop session one (a_maker_fill_of_x_in_drop_session_one_is_flattened_then_stops, replacing FBC-23ch's a_maker_fill_of_x_in_drop_session_one_stops_with_cancels_not_flat) and a crossing post-only that fills (a_crossing_post_only_that_fills_is_flattened_then_stops) are each flattened, then stop;
- the report names the key, the declarations, the fences met and the fee's sign and no value (the_report_names_the_key_declarations_fences_and_fee_sign_and_no_value), the fee_sign knob gives the matching sign word (the_fee_sign_knob_gives_the_matching_sign_word), and the ioc_frame_order knob gives the IOC's frame order (the_report_gives_the_iocs_frame_order);
- the places-production/ slice, report and evidence pass scripts/privacy-check.sh;
- --place-stages is refused on every origin that is not loopback (place_stages_refuse_a_non_loopback_origin_until_built passes).
AGENTS.md's Layout, --help, usage() and the PROBE line name what this slice lands.
scripts/check.sh passes.

#### FBC-gisx QFEX probe: when X's account cannot be read after drop session one, for a reason other than a rate refusal, the run ends with no stop and writes no marker, though X may still rest — 2026-11-18 · 0b76dd65

Found by the second review round of PR #272 (FBC-23ch). In drop_one, a read of X's account after the session can fail for a reason that is not a provider rate refusal, such as a REST 500 or a socket timeout. That failure goes only to the evidence's errors. x_read stays false and resting stays false, so the run ends NOT_BUILT with no stop and no stop marker, while X, which rested at the close, may still rest for the owner's hand cancel.

Nothing places on top of it: the next run's clean reads (0148 item 9) refuse to start while X still rests. But 0151 item 6's marker is missing, so the next run does not ask for --reconciled.

The owner rules under 0151 item 6 between two readings:
- (recommended) count an X whose account could not be read after the session as resting, as decision 0005 counts an order in Unknown as resting until something shows its end: a marked stop, reported for the hand cancel, its report saying the account was not read rather than that X was seen resting;
- or add a stop of its own for a read after the session that could not be made.

Ask the owner at the next status report. Until then, change nothing.

**Done when:** The owner's ruling is recorded on this ticket. A place_stages.rs test makes the read of X's account after drop session one fail with a REST 500 (the model's rest_fails after the session) and expects the run to end on the stop the ruling names, with the stop marker written and the next run refusing to start without --reconciled. scripts/check.sh passes.

#### FBC-8mwz QFEX probe stops the run, marked, when a named account cannot be read after drop session two — 2026-11-18 · 19707e38

Intent: the reads after drop session two (crates/fbc-examples/examples/qfex_preprod_probe/stage.rs: Run::read_after with Which::Two, then after_stop and read_stop) record a named account that could not be read only as an error, which is no stop. FBC-su9i makes the same case after a crossing session a marked Stop::LeftResting (cross_read_stop's unread). Do the same after drop session two: a named account not read after it is Stop::LeftResting, marked (0151 item 6: every stop but NoEcho is marked, so the next run must reconcile), its when-text naming an account not read, ranked after a provider rate refusal, Ctrl-C, a position not flat and an order still resting, as cross_read_stop ranks it. Without it, a run whose exact-echo gate is then shut ends NoEcho with no marker and an account nobody read after the session (decision 0132 item 7: an account that cannot be read stops the probe).

Where it lives: the probe is crates/fbc-examples/examples/qfex_preprod_probe/, its place-stage tests crates/fbc-examples/tests/qfex_preprod_probe/place_stages.rs and its QFEX model crates/fbc-examples/tests/qfex_preprod_probe/model.rs (FBC-c6kw). No agent runs anything against QFEX: every proof is a stub test on loopback origins under production_probe. The loopback-only gate stays until FBC-4plj.

Found by FBC-su9i's review.

Builds on FBC-su9i.

Decisions: 0132

**Done when:** place_stages.rs proves a_named_account_not_read_after_drop_session_two_stops_the_run_marked: the model leaves a named account's reads after drop session two unanswered (a knob like FBC-su9i's silent_after_cross), every drop test otherwise passing; the run stops Stop::LeftResting with its stop marker written and its when-text naming an account not read, and does not end NoEcho. read_stop's unit test gains the unread case, ranked last. AGENTS.md's Layout says it.
scripts/check.sh passes.

#### FBC-kllr QFEX probe drives the MDS touch between the place stages' sessions, so no gap leaves its pings unanswered — 2026-11-18 · 1fbae83b

Intent: keep the QFEX probe's MDS touch connection read for the whole place-stage run, so that a gap between the place stages' sessions cannot leave the touch unread. Today the touch's MdVenue runs only inside Touch::first and inside a session's select (market.rs's Touch::drive). Between the sessions nothing polls it: during the after-session reads, the X and trades reads, the historic-orders read, the read before drop session two and the next named account's reads. Server pings on that socket go unanswered for that span. If QFEX closes the connection for that (its trade socket's pings came about every 10 s on the owner's production hold, and the MDS socket's ping rule is not measured), the touch ends. Y, or the next account's X, is then not priced and the run stops. Since FBC-77r8 that stop leaves its marker and says what rests, so the failure is safe, but it spends a production run.

Where it lives: crates/fbc-examples/examples/qfex_preprod_probe/ (market.rs's Touch, stage.rs's place-stage run). Its proofs go in tests/qfex_preprod_probe/place_stages.rs against the QFEX model in tests/qfex_preprod_probe/model.rs, on loopback only. No agent runs anything against QFEX.

Design: drive the touch from its first read to the run's last session's end, beside every step that awaits between the sessions as well as during them, so each server ping on the MDS socket is answered and each touch reaches the TouchView. A touch connection that ends before a later place is still the failure it is today. The model gains an MDS socket that pings and closes a connection whose pings go unanswered past a knob, and that streams its touch.

Found while building FBC-77r8: its tests set --touch-max-age-ms to 60000 because the model sends its touch once.

**Done when:** place_stages.rs proves, on the model:
- with the model's MDS socket closing a connection whose pings go unanswered for longer than the gap between drop sessions one and two, and that gap made longer than the knob, every ping on the MDS socket is answered and Y is placed from a touch no older than --touch-max-age-ms (the_touch_is_driven_between_the_place_stages_sessions);
- the same holds across the gap between one named account's drop test and the next one's (the_touch_is_driven_between_named_accounts);
- a touch connection the model closes between the sessions still stops the run before the next place, the stop leaving its marker and saying what rests (a_touch_ended_between_the_sessions_stops_before_the_next_place).
scripts/check.sh passes.

#### FBC-qtjn QFEX probe: under load a place-stage registry's Start can find the previous registry's market lease still held, which would stop a production run — 2026-11-18 · 8bdd3068

Intent: under load, a QFEX probe place-stage run can find a market's lease still held when the next registry presses Start on that market, although the registry before it released the lease when it was disarmed. FBC-ou9g's fix pass saw this when running two or three copies of the probe's test binary at once. The test directories carry the process id, so the copies share no lease directory, and the lease must be held inside one test's own process. Affected tests included the_place_stage_span_floor_counts_both_drop_sessions_and_the_reads_between_them, held_stop_cancels_end_by_a_drop_after_a_passed_drop_test, a_named_account_not_read_after_a_crossing_session_stops_the_run_marked, a_hold_runs_before_the_preflight_with_nothing_else_open and the_flatten_prices_within_its_cap. In the owner's production run (FBC-9sk2) the same race would stop the run at a registry's Start: it fails closed, but it costs a supervised production run.

Find which holder still has the market lease's lock file open when the next Start takes it. Candidates:
- a registry or Leases value still alive (Run::built keeps each registry for no_other_order);
- a session or handler future not yet dropped when the next registry starts;
- the lease's flock inherited by a child process spawned at that moment (evidence::privacy_check), during the window before the child's exec closes it.
Then make each place-stage registry's Start wait for the previous registry's lease to be released, or release it deterministically before the next registry is built. Fix it in fbc-core's lease instead only if the cause is there, and if so say what that changes for every consumer.

Decisions: 0012, 0148, 0151.


**Done when:** A test reproduces a lease still held at the next registry's Start deterministically, with no load or sleep: for example a held clone of the previous registry's lease, or a child process spawned while the lease is released. The probe then either waits for the release or never meets it. The tests named in the description pass in 50 runs of two probe test binaries at once. scripts/check.sh passes.

#### FBC-8o7a QFEX probe: X's history reads after drop session one page until a short page, bounded only by a repeated page, so a venue that keeps answering new full pages holds the run open — 2026-11-19 · 2f92e6e1

Found by the second review round of PR #272 (FBC-23ch). reading_x pages get_user_trades and GET /user/historic-orders until a page comes back short. FBC-23ch's second review fix fails the read when a full page repeats the one before it row for row, which covers a venue that ignores the offset.

A venue that keeps answering new, distinct full pages is still bounded only by the shared limiter for get_user_trades. For historic-orders, where QFEX declares no REST bucket, it is not bounded at all, and read_x takes the owner's Ctrl-C without ending the reads. The run would then never reach its stop, marker, report or evidence.

Bound the whole of read_x by a deadline taken from a bound the run already has, not by a new invented number: for example AFTER_PATIENCE, the reads after a session's existing patience, or the run's --registry-span. When the deadline passes, the read of X fails as unread, which FBC-gisx's ruling then classifies. A fixed page cap is not wanted, since any number would be invented and could fail a large real history.

**Done when:** A place_stages.rs test has the model answer get_user_trades, and in another case historic-orders, with endless distinct full pages at --page-size 1. Each run ends within the deadline the change names, under tokio's paused clock and a test timeout, with the read of X failed as unread and the run's report and evidence written. Existing reads of a finite history are unchanged. scripts/check.sh passes.

#### FBC-1mvz fbc-core: a lease test drops a bare File copy of the lock, so a sibling test's fork can keep the lock past its drop and fail the test — 2026-11-19 · c92f349c

Found by the independent review of PR #282: its local fast check failed in fbc-core's lib tests, not in #282's code.

The test is lease::tests::a_copy_dropped_in_a_process_that_did_not_take_the_lock_does_not_release_it in crates/fbc-core/src/lease.rs (FBC-qtjn, PR #281). It failed at its last assert, that the lock is free once `parent` is dropped.

`parent` is a bare File cloned from the lock's descriptor, not a HeldLock, so dropping it only closes it. The sibling test a_lock_a_forked_child_drops_stays_held_by_the_process_that_took_it forks a child in the same test binary, and lib tests run in parallel threads. If that fork lands while `parent` is open, the child shares the open file description until its exec. The flock then outlives drop(parent), and the assert fails.

That is the race FBC-qtjn fixed for every lease, left in one of its own tests. It is rare: it passed in #281's CI and in the reviewer's mutation run. But every pull request's check and CI run these lib tests.

Fix: hold `parent` as a HeldLock owned by this process, the way the parent's own lease holds the lock, so its drop unlocks the description whatever other descriptor shares it.


**Done when:** In crates/fbc-core/src/lease.rs, a_copy_dropped_in_a_process_that_did_not_take_the_lock_does_not_release_it releases its parent copy through a HeldLock owned by this process. A version of the test with another descriptor sharing the lock left open at the parent's drop, standing for a forked child's copy, fails with the bare File and passes with the HeldLock. cargo test -p fbc-core passes, and scripts/check.sh passes.

#### FBC-4ptk fbc-conformance: a Pusher barrier, a responder's first answer held until another connection's close is recorded, and TCP_NODELAY on accepted sockets — 2026-11-19 · c5e33570

Many QFEX probe tests depend on frames or records arriving in an order nothing guarantees. The conformance stub sets no TCP_NODELAY on the sockets it accepts. So on Linux the kernel can hold a small frame written right after another until the client acknowledges the first: about 40 ms, measured in a Linux 6.8 container, while macOS shows no hold.

PR #272 (FBC-23ch) met this on CI. Frames the QFEX probe model pushes after X's ACK reached the session after its comparison agreed. FBC-23ch's third review fix orders the stray-order and cid-less cases inside the model alone, holding read pages until the placing connection ends. FBC-77r8's restack orders its maker fill of Y, its venue cancel of Y and its fill during the close's wait for room by client events the same way. Each later slice's commit message lists, under "Left for FBC-4ptk", the tests it could not order. Five kinds remain, ordered by nothing but timing.

1. An MDS push the model makes beside a trade-socket answer, which the session must read before it acts:
   - touch_moves: a_touch_that_moves_past_the_caps_after_the_preflight_sends_no_x.
   - touch_moves_at_arm: a_touch_that_moves_past_the_caps_before_y_sends_no_y and a_touch_that_moves_past_the_caps_before_the_crossing_post_only_sends_none.
   - crossed_on_place: a_failure_in_drop_session_two_that_is_no_stop_marks_x_left_resting, a_trade_naming_x_after_a_failed_drop_session_two_stops_not_flat and a_crossing_post_only_with_no_touch_to_price_it_is_not_placed.
   - touch_on_place, from which the flatten prices: a_flatten_with_no_touch_to_price_from_places_no_ioc, a_flatten_past_its_cap_is_not_sent_and_stops_capped, a_flatten_ioc_the_caps_would_not_admit_at_its_touch_is_not_sent_and_stops_not_flat, each_flatten_ioc_is_priced_from_a_touch_read_just_before_it and a_flatten_after_the_taker_fill_with_no_touch_to_price_from_stops_the_run.
2. The stub's record of the client's graceful close or drop. The model settles a closed connection only once the stub's own serve_ws task has recorded the client's close frame or the socket's end. The probe writes its close without waiting for the echo and goes straight to its reads on another connection, so only task scheduling orders the read after the record. This covers:
   - the base's after-close knobs: fill_after_close, part_fill_after_close, trade_after_close and cod_on_close;
   - FBC-su9i's after_cross_end tests;
   - FBC-ou9g's after_take_end tests;
   - FBC-gisx's page_after_session, twap_elsewhere_after_close and cod_on_close tests.
   Each test is named in its slice's commit message.
3. A frame after the last one the session waits on, with nothing it sends after: a_position_frame_before_or_after_a_fill_leaves_the_flatten_to_the_registry (a position_response after FILLED).
4. Timer windows, where nothing is sent while a close waits for room. a_late_flatten_ages_a_touch_heard_while_the_close_waited_from_its_arrival and a_fill_of_ours_while_the_crossing_sessions_close_waits_for_room_is_flattened_first are both load-sensitive. The second failed once in a single-binary run and once under two binaries, giving DropFailed for UnexpectedFill. Also the late round of read_after_cross_drop.
5. maker_fill, and compare_reads's two 150 ms waits, which hold a connect, an upgrade and an authentication. For maker_fill, FBC-77r8's restack suggests setting fill_after_ack_on in the model's knobs(), as its maker fill of Y does.

A review of the whole stack under an emulation of the kernel's hold passed most of these: a frame written within 50 ms of an earlier frame the client had not acknowledged was held until 50 ms passed or the client wrote. Under harsher stand-ins (every frame after an ACK held 50 ms, or the close record made 50 ms late), they fail. PR #273's CI passed the three kind-1 cases it held. Two binaries at once fail several whole runs by timing. These risks cost a whole review and CI cycle each time a flake meets a PR head.

Build in fbc-conformance:
- Pusher::barrier(conn). It sends a WebSocket ping on that connection through the existing Cmd::Ping and resolves on its pong, which the client writes only after reading every frame before the ping. serve_ws keeps one pinged slot today, so a second ping drops the first barrier. Keep pending pings in order instead, or refuse a second while one is pending. A barrier is sent from the same task, after the last frame it orders, never from a spawned task that can land between frames.
- A way for a serving script's responder to hold a new connection's first answer until another connection's close or end is recorded. Kind 2 needs it, since REST answers are computed synchronously today.
- TCP_NODELAY on accepted sockets, as an extra, not as the ordering.

Then have the QFEX model order every case above by a barrier or a recorded close, never by a timer or a wider margin.

**Done when:** fbc-conformance tests show three things about a barrier:
- it resolves only after the client has read every frame pushed before it;
- two barriers on one connection each resolve, in order;
- a barrier on a closed connection resolves false.

They also show:
- a responder's first answer on a new connection held until another connection's close is recorded, and released by it;
- TCP_NODELAY set on every socket the stub accepts.

The existing fbc-conformance tests and every venue crate's conformance tests pass unchanged. scripts/check.sh passes. FBC-ydat then uses these tools in the QFEX model.

#### FBC-4plj QFEX probe stage three pages at size one between places and cancels, with the full report and the run guide, and the loopback-only gate lifted once every stop has landed — 2026-11-19 · 03a1c63f

Intent: the last slice of the place stages: stage three (0132 item 7), the full report answering 0132's list per named account, the owner's run guide, and lifting the loopback-only gate now that every stop 0132 item 7 and 0148 item 8 require has landed (FBC-23ch, FBC-77r8, FBC-su9i, FBC-ou9g). FBC-9sk2's production run waits on it.

Where it lives: the probe is crates/fbc-examples/examples/qfex_preprod_probe/. Its place-stage tests are crates/fbc-examples/tests/qfex_preprod_probe/place_stages.rs, and its QFEX model is crates/fbc-examples/tests/qfex_preprod_probe/model.rs, which the conformance stub serves through FBC-0lng's serving script; both were created in FBC-c6kw. crates/fbc-examples/tests/qfex_preprod_probe.rs declares each by an explicit path, as it already declares the probe's modules (#[path = "qfex_preprod_probe/place_stages.rs"] mod place_stages; and the same for model), since a bare mod in that crate root would resolve to tests/place_stages.rs, which Cargo would also build as a test target of its own. So the proof sits in the file 0148's Consequences name (0151 item 12), and Cargo builds neither file as a target of its own. No agent runs anything against QFEX: every proof is a stub test on loopback origins under production_probe, as the existing production tests in qfex_preprod_probe.rs are.

Design (places.rs):
- Stage three, on the pages registry, only with this account's verdict passed and the exact-echo gate open: read every account clean, build the registry, trip_on, seed flat; session: Start; a pager, a second never-arming socket at page size 1 with every frame charged to the shared limiter, runs this interleaving: place P1 and P2; page 0; place P3; page 1; cancel P1; page 2; page 3; cancel P2 and P3; pages from 0 until a short page. Each page is recorded with its size and offset (FBC-4h1p); each place and cancel is compared; Stop; the after-session read. Every order is a post-only GTC at min_size, --away-bps behind the touch. A RateLimited page on the pager stops the run (RateRefused on Pager). A maker fill of a stage-three order is flattened, then stops.
- The full report, per named account: what answers the arm; whether enabling cancels open orders, reported or not; the drop test; whether a graceful close cancels; whether the other named accounts stayed clean (0144 item 3); ClientIdFormat at full length and the characters exercised; whether ACK, rejects and fills echo our client id exactly; ACK latency, post-only against others, before or after the speed bump (0132); which statuses are rejects and ends, and how a crossing post-only is refused; historic-orders' terminal_status; the trade timestamp's kind and whether trade_id matches between fills and get_user_trades; the side field a trades row carries; page-boundary behaviour; what open_orders counts; the stream-to-read lag; add_order accepted as encoded (FBC-blcw); the IOC's frame order (FBC-tfxk). Plus the environment, declarations, accounts as named, unchecked confirmations, refusal counts per session and per read socket, full pages with size and offset, ledger bounds with horizon and replays, the resync against open_orders, and trade rows naming orders the codec did not place. No id and no amount.
- The pages-production/ slice.
- Docs: crates/fbc-examples/README.md guides the production run (the flags, the owner's confirmations, --reconciled, reading every file before the slices are copied into fixtures/qfex/exec-recorded/), naming no symbol, cap, distance, size or account, each flag shown with a placeholder; README.md's examples row names the probe's place stages; --help names every flag; AGENTS.md's Layout.
- Lifting the loopback-only gate: remove the loopback-only check and place_stages_refuse_a_non_loopback_origin_until_built; add place_stages_admit_the_guarded_production_origins.
- The model gains paging at size 1 and the page_order knob (oldest or newest first).

Builds on FBC-ou9g.

Decisions: 0009, 0109, 0132, 0135, 0143, 0144, 0148

**Done when:** place_stages.rs proves:
- stage three runs only after a passed verdict and an open exact-echo gate (stage_three_runs_only_after_a_passed_verdict_and_an_open_exact_echo_gate);
- the pager pages at size 1 between places and cancels, each page recorded with its size and offset (stage_three_pages_at_size_one_between_places_and_cancels), and a RateLimited page on the pager stops the run (a_rate_limited_page_on_the_pager_stops_the_run);
- a maker fill in stage three is flattened, then stops (a_maker_fill_in_stage_three_is_flattened_then_stops);
- a whole run on both accounts follows the steps in order on each named account in turn (place_stages_run_each_named_account_in_turn), and its report answers every item for both accounts (the_report_answers_each_item_for_both_accounts), with the content tests: an upper-cased echo reads "not byte for byte", the fee_sign knob gives the matching sign word, the graceful-close-cancels knob gives the matching drop-test answer, and the ioc_frame_order knob gives the IOC's frame order;
- the report and evidence carry each session and read socket (the_report_and_evidence_carry_each_session_and_read_socket), and each stage writes its own scrubbed slice (each_stage_writes_its_own_scrubbed_slice);
- the whole evidence passes scripts/privacy-check.sh, and no synthetic credential, id, amount, symbol or namespace value reaches the report, the evidence or any slice (the_whole_evidence_holds_no_synthetic_value);
- place_stages_admit_the_guarded_production_origins passes, and the loopback-only check and its test are gone.
--help names every flag; crates/fbc-examples/README.md guides the production run, naming no symbol, cap, distance, size or account and showing each flag with a placeholder; README.md's examples row names the place stages; AGENTS.md's Layout is current.
scripts/check.sh passes.

#### FBC-9svb fbc-oms: an order-entry connection epoch's end leaves the foreign view unviewed until a trustworthy resync requested after it, so a foreign order placed during the gap cannot be swept by an instrument cancel-all — 2026-11-19 · fc8f67d2

From Reviewer B RB93-1 (P2) on fueledbychai-rs PR #93 (FBC-gzm) at
76fe6123776f2c96639375baf0b518bfa91516e9; Reviewer A raised the same as a
non-blocking comment.

Problem: ForeignView::viewed (crates/fbc-oms/src/sweep.rs) is set by the
first trustworthy resync and never cleared, and Registry has no call for the
end of an order-entry connection epoch (ExecHandler::on_epoch_end, as 0039
for market data). An order not ours placed while the private stream was down
never enters the view. A kill switch pressed after the reconnect but before
the next trustworthy resync then passes the NotViewed check and builds an
instrument cancel-all that reaches another engine's order (0005 I4/I7,
0012). The orphan escalation above the level limit (cancel_orphans,
crates/fbc-oms/src/orphans.rs, 0108) reads the same check and has the same
hole.

Exposure today: Paradex (folded in from the 2026-10-18 planner note).
Decision 0094 made Paradex's snapshot_source Trustworthy, and Paradex declares
cancel_all_instrument Native (crates/venues/fbc-venue-paradex/src/exec/caps.rs),
so on Paradex a foreign order placed during a private-stream gap can be swept
by an instrument cancel-all under the exclusive lease (another engine's order
on a shared account; the owner forbids touching foreign orders). The
conformance toy venue is Trustworthy too.

Scope in crates/fbc-oms: a Registry call the consumer makes at each order-
entry epoch end, taking the end's MonoNs, which is the ended epoch's last
envelope recv_mono: ExecHandler::on_epoch_end carries only a ConnKey (0039
gives the end no stamp of its own), and that value stays deterministic in
replay. The call clears viewed, so cancel_everything returns Explicit with
NotViewed and the orphan escalation stays explicit, until a trustworthy
resync whose requested_at is after that end. A resync requested before the
end, even one answered after it, does not restore viewed. Document the
consumer's obligation where Registry::cancel_everything and
ExecHandler::on_epoch_end are documented. Also in scope: the samples' glue
makes the call from its on_epoch_end (crates/fbc-examples/src/link.rs, or
wherever FBC-bddu moves it).

Out of scope, filed as FBC-vkju: an instrument cancel-all authorized before an
epoch's end and submitted after the next authentication passes
check_at_submit before the resync; closing that changes 0060's ForeignSeen
inputs and needs a short record.

Serves BT-402. Decisions: 0005, 0012, 0039, 0094, 0108.


**Done when:** Done when tests in crates/fbc-oms/tests/ show, with the exclusive lease held
and nothing foreign in view, an epoch end making cancel_everything Explicit
with NotViewed; a trustworthy resync requested before that end, answered
after it, leaving it so; a trustworthy resync requested after it restoring
the instrument cancel-all; and an untrustworthy one restoring nothing; and
show the orphan escalation (cancel_orphans above the level limit) building an
instrument cancel-all after an epoch end only once a trustworthy resync
requested after that end restored the view; and a test where link.rs lives
shows the samples' glue making the call at each order-entry epoch end with the
ended epoch's last envelope recv_mono.

#### FBC-eeb4 fbc-oms: a place or an amend whose Authorization is dropped before submit is never stranded — 2026-11-19 · ff2db527

Found while building FBC-657c (decision 0084 on its PR). Decision 0084
releases a held place whose PermittedCommand is dropped before authorization.
The same stranding remains one step later: once Registry::authorize issues the
Authorization the place is no longer held (its outcomes apply by client id),
but if the Authorization is dropped before a gateway encodes it or reports an
outcome for it, nothing reports an outcome, placement_sent is never called so
the Unknown ladder never escalates it (no sent_at), and its cancel waits for an
acknowledgement that never comes. The order stays PendingNew and keeps its cap
headroom until restart, which under a small per-side resting cap blocks the
side.

A consumer's early return between authorize and submit is not the only way
there. fbc-runtime's order-entry session does not always report an outcome for
an Authorization it takes: 0057 drops the commands still waiting at a
session's end unreported, and ExecOrders::submit drops an Authorization it
refuses OtherAccount or Ended. The shard host (0100) hands unspent
authorizations back through Decide::unsubmitted and Ladder::push's error, but
fbc-oms has no API to release them, and 0060's check at submit runs on an
Authorization that can still be dropped.

The amend half (FBC-45et, superseded by this ticket): Live::amend marks the
order's amend built (counted as resting, and the order gets no further Live
permit) until Registry::amend_sent reports it sent or
Registry::amend_not_submitted releases it. amend_not_submitted takes the
PermittedCommand back, but Registry::authorize consumes the PermittedCommand
into an Authorization that does not keep the build's number, so an amend that
was authorized and then dropped, or refused before a gateway gave it a request
id, can never be released: its order stays counted at the larger total and the
ExecutionPlanner holds its level InFlight until the order ends.

crates/fbc-oms/src/grant.rs (Authorization), registry.rs (issued, the amend's
build). Decisions: 0057, 0060, 0082, 0084, 0100.


**Done when:** Done when tests in crates/fbc-oms/tests show that an Authorization dropped
without being submitted releases what it holds: a place whose Authorization is
dropped releases its order and cap headroom, and an amend authorized, then
dropped or handed back, releases its build (no longer counted as resting) and
gets a Live permit again; while one a gateway encoded or reported an outcome
for is not released by its drop.

#### FBC-nwpr fbc-runtime: an epoch's resync unanswered by a deadline ends the epoch as a drop, so it never waits for places forever — 2026-11-19 · fde0da7e

Intent: FBC-w19 (decision 0058) holds every place and amend on an epoch until the venue has accepted its cancel-on-disconnect arm and the epoch's resync has pushed ResyncEnd to the handler. The arm has a deadline (its RpcCall timeout; unanswered, the epoch ends as a drop through ReconnectPacing), but the resync has none: a venue that never ends the resync (a lost snapshot frame, a codec that drops a resync cut short) leaves the epoch connected and refusing places for as long as it lasts, with nothing counted. Found while building FBC-w19 (PR for FBC-w19), beyond its done line.

Scope in crates/fbc-runtime: a resync deadline per epoch, from the consumer's configuration (no default, as the other timeouts), after which an epoch whose ResyncEnd has not reached the handler ends as a drop, counted, and reconnects through the pacing; cancels still go out until then. Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack).

Serves BT-402. Decisions: 0013, 0053, 0058.

**Done when:** Done when tests in crates/fbc-runtime/tests/ with the conformance toy show an epoch whose resync is not ended by the configured deadline ending as a drop, counted, and reconnecting through the pacing, one ended a moment before its deadline staying open, and a zero deadline refused.

#### FBC-zux3 fbc-oms: a place, batch or amend authorized before a fill moved its market's position is judged again or refused at submit — 2026-11-23 · ccadfffd

Intent: decision 0082 (FBC-0d9k) judges a place, a batch or an amend against
the pre-trade caps (0052) again when it is authorized, but not at submit.
Decision 0060 lets the shard host interleave handler work (fills included)
between an authorization's issue and its write, and 0062's re-check just before
the encode refuses a Quoting command only when its market's state generation
moved or 0139's Cancel-only trip fired. 0066 refuses an Exit command at submit
once its market's position revision moved, and 0108 does the same for a build
under an orphan cooldown, but a Quoting place, batch or amend authorized and
then held while a fill takes the position to the cap is still written,
breaching I6 by up to its own size. The fills that can do it are those the
side's counted orders did not already hold: an own fill of an order the
registry does not hold, a venue-initiated fill (0120), a late fill on an order
the registry already ended. The gateway holds no registry, so a full cap
judgement is not available there.

The same finding seen from fbc-runtime (FBC-madj, from Codex r4216890742 on
PR #114, closed as a duplicate of this ticket): a fill the session decodes in
the same turn, after the consumer authorized and submitted, leaves the
authorization valid, and the command is encoded against an inventory the caps
judged before that frame.

Open question, put to the owner on 2026-11-17; this ticket's decision record
states whichever answer the owner gives:
  (A) refuse at submit, as StaleAuthorization::PositionMoved, every place,
      batch or amend whose market's position revision moved since its
      authorization (0066's watch in every state that builds them);
  (B) refuse only on a move the side's counted orders did not already hold
      (the fills named above), tracked by a second counter;
  (C) keep 0082's authorize-time judgement and document the window only.

Scope in crates/fbc-oms (the submit-time guard and check_at_submit), with the
proof in fbc-oms's and fbc-runtime's tests; under C, the record and fbc-oms's
docs only. Decisions: 0005 (I6), 0052, 0060, 0062, 0066, 0082, 0108, 0139.


**Done when:** Done when this ticket's decision record states the owner's answer to the open
question (A, B or C), and the proof that answer calls for lands:
- Under A or B: tests in crates/fbc-oms/tests/ show a Quoting place, a batch
  and an amend, each authorized, then a fill taking the position to the
  inventory cap applied (one the side's counted orders did not already hold),
  each refused at submit with nothing written; and a deterministic fbc-runtime
  test in which a Quoting place, batch or amend is submitted, a fill is
  decoded before its encode, and the command is reported
  NotSent(StaleAuthorization) with no nonce reserved and nothing written.
- Under C: the documented window. The record keeps 0082's authorize-time
  judgement, and fbc-oms's docs state the window between a Quoting place's,
  batch's or amend's authorization and its encode.

#### FBC-5orj fbc-oms: a resync's open order without a client id that the registry does not hold: the market not seeded while one rests — 2026-11-23 · 8207088f

Context: Reviewer B's RB80-1 on PR #80 (FBC-38r), P2, deferred to this ticket at head e12772c. A resync snapshot can show an open order with no client id (cid None) that the registry does not hold: an earlier run's order the venue lists by venue id only, or an order placed in the venue's UI. Nothing reports it or counts it on the caps (the I6 worst case, 0005, leaves it out; since FBC-gzm it enters the foreign view, but no resync report names it), yet the seed's fill placement (SeedRef.shown_vids) treats it as ours. Scratch test rb_bare_resting_order_not_counted_by_caps: a bare buy resting with the position flat, and a buy up to the whole inventory cap is still admitted, a worst case past the cap by the bare order's size. 0013's cancel-on-disconnect makes an earlier run's order rare; a UI order is not. Exposure: Paradex today, since 0094 made its snapshot Trustworthy and a resync seeds its markets; QFEX becomes exposed once FBC-cnyh makes its snapshot trustworthy. Refuse rather than model: a trustworthy resync does not seed a market while its snapshot shows such an open order, and reports each one (instrument and venue id) to the consumer; a later resync without it seeds the market. Write a new record augmenting 0055 (FBC-38r's record). Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack). Serves BT-402. Decisions: 0005, 0013, 0055, 0094, 0108.


**Done when:** Done when tests in crates/fbc-oms/tests/ show a first resync whose snapshot shows an open order without a client id that the registry does not hold leaving that market unseeded (the caps refuse a place on it) and reporting the order, other markets in the same snapshot seeded, and a later resync without that order seeding the market.

#### FBC-pr6l Samples' tests: the client-id mint's high-water write gives up after a fixed wall-clock wait, which a loaded test machine can exceed (QFEX probe and Paradex acceptance) — 2026-11-23 · 6592ea0f

Found by the independent review of PR #285 (FBC-4ptk), whose local fast check failed on two QFEX probe tests that the PR does not touch:
- place_stages::caps_below_three_minimum_sizes_refuse_the_run_before_any_account_connects stopped with "the client-id high-water mark could not be kept (the path is not shown): its write did not end within 1000 ms".
- place_stages::caps_are_printed_before_the_first_request_and_before_the_hold stopped Flatten(Refused), "no client id minted for it", most likely from the same cause.

The cause: places::Mint writes the client-id high-water mark off the runtime's thread (off_thread_holding) and gives up when the write does not end within its wait, 1000 ms in these tests. Past that, the mint refuses every later id. In production this fails closed: a slow disk ends the run on a marked stop, which is safe. But the wait is wall-clock time. On a loaded machine (several builds, a nearly full disk) a small write can exceed it, so the tests depend on load.

Make the probe's tests independent of how long the write takes on the machine running them, keeping the production rule (a write past its wait ends the run, marked) and its own test. For example, give the tests a wait no test machine exceeds, through the existing test hooks, or drive the wait from a clock the test controls. A fixed margin wider than today's is a fallback, not the fix.


**Done when:** A place_stages.rs or unit test delays the high-water write past today's wait and still passes, so the probe's tests no longer depend on the machine's load. A test still shows that a write past its wait, in the run's own configuration, ends the run on a marked stop. scripts/check.sh passes.

#### FBC-h64h Decision record: the samples' order-safety glue moves into a new library crate, fbc-live (FBC-bddu's record, first of its PRs) — 2026-11-23 · f579a58a

FBC-bddu moves the samples' order-safety glue (the ExecHandler-to-Registry link with its cover
tracking, the Start sweep with its rate-limited resend, mark-aware sizing, the positions
comparison and FBC-aoh5's classifier of cancels not ours) into a library crate the private
consumer depends on, in several PRs. This ticket is the first: the record alone, which names the
crate and says where the library link's clock comes from (FBC-bddu's done line).

The owner's answers, recorded on FBC-bddu: 2026-11-17, a new crate fbc-live with normal
dependencies on fbc-core, fbc-oms and fbc-runtime only, every bound from the consumer with no
default, the reactions (warn, Stop) the consumer's, a re-export shim until the QFEX probe stack
lands, the record first; 2026-11-23, the four recommended choices (the classifier in fbc-live;
fbc-core re-exports Decimal; the shim kept until FBC-bddu's last PR; a follow-up ticket for an
on-demand position read). The draft was checked in four rounds before the owner's choices.

The record takes the next free number after 0154 (FBC-5orj's). Decisions: 0001, 0002, 0003,
0005, 0009, 0039, 0057, 0094, 0096, 0100, 0103, 0107, 0138, 0140, 0149.

**Done when:** docs/decisions holds the record, numbered after 0154, with its index line and Status accepted,
and the owner has approved its text at its pull request (an OWNER APPROVAL entry on FBC-n2l5
naming the record file's blob, 0149). It states the crate, the link's clock, the owner's
answers of 2026-11-17 and 2026-11-23, and the PR plan with one ticket per PR before FBC-bddu's
own. scripts/decisions.sh --check passes.

#### FBC-umqi fbc-live: the crate and the link, moved from fbc-examples with its tests, the std clock kept, behind a re-export shim for the QFEX probe — 2026-11-23 · f5bea9b4

Second of FBC-bddu's PRs, under its record (FBC-bddu's T0). Add crates/fbc-live (publish = false;
normal dependencies fbc-core, fbc-oms, fbc-runtime only; dev-dependencies fbc-conformance and
tokio), move crates/fbc-examples/src/link.rs into it as fbc_live::link with its entry points
public and a LinkHandler whose wake is a consumer's closure (no tokio), keeping the link's std
clock unchanged (T2 replaces it) and its redaction limits fixed. crates/fbc-examples/src/link.rs
becomes a re-export shim with its own Rc&lt;Notify&gt; LinkHandler, so the QFEX probe's files stay
unchanged; the four Paradex samples use fbc_live::link directly. Move link_epoch_end.rs and the
link's cover and redaction tests into fbc-live's tests, on the conformance toy's caps (no venue
crate). File the record's follow-ups (the ladder method with FBC-tpyv, the placement nonce, the
on-demand position read the owner chose, 0094's stream check moved into fbc-live, a bounded
fill_refusals) discovered from FBC-bddu, and ask on FBC-vvit which block v0.0.8.

**Done when:** crates/fbc-live builds as a workspace member with exactly fbc-core, fbc-oms and fbc-runtime as
normal dependencies (scripts/check-deps.sh and crates/fbc-core/tests/manifests.rs pass);
fbc_live::link is public with its tests moved and passing on the conformance toy; the four
Paradex samples and their tests use fbc_live::link and pass unchanged; the QFEX probe's files
are unchanged and pass through the shim; the follow-ups are filed; scripts/check.sh passes.

#### FBC-224w Decision: how a QFEX market in Exit flattens with no venue reduce-only, since 0110's crossing exits are refused there and FBC-zsfz does not apply — 2026-11-23 · e50623f0

Intent: QFEX's caps declare reduce_only false, and the encoder refuses it. So fbc-oms's planner refuses every CrossingIntent (0110) on QFEX with ReduceOnlyUnsupported, and a consumer's crossing exit has no path through the planner. FBC-ou9g builds a flatten for the probe alone. FBC-zsfz closes the window in which a fill races an Exit order only on venues that declare reduce-only, so it leaves QFEX's window open. No planned capture tests a reduce_only add_order, since the place stages' fence refuses one (0148 item 4).

This ticket is a decision record, Status: proposed, for the owner's acceptance. It chooses one of:
- capture whether QFEX accepts reduce_only on add_order, in a run that needs its own record amending 0148 item 4, and declare it if QFEX does;
- keep reduce_only false and have fbc-oms plan a crossing exit on such a venue through its emulated reduce-only fallback (0106): a capped IOC sized so the position never crosses zero;
- another path the record names.
It says whether FBC-cnyh's admission waits for the build it chooses.

Decisions: 0012, 0063, 0106, 0110, 0148.


**Done when:** A decision record and its index line land, quoting the owner's acceptance, naming the path for a QFEX market in Exit and filing its build as its own ticket or tickets, each blocking FBC-cnyh where the record says admission waits for it. scripts/check.sh passes.

#### FBC-y7lq fbc-live: the link times its sends on its session's shard clock (ExecOrders::now), and the crate reads no other clock — 2026-11-24 · 0dd245ae

Third of FBC-bddu's PRs (its record's clock point). fbc-runtime adds ExecOrders::now() ->
(MonoNs, WallNs), read from the session's own IngestClock (whose now stays pub(crate)), and
ExecOrders::shares_clock. fbc_live::link drops its std Instant/SystemTime origin and takes the
clock from the ExecOrders it is attached to or submits through; Link::now() returns None before
either; an ExecOrders on another clock is noted as a Note::Problem and its submission still goes.
crates/fbc-live/clippy.toml disallows the std clock reads named in the record. On a paused
runtime the registry's send times move from real to virtual time, so every paused sample test
(the QFEX probe's, through the shim, and paradex_testnet_acceptance's) is rerun and the PR body
says it changes the send times FBC-9sk2's owner run records.

**Done when:** crates/fbc-live/tests/link_clock.rs shows, on a paused runtime against the conformance stub, a
send timed at ExecOrders::now() on the session's stamps (also for a link built after the
session's clock), and a second clock noted as a Problem with its cancel still sent;
tests/replay_clock.rs shows two closed-loop replays through a Link giving identical send times
and notes; fbc-runtime's tests show now() equal to the next stamp and shares_clock true and
false; clippy fails a direct std clock read in fbc-live; scripts/check.sh passes.

#### FBC-21g6 fbc-live: FBC-aoh5's classifier of cancels not ours (not_ours), classifying only, with the link's sticky cancels_not_ours_seen — 2026-11-24 · f8dc5614

Fourth of FBC-bddu's PRs. Move testnet_quote's CancelsNotOurs into fbc_live::not_ours as the
owner chose on 2026-11-23: NotOursConfig::new(span, window) from the consumer (zero refused, no
default) and CancelsNotOurs telling the same event, the first of a window and a repeat, taking
now: MonoNs from its caller and reading no clock; the warning and the Stop stay with the
consumer. The link gains cancels_not_ours_seen(), set where Note::CancelNotOurs is pushed and
kept across Link::forget. testnet_quote keeps its texts and its EVENT_SPAN, built through the
library.

**Done when:** crates/fbc-live/tests/not_ours.rs holds the moved classifier test on MonoNs and a zero span or
window refused; a link test shows cancels_not_ours_seen() true after a cancel not ours and still
true after Link::forget; testnet_quote's stub tests of cancels not ours pass unchanged;
scripts/check.sh passes.

#### FBC-rq2l fbc-runtime md_journal a_frame_read_as_the_control_drops_is_journaled_but_reaches_no_codec flakes under coverage instrumentation — 2026-11-24 · d2b05ec2

Seen 2026-10-07 in CI run 37598252689 (PR #96, head 90fd357, a change only to fbc-venue-paradex): the coverage step (cargo llvm-cov, cargo test --tests --workspace) failed crates/fbc-runtime/tests/md_journal.rs a_frame_read_as_the_control_drops_is_journaled_but_reaches_no_codec: the test server panicked at tests/common/mod.rs:468 with Protocol(MissingConnectionUpgradeHeader), then 'the client closed the connection' at mod.rs:537. The plain cargo test step passed and a rerun of the failed job passed. Same class as FBC-ef84 (timing-sensitive socket test under instrumentation); it makes CI intermittently red on unrelated PRs.

**Done when:** Done when the test passes deterministically (no race between the client closing and the server's handshake read) across 50 consecutive runs under cargo llvm-cov, shown in the PR.

#### FBC-6r81 fbc-live: mark-aware sizing (0096, 0113), with fbc-core re-exporting rust_decimal::Decimal — 2026-11-24 · ca76eaa6

Sixth of FBC-bddu's PRs. fbc-core re-exports rust_decimal::Decimal, as the owner chose on
2026-11-23, so fbc-live keeps its three normal dependencies. fbc_live::sizing: cap_lots (with
the same results, converting by i64::try_from) and inventory_price moved from testnet.rs,
at_market, UsdCaps::new (positive, no ceiling) with caps_in_lots, admit_minimum (the minimum
from the consumer, as the spec's min_notional or its own reading; None or zero admits) and
admit_side, which leaves a side out above the resting cap, below the minimum at its price or at
the mark, or past the inventory cap judged at no less than the mark (LeftOut). The mark is the
consumer's argument; no venue is named. testnet_quote and testnet_trade keep their signatures
and texts, calling the library.

**Done when:** crates/fbc-live/tests/sizing.rs holds the moved sizing tests and one test per LeftOut, a side
refused at the mark alone, None and zero minimums, and at_market; testnet_quote's and
mainnet_smoke's sizing and cap tests pass unchanged; fbc-core's re-export is tested by a use in
fbc-live; scripts/check.sh passes.

#### FBC-132g fbc-live: the sweep of a market's orders of ours, with the rate hold and its resend, for Start, each reconnect and Stop — 2026-11-24 · 020e11eb

Fifth of FBC-bddu's PRs. fbc_live::sweep: RateHold::new(unstated wait) from the consumer (zero
refused), and Sweep for Start and after a reconnect (BeforePlaces: ended once every order of
ours on the market has ended and ExecOrders::may_place_on holds) and for Stop (AtStop: ended once
every order has ended and every request is answered, no refusal ending it early). It sends
fbc-oms's cancel_everything, or explicit cancels when fbc-oms builds no cancel-all or a cancel
not ours was seen, never an account cancel-all (0012), and sends a cancel refused for its rate
again after the venue's retry time or the consumer's wait (PR #158). It takes no timeout and
reads no clock. The link gains live_on(inst). testnet_quote's sweep and Stop delegate to it,
keeping Stop's order (kill switch, sweep, comparison, disarm).

**Done when:** crates/fbc-live/tests/sweep.rs, on the conformance toy against the stub on a paused clock,
shows a cancel-all or explicit cancels as fbc-oms and the link's flag decide and never an
account cancel-all; a resend after retry_after and after the consumer's wait; under BeforePlaces
AlreadyTerminal waiting, a rate refusal waiting for the resend, any other refusal failing, and
no end before may_place_on; a NotFound order left on fbc-oms's Unknown ladder keeping it
waiting; under AtStop an end with may_place_on false; testnet_quote's sweep, Stop and
rate-limited stub tests pass unchanged; scripts/check.sh passes.

#### FBC-rujq fbc-live: the positions comparison and its re-read rule (FBC-hpg6, 0094's condition), the read itself left to the consumer — 2026-11-25 · 29fec9c0

Seventh of FBC-bddu's PRs. fbc_live::positions: Reading, Verdict (with no Stop text), fills_in,
fill_seen, resync_disagreements (moved from testnet.rs, which re-exports it) and
PositionWatch::new(reread_after) from the consumer (zero refused), whose judge says Done or read
again at a time, taking times from its caller and reading no clock. The read stays the
consumer's: crates/fbc-examples/src/positions.rs keeps the Paradex GET /positions read, the
other-markets check, the POSITION lines, HAND_CHECK and the Stop text (a free function there).
No change in fbc-venue-paradex.

**Done when:** crates/fbc-live/tests/positions.rs covers Agrees, Cleared, Persists, an unread answer and the
re-read at its time; the samples' position stub tests in testnet_trade and testnet_quote pass
unchanged, their timing assertions included; scripts/check.sh passes.

#### FBC-bddu Promote the samples' order-safety glue into a library: ExecHandler-to-Registry link, the positions check, the Start sweep, mark-price sizing, the rate-limited cancel retry and the cancel-not-ours detection — 2026-11-25 · 39382aa1

Intent: the order-safety glue that makes the samples safe on mainnet lives in crates/fbc-examples, which is not a library (its lib target stays empty; the samples include these files by path). chaiwala-rs, a 24/7 live consumer, would have to re-build each piece and could miss one. The pieces, as on main aa819b77:

- crates/fbc-examples/src/link.rs: the ExecHandler to fbc-oms Registry glue (outcomes, order events and fills routed to the registry by request and item). Every sample that trades includes it by path, in its example and its test: testnet_trade, testnet_quote, mainnet_smoke, paradex_testnet_acceptance and qfex_preprod_probe.
- crates/fbc-examples/src/positions.rs: the GET /positions check after the first fill and at Stop, re-read once on a mismatch, Stop on a confirmed one, and the other-markets check (FBC-hpg6, the owner's condition in decision 0094).
- The Start sweep in testnet_quote (Driver::sweep): cancel what rests on the market and wait until it ended before placing.
- Mark-price sizing (decision 0096): a side whose size at the MARK is below the minimum notional is left out, and the inventory cap is judged at no less than the mark.
- The rate-limited cancel retry (PR #158, FBC-tyft): sweep and Stop cancels refused for the rate budget are sent again after the venue's retry time.
- FBC-aoh5's detection of a cancel of our order we did not send (another program on the account), landed in PR #159: warn once, Stop on a repeat.

Scope: move them into a library crate the consumer depends on (which crate, new or existing, is fixed in a new decision record), keeping their behaviour and tests; the samples then use the library. In scope too: link.rs's clock. It stamps from std Instant and SystemTime, not the shard's IngestClock, whose now is pub(crate) in fbc-runtime today, so the record also says where the library link's time comes from. No venue-specific branching outside the venue crate (decision 0096's reason): Paradex-specific reads stay behind fbc-venue-paradex's API. No defaults for any bound (0009). Credentials never printed or kept. Not in v0.0.7 (the owner named the v0.0.7 lanes); it blocks the v0.0.8 live-ready release.

Serves BT-402. Decisions: 0001, 0005, 0009, 0094, 0096.


**Done when:** Done when a decision record names the crate that holds them and where the library link's clock
comes from (FBC-h64h's); the link glue, the GET /positions comparison and its re-read rule
(FBC-hpg6; the read itself stays the consumer's, as the owner's answers of 2026-11-17, "the
positions comparison", and 2026-11-23, a follow-up ticket for the read, decide), the Start sweep,
mark-price sizing (decision 0096), the rate-limited cancel retry (PR #158) and FBC-aoh5's
cancel-not-ours detection are public in that library with their tests moved or kept passing
there, through the slice tickets FBC-h64h, FBC-umqi, FBC-y7lq, FBC-21g6, FBC-132g, FBC-6r81 and
FBC-rujq, each landed; and every sample that included src/link.rs by path (testnet_trade,
testnet_quote, mainnet_smoke, paradex_testnet_acceptance and qfex_preprod_probe, examples and
tests) uses the library, the re-export shim at crates/fbc-examples/src/link.rs that the earlier
slices keep for the QFEX probe deleted by this ticket's own commit, the last.

#### FBC-1awz fbc-live: 0094's stream check and the cumulative-fill check (testnet_quote's unreconciled) move into the library — 2026-11-25 · f1b87c3b

Record 0155 leaves out testnet_quote's unreconciled: it holds planning while a position the
venue's stream reports differs from the inventory (0094's condition) or an order's cumulative
fill on an order event is above the fills read (Codex r4244080127 and r4244145969 on PR #149),
and Stops after the step timeout. The 24/7 consumer needs the same check. This ticket moves the
check into fbc-live as a piece that reports and holds no clock (the consumer's step timeout and
its Stop stay the consumer's, as 0155 keeps every reaction), and testnet_quote calls it.
Decisions: 0094, 0155.

**Done when:** crates/fbc-live/tests/ show the check reporting a differing streamed position and a cumulative
fill above the fills read, and clearing once they agree, reading no clock; testnet_quote's stub
tests of unreconciled pass unchanged; scripts/check.sh passes.

#### FBC-mu68 Link: drop a request's items once every item is answered, outcome_of still answering — 2026-11-25 · b21b55b4

Split from FBC-6pdo (found building FBC-elg7, testnet_quote, PR #149), which
keeps the Registry half. The examples' Link (crates/fbc-examples/src/link.rs,
or wherever FBC-bddu moves it) keeps the items of every request it submitted
(its sent map) so later outcomes route. Link::release drops a request's items,
and testnet_quote calls it for the requests it has answered, but nothing drops
them once every item is answered: testnet_trade and the acceptance run never
call release, so a long-running driver's sent map grows without bound.

Drop a request's items once every item is answered, keeping only the outcome
the driver reads through outcome_of until it is read. Do it wherever link.rs
lives once FBC-bddu has moved it, which blocks this ticket.


**Done when:** Done when a test where link.rs lives shows a request's items dropped once
every item is answered, requests_held falling to 0 with no call to release,
and outcome_of still answering the driver for that request.

#### FBC-2dr2 fbc-live: Link::fill_refusals is bounded or forgotten, so a 24/7 consumer's link does not keep every refused fill for life — 2026-11-25 · 0b53a992

Record 0155's Consequences: the link keeps for life each fill its ledger refused for its time
(Link::fill_refusals). A consumer that runs for days grows it without bound. This ticket bounds
it by a count from the consumer's configuration (no default, 0009) or lets the consumer take it,
as Link::forget takes notes. Decisions: 0009, 0155.

**Done when:** A test in crates/fbc-live/tests/ shows fill_refusals holding no more than the consumer's bound,
or emptied when the consumer takes it, with no refusal lost before it is read; a zero bound
refused if it is a bound; scripts/check.sh passes.

#### FBC-o0f0 fbc-live: the link passes each send receipt's placement nonces to Registry::placement_nonce_used — 2026-11-25 · 40f93735

Record 0155's Consequences: the link records no placement nonce, which a venue that cancels by
nonce needs. fbc-oms keeps Registry::placement_nonce_used for it. This ticket makes
Link::on_submitted pass each sent place's nonces from its receipt to the registry, so a cancel by
placement nonce can be built. Decisions: 0057, 0155.

**Done when:** A test in crates/fbc-live/tests/ on the conformance toy shows a place's nonce from its receipt
recorded in the registry once the session reports it sent, and none for a place not sent;
scripts/check.sh passes.

#### FBC-2cv0 Link: the samples' glue queries an unprotected or Unknown order and runs fbc-oms's Unknown ladder, now that FBC-m8vm built the order query — 2026-11-25 · 00c61000

Found reading the glue for FBC-bddu. FBC-m8vm (decision 0081) is closed: an
order query may go through the order-entry session as one HTTP request, so
Paradex's REST order query can run fbc-oms's Unknown ladder. The samples' glue
(crates/fbc-examples/src/link.rs, or wherever FBC-bddu moves it) still never
queries an order:
- An unprotected order (decision 0080) that the registry holds ended or not at
  all is not queried, so its market stays held. The comments in link.rs that
  say no order query is built because FBC-m8vm is unbuilt (the module docs on
  unprotected orders, and the text of the note on_unprotected leaves) are
  stale.
- An order gone Unknown is not queried either: testnet_quote Stops on any
  Unknown order rather than running fbc-oms's Unknown ladder (0005 I5 and I9)
  on the consumer's timer with its LadderConfig.

Build the order query into the glue: an unprotected order the registry does
not hold open, and an Unknown one, queried by a declared reference through the
session's ExecOrders, the answer routed back to the registry, and the Unknown
ladder run on the consumer's timer, with the stale comments corrected. Blocked
by FBC-bddu, which moves link.rs into the library. Decisions: 0005, 0080,
0081, 0109.


**Done when:** Done when tests where link.rs lives show an unprotected order the registry
holds ended or not at all queried, and its market released once the answer
shows it ended; an Unknown order queried and resolved by the answer through
fbc-oms's Unknown ladder rather than a Stop; and no comment in the glue still
says FBC-m8vm is unbuilt.

#### FBC-6pdo fbc-oms: a long-running consumer's Registry keeps every terminal order — 2026-11-26 · cc55a366

Found building FBC-elg7 (testnet_quote, PR #149). The Registry's orders map
and its venue-id index (crates/fbc-oms/src/registry.rs) keep every order
record, terminal ones included, for the life of the registry. A quoting loop
that requotes every second for a day places ~2 orders per requote, so they
grow without bound (tens of MB a day), and any registry walk over all orders,
the cap check's sum over a side's orders included, grows with them. Deferred
per the owner's triage (beyond FBC-elg7's done line).

This ticket is the Registry half. The examples' Link half (drop a request's
items once every item is answered, outcome_of still answering) is FBC-mu68,
done wherever FBC-bddu moves link.rs.

Liveness and memory, and safety too: on main, order state and the caps read
terminal records, so a bound must forget only what none of these reads.
- The inventory cap counts a terminal order's reported, uncounted fills (its
  venue count above its counted fills).
- A late fill by client id of an order the registry does not hold goes through
  the seed's placement as an unheld order (0055). On a venue whose snapshot
  reads are separate (Paradex, QFEX) that leaves the market's position unknown
  for the rest of the process; on a one-read venue it could be held in the
  snapshot and never counted.
- A fill naming only a venue id of a forgotten order is Unattributed and
  enters the foreign view.
- 0108 item 1 re-registers a Lost order a snapshot shows open, from its
  record.
- The planner needs to see a crossing order it placed end NotSent to re-arm
  that attempt.
Which terminal orders may be forgotten, under what consumer bound, and what a
late event naming a forgotten order does, is a decision record the owner
approves. Decisions: 0005, 0055, 0108.


**Done when:** Done when a test shows a Registry that applied N terminal orders and a
terminal-order retention bound (by count or age, from consumer config, no
default) holds at most the bound, never forgetting a non-terminal order or one
a pending outcome may still name.

#### FBC-7793 fbc-oms: a place or amend is refused on a seeded market while an open order not ours that the caps do not count rests there (FBC-5orj's residual) — 2026-11-27 · 3fd06420

Discovered while building FBC-5orj (its record, in PR #290). That record refuses to seed a market while
a trustworthy resync shows an open order with no client id that the registry does not hold, so
such an order cannot be left out of the caps at the seed. Two cases remain that neither cap
counts (0005's I6 and the resting cap), which that record states as residuals:
- on a market already seeded, an open order with no client id that a later snapshot or a live
  order event shows (an order placed in the venue's UI during a run, say): it is reported and put
  in the view of orders not ours, and nothing else; FBC-5orj's
  on_a_seeded_market_an_open_order_without_a_client_id_is_reported_and_not_counted shows a place
  of the whole inventory cap still admitted beside it;
- on any market, an open order under another namespace's or a non-canonical client id.
The fix FBC-5orj's review recommends: while the registry's view of orders not ours holds an open
order on a market (no client id, and decide whether a foreign or non-canonical one too), refuse
places and amends there, a cancel and the owner's Exit reducing orders still allowed, and lift
the refusal at the first trustworthy resync or terminal event that shows it gone. In the same
ticket, establish from a capture or the venue's documentation whether a Paradex UI order carries
a client_id: the Paradex decoder reads only an absent or empty client id as none, so a UI order
with any client id would be non-canonical, not "no client id". Needs a decision record
augmenting FBC-5orj's record (PR #290), and 0052 if it changes what the pre-trade caps judge. Decisions: 0005, 0012, 0013, 0052, 0055, 0094, and FBC-5orj's record once it lands.

**Done when:** A decision record states the rule and the Paradex UI client-id finding; tests in
crates/fbc-oms/tests/ show, on a seeded market, a place and an amend refused while the view of
orders not ours holds an open order of the kinds the record names, a cancel and an Exit reducing
order still built, and the refusal lifted once a trustworthy resync or a terminal event shows the
order gone; scripts/check.sh passes.

#### FBC-yepi Decision: the QFEX probe may run beside a subaccount of the user its configuration does not name, on the owner's confirmation that it is idle (amending 0144 item 2), and the probe's report says so — 2026-11-29 · 8c04bad3

Intent: let the owner run the QFEX probe while the QFEX user has a subaccount that the probe's
configuration does not name. Today every probe run rests on the owner confirming that no such
subaccount exists (decision 0144 item 2; 0146 item 3 for the liveness hold; 0148 item 6 for the
place stages), because the probe's keys cannot list subaccounts. Where the user has such a
subaccount, FBC-9sk2's production run cannot be made under those records as written.

A decision record amending 0144 item 2, and the records that cite it, admits such a subaccount on
the owner's own confirmation, as `--sole-trader` already rests on it: before the run and through
it, nothing connects to or trades on that subaccount, and it holds no open order and no TWAP. The
record says whether it must also hold no position, and whether the owner's confirmation is a flag
the probe requires. The probe never reads, arms or places on it.

The probe's report, evidence, `--help` text and the examples' README then state that condition
in place of "the user has no other subaccount", as a condition of the run the probe cannot check.

Out of scope: reading the unnamed subaccount with a key of its own (a stronger option the owner
did not choose), and any change to which accounts the place stages run on.

Decisions: 0132, 0144, 0146, 0148, 0151.


**Done when:** The new decision record lands with Status: accepted, byte for byte as the owner approved its
text, with its index line. The probe's report and evidence (stage one, the liveness hold and the
place stages), its --help text and crates/fbc-examples/README.md state the record's condition on
a subaccount the configuration does not name in place of the confirmation that none exists, and
a test in crates/fbc-examples/tests/ (tests/qfex_preprod_probe.rs or a file it declares by path)
asserts the new text for each run kind and that the old text is gone. scripts/check.sh passes.

#### FBC-ai32 fbc-runtime: the order-entry session's silence alarm, and rotation before a venue's order-entry connection lifetime — 2026-11-29 · 4b2b0634

Intent: FBC-bnl gave the order-entry session the codec's HTTP requests, timers and a timer-driven keepalive, but not what 0033 gives the market-data session besides its keepalive: a silence window after which a stream that has heard nothing is reported and reconnected, and rotation before the venue's connection lifetime. MdCaps carries max_conn_lifetime; ExecCaps carries none, so a venue whose order-entry connections expire cannot say so yet.

Scope in crates/fbc-runtime (and fbc-core if ExecCaps grows a lifetime, which needs its own record per 0003): the consumer's Liveness on ExecSessionConfig; a silent order-entry epoch ended as a drop, the handler told, and the next epoch paced; rotation where the venue declares a lifetime. Decide in a new record what the handler is told of a silence (no MdEvent::Health exists for order entry).
Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack).

Serves BT-402. Decisions: 0033, 0053, 0056, 0115.

**Done when:** Done when tests in crates/fbc-runtime/tests/ show an order-entry session whose stream hears nothing within the consumer's silence window end that epoch as a drop and reconnect through the pacing, and one whose venue declares an order-entry connection lifetime rotate before it.

#### FBC-vkju fbc-oms: an instrument cancel-all authorized before an order-entry epoch's end and submitted after the next authentication passes check_at_submit before the resync — 2026-11-30 · 975dc66b

Split from FBC-9svb (Reviewer B RB93-1 on PR #93, FBC-gzm). FBC-9svb clears
the foreign view at each order-entry epoch end, so a cancel_everything built
after the end and before a trustworthy resync requested after it is Explicit
with NotViewed. That leaves an instrument cancel-all already authorized: at
submit it is guarded only by its market's lease and foreign-seen counters
(0060's I7 inputs), so one authorized before an epoch's end and submitted
after the next authentication passes check_at_submit before that epoch's
resync, and can reach a foreign order placed while the private stream was down
(0005 I4/I7, 0012). A command queued in the ended epoch is already
NotSent(Disconnected); the case is one the consumer holds across the
reconnect and submits after it.

Closing it changes 0060's ForeignSeen inputs (for example, an epoch end
advancing the foreign-seen counter of every market already watched, so an
instrument cancel-all authorized before it is refused at submit), which needs
a short decision record augmenting 0060. It builds on FBC-9svb's epoch-end
call. Decisions: 0005, 0012, 0060.


**Done when:** Done when a decision record augmenting 0060 says how an order-entry epoch's
end voids an instrument cancel-all already authorized, and tests in
crates/fbc-oms/tests/ show, with the exclusive lease held, an instrument
cancel-all authorized before an epoch end refused at check_at_submit after
that end, and one authorized after a trustworthy resync requested after the
end passing it.

#### FBC-qc6y QFEX probe: judge trades since an order's send by trade ids new since a read before its session (production ignores start_ts), and read historic-orders as QFEX accepts it — 2026-11-30 · 7fc493e9

FBC-9sk2's first production run of the place stages stopped DropFailed after drop session one, though every named account read flat with no open order before and after it and no trade named X. Two of the probe's history reads met QFEX production as it behaves, not as its docs describe:

1. get_user_trades ignored start_ts. The probe asked for the trades since X's send (start_ts, integer Unix seconds, as QFEX's get_user_trades page documents the filter), and QFEX answered with the account's earlier trades, none naming X. Its rows carry no timestamp (the members read were aggressor_side, fee, order_id, order_type, price, quantity, side, symbol, tif and trade_id), so the probe cannot filter them by time itself. Every such row counted as a trade since X's send naming another order, which stops the run (DropFailed after drop session one; the same rule judges Y, the crossing post-only and the taker IOC later).

2. GET /user/historic-orders answered HTTP 400. The owner's read-only check of the endpoint (2026-11-30) found why: QFEX keeps only an account's latest 1000 historic orders, and refuses any page at offset 1000 or beyond with HTTP 400, title "Bad Request", detail "historic orders are limited to the latest 1000 rows". The probe's first page (?limit=1000&offset=0) came back full, so it asked for offset=1000. The same check showed the endpoint's documented `start` filter (an RFC 3339 date-time) honoured: from an hour before, the page held the run's one order; from the moment of the request, none. A page's `count` is the rows on that page, not a total.

Wanted, in crates/fbc-examples/examples/qfex_preprod_probe (decisions 0132 items 4 and 7, 0151 items 9 and 13):
- Judge "since an order's send" by the trade ids a whole get_user_trades read taken just before that order's session did not list, never by start_ts alone; a row with no trade_id counts as new (fail closed). Keep reading trades whole, and keep every stop the rows now raise for a row naming another order or none.
- Read GET /user/historic-orders with `start` set to a time at or before the run's first send (RFC 3339), so its pages hold only the run's orders, and never ask for a page at offset 1000 or beyond: a full page there leaves the read not whole, as a read cut short is today. Print QFEX's error for a refused historic-orders read (its title and detail, ids blanked) to the terminal only, never into the report, the evidence or a slice.
- The QFEX-shaped stub model gains knobs for a get_user_trades that ignores start_ts and answers earlier trades, and for historic orders capped at the latest 1000 rows (a page at offset 1000 or beyond answered HTTP 400 with QFEX's error body) that honours `start`.

Out of scope, for its own ticket if the codec needs it: the order-entry codec's resync also reads get_user_trades from a start time (FBC-jxau) for replayed fills; on production that read would return the account's earlier trades too.

Decisions: 0132, 0151.

**Done when:** Done when tests in crates/fbc-examples/tests/qfex_preprod_probe/ show, against the stub model answering get_user_trades with earlier trades whatever start_ts says: a drop test whose orders did not trade passes with no DropFailed; a trade new since the read before the session that names another order or none still stops the run as today; a row with no trade_id counts as new; and a refused historic-orders read prints QFEX's error title and detail to standard output with ids blanked and writes none of it to the report, the evidence or a slice. Against the stub model's 1000-row cap, an account with more than 1000 earlier historic orders still has X and Y judged on historic orders, read with `start` and never at offset 1000 or beyond.

#### FBC-wwoo QFEX probe: re-read GET /user/historic-orders until it lists the orders it judges, within a bound, since QFEX's history lags its cancels — 2026-11-30 · 7a6bc78b

FBC-9sk2's third production run of the place stages (2026-11-30, with FBC-qc6y's fix) got through both drop sessions: the graceful close cancelled X, the abrupt drop's cancel took Y, both were absent from get_user_orders 1.4 s after the drop, and no trade named either. The run still stopped DropFailed, on 0151 item 13's last condition alone: GET /user/historic-orders listed neither X nor Y. The read was whole (no 400) and its start filter was right. The owner's read-only check about three minutes later found both orders listed, CANCELLED and NOT_FILLED, with client_order_id in our UUID form, through the same start filter and without one. So QFEX's order history lags its cancels: X, cancelled by the graceful close, was still not listed by the read after the drop, at least 13 s after its cancel.

Wanted, in crates/fbc-examples/examples/qfex_preprod_probe (decisions 0132 items 4 and 7, 0151 items 4 and 13): where a GET /user/historic-orders read judges or reports orders of ours (the reads after drop session one and after the drop, and the taker IOC's), re-read it at a bounded cadence until it lists every order it is read for, or a bound the owner sets runs out; then judge it as today, an order not listed by then failing the verdict as now. Record how long each order took to be listed, as a measured item of the report and the evidence (a fence met, never a time of day), since it is the lag FBC-dyo3's resync would meet. Each re-read is charged and refused as the read is today, and a provider rate refusal or Ctrl-C during the wait is a stop as there. The stub model gains a knob listing an order on historic orders only some time after it ended.

Decisions: 0132, 0151.

**Done when:** Done when tests in crates/fbc-examples/tests/qfex_preprod_probe/ show, against the stub model listing an ended order on historic orders only after a lag: a drop test whose orders are listed within the bound passes, its report giving each order's lag as a fence met; one whose orders are never listed within the bound still fails DropFailed as today; and the taker IOC's historic read waits the same way. Each test fails with its change reverted on a scratch copy.

#### FBC-erp4 QFEX probe: the crossing post-only priced --cross-through-bps through the far touch, its fill told maker from taker — 2026-12-01 · 8cf9d6e9

FBC-9sk2's fourth production run of the place stages (2026-12-01) was the first with FBC-wwoo's fix. It passed the drop test on both named accounts and opened the exact-echo gate (an ACK echoed our client id byte for byte).

**What stopped it.** Stage two's crossing post-only on the primary account was priced at exactly the far touch (`market::far_touch`).
- QFEX acknowledged it at the price sent, about 120 ms after its send.
- It did not cross on arrival. It rested, and an order on the other side filled it as a maker 155 ms after its ACK (the fill's `aggressor_side` was the other side).
- The probe stopped `UnexpectedFill`, as 0151 item 9 says. It flattened with one reducing IOC, read flat, and wrote its marker.
- Its report says the order "crossed and traded", which the fill's `aggressor_side` contradicts.

**Why it rested.** Decision 0132 item 7 calls for a post-only "priced through the touch", and 0148 items 2 and 7 say "the post-only through the touch". The probe priced it at the far touch, so a quote moved away before the order arrived leaves it not crossing. On QFEX, makers move freely while takers are held 500 ms, so the far touch read moments before the send can be gone at arrival.

**The change** (probe only):
- **A new flag, `--cross-through-bps`:** required with `--place-stages`, positive and at most `--flatten-cap-bps`. It's refused naming the flag, never its value, when out of range, given twice or given without `--place-stages`, as the other place-stage flags are.
- **The crossing post-only's price:** `--cross-through-bps` through the far touch (above the ask for a buy, below the bid for a sell). It's moved in whole ticks and snapped back toward the touch, as `market::flatten_price` is, so it's never further through than asked. The caps are judged at that price (`market::caps_admit`).
- **The taker IOC stays at the far touch,** since 0132 item 7 says "at the touch".
- **A fill of the crossing post-only is told by its `aggressor_side`:**
  - our side: it crossed and traded as a taker (QFEX let a crossing post-only take);
  - the other side: it rested, not crossing on arrival, then filled as a maker;
  - absent or unreadable: not known.
- **Each such fill still stops the run `UnexpectedFill`, flattened first** (0151 item 9). The report, the evidence and decision 0132's answer on how QFEX refuses a crossing post-only say which case it was.
- **Docs:** `--help`, the probe's doc comments, `crates/fbc-examples/README.md` (the flag in the place-stage command), and AGENTS.md's Layout section only.

Decisions: 0132 (item 7), 0148 (items 2 and 7), 0151 (item 9), 0113.


**Done when:** Done when tests in crates/fbc-examples/tests/qfex_preprod_probe/ and market.rs's unit tests show: the crossing post-only priced --cross-through-bps through the far touch, snapped toward it, never further through, for a buy and a sell; the flag required with --place-stages and refused at zero, above --flatten-cap-bps, given twice or without --place-stages, naming the flag; against the stub model, a crossing post-only priced through a touch that moved away before it arrived still refused as a crossing post-only; one that rests and is filled by an order on the other side reported as a maker fill, and one filled as aggressor reported as a taker fill, each still stopping UnexpectedFill after its flatten; and the taker IOC still at the far touch. Each test fails with its change reverted on a scratch copy.

#### FBC-9sk2 Owner-run QFEX place stages on production under 0148: the run on the primary and a subaccount, its report and three scrubbed fixture slices (0132) — 2026-12-01 · abec8b93

Intent: the owner's production run of the QFEX probe's place stages (decision 0132 items 4, 7 and 8, under decision 0148), once they are built. The build is carried by FBC-fqv5 (the decision record of the place stages' readings of 0132 and 0148) and the slices FBC-0lng, FBC-be57, FBC-oxjs, FBC-t45e, FBC-rpjn, FBC-c6kw, FBC-23ch, FBC-77r8, FBC-su9i, FBC-ou9g and FBC-4plj, one PR each. This ticket waits on FBC-4plj, which lifts the probe's loopback-only gate once every stop has landed. The ticket's notes (from FBC-blcw, FBC-5hif and decision 0148) stand, and the slices carry them.

The run: the owner runs qfex_preprod_probe --place-stages --production --sole-trader under decision 0148, with the owner present and a minimal balance on the accounts (0148 item 1; no amount is written here), on the primary account and a subaccount the configuration names, after the owner's steps of 0159 items 2 to 5 for every account of the QFEX user the credentials belong to, `--sole-trader` declaring items 2 to 4 as 0159 item 6 reads it. It runs the drop test, stage two and stage three on each named account in turn, and never lets an order of ours meet another of ours on any account (0148 item 6: QFEX's client agreement bars wash trading through one or more accounts). It writes a report, evidence, its journal (kept local) and the drop-production/, places-production/ and pages-production/ slices.

After the run: the owner reads every file (0148 item 10); the slices are then committed under fixtures/qfex/exec-recorded/, each with its README and report section, and a test in crates/venues/fbc-venue-qfex/tests/ holds each README to its evidence, as tests/hold_production.rs does. AGENTS.md's fixtures paragraph names the three directories as recorded, carrying no SYNTHETIC marker, as it names arm-production/ and hold-production/. Any stop is recorded; the stop marker is cleared only through --reconciled after the owner's reconciliation (0151 item 6).

Out of scope: pre-production. 0148 item 1 keeps it as 0132 has it, under which the place stages would list every account of the user (0132 item 7), a listing 0144 replaced for stage one only and no record decides for the place stages there. So the probe refuses --place-stages without --production; a record deciding that listing would come first.

Who acts: the owner runs the probe and reads every file; an agent commits the reviewed slices with the README test and the AGENTS.md line.

**Done when:** The owner's run of qfex_preprod_probe --place-stages --production --sole-trader under decision 0148, on the primary account and a subaccount, with the owner present and a minimal balance on the accounts, after the owner's steps of 0159 items 2 to 5 for every account of the QFEX user the credentials belong to, writes a report answering 0132's report list for both accounts and stating each session's and each read socket's provider rate refusals (0135 item 2).
fixtures/qfex/exec-recorded/drop-production/, places-production/ and pages-production/ hold the scrubbed slices, each with its README and report, committed after the owner read every file; they pass scripts/privacy-check.sh, and the journal stays local.
A test in crates/venues/fbc-venue-qfex/tests/ holds each README to its evidence, as tests/hold_production.rs does.
AGENTS.md's fixtures paragraph names drop-production/, places-production/ and pages-production/ as recorded, with no SYNTHETIC marker.
Any stop is recorded in the report, and its marker is cleared only through --reconciled after the owner's reconciliation.
scripts/check.sh passes.

#### FBC-jdj7 QFEX place settlement, fill timing and ExecCaps from the place stages' evidence, on pre-production or on production under 0148 — 2026-12-02 · a1463b2e

Once FBC-9sk2's place-stage captures exist, refine QFEX order entry from them (decision 0132, Consequences). Settle a place on the first order_response whose symbol and client_order_id exactly match it (0132 item 8) once captures show QFEX echoes a sent client id exactly on ACK: ACK, FILLED and the IOC statuses accept it with the order_id as its venue id, and the reject list mapped from QFEX's enums page is corrected from the captured rejects, the crossing post-only refusal included. Give replayed fills a matching-engine time once captures show the trade timestamp's kind and the same trade_id in fill_response and get_user_trades, and settle the FillKey. Size the place deadline's margin from the measured ACK time. Declare ExecCaps from the captures, each value citing a page or a captured fixture under fixtures/qfex/exec-recorded and 0054's conservative setting where both are silent: fee sign and currency through DecodeScope, cancel-on-disconnect scope, cid_echoed_on_events, and native modify only if the captures settle its quantity semantics. Then run the named conformance suite on the QFEX factory with an OrderEntryStub modelling QFEX's frames and a reject_coverage table from the captured rejects. The resync stays untrustworthy here; making it trustworthy is a later record on stage three's evidence (0132 item 5).


**Done when:** tests/exec_recorded.rs decodes every captured file under fixtures/qfex/exec-recorded to the expected events and outcomes, a place settling only on an exact client id and symbol match; tests/conformance.rs runs the named suite on the QFEX factory and every check passes; each ExecCaps value cites its page or fixture; scripts/check.sh passes.

#### FBC-aecm QFEX order-entry codec for a configuration with no probe mode, tested ahead of admission, for FBC-cnyh to wire into the production factory — 2026-12-02 · accc2447

Intent: on main, fbc-venue-qfex builds an order-entry codec only under a probe mode. exec_codec returns None for a configuration with no qfex.exec.mode (src/lib.rs), and QfexExec::probe refuses such a configuration (src/exec/mod.rs). FBC-cnyh's record flips the no-probe factory's caps to exec Some, but no ticket builds the codec those caps would describe, so they would claim order entry that no codec gives.

This ticket builds that codec, ahead of admission:
- A constructor for a configuration with no probe mode. It reuses the probe codec's authentication, its arm answered by its own echo, cancel settlement, private-frame decoding and resync (0132, 0147), and the place settlement, reject table and fill keys FBC-jdj7 lands.
- No probe-only fence. 0145's refusal of every place and 0148 item 4's minimum-size place fence apply only under production_probe and stay there; for a no-probe configuration, what the instrument lists (0136) and the caps decide what is refused.
- The factory keeps exec: None and builds no codec for a no-probe configuration until FBC-cnyh's record admits it. Until then the constructor is reached by tests alone.
- Every host guard of the probe modes stays as it is (0132 item 6, 0143 item 2).

Decisions: 0117, 0132, 0136, 0143, 0145, 0147, 0148.


**Done when:** fbc-venue-qfex tests build the codec from a configuration with no probe mode and run it against the conformance stub: authentication, the arm answered by its echo, a place settled as FBC-jdj7 settles it, a cancel by venue id, the resync's bracket, and a place above the instrument's minimum size refused by no place-stage fence. A test shows the factory still declares exec: None and builds no codec for a no-probe configuration. The probe modes' tests pass unchanged. scripts/check.sh passes.

#### FBC-evge fbc-venue-qfex: the order-entry codec's resync reads only the trades it needs on QFEX production, which ignores get_user_trades' start_ts — 2026-12-02 · 5c9ac275

Intent: the order-entry codec's resync (0132 item 5, FBC-jxau) reads get_user_trades from a start time for the fills of the orders it placed. FBC-9sk2's first production run (2026-11-30, recorded on FBC-aecm) showed QFEX production answering get_user_trades with the account's earlier trades whatever start_ts says, its rows carrying no timestamp. On production each resync would then page through the account's whole trade history until a short page, which can pass the resync's own deadline and end every epoch. FBC-qc6y fixed the probe's own reads; the codec's resync is unchanged, and FBC-aecm reuses it on loopback origins alone.

This ticket bounds the codec's trades read before FBC-cnyh admits it, for example by ending the read once a page holds no trade of an order the session placed, or by reading the placed orders' ends from GET /user/historic-orders, which honours its start filter and keeps only the latest 1000 orders. Changing 0132 item 5's reads needs a record: one of its own, or FBC-cnyh's.

Decisions: 0132.

**Done when:** fbc-venue-qfex tests run the codec with no probe mode against a stub answering get_user_trades as QFEX production did (earlier trades whatever start_ts says, no timestamp on a row) and honouring order_id and the offset as QFEX documents: the resync reads trades only by order_id for the orders the codec holds with a venue id, ends within its own deadline, replays every fill the history lists of each such order, and replays none of an order it did not place. Variants in which the stub ignores order_id or the offset end the epoch with no place written. An order whose FILLED came before its fill_response, the connection dropping between them, has its fill replayed by the next resync (decision 0164 item 3). The same production-shaped stub under preprod_probe shows today's read passing its deadline. The probe modes' tests pass unchanged, and tests/unprobed.rs's parity test holds the two codecs alike up to the second epoch's orders page and record 0164's read after it. Record 0164 lands in the change. scripts/check.sh passes.

#### FBC-cz6w QFEX probe: a read-only step sending decision 0164 item 5's per-order get_user_trades read and reporting item 11's counts — 2026-12-03 · f7cbeb44

Intent: decision 0164 item 11 lets FBC-cnyh admit the codec's per-order trades read on production only once an owner-run, read-only capture has sent exactly 0164 item 5's request on a socket that never arms. This ticket builds that step in qfex_preprod_probe; the owner runs it under the next ticket.

The step, under --production alone:
- runs after the named accounts' reads, on a trade socket that authenticates and never arms, and places nothing;
- reads each named account's whole trade history as FBC-qc6y's read does, under FBC-8o7a's cuts, keeping the distinct order ids in memory up to a number a required flag sets;
- for each such order, sends 0164 item 5's request, its body written by the codec's own function, at the configured page size and at a page size of 1, every frame charged to the shared limiter first;
- asks for an order id freshly minted and never placed.

Its report and evidence give counts only, never an id, price, size or amount: rows naming another order on a page asked by order_id; for each order, whether the trade ids asked by order_id equal those the whole read listed; at a page size of 1, on an order with two or more rows, whether each next offset gave a row no page before it gave, or that no order had two rows; whether the never-placed id gave an empty page; the answer's envelope; the most rows one page returned beside the limit asked. A provider rate refusal stops the step, as in every probe read.

Found designing FBC-evge (2026-12-03).

Decisions: 0132, 0164.

**Done when:** tests/qfex_preprod_probe in fbc-examples, against the QFEX model on the conformance stub, show the step: its frames byte-equal to the codec's body for the same order id and page; each count of decision 0164 item 11 reported, with a model honouring order_id and with knobs ignoring order_id, ignoring the offset, and answering the never-placed id with rows; no arm and no place sent; a rate refusal stopping it. The report holds no id, price, size or amount. The probe's other tests pass unchanged. scripts/check.sh passes.

#### FBC-uply QFEX probe test the_report_answers_each_item_for_both_accounts fails at some times of day: the mint is seeded from the wall clock — 2026-12-03 · a28590fc

`place_stages::the_report_answers_each_item_for_both_accounts` (crates/fbc-examples/tests/qfex_preprod_probe/place_stages.rs) asserts that decision 0132's answer on client ids says "decimal digits: echoed byte for byte by an ACK 0-9". But the probe's mint takes its floor from the run's start on the wall clock: `places::Mint::open` builds `CidMint::new(lease, persisted, 0, start)`. So the characters in the client ids the model acknowledges depend on when the test runs, and at some times one digit appears only in ids that no `ACK` echoed.

On FBC-9sk2's full check (2026-12-02), the test passed in the plain test pass and failed minutes later in the coverage pass. The answer said "echoed byte for byte by an ACK 0-4, 6-9; sent, not shown so 5". The check's coverage step then failed, since a failing test stops the coverage command. So the check can fail on any change, at a time of day, with no change to the probe.

The change: make the test independent of the wall clock. Either give the probe run in the test a fixed start, or assert the digit classes the run's own minted ids exercise, read from the ids it sent rather than fixed as 0-9. The probe itself does not change.

**Done when:** Done when `the_report_answers_each_item_for_both_accounts` passes whatever the wall clock reads. Show it with the start that failed and with several others: a fixed start in the test, or a loop over starts in a unit test of the assertion's input. Show also that reverting the fix makes the test fail at a start that drops a digit from the acknowledged ids. No other test changes.

#### FBC-zqae QFEX probe: three wording faults in run 5's output (the flatten line after the taker IOC, the taker IOC's ACK time, "shown resting") — 2026-12-03 · 507edefc

FBC-9sk2's fifth production run of the place stages (2026-12-01) passed, and its output shows three wording faults in the QFEX probe (crates/fbc-examples/examples/qfex_preprod_probe/). Each misdescribes what happened; none changes what the probe does.

1. **The flatten's console line after the taker IOC.** `Run::flatten` (stage.rs) always prints "FLATTEN on &lt;account&gt; (&lt;session&gt;): a fill of ours other than an expected one, while the session is open (0151 item 9)". After the taker IOC, the fill is the expected one: `taker::after_ioc` flattens a position the taker IOC's own fill moved off flat, and the run goes on once flat. The run's report says so correctly ("After the taker IOC's fill (decision 0132 item 7), expected, so it stops nothing once flat"). Only the console line is wrong.
2. **The taker IOC's time to its ACK.** The report's per-session line for the taker IOC (`places::placed_said`) says "from its send to its ACK not measured". Yet decision 0132's answer, read from the whole run's frames (`tee::Kept::ack_latencies`), measures every place that is not post-only, the taker IOCs among them. The taker path never sets its `XRun::ack_after`.
3. **"shown resting by an order event".** `places::placed_said` prints `XRun::acked` as "shown resting by an order event yes". For an order QFEX acknowledged and then ended at once, that reads as if it rested: the crossing post-only, which the console reports as "it does not rest", and the taker IOC. It is whether an order event acknowledged the order.

The change:
- The flatten's console line names why it runs: after the taker IOC, the taker IOC's expected fill; otherwise, a fill of ours other than an expected one.
- The taker IOC's per-session line gives its time from send to ACK as X's does.
- The wording says whether an order event acknowledged the order, not that it rested.

**Done when:** Done when tests in crates/fbc-examples/tests/qfex_preprod_probe/ show three things against the QFEX model:
- after the taker IOC fills, the flatten's console line names the taker IOC's expected fill, and after an unexpected fill it still names a fill of ours other than an expected one;
- the taker IOC's per-session report line gives a time from its send to its ACK, within the run-level range decision 0132's answer gives;
- no report line says an order that QFEX acknowledged and ended at once was shown resting.

Each test fails with its change reverted on a scratch copy. No existing test changes but where its expected text is the wording this ticket changes.

#### FBC-beva QFEX probe: prove the trades-by-order step redraws a never-placed id that the whole read names — 2026-12-03 · 4325f4da

The QFEX probe's read-only trades-by-order step (FBC-cz6w, Run::by_order_reads in crates/fbc-examples/examples/qfex_preprod_probe/stage.rs) asks one page for an order id never placed, which decision 0164 item 11 expects to come back empty. It makes that id from the run's nonce source and draws again while any row of the account's whole read names it (ignoring case), so an id the history lists is never sent as "never placed". No test makes a drawn id collide with a row, so a mutant that removes the redraw passes every test (the independent reviewer's mutation run on PR #319). A collision of random version-4 UUIDs is not expected in practice, and its rows would show in the report's count for the never-placed id; the gap is in the proof, not the run.

Decisions: 0164.

**Done when:** A test in crates/fbc-examples/tests/qfex_preprod_probe/by_order_run.rs, with a test-only hook (compiled into the test binary alone) that makes the step's first drawn never-placed id equal an order id the QFEX model's history lists, shows the page asked for the never-placed id names a different id that no row of the whole read names, and that the report's and the evidence's never-placed count are those of that id. The test fails when the redraw in Run::by_order_reads is removed.

#### FBC-qudu QFEX codec with no probe mode: a test hears the same fill_response twice and the order still goes owing on a short FILLED — 2026-12-03 · 3c758e16

Record 0164 item 2 has the codec with no probe mode credit each live fill_response's lots to its held order once per trade id (QfexExec::credit_fill in crates/venues/fbc-venue-qfex/src/exec/resync.rs keeps a credited set). No test hears the same fill_response twice, so a mutant that adds the lots again when the order already holds that trade id passes every test (the independent reviewer's mutation run on PR #318). Were QFEX to resend a fill_response, such a change would let a short order's lots heard live reach the filled part a FILLED stated, so the order would not be held owing (item 3) and its missed fill would not be read.

Decisions: 0164.

**Done when:** A test in crates/venues/fbc-venue-qfex/tests/unprobed_resync.rs, run live and replayed through run_twice_on on QfexExec::unprobed, hears one fill_response of an order twice (same trade_id), then a FILLED stating more than those lots and a drop before any other fill: the next resync asks that order's trades by order_id (the order is owing). The test fails when credit_fill adds a fill's lots for a trade id the order already holds.

#### FBC-pldq fbc-oms: a trustworthy resync restores the account's view only once it can show every order not ours placed while the private stream was down — 2026-12-03 · a204c71a

FBC-9svb restores the account's view with any trustworthy resync requested after the latest order-entry epoch end. A snapshot may miss an order sent within the venue's snapshot lag bound of its watermark (0109; Paradex declares 6 s). fbc-live's link takes the next epoch's resync as requested at its authentication, and Paradex's codec subscribes the private channels only once authenticated, so the new stream shows an order placed before then only once it changes. A cancel-all built after such a restore can reach an order not ours placed during the outage (0005 I7). The first view after a start has the same gap. Found on FBC-vkju's review; record 0161's Consequences, "The view's restore", and its owner choice on item 4, which leaves the restore rule to this ticket. Decisions: 0005, 0109, 0115.

**Done when:** Done when a decision record says which resync views the account's open orders after a start and after each order-entry epoch end, and tests show, on a venue whose snapshot lag bound is not zero, no instrument cancel-all built from a resync that may miss an order placed before the private stream was live.

#### FBC-0hkx Owner-run QFEX read-only capture on production of the per-order trades read (decision 0164 item 11): run FBC-cz6w's step, commit its report — 2026-12-03 · 259bb588

Intent: decision 0164 item 11 makes FBC-cnyh's admission of the codec's per-order trades read wait for an owner-run, read-only capture on production. The owner runs FBC-cz6w's step of qfex_preprod_probe under --production, as crates/fbc-examples/README.md will say: a trade socket that authenticates and never arms, no place, after the named accounts' reads, every client of every account of the user stopped as for the probe's other runs (0159). It reports counts only.

An agent then commits the run's report.md and evidence.json under fixtures/qfex/exec-recorded/trades-by-order-production/ with a README saying what each count of 0164 item 11 showed, once the owner has read every file (0143 item 4). The journal stays with the owner.

If the capture shows QFEX ignoring order_id or the offset, FBC-cnyh's record does not admit the read, and the gap is filed as a ticket of its own.

Decisions: 0132, 0143, 0159.

**Done when:** fixtures/qfex/exec-recorded/trades-by-order-production/ holds the run's report.md and evidence.json and a README naming each count decision 0164 item 11 asks for and what the run showed, with no id, price, size or amount; a test in fbc-venue-qfex holds the README to the evidence, as tests/hold_production.rs does for the hold. scripts/check.sh passes.

#### FBC-cnyh Decision: admit QFEX order entry on production from the place stages' evidence (either environment, 0148): a trustworthy resync with a measured snapshot_lag_bound, and ExecCaps on the production factory (0117, 0132) — 2026-12-04 · 58a91d9b

Intent: no ticket yet carries the record that lets QFEX trade on production. 0117 admits QFEX order entry only once its evidence exists. 0132 sets two gates, and both need a later record:
- Item 4 keeps production at `exec: None` until a record admits QFEX order entry under 0117 on the pre-production evidence, the drop test included.
- Item 5 needs a record making the resync trustworthy, on the evidence that item lists, before live QFEX trading.

This ticket is that record and its caps change, in one change, as FBC-2f7w did for Paradex (0094).

Once FBC-jdj7 has landed the place stages' evidence under fixtures/qfex/exec-recorded/ (FBC-l931's, FBC-291a's and FBC-9sk2's runs, on pre-production or on production under decision 0148; this record says which environment's evidence it rests on, which 0148 leaves to it):
1. A decision record, Status: proposed, for the owner's acceptance. It:
   - admits QFEX order entry on production under 0117. It names the evidence for each piece: the signer (FBC-77aa), outcomes and settlement (FBC-jxau, FBC-jdj7), cancel-on-disconnect (the drop test), the resync, the conformance suite, and charges and RateLimited replies (0123): the synthetic evidence 0135 item 2 accepts, the tests of FBC-bg3p, FBC-e5bd, FBC-ywjb, FBC-zeb0, FBC-blcw, FBC-jxau and FBC-p7rn, with any RateLimited that FBC-s5ox, or a ticket filed under its rule, has recorded by then judged against 0123 and 0126;
   - flips the resync to SnapshotSource::Trustworthy, with 0109's snapshot_lag_bound set from the measured lag, only where the evidence covers everything 0132 item 5 lists;
   - says so for any missing piece. Production then stays `exec: None`, unless the owner states a condition, as 0094 did for positions following fills;
   - states which of 0132's limits carry over to production: one order-entry connection per account with nothing else trading on it, 0121's AccountWideCodAuthority, and only the accounts the evidence covered;
   - states the readiness ceiling QFEX declares. Neither admission nor a ceiling above Readiness::Record waits on provider rate-limit evidence (0135 item 3); if a RateLimited recorded under 0135 item 2 reopens 0123's or 0126's model, the record also cites the record that answers it.
2. The code:
   - The production factory, with no probe mode (neither preprod_probe nor production_probe), declares the ExecCaps FBC-jdj7 set, Trustworthy with the measured snapshot_lag_bound, and the record's readiness ceiling.
   - A production configuration plans the private endpoint only on QFEX's documented production origins.
   - Each probe mode keeps its host guard (0132 item 6, 0143 item 2), and production_probe without 0148's key keeps 0145's refusal of places.
3. Out of scope:
   - A supervised production sample in fbc-examples, the counterpart of Paradex's FBC-tyft.
   - Admitting more than one account of a user. 0132 item 4 says that needs evidence of its own.

When this ticket lands, FBC-lqa8 closes superseded by it (0135 item 4). This ticket is never made a blocker of FBC-lqa8, and any ticket added as a blocker of FBC-lqa8 is added here too.

**Done when:** Decision record 0166 and its index line land under docs/decisions, citing each evidence file under fixtures/qfex/exec-recorded/ by path and the synthetic rate-limit tests 0135 item 2 names for charges and RateLimited replies, and quoting the owner's acceptance. fbc-venue-qfex tests hold the factory's caps under qfex.exec.mode = production_supervised, the mode 0166 adds (no probe mode), to the record: exec Some with the cited ExecCaps, SnapshotSource::Trustworthy with the 6 s snapshot_lag_bound the record sets, and Readiness::Record. A test plans the private endpoint under that mode only on QFEX's documented production origins or all-loopback origins (the offline stub), refusing every other origin. Tests hold 0166's three fences: one connection epoch per codec, an empty and flat start, and a cancel carrying no filled part. Both probe modes' host-guard tests still pass. scripts/check.sh passes. If the evidence does not support admission, done means the record states what is missing, production stays exec: None, and each gap is filed as its own ticket.

## v0.0.7 — 2026-10-19 (v0.0.6..f5dc5c5)

68 tickets, PRs #95 to #184, decision records 0078 to 0113. This release is the library's
stages 1 and 2 on the way to a consumer's model trading live on Paradex: fbc-oms's
price-capped crossing exits, level tags and removal reasons, the audit sink and orphan
handling; order-entry robustness (bounded queues, reconnect storm, snapshot-lag settle,
kernel-receive latency of protective cancels); the shard host, consumer inputs and consumer
journal records; and SimVenue standing in for Paradex, hosted by the runtime and replayed
closed-loop. Paradex's open-order snapshot is now trusted (0094). The owner cuts the tag;
agents never push a tag or create a GitHub release.

### Pin bump from v0.0.6

What a consumer meets when it moves its pin from v0.0.6 to v0.0.7, crate by crate.
"Required" means a new field or argument with no default (0009): the build breaks until the
consumer gives a value. The enums named under "new variants" are exhaustive, so a `match`
over one needs the new arms.

#### fbc-core

- **Required: `OrderCaps::snapshot_reads: SnapshotReads`** (`OneInstant` or `Separate`;
  FBC-k7t7, PR #156, decision 0095). A venue states whether its resync reads open orders and
  positions at one instant. On `Separate`, the resync's seed no longer places a fill by an
  order's shown cumulative fill; only a fill's arrival or matching-engine time places it.
  Paradex declares `Separate`.
- **Required: `OrderCaps::snapshot_lag_bound: Duration`** (FBC-i8lp, PR #181, decision 0109).
  How long the venue's open-order snapshot may lag its order stream. The Unknown ladder
  counts no absence of an order from a snapshot within this bound of the order's send,
  whatever the consumer's settle time. Paradex declares 6 s; its recorded runs saw up to
  3480 ms. Use zero for a snapshot the venue answers from its own state at once.
- **Required: `CancelOnDisconnect::PerConnection { covers_open_orders: bool }`** (FBC-nvxn,
  PR #127, decision 0080). Set it `true` only where a venue document says an accepted arm
  also covers orders already open. Paradex declares `false`.
- **New export:** `SnapshotReads`.
- **Codec contract, `ExecCodec` implementors** (FBC-m8vm, PR #130, decision 0081): an
  `Effect::Http` that carries an `rpc` and whose connection epoch ended before its result
  arrives goes to `on_rpc_timeout` at its deadline, not to `on_http`. `redact_inbound` is
  asked only about inputs of the epoch the codec serves (FBC-2pr, PR #115, decision 0078).

#### fbc-oms

- **Changed signature: `ExecutionPlanner::plan(desired, reg, venue: &PlanVenue<'_>, acct,
  mint, now)`** takes a `PlanVenue` where it took `&OrderCaps` (FBC-hht, PR #182, decision
  0111). `PlanVenue { caps, account_mode, market_mode, status, rates: RateView, batching:
  Batching }` has no default. A place or amend that the market's `TradingStatus` or a
  `VenueMode` refuses is never built; cancels always go. Normal commands stop at each
  `RateScope`'s safety floor; cancels and reducing orders never stop there.
  `Batching::Declared` packs places and cancels into batches within the venue's declared
  sizes; `Batching::One` keeps one order per command.
- **Batches in a plan** (FBC-hht, decision 0111): under `Batching::Declared`, a `Planned` can
  be a batch place or a cancel-many. Its further orders are `Planned::more_items:
  Vec<BatchItem>` (`Planned::cids()` lists every one). Report each item: a cancel-many item's
  send with `Registry::cancel_sent`, and a batch item's outcome with `Registry::on_outcome`.
- **Required: `DesiredQuote::tag: u16`** (FBC-s6fp, PR #163, decision 0098). This is the
  consumer's opaque tag for the level's order. It is copied onto the level's places and
  amends (`Planned::tag`), kept on the order (`OrderRecord::tag`) and carried on audit
  verdicts.
- **Required: `DesiredQuote::reduce_fallback: ReduceFallback`** (`EmulateReduceOnly` or
  `KeepReduceOnly`; FBC-01w, PR #167, decision 0106). This is what a post-only, reduce-only
  quote becomes on a venue that refuses the two flags together. Each fallback the planner
  applies is reported in `Planned::downgrades` (`Downgrade`). New:
  `ExecutionPlanner::on_fill(reg, caps, acct, market)` re-checks emulated reduce-only orders
  after a fill and cancels any that would overshoot. With `EmulateReduceOnly` on a venue
  that refuses the pair, call it after every fill on the market and every order update that
  reports one, and submit the `Plan` it returns as you do a pass's; otherwise a fill between
  passes can leave an emulated order able to take the position past zero (decision 0106).
- **Removal reasons** (FBC-s6fp, decision 0098): `DesiredBook::with_removal`, `set_removal`
  and `removal` give each side an optional reason. A cancel of a level the book no longer
  wants carries its side's reason (`Planned::removal`, `OrderRecord::removal`).
- **Crossing exits** (FBC-7aw4, PR #180, decision 0110): `DesiredBook::with_crossing`,
  `set_crossing` and `crossing` take `CrossingIntent { cap, qty, tag, attempt }`. The planner
  plans one reduce-only order at `cap`, as an IOC where the venue takes IOC with reduce-only
  and otherwise as a synthetic IOC (a GTC limit at `cap` followed by its cancel). It sizes the
  order so the position never crosses zero, and plans at most one order per `attempt`. That
  order's level is `CROSSING_LEVEL`. `Planned`, `BatchItem`, `Held` and `Refused` gain a
  `crossing: bool` field.
- **New fields on planner outputs:** `Planned { crossing, tag, removal, downgrades,
  more_items }`, `Held::crossing` and `Refused::crossing`. Code that builds these structs by
  name, in tests for example, must set the new fields.
- **New variants:** `PlanRefusal::{NoRoomToReduce, ReduceOnlyUnsupported, NoSyntheticIoc,
  StaleAttempt, AwaitsEmulatedCancel, Status, VenueMode, RateFloor}` (FBC-01w, FBC-7aw4,
  FBC-hht); `HeldReason::Crossing` (FBC-7aw4); `OmsError::{NotIssued, AccountBound,
  OrphanCooldown}` (FBC-657c, FBC-0d9k, FBC-840); `IssueRefusal::{OtherRegistry,
  OtherAccount, Capped, OrphanCooldown, Released}` (FBC-0d9k, FBC-657c, FBC-840);
  `AmendRefusal::OrphanCooldown` (FBC-840).
- **Authorization binding** (FBC-0d9k, PR #133, decision 0082; FBC-657c, PR #137, decision
  0084): a command is authorized only by the registry that built it, for that registry's
  account (`Registry::bind_account`, `Registry::account`). A place, batch or amend is checked
  against the caps again when it is authorized, so a command retained while a fill moved the
  position is refused. A place that was built but not authorized is held. It is released by
  `Registry::place_not_submitted`, or by the registry's next mutating call once its
  `PermittedCommand` is dropped. An outcome reported for it while it is unissued is
  `OmsError::NotIssued`.
- **Orphans** (FBC-840, PR #171, decision 0108): a resync now registers open orders under our
  namespace that the registry does not hold, and names their markets in the new
  `ResyncReport::orphans: Vec<InstrumentId>`. On such a market the adding side stays
  suppressed until the consumer calls `Registry::cancel_orphans(market, &OrphanConfig, caps,
  now)` and the cooldown that call starts runs out (`Registry::end_orphan_cooldowns(now)`).
  A consumer that never calls `cancel_orphans` never adds on that market again.
  `OrphanConfig::new(cooldown, level_limit)` has no default and returns
  `Result<_, OrphanConfigError>`: it refuses a zero cooldown or level limit. The cancels go
  by explicit reference in a cancel-many (`OrphanPlan`, `OrphanCancels`). They escalate to an instrument
  cancel-all only under the kill switch's guard, and never to an account cancel-all.
- **Changed signature: `Registry::authorize(&mut self, acct, cmd)`** takes `&mut self` where
  it took `&self` (FBC-0d9k, PR #133, decision 0082): authorizing judges the command against
  the caps again, binds the registry's account and releases what a refused command reserved,
  so code that authorizes through a `&Registry` no longer compiles.
- **Changed signature: `Registry::on_query_answer(caps, answer, key)`** takes the venue's
  `&OrderCaps` (FBC-wua8, PR #134). The ladder uses it for amend-gives-new-id venues and for
  `snapshot_lag_bound` (FBC-i8lp; `LadderConfig::absence_settle(caps)`).
- **Audit sink** (FBC-cor, PR #161; 0005's I8 in its library form): a new `AuditSink` trait
  with `AuditEntry::{Received, Verdict}`, installed with `Registry::set_audit_sink`. Each raw
  order event goes to the sink in receive order, numbered, before it is applied, ignored ones
  included, and its verdict follows. Installing a sink is optional. The consumer owns its
  `order_audit` table and that table's schema (0001).
- **The inventory cap past its limit** (FBC-ugto, PR #183, decision 0112), with no API
  change: an order that carries the venue's reduce-only flag and strictly shrinks its side's
  worst case now passes the inventory cap, even when the position is still past the cap.
  Before, a position past the inventory cap plus the resting cap admitted no reducing order,
  so Flatten and the crossing exit could not bring it down. The resting cap still applies,
  so such a position comes down in orders the resting cap bounds. An order the OMS only
  classifies as reducing (`reducing` without the venue's flag) still passes only within the
  cap.
- **Unknown-ladder fixes** with no API change: FBC-e90m (PR #131), FBC-k2w9 (PR #132) and
  FBC-tjey (PR #146).

#### fbc-runtime

- **Required: `ExecSessionConfig::nonce_source: NonceSourceId`** (FBC-2pr, PR #115, decision
  0078). This names the nonce source the session's journal records each reservation against.
- **Required: `ExecSessionConfig::outbound: ReservedBound` and `ExecSessionConfig::in_flight:
  InFlight`** (FBC-hwn, PR #174, decision 0105). `ReservedBound::new(normal, reserve)` sets a
  Normal bound plus a Safety reserve and has no default; it returns `Result<_, BoundError>`
  and refuses a zero Normal bound or a sum that overflows. `InFlight::new(bound)` can be shared
  by every session of a venue. A submission past the bound is refused
  `SubmitRefusal::Backpressure { .. }` (new variant), which journals as
  `NotSent(Backpressure)`. Past the in-flight bound it is `NotSent(RateBudget)`. The consumer
  settles either one as a not-sent receipt. New `ExecCounters` fields:
  `unprotected_refusals`, `refused_redactions`, `backpressure_refusals` and
  `in_flight_refusals`.
- **Unprotected orders** (FBC-nvxn, PR #127, decision 0080; FBC-48j7, PR #140, decision 0088):
  an order resting from an earlier epoch holds its market's places and amends until the
  venue shows it ended, unless the venue declares `covers_open_orders`. New:
  `ExecHandler::on_unprotected` (default method), `ExecOrders::may_place_on` and
  `ExecOrders::unprotected`.
- **HTTP control commands** (FBC-m8vm, decision 0081): an order query or fee query can go as
  one HTTP request through the order-entry session. Paradex's REST order query runs the
  Unknown ladder this way.
- **Journaled request deadlines** (FBC-0hfl, PR #144, decision 0090): every
  `on_rpc_timeout` the session fires is journaled (journal format 7).
- **Shard host** (FBC-ct0, PR #164, decision 0100): `ShardHost`, `Member`, `Changed`,
  `Decide`, `Ladder`, `Unsubmitted` and `ShardError`. One loop runs a shard's sessions and
  writes a Cycle record per decide pass. It submits the consumer's ladder one command at a
  time and polls every session between two commands, so a protective cancel goes ahead of
  the rest of the ladder. Under the kill switch the remaining places and amends are left
  unwritten.
- **Consumer inputs and timers** (FBC-hvqi, PR #172, decision 0103): `ConsumerInputs`,
  `ConsumerInputsConfig { clock, capacity, timers }`, `InputSender`, `InputHandler`,
  `ConsumerInput`, `ConsumerTimers` (`arm` returns a `#[must_use]` `Result<(),
  ArmRefusal>`), `InputCounters`, `InputRefusal`, `InputsError` and `MAX_INPUT_CAPACITY`.
  Inputs enter through a bounded ring; a push into a full ring is refused and counted, and
  never blocks the shard. Each input is stamped with the next ingest sequence and journaled
  before the handler sees it. `MdReplay::set_inputs` hands inputs back in place on replay,
  and `MdReplayCounters` gains `inputs`.
- **In-process order entry** (FBC-6mf, PR #175, decision 0104): `ExecSession::in_process(..)`
  runs a session over an `InProcessStream` whose peer (`OrderEntryPeer`, `PeerFeed`) sees
  the codec's frames and the shard's market data in ingest order. SimVenue is that peer.
- **Closed-loop replay** (FBC-066n, PR #178, decision 0107): `ClosedLoop { clock, records,
  settle, stops }` and `ReplayFailure::{LiveClock, Journal(String), NotUtf8 { ingest_seq }}`. `IngestClock::replayed(wall)`
  and `IngestClock::is_replayed()` are new.
- **Tick-to-wire on order entry** (FBC-qfm, PR #177): `ExecHandler::on_tick_to_wire` (default
  method) reports each Safety write. A cancel that a market-data handler submits on a frame
  is measured from that frame's kernel receive time (Linux).
- **Undecodable input** (FBC-elg7, PR #149): `ExecHandler::on_decode_error(key)` (default
  method, a no-op) is called for each frame or HTTP answer of epoch `key` the codec could
  not decode, as it is read and before the next input; it is also counted in
  `ExecCounters::decode_errors`. Such an input may have held a fill, a position or an order
  event the consumer never sees. The default compiles silently, so a live consumer that
  trades on what it heard should override it to stop (or stop and resync) there.
- **Build guard** (FBC-8mv, PR #119, decision 0079): a build that links fbc-runtime with the
  `log` crate's `release_max_level_trace` feature fails to compile, because tungstenite logs
  each frame, the session token included, at TRACE.

#### fbc-journal

- **Format version 6 to 9; the reader reads 2 to 9.** Version 7 adds
  `Record::RpcTimeout { stamp, rpc }` (FBC-0hfl, decision 0090). Version 8 adds
  `Record::Consumer { at, kind, input, ingest_seq, bytes }`, the consumer's opaque records,
  written through the `JournalSink` in the shard's total order (FBC-hxkm, PR #170, decision
  0101). Its `ingest_seq: Option<u64>` is set only from version 9, which adds an input
  record's ingest sequence (FBC-hvqi, decision 0103); a version 8 record, and any record that
  is not an input, reads as `None`. A
  v0.0.6 reader refuses these journals and names the version, so tools that read v0.0.7
  journals must move their pin too. A `match` over `Record` needs the two new arms. Decoder
  replay skips consumer records whose `input` flag is false.

#### fbc-sim

- **The stream starts closed** (FBC-fji, PR #162, decision 0097): `SimEngine::open(now)` and
  `SimEngine::close(now, wall)` follow the host. A frame sent before `open`, or after
  `close`, is refused with `SimError::StreamClosed`. On `close`, the engine cancels what the
  stood-in venue cancels on a disconnect or a lapsed dead-man timer. A consumer that drives
  `SimEngine` directly must call `open` first.
- **Two-phase acknowledgement** (FBC-zr1, PR #165, decision 0099; FBC-2zxk, PR #168, decision
  0102): a two-phase venue's placement is answered provisionally, then final once its risk
  window passes, or refused by a risk reject the consumer configures
  (`SimEngine::risk_reject`, `RiskRefusal`). Amends are answered provisionally and settled by
  the amended order's event.
- **SimVenue for Paradex** (FBC-2zxk): SimVenue now stands in for Paradex. It places and fills
  under Paradex's declared `ExecCaps` and `MatchingCaps` where it used to refuse. The
  stand-in test lives in fbc-venue-paradex's tests, so fbc-sim depends on no venue crate.
- **Hosting** (FBC-6mf): `SimPeer` and `PeerCounters`, with `SimEngine::next_due` and
  `SimEngine::end_epoch`. The runtime hosts one SimVenue per bracket on one shard, each on its
  own simulated account.
- **New variants:** `SimError::{StreamClosed, StreamOpen, OutsideRiskWindow, ClientId}`.
- **Deterministic replay** (FBC-w9g, PR #176): recorded market data and a fixed command
  script give the same fills on every run.

#### fbc-conformance (venue adapter authors)

- **`Setup` gains `goldens`, `exec_stream`, `order_entry` and `bootstrap`** (FBC-onw, FBC-whw,
  FBC-3il, FBC-648o). The named suite gains signing_golden, legacy_symbols, fee_sign,
  liquidity_reported, position_signed, decoder_deterministic, encode_deterministic,
  ids_roundtrip, restart_cid, price_grid, continuity, subscriptions_idempotent,
  no_exch_ts_synthesized, book_channels, amend_ack, mixed_batch, unknown_on_timeout,
  resync_after_reconnect, two_phase_ack and reject_coverage (decisions 0083, 0085, 0087,
  0089). An adapter's `suite!` invocation runs them all.
- **New export:** `ConnectionsView` (`StubServer::connections_view`); `ConnRecord` gains
  `client_closed`.
- **New variants:** the fault script's `Step::{Barrier, CloseWith}` (FBC-3il, FBC-xx0).
- **Removed:** the conformance toy's `NoMd` (FBC-u1d, PR #95), now that the toy serves
  market data.
- **New fault scripts:** the 340-reconnect storm against an order-entry session (FBC-e5p),
  the order-lattice faults (FBC-6to) and id-less errors, an idle close and a journal-consumer
  stall (FBC-xx0).

#### fbc-venue-paradex

- **The snapshot is trustworthy** (FBC-2f7w, PR #155, decision 0094): a resync now seeds a
  Paradex market's position. Paradex also declares `snapshot_reads: Separate` (0095),
  `snapshot_lag_bound: 6 s` (0109) and `covers_open_orders: false` (0080).
- **Cancel reasons** (FBC-8xr, PR #153, decision 0093): `user_cancel_ws` and
  `user_cancel_batch_ws` decode as our own cancels (`Canceled(Requested)`).
  `cancel_on_disconnect` and an IOC's `REMAINING_IOC_CANCEL` get their own names. A
  price-band or minimum-size close refuses an IOC.
- **`ORDER_SIZE_BELOW_MIN`** is the common kind `MinNotional`, read by its code (FBC-tyft,
  PR #158, decision 0096).
- **`order.create_batch` sends a bare JSON array** (FBC-mu1o, PR #152). In v0.0.6 the batch
  was sent in a form that Paradex refused live on testnet.
- **Changed signature: `exec::decode_order_event(frame, scope, specs, seen: &mut
  ModifyRequests, sink)`** takes a new required `seen` argument between `specs` and `sink`
  (FBC-g3bw, PR #139, decision 0086). It holds the modify requests already reported, so a
  modify's `request_info` is news once; keep one `ModifyRequests` per order-entry codec,
  across its frames and connections.
- **New API:** the `discover` module (FBC-l5o, PR #125: `markets_url`, `markets_request`,
  `plan`, `decode_markets`, `parse_fbc_common_symbol`, `MARKETS_PATH`, `MARKETS_TAG`,
  `REQUIRED`); `ModifyRequests` and `MODIFY_OUTCOMES_HELD` (FBC-g3bw, PR #139, decision 0086;
  FBC-ypq9, PR #148, decision 0091).
- **Login and stream errors** (FBC-3f8z, PR #135; FBC-z5om, PR #126): a refused REST login
  is reported with its HTTP status and Paradex's error code and message, never the token,
  signature or key. An auth or subscribe reply that cannot be read closes the stream and
  asks for a reconnect.
- **Placement final phase** (FBC-6oj, PR #145, decision 0092): a Paradex placement's
  provisional acceptance is now followed by `Accepted { ack: Final }` once its order shows
  OPEN (or closed with a fill), or by an `ExecEvent::AsyncReject` of the place
  (`PostOnlyWouldCross` or `Other`) once it closes unfilled for any reason but a user cancel.
  A consumer on Paradex now meets both events.
- **Conformance:** the crate passes the named conformance suite (FBC-6oj, PR #145, decision
  0092), and a clustered-move benchmark measures the protective-cancel p99 on Linux
  (FBC-vgm, PR #179).

#### fbc-venue-binance-usdm

- **New API:** the `discover` module (`EXCHANGE_INFO_PATH`, `EXCHANGE_INFO_TAG`,
  `decode_exchange_info`) and `parse_fbc_common_symbol` (FBC-fwf, PR #173).

#### fbc-examples (owner-run samples, never run by CI against a venue)

- New: `testnet_trade`, `testnet_quote` (with a supervised `--mainnet` mode),
  `paradex_testnet_acceptance` and `mainnet_smoke`. No library API.
- The mainnet test programs (`mainnet_smoke`, `testnet_quote --mainnet`) no longer cap
  `--resting-cap-usd` and `--inventory-cap-usd` at $11 and $50 (FBC-thks, PR #184,
  decision 0113). Both flags stay required, with no default, and must be positive; the run
  prints both before anything connects. The 20 bps minimum offset and the 3600 s maximum
  `--duration` still hold.

### By crate

Each ticket is listed under the crate it mainly changed.

| Crate | Ticket | PR | What | Decision |
| --- | --- | --- | --- | --- |
| fbc-core + fbc-oms | FBC-k7t7 | #156 | `OrderCaps::snapshot_reads`; the shown-cumulative-fill rule is refused on separate reads | 0095 |
| fbc-core + fbc-oms | FBC-i8lp | #181 | `OrderCaps::snapshot_lag_bound`; no absence counted within it | 0109 |
| fbc-oms | FBC-e90m | #131 | An order with a tombstone cancel outstanding is never resolved off the Unknown ladder | |
| fbc-oms | FBC-k2w9 | #132 | A ladder answer naming another order's venue id is never applied | |
| fbc-oms | FBC-0d9k | #133 | A command is bound to its registry and account and checked against the caps again at authorization | 0082 |
| fbc-oms | FBC-wua8 | #134 | A snapshot under another venue id, with an amend unconfirmed, does not resolve the order | |
| fbc-oms | FBC-657c | #137 | A held place is never stranded | 0084 |
| fbc-oms | FBC-tjey | #146 | An order on the Unknown ladder is resolved once a later command is refused | |
| fbc-oms | FBC-cor | #161 | Audit sink: every raw order event in receive order before it is applied | (0005 I8) |
| fbc-oms | FBC-s6fp | #163 | Level tags and removal reasons on planned commands and audit verdicts | 0098 |
| fbc-oms | FBC-01w | #167 | Flag-conflict fallbacks and emulated reduce-only, from `OrderCaps` alone | 0106 |
| fbc-oms | FBC-840 | #171 | Orphans: adding side suppressed, cancelled by explicit reference | 0108 |
| fbc-oms | FBC-7aw4 | #180 | Price-capped reduce-only crossing intent, never crossing zero | 0110 |
| fbc-oms | FBC-hht | #182 | Declared batches, venue-mode and status gates, rate safety floor | 0111 |
| fbc-oms | FBC-ugto | #183 | A venue-flagged reduce-only order that shrinks the worst case passes the inventory cap past it | 0112 |
| fbc-runtime | FBC-2pr | #115 | The order-entry session journals what it sends and receives, credential spans hashed | 0078 |
| fbc-runtime | FBC-nvxn | #127 | Orders from an earlier epoch are unprotected until an arm covers them | 0080 |
| fbc-runtime | FBC-m8vm | #130 | HTTP-carried order Query and FeeQuery through the order-entry session | 0081 |
| fbc-runtime | FBC-48j7 | #140 | The unprotected-order gate keeps its evidence by market | 0088 |
| fbc-runtime | FBC-0hfl | #144 | Request deadlines journaled (journal format 7) | 0090 |
| fbc-runtime | FBC-ct0 | #164 | Shard host | 0100 |
| fbc-runtime | FBC-hvqi | #172 | Consumer inputs and timers, stamped, journaled and replayed (journal format 9) | 0103 |
| fbc-runtime | FBC-hwn | #174 | Bounded outbound queue and in-flight table, each with a Safety reserve | 0105 |
| fbc-runtime | FBC-qfm | #177 | Kernel receive to write done for every protective cancel | |
| fbc-runtime + fbc-sim | FBC-066n | #178 | Closed-loop replay host in virtual time | 0107 |
| fbc-journal | FBC-hxkm | #170 | Consumer records (journal format 8) | 0101 |
| fbc-sim | FBC-fji | #162 | SimVenue cancels on disconnect | 0097 |
| fbc-sim | FBC-zr1 | #165 | SimVenue's two-phase acknowledgement | 0099 |
| fbc-sim | FBC-2zxk | #168 | SimVenue stands in for Paradex | 0102 |
| fbc-sim | FBC-6mf | #175 | The runtime hosts SimVenue: three brackets on one shard | 0104 |
| fbc-sim | FBC-w9g | #176 | Deterministic replay through SimVenue | |
| fbc-conformance | FBC-u1d | #95 | The toy's books and keepalive | |
| fbc-conformance | FBC-onw | #121 | signing_golden, legacy_symbols | |
| fbc-conformance | FBC-whw | #122 | fee_sign, liquidity_reported, position_signed, decoder_deterministic | |
| fbc-conformance | FBC-2re | #123 | encode_deterministic, ids_roundtrip, restart_cid, price_grid | |
| fbc-conformance | FBC-vmw | #124 | continuity, subscriptions_idempotent, no_exch_ts_synthesized, book_channels | |
| fbc-conformance | FBC-ja3 | #128 | The toy's REST resync, exec keepalive, URLs with redaction spans | |
| fbc-conformance | FBC-3il | #129 | amend_ack, mixed_batch, unknown_on_timeout | 0083 |
| fbc-conformance | FBC-y6y | #136 | resync_after_reconnect, two_phase_ack, reject_coverage | 0085 |
| fbc-conformance | FBC-648o | #138 | A Setup hook that authenticates each codec before the encoding checks | |
| fbc-conformance | FBC-wyv2 | #141 | The order-entry checks' registry starts untrustworthy | 0087 |
| fbc-conformance | FBC-3pv6 | #142 | mixed_batch takes the venue's batch failure semantics | 0089 |
| fbc-conformance | FBC-2905 | #143 | A case file answers a resync over HTTP | |
| fbc-conformance | FBC-pn85 | #147 | Event-driven waits with a wall-clock watchdog | |
| fbc-conformance | FBC-6to | #160 | Order-lattice fault scripts | |
| fbc-conformance | FBC-e5p | #166 | The 340-reconnect storm against an order-entry session | |
| fbc-conformance | FBC-xx0 | #169 | Id-less errors, idle close, journal-consumer stall | |
| fbc-venue-paradex | FBC-8mv | #119 | Offline rehearsal against the stub server; TRACE compiled out | 0079 |
| fbc-venue-paradex | FBC-l5o | #125 | Instrument discovery and the legacy-symbol hook | |
| fbc-venue-paradex | FBC-z5om | #126 | An unreadable auth or subscribe reply asks for a reconnect | |
| fbc-venue-paradex | FBC-3f8z | #135 | A refused REST login reported with status and error code | |
| fbc-venue-paradex | FBC-g3bw | #139 | A modify's request_info is news once | 0086 |
| fbc-venue-paradex | FBC-6oj | #145 | Passes the conformance suite | 0092 |
| fbc-venue-paradex | FBC-ypq9 | #148 | `ModifyRequests` stays bounded | 0091 |
| fbc-venue-paradex | FBC-mu1o | #152 | `order.create_batch` as a bare array | |
| fbc-venue-paradex | FBC-8xr | #153 | Testnet acceptance evidence; recorded cancel reasons | 0093 |
| fbc-venue-paradex | FBC-2f7w | #155 | The snapshot source flips to Trustworthy | 0094 |
| fbc-venue-paradex | FBC-vgm | #179 | Clustered-move protective-cancel p99 benchmark (Linux) | |
| fbc-venue-binance-usdm | FBC-fwf | #173 | Discovery and `parse_fbc_common_symbol` | |
| fbc-examples | FBC-x69b | #114 | `testnet_trade` | |
| fbc-examples + fbc-runtime | FBC-elg7 | #149 | `testnet_quote`; `ExecHandler::on_decode_error` | |
| fbc-examples | FBC-xji8 | #150 | `paradex_testnet_acceptance` | |
| fbc-examples | FBC-6fnc | #151 | The acceptance program's testnet fill step | |
| fbc-examples | FBC-p0aa | #154 | `mainnet_smoke` | |
| fbc-examples | FBC-hpg6 | #157 | Positions follow fills, checked against GET /positions | |
| fbc-examples | FBC-tyft | #158 | `testnet_quote --mainnet`; Paradex `ORDER_SIZE_BELOW_MIN` as MinNotional | 0096 |
| fbc-examples | FBC-aoh5 | #159 | A cancel of ours that we did not send warns once and Stops on a repeat | |
| fbc-examples | FBC-thks | #184 | The mainnet test programs' caps are required and positive, with no $11/$50 ceiling | 0113 |

### Every ticket, in landing order (scripts/release-notes.sh)

The generated list: each ticket's first commit, date and title.

- **FBC-2pr** fbc-runtime: the order-entry session journals everything it sends and receives, credential spans hashed — 2026-10-07 · 5c17ced (the order-entry session journals what it sends and receives, each nonce it reserves and each context it gives its codec, credential spans hashed)
- **FBC-onw** fbc-conformance suite: signing_golden and legacy_symbols — 2026-10-08 · a0b441f (the named suite gains signing_golden and legacy_symbols; the conformance toy passes both)
- **FBC-whw** fbc-conformance suite: fee_sign, liquidity_reported, position_signed and decoder_deterministic from fixture frames — 2026-10-08 · d74b73b (the named suite gains fee_sign, liquidity_reported, position_signed and decoder_deterministic, read from fixture frames; the conformance toy passes all four)
- **FBC-u1d** fbc-conformance: the conformance toy's books and keepalive: two channels on one connection, whole-frame snapshots, refused book ids, a REST anchor, gap health — 2026-10-06 · d123703 (The conformance toy's books: two channels on one connection kept apart, whole-frame snapshots, refused book ids, a REST anchor, gap health and a keepalive)
- **FBC-2re** fbc-conformance suite: encode_deterministic, ids_roundtrip, restart_cid and price_grid — 2026-10-08 · 7333ad9 (the named suite gains encode_deterministic, ids_roundtrip, restart_cid and price_grid; the conformance toy passes all four)
- **FBC-8mv** Offline rehearsal: fbc-oms, the order-entry session and the Paradex codec against the stub server keep every safety rule — 2026-10-07 · 4cc2713 (the offline rehearsal runs fbc-oms, the order-entry session and the Paradex codec against the stub, and the log facade's TRACE is compiled out)
- **FBC-l5o** Paradex instrument discovery and the legacy-symbol hook: GET /markets into drafts, X/USDT into X-USD-PERP — 2026-10-08 · 2b91f56 (Paradex discovers its instruments from GET /markets and reads Java-era X/USDT tickers as X-USD-PERP)
- **FBC-z5om** Paradex exec codecs: an auth or subscribe reply that cannot be read closes the stream and asks for a reconnect, as a refused one does — 2026-10-08 · a95f37e (an auth or subscribe reply that cannot be read closes the Paradex exec stream and asks for a reconnect, as a refused one does (Reviewer B RB-4lp7-1 on PR #112))
- **FBC-vmw** fbc-conformance suite: continuity, subscriptions_idempotent, no_exch_ts_synthesized and book_channels — 2026-10-08 · dc4c0e9 (the named suite gains continuity, subscriptions_idempotent, no_exch_ts_synthesized and book_channels; the conformance toy passes all four)
- **FBC-ja3** fbc-conformance: the conformance toy's REST resync with retry, exec keepalive timer, configured URLs with redaction spans, and required fill fields — 2026-10-08 · cf292d4 (The conformance toy's REST resync with retry, exec ping, configured URLs with redaction spans, and required fill fields)
- **FBC-nvxn** fbc-runtime: orders resting from an earlier epoch are unprotected until the venue shows a new connection's cancel-on-disconnect arm covers them — 2026-10-08 · 0df5efd (an order of ours resting from an earlier epoch holds its market until the venue shows it ended, unless the venue declares that an arm covers open orders (RB-olg-5 on PR #81))
- **FBC-m8vm** fbc-runtime: HTTP-carried control commands (order Query, FeeQuery) through the order-entry session, so Paradex's REST order query can run the Unknown ladder — 2026-10-08 · a05b867 (an order query or fee query may go as one HTTP request, charged with its encode, its deadline standing once its epoch ends (decision 0081))
- **FBC-e90m** fbc-oms: an order with any tombstone cancel outstanding is never resolved off the Unknown ladder — 2026-10-08 · 4b31eaf (an order stays on the Unknown ladder until every tombstone cancel sent for it is answered)
- **FBC-k2w9** fbc-oms: a ladder query answer whose snapshot names a venue id another order of ours holds is never applied — 2026-10-08 · 1c1b8f3 (a ladder query answer whose snapshot names a venue id another order of ours holds applies nothing)
- **FBC-0d9k** fbc-oms: a capped command is bound to the registry and account that judged it, re-judged when authorized, and a place reported not sent frees its exposure only with its permit — 2026-10-08 · 85be3df (a permitted command is authorized only by its registry, for its account, judged against the caps again, and a place not sent is withdrawn only with its command (decision 0082))
- **FBC-wua8** fbc-oms: a ladder snapshot showing an order under a venue id other than its record's, with an amend unconfirmed on a venue whose amend gives a new id, does not resolve it — 2026-10-08 · 92d33be (a ladder snapshot showing an order under another venue id than its record's, while an unconfirmed amend may have replaced it, resolves nothing)
- **FBC-3il** fbc-conformance suite: amend_ack, mixed_batch and unknown_on_timeout over the stub server and the runtime's order-entry session — 2026-10-08 · 9b321bf (the named suite gains amend_ack, mixed_batch and unknown_on_timeout, run on fbc-runtime's order-entry session against the stub with fbc-oms authorizing)
- **FBC-3f8z** Paradex exec codecs report a refused REST login with its HTTP status and Paradex's error code/message (never the token, signature or key), as an event the consumer can show — 2026-10-08 · 6927738 (a refused Paradex login is reported with its HTTP status and Paradex's error code and message)
- **FBC-657c** fbc-oms: a held (unissued) place is never stranded — dropping its PermittedCommand releases it, and any outcome for it while unissued is refused NotIssued — 2026-10-08 · 53e89e7 (a held place is never stranded: dropping its command releases it, and no outcome of it applies (decision 0084))
- **FBC-y6y** fbc-conformance suite: resync_after_reconnect, two_phase_ack and reject_coverage — 2026-10-08 · 528177a (the conformance suite's resync_after_reconnect, two_phase_ack and reject_coverage over the stub server and the runtime's order-entry session)
- **FBC-g3bw** Paradex: a later OrderEvent still carrying an earlier modify's request_info is not a second reject or amend of the order — 2026-10-08 · 7195ab3 (a later Paradex OrderEvent repeating an earlier modify's request_info is the order update alone (decision 0086))
- **FBC-648o** fbc-conformance suite: a Setup hook that brings each freshly built codec to its authenticated state before the encoding checks run — 2026-10-08 · b60ea0e (the suite takes every order-entry codec it builds through the setup's bootstrap to its authenticated state before a check encodes)
- **FBC-wyv2** fbc-conformance: the order-entry checks' own registry starts on a venue whose OrderCaps.snapshot_source is Untrustworthy — 2026-10-08 · fca8ba7 (the order-entry checks' own registry starts on a venue whose snapshot is untrustworthy)
- **FBC-48j7** exec_gate: facts are pruned to markets with something held, so an order held for good does not grow them per reconnect; admits() allocates nothing when nothing is unprotected; 0080's wording matches the code — 2026-10-08 · 3a8d8d2 (the unprotected-order gate keeps venue-id evidence by market and prunes it to held markets; admits() allocates nothing (decision 0088))
- **FBC-3pv6** fbc-conformance: mixed_batch takes the venue's batch failure semantics (a per-item error Unknown, a missing item Unknown in the same reply) rather than a fixed accept/reject/silent scenario — 2026-10-09 · 0fff388 (mixed_batch judges a refused and an unanswered batch item as the setup declares its venue reports them (decision 0089))
- **FBC-2905** fbc-conformance: an order-entry case file answers a resync over HTTP, so restart_cid runs on a venue that resyncs over REST — 2026-10-09 · 8721ea1 (a case file answers a resync over HTTP with an http line, so restart_cid runs on a venue that resyncs over REST)
- **FBC-0hfl** fbc-runtime: an order-entry session journals each request deadline it fires into on_rpc_timeout, at the stamp its events carry — 2026-10-09 · 2d57152 (an order-entry session journals each request deadline it fires into on_rpc_timeout, at the stamp its events carry (decision 0090))
- **FBC-tjey** fbc-oms: an order whose amend or cancel that put it on the Unknown ladder is still unanswered is resolved off it once a later command is refused — 2026-10-09 · 7dca303 (an order stays on the Unknown ladder while the amend or cancel whose fate is unknown is unanswered)
- **FBC-pn85** fbc-conformance: the order-entry checks wait for the opening and a submission by an event with a wall-clock watchdog, not a count of yields — 2026-10-09 · 0916f1c (the order-entry checks wait for the stub's script position and the session by events, bounded by a wall-clock watchdog, never a count of yields)
- **FBC-ypq9** Paradex ModifyRequests stays bounded for a long-lived order requoted by amending: entries settled by a later event are dropped, not only on CLOSED — 2026-10-09 · 6287305 (a Paradex order's modify outcomes are held in a window of its latest 32, a PENDING not at all (decision 0091))
- **FBC-6oj** fbc-venue-paradex passes the conformance suite — 2026-10-09 · 8a11fc1 (fbc-venue-paradex passes the named conformance suite; its order events give a placement its final phase (decision 0092))
- **FBC-x69b** Sample testnet_trade: log in to Paradex TESTNET, resync, place one post-only order away from the touch through fbc-oms, confirm the ack, cancel it (owner-run) — 2026-10-07 · b2881e2 (testnet_trade places and cancels one post-only order on Paradex testnet through fbc-oms, owner-run)
- **FBC-xji8** Acceptance program paradex_testnet_acceptance: drives FBC-8xr's script on Paradex TESTNET (place, batch, amend, cancel, cancel-many, cancel-on-disconnect, REST-vs-stream snapshot comparison) and writes the evidence report (owner-run) — 2026-10-11 · 26564dd (paradex_testnet_acceptance runs FBC-8xr's script on Paradex testnet through fbc-oms and writes the evidence report, the REST-vs-stream table and scrubbed fixtures)
- **FBC-elg7** Sample testnet_quote: a TESTNET-ONLY fixed-offset two-sided quoting loop through the ExecutionPlanner and fbc-oms, cancel-and-replace only, a plumbing test not a strategy (owner-run) — 2026-10-11 · 80ffb20 (testnet_quote, a TESTNET-only fixed-offset two-sided quoting loop through the ExecutionPlanner and fbc-oms, cancel-and-replace only (a plumbing test, not a strategy))
- **FBC-mu1o** Paradex order.create_batch sends its params as a bare JSON array of signed order requests, not {"orders":[..]} (refused live on testnet) — 2026-10-15 · f08af27 (Paradex order.create_batch sends its params as the bare array of signed order requests, and reads the array form's documented reply)
- **FBC-6fnc** paradex_testnet_acceptance gains the owner-approved testnet fill step (one ~$11 IOC that fills, then a reduce-only flatten) so the report shows GET /positions following fills; plus Codex's evidence-accuracy findings on d3367da — 2026-10-15 · 2cc13c8 (paradex_testnet_acceptance's testnet fill steps behind --allow-fill (a take flattened by a reduce-only IOC, a partly filled order's amend), every round judged against what the stream shows once REST answered, a disconnect left resting never waited on twice, one deadline per book read, an off-grid book named as a flag to check (Codex r4285575623, r4285575635, r4285575668, r4285575649))
- **FBC-8xr** Paradex testnet acceptance with the owner: place, batch create, amend, cancel, cancel-many and cancel-on-disconnect, one run each (owner-assisted, not sprint) — 2026-10-16 · 9a4f4a8 (the three Paradex testnet acceptance runs' reports and scrubbed fixtures under fixtures/paradex/exec-recorded/, decoded by the exec decoders, and decision 0093 correcting the cancel reasons they contradicted)
- **FBC-2f7w** Record the decision: Paradex snapshot_source flips to Trustworthy (or stays Untrustworthy) on FBC-8xr's evidence — 2026-10-16 · 777450a (decision 0094 flips Paradex's snapshot_source to Trustworthy on FBC-8xr's testnet evidence, with the owner's condition that positions following fills is verified in the first mainnet sessions that get fills)
- **FBC-p0aa** Sample mainnet_smoke: the owner's first Paradex MAINNET order — testnet_trade's path on a separate small account, one ~$11 post-only order away from the touch, cancel, Stop, behind an explicit --mainnet confirmation (owner-run) — 2026-10-16 · 28185d7 (failing tests for the mainnet_smoke sample (the stub round trip on a trustworthy stand-in, the mainnet guards, the trust refusal, the mark's minimum notional, the mainnet-only credentials))
- **FBC-k7t7** fbc-core/fbc-oms: a venue declares whether its resync reads orders and positions at one instant; the shown-cumulative-fill rule refused where it does not — 2026-10-17 · 439923a (failing tests for a venue's declared resync reads (a snapshot of two reads never places a fill by its order's shown cumulative fill or absence, in either read order; one read keeps 0055's placement; arrival and time still place; no default; Paradex declares two reads))
- **FBC-hpg6** Verify positions follow fills (owner condition in 0094): after the first fill and at Stop the session compares GET /positions with the registry's position and Stops on a mismatch that a re-read confirms — 2026-10-17 · c1ce20d (failing tests for the position check (GET /positions compared with the registry after the first fill and at Stop): agreeing goes on, a mismatch the re-read clears goes on, one that persists Stops with no place after and fails the run, the Stop comparison on every run, in testnet_quote and testnet_trade (mainnet_smoke's path))
- **FBC-tyft** testnet_quote gains a supervised MAINNET mode: the fixed-offset loop on a separate small account, $11 per side / $50 inventory, offset at least 20 bps, cancel-and-replace only, behind --mainnet (owner-run, short sessions) — 2026-10-18 · 1686f1b (failing tests for testnet_quote's supervised MAINNET mode and the 9 Codex findings carried from PR #149)
- **FBC-cor** fbc-oms: every raw order event reaches the audit sink in receive order before it is applied (I8, library form) — 2026-10-18 · 72fc66c (failing tests for the audit sink: every raw order event in receive order before it is applied, each followed by its verdict)
- **FBC-fji** fbc-sim: SimVenue cancels on disconnect where the stood-in venue does — 2026-10-18 · 9a24e23 (failing tests for SimVenue cancelling on disconnect where the stood-in venue does)
- **FBC-6to** fbc-conformance: fault scripts for NEW or PENDING_CANCEL after CANCELED, an equal-key partial and cancel, and fills before order events, with the order lattice holding — 2026-10-18 · 3153eaa (fault scripts for a NEW and a PENDING_CANCEL after CANCELED, an equal-key partial fill and cancel, and a fill before its order's events, played against the order-entry session with the toy and fbc-oms)
- **FBC-s6fp** fbc-oms: DesiredBook levels carry an opaque consumer tag and each side a removal reason, copied onto planned commands and audit verdicts — 2026-10-18 · 90beaf4 (failing tests for consumer tags and removal reasons: each place and amend carries its level's tag, each cancel of a removed level its side's reason, and the audit sink's verdicts both)
- **FBC-zr1** fbc-sim: SimVenue acknowledges in two phases where the stood-in venue does — 2026-10-18 · e9a52b9 (failing tests for SimVenue's two-phase acknowledgement)
- **FBC-e5p** fbc-conformance: the 340-reconnect storm against an order-entry session: nothing resent, protection and resync before any order, every epoch — 2026-10-18 · f96721b (the 340-reconnect storm against the order-entry session: nothing resent, protection and resync before any order, every epoch)
- **FBC-ct0** fbc-runtime: a shard host that drains ready inputs, writes a Cycle record, and submits one command at a time with a poll of the shard's sockets between signatures — 2026-10-18 · 2c00241 (failing tests for the shard host: a ladder from one decide pass, reference frames read between two of its commands, a handler's cancel ahead of the rest, a kill switch leaving every remaining place and amend unwritten, one Cycle per pass)
- **FBC-xx0** fbc-conformance: fault scripts for id-less error frames, an idle close and a journal-consumer stall against the order-entry session — 2026-10-18 · c47ba0c (failing tests for the id-less error, the idle close with a venue code and the stalled journal writer)
- **FBC-aoh5** Mainnet test programs: a cancel of our order we did not send warns once and Stops on a repeat (another program on the account) — 2026-10-18 · 3866150 (failing tests for a cancel of our order the program did not send: WARN once, a repeat Stops a mainnet run)
- **FBC-hxkm** fbc-journal: consumer records, opaque to the library, written and read in the shard's total order — 2026-10-18 · 72187bb (failing tests for consumer records: written through the JournalSink among market-data records and read back in place, refused by the previous version's reader at the header naming the version, and passed over by decoder replay)
- **FBC-2zxk** fbc-sim: SimVenue stands in for Paradex, placing and filling under Paradex's declared ExecCaps and MatchingCaps instead of refusing — 2026-10-18 · 52d2432 (failing tests for SimVenue standing in for Paradex from its declared caps)
- **FBC-hvqi** fbc-runtime: consumer inputs and consumer timer firings enter a shard stamped, journaled and replayed at their ingest position — 2026-10-18 · a38ebe0 (failing tests for consumer inputs: pushed from another thread and fired from a handler's timer during a toy market-data session, stamped with the next ingest sequence, journaled before the handler sees them, replayed in place without a live timer, and a push into a full ring refused and counted)
- **FBC-fwf** Binance USD-M discover and parse_fbc_common_symbol — 2026-10-18 · b06bf4e (failing tests for Binance USD-M discovery and its Java-era ticker rule)
- **FBC-6mf** fbc-runtime hosts SimVenue in place of a real venue's order entry: three brackets on one shard, each on its own simulated account — 2026-10-19 · 16f5d37 (failing tests for SimVenue hosted by the runtime: three brackets on one shard, each an in-process order-entry session on its own simulated account)
- **FBC-hwn** fbc-runtime: bounded outbound queues per order-entry connection and a bounded RPC table, each with a Safety reserve — 2026-10-19 · cf457b1 (failing tests for the outbound queue's and the in-flight table's bounds, each with a Safety reserve)
- **FBC-w9g** Replaying recorded market data and a fixed command script through SimVenue gives the same fills on every run — 2026-10-19 · 3712a4f (a journaled toy market-data day replays through SimVenue, one fresh venue per bracket, to the same fills on every run)
- **FBC-qfm** fbc-runtime: kernel receive to write done recorded for every protective cancel on the order-entry session — 2026-10-19 · 79c889b (failing test: a cancel the handler submits on a market-data frame reports its tick-to-wire on the order-entry session)
- **FBC-vgm** Clustered-move benchmark: protective-cancel kernel-receive-to-write-done p99 through the shard host and the Paradex codec, on Linux — 2026-10-19 · 42a32db (failing test: a clustered move during a Paradex ladder through the shard host, every protective cancel after at most one signature in progress, its p99 reported)
- **FBC-01w** fbc-oms: the planner's generic flag-conflict fallbacks and emulated reduce-only, from OrderCaps alone — 2026-10-18 · 184ec3f (failing tests for the planner's flag-conflict fallbacks and emulated reduce-only)
- **FBC-066n** Closed-loop replay host: replayed market data drives a consumer whose own commands SimVenue answers in virtual time, identical on every run — 2026-10-19 · a61ad32 (failing tests for a closed-loop replay through the shard host, answered by a SimVenue per bracket in virtual time)
- **FBC-840** fbc-oms: orphans from a trustworthy resync: the adding side suppressed and the orphans cancelled by explicit reference, escalating only under the exclusive lease (I7) — 2026-10-18 · c35d47d (failing tests for orphans: the adding side suppressed for the cooldown, the orphans cancelled by explicit reference, escalating only under the exclusive lease)
- **FBC-i8lp** fbc-core/fbc-oms: a venue declares how long its open-order snapshot may lag its order stream, and the Unknown ladder's settle below it is refused — 2026-10-19 · d121e5d (failing tests for a venue's declared snapshot lag bound (an order absent from snapshots within the bound of its send is never Lost whatever the ladder's settle, one past it is; a longer settle still governs; no default; Paradex declares its bound over the recorded lags))
- **FBC-7aw4** fbc-oms: a price-capped reduce-only crossing intent in the DesiredBook, never crossing zero, every cap and state still applied — 2026-10-19 · 3236806 (failing tests for the DesiredBook's price-capped reduce-only crossing intent)
- **FBC-hht** fbc-oms: the planner batches within the declared sizes, gates on venue modes and instrument status, and stops Normal traffic at the safety floor — 2026-10-19 · ba93639 (failing tests: the planner batches within the declared sizes, gates on venue modes and status, and stops normal traffic at the safety floor)
- **FBC-ugto** fbc-oms owner question: a position past the inventory cap by more than the resting cap admits no reducing order, so Flatten and the disaster stop cannot cross it — 2026-10-19 · 1513a52 (failing tests: past the inventory cap a venue reduce-only order that shrinks the worst case is built, in resting-cap steps)
- **FBC-thks** Mainnet test programs: no hard-coded $11/$50 cap ceilings; the cap flags stay required with no defaults (owner 2026-10-19) — 2026-10-19 · ee3857d (failing tests: the mainnet test programs' caps are required and positive with no ceiling, and a large cap is taken and printed before anything connects)

### Archived tickets: the text of each ticket, from Beads

#### FBC-2pr fbc-runtime: the order-entry session journals everything it sends and receives, credential spans hashed — 2026-10-07 · 5c17ced

Intent: 0006 for order entry: everything that crosses the shard boundary is journaled, and no credential reaches it except as a keyed hash (0009, 0024, 0028).

Scope in crates/fbc-runtime: inbound frames and HTTP results with the spans the codec's redact_inbound names (as FBC-s69 does for market data); outbound frames with their opcode (FBC-q7b) and redaction spans; inbound control frames (FBC-drf); HTTP requests with their rpc; timer firings; nonce blocks, encode contexts and write results (FBC-ec9's records); acks, fills, cancels and reducing orders under the Safety class. Tests use the conformance toy and fbc-core's auth_toy, by path as fbc-journal's tests use it. The journal stall under order entry is proven by FBC-xx0.
Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack).

Serves BT-402. Decisions: 0006, 0009, 0021, 0024, 0028.

**Done when:** Done when a test in crates/fbc-runtime/tests/ journals order-entry sessions of the conformance toy and of fbc-core's auth_toy, reads back in order every inbound frame with its stamp, outbound frame with its opcode and spans, control frame, HTTP request and result, timer firing, nonce block, encode context and write result, and finds none of the synthetic credentials in the journal files.

#### FBC-onw fbc-conformance suite: signing_golden and legacy_symbols — 2026-10-08 · a0b441f

Intent: BT-502's first criterion (design §6, restated):
- signing_golden: the fixture's golden commands, encoded with the fixture's EncodeCtx, equal the committed golden bytes, signatures included.
- legacy_symbols: every Java-era ticker in the fixture parses through the factory's parse_fbc_common_symbol (FBC-ahf).

Scope in crates/fbc-conformance: both checks, and the conformance toy's own parse_fbc_common_symbol so legacy_symbols is not vacuous on it.
Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack).

Serves BT-502. Decisions: 0003, 0004, 0006.

**Done when:** Done when the conformance toy passes signing_golden and legacy_symbols through the suite macro with its fixture directory, and tests show signing_golden failing against a toy variant that changes one signed byte and legacy_symbols failing on a ticker its hook cannot parse.

#### FBC-whw fbc-conformance suite: fee_sign, liquidity_reported, position_signed and decoder_deterministic from fixture frames — 2026-10-08 · d74b73b

Intent: BT-502's first criterion, checks that read an adapter's fixture frames (design §6, restated):
- fee_sign: a maker rebate fill decodes to a Fee below zero and a taker fill to one above zero (0004).
- liquidity_reported and position_signed: fills carry the liquidity their frame states; positions are signed, positive long.
- decoder_deterministic: the same frames decode to identical events on two runs.
A check is skipped, by name and saying why, only where the venue's caps make it vacuous (a market-data-only venue has no fills).

Scope in crates/fbc-conformance, on the conformance toy with a fixture directory of its own.
Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack).

Serves BT-502. Decisions: 0004, 0006.

**Done when:** Done when the conformance toy passes fee_sign, liquidity_reported, position_signed and decoder_deterministic through the suite macro with its fixture directory, and tests show fee_sign and decoder_deterministic each failing against a toy variant that flips a fee's sign or decodes nondeterministically.

#### FBC-u1d fbc-conformance: the conformance toy's books and keepalive: two channels on one connection, whole-frame snapshots, refused book ids, a REST anchor, gap health — 2026-10-06 · d123703

Intent: FBC-z6v's third slice, the toy's MdCodec books: Codex r4172231010 (two BookIds on one connection, their levels never merged, 0014 item 7), r4172835744 (a snapshot frame decoded whole or not at all, 0014 item 2), r4172917339 (a book id outside the declared channels refused, nothing sent), r4172835757 (a REST anchor where BookCaps.rest_anchor), Health events naming the feed that broke, and MdCodec::keepalive. The runtime's market-data toy (crates/fbc-runtime/tests/common/toy.rs) stays the runtime tests' minimal venue; this one is the capability-complete one; neither is copied.

Scope in crates/fbc-conformance/src/toy/ and crates/fbc-conformance/tests/.
Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack).

Serves BT-502. Decisions: 0003, 0014, 0027.

**Done when:** Done when tests in crates/fbc-conformance/tests/ show the conformance toy's MdCodec keeping two BookIds' levels apart on one connection, pushing nothing from a snapshot frame it cannot decode whole, refusing a book id outside its declared channels with nothing sent, anchoring a rest_anchor book on its HTTP snapshot, pushing Health Gap naming the feed that broke, and declaring a keepalive that fbc-runtime sends at its interval to a local server.

#### FBC-2re fbc-conformance suite: encode_deterministic, ids_roundtrip, restart_cid and price_grid — 2026-10-08 · 7333ad9

Intent: BT-502's first criterion, the checks that need only the factory, its caps, a spec table and an EncodeCtx (design §6, restated):
- encode_deterministic: the same command and EncodeCtx encode to identical bytes at different real times (0006).
- ids_roundtrip: fbc-core's client-id codec under the adapter's ClientIdFormat round-trips minted ids, and the fixture's Java-era ids decode as Unparseable (0004).
- restart_cid: a mint restarted while own orders rest, as the venue's resync fixture shows them, never re-mints a live or recent id (0004).
- price_grid: every quantized price is valid under the venue's grid, and post-only prices stay maker-safe at grid boundaries.

Scope in crates/fbc-conformance, run on the conformance toy through the suite macro.
Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack).

Serves BT-502. Decisions: 0004, 0006, 0014.

**Done when:** Done when the conformance toy passes encode_deterministic, ids_roundtrip, restart_cid and price_grid through the suite macro, and a test shows encode_deterministic failing against a toy variant whose encode depends on the real time.

#### FBC-8mv Offline rehearsal: fbc-oms, the order-entry session and the Paradex codec against the stub server keep every safety rule — 2026-10-07 · 4cc2713

Intent: before anything touches testnet, the whole order path with the real Paradex codec runs offline against fbc-conformance's stub server, proving 0012 and 0013 end to end. Cancels, the orphan cancels of I7 included, may go out on a disarmed market before Start: 0012 starts every market disarmed in Cancel-only and lets cancels through in every state, and 0013 rule 2 exempts cancels.

Scope: a test in crates/venues/fbc-venue-paradex/tests/ with fbc-oms (planner, gate, states, leases in a temporary directory), fbc-runtime's order-entry session and the Paradex codec, against the stub server answering from the requests it reads (FBC-xg7) with Paradex's documented replies (login, auth acknowledgement, cancel-on-disconnect, create, fills, resync); tracing captured at TRACE level for the whole session.

Serves BT-402. Decisions: 0005, 0009, 0012, 0013.

**Done when:** Done when a test in crates/venues/fbc-venue-paradex/tests/ runs fbc-oms, fbc-runtime's order-entry session and the Paradex codec against fbc-conformance's stub server and shows no place or amend frame after a fresh start until Start, Start refused before the first resync's end, the arm accepted before the first order frame, a place over a cap, a place or amend while Killed and any ordinary order after the switch is lifted never written while a cancel is, Flatten after a restart writing only reduce-only exit orders that never cross zero, a placed order acknowledged and filled moving inventory once, a reconnect re-authenticating, re-arming and resyncing with nothing re-placed, a second holder of the market lease unable to arm, and no token, login signature or key in the TRACE output or the journal.

#### FBC-l5o Paradex instrument discovery and the legacy-symbol hook: GET /markets into drafts, X/USDT into X-USD-PERP — 2026-10-08 · 2b91f56

Intent: FBC-ahf declares VenueFactory::discover and parse_fbc_common_symbol and implements them for fbc-core's toy only; Paradex needs its own, which the conformance suite's legacy_symbols check (FBC-onw, run by FBC-6oj) calls.

Scope in crates/venues/fbc-venue-paradex: discover's plan as effects (GET /markets) with a parser building InstrumentSpecDrafts through DecodeScope, refusing a market missing a required field; parse_fbc_common_symbol mapping the Java-era X/USDT to X-USD-PERP and refusing anything else. A hand-built /markets response in fixtures/paradex/rest/.
Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack).

Serves BT-402. Decisions: 0003, 0004.

**Done when:** Done when tests in crates/venues/fbc-venue-paradex/tests/ decode a hand-built /markets response in Paradex's documented shape into drafts through DecodeScope, refuse one missing a required field, and map BTC/USDT to BTC-USD-PERP while refusing a ticker of another form.

#### FBC-z5om Paradex exec codecs: an auth or subscribe reply that cannot be read closes the stream and asks for a reconnect, as a refused one does — 2026-10-08 · a95f37e

From Reviewer B RB-4lp7-1 on PR #112 (FBC-4lp7). crates/venues/fbc-venue-paradex/src/exec/read_only.rs ~301-309: an auth reply that on_text still refuses as Malformed (result and error both present, an error whose code is not an integer, or neither member) leaves conn.auth pending with no signal: no Closed event, no Reconnect, every command NotSent(Disconnected), and the runtime has no auth watchdog (only decode_errors counts it). Fail-safe (nothing is sent) but a liveness hole: the owner's testnet run (FBC-x69b) would sit silent. Java's ParadexOrderWebSocketClient.onAuthResponse treats any non-null error as an auth failure and closes the socket.

**Done when:** Done when tests in crates/venues/fbc-venue-paradex/tests show an unreadable auth reply and an unreadable subscribe reply each end the stream with a Closed event and a reconnect request, for both ReadOnlyExec and ParadexExec, and a valid auth reply still authenticates.

#### FBC-vmw fbc-conformance suite: continuity, subscriptions_idempotent, no_exch_ts_synthesized and book_channels — 2026-10-08 · dc4c0e9

Intent: BT-502's first criterion, the market-data checks (design §6, restated):
- continuity: the fixture's sequence breaks are detected as the BookCaps declare; on the toy, its own sequence field. A frame whose binary block is longer than expected is a fixture-driven sub-case only a binary-protocol venue supplies (Paradex, FBC-6oj), skipped by name elsewhere.
- subscriptions_idempotent: subscribing the same set twice through the reconciler sends nothing the second time.
- no_exch_ts_synthesized: an event carries exch_ts only when its frame does.
- book_channels: a fixture frame's channels match the book's declared includes_channels.

Scope in crates/fbc-conformance, on the conformance toy.
Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack).

Serves BT-502. Decisions: 0003, 0006, 0022.

**Done when:** Done when the conformance toy passes continuity, subscriptions_idempotent, no_exch_ts_synthesized and book_channels through the suite macro with its fixture directory, the longer-block sub-case reports itself skipped by name for the toy's text protocol, and a test shows continuity failing against a toy variant that ignores a sequence break.

#### FBC-ja3 fbc-conformance: the conformance toy's REST resync with retry, exec keepalive timer, configured URLs with redaction spans, and required fill fields — 2026-10-08 · cf292d4

Intent: FBC-z6v's fifth slice: Codex r4172917335 (resync over REST, retried on HttpFailure, the response validated before any push), r4172835747 (an exec ping armed on open and re-armed on each firing), r4172917294 (a base URL from VenueConfig keeps the spans its configuration marks into WireUrl, and one with user information or a query the toy cannot mark is refused; the toy builds no credential, so nothing here is a review path), r4172917309 (every field its FillCaps declare required on the wire).

Scope in crates/fbc-conformance/src/toy/ and crates/fbc-conformance/tests/.
Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack).

Serves BT-502. Decisions: 0009, 0014, 0027.

**Done when:** Done when tests in crates/fbc-conformance/tests/ show the conformance toy's exec codec resyncing over REST, retrying on an HttpFailure and pushing nothing from a response it cannot decode whole, arming an exec ping on open and re-arming it on each firing, carrying a configured base URL's redaction spans into its WireUrl and refusing one with user information it cannot mark, and refusing a fill frame missing any field its FillCaps declare.

#### FBC-nvxn fbc-runtime: orders resting from an earlier epoch are unprotected until the venue shows a new connection's cancel-on-disconnect arm covers them — 2026-10-08 · 0df5efd

Intent: Reviewer B's RB-olg-5 on PR #81 (FBC-olg). Paradex's order.cancel_on_disconnect page says the setting is 'scoped to the connection and does not persist across reconnects' and cancels orders 'placed (or already tracked)' when the socket disconnects 'unexpectedly'; no page says whether an arm on a new connection covers orders that were already open when it was enabled. FBC-w19 arms before placing on each epoch, which protects orders placed on that epoch only. An order that survived an expected close of epoch N (a server close, or our own close on a stall reconnect) then rests on epoch N+1 under an arm that may not cover it, against the owner's rule that no venue without cancel-on-disconnect may place orders.

Scope in crates/fbc-runtime (beside FBC-w19): after an epoch's arm is accepted and its resync has ended, orders the resync shows resting that were placed on an earlier epoch are treated as unprotected unless the venue's caps declare that an arm covers already-open orders; unprotected orders are cancelled (a Safety cancel per order, through the OMS's authorization) before any place or amend on that market. The caps field that would declare coverage, if one is needed, is part of this ticket. FBC-8xr's testnet run confirms whether Paradex's arm on a new connection covers orders already open; a confirming record lets the runtime keep them.

Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack). Decisions: 0005, 0013, 0014.

**Done when:** Done when a runtime test with a scripted peer shows an order resting from an earlier epoch cancelled after the new epoch's arm and resync and before any place or amend on its market, unless the venue's caps declare that an arm covers already-open orders, in which case a second test shows it kept.

#### FBC-m8vm fbc-runtime: HTTP-carried control commands (order Query, FeeQuery) through the order-entry session, so Paradex's REST order query can run the Unknown ladder — 2026-10-08 · a05b867

Intent: FBC-0ga's decision record (PR #87) makes everything the order-entry session encodes WebSocket-only: carries() refuses any encode with an Effect::Http as NotSent(Unencodable), because an HTTP request gets no deadline in Rpcs, its result is dropped once its epoch ends and the rate pre-charge covers frames only. That covers control commands too. Paradex's caps declare query_refs from 'Get order by client id' (GET /orders/by_client_id/{client_id}, crates/venues/fbc-venue-paradex/src/exec/caps.rs), so 0005's Unknown-ladder order query (ControlCommand::Query), and a REST fee query, would always be NotSent(Unencodable) on Paradex. Conservative (nothing sent) but it leaves Paradex's Unknown ladder without its query step. FBC-4nfb covers HTTP order entry only. Scope in crates/fbc-runtime: a control command whose encode carries its request as Effect::Http is admitted, its HTTP request charged with the encode, given a deadline, and its result (or the epoch's end, or no result) resolved once; may share FBC-4nfb's machinery. Found by PR #87 Reviewer B B8.

**Done when:** Done when tests in crates/fbc-runtime/tests/ with a toy codec show a ControlCommand::Query (and FeeQuery) whose encode carries its request as Effect::Http requested once with its charge taken with the encode (a refusal NotSent(RateBudget), nothing requested), its result reaching the codec on the epoch that asked, and one whose result its epoch's end drops (or never comes) handed to on_rpc_timeout once at its deadline, never requested again; an order-affecting command over HTTP still NotSent(Unencodable) until FBC-4nfb; a decision record amending FBC-0ga's WebSocket-only rule for control commands.

#### FBC-e90m fbc-oms: an order with any tombstone cancel outstanding is never resolved off the Unknown ladder — 2026-10-08 · 4b31eaf

Discovered from FBC-711: Codex r4188432413 on PR #72 (fix rounds spent). The ladder remembers every tombstone request sent, but a later tombstone replaces the record's intent; when that later one is NotSent or refused (not AlreadyTerminal), the intent is None while an earlier tombstone is still unanswered. A query answer or resync then showing the order Open resolves it (resolve() looks only at state and intent), leave_ladder forgets every tombstone request, a late final acceptance of the earlier one is treated as an ordinary cancel's, and the order gets a Live permit although that cancel may have removed it. Treat any remembered tombstone without an answer as unresolved: the order stays on the ladder until every tombstone sent has been answered, or it ends.

Serves BT-402. Decisions: 0005.

**Done when:** Done when a test in crates/fbc-oms/tests/ shows an order with an earlier tombstone unanswered and a later one refused stays on the ladder (no Live permit) when a query answer or resync shows it Open, and the earlier tombstone's final acceptance then ends it Canceled.

#### FBC-k2w9 fbc-oms: a ladder query answer whose snapshot names a venue id another order of ours holds is never applied — 2026-10-08 · 1c1b8f3

Discovered from FBC-711: Codex r4188432397 on PR #72 (fix rounds spent). Registry::on_query_answer checks the answer's target against the queried order, but an Unknown order queried by client id alone (target OrderRef::Client) accepts a snapshot carrying any venue id, since QueryAnswer::new only checks the target's own ids. When snap.vid is already indexed (by_vid) to another order of ours, the queried record would learn that order's venue id and state and could leave the ladder, then name the wrong order in later commands. Refuse it as on_resync does for a conflicting entry: nothing applied, the query spent, resyncs decide (LadderResolution::TargetMismatch).

Serves BT-402. Decisions: 0005.

**Done when:** Done when a test in crates/fbc-oms/tests/ shows a ladder query by client id answered with a snapshot whose venue id another order of ours holds applies nothing to either order, the queried one staying Unknown on the ladder with resyncs deciding.

#### FBC-0d9k fbc-oms: a capped command is bound to the registry and account that judged it, re-judged when authorized, and a place reported not sent frees its exposure only with its permit — 2026-10-08 · 85be3df

Intent: 0005's I6 (the inventory cap) holds when a command is authorized and sent, not only when it is built. Codex on PR #74 (FBC-2e4) found four ways a PermittedCommand built under the cap can outlive the state it was judged on: (r4189335960) a fill moves the position (e.g. an own-namespace fill the registry does not hold) while a cap-sized place is retained, and the place is still authorizable; (r4189335969) a PermittedCommand carries no account or registry, so a place judged against account A's position can be authorized for account B; (r4189335956) a place or batch item reported NotSent through on_outcome frees its exposure by client id while the caller keeps the command; (r4189335949) an amend's build token is (client id, build number) only, so another registry's command with the same client id and build can release this registry's reservation.

Scope in crates/fbc-oms: a PermittedCommand records the registry (and through it the account) whose caps admitted it; Authorization issuance from it checks that origin and re-judges the cap against the registry's current position and resting; a place or batch item's not-sent report consumes its PermittedCommand (as Registry::amend_not_submitted does for an amend); build tokens are unique across registries. Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack).

Serves BT-402. Decisions: 0005, 0013, 0045.

**Done when:** Done when tests in crates/fbc-oms/tests/ show a retained place refused at authorization after a fill took the position to the cap, a command from one registry refused when authorized for another account, a place's not-sent report taking its PermittedCommand by value (no release by client id alone), and one registry's amend command unable to release another registry's reservation.

#### FBC-wua8 fbc-oms: a ladder snapshot showing an order under a venue id other than its record's, with an amend unconfirmed on a venue whose amend gives a new id, does not resolve it — 2026-10-08 · 92d33be

Discovered from FBC-711: Codex r4188432405 on PR #72 (fix rounds spent). On a venue whose amend replaces the venue id (keeps_venue_id false), a query answer or resync snapshot can show an order with an unconfirmed amend under its new id. The ladder turns the snapshot into an Open update; OrderRecord::apply_update adopts a venue id only when none is known or an Amended event names new_vid, so the record keeps the retired id while the snapshot's price and total confirm the amend and resolve the ladder; later commands then carry the retired id, which ChosenRef prefers to the client id. Prefer refusing over modelling: while OrderRecord::id_may_have_moved holds and the snapshot's venue id differs from the record's, the snapshot does not resolve the order (inconclusive; a tombstone by client id follows).

Serves BT-402. Decisions: 0005, 0014.

**Done when:** Done when a test in crates/fbc-oms/tests/ shows, on a keeps_venue_id false venue, an order with an amend unconfirmed shown by a ladder query answer and by a resync under a venue id other than its record's is not resolved off the ladder and no later command names the retired id.

#### FBC-3il fbc-conformance suite: amend_ack, mixed_batch and unknown_on_timeout over the stub server and the runtime's order-entry session — 2026-10-08 · 9b321bf

Intent: BT-502's first criterion, checks that need the venue answering over a connection (design §6, restated):
- amend_ack: an accepted amend surfaces as OrderUpdate Amended; where the venue's amend ack is RpcReplyOnly, synthesized from the reply.
- mixed_batch: a batch with some items accepted, some rejected and one unanswered gives each item its outcome, and the timeout marks every remaining item Unknown.
- unknown_on_timeout: an unanswered order request becomes Unknown and is never written a second time.

Scope in crates/fbc-conformance: the checks run fbc-runtime's order-entry session against the stub server answering from the requests it reads (FBC-xg7); commands are authorized through fbc-oms as live (FBC-ob2).
Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack).

Serves BT-502. Decisions: 0005, 0014, 0025.

**Done when:** Done when the conformance toy passes amend_ack, mixed_batch and unknown_on_timeout through the suite macro, each running fbc-runtime's order-entry session against the stub server with replies computed from the requests, and a test shows mixed_batch failing against a toy variant that reports every item of a timed-out batch Accepted.

#### FBC-3f8z Paradex exec codecs report a refused REST login with its HTTP status and Paradex's error code/message (never the token, signature or key), as an event the consumer can show — 2026-10-08 · 6927738

Found by the owner's first testnet run of testnet_trade (2026-10-09): the order socket's connection ended 5 times in 15 s and the run stopped with 'TIMEOUT login', printing no reason. The coordinator probed the testnet order socket (SBE 1:2 handshake opens and stays open) and read crates/venues/fbc-venue-paradex/src/exec/read_only.rs on_http: when the REST login gives no token, the codec closes the connection ('the Paradex login gave no token') and asks for a reconnect, but the HTTP status and Paradex's error body (e.g. an invalid-signature or account-not-found code) are reported nowhere — LoginCycle::on_answer's error is dropped — so neither the owner nor the sample can tell a wrong key, an L1 address, a mainnet key on testnet or a non-onboarded account apart. Java logs the code and message of a refusal. Note for the owner (not code): Paradex derives the L2 key per network, so a mainnet key does not log in on testnet. Probe also showed Paradex now offers SBE schema version 3 (its 400 for a query-less URL says 'append ?sbeSchemaId=1&sbeSchemaVersion=3'); version 2 still works — file a separate ticket if a move to 3 is needed.

**Done when:** Done when tests show a refused login (HTTP 4xx with a Paradex error body) and a transport failure each produce an event naming the HTTP status and Paradex's error code and message, with no token, signature, key or account secret in it (checked by the same secret search the rehearsal uses), and the connection still closes and reconnects as before.

#### FBC-657c fbc-oms: a held (unissued) place is never stranded — dropping its PermittedCommand releases it, and any outcome for it while unissued is refused NotIssued — 2026-10-08 · 53e89e7

Reviewer B on PR #133 (FBC-0d9k), open at merge. RB133-2: a held place whose PermittedCommand is dropped (early return, let _ =, passed to amend_not_submitted, an OtherRegistry refusal) can never be released: on_outcome(NotSent) returns NotIssued, the ladder never escalates it (no sent_at), and cancellable().cancel() gives AwaitAck, so no cancel is sent. The order stays PendingNew and keeps its cap headroom until restart; under the owner's $11 per-side resting cap, one leaked place blocks that side — exactly what the testnet_quote loop (FBC-elg7) would hit. RB133-1: on_outcome refuses only NotSent/Rejected for a held place; Accepted and Unknown outcomes by client id still apply and the held command stays authorizable (scratch-confirmed), so a misreporting consumer can send an order the ladder already resolved. crates/fbc-oms/src/permit.rs ~122, registry.rs ~662.

**Done when:** Done when tests in crates/fbc-oms/tests show a dropped PermittedCommand for a held place releases its order and cap headroom, and an Accepted or Unknown outcome for an unissued place is refused NotIssued with the command no longer authorizable.

#### FBC-y6y fbc-conformance suite: resync_after_reconnect, two_phase_ack and reject_coverage — 2026-10-08 · 528177a

Intent: BT-502's first criterion (design §6, restated):
- resync_after_reconnect: a reconnect leads to a resync and to no order re-placed.
- two_phase_ack: on a TwoPhase venue a provisional acceptance is followed by a final one or an asynchronous reject within the window; on a SinglePhase venue no provisional acceptance appears.
- reject_coverage: every venue code in the fixture's reject table maps to a RejectKind, Other only where the table says so.

Scope in crates/fbc-conformance: over the stub server and fbc-runtime's order-entry session as FBC-3il; the tests take the leases (0013).
Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack).

Serves BT-502. Decisions: 0005, 0013, 0014, 0025.

**Done when:** Done when the conformance toy passes resync_after_reconnect, two_phase_ack and reject_coverage through the suite macro over the stub server, and a test shows resync_after_reconnect failing against a toy variant that re-places an open order after a reconnect.

#### FBC-g3bw Paradex: a later OrderEvent still carrying an earlier modify's request_info is not a second reject or amend of the order — 2026-10-08 · 7195ab3

Intent: Reviewer B's RB85-1 on PR #85 (FBC-aml). Paradex's 'Get order' REST page returns request_info as a field of the order, so it is plausibly an attribute that persists on later updates of the same order, not news about one modify. FBC-aml's decoder treats every version-2 event's request_info as fresh: it throws away requestId (the only field tying a status to one modify), so a later update (a fill, say) still carrying an earlier amend's REJECTED pushes another AsyncReject{op: Amend}, and a stale SUCCESS turns a later update into Amended instead of Open (both confirmed by a scratch test in review).

Failure scenario: amend #1 is REJECTED; amend #2, which raises the total, is in flight; a fill update still carrying #1's REJECTED looks like a reject of #2. A consumer that settles #2 on it while the venue applies #2 undercounts resting exposure, putting the I6 inventory cap and the per-side resting cap at risk. Nothing consumes AsyncReject yet (fbc-core only defines it), so this is P2, not P1; it must land before any consumer settles a Paradex amend from an AsyncReject.

Scope in crates/venues/fbc-venue-paradex/src/exec/: either carry requestId to the consumer with the reject/amend, or have the codec report request_info only when an order's (requestId, requestStatus) changes, whichever the session's codec state allows (a choice beyond 0054 is a new decision record). The Paradex consumer must never settle an amend in flight on such a reject alone. FBC-8xr's testnet run supplies the evidence: does request_info persist on later updates, and what requestId echoes (our request's JSON-RPC id, or the venue's).

Serves BT-402. Decisions: 0054.

**Done when:** Done when a test in crates/venues/fbc-venue-paradex/tests/ decodes two hand-built OrderEvents of one order carrying the same requestId with REJECTED (and, separately, with SUCCESS) for MODIFY_ORDER, the second a later fill update, into exactly one AsyncReject of the amend (one Amended), the second event an order update in the order's own state, and a new requestId's status is reported again.

#### FBC-648o fbc-conformance suite: a Setup hook that brings each freshly built codec to its authenticated state before the encoding checks run — 2026-10-08 · b60ea0e

Discovered by Codex on PR #121 (FBC-onw, r4216200681). Every encoding check in the suite (caps_truthful, commands_selfcontained, signing_golden; and encode_deterministic and price_grid from FBC-2re) encodes on a codec straight from VenueFactory::exec_codec. ParadexExec::encode returns NotSent(Disconnected) for every command except a query until its session has authenticated on the connection (crates/venues/fbc-venue-paradex/src/exec/codec.rs, encode). So FBC-6oj cannot pass those checks on Paradex as the suite stands now. The conformance toy encodes without authenticating, which is why the suite has not hit this. Proposed: Setup gains an optional bootstrap that takes a freshly built codec through on_open and the venue's recorded authentication reply (fed through on_frame in the venue's DecodeScope) before any check encodes. The harness applies it wherever it builds a codec. commands_selfcontained's 'nothing seen' still means no order state; an authenticated session holds no order state. Serves BT-502 and FBC-6oj. Decisions: 0005, 0014, 0071.

**Done when:** Done when Setup carries an optional bootstrap that the suite's harness applies to every codec it builds before encoding, a conformance-toy variant that refuses NotSent(Disconnected) until authenticated passes caps_truthful, commands_selfcontained and signing_golden with the bootstrap and fails each without it, and the crate docs describe the hook.

#### FBC-wyv2 fbc-conformance: the order-entry checks' own registry starts on a venue whose OrderCaps.snapshot_source is Untrustworthy — 2026-10-08 · fca8ba7

Found running the suite on Paradex for FBC-6oj (a local run on the FBC-648o head). Live::run's Oms::new (crates/fbc-conformance/src/suite/live.rs) arms fbc-oms on the setup's first instrument after a flat ResyncSnapshot of the suite's own making, resynced under the venue's own OrderCaps. Paradex declares snapshot_source Untrustworthy (decision 0054), so that resync never seeds the position (decision 0055) and Registry::start refuses with PositionUnknown(InstrumentId(1)). Every order-entry check (amend_ack, mixed_batch, unknown_on_timeout, resync_after_reconnect, two_phase_ack, reject_coverage) then fails before it exercises anything, on any venue that declares Untrustworthy or None. With the suite's own snapshot taken under a copy of the caps whose snapshot_source is Trustworthy (a local probe), resync_after_reconnect and unknown_on_timeout pass on Paradex. Options: (a) take the suite's own flat snapshot as trustworthy, since the suite made it and the stub answers flat by construction; (b) seed by hand under Registry::for_testnet_run(TestnetRun::owner_assisted()), which decision 0067 reserves for the owner's testnet run. Recommendation (a): it is test-only and leaves 0067's TestnetRun to the consumer. No production code changes either way. Blocks FBC-6oj, which blocks FBC-8xr's chain.

**Done when:** Done when the six order-entry checks start fbc-oms (no PositionUnknown refusal) on a conformance-toy variant declaring OrderCaps.snapshot_source Untrustworthy, shown by a test in crates/fbc-conformance/tests/, and the toy declaring Trustworthy still passes them.

#### FBC-48j7 exec_gate: facts are pruned to markets with something held, so an order held for good does not grow them per reconnect; admits() allocates nothing when nothing is unprotected; 0080's wording matches the code — 2026-10-08 · 3a8d8d2

Reviewer B on PR #127 (FBC-nvxn), open at merge. RB-nvxn-5 (P3, raised here to P2 as an unbounded growth): crates/fbc-runtime/src/exec_gate.rs ~411-413 resets facts only when nothing is held after a resync; while an order stays held, every later epoch's resync window adds facts for every market and none are pruned (probe: one order held on INST, 20 reconnects with 10 cancel events each elsewhere -> facts.ended.len() 200). An order held for good (a lagging id where amends issue new ids, a query answering found: None, or a consumer without on_unprotected) grows it without bound — the cost decision 0080 says the runtime avoids. RB-nvxn-3: Gate::admits builds a Vec<InstrumentId> on every place/batch/amend even when nothing is unprotected (latency path). RB-nvxn-6: 0080 says a consumer without on_unprotected leaves markets held 'for the epoch' (they stay held across epochs) and other wording no longer matches.

**Done when:** Done when a test shows facts stay bounded across many reconnects while one order stays held, admits() returns without allocating when nothing is unprotected, and 0080 (or an augmenting record) describes the code as it is.

#### FBC-3pv6 fbc-conformance: mixed_batch takes the venue's batch failure semantics (a per-item error Unknown, a missing item Unknown in the same reply) rather than a fixed accept/reject/silent scenario — 2026-10-09 · 0fff388

Codex r4223435597 on PR #129 (FBC-3il). mixed_batch answers a batch of three Accept, Reject, Silent and requires item 1 Rejected and item 2 Unknown only after its deadline. Under decision 0069 the Paradex codec maps a per-item batch error to Unknown and a reply holding fewer results than items to Unknown for the rest in the same decode call (crates/venues/fbc-venue-paradex/src/exec/reply.rs), while a coded top-level error rejects the whole request. A conforming Paradex codec therefore fails mixed_batch on item 1 (not Rejected) and item 2 (reported before the clock moves). The toy, which the FBC-3il done line covers, holds answered items until the request completes and is unaffected. Scope: let the adapter's OrderEntryStub (or its caps) state how its venue answers a refused item and an unanswered item of a batch (refused item: Rejected or Unknown; unanswered item: at the deadline or in the reply), and judge mixed_batch by that statement; or skip by name where the venue's batch protocol cannot answer an item silently. Must land before FBC-6oj runs the suite on Paradex.

**Done when:** Done when mixed_batch passes a toy variant answering as decision 0069 has Paradex answer (a per-item error Unknown, a missing item Unknown in the reply), declared so by its setup, still fails the toy that reports every item of a timed-out batch Accepted, and a test shows a variant breaking its declared semantics fails.

#### FBC-2905 fbc-conformance: an order-entry case file answers a resync over HTTP, so restart_cid runs on a venue that resyncs over REST — 2026-10-09 · 8721ea1

Found preparing FBC-6oj. restart_cid (crates/fbc-conformance/src/suite/ids.rs) needs restart_cid/resting.frames to show orders of ours resting in a resync's answer (ExecEvent::ResyncOrder). A case file's `resync` line calls ExecCodec::resync, and the case format (src/suite/frames.rs) has only `text` and `hex` frame lines: it cannot answer the HTTP reads that resync asks for. Paradex resyncs over REST only (GET /orders and GET /positions, crates/venues/fbc-venue-paradex/src/exec/read_only.rs, start_resync), and its order events (OrderEvent, schema 1:2) give ExecEvent::Order, never ResyncOrder. So restart_cid cannot pass on Paradex: it reports 'shows no order of ours resting in a resync's answer'. The frames.rs docs already say a venue whose fills or positions arrive only in HTTP responses is not modelled. Scope: a case line that answers the codec's oldest unanswered HTTP request (or the one its tag names), for example `http <status> <body>` with the body as text on one line, handed to ExecCodec::on_http in the venue's decode scope; restart_cid, position_signed and decoder_deterministic read it like any other line. Blocks FBC-6oj.

**Done when:** Done when a conformance-toy variant that resyncs over HTTP passes restart_cid from a case whose resync is answered by an http line, a variant whose HTTP answer shows nothing of ours resting still fails restart_cid, and frames.rs documents the line.

#### FBC-0hfl fbc-runtime: an order-entry session journals each request deadline it fires into on_rpc_timeout, at the stamp its events carry — 2026-10-09 · 2d57152

Found while building FBC-2pr: the order-entry session stamps each request deadline that falls due unanswered from the shard clock (ExecSession::time_out while connected, Between::apply while it waits to reconnect, decision 0057) and hands it to the codec's on_rpc_timeout, which reports the request Unknown. No journal record carries that firing: replay cannot call on_rpc_timeout where the live session did, and the ingest sequence the stamp took is a gap no Degraded marker explains (the gap 0041 closed for control frames). FBC-2pr's done line names codec timers, which Record::Timer carries; a deadline firing is not a codec timer, and its TimerTag space is the codec's, so it needs a record kind of its own. Scope: in crates/fbc-journal a record holding the stamp and the request id, in a new format version whose reader still reads the older ones (or the unreleased version 6, as 0040/0041 shared version 5, if no version-6 journal has shipped); in crates/fbc-runtime the session writes it under Safety (it settles an order-affecting request to Unknown) where it stamps the firing, connected or waiting to reconnect. Serves BT-402. Decisions: 0006, 0041, 0057.

**Done when:** Done when a test in crates/fbc-runtime/tests/ journals an order-entry session whose request is unanswered at its deadline, once while connected and once while waiting to reconnect, reads back a record naming the request at the stamp its Unknown event carried, finds the session's ingest sequences with no gap a Degraded marker does not explain, and segments of the previous format version still read.

#### FBC-tjey fbc-oms: an order whose amend or cancel that put it on the Unknown ladder is still unanswered is resolved off it once a later command is refused — 2026-10-09 · 7dca303

Discovered from FBC-e90m (PR #131, Reviewer B RB-e90m-1). The PR keeps an order on the ladder while any tombstone is unanswered, but the same reasoning applies to the ordinary amend or cancel whose Unknown (or NotFound) outcome put the order on the ladder (OrderRecord::ladder_cause). A later command replaces the intent; when it is refused or not sent (a safety cancel, or a tombstone answered that way), intent is None, and resolve() (ladder.rs) lets a query answer or resync showing the order Open take it off the ladder with a Live permit, although the first cancel may still remove it (its late final acceptance then lands as (_, Accepted) => Unchanged, the record staying Open). Reproduced on f68a1f7: cancel_unanswered (cancel 50 Unknown), then cancel 4 refused (Other) and a resync showing Open => resolved Open, live() Ok; same with tombstone 9 refused and a query answer. intent_settled already documents that a later command settled leaves the first one's fate open, but resolve() does not consult it. Decide whether resolve() should also require the ladder cause answered (an Unknown cause then holding the order on the ladder until a tombstone ends it), consistent with FBC-e90m. Serves BT-402. Decisions: 0005.

**Done when:** Done when a test in crates/fbc-oms/tests/ shows an Open order whose cancel went Unknown, after a later safety cancel or tombstone is refused, stays on the ladder (no Live permit) when a query answer or resync shows it Open, and the first cancel's late final acceptance then ends it Canceled.

#### FBC-pn85 fbc-conformance: the order-entry checks wait for the opening and a submission by an event with a wall-clock watchdog, not a count of yields — 2026-10-09 · 0916f1c

Codex r4225615869 on PR #129 (head f4c48fb). Ctx::ready and Ctx::send (Ctx::settle) and Ctx::answered give up after TURNS (100,000) scheduler yields. On a loaded host the loopback connection, the opening's replies or the request's write could take longer, and a conforming adapter would then fail loudly (opening never took places / request not sent). This is never a silent pass (unlike the gate failure FBC-3il fixed with Step::Barrier), but it is load-sensitive. Replace the yield bound with waits on events (the stub's script position, the handler's on_submitted, may_place) bounded by a wall-clock watchdog, keeping the failure-path tests fast (the watchdog configurable per test).

**Done when:** Done when ready(), send() and answered() end on an event or a wall-clock watchdog rather than a yield count, the existing failure-path tests (mute opening, refusing reply, request not sent) still fail within 5 s each, and suite_orders passes 50 runs in a row with another cargo build running.

#### FBC-ypq9 Paradex ModifyRequests stays bounded for a long-lived order requoted by amending: entries settled by a later event are dropped, not only on CLOSED — 2026-10-09 · 6287305

Reviewer B RB139-1 on PR #139 (FBC-g3bw). crates/venues/fbc-venue-paradex/src/exec/order.rs ~106: ModifyRequests::is_news only inserts; entries leave only by forget on CLOSED. A resting order requoted by amending (the normal maker pattern) adds about two (requestId, status) entries per amend without bound — one order amended every 250 ms grows ~690k entries a day. Keep only what a later re-delivery could still repeat (e.g. the pairs since the order's last settled event, or a bounded window with a documented consequence), with decision 0085's rule unchanged.

**Done when:** Done when a test amends one resting order thousands of times and shows ModifyRequests stays within a stated bound while a repeated old request_info is still not reported twice within that bound.

#### FBC-6oj fbc-venue-paradex passes the conformance suite — 2026-10-09 · 8a11fc1

Intent: design §6 step 12 and §14 M2's full conformance suite for Paradex, before any testnet or live order (BT-402 depends on BT-502).

Scope: crates/venues/fbc-venue-paradex/tests/conformance.rs invoking fbc-conformance's suite macro with ParadexFactory and a fixture directory of hand-built frames in Paradex's documented shapes (the continuity check's longer-block sub-case included) and golden encodings whose signatures are the Java vectors' (fixtures/paradex/signing); fbc-conformance and fbc-runtime as dev-dependencies. A defect a check finds that is larger than a local fix becomes a follow-up ticket that blocks FBC-8xr, never a skipped check.

Serves BT-402, and BT-502's suite. Decisions: 0003, 0016, 0025.

**Done when:** Done when crates/venues/fbc-venue-paradex/tests/conformance.rs invokes fbc-conformance's suite macro with ParadexFactory and a fixture directory of hand-built frames and golden encodings whose signatures are the Java vectors', and every check passes or is skipped only as vacuous under Paradex's caps, by name.

#### FBC-x69b Sample testnet_trade: log in to Paradex TESTNET, resync, place one post-only order away from the touch through fbc-oms, confirm the ack, cancel it (owner-run) — 2026-10-07 · b2881e2

Intent: the owner (2026-10-06) wants to try a sample app that places a trade on Paradex; first on TESTNET only (owner choice C: no live Paradex session before a record flips snapshot_source to Trustworthy). Scope: owner-run example (same examples crate as md_watch): refuses any non-testnet base URL or chain id (enforced in code, tested); reads the testnet account address and key from environment variables into fbc-core Secrets in the example's src/auth* (credential code lives on a review path, decision 0009, so this ticket waits for the owner's review); logs in (FBC-mz1), opens the Paradex order-entry session, arms cancel-on-disconnect, resyncs (snapshot_source Untrustworthy: hand-seeding is allowed ONLY for this owner-assisted testnet run per choice C, stated in output), Starts the market under caps (inventory $50, resting one $11 L0 per side), places ONE post-only limit order of about $11 well away from the touch through an fbc-oms Authorization, waits for the ack, cancels it, waits for the cancel ack, prints each step with timings, then Stops (kill switch + cancel all) and exits. Never a crossing order. Decisions: 0005, 0009, 0012, 0013, 0048, 0054.

**Done when:** Done when an integration test runs testnet_trade against a local Paradex stub (conformance stub with scripted login, order acks and cancel acks) with synthetic credentials and asserts the step sequence (login, arm, resync, start, place, ack, cancel, cancel ack, stop) with exactly one place and one cancel sent, a mainnet URL or chain id is refused before any connection, no credential appears in output or logs, and scripts/check.sh passes.

#### FBC-xji8 Acceptance program paradex_testnet_acceptance: drives FBC-8xr's script on Paradex TESTNET (place, batch, amend, cancel, cancel-many, cancel-on-disconnect, REST-vs-stream snapshot comparison) and writes the evidence report (owner-run) — 2026-10-11 · 26564dd

Discovered from FBC-x69b (owner answers 2026-10-07; Beads allows one dependency type per target, so FBC-x69b is recorded as a blocker).

Intent: owner answer Q3 (2026-10-07): "fbc-examples program (Recommended)" — "A new owner-run acceptance program in fueledbychai-rs. About 1-1.5 weeks to the flip. It isn't ticketed yet; I'd file it." This re-answers OQ-smoke-tool for FBC-8xr (owner default 2026-10-04: chaiwala-rs cw-venue smoke, CW-a21). FBC-8xr's run is performed with this program; the 'trust Paradex snapshots' decision ticket cites its report.

Scope: an owner-run, TESTNET-ONLY program in the fbc-examples crate, never run in CI, that drives FBC-8xr's script on Paradex testnet, journaled, one run each, under caps from flags (inventory $50, resting $11 per side) and a registry built for TestnetRun::owner_assisted() (decision 0067, hand seed after the first resync):
1. place (post-only, away from the touch), 2. batch create, 3. amend (one order; records modify of a partly filled order if one arises, order.modify size as the total, request_info persistence and requestId echo for FBC-g3bw), 4. cancel (incl. cancel by client id before the ack if attempted), 5. cancel-many, 6. cancel-on-disconnect (drop the socket; confirm the venue cancelled).
- The REST snapshot comparison for owner answer C: after each step, GET /orders and GET /positions against the orders/fills stream — does the snapshot include every order the stream has acknowledged and omit every order it has ended, how long it lags, do positions match fills; also GET /orders pagination, GET /positions signed size with LONG/SHORT and CLOSED at size 0, and GET /orders-history?client_id= lag (FBC-0sc's items).
- Record every item FBC-8xr's notes list (FBC-uiy fill side/realizedFunding/feeCurrency/fill id repeats; FBC-4zz funding without fill ids, PositionEvent size and CLOSED events; FBC-olg's undocumented values) and map each outcome to the order lattice.
- Per-IP limit check (design §13.3): run from the deployment box; records whether Paradex's per-IP limit covers WebSocket order methods.
- Scrubbed fixture capture: writes a scrubbed slice of the journal for fixtures/paradex/exec-recorded/ (account values replaced, no token; journal keeps keyed hashes only) with a README naming date and method; scripts/privacy-check.sh must pass on it.
- Writes an evidence report (markdown) the snapshot-flip decision record can cite: per step, the commands sent, outcomes, lattice states, the REST-vs-stream table, and pass/fail per question.
- Refuses any non-testnet URL or chain id before connecting; credentials from environment variables via FBC-x69b's src/auth reading (review path, decision 0009); synthetic credentials only in tests.
- docs/: a grep of docs/ on origin/main 87f4e6f finds no OQ-smoke-tool or cw-venue smoke text (it is recorded only in Beads, FBC-8xr and FBC-vgl, and in the design's §6 step 15, outside this repo). This ticket's PR re-greps docs/ and updates any text then naming FBC-8xr's run tool, and documents the program in the fbc-examples README; that docs/ edit is in this ticket's scope.

Blockers: the open tickets FBC-8xr lists before its run (FBC-6oj, FBC-2pr, FBC-8mv, FBC-e8i; FBC-dm9 is closed) plus FBC-x69b. FBC-8xr depends on this ticket.

Decisions: 0005, 0006, 0009, 0016, 0054, 0067.


**Done when:** Done when an integration test runs the program against fbc-conformance's stub server with synthetic credentials and asserts each scripted step (place, batch create, amend, cancel, cancel-many, cancel-on-disconnect) is sent once and its outcome mapped to the order lattice in the written report, the report includes the GET /orders and GET /positions versus stream comparison table, the scrubbed fixture output passes scripts/privacy-check.sh with no token or account value, a mainnet URL or chain id is refused before any connection, and scripts/check.sh passes.

#### FBC-elg7 Sample testnet_quote: a TESTNET-ONLY fixed-offset two-sided quoting loop through the ExecutionPlanner and fbc-oms, cancel-and-replace only, a plumbing test not a strategy (owner-run) — 2026-10-11 · 80ffb20

Discovered from FBC-x69b (owner answers 2026-10-07; Beads allows one dependency type per target, so FBC-x69b is recorded as a blocker).

Intent: owner answer Q2 (2026-10-07): "fbc-examples sample (Recommended)" — "A testnet-only testnet_quote sample in fueledbychai-rs that quotes a fixed offset around the touch, labelled as a plumbing test, not a strategy. About 3-4 days after the first order. It's a public repo, but a fixed offset reveals nothing about your model." Per owner answer Q1 (2026-10-07), FBC-8mv must pass before this continuous loop.

Scope: an owner-run, TESTNET-ONLY program in the fbc-examples crate (beside md_watch and FBC-x69b's testnet_trade), never run in CI. Pipeline, repeatedly: Paradex market data (the touch) -> a fixed-offset two-sided fbc-oms DesiredBook (one ~$11 L0 post-only GTC limit per side; bid/ask offsets from flags) -> fbc-oms ExecutionPlanner -> fbc-oms (caps from flags: inventory $50, resting $11 per side; no defaults) -> fbc-runtime's order-entry session -> Paradex testnet.
- Cancel-and-replace only, never an amend: the planner is handed Paradex's OrderCaps with amend set to None, so permit::amend_shape answers NotAmendable and every change is the planner's cancel, then a place once the order is terminal (no live Paradex amend before FBC-8xr, per FBC-xzp's notes). Paradex declares cancel_before_ack false, so one order never has two commands in flight.
- Cancel-on-disconnect armed and a resync on every epoch (fbc-runtime, FBC-w19); nothing re-placed after a reconnect until the resync ends.
- snapshot_source is Untrustworthy (owner answer C to RB-olg-3): the registry is built with Registry::with_caps(caps).for_testnet_run(fbc_oms::TestnetRun::owner_assisted()) (decision 0067) and each market is seeded by hand after the first resync; a restart needs a new hand seed (nothing re-uses an earlier seed). Before Start, any own open order on the instrument is cancelled (instrument cancel-all under the exclusive lease, never an account cancel-all).
- Stop (kill switch + cancel all) on Ctrl-C, after a --duration flag, on any resync position mismatch, on any order going Unknown (the sample does not drive the Unknown ladder: Paradex has no order query in it yet, FBC-m8vm), and when the order-entry session ends.
- Refuses any non-testnet base URL or chain id (testnet is PRIVATE_SN_POTC_SEPOLIA) before connecting; credentials from environment variables into fbc-core Secrets (reuse FBC-x69b's src/auth reading; a review path, decision 0009); synthetic credentials only in tests.
- Prints each step (plan, each cancel/place with its client id, acks, fills, resyncs, stop) with timings; README and --help say it is a plumbing test, not a strategy, and quote nothing about any model.
- Reuse FBC-x69b's ExecHandler -> Registry glue, promoting it into the fbc-examples library (src/) if both programs need it.

Blockers (verified 2026-10-07 on origin/main 87f4e6f with bd show and the code each names):
- FBC-x69b (first testnet order; the auth/glue it builds) and FBC-8mv (owner Q1: must pass before the continuous loop).
- FBC-ubsw: the replace path sets slot.replacing at crates/fbc-oms/src/planner.rs (the amend_shape-refused branch) and never clears it when the replace-cancel is NotSent/Rejected, so the loop's every replace hits it.
Not blockers, and why:
- FBC-45et, FBC-5fma, FBC-i7mf, FBC-wua8: amend-only; the loop never amends.
- FBC-fto2: Paradex's OrderCaps include Limit, GTC and post_only, so the loop's one shape is never excluded; the sample checks its shape against the caps at startup and refuses to run otherwise.
- FBC-tno9: needs two commands of one order in flight (an amend, or a cancel before the ack); with amend None and cancel_before_ack false that never happens.
- FBC-e90m, FBC-k2w9: Unknown-ladder paths (tombstones, query answers); the sample never calls Registry::ladder and stops on Unknown; Paradex has no order query (FBC-m8vm).
- FBC-6ezy: SubmitRefusal::OtherAccount cannot occur (one account), and Ended means the session ended, on which the loop stops.
- FBC-0d9k: one account, one registry, every command authorized and submitted in the pass that built it and never retained; worst-case inventory counts own resting orders, and unheld own orders are cancelled before Start.
If the loop is ever extended to amend or to drive the Unknown ladder, those tickets become blockers.

Decisions: 0005, 0009, 0012, 0013, 0054, 0060, 0065, 0067.


**Done when:** Done when an integration test runs testnet_quote against fbc-conformance's stub server with synthetic credentials for several requote cycles and asserts no amend frame is ever sent, every replace is a cancel acknowledged before the next place on that level and every place is within the $50 inventory cap and the $11 resting cap per side, after a scripted reconnect an instrument cancel-all is sent before any place, a resync position mismatch Stops it (kill switch + cancel all) with no place after, a mainnet URL or chain id is refused before any connection, no credential appears in output or logs, and scripts/check.sh passes.

#### FBC-mu1o Paradex order.create_batch sends its params as a bare JSON array of signed order requests, not {"orders":[..]} (refused live on testnet) — 2026-10-15 · f08af27

Found by the owner's acceptance run on Paradex TESTNET (2026-10-16, report 20261016T002121Z, PR #151 head 126579d, HYPE-USD-PERP): the batch step's order.create_batch (request 5: buy 0.33 @ 32.7869 and sell 0.09 @ 118.5706, post-only) was refused with JSON-RPC error {code: -32602, message: 'invalid method parameters', data: 'json: cannot unmarshal object into Go value of type []*requests.OrderRequest'} (scrubbed fixture 0016-frame.json). crates/venues/fbc-venue-paradex/src/exec/encode.rs encodes it as {"orders":[..]} (module doc line 17); Paradex wants params to BE the array of order requests. The Java client never implemented create_batch, so the shape came from the docs and was never checked live. order.create, order.modify, order.cancel and order.cancel_batch work live (testnet_quote's Stop batch-cancelled two orders). Also verify the reply shape the decoder expects ({"results":[..]}, reply.rs) against a live batch answer in the next acceptance run, and keep the item-level outcome mapping (decision 0069) unchanged.

**Done when:** Done when a test shows order.create_batch's frame has params as a JSON array of signed order requests (each item as order.create's params), the decoder accepts the batch reply in the shape Paradex documents for the array form, the existing batch tests are updated, and the owner's next acceptance run passes its batch step.

#### FBC-6fnc paradex_testnet_acceptance gains the owner-approved testnet fill step (one ~$11 IOC that fills, then a reduce-only flatten) so the report shows GET /positions following fills; plus Codex's evidence-accuracy findings on d3367da — 2026-10-15 · 2cc13c8

Owner decision 2026-10-15, quoted exactly: question 'To get the positions-follow-fills evidence the trust decision needs, may the acceptance program send one small order that actually fills on testnet?' -> 'Yes, one ~$11 testnet fill (Recommended)' (option text: 'Testnet only: one IOC of about $11 against a resting order, under the $50 inventory cap, then flatten with a reduce-only IOC. That proves GET /positions follows fills, and whether amend size is the total or the remainder on a partly filled order. A small agent round adds the step.'). Context: the owner's first full run (2026-10-15, ETH-USD-PERP, report 20261015T222347Z, DONE ok) answered (a),(b),(d),(e), both cancel-on-disconnect cases and the IOC cancel reason, but (c) positions-follow-fills and the FBC-b0z9 total-vs-remaining amend were 'not exercised'. Scope: (1) a FILL step, TESTNET ONLY, behind an explicit --allow-fill flag: one IOC of about --order-usd that takes resting liquidity, inventory never past --inventory-cap-usd; then compare GET /positions with the stream's fills and PositionEvent; then flatten with a reduce-only IOC on the other side and compare again. It runs only when BOTH sides of the book have resting liquidity (so it can always flatten); otherwise it is skipped with the reason, never leaving a position it cannot flatten. (2) if a book level smaller than the order exists, a partly-filled resting order (a non-post-only GTC limit at that level) is amended to record whether order.modify's size is the total or the remainder (FBC-b0z9); otherwise 'not exercised'. Record fill ids, side, fee currency, realized P&L/funding fields (FBC-uiy/4zz questions). (3) Codex on d3367da: r4285575623 P1 (check positions too before each cancel-on-disconnect, so 'every step passed' cannot coexist with (c) NO); r4285575635 P1 (compare must re-read what the stream expects after REST polling starts, so a lagging REST answer never matches an old snapshot); r4285575668 P1 (a failed cancel-on-disconnect must not keep the order up another --cod-wait before the reconnect's Safety cancel); r4285575649 P2 (the order-book read must not take ~2x --step-timeout). (4) a book size or price off the --tick/--step grid is reported as 'not on the --step/--tick grid; check them against GET /markets', not Malformed. The FBC-iaft resting-cap conversion stays deferred.

**Done when:** Done when stub tests show: the fill step runs only with --allow-fill on a two-sided book, never exceeds the inventory cap, flattens, and its report compares GET /positions with the fills before and after; the partly-filled amend is recorded or 'not exercised'; each Codex item is fixed with a failing-first test; an off-grid book gives the grid message; and scripts/check.sh passes.

#### FBC-8xr Paradex testnet acceptance with the owner: place, batch create, amend, cancel, cancel-many and cancel-on-disconnect, one run each (owner-assisted, not sprint) — 2026-10-16 · 9a4f4a8

Intent: BT-402's third criterion (design §12.1: one Paradex testnet run per command type before M2). It needs a funded testnet account and its credentials, which agents never hold (0009), so this ticket is deferred and is not a sprint ticket: only the owner un-defers it.

Scope, with the owner:
- Run through the consumer's smoke tool (owner question OQ-smoke-tool; recommended chaiwala-rs cw-venue smoke, design §6 step 15), journaled: one run each of place, batch create, amend, cancel, cancel-many and cancel-on-disconnect.
- Confirm or correct FBC-olg's undocumented values (modify of a partly filled order, cancel by client id before the ack, fills replayed after a reconnect, batch sizes, cancel-on-disconnect behaviour) and that order.modify's size is the total; a correction is a new decision record.
- From the deployment box, design §13.3's check of whether Paradex's per-IP limit covers WebSocket order methods, setting the IP rate limit from its result.
- Commit a scrubbed slice of the journal as fixtures under fixtures/paradex/exec-recorded/ (not a SYNTHETIC directory), account values replaced and no token (the journal keeps only keyed hashes), with a README naming the date and the method, and rerun the Paradex exec decoder tests on it.

Serves BT-402. Decisions: 0006, 0009, 0016.

**Done when:** Done when the committed report of one Paradex testnet run per command type (place, batch create, amend, cancel, cancel-many, cancel-on-disconnect) shows each outcome mapped to the order lattice with no lattice violation, the scrubbed recorded frames pass the Paradex exec decoder tests, scripts/privacy-check.sh passes, and any capability value the run contradicted is corrected by a new decision record.

#### FBC-2f7w Record the decision: Paradex snapshot_source flips to Trustworthy (or stays Untrustworthy) on FBC-8xr's evidence — 2026-10-16 · 777450a

Intent: owner answer C to RB-olg-3 (2026-10-06): Paradex's snapshot_source stays Untrustworthy until a NEW decision record flips it on testnet evidence; no mainnet Paradex session before that record. This ticket writes that record: flip snapshot_source to Trustworthy, or keep it Untrustworthy, on FBC-8xr's evidence.

Scope: one decision record under docs/decisions/ (next free number at merge) and, if it flips, the one-line change to Paradex's declared snapshot_source in crates/venues/fbc-venue-paradex with its test. The record cites FBC-8xr's committed evidence report (written by the FBC-8xr acceptance program) for: (a) whether GET /orders includes every order the orders stream has acknowledged and omits every order the stream has ended, at every comparison point; (b) the observed lag between a stream event and its REST reflection; (c) whether GET /positions matches the position implied by fills, signed size with LONG/SHORT side and CLOSED positions at size 0; (d) whether GET /orders paginates; (e) GET /orders-history?client_id= lag. If any answer is no or unmeasured, the record keeps Untrustworthy and names what would change it. Until this record is accepted, hand-seeding (decision 0067, TestnetRun::owner_assisted()) remains the only way to arm a Paradex market, and only for owner-assisted testnet runs; FBC-vgl (first live Paradex order) must not run before it.

Review path: decision records and caps are owner-reviewed; agents never accept this record.

Decisions: 0005, 0009, 0067.


**Done when:** Done when a new decision record under docs/decisions/ cites FBC-8xr's committed testnet evidence report for each of: GET /orders completeness against the orders stream (acknowledged orders present, ended orders absent), REST lag, GET /positions against the fills, GET /orders pagination and orders-history lag; states Trustworthy or Untrustworthy for Paradex's snapshot_source with the code and its test matching; and the owner has accepted the record.

#### FBC-p0aa Sample mainnet_smoke: the owner's first Paradex MAINNET order — testnet_trade's path on a separate small account, one ~$11 post-only order away from the touch, cancel, Stop, behind an explicit --mainnet confirmation (owner-run) — 2026-10-16 · 28185d7

Discovered from FBC-x69b. Owner decision 2026-10-09, quoted exactly: Q1 "How should the first small mainnet (prod) test happen, once the snapshot-trust decision is accepted?" -> "Library smoke first (Recommended)" (option text: "Right after the trust decision: a mainnet version of testnet_trade on a separate small account. One $11 post-only order away from the touch, then cancel and stop, with an explicit --mainnet confirmation flag. About 1-1.5 weeks from now. Proves the order path on prod before any model exists."). Scope: an owner-run fbc-examples program reusing FBC-x69b's path (login, cancel-on-disconnect arm, resync, Start under caps, one post-only order well away from the touch through an fbc-oms Authorization, ack, cancel, cancel ack, Stop) on Paradex MAINNET. Guards: refuses to run without --mainnet AND --sole-trader; URLs exactly https://api.prod.paradex.trade/v1 and wss://ws.api.prod.paradex.trade/v1; chain id read from GET /system/config and required to be PRIVATE_SN_PARACLEAR_MAINNET (verified 2026-10-09; the testnet's is PRIVATE_SN_PARACLEAR_TESTNET); caps $11 resting per side and $50 inventory unless the owner passes smaller; never a crossing order; every step timed out with a printed reason; login refusals reported with Paradex's status/code/message (FBC-3f8z). Seeding: under owner answer C a MAINNET market is armed only after a trustworthy resync, so this runs only once FBC-2f7w's record has made snapshot_source Trustworthy (no hand seed on mainnet; TestnetRun stays testnet-only). A SEPARATE Paradex mainnet account from the one Java trades (one quoter per account). Credential code is a review path (src/auth*): parks for the owner.

**Done when:** Done when an integration test runs mainnet_smoke against a local stub with synthetic credentials and asserts the step sequence with exactly one place and one cancel, a run without --mainnet or --sole-trader or with any non-mainnet URL or chain id (and a /system/config chain id other than PRIVATE_SN_PARACLEAR_MAINNET) is refused before any order, Start is refused unless the resync was trustworthy, no credential appears in output, and scripts/check.sh passes.

#### FBC-k7t7 fbc-core/fbc-oms: a venue declares whether its resync reads orders and positions at one instant; the shown-cumulative-fill rule refused where it does not — 2026-10-17 · 439923a

Context: Reviewer B's RB80-2 on PR #80 (FBC-38r), P2. The seed's rule 2 (the snapshot holds a fill when it shows the fill's order with a cumulative fill at least the fill's cum_after) is sound only if the snapshot's open orders and positions were read at one instant. PR #80 states that precondition in its decision record and in ResyncSnapshot's docs, but nothing enforces it: OrderCaps::snapshot_source declares trust in the open-order snapshot only. On a venue whose resync is two REST reads (positions, then open orders), a fill landing between them shows in the order's cumulative fill but not in the position, is held InSnapshot and never counted, so the inventory is too small and the $50 cap can be exceeded; the reverse read order counts it twice. Make it declared: a capability (or a field the codec sets on ResyncBegin) saying whether the snapshot is one read; where it is not, rule 2 does not place a fill (only arrival and time do, or the market stays unknown). No default (0009). Needs FBC-38r on main. Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack). Serves BT-402. Decisions: 0005, 0009, 0013; FBC-38r's decision record (PR #80, once on main).

**Done when:** Done when tests show a venue declaring a snapshot of two reads never has a fill placed in the seed by its order's shown cumulative fill (the fill counted, or the market left unknown), a venue declaring one read keeps today's placement, and the declaration has no default.

#### FBC-hpg6 Verify positions follow fills (owner condition in 0094): after the first fill and at Stop the session compares GET /positions with the registry's position and Stops on a mismatch that a re-read confirms — 2026-10-17 · c1ce20d

Discovered from FBC-2f7w (decision 0094, accepted by the owner 2026-10-16; Reviewer B RB155-1 and RB155-2 on PR #155). A session resyncs only once per connection epoch, so a mainnet session with fills and no reconnect never reads GET /positions after a fill and the owner's condition (positions follow fills) is never checked. Add, to the sessions that can fill (testnet_quote and its mainnet mode FBC-tyft; testnet_trade/mainnet_smoke where a fill is seen): after the first fill and at Stop, read GET /positions and compare it with the registry's position for the market. On a mismatch, re-read once after --step-timeout and log both readings with their times (so GET /positions lag is told apart from a real disagreement, RB155-2); if they still disagree, Stop (kill switch + cancel all) and place nothing after it. Owner gating (0094): this ticket and FBC-k7t7 land before FBC-tyft's continuous loop runs. Tests against the conformance stub only, synthetic credentials, deterministic and event-driven; never a live venue.

**Done when:** Done when, against the conformance stub with synthetic credentials, a session reads GET /positions after its first fill and at Stop and compares it with the registry's position; a mismatch that clears on the one re-read after --step-timeout logs both readings and continues; a mismatch that persists logs both readings and Stops (kill switch on, every order of ours cancelled, nothing placed after); and an agreeing reading continues, each proven by a test.

#### FBC-tyft testnet_quote gains a supervised MAINNET mode: the fixed-offset loop on a separate small account, $11 per side / $50 inventory, offset at least 20 bps, cancel-and-replace only, behind --mainnet (owner-run, short sessions) — 2026-10-18 · 1686f1b

Discovered from FBC-elg7. Owner decision 2026-10-09, quoted exactly: Q2 "After that first mainnet order, may the fixed-offset testnet_quote loop also run on mainnet for short, supervised sessions?" -> "Yes, small and supervised (Recommended)" (option text: "Same caps as testnet ($11 per side, $50 inventory), a wide offset (e.g. 20+ bps from the touch), cancel-and-replace only, you run it and watch it. Loss is bounded to a few dollars of fees and adverse fills. It tests requoting, reconnects and Stop on prod before your model."). Scope: the FBC-elg7 loop's mainnet mode, only after the owner's first mainnet order (FBC-p0aa) has run: --mainnet plus --sole-trader required; mainnet URLs and the /system/config chain id PRIVATE_SN_PARACLEAR_MAINNET; caps $11 resting per side and $50 inventory (smaller allowed, larger refused); offset from the touch at least 20 bps; a session duration limit; cancel-and-replace only (no amend before FBC-8xr evidence); Stop (kill switch + cancel all) on Ctrl-C, the duration, any resync mismatch, any Unknown order and any refused login; trustworthy resync required to Start (no hand seed on mainnet). Plumbing test, not a strategy.

**Done when:** Done when a stub test runs the loop in mainnet mode for several requote cycles and asserts the mainnet guards (refused without --mainnet/--sole-trader, offset under 20 bps refused, caps above $11/$50 refused, untrustworthy resync refuses Start), cancel-then-place replaces only, and Stop on each listed condition.

#### FBC-cor fbc-oms: every raw order event reaches the audit sink in receive order before it is applied (I8, library form) — 2026-10-18 · 72fc66c

Intent: 0005's I8 in its library form. Writing the sink to the consumer's order_audit table, its schema and the legacy status names stay with the consumer (0001).

Scope in crates/fbc-oms: an audit sink the consumer supplies; every raw order event goes to it in receive order before it is applied, including those then ignored as late, stale or for a superseded venue id, and the Applied verdict follows.
Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack).

Serves BT-402. Decisions: 0001, 0005.

**Done when:** Done when a test in crates/fbc-oms/tests/ feeds order events including duplicates, stale and late ones and shows every raw order event reaching the audit sink in receive order before it is applied, ignored ones included, each followed by its Applied verdict.

#### FBC-fji fbc-sim: SimVenue cancels on disconnect where the stood-in venue does — 2026-10-18 · 9a24e23

Codex r4184778435 on PR #58 (FBC-uoo): the simulated order-entry stream has no disconnect, SimCodec's on_open does nothing and SimEngine takes no connection-close input, so a session over SimVenue standing in for a venue whose ExecCaps.order.cancel_on_disconnect is PerConnection or DeadMan would keep orders live, and fillable, after a disconnect the venue would cancel them on. FBC-uoo's codec refuses placements (NotSent(Unsupported)) for such a venue; cancels still go. Scope in crates/fbc-sim: the engine learns of the simulated stream's open and close (and, for DeadMan, of the timer's arming and refreshes, by the envelopes' stamps since it reads no clock), cancels with CancelReason::Venue every order the venue would cancel (those placed on the closed connection for PerConnection; everything once the timer lapses for DeadMan), honours rearm_on_reconnect, and then the codec stops refusing those venues. Note: the owner's rule that a venue without cancel-on-disconnect may not place orders (FBC-w19) means FBC-6mf's host can only place through SimVenue once this lands, unless its toy configuration declares CancelOnDisconnect::None.

**Done when:** Done when unit tests in crates/fbc-sim/tests/sim_venue.rs show, for a PerConnection venue, an order placed through the codec (not refused) answered Canceled by the venue when the simulated stream closes, and not filled by a later trade; for a rearm_on_reconnect venue, no protection after reconnect until it is requested again; and for a DeadMan venue, every order cancelled once the timer lapses unrefreshed and none while it is refreshed in time.

#### FBC-6to fbc-conformance: fault scripts for NEW or PENDING_CANCEL after CANCELED, an equal-key partial and cancel, and fills before order events, with the order lattice holding — 2026-10-18 · 3153eaa

Intent: the fault scripts behind the Java stack's order-map bugs (design §6 and Appendix A), played against the runtime's order-entry session, the conformance toy and fbc-oms, so 0005's I1-I3 are proven under the scripts as BT-402 asks.

Scope in crates/fbc-conformance: scripts as typed Step values (0025) using FBC-xg7's replies: a NEW and a PENDING_CANCEL event pushed after CANCELED for the same order; a partial fill and a cancel with equal ordering keys, in both orders; a fill pushed before the order's acknowledgement and first update. Tests in crates/fbc-conformance/tests/ with fbc-oms applying the events (fbc-oms a dev-dependency).
Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack).

Serves BT-502, and BT-402's lattice criterion. Decisions: 0005, 0025.

**Done when:** Done when tests in crates/fbc-conformance/tests/ play each script against fbc-runtime's order-entry session with the conformance toy and fbc-oms and show the order staying terminal after a late NEW or PENDING_CANCEL, the equal-key partial and cancel ending in the same state and filled quantity in both arrival orders, and a fill that arrives before its order's events moving inventory once with filled quantity max(cum_venue, cum_fills).

#### FBC-s6fp fbc-oms: DesiredBook levels carry an opaque consumer tag and each side a removal reason, copied onto planned commands and audit verdicts — 2026-10-18 · 90beaf4

Intent: a consumer's order_audit needs, for every order, the origin the consumer gave it and, for every cancel the planner builds, the reason the level went away. Race-fill analysis splits by that reason, and without tags every planner cancel reads as level_removed.

Scope in crates/fbc-oms:
- Each DesiredBook level carries an opaque consumer tag (u16); each side carries an optional removal reason (u16).
- The planner copies a level's tag onto every command it builds for that level, and a side's reason onto the cancels it builds for removed levels.
- The audit sink's verdicts carry both.
- The values are opaque: fbc-oms gives them no meaning (0001).
Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack).

Serves BT-402. Decisions: 0001, 0005.

**Done when:** Done when tests in crates/fbc-oms/tests/ plan desired books whose levels carry tags and whose sides carry removal reasons and show each place and amend carrying its level's tag, each cancel of a removed level carrying its side's reason, and the audit sink's verdicts carrying both.

#### FBC-zr1 fbc-sim: SimVenue acknowledges in two phases where the stood-in venue does — 2026-10-18 · e9a52b9

Codex r4182678509 on PR #58 (FBC-uoo): SimCodec decoded every acceptance as AckLevel::Final, so a SimVenue standing in for a venue whose OrderCaps.ack is AckModel::TwoPhase { risk_reject_window } never showed the provisional acceptance and the risk-reject window. FBC-uoo now refuses placements for such a venue (NotSent(Unsupported)). No consumer in the workspace handles AckLevel::Provisional yet, so how a provisional acceptance is finalized (a later Outcome, an order event, or the window passing) must be fixed with the runtime's expectations first. Scope in crates/fbc-sim: the engine answers a placement Provisional, then Final once the configured window passes without a reject (or a consumer-configured risk reject inside it), and the codec decodes both and stops refusing two-phase venues.

**Done when:** Done when unit tests in crates/fbc-sim show a placement for a two-phase stood-in venue answered Accepted Provisional after the latency, then finalized after its risk_reject_window, a configured risk reject inside the window ending the order Rejected, and a single-phase venue answered Final as before.

#### FBC-e5p fbc-conformance: the 340-reconnect storm against an order-entry session: nothing resent, protection and resync before any order, every epoch — 2026-10-18 · f96721b

Intent: the reconnect storm that desynced the Java stack's order map (FBC-jcy plays it against market data) played against order entry, where it did the damage: 0005 (Unknown never resent), 0013 rule 1 (a reconnect never re-places an order).

Scope in crates/fbc-conformance: reconnect_storm driving fbc-runtime's order-entry session with the conformance toy and fbc-oms on paused time, with check_pacing; the script's last resync reply states the venue's final open orders and position, which is what fbc-oms is compared with (the stub keeps no venue state).
Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack).

Serves BT-502, and BT-402's lattice criterion. Decisions: 0005, 0013, 0023, 0025.

**Done when:** Done when a test in crates/fbc-conformance/tests/ plays the reconnect storm on paused time against fbc-runtime's order-entry session with the conformance toy and fbc-oms and shows no place, amend or cancel frame written twice, on every epoch the cancel-on-disconnect arm accepted and the resync's end applied before any place or amend frame, one resync per epoch, connection attempts within the configured pacing, and fbc-oms's open orders and position equal to those the script's last resync reply states.

#### FBC-ct0 fbc-runtime: a shard host that drains ready inputs, writes a Cycle record, and submits one command at a time with a poll of the shard's sockets between signatures — 2026-10-18 · 2c00241

Intent: 0002's shard host. Design §5.1-§5.2, restated: one current-thread loop per group of markets reads, decodes and applies every ready frame, writes a Cycle record and lets the consumer decide for each instrument that changed, then encodes and signs one command at a time, and between two commands does a non-blocking read of the shard's sockets and runs the per-event path, so a protective cancel issued then waits for at most one signature in progress and goes ahead of the remaining planned commands.

Scope in crates/fbc-runtime: the loop over a shard's market-data and order-entry sessions; Cycle records as FBC-ec9 defined them; the consumer's decide pass and between-command polls exposed beside 0023's inline handler; a command the handler submits while handling any session's frame goes out on the order-entry session, attributed to that frame for FBC-2y3's measurement; remaining planned commands re-checked at submit (FBC-afd).
Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack).

Decides, in a new decision record: how the decide pass and the between-command poll reach the consumer alongside 0023's handler.

Serves BT-402. Decisions: 0002, 0006, 0023.

**Done when:** Done when a test in crates/fbc-runtime/tests/ runs one shard over the toy market-data venue and the conformance toy's order entry, submits a ladder of commands from one decide pass, and shows reference frames arriving meanwhile handed to the handler between two commands' encodes, a cancel the handler then submits written before the ladder's remaining commands, a kill switch the handler turns on between two commands leaving every remaining place and amend unwritten while the cancels go out, and one Cycle record journaled per decide pass.

#### FBC-xx0 fbc-conformance: fault scripts for id-less error frames, an idle close and a journal-consumer stall against the order-entry session — 2026-10-18 · c47ba0c

Intent: three more of design §6's fault scripts, restated: an error frame that names no request; the venue closing an idle order connection with a venue close code (Paradex's 4031 'no active subscriptions', which the Java library met on 2026-09-23); and the journal's consumer stalling until the sink's reserve is spent (0006). This ticket is the one place the order-entry journal stall is proven (FBC-2pr proves the journal's contents).

Scope in crates/fbc-conformance: the scripts as Step values, and a stalled journal writer for the sink, played against fbc-runtime's order-entry session with the conformance toy.
Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack).

Serves BT-502. Decisions: 0005, 0006, 0021, 0025.

**Done when:** Done when tests in crates/fbc-conformance/tests/ show an id-less error frame reaching the handler as UncorrelatedError and resolving no request, the stub's idle close with a venue code followed by a reconnect, a new authentication, a resync and no order frame written again, and, with the journal's writer stalled until the reserve is spent, a cancel still written to the stub, the dropped records counted and a Degraded marker written once the writer resumes.

#### FBC-aoh5 Mainnet test programs: a cancel of our order we did not send warns once and Stops on a repeat (another program on the account) — 2026-10-18 · 3866150

Live finding 2026-10-18 (owner's first supervised mainnet loop session, testnet_quote --mainnet on BTC-USD-PERP, main 32294a3): 70 orders placed, 70 cancelled, only 4 cancels sent. Paradex reported user cancels (USER_CANCELED / user_cancel_ws / user_cancel_batch_ws, which the codec maps to Canceled(Requested)) on an exact 3.000 s grid: a Java chaiwala instance on the SAME account runs an orphan reconcile every 3 s that cancels every order on its ticker it did not place. It was flat with no orders at the Rust start, so the resync and --sole-trader could not see it; the loop just requoted. Paradex does not say who sent a user cancel, so a cancel from the Paradex UI and one from another program look the same.

OWNER DECISION 2026-10-18, quoted exactly: to 'In the mainnet test programs, what should happen when an order of ours is cancelled by a cancel the program didn't send?' he chose 'Warn once, Stop on repeat (Recommended)' (option text: 'A one-off cancel (e.g. you in the UI) prints a WARN line and the loop requotes. A second one on a later cycle within 30 s Stops the run. That catches a co-tenant like Java's 3 s reconcile within about 6 s, while still allowing a manual cancel.'). Earlier context he asked: 'what if i want to manually cancel/place an order in the account....or is this just for the smoke test?' — scope is the fbc-examples mainnet test programs (testnet_quote --mainnet and mainnet_smoke); chaiwala-rs gets its own policy later. A manual PLACE already Stops (an order not ours).

Scope: an order of ours that ends Canceled(Requested) while no cancel of ours covering it was sent (no explicit cancel, no cancel-all / instrument cancel-all, no Start/Stop/reconnect sweep in flight or answered for it) is a cancel not ours. Cancels of the same cycle count as one event (one reconcile cancels both sides). First event: print a WARN line naming it (another program on the account, or the Paradex UI; one quoter per account; a second within 30 s Stops) and requote. A second event on a LATER cycle within 30 s of the first: in mainnet mode Stop (kill switch + cancel all) and fail the run with 'another program cancelled our orders: one quoter per account'; since another program is on the account, that Stop cancels our orders explicitly and never sends an instrument cancel-all (it would cancel the other program's orders). After 30 s with no repeat the window resets. Testnet mode: WARN only. mainnet_smoke: its one order ended by a cancel not ours prints the WARN line (no repeat is possible). SUMMARY counts the cancels not ours. --help and the README say so.

**Done when:** Done when stub tests (synthetic credentials, deterministic, event-driven) show, in testnet_quote's mainnet mode: a one-off cancel not ours prints WARN and the loop requotes and ends DONE ok; a second one on a later cycle within 30 s Stops the run with explicit cancels of our orders and no instrument cancel-all, nothing placed after, the run failed; a stub that cancels our resting orders every 3 s like Java's reconcile is Stopped within two events; one after the 30 s window only warns again; a cancel of ours whose reply is still in flight, and our own cancel-all or sweep, are never counted; testnet mode only warns; mainnet_smoke warns; SUMMARY counts them; scripts/check.sh passes.

#### FBC-hxkm fbc-journal: consumer records, opaque to the library, written and read in the shard's total order — 2026-10-18 · 72187bb

Intent: a consumer must journal its own inputs (operator commands, calendar and config reloads, config hashes) and annotations (decide-pass summaries) at their ingest positions, so that replaying a live or shadow journal reproduces what the consumer decided. fbc-journal's control records carry only Opened, Closed and Subscribe today, so design §4.8's Control, Decision and Verdict records have no home.

Scope in crates/fbc-journal:
- A Record::Consumer { at, kind: u16, input: bool, bytes } variant, written through the JournalSink in the shard's total order; the writer picks the traffic class.
- JournalReader returns consumer records in place, between the records they were written between.
- fbc-runtime's decoder replay passes over records whose input flag is false (FBC consumer-inputs ticket replays the true ones).
- A journal format version bump; an older reader refuses the new version by name.
- The payload is opaque bytes: nothing about the consumer's strategy enters this repository (0001).
- A new decision record: the consumer record and its version bump.
Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack).

Out of scope: delivering inputs into a running shard (the consumer-inputs ticket).

Serves BT-202. Decisions: 0001, 0006.

**Done when:** Done when tests in crates/fbc-journal/tests/ write consumer records interleaved with market-data records through the JournalSink and read them back in place with kind, input flag and bytes unchanged, a reader of the previous format version refuses the new one naming the version, and fbc-runtime's decoder replay over that journal passes over every record whose input flag is false.

#### FBC-2zxk fbc-sim: SimVenue stands in for Paradex, placing and filling under Paradex's declared ExecCaps and MatchingCaps instead of refusing — 2026-10-18 · 52d2432

Intent: FBC-uoo's codec refuses every placement (NotSent(Unsupported)) unless the stood-in venue has no speed bump, single-phase acks, VenueSeq ordering, fills without realized P&L or funding, native fills and no fill replay on reconnect. Paradex's fills carry realized P&L and funding (FBC-uiy), so a SimVenue standing in for Paradex refuses everything, and no Paradex backtest or shadow can run.

Scope in crates/fbc-sim: a SimVenue configured from fbc-venue-paradex's declared caps (FBC-olg) places, amends, cancels and fills. FBC-938 supplies the realized values. Once FBC-olg declares Paradex's ack model, ordering key and reconnect behaviour, whichever of FBC-zr1 (two-phase ack), FBC-3q6 (fill replay on reconnect), FBC-7y8 (speed bump) and FBC-2g7 (fill caps) those values trip are added here as blockers.
Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack).

Serves BT-501. Decisions: 0014.

**Done when:** Done when a test in crates/venues/fbc-venue-paradex/tests/ (fbc-sim depends on no venue crate, not even as a dev-dependency: AGENTS.md dependency direction; Codex r4309936545 on PR #168) builds a SimVenue from fbc-venue-paradex's declared ExecCaps and MatchingCaps and shows a post-only place acknowledged and filled through the queue model with realized P&L reported as Paradex reports it, an amend and a cancel answered, and no command refused as Unsupported.

#### FBC-hvqi fbc-runtime: consumer inputs and consumer timer firings enter a shard stamped, journaled and replayed at their ingest position — 2026-10-18 · a38ebe0

Intent: design §5.4's UI-to-shard queue. A consumer's HTTP or auxiliary threads hand operator commands (Start, Stop, Flatten, Wind-down, kill switch) and reloads to the shard, and the consumer's own timers (a model's wake request, a resume hold) fire inside the shard. Both must sit in the journal at the ingest position where the handler saw them, or a replay of a live or shadow journal cannot place them identically and cannot reproduce the consumer's decisions.

Scope in crates/fbc-runtime:
- A bounded ring from other threads into the shard; a full ring refuses the push and counts it, never blocks the shard.
- Each input is stamped with the next ingest sequence and journaled as an input consumer record (the consumer-records ticket) before the handler sees it.
- A handler can arm a consumer timer; its firing is an input like any other: stamped, journaled, then handed to the handler.
- Decoder replay hands journaled inputs and timer firings back to the handler at the same ingest positions and arms no live timer.
Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack).

Out of scope: closed-loop replay through SimVenue (the closed-loop replay host ticket).

Serves BT-202. Decisions: 0006, 0023.

**Done when:** Done when a test in crates/fbc-runtime/tests/ pushes consumer inputs from another thread and arms a handler timer during a toy market-data session, shows each input and timer firing reaching the handler stamped with the next ingest sequence and journaled before the handler sees it, shows decoder replay of that journal handing the same inputs and firings to the handler at the same ingest positions without arming a live timer, and shows a push into a full ring refused and counted.

#### FBC-fwf Binance USD-M discover and parse_fbc_common_symbol — 2026-10-18 · b06bf4e

Intent: FBC-ahf declares VenueFactory::discover and parse_fbc_common_symbol and implements them for fbc-core's toy only; the Binance USD-M factory answers SymbolError::NoRule and VenueError::NoDiscovery for now. The consumer's LegacyKeyReader reads Java-era reference.exchanges values naming Binance (FBC's rule: X/USDT is XUSDT), and the core resolves Binance drafts through the alias table like any venue's.

Scope in crates/venues/fbc-venue-binance-usdm: discover's plan as effects (GET /fapi/v1/exchangeInfo under the configured REST base URL, weighted as Binance documents) with a parser building InstrumentSpecDrafts through DecodeScope from each PERPETUAL symbol's filters (PRICE_FILTER tickSize, LOT_SIZE stepSize/minQty, MIN_NOTIONAL), refusing a symbol missing a required filter with PlanError::Missing; parse_fbc_common_symbol mapping X/USDT to the XUSDT perpetual's AssetKey and refusing other forms. A hand-built exchangeInfo response in fixtures/binance-usdm/rest/ citing the page. Error paths tested so the workspace stays above the coverage floor.

Serves BT-102. Decisions: 0003, 0004, 0016.

**Done when:** Done when tests in crates/venues/fbc-venue-binance-usdm/tests/ decode a hand-built /fapi/v1/exchangeInfo response in Binance's documented shape into drafts through DecodeScope, refuse one missing a required filter, and map BTC/USDT to the BTCUSDT perpetual's asset key while refusing a ticker of another form.

#### FBC-6mf fbc-runtime hosts SimVenue in place of a real venue's order entry: three brackets on one shard, each on its own simulated account — 2026-10-19 · 16f5d37

Intent: BT-501's first criterion (design §10.1, restated: in shadow, market data is live and execution is SimVenue, one per bracket, all three running the same shard code as live).

Scope:
- fbc-runtime gains a generic in-process order-entry stream (a trait the runtime defines, opening no socket) whose peer receives the frames the codec writes and the shard's market-data envelopes in ingest order, and answers with frames; its inbound frames are stamped like any other (0006's journaling applies when a journal is set).
- fbc-sim implements it for FBC-nv2's engine, so fbc-sim takes fbc-runtime as a normal dependency and fbc-runtime never depends on fbc-sim (no cycle; scripts/check-deps.sh unchanged).
- Each bracket is its own order-entry session (FBC-oaz: one ExecCodec per session) under its own simulated account name, with its own fbc-oms whose leases (FBC-hwe) are taken on that name, so three brackets arm on one market without contending; commands still need fbc-oms's authorization (FBC-ob2).
- The engine's books are invalidated with the runtime's after a dropped market-data connection (FBC-crh), so nothing fills against a stale book.
Tests in crates/fbc-sim/tests/ with fbc-oms and the runtime's toy market-data venue (by path) as dev-dependencies, on the shard host (FBC-ct0).
Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack).

Serves BT-501. Decisions: 0002, 0006, 0013, 0023.

**Done when:** Done when a test in crates/fbc-sim/tests/ runs fbc-runtime's shard host over the toy market-data venue with three SimVenue order-entry sessions (Pessimistic, Middle, Optimistic), each armed through its own fbc-oms under a distinct simulated account, submits the same authorized order to each, and shows their answers and fills reaching the handler stamped in the shard's ingest order with no order-entry socket opened, the Optimistic bracket filling no later than the Middle and the Middle no later than the Pessimistic.

#### FBC-hwn fbc-runtime: bounded outbound queues per order-entry connection and a bounded RPC table, each with a Safety reserve — 2026-10-19 · cf457b1

Intent: design §5.4's bounds, restated: the outbound queue per connection holds a number of Normal frames plus a reserve for Safety frames, overflow reported NotSent(Backpressure) and journaled as a write result while the OMS keeps the intent; the RPC table caps requests in flight per venue with a Safety reserve, overflow NotSent(RateBudget). The bounds are the consumer's configuration (0009), not the design's example numbers.

Scope in crates/fbc-runtime.
Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack).

Serves BT-402. Decisions: 0006, 0009, 0014.

**Done when:** Done when tests in crates/fbc-runtime/tests/ with the conformance toy and a stalled peer show a Normal command past the connection's configured Normal bound returned NotSent(Backpressure) with nothing written while a cancel uses the Safety reserve, and a Normal request past the configured in-flight bound returned NotSent(RateBudget) while a cancel still goes out.

#### FBC-w9g Replaying recorded market data and a fixed command script through SimVenue gives the same fills on every run — 2026-10-19 · 3712a4f

Intent: BT-501's fourth criterion and design §10.1's Counterfactual and Parity modes (journal market data, SimVenue execution): a recorded day replays through SimVenue to the same fills every time, through the code that ran live. Exact replay of a live order-entry journal is FBC-tgt's and FBC-qwq's, not this.

Scope: fbc-runtime's decoder replay (FBC-3kz) drives the market-data session from a journal of market data only; a fixed command script (commands at given journal positions, authorized through fbc-oms) drives a fresh SimVenue per bracket on FBC-6mf's hosting; SimVenue's latency is measured in the recorded stamps, and nothing reads a clock. Test in crates/fbc-sim/tests/.
Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack).

Serves BT-501. Decisions: 0006, 0014.

**Done when:** Done when a test in crates/fbc-sim/tests/ journals a toy-venue market-data session, replays it twice through fbc-runtime's decoder replay with the same command script driving a fresh SimVenue per bracket, and shows both replays producing identical outcomes, order updates and fills, in the same order with the same quantities, prices and stamps.

#### FBC-qfm fbc-runtime: kernel receive to write done recorded for every protective cancel on the order-entry session — 2026-10-19 · 79c889b

Intent: BT-402's measurement. Design §5.3, restated: a protective cancel's tick-to-wire is its write-done time minus the kernel receive time of the frame that triggered it, measured on Linux only; FBC-2y3 attributes a write to the frame being handled, and the shard host (FBC-ct0) carries that attribution across sessions. The 0.75 ms target is the consumer's deployment trigger, not a test here.

Scope in crates/fbc-runtime: a cancel submitted while the handler handles a market-data frame is recorded against that frame's kernel_rx and exposed to the consumer; nothing is recorded where kernel_rx is None.
Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack).

Serves BT-402. Decisions: 0002.

**Done when:** Done when a test in crates/fbc-runtime/tests/, run on Linux as CI does, shows a cancel that the handler submits while handling a market-data frame recorded with a non-negative kernel-receive-to-write-done time on the order-entry session, and none recorded where kernel_rx is None.

#### FBC-vgm Clustered-move benchmark: protective-cancel kernel-receive-to-write-done p99 through the shard host and the Paradex codec, on Linux — 2026-10-19 · 42a32db

Intent: BT-402's last criterion: a Linux benchmark on a clustered-move fixture reports the protective cancel's p99 (design §5.3, restated: a clustered reference move arriving during a ladder rebuild; the cancel waits for at most one Paradex signature, about 0.3-0.45 ms). The 0.75 ms target on the shared box is the consumer's deployment trigger, not this done line.

Scope: a benchmark test in crates/venues/fbc-venue-paradex/tests/ (the Paradex signer is the cost being measured), with fbc-runtime's shard host (FBC-ct0) and FBC-qfm's measurement; it runs in CI on Linux and reports its numbers; on other systems it reports that kernel_rx is absent.

Serves BT-402. Decisions: 0002.

**Done when:** Done when a benchmark test in crates/venues/fbc-venue-paradex/tests/, run on Linux in CI, plays a clustered-move fixture (a burst of reference frames arriving while a ladder of Paradex places is being signed) through fbc-runtime's shard host and the Paradex codec, shows every protective cancel written after at most one signature in progress, and reports the p99 of their kernel-receive-to-write-done times.

#### FBC-01w fbc-oms: the planner's generic flag-conflict fallbacks and emulated reduce-only, from OrderCaps alone — 2026-10-18 · 184ec3f

Intent: design §4.10 steps 3 and 4, restated: an RPI order on a venue without RPI goes Public; flag conflicts fall back generically, never by venue name: (Ioc, ReduceOnly) becomes a capped reduce-only limit and an immediate cancel; (PostOnly, ReduceOnly) follows the quote's reduce fallback, EmulateReduceOnly (post-only without the flag, sized at most |pos| less same-direction resting reducers, re-checked on every fill and cancelled on overshoot) or KeepReduceOnly (post-only dropped, maker-safe price); (Rpi, ReduceOnly) becomes Public with reduce-only; each downgrade is reported.

Scope in crates/fbc-oms.
Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack).

Serves BT-402. Decisions: 0003, 0005, 0013.

**Done when:** Done when tests in crates/fbc-oms/tests/ show each flag-conflict fallback of design §4.10 chosen from OrderCaps alone with its downgrade reported, and an emulated reduce-only order resized on every fill and cancelled on overshoot.

#### FBC-066n Closed-loop replay host: replayed market data drives a consumer whose own commands SimVenue answers in virtual time, identical on every run — 2026-10-19 · a61ad32

Intent: FBC-w9g proves replay determinism for a fixed command script. A consumer's backtest is closed-loop: its decisions depend on the fills it got, so its commands cannot be scripted in advance. chaiwala-rs makes this backtest its source of truth for P&L, so it must run the same shard host, fbc-oms and SimVenue code as live and shadow.

Scope (fbc-runtime and fbc-sim):
- Decoder-replayed market data drives the shard host's handler and its decide passes, writing Cycle records as live does.
- One SimVenue order-entry session per bracket (FBC-6mf's hosting); the consumer's commands are answered at the replayed time plus the configured latency.
- Journaled consumer inputs and timer firings (the consumer-inputs ticket) are handed back at their positions.
- Time is virtual only: the replay runs as fast as the CPU and reads no clock.
Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack).

Serves BT-501. Decisions: 0006, 0014.

**Done when:** Done when a test in crates/fbc-sim/tests/ replays a toy-venue market-data journal through the shard host with a handler whose commands depend on the fills it has received, answered by a SimVenue per bracket at the replayed time plus the configured latency, and shows two runs producing identical commands, outcomes, fills and Cycle records with no clock read.

#### FBC-840 fbc-oms: orphans from a trustworthy resync: the adding side suppressed and the orphans cancelled by explicit reference, escalating only under the exclusive lease (I7) — 2026-10-18 · c35d47d

Intent: 0005's I7, the library side of the fix for the Hibachi orphan blowout, with 0012's cancel-all guard. Orphan cancels go out in every market state, a disarmed one after a restart included: 0012 starts every market disarmed in Cancel-only and lets cancels through in every state, and 0013 rule 2 exempts cancels.

Scope in crates/fbc-oms: a resync diff (FBC-38r) that finds own-namespace orders the OMS does not know suppresses the adding side for a cooldown the consumer configures and cancels them by explicit reference in a cancel-many; above the consumer's level limit it escalates to an instrument cancel-all only under the exclusive market lease with no foreign-namespace order in the snapshot, and otherwise repeats explicit cancels on each resync; with an untrustworthy snapshot source it acts only on orders a live account event also shows.
Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack).

Serves BT-402. Decisions: 0005, 0009, 0012, 0013.

**Done when:** Done when tests in crates/fbc-oms/tests/ feed resync snapshots holding unknown own-namespace orders and show the adding side suppressed for the configured cooldown, the orphans cancelled by explicit reference in one cancel-many, also on a disarmed market, an instrument cancel-all built only above the level limit under the exclusive market lease with no foreign-namespace order in the snapshot, explicit cancels repeated on each resync otherwise, no foreign-namespace order ever cancelled, and, with an untrustworthy snapshot source, action only on orders a live account event also shows.

#### FBC-i8lp fbc-core/fbc-oms: a venue declares how long its open-order snapshot may lag its order stream, and the Unknown ladder's settle below it is refused — 2026-10-19 · d121e5d

Discovered from FBC-2f7w (Codex r4295929734 on PR #155, P1 there, filed as a safety follow-up under TRIAGE). FBC-2f7w's decision record makes Paradex's snapshot Trustworthy, so an order on the Unknown ladder absent from absent_snapshots resyncs, each at least settle after it was sent, is Lost; FBC-8xr's runs saw GET /orders lag the stream by up to 3480 ms. The samples use testnet::SNAPSHOT_SETTLE (10 s), but LadderConfig::new accepts any settle (even zero), so another consumer could mark a resting order Lost and free its resting exposure. Make it declared: the venue's order caps state the snapshot's lag bound (Paradex: from FBC-8xr's evidence, with margin), and Registry::resync / on_resync refuse (or the ladder ignores absences under) a settle below it. No default (0009). Decisions: 0005, 0009; FBC-2f7w's record once on main.

**Done when:** Done when a venue declares its snapshot lag bound in its order caps (Paradex's cited to fixtures/paradex/exec-recorded/), and a test shows an order absent from a snapshot taken within that bound of its send is never Lost whatever LadderConfig's settle, while one past it still is.

#### FBC-7aw4 fbc-oms: a price-capped reduce-only crossing intent in the DesiredBook, never crossing zero, every cap and state still applied — 2026-10-19 · 3236806

Intent: a consumer's disaster stop, news FLATTEN window and operator Flatten need a crossing exit with a price cap. FBC-0j3's DesiredBook is a per-(side, level) diff of resting orders with no crossing intent, so today such an exit could only be built around the planner, which 0005 forbids.

Scope in crates/fbc-oms:
- A per-side crossing intent in the DesiredBook: reduce-only, a price cap, a size.
- Planned as one reduce-only order at the cap with an immediate-or-cancel time in force where OrderCaps declare it, otherwise a limit at the cap followed by a cancel (FBC-01w's emulation).
- The size is clipped so the position never crosses zero; nothing is planned while flat.
- Refused in Killed and Cancel-only; admitted in Exit and Quoting through FBC-7gl's admission; both caps still applied.
Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack).

Serves BT-402. Decisions: 0005, 0012, 0013.

**Done when:** Done when tests in crates/fbc-oms/tests/ show a desired crossing intent planned as one reduce-only order priced at its cap, immediate-or-cancel where OrderCaps declare it and otherwise a limit at the cap followed by a cancel, its size clipped so the position never crosses zero, nothing planned while flat, refused in Killed and Cancel-only, and every cap still applied.

#### FBC-hht fbc-oms: the planner batches within the declared sizes, gates on venue modes and instrument status, and stops Normal traffic at the safety floor — 2026-10-19 · ba93639

Intent: design §4.10 steps 6 and 7, restated: batch per batch_place and batch_cancel (cancel-many items only with the batch's declared references, FBC-6c9); nothing is built for a market whose venue mode or instrument status refuses it; Normal traffic stops at each rate scope's safety floor, while cancels and reducing orders may use it.

Scope in crates/fbc-oms: a RateView the consumer fills from the runtime's limiter counts; the safety floor's size is the consumer's (0009).
Error paths are tested too, so the workspace stays above the coverage floor (coverage-floor.txt, 0.2 points of slack).

Serves BT-402. Decisions: 0003, 0005, 0009, 0018.

**Done when:** Done when tests in crates/fbc-oms/tests/ show the planner batching within the declared batch sizes and references, emitting no order for a market in a venue mode or instrument status that refuses it, and withholding Normal commands once a rate scope reaches its safety floor while cancels and reducing orders still go out.

#### FBC-ugto fbc-oms owner question: a position past the inventory cap by more than the resting cap admits no reducing order, so Flatten and the disaster stop cannot cross it — 2026-10-19 · 1513a52

Found by Reviewer B on PR #180 (FBC-7aw4, the price-capped crossing intent). The inventory cap (I6, decision 0005) admits a reducing sell of q on a long P only if |P - q - others| <= cap, and the gross per-side resting cap (decision 0013 rule 2) admits it only if q + others resting <= resting cap; nothing is exempt. So with nothing else on the side a reducing order exists only while P <= inventory cap + resting cap. Past that, no reducing order of any size is admitted, in Quoting, Exit or Flatten. Under the owner's mainnet caps ($50 inventory, $11 resting per side) a position past $61 (orphan or race fills, as in the 2026-06-25 SOL-Hibachi blowout) cannot be flattened by fbc-oms: test a_position_past_the_inventory_cap_by_more_than_the_resting_cap_admits_no_crossing in crates/fbc-oms/tests/crossing.rs (long 62: cross 11 refused InventoryCap worst 51, cross 12 or 62 refused RestingCap, the same in Exit).

**Done when:** Done when the owner has chosen how a reducer is judged past cap + resting, and, if the rule changes, tests in crates/fbc-oms/tests/ show a long of 62 under caps 50/11 crossed by a reduce-only order while every order that raises the side's worst case is still refused.

#### FBC-thks Mainnet test programs: no hard-coded $11/$50 cap ceilings; the cap flags stay required with no defaults (owner 2026-10-19) — 2026-10-19 · ee3857d

OWNER ANSWERS 2026-10-19 (to the coordinator), quoted exactly: to "The fbc-examples mainnet test programs hard-code $11/$50 as ceilings. What should they do?" he answered "no ceiling" (the recommended option had read: "--resting-cap-usd and --inventory-cap-usd stay required, with no defaults, and the run prints them before connecting. The hard-coded ceilings go. These are hand-run plumbing tests."). Context, owner 2026-10-19 (quoted exactly): "why are we setting limits in the FBC library? the $11 resting order and $50 inventory were relics from when we were trading small test positions with chaiwala". The fbc-oms cap MECHANISM (inventory cap I6 + per-side resting cap, consumer-supplied values, no defaults) stays; only fixed VALUES go. This supersedes the owner's 2026-10-18 answer on Codex r4306524743 (PR #158, 'Keep them in code') for the two cap ceilings only; the 20 bps minimum offset and the 3600 s maximum --duration in mainnet mode are NOT part of this question and stay. Scope: crates/fbc-examples/src/mainnet.rs RESTING_CAP_MAX and INVENTORY_CAP_MAX and every use of them (mainnet_smoke, testnet_quote --mainnet), their refusal tests, --help, the README and the FBC-tyft/FBC-p0aa notes.

**Done when:** Done when the mainnet test programs take any --resting-cap-usd and --inventory-cap-usd (still required, no defaults, positive), print both caps before anything connects, no longer refuse values above $11/$50 (the ceiling constants and their refusals are removed, the tests that asserted them replaced by tests that a missing or non-positive cap is refused and a large one is taken and printed), the 20 bps offset and 3600 s duration limits still hold, --help and the README say so, and scripts/check.sh passes.
