# 0174 — With no qfex.exec.mode and both of the consumer's history keys set, QFEX's codec ends an order of ours that GET /user/historic-orders lists CANCELLED, read on its own timer after ResyncEnd, amending 0132 item 5 and 0163 items 1 and 2, augmenting 0132 item 6, 0143 item 2, 0164 and 0166 item 2

Status: accepted
Date: 2026-12-09

## Context

Paths are under `crates/venues/fbc-venue-qfex/` unless they name another crate, and the
`drop-production/` files are under `fixtures/qfex/exec-recorded/`.

- **The gap (FBC-dyo3).** QFEX's account-wide arm cancels the account's open orders when the
  armed connection ends, and no frame says so.
  - On the place stages' run of 2026-12-02 a graceful close cancelled X and an abrupt drop
    cancelled Y, each acknowledged and resting, on both accounts. No `CANCELLED` of either came
    on any drop session's socket (`drop-production/README.md:50-69`).
  - The resync ends no order: a page's absence ends nothing (0055), and QFEX replays no update
    (0132 item 5, "Missed ends"; `src/exec/resync.rs:138-139`). 0132 item 5 keeps such an order
    counted as resting "until a later record decides", and names `GET /user/historic-orders`
    as the fourth read that record may add. The owner chose three reads then (0132's
    Alternatives), and 0164's Alternatives leave it there. This record keeps the resync's three
    reads and reads history after it (item 4).
- **What the codec with no mode does today** (`QfexExec::unprobed`, 0163 item 1).
  - No live path builds it. With no mode the factory declares `exec: None` and builds no codec,
    and the codec admits only loopback origins (0163 items 1 and 3; `src/probe.rs:517-553`).
    Tests run it against the conformance stub. What this record decides reaches a live account
    only through the mode FBC-i6v1's record admits.
  - At `ResyncEnd` it forgets every order its pages did not list, and pushes nothing for it
    (0164 item 8; `src/exec/resync.rs:878-942`). fbc-oms keeps the order open.
  - A cancel of it ends nothing. A `NO_SUCH_ORDER` would reject the cancel `NotFound`, and an
    err or no answer would end the cancel `Unknown` at its deadline (0132 item 8); no capture
    shows which QFEX gives. Either puts the order on the Unknown ladder
    (`crates/fbc-oms/src/record.rs:1397-1399`, `:1424-1437`).
  - On QFEX's caps the ladder never ends it. Lost needs a trustworthy snapshot
    (`crates/fbc-oms/src/ladder.rs:30-34`, `:458-461`), and QFEX's is not
    (`src/exec/caps.rs:185`). A tombstone needs a cancel by client id, which QFEX's caps do not
    offer (`ladder.rs:48-49`, `caps.rs:121`). No reply answers an order query
    (`src/exec/mod.rs:199-200`), and no resync can be asked mid-epoch (`caps.rs:199`, 0171 item
    2).
  - So the order holds resting-cap headroom for the registry's life. The session holds no
    market for it, since an account-wide arm covers open orders (0080;
    `crates/fbc-runtime/src/exec_session.rs:2789`).
- **Where it arises.** The codec can end only orders it holds: those it placed itself, which a
  resync on a later connection of the same codec finds gone (0164 item 2).
  - A session rebuilt over the same registry has a new codec that holds none of the old
    orders, so nothing here reaches them (0164's Consequences). 0166 item 10 rule (a) forbids
    that rebuild under `production_supervised` alone, and FBC-i6v1 is to lift that rule (0166
    item 16).
  - `production_supervised` serves one connection epoch (0166 item 4 (a);
    `src/exec/mod.rs:1449-1456`). On 2026-11-25 the owner set FBC-dyo3 aside for that mode
    under the never-reconnect rule (0166, "What the owner decides", and item 10 rule (a)). 0166
    item 16 keeps FBC-dyo3 for the unattended admission, and FBC-i6v1, which writes that
    admission's record, is blocked by FBC-dyo3.
  - Each probe session resyncs before any place, with one connection attempt (0164's
    Alternatives), and the probe reads history for its own verdict (FBC-be57;
    `crates/fbc-examples/examples/qfex_preprod_probe/verdict.rs:112-118`).
- **What `GET /user/historic-orders` showed** (`drop-production/`).
  - After the drop it listed X and Y with `terminal_status` `CANCELLED` on both accounts, each
    found by its client id byte for byte (`README.md:39-43`; `evidence.json`, each
    `drop_tests` verdict's `terminal_status`; `verdict.rs:116`). It listed the taker IOCs
    `FILLED`, and their flatten IOCs with no status recorded (`evidence.json`, `answers_0132`).
    QFEX lists its statuses nowhere (0132 item 5).
  - It lags. No run has measured the lag from an order's end (0164's Alternatives), so each
    figure below runs from a read's start. After the drop on 2026-12-02 it listed Y within 23 s
    on the primary account, after 4 reads made after the first, and X and Y within 53 s on the
    subaccount, after 10 (`README.md:70-72`). X, listed within 3 s on the primary account, had
    ended at drop session one's close, before that read began, and the read right after that
    close did not list it (`report.md:89`). On 2026-11-30 the read after the drop still did not
    list X at least 13 s after its cancel, and listed both within about 160 s of its start
    (`crates/fbc-examples/examples/qfex_preprod_probe/stage.rs:3153-3157`).
  - It keeps the latest 1000 orders, refusing an offset of 1000 or more, and it honours `start`
    (FBC-qc6y; `src/account_reads.rs:109-113`, `:432-433`). Its largest documented `limit` is
    1000 (`account_reads.rs:102-105`).
  - Only `client_order_id` and `terminal_status` have been decoded from production. A row whose
    client id is not a string refuses the whole answer, and the journal blanks nothing that is
    read (`account_reads.rs:838-860`).
  - Not measured: an arm-time cancel, a drop's reach over an earlier connection's order
    (`README.md:79-84`), the row of an order partly filled and then cancelled, and how long the
    trades history takes to list a fill (0164 item 12).
- **Where a read can go.**
  - A read inside the bracket must end before 0058's place gate opens, within
    `qfex.exec.resync_timeout` and the session's `ResyncDeadline` (0164 item 9). Made once, as
    the resync starts right after the arm, it would rarely list an order against that lag.
    Made again and again there, it keeps the account out of the market (0164's Alternatives),
    or passes the deadline and ends the epoch.
  - A read after `ResyncEnd` touches no gate and no deadline. A codec timer's call gets a
    context holding exactly the nonces the codec asks for it (0056;
    `crates/fbc-core/src/codec.rs:1058-1062`, `crates/fbc-runtime/src/exec_session.rs:74-78`),
    and `TradeAuth::rest_headers` signs a read from any context holding two
    (`src/auth.rs:366-384`). So `src/auth` does not change. 0164's Alternatives say "A second
    signed read in one resync changes `src/auth`"; those words do not bind a read made from a
    codec timer. A `get_user_trades` page on the authenticated trade socket is signed by
    nothing (0164 item 5; `account_reads.rs:363-370`).

## Decision

This decides 0132 item 5's "Missed ends" for QFEX's codec with no mode (`QfexExec::unprobed`,
0163 item 1) when both keys of item 2 are set. Under either probe mode and under
`production_supervised` the keys are refused, and 0132 item 5 stands as the earlier records
leave it. FBC-i6v1's record says whether the mode it admits takes the keys and whether it
requires them. Item 11 says how each earlier record reads. It supersedes nothing. The Decision
takes each recommended option of What the owner decides.

1. **Scope.**
   - It applies to the codec with no mode, under a configuration that sets no `qfex.exec.mode`
     (0163 item 1), and only when both keys of item 2 are set. With neither, the codec acts as
     it does today.
   - `exec_mode` refuses either key under each mode, naming the key and never its value, as
     `qfex.exec.production_places` is refused under `production_supervised` (0166 item 2). With
     no mode it accepts both unread, so the factory's market-data-only answer is unchanged
     (`src/probe.rs:406-410`). The probe reads history itself, and `production_supervised`
     holds no order of an earlier connection (Context).
   - FBC-i6v1's record says whether the mode it admits takes the keys, and whether it requires
     them, amending the refusal above where that mode is `production_supervised`.
2. **The keys.** `qfex.exec.history_reread`, the time between reads, and
   `qfex.exec.history_wait`, item 7's bound, each written `<n>ms` or `<n>s` as the codec's other
   durations are (`src/probe.rs:161-165`). Both or neither; optional, since no factory builds
   this codec outside tests (Context); each positive; the reread no longer than the wait. These
   rules are checked only where the codec with no mode reads its settings (`probe::unprobed`).
   Neither key has a default: a mechanism takes its numbers from the consumer (0001, 0009).
3. **What is watched.**
   - As an epoch's own resync pushes its `ResyncEnd` (never an on-demand one, 0171 item 2),
     before 0164 item 8 forgets anything, the codec watches each order it holds (0164 item 2)
     that has a venue id, that it has not seen end, and that the resync's pages did not list
     open, by its venue id or by its client id. The same resync takes off the watch any order
     its pages list open; such an order is held nowhere after that, as 0164 item 8 left it, and
     a later end of it is not watched.
   - The watch is a list of its own. 0164's held orders, its trades read and its item 8 are
     unchanged.
   - A place with no venue id is not watched. 0132's Consequences ("Unknown places") stand for
     it.
   - For each order the watch keeps its client id as its `add_order` wrote it, its venue id,
     instrument, side, quantity and send time, its first read's time (item 7), and its filled
     part: the larger of the lots its `fill_response`s carried and the lots its rows in that
     resync's trades read listed (0164 items 2 and 6).
   - This rests on QFEX's caps refusing amends (`src/exec/caps.rs:112-116`), which keeps each
     order's venue id, client id and quantity fixed, as 0164 item 2 does. A record that admits
     amends judges items 3 and 5 again.
4. **The read.**
   - It is made from a codec timer. The timer is armed at a `ResyncEnd` that leaves anything
     watched, to fire at once, and again `qfex.exec.history_reread` after each read's answer or
     failure, once item 5's trades reads for it have ended, while anything is watched. One read,
     of history or of trades, is in flight at a time.
   - It is one `GET /user/historic-orders?limit=1000&offset=0&start=T`. `T` is the oldest
     watched send time in whole seconds less 600 s, written in RFC 3339 UTC with its colons as
     `%3A`, as the probe writes it (`src/account_reads.rs:458-481`). It never asks an offset of
     1000 or more.
   - 600 s is a margin for QFEX's clock and ours to disagree, a constant of the mechanism and
     not a parameter of trading, taken from the probe (FBC-qc6y; `stage.rs:3148-3151`). A wider
     one costs only rows of the 1000 a page holds; a narrower one could leave an order out (the
     last falsifier).
   - It is signed by `TradeAuth::rest_headers` from the timer's context, the codec asking two
     nonces for each firing of that timer alone (Context). `src/auth` is unchanged.
   - It is charged as `OpKind::Rest`, which no declared bucket counts (0132 item 5), so today no
     bucket refuses it. It is Normal traffic, not Safety: like 0171 item 3's on-demand reads it
     is not the epoch's own resync, which alone may use the reserve (0073 item 2, as 0171 item
     11 reads it), so a bucket declared later keeps the reserve for cancels. Its answer is
     journaled under Safety, as every HTTP result an order-entry session receives is (0078 item
     3).
   - Its timeout is `qfex.exec.resync_timeout`.
5. **What ends an order.**
   - A whole read (item 6) lists a watched order when exactly one of its rows has a
     `client_order_id` equal to the order's client id byte for byte, and that row's
     `terminal_status` is exactly `CANCELLED`. Our client ids are never reused, but QFEX does
     not keep a client id unique (0132 item 8). So, as for a place's settlement, this rests on
     nothing else trading on the account, as the `AccountWideCodAuthority` asserts (0132 items
     2 and 8). A record that relaxes that condition judges this match again.
   - The codec then reads that order's trades again, with 0164 item 5's request by its venue id
     on the trade socket, its rows and pages read as 0164 items 6 and 7 read them, one order at
     a time in the order sent. Each page is charged as 0164 item 5 charges it, but as Normal
     traffic, as the history read is, and no fill is pushed. Where 0164 items 6 and 7 would
     refuse a page or end the epoch, or a page comes back no answer within
     `qfex.exec.resync_timeout`, the order ends nothing: it stays watched, and the next whole
     read that lists it reads its trades again (What the owner decides, (d)).
   - A page names no request, and no err answers one (0134 item 5). So a page with no answer
     by its deadline is still in flight, as 0132 item 5's one reply of a kind in flight has
     it: nothing more is read on that opening until a page comes. That page ends the read and
     ends no order, and the timer is armed again from it. If none comes, the next opening's
     own `ResyncEnd` arms the read again (item 9).
   - When that read ends at a page shorter than `qfex.exec.page_size`, the codec pushes one
     order update: ours by client id, with its venue id, instrument and side;
     `Canceled(CancelReason::Venue)`, as a live `CANCELLED` maps (`src/exec/private.rs:447`);
     `cum_filled` the larger of item 3's filled part and the lots that read's rows list, never
     read from the history row; its quantity; no price; `VenueMeta::NONE`.
   - The order leaves the watch.
6. **What ends nothing.**
   - A read is whole when it comes back 2xx, `decode_historic` accepts its answer, and its page
     holds fewer than 1000 rows; a full page may leave out a second row naming the same client
     id (FBC-qc6y). Only a whole read lists an order.
   - In a whole read, a watched order that one row names under another `terminal_status`,
     `FILLED` among them, or that two or more rows name, is not listed. A row naming no watched
     order is passed over.
   - A read that is not whole ends nothing: an `HttpFailure`, at its timeout or refused by the
     buckets (`crates/fbc-runtime/src/session_core.rs:1424-1430`), a status outside 2xx, an
     answer `decode_historic` refuses, or a full page.
   - An answer when no read of the codec's own is in flight on its epoch is refused, judged by
     its tag and the codec's state as the positions read's is (`src/exec/resync.rs:816-821`).
   - Each of these, and each trades read of item 5 that ends nothing, is counted (item 7), and
     the call returns `Ok(())`, so the handler hears no decode error: the order stays counted
     resting, the safe side, and a decode error at each read until the bound would repeat one
     fact. None ends the epoch or asks to reconnect: the bracket has been pushed, and the next
     read follows, until item 7's bound.
7. **The bound and the counts.**
   - The bound is checked at each firing of the history timer, against that firing's
     `ctx.mono`, before the codec decides whether to read. An order's first read's time is the
     `ctx.mono` of the first firing that asked a read while it was watched. An order still
     watched at the first firing at or after `qfex.exec.history_wait` past that time leaves the
     watch, whatever the reads listed of it. A firing at which every watched order leaves reads
     nothing, and its two nonces go unused. fbc-oms keeps counting such an order resting, as
     today, and the reads stop once every watched order has ended or left.
   - The codec counts, in `QfexExecCounts`: per read, `history_reads` (each written),
     `history_failed` (each that came back an `HttpFailure`, a status outside 2xx or an answer
     `decode_historic` refuses), `history_full` (each full page) and `history_unasked` (each
     answer item 6 refuses as unasked); per watched order in each whole read,
     `history_other_status` and `history_repeated` (item 6's two); per order,
     `history_trades_failed` (each trades read of item 5 that ends nothing), `history_ended`
     and `history_expired` (each that leaves at the bound). A row naming no watched order is
     not counted.
8. **No gate and no deadline.**
   - 0058's place gate, `qfex.exec.resync_timeout` and the session's `ResyncDeadline` are
     untouched.
   - Inside the bracket 0132 item 5 holds as written: one bracket, the resync ends no order, and
     a page's absence ends nothing (0055). These ends come after the bracket, as order updates,
     as a live `CANCELLED` does.
   - Neither the history read nor item 5's trades read pushes a fill. So 0164's Alternative
     against a timer's read after `ResyncEnd`, which would push replays outside the bracket,
     stands for fills.
9. **Connections and the session's end.**
   - Each timer and answer reaches only the epoch that asked (0056). The read's HTTP tag and the
     timer's tag carry the opening's number, not the read's, as the positions read's tag does
     (`src/exec/resync.rs:816`), so decoder replay's reads carry live's tags.
   - The read in flight, its trades reads, the orders it listed and the pending timer belong to
     the epoch that asked, and are cleared at the next `on_open`, as the codec clears its other
     requests (`src/exec/mod.rs:1435-1445`). The watch carries over, with each order's first
     read's time, and the next epoch's own `ResyncEnd` arms the read again.
   - A drain or a stop writes no new read of either kind (0169 item 2). An answer or trades page
     already in flight when a drain begins is handed on as 0169 item 3 has it: a trades page may
     end its order, and a history answer ends none, since no trades read can follow it. After a
     stop no answer reaches the codec (`crates/fbc-runtime/src/exec_session.rs:84-86`).
   - Outside a `Degraded` span, decoder replay gives the codec the timer, its nonces, the answer
     and the trades pages as the journal holds them (0138), so it ends the same orders. Where
     the sink dropped the timer call's context, which 0078 item 3 journals under Normal, 0138
     makes no call and counts it lost; where it dropped the `Timer` record too, nothing is
     counted. Either way replay's codec has no read in flight and refuses the journaled answer
     (item 6), and it never ends the orders that read listed live: a later answer listing them
     asks for trades reads live never made, which no journaled page answers, so on that epoch
     it asks for no read again.
10. **fbc-oms and fbc-live are unchanged.**
    - The update ends the order, and a terminal state absorbs (0005, I2). An order on the
      Unknown ladder after a `NotFound` or `Unknown` cancel ends too, and leaves the ladder
      (`crates/fbc-oms/src/record.rs:1697-1704`).
    - fbc-oms keeps the larger of the venue's filled part and its own (`record.rs:668-670`; the
      venue's own largest at `:1145`). A terminal order's exposure keeps the venue's part its
      fills have not counted (`record.rs:698-714`). So gap fills the ledger refused as untimed
      (0132 item 5) still count under the inventory cap and Exit's admission, and the stream
      check reports them (`fills_behind`). The order stays owing them, so retention keeps it
      (0157; `record.rs:543-544`), and both hold for the registry's life.
    - fbc-live notes a cancel not ours only for `Canceled(Requested)`
      (`crates/fbc-live/src/link.rs:2220-2238`), so these ends note none. A consumer that reads
      0166 item 10 rule (c) from the event alone would stop on each (What the owner decides,
      (c)).
11. **Earlier records.**
    - **0132 item 5.** For this codec with both keys set, its "until a later record decides" is
      decided here. The rest of item 5 stands.
    - **0132 item 6, 0143 item 2 and 0166 item 2.** Each mode refuses the two keys (item 1).
    - **0163.** Item 1's codec also reads item 2's keys. Item 2's "exactly as" the
      `preprod_probe` codec, and 0163's falsifier on the two codecs answering alike, now hold
      except for this read, as 0164 item 10 excepts the trades read.
    - **0164.** Its Consequence that an order ended while the stream was down stays counted as
      resting holds without the keys. Its Alternative on `GET /user/historic-orders` is answered
      here, and its words on `src/auth` do not bind this read (Context). Its item 5 request is
      also made after the bracket, by item 5 here, pushing no fill (item 8).
12. **What it does not claim:** why QFEX cancelled the order; any part filled beyond the trades
    reads; any row member beyond the two decoded; which time `start` filters on.

## What the owner decides

Approving this text (0149) approves the Decision and the option it takes for each choice below.
The Decision takes each recommended option, so it reads whole if the owner takes them all.

The owner approved this record's text in the main session's chat on 2026-12-09, taking each
recommended option. Asked "Approve record 0174 with choices a–e as recommended?", the owner
answered "Approve 0174, all rec".

- **(a) When to read (items 4 and 8).** Reads from a timer after `ResyncEnd`, recommended: they
  hold no place gate and no deadline, and they read again for as long as the lag lasts. Their
  cost: after each reconnect the order holds resting-cap headroom until a read lists it, up to
  the wait, and its end comes as an order update after the bracket, not inside it. Or one read
  inside the bracket: every end would stay in the bracket, but against the lag it would rarely
  list the order. Or repeated reads inside the bracket: they would hold places after each
  reconnect for as long as the lag, or pass the deadline and end the epoch.
- **(b) Which status ends an order (items 5 and 6).** `CANCELLED` alone, recommended: it is what
  production listed for the orders a close or a drop cancelled. Its cost: an order filled whole
  while the stream was down is not ended. Its replayed fills are refused as untimed (0132 item
  5), so after reads up to the bound it stays counted resting for the registry's life, as today.
  Or `FILLED` too: such an order would end, but no row of an order filled while the stream was
  down has been seen. The taker IOCs filled during their sessions, and the flatten IOCs' status
  was not recorded. Its `cum_filled` would come from the trades reads, never the row.
- **(c) The cancel reason (item 5).** `Venue`, recommended: the row does not say why the order
  ended, and `Venue` ("for another or an unstated reason") is what a live `CANCELLED` maps to
  (`src/exec/private.rs:447`; `crates/fbc-core/src/event.rs:313-314`). Its cost: an `Envelope`
  does not say whether its event came from a frame or an HTTP result (`event.rs:42-55`), so
  nothing in the event tells this end from a live `CANCELLED` that no cancel of ours named. A
  consumer keeping 0166 item 10 rule (c) would therefore stop at nearly every reconnect that
  left an order of ours resting, since the arm cancels them all. Nor can its own records tell
  the two apart: someone else's live cancel of a watched order that a lagging page omitted
  also comes as `Canceled(Venue)` after the reconnect, for an order the resync did not list. So
  FBC-i6v1's record may not lift rule (c) for `Canceled(Venue)` on orders that rested before a
  drop on those records alone: it keeps rule (c), or gives these ends a mark of their own under
  its own record. Or `Disconnect` ("the venue's cancel-on-disconnect ... fired",
  `event.rs:301-302`): a consumer reading rule (c) from the reason would not stop on these ends
  and would still stop on a live one. But an order the venue or someone else ended in the gap
  for another reason would be named the arm's cancel, which no frame or row shows, and would
  pass rule (c) unseen.
- **(d) The filled part (item 5).** The larger of item 3's part and a trades read of the order
  made once history lists it, recommended: a gap fill the resync's trades read did not list is
  likelier listed by then, if the trades history lags no more than the order history, and
  fbc-oms then keeps it in the ended order's exposure (item 10). Its cost: one more read on the
  trade socket per order ended, on that stream's buckets, and an end that waits for it. Or item
  3's part alone: a fill the trades history listed only after the resync's read would be in no
  `cum_filled`, so the end would free the inventory-cap and Exit coverage the order held for it
  while counted resting, and only the positions comparison and the position stream would show
  it (0164 item 12). Or 0, as fence (c) has it for a live `CANCELLED` under
  `production_supervised` (0166 item 4 (c)): every gap fill the ledger refused would leave the
  exposure.
- **(e) When to land it.** Now, recommended: FBC-i6v1 is blocked by FBC-dyo3 and gets a tested
  mechanism to judge. Its cost: until FBC-i6v1 only tests run it (Context), and the consumer
  sets the wait with no measured lag. Or with FBC-i6v1's record: the wait could rest on a lag
  measured from an order's end, but FBC-i6v1 must then drop FBC-dyo3 as a blocker and carry
  this work.

## Alternatives

The alternatives to the owner's five choices are given with them above.

- **Keys required with no mode:** not taken. Only tests build that codec (Context), so it would
  change only their configurations, and FBC-i6v1's record decides for its mode (item 1).
- **Match a row by its `order_id` or `symbol` as well:** not taken. Production showed only
  `client_order_id` and `terminal_status` decoded (Context). The other members are documented
  only, in the synthetic `fixtures/qfex/private/historic_orders.json`.
- **End nothing where a row's `filled_qty` states more than the watch's part:** not taken. No
  production row has shown `filled_qty` (Context), and item 5's trades read takes the part from
  rows the codec already reads.
- **Read a row whose client id is not a string, by loosening `decode_historic`:** not taken. A
  null client id has not been seen on production, and loosening the decoder for the codec alone
  needs a decoder of its own. The cost is in the Consequences.
- **Keep the unlisted orders held, amending 0164 item 8:** not taken. A watch of its own leaves
  0164's held orders and its trades read as they are.
- **The same read under the probe modes:** not taken. The probe makes its own read for its
  verdict, and its tests stay as they are.
- **Charging the read as Safety, as the positions read is:** not taken. It comes on the codec's
  timer at the consumer's `history_reread`, not as the epoch's own resync, and 0171's
  Alternatives reject Safety for an on-demand read: it would take from the reserve that cancels
  need (0073).
- **A third key for item 4's 600 s margin:** not taken. It is a margin for the two clocks, not a
  parameter of trading, and a wider one costs only rows (item 4).

## Consequences

- With both keys set, an order of ours that the arm cancelled as its connection ended ends in
  fbc-oms once history lists it `CANCELLED` and its trades are read again. It holds resting-cap
  headroom for the lag, up to the bound, not for the registry's life. An order whose gap fills
  the ledger refused stays owing them for the registry's life (item 10).
- It stays counted as resting, as today: without the keys; past the bound; under any other
  status; with no venue id; once a later resync has listed it open (item 3); and when a session
  is rebuilt over its registry with a new codec, which holds none of the old orders (0164's
  Consequences). FBC-i6v1's record, or a ticket of its own, decides that last case.
- The cost is one signed REST read per `qfex.exec.history_reread` while anything is watched,
  and one trades read on the trade socket per order history lists, both Normal traffic; the
  trades reads take room on that stream's buckets that places also use. On a busy account the
  latest 1000 orders can fill the page, and a full page ends nothing (item 6).
- A row of another order whose client id is not a string, anywhere on the page since `start`,
  refuses every read until the bound, and the watched orders stay counted resting.
- A gap fill that the trades history lists only after the end's trades read is not in
  `cum_filled`, so the end frees the inventory-cap and Exit coverage the order held for it while
  counted resting. The positions comparison and the position stream still show it (0164 item
  12).
- FBC-i6v1 judges this read again: a lag measured from an order's end, the row members, the
  1000-row cap on a busy account (items 4 and 6), and 0166 item 10 rule (c) against these ends.
- FBC-dyo3's description and acceptance are edited to match: "The resync adds a fourth read"
  becomes a read after the resync on the codec's own timer (item 4); "until the Unknown ladder
  declares it Lost" becomes for the registry's life (Context); "terminal" becomes `CANCELLED`
  (item 5); and "the resync's historic-orders read" becomes the codec's history read after
  `ResyncEnd` (item 4).
- **Code.** In `fbc-venue-qfex`: `src/probe.rs` and the schema in `src/lib.rs` take the keys;
  `src/account_reads.rs` builds the request with one builder the probe's `historic_orders`
  shares, so the probe's bytes are unchanged; `src/exec/resync.rs` and `src/exec/mod.rs` hold
  the watch, the timer, its two nonces, the answer, item 5's trades reads and item 7's counts,
  citing this record. `src/auth` is unchanged. AGENTS.md's Layout names the read.
- **Proof.** `tests/unprobed_resync.rs` holds the codec, live and in decoder replay: among its
  cases, an order listed `FILLED` leaving the watch at the first firing past the bound, with no
  read then; an order whose trades, read again, list a fill the resync's read did not, ended
  with it; and a trades read that fails, ending nothing. Against the conformance stub it holds a
  session dropped with two orders of ours resting and reconnected, both ended by the history
  read after the second `ResyncEnd`, with no `cancel_order` sent. `tests/unprobed.rs` holds the
  keys, and `exec_mode` refusing them under each mode and accepting them unread with none.
  Every existing test stays as it is, since the keys are opt-in, the probe's drop-test verdict
  tests included.

## What would show this was wrong

- A row listing an order of ours `CANCELLED` that a later page, live update or REST read shows
  resting or filling.
- A client id of ours on a row of another order.
- An order this read ended whose trades, read after its end, list more lots than its end's
  `cum_filled`.
- Once a run has measured the lag from an order's end: an order a connection's end cancelled
  that no read lists `CANCELLED` within a `qfex.exec.history_wait` longer than the largest such
  lag.
- An order a connection's end cancelled that history lists under a `terminal_status` other than
  `CANCELLED`.
- A place held at 0058's gate, or an epoch ended at its resync deadline, because of this read.
- `start` leaving out an order of ours sent after it.
