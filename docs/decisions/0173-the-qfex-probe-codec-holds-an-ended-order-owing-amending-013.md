# 0173 — The QFEX probe codec holds an ended order owing, amending 0132, 0147 and 0164

Status: accepted
Date: 2026-12-09

## Context

- **What QFEX production sent (FBC-9sk2's place stages).** Four limit IOCs filled on
  production: a taker IOC and a flatten IOC on each of two accounts.
  - Each came back as an `order_response` `ACK`, then its final `order_response`, `FILLED`,
    then one `fill_response`
    (`fixtures/qfex/exec-recorded/places-production/README.md:45-61`). The frames are
    `primary-the-taker-IOC-session-019` to `-021` and `-023` to `-025`, and
    `subaccount-the-taker-IOC-session-008` to `-010` and `-012` to `-014`, in that directory.
  - The run's evidence says the same of each taker IOC: "order_response first: a fill_response
    came after the final order_response" (its `evidence.json`,
    `stage_two.takes[].taken.frame_order`). `tests/place_stages_production.rs` in
    `fbc-venue-qfex` holds the README to that evidence.
  - QFEX's pages do not say in what order the two frames come (FBC-tfxk).
  - So each of the four `fill_response`s came after its order's `ACK`. No status came before
    an order's `ACK` anywhere in the run (`README.md:42-43`). Whether a `fill_response` can
    come before its order's `ACK` is unmeasured.
  - The scrub zeroed every number, so the frames do not show `quantity_remaining` 0. That each
    IOC filled whole is what the run read live (`0166:30`, `0166:38-39`).
  - How long a `fill_response` may trail its order's end is unmeasured (0166 item 16).
- **What 0147 item 3 says.** It keeps an order that ended before its epoch's resync ended until
  a resync ends. An order placed and ended on an epoch whose resync had already ended "is
  forgotten as before, since that epoch's own stream carried its fills" (`0147:60-62`). The
  capture shows that premise does not hold: the `FILLED` ends the order before the stream has
  carried its fill.
- **What the probe codec does today** (`crates/venues/fbc-venue-qfex/src/exec/resync.rs` at
  main 954ef2ae).
  - Under either probe mode, an order a live update ends after its epoch's resync ended is
    forgotten at once (`track_update`). A finished resync forgets every ended order it kept
    (`finish`, `ended.clear()`).
  - Suppose the connection drops between the `FILLED` and the `fill_response`. The fill is
    never decoded live. The next resync's start time comes from the orders not seen end and the
    latest fill decoded (0132 item 5), so nothing bounds the read by that order's send time.
  - If another time starts a read, a row naming the order matches no order held. It is counted
    in `unplaced_trades` and not pushed (`trades_page`). The fill is lost.
  - `tests/unprobed_resync.rs` pinned this as the probe's contrast with the codec with no probe
    mode.
- **What 0164 did for the codec with no probe mode.**
  - 0164 item 3 holds an order whose end a live update shows "whatever its epoch", owing, while
    its lots heard live fall short of the filled part a `FILLED` or `IOC_PARTIALLY_FILLED`
    stated. It says "This covers FBC-tfxk's race" (`0164:96-101`).
  - Its preamble leaves both probe modes as 0132 item 5 and 0147 wrote them (`0164:69-70`).
  - It chose not to give the probe modes its read by venue id (`0164:208-209`).
- **Who runs the probe codec.**
  - `QfexExec::probe` serves both probe modes (`src/exec/mod.rs:720-724`). Under
    `production_probe` it places only with `qfex.exec.production_places` set to
    `probe_place_stages`, which admits a minimum-size limit IOC or post-only GTC (0145, 0148
    item 4). The codec is the same in both modes (0143 item 4).
  - The probe sample's place stages allow one connection attempt a day, so their sessions never
    reconnect (`place_pacing`,
    `crates/fbc-examples/examples/qfex_preprod_probe/stage.rs:3186-3192`). Stage one's sessions,
    which arm and place nothing, are paced alike (`stage.rs:2178`). A consumer's session running
    the factory's probe codec can reconnect.
- **Where the race is listed.**
  - 0166 item 16 lists "FBC-tfxk for the probe codec" among what the unattended admission
    waits for (`0166:298`).
  - Under `production_supervised`, 0166 holds the race covered within the session by fbc-oms
    and the stream check, and 0164 item 3 takes effect there only once a record admits
    reconnects (`0166:172-175`).
- **What a replay does.** Every QFEX replay is untimed. fbc-oms's ledger refuses the replay of
  a fill the stream missed (`Admission::Untimed`) and moves no inventory, so the read names the
  missed fill and cannot count it twice (0132 item 5, `0164:36-40`).

## Decision

This amends 0132 item 5's missed-fills read and 0147 item 3 for `QfexExec::probe`, under
`preprod_probe` and `production_probe` alike (0143 item 4). 0164's preamble says "Under either
probe mode, 0132 item 5 and 0147 stand as written" (`0164:69-70`). It now reads "stand as 0173
amends them". This record supersedes nothing.

1. **Scope.**
   - The codec with no probe mode and `production_supervised` keep 0164 as written.
   - The recording-only codec decodes no private state (`src/exec/mod.rs:1201-1212`), so
     nothing here reaches it.
   - The probe's trades read stays 0132 item 5's: from a start time, the earlier of the latest
     fill time decoded and the send time of the oldest order held, rounded down to whole
     seconds. 0164's read by venue id stays with the codec with no probe mode.
   - Only which orders the probe codec holds changes.
2. **What the probe codec keeps of each order it places**, a subset of 0164 item 2:
   - its quantity, fixed, since v1 refuses amends (0132);
   - the lots of the live `fill_response`s naming its venue id, each `trade_id` counted once;
   - the largest filled part, `quantity` less `quantity_remaining`, that a `FILLED` or
     `IOC_PARTIALLY_FILLED` naming it stated, of an order held ended too. A `CANCELLED` or
     `IOC_CANCELLED` is not read for it (0164 item 2, 0162 item 2).
   - It does not keep the trade ids heard on each opening. Only 0164's read checks them (0164
     item 7).
3. **Owing.** As 0164 item 3 has it, an order whose end a live update shows stays held,
   whatever its epoch, while those lots fall short of that part.
   - Its send time bounds the start time, as 0147 item 3 reads 0132 item 5's "has not seen
     end".
   - A trades row naming it, by our client id or by the venue id bound to it, is replayed as
     ours: keyed by its `trade_id`, with our side from the order, and untimed (0132 item 5).
   - Only a later `fill_response` that makes up the shortfall releases it, to 0147 item 3's
     rule, judged then. It is kept for a resync if its epoch's resync has not ended and it was
     placed on an earlier epoch, and forgotten otherwise.
   - 0147 item 3's last sentence reads: "An order placed and ended on an epoch whose resync had
     already ended is forgotten as before, unless it is owing."
4. **Forgetting.** When a resync pushes `ResyncEnd`, the probe codec forgets each ended order
   it kept, as 0147 item 3 says, except an owing order that went owing after that resync's
   trades read began.
   - A resync that holds an owing order finishes only after a trades read. The order's send
     time gives it a start time (item 3), no later than the send time of any order held, so the
     read covers every order held.
   - The read begins as it asks its first page. Asking a later page begins no new read, so an
     order that goes owing between two pages is kept.
   - A resync that does not finish forgets nothing.
   - Orders placed and not seen end are held as before.
5. **The bound.**
   - Within one epoch an order is owing from its end until the `fill_response`s naming its venue
     id make up its part. In every capture that is the next frame (Context).
   - Within one epoch, then, the set grows only by an order whose `fill_response`s do not make
     up its part:
     - a `FILLED` or `IOC_PARTIALLY_FILLED` stating more than the order's fills carry (0164's
       falsifier);
     - a `fill_response` QFEX never sends, or one the codec refuses as not documented, the
       epoch kept open (`src/exec/mod.rs:1219-1222`);
     - a `fill_response` that comes before any reply bound the order's venue id, which credits
       nothing (`names`, `src/exec/resync.rs:474-476`). In every capture it came after its
       order's `ACK` (Context), but nothing has measured that it cannot come first.
   - No count tells these apart from the race: `orders_owing` counts every order that went
     owing, the one-frame case included (item 6). The first two leave fbc-oms's count of the
     order's fills below the part stated, which the stream check reports (`fills_behind`,
     `0164:49-51`). Any of the three held through a reconnect moves that resync's start time
     back to the order's send time (`ResyncEvidence::start_ts`).
   - Across epochs, item 4 forgets an owing order at the first finished resync whose trades
     read began after it went owing.
   - There is no cap. A cap needs a number from the consumer's configuration (AGENTS.md's
     Rules), and nothing has measured one.
6. **Counts.**
   - `orders_owing` counts the orders that went owing under either probe mode too. That is
     every one whose end came before its fills, so in the captures every limit IOC that filled
     whole; it does not single out item 5's growth.
   - `orders_forgotten` stays the count of the codec with no probe mode (0164 item 8).
   - 0164 item 10's exception, "the trades read and the orders it holds", still holds between
     the two codecs, since 0164 item 8 also forgets the orders a resync's pages did not list.

## Alternatives

- **Close FBC-tfxk as covered:** rejected. Its done line allows that only if the captures show
  the `fill_response` first. They show the opposite (Context).
- **Keep every ended order until a finished resync:** rejected. In a long epoch the set grows
  with every order that ends, and each held order moves the start time back (0132 item 5).
- **0164's read by venue id under the probe modes:** not taken. It would replace the trades read
  of every probe resync, not only of one holding an owing order. 0166 item 12 admits that read
  on production only where 0164 holds, which is not the probe modes (`0166:236-239`,
  `0164:67-70`). This record changes only which orders the probe holds.
- **Key the owed fill by the `FILLED`'s `trade_id`:** not taken. The codec checks only that
  member's form and never reads it further (`src/exec/private.rs:430-435`). It names at most one
  trade, and the scrub blanked it in every capture.
- **End the epoch when a `fill_response` is late:** not taken. How long one may trail is
  unmeasured (0166 item 16), so the timer would need a number nothing gives.
- **Drop FBC-tfxk, since the probe sample never reconnects:** the owner's option (What the owner
  decides). 0166 item 16's entry would then need reading again.

## Consequences

- Under either probe mode, an order `FILLED` whole before its `fill_response`, the connection
  dropping between them, has its fill replayed by the next finished resync. The replay is
  untimed, so fbc-oms's ledger refuses it and counts the refusal: the alarm (0132 item 5).
- In the captures an owing order is held for one frame. It moves a trades read's start time
  back only when the connection drops in that frame's gap.
- On production a resync with an owing order held pages the account's whole history, since
  QFEX lists earlier trades whatever `start_ts` says (FBC-qc6y, 0164's Context). Any order held
  or fill decoded already does this, and the probe sample never reconnects.
- A fill QFEX's history lists only after the read is not replayed, and the order is then
  forgotten, as 0164 item 12 says of its own read. The positions comparison and the position
  stream still show the position it moved.
- A `CANCELLED` or `IOC_CANCELLED` is not read for the part (item 2). An order ending so is
  owing only for a part an earlier `FILLED` or `IOC_PARTIALLY_FILLED` stated, as in the IOC
  remainder QFEX's order page describes (`0164:94-95`). A partial fill no such status stated,
  trailing the cancel, stays open and unmeasured (0166 item 16).
- A venue that never sends the `fill_response` leaves the order held until a finished resync
  whose trades read began after it went owing (item 5).
- `tests/probe_resync.rs` in `fbc-venue-qfex` holds the race under both probe modes, the release
  by a `fill_response` that makes up the part and by no other, an order held ended going owing,
  the bound within one long epoch, and each forgetting case, an order going owing between two
  pages included. Its start-time test, the contrast in `tests/unprobed_resync.rs` and the parity
  counts in `tests/unprobed.rs` change on purpose. `tests/unprobed_resync.rs` also holds the
  release for the codec with no probe mode (0164 item 3).
- `src/exec/resync.rs` and `src/exec/mod.rs` in `fbc-venue-qfex` document the rule under this
  record's number, and AGENTS.md's Layout names it.

## What would show this was wrong

- A `FILLED` with nothing remaining, the connection dropping before its `fill_response`, whose
  fill QFEX's history lists before the next finished resync's trades read, missing from that
  resync's bracket.
- An order seen ended, still held after its `fill_response`s made up its stated part and a
  resync then finished.
- A `FILLED` or `IOC_PARTIALLY_FILLED` stating more than the order's fills once every
  `fill_response` had come (0164's falsifier), shown by fbc-oms's `fills_behind` on that order.

## What the owner decides

- The owner approved this record's text in the main session's chat on 2026-12-09. Asked
  "Approve record 0173 (FBC-tfxk's probe codec owing rule)?", the owner answered "Approve 0173".
- Not taken: dropping FBC-tfxk (`loop:dropped`, with a reason), on the ground that the probe's
  sessions never reconnect. 0166 item 16 still lists it for the probe codec.
