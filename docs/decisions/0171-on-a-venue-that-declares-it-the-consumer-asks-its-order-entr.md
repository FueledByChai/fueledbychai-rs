# 0171 — On a venue that declares it, the consumer asks its order-entry session for a resync mid-epoch, one at a time, read on the session's own login as normal traffic and holding no place; a failed read ends it with a new event, an unanswered one ends its epoch, and fbc-oms compares its answer at its watermark and views nothing from it, amending 0055, 0058, 0094's condition, 0157 item 8 and 0165 items 5, 7, 8 and 9, augmenting 0014, 0057, 0073 item 2, 0080, 0108, 0138 item 3, 0155 items 2 and 7 and 0169

Status: accepted
Date: 2026-12-04

## Context

- **What is asked for (FBC-rqz0).** 0155 item 7 leaves the read of the venue's positions with
  the consumer. The samples read `GET /positions` over a second login of their own
  (`crates/fbc-examples/src/auth_rest.rs`), and a 24/7 consumer would need the same. 0155 item 7
  names this record's follow-up instead: a resync the consumer asks of the session, sent on the
  session's own login, journaled, its answer compared by fbc-oms at its watermark (0055). 0166
  rule (c) stands in for it on QFEX's supervised sessions, and 0166 item 16 lists FBC-rqz0 among
  what unattended running waits for.
- **What the session does today** (`crates/fbc-runtime/src/exec_session.rs`, `prepare` and
  `resync`; `src/exec_gate.rs`).
  - It asks the codec's `resync` once per epoch, right after the arm, once the codec reports the
    order connection authenticated. It takes no place, batch of places or amend until the venue
    has accepted the arm and that resync's `ResyncEnd` has reached the handler (0058).
  - Its frames and HTTP reads, each read with the connection it opens, are charged together at
    the codec's label (Safety for every codec here, 0073 item 2). Buckets that refuse them end
    the epoch as a drop (`together`), so the codec never waits on a read that never went.
  - The consumer's `ResyncDeadline` bounds that resync (FBC-nwpr). Past it, the epoch ends as a
    drop, with no close frame.
  - What that resync shows resting of ours was placed on an earlier epoch, since the epoch holds
    every place until it ends (0080).
  - 0108's evidence rule relies on one resync in flight per session. 0165 item 9 notes that a
    resync asked mid-epoch touches 0058's one resync per epoch and 0108's one in flight.
- **The codec contract.** `ExecCodec::resync(ctx, fx)` asks for reads and pushes nothing
  itself. The answer comes later as `ResyncBegin { watermark }`, the rows and `ResyncEnd`, the
  watermark being `ctx.wall` (0055, 0014). A codec decodes a whole frame or response before its
  first push (0014 item 2). A resync carries no request id, so it has no outcome and no entry in
  the request deadlines (0057). No event says that a resync failed.
- **What each codec does if asked again on one epoch.**
  - **The conformance toy** (`crates/fbc-conformance/src/toy/session.rs`).
    - Over frames, each call replaces the resync it holds. A frame for another watermark is
      refused ("resync for another request"), and a refused frame drops the resync with nothing
      pushed.
    - Over REST (`ToyExec::rest_resync`), each call replaces too, and a response to a request
      superseded is ignored. A failed read, another status or a body not decoded whole pushes
      nothing and asks again after `RESYNC_RETRY`, on a timer, at the retry's instant, which is a
      new watermark.
  - **Paradex** (`crates/venues/fbc-venue-paradex/src/exec/read_only.rs`, `start_resync`).
    - Two REST reads, `GET /orders` and `GET /positions`, under fresh tags, each with the
      session's token in a redacted header. A new call replaces the resync it holds, and an
      answer under an older tag is a decode error ("an answer to no request asked", `on_http`).
    - A read that fails, is refused or does not decode drops the resync and asks a reconnect
      with a fresh login (`drop_resync`, FBC-xvf, 0071).
    - A refresh that gives no token keeps the earlier one (`LoginCycle::on_answer` in its
      `src/auth`), so an authenticated connection always holds one.
    - A resync leaves its placements alone (`src/exec/placements.rs`).
    - FBC-8xr's runs read both endpoints at every comparison mid-session with orders resting,
      24 of 24 agreeing at the first read (0094 (a)). Those were the acceptance sample's own reads
      over its second login, not `start_resync`'s, and positions were compared only flat (0094
      (c)).
  - **QFEX** (`crates/venues/fbc-venue-qfex/src/exec/resync.rs`).
    - Under `production_supervised` every resync carries fence (b), so a page listing any row or
      a position not flat ends the epoch (0166 item 4). 0166 item 6 trusts one snapshot per
      process, before any place.
    - That mode builds the codec with no probe mode (0166 item 2). That codec's 0164 item 8
      forgets at `ResyncEnd` every order it holds but those its pages listed open and an owing
      one. The rule was judged for a resync at an epoch's start, before anything of the epoch is
      placed. Mid-epoch it would forget a resting order of ours that a lagging page left out.
    - The probe modes serve the probe, which asks no such resync, and share the probe's caps.
  - **SimVenue** (`crates/fbc-sim/src/codec.rs`): while one resync is unanswered another call
    asks nothing, and an answer for another request number is refused.
- **What fbc-oms can do with a snapshot mid-epoch** (`crates/fbc-oms/src/resync.rs`).
  - **The compare.** Each seeded market's position is compared with the inventory as of the
    watermark: the fills that arrived by the request (`requested_at`), and those after it that a
    time places at or before the watermark. For an order's fill that time is a matching-engine
    time; for a venue's own fill it may be a publish time (0120). The inventory is never
    overwritten.
  - **What shows as `Desync` while orders rest and fill.**
    - Paradex's order fills carry a publish time alone (its `src/exec/fill.rs`), which places
      nothing (`Placed::of`). So a Paradex fill executed between the request and the venue's
      read is in the venue's position and not in the inventory as of the watermark.
    - So is a fill that arrived before the request that a lagging `GET /positions` does not yet
      show. FBC-8xr saw a position read trail the stream by up to 3.5 s (fbc-live
      `src/positions.rs`).
    - Either clears at a later reading once nothing more fills. Orders resting mid-epoch fill
      whether or not places are held, so holding places removes neither case.
  - **Who judges a `Desync`.** 0055 leaves it to the consumer over more than one resync. 0094's
    condition stops a Paradex session at once on a resync's `Desync`. 0094's gating (FBC-hpg6)
    re-reads the consumer's own `GET /positions` once before stopping (fbc-live
    `PositionWatch`).
  - **Other effects.** A snapshot applies the ladder's absences (bounded by 0109), finds 0108's
    orphans, lifts 0158's sightings and may seed a market not seeded yet. No place or amend is
    built on an unseeded market (0055), so no place of ours races that seed.
  - **Rows of held orders.** Each row of an order the registry holds is applied as an order
    update under its `ResyncEnd`'s key (`OrderRecord::apply_update`, `src/record.rs`), and that
    key becomes the order's last applied key.
    - Paradex's REST rows carry no venue sequence (its `src/exec/rest.rs`, `VenueMeta::NONE`),
      and its amends keep the venue id ("The modified order maintains its original order ID", its
      `src/exec/caps.rs`).
    - So a row read before an amend took effect, applied after the stream confirmed the amend
      and with no command in flight, sets the order's price and total back. An amend that raised
      the total then counts low against the resting cap.
    - Once such a row is the last key, no later stream update of the order counts as later
      (`apply_update`'s `later`). An amend's confirmation is then not tied to the amend in
      flight. A delayed stream update under an older venue sequence is no longer ignored as stale
      (`OrderKey::is_older_than` falls back to ingest order), and with no command in flight it
      applies its own earlier price and total.
    - Where an amend gives a new venue id, as the toy's does, a row read before it names a
      superseded id and is ignored.
    - Holding places and amends from the ask would not prevent this, since an amend sent before
      the ask can be confirmed while the read runs.
- **What fbc-live does.**
  - The link collects the `Resync*` events and applies them at `ResyncEnd`, with `requested_at`
    the receive time of the order connection's authentication (0157 item 8, 0165 item 5). On a
    venue with a non-zero lag bound, that keeps every resync the session asks from viewing the
    account (0165 item 7).
  - Asked mid-epoch, that anchor would fold no fill since the authentication into the seed's base
    (`check`'s fold by `requested_at`) and keep the seed's fill log growing all epoch. It would
    also make a snapshot in the seed's epoch no evidence of orphans (`stale_markets`: requested no
    later than the seed's request).
  - It notes every applied resync as `Note::Resynced`. `positions::resync_disagreements` lists
    every check other than `Agrees` of every one (0155 item 2), and the samples Stop on it
    (0094).
- **The view on Paradex.** Paradex's codec reports Authenticated on the auth reply, before its
  private channels are confirmed (0165 item 4). A snapshot requested at its true time, 6 s or
  more after that report, would view the account and let the registry build an instrument
  cancel-all. 0165 items 7 and 9 keep that from Paradex until item 4 holds for it.
- **A session's end.** From a drain's beginning `ExecOrders` refuses every command and the
  session sends no resync. The drain still hands on the HTTP results that have come back (0169
  items 3 and 5).

## Decision

This amends 0055 (an on-demand snapshot's rows), 0058 (a second resync on an epoch), 0094's
condition (an on-demand snapshot's `Desync`), 0157 item 8 and 0165 items 5, 7, 8 and 9 (an
on-demand snapshot's request time and view). It augments 0014, 0057, 0073 item 2, 0080, 0108,
0138 item 3, 0155 items 2 and 7, and 0169. It supersedes nothing.

1. **The request.** `ExecOrders::resync()` asks the session for a resync on its current epoch. It
   returns `Ok(())` once the request is taken, for the session's next turn.
   - It is not a command. It carries no request id, no outcome and no deadline in the request
     table. It takes no place in the outbound bound or the in-flight table (0105), and it is not
     a `ControlCommand`.
   - It is refused at once, nothing kept, as a `ResyncRefusal`, checked in this order:
     - `Ended`: the session has run or was dropped, or its drain has begun (0169 item 5);
     - `Unsupported`: the venue's caps declare none (item 2);
     - `NotReady`: the current epoch does not place (`ExecOrders::may_place` is false: not
       authenticated, its arm not accepted, its own resync not ended, or its rotation due; 0058,
       0160);
     - `InFlight`: a request taken on this epoch has not ended (item 5);
     - `RateBudget`: the buckets refused the last on-demand resync's reads (item 3).
2. **The capability and the codec's contract.** `OrderCaps` gains a mandatory field,
   `resync_on_demand: Support` (0003). `Native` means the venue's codec meets the contract below,
   which `ExecCodec::resync`'s documentation states.

   The session calls `resync` again on an epoch only after the codec has pushed that epoch's first
   `ResyncEnd`. Such a call is an on-demand resync, and on it the codec:
   - (a) starts a read that replaces any resync it holds unanswered, and takes no answer of an
     earlier call's read for a later call's;
   - (b) asks reads that are all frames on the order connection's stream, or all HTTP requests,
     and asks none for it afterwards (no retry, no next page);
   - (c) pushes its answer whole from one input: a `ResyncBegin` carrying that call's `ctx.wall`
     as its watermark, its rows, and its `ResyncEnd`;
   - (d) on an HTTP read that fails or comes back with a status other than success, pushes
     `ExecEvent::ResyncFailed { watermark }` once (item 6), asks no reconnect, and ignores the
     answers to its other reads, which are then no decode error. An answer that does not decode
     is a decode error with nothing pushed (0014 item 2);
   - (e) forgets nothing of the orders it placed when it ends;
   - (f) holds nothing that acts later of a read the session never wrote.

   The values:
   - **The conformance toy:** `Native`. FBC-rqz0 changes its REST variant so that an on-demand
     read that fails or comes back with another status pushes `ResyncFailed` and asks no retry
     ((b), (d)).
   - **Paradex:** `Native`. FBC-rqz0 changes `src/exec/read_only.rs` so that an on-demand read
     that fails or is refused pushes `ResyncFailed`, asks no reconnect, and leaves the token and
     the connection as they are. The answer under the other tag of a resync so ended is ignored
     ((d)). One that does not decode still drops the resync and asks a reconnect, as today.
   - **QFEX:** `Unsupported` in `probe_exec_caps`, which `supervised_exec_caps` takes, so in every
     mode. Fence (b) would end a supervised epoch, and 0164 item 8 would forget a resting order of
     ours. The record admitting unattended running (FBC-i6v1) decides again.
   - **SimVenue:** it declares what the consumer gives it. Its codec meets the contract once a
     call replaces a resync it holds unanswered and an answer to a replaced one is ignored, which
     FBC-rqz0 changes in `src/codec.rs`.
3. **The ask.** At the end of the next turn at which the epoch the request was taken on is still
   current and places (its stream authenticated and 0058's gate placing), the session asks the
   codec's `resync` on the order connection (0115). It does so after `prepare` and after the
   commands waiting are taken, so a cancel submitted with the request is written first. A request
   whose epoch does not place at a turn's end is kept until a turn at which it does, or until its
   epoch ends (item 7). To ask, the session:
   - reserves exactly the nonces `nonces_for(CtxCall::Resync)` asks for, and journals them and
     the context as for the epoch's own resync (0078). A nonce source that refuses, or reserves a
     short block, ends the session (`ExecSessionError::NonceRefused`, `Nonces`), as there;
   - calls the codec's `resync`. Its reads go on the epoch's own login: no new order-entry
     connection, authentication or login is made for them. Its frames go on the order connection.
     A venue that reads over HTTP carries the session's token as for the epoch's resync
     (Paradex's in a redacted header, 0071), and each HTTP read opens the connection the runtime
     opens for every HTTP request (0058);
   - charges what that call asked for together: its frames on the order connection and its HTTP
     reads, each read with the connection it opens (0058, 0115). It charges them as Normal traffic
     whatever their label, as 0073 item 1 charges a control command, so they stop at each bucket's
     safety reserve. They keep their label for the journal;
   - if the buckets admit them, writes them, and its deadline runs from the context's `mono`
     (item 6). Then it tells the handler `ExecHandler::on_resync(OnDemandResync::Asked { at, wall
     })`, where `at` and `wall` are the context's `mono` and `wall`: the snapshot's request time
     and its watermark. This happens unless the session stopped while they were written;
   - if the buckets refuse them, writes nothing of them, tells the handler
     `OnDemandResync::Unwritten`, and counts it (`ExecCounters::on_demand_unwritten`). The request
     ends and the epoch goes on. Unlike the epoch's own resync (0058, `together`), the codec is
     left holding a read that never went, which item 2 (f) makes harmless. Until the buckets would
     admit the refused reads, `ExecOrders::resync` is refused `RateBudget`, with nothing reserved
     or journaled. When the buckets could never admit them as Normal traffic, it is refused so for
     the rest of the session.

   Each on-demand resync the session asks is counted (`ExecCounters::on_demand_resyncs`).
4. **0058's gate is not held.** An on-demand resync neither closes nor reopens the gate. A place,
   a batch of places or an amend is taken while it runs exactly as before it
   (`ExecOrders::may_place` and `may_place_on` unchanged, nothing counted in `unready_refusals`
   for it).
   - Its rows add no order to 0080's unprotected set and release none, since what it shows
     resting may have been placed on this epoch, after its arm.
   - The reason is the owner's choice, below. The epoch's own resync already gave 0013 rule 1's
     re-read and 0080's check. The compare's limits mid-epoch (Context) come from orders resting
     and filling and from rows read before the stream's later updates, which holding places does
     not remove; item 9 meets the second where it arises.
   - A place or amend authorized before an on-demand resync that registers an orphan on its
     market is still refused at submit, through 0108 item 3's state generation (0060). One whose
     market's position the resync moved is refused by 0153.
5. **One at a time.** A request taken and not ended makes the next one `InFlight` (item 1), so
   the session keeps one resync in flight, as 0108's evidence rule needs.
   - A second request is refused, not merged into the one running. The running one was requested
     before it, so handing its answer to the second would give a reading older than the ask, and
     a re-read after a mismatch would read the same snapshot twice.
   - The request ends:
     - when its `ResyncEnd` or `ResyncFailed` is handed to the handler. It ends as the event is
       handed over, before the handler hears it, so a request the handler then makes is taken;
     - when its reads are `Unwritten`;
     - when its epoch ends.
6. **A failed read, and the deadline.**
   - `ExecEvent` gains `ResyncFailed { watermark: WallNs }`. Only a codec whose caps declare
     `Native` pushes it, and only for an on-demand resync (item 2 (d)). As it is handed to the
     handler, it ends the on-demand resync, with nothing applied, and the epoch goes on. Pushed for
     any other resync, it ends nothing.
   - The consumer's `ResyncDeadline` bounds an on-demand resync from its context's `mono`, as it
     bounds the epoch's own (FBC-nwpr).
   - The deadline passes with neither the request's `ResyncEnd` nor its `ResyncFailed` handed to
     the handler: the epoch ends as a drop at the end of that turn, with no close frame, once the
     input being handled and the commands waiting are taken. This is counted
     (`ExecCounters::on_demand_timeouts`; `resync_timeouts` keeps counting the epoch's own), and
     the session reconnects through the pacing.
   - An HTTP read comes back failed at its own timeout (0014 item 3). So a deadline above the
     reads' timeout ends the epoch only for a frame read the venue leaves unanswered, or for a
     codec that pushes neither event.
   - The session cannot drop a resync the codec holds. Ending the epoch resets it at the next
     `on_open`.
7. **An epoch that ends, a drain, a stop.**
   - A request not yet asked when its epoch ends is never asked. One asked whose `ResyncEnd` or
     `ResyncFailed` did not reach the handler is never applied. Neither is reported again;
     `ExecHandler::on_epoch_end` tells the end.
   - From a drain's beginning, `ExecOrders::resync` is refused `Ended`, and a request not yet
     asked is never asked (0169 item 5). A drain called after the turn read the call, while an
     ask is being built, does not stop that ask: its reads are written whole and the handler is
     told `Asked`, as 0169 item 2 finishes writing a command already being written. If the drain
     hands on (0169 item 3) the `ResyncEnd` or `ResyncFailed` of an asked request, that event
     ends it as at any turn.
   - A stopped or failed session hands on nothing more of a request, as of commands (0057). A
     stop that comes while an ask is being built or written tells the handler nothing of it.
8. **The journal and replay.**
   - No record kind or format version is added. An on-demand resync is journaled as the epoch's is:
     its nonces, its context with no request id under Normal, its frames and requests under their
     label, and its answers under Safety (0078).
   - **Decoder replay (0138)** reads a context with no request id that no `on_open` or timer waits
     for (0138 item 3 (b)) as follows:
     - it is an on-demand resync's when the order connection's open epoch places then (its stream
       authenticated, its arm accepted and its own resync ended, as the gate the replay moves
       says), and the epoch's resync otherwise, as 0138 item 3 (b) has it;
     - for an on-demand one it calls the codec's `resync` with the context. It then reads the
       record straight after the context as 0138 item 3 (d) reads the arm's;
     - when that record is a frame written on that epoch or an HTTP request asked on it, with no
       request id, the replay hands the handler `Asked` with the context's `mono` and `wall`.
       Otherwise it hands `Unwritten`, before it takes that record. Across a `Degraded` marker
       there, it hands `Unwritten`, and the replay is not exact;
     - a replay whose control has dropped hands neither;
     - `ExecReplayCounters::resyncs` counts every call of the codec's `resync`, and
       `on_demand_resyncs` counts the on-demand ones among them.

     Live, nothing but a stop comes between the context and its writes: the session tells the
     handler only once they are written or refused. A stop that comes after the context is the
     one exception. Live tells the handler nothing of the ask (item 7). The replay reads only
     what the journal holds after the context, so it hands `Asked` if a read of the ask was
     written before the stop and `Unwritten` if none was. The session ends there either way, so
     nothing more is handed on.
   - **Exact replay** counts the reads of an `Unwritten` ask as unwritten, as 0142 item 6 counts
     what the buckets refused.
9. **fbc-oms.** `Registry::resync_on_demand(cfg, caps, snap, key)` applies a snapshot as
   `Registry::resync` does: 0055's compare at the watermark, the ladder, orphans, sightings, the
   seed of a market not seeded yet, and the report. It differs in three ways:
   - it never views the account's open orders (0165). Its `requested_at` may lie the lag bound
     after a live report that 0165 item 4 does not yet back on Paradex. A view comes only from an
     epoch's own resync, as today;
   - a row of an order the registry holds that is not on the Unknown ladder is applied by
     `OrderRecord::apply_shown`:
     - a terminal row ends the order, as an order update does whatever its key
       (`OrderRecord::apply_update`);
     - any other row sets the order's venue id where it has none, following the ids its amends
       superseded, raises `cum_venue`, and moves a PendingNew order to Open or PartiallyFilled, as
       an update showing it resting would. A row naming a superseded venue id is ignored, as an
       update naming one is;
     - it moves nothing else: not the order's price or total, not its last applied key, not a
       command in flight.

     The ladder's rows, a stale orphan's rows and the rows that register an order (0055, 0108)
     are applied as `resync` applies them;
   - its report says that it was one (`ResyncReport::on_demand`).
10. **fbc-live.**
    - **The request and the reports.** `Link::resync(orders)` calls `ExecOrders::resync()` and
      records the request.
      - `Link::on_resync(report)` is the link's sixth entry point (0155 item 2), which
        `LinkHandler` hands on before the consumer's wake. It records an ask whether or not
        `Link::resync` made the request, as in a decoder replay or after a consumer's own call.
      - `Link::on_demand()` gives the latest request's state:
        - `Requested`;
        - `Asked { at }`;
        - `Answered { at, landed }`: its snapshot reached the link at `landed`, the `ResyncEnd`'s
          receive time, noted as `Note::Resynced` or `Note::ResyncRefused`;
        - `Failed { at }`;
        - `Unwritten`;
        - `Lapsed`: its epoch ended first.
      - No `Note` variant is added.
    - **Which snapshot is which.** The first snapshot after the order connection's latest
      authentication is the epoch's own, and it keeps 0165 item 5's anchor.
      - A later snapshot on that epoch is an on-demand one. It is applied through
        `Registry::resync_on_demand` with `requested_at` set to the held ask's `at`, amending 0165
        item 5 and 0157 item 8 for it, when an ask is held whose `wall` is its watermark.
      - Otherwise it is noted as a problem and not applied: a late answer, or a handler that wraps
        `LinkHandler` without handing `on_resync` on.
      - A `ResyncFailed` whose watermark is the held ask's ends the request as `Failed`. Any other
        is noted as a problem.
    - **The reading.** `positions::resync_reading(report, inst, landed, registry, fills)` turns an
      applied resync's check of a market into a `Reading` (0155 item 7's follow-up):
      - `Agrees` gives the venue's position on both sides;
      - `Desync` with a ledger gives the venue's position and fbc-oms's inventory as of the
        watermark;
      - `Stale`, `Unsettled`, a `Desync` whose inventory fits no lot count, or no check of the
        market gives an unread reading saying why, with `registry` as given;
      - `Reading::at` is `landed`.
    - **0094's condition (the owner's choice, below).** `positions::resync_disagreements` leaves
      out an on-demand report's `Desync` checks; its other checks and unsettled fills are listed as
      before. A consumer judges each such `Desync` through `PositionWatch`: it asks the next
      on-demand resync at the watch's `ReadAgainAt`, and a verdict that persists is 0094's stop.
      Every epoch's own resync keeps 0094's stop at once.
    - The link starts no resync of its own: `LadderPass::resync_wanted` is now something the
      consumer can answer with one.
11. **Where earlier records change.**
    - **0014:** `ExecEvent::ResyncFailed`, and item 2's contract for a call of `resync` after an
      epoch's first `ResyncEnd`.
    - **0055:** later resyncs may now come mid-epoch. An on-demand snapshot's rows of held orders
      set no price, total or ordering key (item 9), where "every resync applies its orders ... as
      order updates".
    - **0057:** `ExecOrders` takes a request that is not a command (item 1).
    - **0058:** "the resync, once authenticated, every epoch" becomes one resync per epoch, which
      the gate waits for and whose refused reads end the epoch, plus on-demand ones that hold
      nothing (items 3 to 7). Its gate is as written.
    - **0073 item 2:** "the resync" that keeps the reserve is the epoch's own. An on-demand one is
      charged as item 1 charges a control command.
    - **0080:** "the epoch's resync" whose rows make an order unprotected, and "while a resync
      runs", are the epoch's own.
    - **0094's condition:** for an on-demand snapshot, a disagreement stops the session once the
      re-read disagrees too (item 10).
    - **0108:** an on-demand snapshot is a later resync, kept one in flight (item 5).
    - **0138 item 3 (b):** an on-demand resync's context is told apart, and its write read as item
      3 (d) reads the arm's (item 8).
    - **0155 items 2 and 7:** the link's sixth entry point, the reading, and
      `resync_disagreements` (item 10).
    - **0157 item 8:** for an on-demand snapshot, the consumer's resync bound covers the time from
      its context's `mono` to the `Registry::resync_on_demand` call. That is the deadline and the
      turn under way when it passes, which the bound item 8 sizes already covers. It also covers
      a drain's bound, for an answer the drain hands on (0169).
    - **0165 item 5:** fbc-live's `requested_at` for an on-demand snapshot is its asked `at`.
    - **0165 item 7:** a consumer on Paradex applies an on-demand snapshot at its asked time, with
      no view. Every other snapshot keeps "no later than its live report".
    - **0165 item 8:** `AccountView::From(at)` speaks of an epoch's own resync.
    - **0165 item 9:** "meets item 4 first" binds a resync that would view the account. One that
      views nothing, as here, comes before item 4 holds. The way back on Paradex still waits for
      item 9's record.
    - **0169:** item 7's request and answer in a drain.

## What the owner decides

Approving this text (0149) approves items 1 to 11 and the recommended option of each choice
below, which the Decision states. Another option changes the items named.

- **0058's gate during an on-demand resync (item 4).**
  - (a) Not held. Recommended.
    - Holding places removes neither of the compare's limits mid-epoch: orders resting fill
      either way, and an amend sent before the ask can still be confirmed during the read.
    - The epoch's own resync already re-read the venue.
    - Every hold costs quoting time, up to the resync's deadline, each time the consumer reads its
      positions.
    - What (a) leaves: a place sent in the read's window is not judged against an orphan or a
      0158 sighting that the read then registers. That is no worse than not reading.
  - (b) Held, from its ask to its `ResyncEnd`, its `ResyncFailed`, its `Unwritten` or its epoch's
    end.
    - Every place, batch of places and amend is `NotSent(Disconnected)`, counted in
      `unready_refusals`, and `may_place` reads false. Cancels and control commands still go.
    - A fill on a place sent in the read's window becomes rarer, not gone.
    - It needs FBC-rqz0's acceptance criterion ("no place refused that 0058 would not refuse")
      amended.
- **QFEX (item 2).**
  - (a) `Unsupported` in every mode now, and a ticket filed for QFEX's codec to serve it, blocking
    FBC-i6v1. Recommended: under `production_supervised` fence (b) would end the session's only
    epoch (0166 rule (a)), and with no mode 0164 item 8's forgetting needs a QFEX record of its
    own.
  - (b) This ticket also makes QFEX's codec with no mode serve it, with 0164 item 8 forgetting
    only orders placed before the request, while `production_supervised` stays `Unsupported`.
    That needs an amendment of 0164 here, and no capture shows a mid-epoch read.
- **A failed on-demand read (items 2 and 6).**
  - (a) It ends the request with `ExecEvent::ResyncFailed`, and the epoch goes on. The deadline
    ends the epoch only for a read still unanswered at it. Recommended.
    - A consumer's position read that meets a provider's refusal, an error status or a timeout
      costs no reconnect.
    - The failure is decoded from the journaled result, so decoder replay hands it on as live.
    - The cost is a new `ExecEvent` variant, which every exhaustive match on `ExecEvent` names.
  - (b) No new event. A failed read ends the epoch as a failed resync read does today: Paradex
    asks a reconnect with a close frame and a fresh login (`drop_resync`), and the toy's REST
    variant asks no retry for it, so its deadline ends the epoch. An unanswered read ends it at
    the deadline.
    - On Paradex each such end lets cancel-on-disconnect take the orders placed on the
      connection. 0094's runs saw it cancel at a graceful close; Paradex's page names only an
      unexpected disconnect (0160). Otherwise the next epoch's resync finds those orders
      unprotected (0080).
    - Places are held until that resync ends.
- **An on-demand snapshot's `Desync` and 0094's condition (item 10).**
  - (a) Judged as the consumer's own read is under FBC-hpg6: `resync_disagreements` leaves on-demand
    `Desync` checks out, and `PositionWatch` reads once more after the consumer's wait. A
    disagreement stops the session once the re-read disagrees too. Recommended.
    - One reading cannot tell a Paradex fill that raced the read, or a lagging `GET /positions`,
      from a real disagreement (Context).
    - 0094's own gating put the consumer's read under this rule, and the on-demand resync takes
      that read's place (0155 item 7).
    - 0094's falsifier is itself a `Desync` that does not clear by the next resync.
  - (b) Stop at once, as 0094 says of every resync: `resync_disagreements` lists every check, and a
    consumer on Paradex stops on the first on-demand `Desync`. While orders rest and fill, that
    stop can follow a fill that only raced the read.

On 2026-12-07, in the main session's chat, asked "Take all 11 recommended record choices?" of the
eleven choices put to the owner that day for FBC-mfcm, FBC-s3p2, FBC-zsfz and FBC-rqz0, the owner
answered, quoted exactly: "Yes, all recommended". The owner chose (a) for each of the four choices.

## Alternatives

- **A `ControlCommand` or a new `VenueCommand::Resync`:** rejected. Every codec's `encode` would
  have to refuse or encode it, and every match on `VenueCommand` would change. A command's
  contract (one outcome naming its request, a deadline in the request table) does not fit a read
  answered by `Resync*` events.
- **Merging a second request into the one running:** rejected (item 5).
- **Charging it at its label, Safety, as the epoch's own resync is:** rejected. A read the consumer
  asks at its own pace would take from the reserve that cancels need (0073).
- **Ending the epoch when the buckets refuse its reads, as `together` does for the epoch's own:**
  rejected. A consumer reading its positions while the Normal part is full would reconnect,
  re-arm and hold places for a read. Item 2 (f) makes the codec's leftover harmless.
- **Holding its reads until the buckets admit them:** not taken. It needs a new held-write path
  and wake in the session's turn, and the deadline would end the epoch while Normal traffic keeps
  the room full.
- **Abandoning the request at the deadline and keeping the epoch:** rejected. The deadline's
  firing calls no codec and takes no stamp, so the journal would not hold where it fell. Decoder
  replay could then not tell an answer the live link refused as late from one in time, and would
  apply what live did not. A `ResyncFailed` decoded from a journaled result has no such gap.
- **Answering a failed read with an empty snapshot:** rejected. fbc-oms would apply it as no open
  order and flat positions: a `Desync` on every market holding a position, and an absence toward
  Lost for every order on the ladder.
- **A method `ExecCodec::resync_on_demand`:** not taken. Each `Native` codec tells an on-demand
  call by its own state (a `ResyncEnd` already pushed on the connection), so decoder replay, which
  calls `resync`, reproduces it with nothing more reaching the codec.
- **Telling the handler `Asked` before the reads are written:** not taken. Records the handler
  writes in that call (its own annotations, a backpressure refusal) would come between the context
  and the write, which decoder replay reads by (item 8).
- **fbc-live keeping the authentication as its `requested_at`:** rejected (Context). It degrades
  the compare and the seed's log, and makes an on-demand snapshot in the seed's epoch no evidence
  of orphans.
- **Letting an on-demand snapshot view the account where 0165 item 1 holds:** not taken.
  - On Paradex it would bring back the instrument cancel-all before 0165 item 4 holds.
  - Elsewhere the epoch's own resync already views (zero bound), or QFEX declares no cancel-all.
  - 0165 item 9's record decides it.
- **Re-reporting the stream live at each ask, so that the view's rule refuses it:** rejected. It
  says the stream came live when nothing changed, and voids every instrument cancel-all built
  before it on a zero-bound venue (0165 item 3).
- **No capability, every codec asked:** rejected. QFEX's fence (b) would end a supervised epoch,
  and 0003 makes a behaviour the caps cannot express a new mandatory field.
- **Applying an on-demand row's price, total and key, as `resync` does:** rejected (Context). A row
  read before an amend can lower the resting exposure counted, and a venue-less key unties the
  order's later updates.
- **A `Note` variant, or a field of `Note::Resynced`, for an on-demand snapshot:** not taken. The
  report carries it (`ResyncReport::on_demand`), and every literal of that report takes
  `..ResyncReport::default()`, so no consumer's match or literal changes.
- **The position read as an adapter's `HttpPlan`, or the consumer's own login:** rejected by
  0155's Alternatives.

## Consequences

- **The API.**
  - fbc-core: `OrderCaps::resync_on_demand`, set in every declaration and every test's caps,
    with a compile-fail case for its absence; `ExecEvent::ResyncFailed`, which every exhaustive
    match on `ExecEvent` names; and item 2's contract in `ExecCodec::resync`'s documentation.
  - fbc-runtime: `ExecOrders::resync` and `ResyncRefusal`; `ExecHandler::on_resync`, which does
    nothing by default; `OnDemandResync`; `ExecCounters::on_demand_resyncs`,
    `on_demand_unwritten` and `on_demand_timeouts`; and `ExecReplayCounters::on_demand_resyncs`.
    No configuration is added.
  - fbc-oms: `Registry::resync_on_demand`, `ResyncReport::on_demand`.
  - fbc-live: `Link::resync`, `Link::on_resync`, `Link::on_demand`, `OnDemand` and
    `positions::resync_reading`.
  - No journal record or format version changes.
- **What a consumer gets.** Its positions are read on the session's own login, compared at the
  snapshot's watermark, journaled and replayed. A handler that wraps `LinkHandler` hands
  `on_resync` on, or the link refuses its on-demand snapshots as problems.
- **Paradex.**
  - A failed or refused on-demand read ends that read alone. An undecodable answer asks a
    reconnect, as today.
  - A read still unanswered at the deadline ends the epoch as a drop with no close frame.
    Paradex's cancel-on-disconnect then cancels the orders placed on the connection, as on
    0094's dropped sockets, and places wait for the next epoch's resync.
  - `paradex.rest.timeout` below the deadline makes a hanging read fail first.
  - No on-demand resync views the account, so no `order.cancel_all` is sent (0165 item 7).
  - An on-demand resync can lift 0158's sightings and seed a market that a `without_cid` order
    kept unseeded (0154), without a reconnect.
- **The ladder.** Each on-demand snapshot is one more snapshot to 0005's ladder, so a consumer
  that asks often reaches `absent_snapshots` sooner. It counts no absence within `absence_settle`
  of an order's send (0109). Mid-epoch it counts one while the connection that carried the order
  is still open, so the consumer's settle also covers the time from a send to the venue's receipt
  on a live connection, which 0109's lag excludes.
- **The journal.** Each on-demand resync's answers take the journal's room under Safety at the
  consumer's pace, as 0078 has every answer an order-entry session receives. A Normal gap that
  drops its context leaves decoder replay that call unmade, as 0138 has it for the epoch's own.
- **QFEX.** Unchanged. `ExecOrders::resync` is refused `Unsupported` before any codec is called, so
  fence (b) is never met mid-epoch, and 0166 rule (c) still stands in for FBC-rqz0 on QFEX.
- **SimVenue.** Its codec's resync replaces one unanswered, and the older one's answer is ignored
  as an earlier connection's is.
- **Tickets filed with this record:** QFEX's codec serving an on-demand resync (the owner's choice
  (a)), blocking FBC-i6v1; and a conformance-suite check that an adapter declaring `Native` meets
  item 2 on the stub.
- **Proof.**
  - `crates/fbc-runtime/tests/exec_on_demand_resync.rs`, on the conformance toy:
    - a resync asked mid-epoch, written on the epoch's own connection after a cancel submitted
      with it, with no new authentication;
    - a place, an amend and a batch sent while it runs, with `unready_refusals` unchanged and
      nothing taken from the outbound bound or the in-flight table;
    - its answer applied by an fbc-oms registry through `resync_on_demand` at its asked `at` and
      compared at its watermark: a fill before the ask folded, one after it timed by the
      watermark counted, and one timed after the watermark a `Desync` with the inventory
      unchanged;
    - its rows releasing no unprotected order;
    - each refusal, `Unwritten` with the reserve intact, `RateBudget` after it and for good when
      the reads never fit;
    - a `ResyncFailed` keeping the epoch, and the deadline ending it;
    - a stop and an epoch's end before the answer;
    - the journal replayed by `ExecReplay` handing on the same `Asked` and `Unwritten`.
  - `crates/fbc-oms/tests/resync.rs` and `tests/view_restore.rs`'s oracle: it views nothing; a row
    keeps the amended total; an amend confirmed after a row; a delayed older update still stale.
  - `crates/fbc-live/tests/on_demand_resync.rs` and `tests/positions.rs`: the link's request time,
    no view on a non-zero bound, a snapshot with no ask refused, a `ResyncFailed`, a replayed link
    applying the same snapshot, and the reading and its re-read.
  - The conformance toy's `tests/toy_answers.rs` and `tests/toy_rest_resync.rs`, and its caps
    audit.
  - Paradex's `tests/exec_read_only.rs`, `tests/rehearsal.rs` (two reads with the session's token,
    no second login, no `order.cancel_all`, a failed read keeping the epoch) and
    `tests/exec_caps.rs`.
  - QFEX's `tests/probe_mode.rs`, `tests/supervised.rs` and `tests/supervised_session.rs`
    (`Unsupported`, nothing written).
  - fbc-sim's replacement test.

## What would show this was wrong

- Under option (a) of the gate, a place or amend refused `NotSent(Disconnected)` by the gate
  (`unready_refusals` moving) while an on-demand resync ran on an epoch that placed before it.
- Two resyncs in flight on one session, or an on-demand snapshot applied with a `requested_at`
  other than its ask's `mono` or a watermark other than its ask's `wall`.
- An instrument cancel-all built on a view an on-demand resync restored.
- An order's price, total or last applied key moved by an on-demand row, or an amend left
  unconfirmed by the stream's confirmation after one.
- On Paradex, an on-demand snapshot's `Desync` that persists through the re-read once every fill
  has arrived, with nothing filled between a watermark and its read (0094's falsifier).
- On a venue declaring `Native`, a failed on-demand read that ends its epoch, an answer to a
  failed or replaced read taken as a later read's or counted as a decode error, an on-demand
  resync written and answered that never ends, or a codec unable to serve the next one after an
  `Unwritten` or a `ResyncFailed`.
- Decoder replay handing `Asked` or `Unwritten` at another place or with other values than live,
  or none where live handed one, outside a journal gap.
