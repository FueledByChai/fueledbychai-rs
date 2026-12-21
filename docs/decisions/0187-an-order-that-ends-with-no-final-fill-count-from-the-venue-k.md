# 0187 — An order that ends with no final fill count from the venue keeps what it may have filled unheard on the inventory cap until the venue states its fill, augmenting 0005, 0157 and 0158

Status: accepted
Date: 2026-12-20

## Context

FBC-zx23. Three endings tell the registry that an order of ours no longer rests without telling it
how much of the order filled:

- **Lost by absence** (0005's Unknown ladder, 0109): trustworthy snapshots taken long enough after
  the order was sent leave it out the configured number of times in a row.
- **Lost by a tombstone refused** because the order had already ended.
- **Canceled by a tombstone accepted.**

0157 item 3 keeps all three records (3a and 3b), and says of the accepted tombstone that "such an
end carries no final cumulative fill from the venue". A snapshot row, a query answer or an order
event that ends an order carries the venue's cumulative fill, which `OrderRecord::exposure` keeps
counting until the fill events arrive. These three carry none, so the order's exposure drops to
what the venue had already reported.

That is unsafe when a fill of the order was never heard. The ticket's case:

1. Our order rests, and a cancel of it goes unanswered, so it is on the ladder.
2. The WebSocket dies, and the silence window (0160) has not ended the epoch yet.
3. The order fills, and nobody hears the fill.
4. An on-demand resync (0171), read over REST, leaves the order out long after the settle and the
   lag bound, so it ends Lost.
5. Its exposure is now zero and the inventory does not hold the fill. A place the inventory cap
   should refuse is admitted until the fill is heard, if it ever is.

A scratch test on fbc-oms's helpers showed it: a buy of 11 filled unheard ends Lost, then a place
of 50 is admitted under an inventory cap of 50, so the true worst case is 61. The same snapshot's
position check reported the `Desync`.

The ticket offered three rules for when an absence may count:

- (a) only on a market whose position check in the same snapshot agrees;
- (b) for an on-demand snapshot, only once the private stream has been heard again;
- (c) never from an on-demand snapshot.

None of them is enough on the venues we have:

- Paradex, QFEX and Monaco all read open orders and positions as separate requests
  (`SnapshotReads::Separate`, 0095). A fill can land between the two reads.
- More generally, a position check compares net positions. A fill heard but not yet in the venue's
  position, or one in the venue's position but not yet heard, can offset the missing fill and make
  the check agree. Quoters trade in equal sizes, so this is not rare. The review of this record's
  first draft ran three such sequences.
- (b) and (c) leave an epoch's own resync free to end the order Lost. No venue we have replays
  fills on reconnect (`replays_fills_on_reconnect` is false on all three), and Paradex's resync
  reads no trades, so on Paradex the fill is never heard at all.
- None of them covers the two tombstone endings, where a fill may have raced the cancel (0080).

What is unknown is how much the order filled, not whether it still rests. Only the venue can say
that for one order.

Today the gap is open only on Paradex. It is the one venue whose snapshot is trusted
mid-session, that serves an on-demand resync, and that can tombstone, because its cancel can name
a client id. Paradex's live run is parked.

QFEX's sessions start their registry over with each epoch (0166, 0175), and QFEX cancels by venue
id only. Monaco's snapshot is not trusted until FBC-u93h measures its lag, and Monaco also cancels
by venue id only. So neither can end an order Lost today, but Monaco will once its snapshot is
trusted.

## Decision

1. **What it may have filled stays counted.** An order that ends in one of the three ways above is
   *kept*. While kept, its exposure (`OrderRecord::exposure`) counts the most the venue could have
   filled less the fills counted, as a resting order's exposure does: the larger of its largest
   total and the venue's cumulative fill, plus the wire quantity of any remaining-quantity amend
   not settled, less `cum_fills`. Its resting quantity is zero, as for any ended order, so the
   resting cap is freed: the venue no longer holds it. Every sum that reads exposure keeps
   counting it: the inventory cap, Exit's admission (0063 rule 4), the planner's sizing of an
   unflagged crossing order (0156 item 3) and the orphan suppression. The room the planner gives a
   reduce-only order it emulates, or one carrying the venue's flag (0106, 0110), counts a kept
   order on the reducing order's side as fills that may have happened, as it counts fills reported
   and not yet heard.

2. **What releases it.** A kept order is released, and then keeps only what the venue reported
   (`cum_venue − cum_fills`, as any other ended order), when either of these happens:
   - **The venue states its fill.** The answer to a query of the order (the Unknown ladder's query,
     item 4) shows it ended, filled, canceled, rejected or expired, with its cumulative fill. That
     fill raises `cum_venue`, and the order's ending does not change. An answer that shows the
     order open, does not find it, or names another order releases nothing.
   - **Its fills reach its total.** The fills counted, or the venue's cumulative fill as the order
     ended or as a later fill or query answer states it, reach the most it could have filled, so
     nothing more of it can fill. An order event after the ending changes nothing, as before.

   No position check, snapshot or time releases a kept order, and nothing else does, but 0108's
   registration: a resync that shows an order ended Lost open again registers it as a live order
   of ours, which counts its whole total on both caps. A fill heard later counts once on the
   inventory through the ledger (0005's I3) and takes the same amount off what is kept, so the
   worst case does not change until the release.

3. **The stamp.** A tombstone's ending is stamped with the `now` of the `Registry::on_outcome`
   call that applies its answer. A Lost by absence is stamped at the first Unknown-ladder pass
   (`Registry::ladder`) at or after the resync that ended it, with that pass's `now`, since the
   call that applies a resync is given no time.

4. **The ladder asks the venue.** A ladder pass plans a query (`LadderPlan::queries`) of each kept
   order, by a reference its venue's `query_refs` declare and the order has:
   - the first once its stamp is at least the venue's snapshot lag bound (0109) before `now`, so
     that the query is not spent before the venue's records are likely to show the end. Nothing
     rests on that timing: an answer that still shows the order open, or does not find it,
     releases nothing;
   - then again each `max_unknown` (the ladder's tombstone interval) after the last one was
     planned, while it stays kept;
   - never while one of its queries is awaited. A query still unanswered the ladder's intent
     timeout after it was planned is given up, as the ladder gives up its own, and releases
     nothing.
   - by the order's client id alone when the venue's amend may move its venue id
     (`AmendCaps::keeps_venue_id` false) and, as it ended, an amend of it was unanswered or one
     confirmed named no new venue id, since the venue id it held may name a leg the amend
     retired; none when the venue's `query_refs` name no client id. For such an order an answer
     showing it ended under a venue id it held releases nothing but by its count, since that may
     be a retired leg: only one under another venue id, no other order of ours holds, releases
     it. Where the venue never applied the amend, the order then stays kept until a restart.

   Only a query reported sent while one the pass planned for the kept order waits to be
   reported is taken as one, and the registry tells the order's queries apart by the order of
   their reports alone. A query of the order planned before it ended and reported sent before a
   pass plans its kept query is recorded nowhere, and its answer releases nothing. Reported
   after that plan and before the kept query's own report, it is taken as the kept query: its
   answer, the venue's own statement of the order, is judged as the kept query's would be, and
   the kept query, reported next, is recorded nowhere. A consumer that reports each query in the
   pass that planned it, as fbc-live's `Link` does, never meets that case.

   Whatever an answer naming the order shows, its venue id names the order from then on, as a
   fill's does (0158 item 4's rule on an order ended Lost unchanged), so a later fill naming only
   that id counts on the order and toward releasing it.

   The consumer sends each and records it with `Registry::query_sent`, and the answer and outcome
   go to `Registry::on_query_answer` and `Registry::on_query_outcome`, as for an order on the
   ladder. An order the venue cannot be asked about (a venue that queries by venue id only, for an
   order that never had one) is never queried, and stays kept until a fill reaches its total or the
   process ends.

5. **The consumer can see it.** `Registry::held_unheard` names each kept order with its market,
   side and the quantity it keeps beyond what the venue reported, so a consumer can show why a
   side's headroom is smaller. An order whose kept quantity has fallen to zero is released and not
   named.

6. **What it amends and augments.**
   - **0005:** Lost still means the order no longer rests, but no longer that nothing of it may have
     filled.
   - **0157 item 3d:** its reason that a ladder query's answer "applies nothing" to an ended order
     no longer holds for a kept order, whose query item 4 plans and whose answer releases it. 3a
     and 3b already keep these records, so retention changes nothing.
   - **0158 item 1:** "counts on neither cap" holds of the resting cap alone while an order ended
     Lost is kept. The rule 0158 sets is unchanged.
   - The ladder ends orders Lost exactly as 0005 and 0109 say, on the same absences and tombstone
     answers, and `Registry::lost` counts them as before. Resyncs, the position check, fills and
     orphans are otherwise unchanged.

## Alternatives

- **(a) An absence counts only where the same snapshot's position check agrees:** not taken. The
  net position can agree while the order's fill is missing, as the Context says. It also leaves
  both tombstone endings open.
- **(b) An on-demand absence counts only once the private stream has been heard again after the
  snapshot's watermark plus the lag bound:** not taken. fbc-oms is told when the stream is
  authenticated, not each frame it hears. An epoch's own resync after a reconnect would still end
  the order Lost on a venue that never replays its fills, and the tombstones stay open.
- **(c) No absence counts from an on-demand snapshot:** not taken, for the same two reasons. It
  also keeps an order that really ended resting on both caps until the epoch ends.
- **Release on an agreeing position check requested the lag bound after the stamp:** this
  record's first draft, which the owner chose and then replaced. Any fill counted and not yet in
  the venue's position, or there and not yet heard, can offset the kept order's fill, so an
  agreement proves nothing about that order. Narrowing it to quiet markets with no fill near the
  request still leaves a fill executed before the read and heard after the snapshot is applied.
- **Keep it until the process ends, with no release:** not taken. Every lost order would shrink
  its side's headroom for the rest of a run that may last weeks, where Paradex can be asked.

## Consequences

- The ticket's case is closed on every venue and either read mode. The order ends Lost and frees
  the resting cap, but a place the inventory cap would refuse with the unheard fill counted is
  refused until the venue states the order's fill or the fill is heard.
- On Paradex, whose query names an order by our client id, a kept order is asked about 6 s after
  its stamp, and released by the answer: one REST read an order.
- On QFEX and Monaco, which query by venue id only, a kept order that never had a venue id (a place
  never acknowledged) stays kept until a restart, which re-reads the venue. So does any kept order
  on a venue that declares no query reference, and one the venue answers it does not know (a place
  that never reached it, on Paradex too): a venue's not knowing an order is not read as a fill of
  zero, since its records may lag or forget.
- The consumer must keep running the ladder pass while `held_unheard` names an order, even with no
  order on the ladder, and send the queries it plans. A consumer that runs no pass never stamps or
  asks about an absence, and keeps it for the process's life, which is safe.
- A kept order the venue's answer shows open may still rest. It releases nothing, and the ladder
  asks again each `max_unknown`. 0108's handling of an order ended Lost that a resync shows open is
  unchanged.
- Proof, in `crates/fbc-oms/tests/`:
  - each of the three endings, filled unheard, still refuses a place the inventory cap would
    refuse with the fill counted, after an on-demand snapshot and after an epoch's own;
  - an agreeing position check, made to agree by an offsetting fill, releases nothing;
  - a query answer showing the order ended releases it and keeps the fill it states, and one
    showing it open, not finding it or naming another order does not;
  - the ladder plans its query the lag bound after the stamp and not sooner, again each
    `max_unknown`, never while one is awaited, and none where no reference names it;
  - the fill, heard before or after the release, counts once, and fills or a venue count that
    reach the order's total release it;
  - a fill naming only the venue id a query answer showed counts on the order, after an answer
    showing it ended or open, for a place never acknowledged and for an order whose venue id an
    amend may have moved, and fills reaching its total release it;
  - the room the planner gives an emulated reduce-only order, and an unflagged crossing order's
    size, count a kept order on their side.

## What would show this was wrong

- A place or amend admitted while the true worst case of its side, counting a fill of an ended
  order that was never heard, is past the inventory cap.
- A venue's answer showing an order ended with a cumulative fill below one the venue later reports
  for that order.
- A live session where kept orders the venue could be asked about block quoting on a side for long
  after the venue showed them ended.
