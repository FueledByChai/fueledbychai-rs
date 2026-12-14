# 0164 — With no probe mode, the QFEX resync reads missed fills one held order at a time by its venue id, ends its epoch on any sign that the filter or the paging was not honoured, and forgets an order once a finished resync has read it, amending 0132 item 5, 0147 items 2 and 3 and 0163

Status: accepted
Date: 2026-12-03

## Context

- **What 0132 item 5 reads.** The resync's third read is `get_user_trades`, paged from offset 0
  until a short page, from a start time.
  - The start time is the earlier of two times: the latest fill time the codec decoded, and the
    send time of the oldest order it placed and has not seen end.
  - A row naming an order the codec placed is pushed as a replayed fill. It is keyed by its
    `trade_id` and takes our side from the order. Any other row is counted and not pushed.
  - 0147 item 3 keeps an order that ended before a resync ended until a resync ends.
- **What QFEX production does.** FBC-9sk2's runs of 2026-11-30 and 2026-12-02 show it.
  - `get_user_trades` lists the account's earlier trades whatever `start_ts` says (FBC-qc6y).
  - Its rows carry no `timestamp` and no `client_order_id`.
  - On each account, each of the 2 rows naming an order of ours, the taker IOC's and its
    flatten IOC's, carried a `trade_id` that a `fill_response` of ours carried, exactly
    (`fixtures/qfex/exec-recorded/places-production/`). That each matched its own order's fill
    was not checked.
  - Neither QFEX's pages nor any capture say in what order the rows come.
- **What that does to the codec.**
  - On production the read pages through the account's whole history. It runs at every resync
    once the codec holds an order it placed or has decoded any fill, of any order.
  - Each page is one round trip. So the read can pass the resync's deadline
    (`qfex.exec.resync_timeout`, and the session's `ResyncDeadline`). The epoch then ends, and
    the next resync repeats the read.
  - Every row on a symbol the spec table holds is decoded strictly. One historical row not as
    documented ends every epoch.
  - No guard stops the paging when a venue ignores the offset.
- **Where it matters.** The probe never ran this read on production. Each of its sessions
  resynced before any place, and the probe allows one connection attempt. FBC-aecm's codec with
  no probe mode (0163) reuses the read. 0163 item 5 leaves the read on production to FBC-cnyh's
  record or to this one. FBC-cnyh is to admit QFEX order entry with that codec.
- **What a replay does.** Every QFEX replay is untimed, so fbc-oms's ledger applies none
  (`Admission::Untimed`, 0132 item 5).
  - A replay of a fill the stream carried is a duplicate while the ledger holds its key.
  - A replay of a fill the stream missed is refused. That refusal is the consumer's alarm.
  - So the read moves no inventory and cannot count a fill twice. It names the missed fills.
- **What else shows a missed fill.**
  - Each resync's `GET /user/positions` pushes `ResyncPosition`s. On every seeded market, a
    hand-seeded one included, fbc-oms compares them with its inventory as of the watermark. It
    reports a difference (`PositionCheck::Desync`) and never writes over the inventory (0055).
    fbc-live's `resync_disagreements` lists it.
  - After the subscriptions, QFEX sent one `position_response` for each position row of the
    account (`arm-production/`), and one after each fill (`places-production/`). fbc-live's
    stream check compares the streamed position with the inventory.
  - A live `FILLED` and a `get_user_orders` row carry `quantity` and `quantity_remaining`,
    which the codec reads as the order's filled part. fbc-oms keeps it beside its own count of
    the order's fills, and the stream check compares the two (`fills_behind`).
  - None of these names a fill, and none shows missed fills on one market that net to zero.
  - An order that ended while the stream was down is on no page, and no later socket heard its
    `CANCELLED` (`drop-production/`).
- **What QFEX offers.** The get_user_trades page (read 2026-12-02) lists `limit`, `offset`,
  `order_id`, `start_ts` and `end_ts` as optional filters. Its example request carries `limit`,
  `offset` and `order_id` alone. It states no row order and no largest `limit`. No request with
  `order_id` has been sent to production.
- **A measured race.** On production an IOC's final `order_response`, `FILLED`, came before its
  `fill_response` (FBC-tfxk). Today an order that ends on an epoch whose resync has ended is
  forgotten at its end. A drop between those two frames would leave its fill read by no resync.
  The stream check and the next resync's positions comparison would still show the shortfall,
  but neither names the fill.

## Decision

This amends 0132 item 5's missed-fills read and 0147 items 2 and 3 for QFEX's codec with no
probe mode (`QfexExec::unprobed`), and amends 0163 items 2 and 5. It holds for the mode
FBC-cnyh's record admits, unless that record says otherwise. Under either probe mode, 0132 item
5 and 0147 stand as written. It supersedes nothing.

1. **What does not change.**
   - The resync call: the signed `GET /user/positions`, the first `get_user_orders` page, the
     codec's own deadline, and the nonces it asks for.
   - The `get_user_orders` paging and its guards.
   - One bracket, its watermark, and what is pushed in it, in the same order.
   - The resync ends no order and seeds no position (0055).
   - Every replay stays untimed (Context).
2. **What the codec keeps of each order it places.** The codec holds an order from its place
   until it forgets it: in its list of orders placed and not seen end, or in its list of ended
   orders kept for a resync (`placed`, `ended`). For each it keeps:
   - As today: its client id, instrument, side and send time, the opening it was sent on, and
     its venue id once an order update or a page row binds it.
   - Its quantity. The v1 scope refuses amends (0132), so the quantity is fixed.
   - The lots carried by the `fill_response`s naming its venue id, each `trade_id` counted once.
   - The trade ids of those `fill_response`s heard since the last resync that pushed
     `ResyncEnd`, each with the opening it was heard on.
   - The largest filled part, `quantity` less `quantity_remaining`, that a `FILLED` or
     `IOC_PARTIALLY_FILLED` `order_response` naming it carried. Production showed only
     `FILLED`, on whole fills.
     - A `CANCELLED` or `IOC_CANCELLED` is not read for it. No page says whether their
       `quantity_remaining` is what was left, and 0162 item 2 reads a `CANCELLED` only for
       whether a part filled, never for how much.
     - QFEX's order page says an IOC's remainder ends `CANCELLED`, after a `FILLED` that may
       state a partial fill.
3. **Owing.** An order whose end a live update shows stays held, whatever its epoch, while the
   lots its `fill_response`s carried fall short of the filled part item 2 keeps.
   - A later `fill_response` that makes up the shortfall releases it to 0147 item 3's rule.
   - Otherwise the first finished resync whose read of it began after it became owing forgets
     it (item 8).
   - This covers FBC-tfxk's race.
4. **The read list.** It is fixed when the `get_user_orders` pages end.
   - It holds every order the codec holds that has a venue id, in the order sent, once per venue
     id.
   - It holds no order placed on the current opening. None can be, since 0058 holds places until
     `ResyncEnd`.
   - An order with no venue id is counted and not read. Production's rows carry no client id,
     so no row could be matched to it.
   - An empty list reads no trades. The latest fill time starts no read.
5. **The request.** One page is in flight at a time, for one order at a time.
   - The frame is `{"type":"get_user_trades","params":{"limit":L,"offset":O,"order_id":"V"}}`.
   - `V` is the venue id the codec bound, written as its `cancel_order` writes it
     (`VenueOrderId`'s text, in a UUID's form).
   - It carries no `start_ts` and no `end_ts`.
   - `L` is `qfex.exec.page_size`. `O` starts at 0 and steps by `L`.
   - It is Safety traffic on the trade stream, charged 0.5 under `Query`, as today.
6. **Each row, in page order.**
   - Its `order_id` is read first. If it is absent or is not `V`, the epoch ends, counted.
     Nothing else of that row is decoded.
   - The row is then decoded as strictly as today. A row not as documented refuses the page.
   - A row whose symbol is not the order's instrument, held or not, ends the epoch. For these
     rows this narrows 0147 item 2, which leaves a row on a symbol the table does not hold out of
     the bracket and counts it.
   - Rows are deduplicated by `trade_id`. Each new row is pushed as today: a replayed fill,
     keyed by its `trade_id`, with our side and no venue time.
   - If the rows' lots together pass the order's quantity, the epoch ends.
7. **Each order's paging.**
   - A page shorter than `L`, an empty one included, ends that order's read.
   - Every trade id item 2 keeps for the order from an earlier opening must then be among its
     rows. If one is missing, the epoch ends, counted.
   - A full page asks the next offset. A full page that adds no new `trade_id` ends the epoch.
   - Each row is at least one size step, so an order's rows fill at most `floor(q / L) + 1`
     pages, `q` its quantity in size steps. Asking past that, or past `u32`'s offsets, ends the
     epoch.
   - An err answering a page settles nothing (0134 item 5). The codec's deadline then ends the
     epoch.
   - When the last order's read ends, the bracket is pushed.
8. **Forgetting.** When a resync pushes `ResyncEnd`, the codec forgets every order it holds but
   two kinds: those its `get_user_orders` pages listed open, and an owing order that no read of
   this resync began after it became owing.
   - That includes the ended orders, as 0147 item 3 has it, and every other owing one.
   - It includes every order the pages did not list: those on the read list, whose trades that
     resync read, and those with no venue id, which no row could match (item 4).
   - A page's absence ends no order (0055). Here it only stops later reads of the order.
   - An order a page listed stays held, and each later resync reads it while it is held.
   - The trade ids item 2 keeps are cleared for every order.
   - A resync that does not finish forgets nothing.
   - Forgetting is the codec's bookkeeping. It pushes nothing and ends no order in fbc-oms.
9. **The bound.** One resync asks at most the sum, over its read list, of `floor(q / L) + 1`
   trades pages. Neither the account's history nor its row order enters that sum.
   - While resyncs fail to finish, no place goes out (0058), so the list does not grow.
   - The consumer sizes `qfex.exec.resync_timeout` and its `ResyncDeadline` to cover one round
     trip per request: the positions read, the orders pages and these pages.
10. **0163, amended.**
    - Item 2: the codec with no probe mode acts as the `preprod_probe` codec does, except for
      the trades read and the orders it holds, which this record decides.
    - Item 5: this record decides the resync's trades read on production. FBC-cnyh's record
      still decides the origins, the caps and the snapshot source.
    - 0163's falsifier on the two codecs answering alike reads the same way: it excepts the
      trades read and the orders the codec holds.
11. **Admission waits for a capture.** FBC-cnyh's record admits this read on production only
    once an owner-run, read-only capture has sent exactly item 5's request on a socket that
    never arms. It places nothing, so it makes no fill, and it keeps no id past the run. For
    each named account it must show:
    - no row of another order on a page asked by `order_id`;
    - for each order a whole read of the account's history lists, up to a number the run sets,
      the same trade ids asked by `order_id` as that read listed;
    - at a page size of 1, on an order that read lists with at least two rows, each next offset
      giving a row no page before it gave. Where no order has two rows, the capture says so, and
      FBC-cnyh's record says whether it admits the read without it;
    - an id never placed giving an empty page;
    - the answer's envelope, and the most rows QFEX returned on one page beside the `limit`
      asked, since a page cut below its `limit` would read as an order's last.
12. **No wait before the read.** How long QFEX's history takes to list a fill after its
    `fill_response` is unmeasured. Item 11's capture makes no fill, so it cannot measure it, and
    FBC-cnyh's record makes no run of its own. The read waits for nothing.
    - A fill the history lists only after its order's read is not replayed.
    - The position it moved still shows in the next resync's positions comparison and in the
      position stream (Context), unless missed fills on one market net to zero.
    - A later record may add a wait, on the lag measured by a run that places and fills.

## Alternatives

- **End the read at a page holding no trade of ours** (the ticket's first example): rejected.
  QFEX documents no row order, and no capture shows one. If the rows came oldest first, the read
  would stop at page 0 and miss every row of ours, with no sign.
- **Page the whole history, stopping once two trades heard live are found in turn, or at a
  quantity-derived cap:** rejected. It is complete only if the rows of an instrument come
  newest first, which nothing shows. A cut read would push `ResyncEnd` with fills unread and
  forget their orders. It still decodes many pages of other orders' rows strictly.
- **A required page budget, with an unfiltered scan when the filter is ignored:** not taken. The
  scan grows with the history. Over a long one it ends every epoch, and offsets that shift during
  it could skip rows unseen. A budget adds a key and only a second way to fail.
- **`GET /user/historic-orders` as the bound:** not taken.
  - It honours its `start` filter but keeps only the latest 1000 orders (FBC-qc6y).
  - It lists an ended order late. Its reads listed ours within 2 to 53 s of their start on
    2026-12-02. On 2026-11-30 they listed two within about 160 s, one still unlisted at least
    13 s after its cancel (FBC-wwoo). The lag from an order's end is unmeasured, so at a resync
    it cannot name the orders ended in the gap.
  - It gives filled quantities, not keyed fills. A second signed read in one resync changes
    `src/auth`, a review path (0009).
  - It stays 0132's fourth read for missed ends, under a later record.
- **REST `GET /user/trade` by `exchange_order_id`:** not taken. Production has never been asked
  it, nothing shows that its `id` is the fills' `trade_id`, and each page needs a signature that
  a frame's answer cannot make.
- **Keep `start_ts`, or add `end_ts`:** rejected. Production listed earlier trades whatever
  `start_ts` said (FBC-qc6y), and `end_ts` is unmeasured.
- **The same read under the probe modes:** not taken. Their tests pin today's frames, and their
  sessions resync before any place, with one attempt. The probe reads its own evidence.
- **Replay no trade heard live:** not taken. 0132 item 5 leaves the overlap to the ledger, and
  the read stays a superset of what the stream missed.
- **A wait before the read, or a second read from a timer after `ResyncEnd`:** not taken. The
  lag is unmeasured, and nothing planned measures it (item 12). A wait keeps the account out of
  the market after every reconnect with orders held. A timer's read would push replays outside
  the bracket 0132 item 5 makes. What a late listing leaves unreplayed still shows in the
  positions comparison and the position stream.

## Consequences

- The codec with no probe mode reads trades only for orders it holds with a venue id. A fill of
  another order starts no read, and no row of another order is decoded.
- A resync's cost follows the held orders' quantities, never the account's history.
- Each departure from the documented filter or paging that a page shows ends the epoch, and is
  counted. If QFEX ignores `order_id`, the codec places nothing after its first reconnect with
  an order held. A restart clears the held orders, since a new codec holds none.
- If the read list needs more round trips than the deadlines allow, every epoch ends at its
  deadline and nothing places until a restart. The consumer's sizing (item 9) prevents that.
- If the history lists a fill only after its order's read, the fill is not replayed (item 12).
  - For an order with a fill heard on an earlier opening, item 7's check ends the epoch only
    while that heard fill is itself unlisted. A gap fill made after it and listed only after
    the read passes item 7, as it does for any other order.
  - Otherwise the fill is not named. The next resync's positions comparison and the position
    stream show the position it moved, unless missed fills on one market net to zero. An
    order's filled part helps only while the order is open.
  - If the history lags its fills as it lags ended orders (FBC-wwoo), item 7's check ends every
    epoch that reconnects within that lag of a fill heard live on a held order. Nothing places
    until the history lists that fill, and the consumer's reconnect pacing must allow the
    attempts.
- An order of ours still resting that a resync's pages omit, as an untrustworthy page may
  (0055), is forgotten at that resync's `ResyncEnd`, where today's codec keeps it until an
  update shows it ended. A fill it takes in a later gap is then read by no resync. The positions
  comparison and the position stream show the shortfall, not the fill.
- An order held across several resyncs has its trades replayed at each. Once the ledger forgets
  a fill heard live, its replay is refused as untimed: a false alarm. The consumer sets its
  ledger's age above the time its orders rest, as the probe does under 0132 item 5.
- A held order that fills during its own read can shift its rows. A full page may then repeat
  one and end the epoch, costing a reconnect.
- Items 2, 3, 6 and 7 take an order's quantity as fixed. A record that admits amends on QFEX
  revisits them.
- These gaps stay as they are today:
  - a place no reply bound to a venue id;
  - a session rebuilt over one registry, whose new codec holds none of the old orders;
  - an order ended while the stream was down, which fbc-oms still counts as resting (0132).
- Under either probe mode the read is unchanged. A probe session that resynced after a place on
  production would still page the whole history.
- FBC-aecm's parity test in `tests/unprobed.rs` holds the two codecs alike up to the second
  epoch's orders page, and this record's read after it.
- A new owner-run, read-only ticket, blocking FBC-cnyh, makes item 11's capture with the codec's
  own builder of item 5's body. It places nothing and reports counts only.
- `src/exec/resync.rs` and `src/exec/mod.rs` in `fbc-venue-qfex` document the rule under this
  record's number. AGENTS.md's Layout sentence on the resync's `get_user_trades` read names this
  read for the codec with no probe mode.

## What would show this was wrong

- A page asked by `order_id` listing a row of another order, or missing a trade of that order
  that a whole read of the account's history lists.
- A fill of an order the codec held with a venue id, made while no connection was subscribed
  and listed before that order's read, missing from the bracket of that resync.
- An order forgotten at a `ResyncEnd` while it was resting, whose fill in a later gap no bracket
  replayed.
- A fill the read missed because of the history's lag that neither the next resync's positions
  comparison nor the position stream reported.
- A `FILLED` or `IOC_PARTIALLY_FILLED` stating more than the order's fills once every
  `fill_response` had come.
