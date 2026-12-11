# 0172 — In Exit, fbc-live's Exit path cancels each order of ours the planner does not hold that Exit's admission refuses as it rests, amending 0155 item 2 and augmenting 0057, 0058, 0078 item 4, 0080, 0168 item 6 and its Consequences, 0170 item 6 and its Consequences, and 0171 item 1

Status: accepted
Date: 2026-12-07

## Context

- **The gap (FBC-aaeu).** 0168 has the planner cancel, in Exit, each order it holds that Exit's
  admission refuses as it rests, and leaves the orders it does not hold to the consumer (0168 item
  6). They count on their side in Exit's admission (0063 rule 4). They also size the crossing
  intent: on a venue without the flag every order of ours on its side counts (0156 item 3), and on
  one with it each order counted reducing (0110 point 3). While they hold their side past the
  position's size, 0168 cancels every order the planner holds on that side and refuses its places
  and the crossing intent there (0168 item 6), so the owner's Flatten or Wind-down stalls; and each
  of them that Exit refuses as it rests can add to the position or fill past zero.
- **What already ends some of them.** Some orders the planner does not hold are already ended: by
  the link's Safety cancels, by the venue's cancel-on-disconnect, or by fbc-oms and fbc-live calls
  the consumer already makes:
  - **0080's Safety cancels.** On a venue whose cancel-on-disconnect arm is declared not to cover
    the orders already open (`covers_open_orders: false`: Paradex and the conformance toy), the
    link sends a Safety cancel of each order of ours the registry holds open that the resync of an
    epoch that sent an arm shows open. The session tells them (`ExecHandler::on_unprotected`) once
    that epoch places, in the session call that hands whichever comes last of the arm's acceptance
    and the resync's end, and the link's Safety cancels ask nothing of what is in flight. Those
    venues arm on every epoch (`rearm_on_reconnect: true`), so
    each reconnect cancels every order of ours its resync shows resting, the planner's and the
    consumer's own included, and the first resync after a restart does the same for the earlier
    run's orders it registers (0055).
  - **Cancel-on-disconnect.** Where the venue's protection is account-wide (QFEX, 0121), a
    disconnect the venue acts on cancels every order of the account, so a reconnect, or a process
    that ended that way, leaves none.
  - **Orphans (0108).** An order of ours a later resync shows on a market already seeded is
    registered as an orphan, and fbc-oms's `Registry::cancel_orphans` cancels it in every state
    when the consumer runs it. 0171 (FBC-rqz0) lets the consumer ask a resync mid-epoch on a venue
    that declares it (0171 item 2); it registers orders as `Registry::resync` does (0171 item 9):
    our orders shown on a market not yet seeded, which it seeds (0055), and orphans on a seeded
    one (0108 item 1: on a trustworthy snapshot, or on another only those a live sighting showed,
    never on a market the snapshot is no evidence on), an order ended Lost that a row shows open
    included. A market in Exit is seeded (0055: Start, Flatten and Wind-down are refused while the
    position is unknown, `ArmRefusal::PositionUnknown`).
  - **fbc-live's `Sweep`** (0155 item 5), when the consumer runs one at Start, after a reconnect
    or at Stop, cancels every order of ours the link holds live on the market, the planner's
    admitted exits included; and the kill switch's `Registry::cancel_everything` (0012) in Killed.
- **What nothing ends while the order connection stays up.**
  - **The consumer's own orders.** An order the consumer placed itself in this run that Exit
    refuses as it rests: one placed while the market was Quoting and unmarked, one placed without
    the venue's flag on a flag venue (0170 item 6: `Unflagged` when counted reducing, `Ordinary`
    otherwise), and one that a fill the counted exposure did not hold (0168's Context: a
    venue-initiated fill, an own fill of an order the registry does not track, a late fill of an
    ended order) left past the position.
  - **An earlier run's order after a restart,** where neither 0080 nor the venue's protection
    ended it (a venue whose arm covers open orders, a protection that did not fire, or none
    declared), when the owner's Flatten or Wind-down arms the market with no Start, so no sweep
    at Start runs (0013 rule 1).
  - **An orphan** in the window before the consumer's `cancel_orphans`.
- **What judges an order as it rests.** `Registry::exit_refuses(cid)`
  (`crates/fbc-oms/src/registry.rs`, `pub(crate)`) is 0168 item 1's judgement: the market in
  Exit, and 0063's rules on the order's mark (on a flag venue, 0170 item 1, the flag it was
  placed with alone, 0170 item 6), its own `OrderRecord::exposure` and every other order of ours
  on its side at its exposure. It does not look at whether the order is terminal: the planner
  calls it only on the orders its slots hold. It reads the registry as it stands, before
  `reap_dropped` applies a trip of the registry's markets to Cancel-only that came since (0139)
  and releases what commands and authorizations dropped since its last mutating call held (0084,
  0152); the planner's pass and its `on_fill` reap first. Nothing public reads it.
- **What the planner holds.** `ExecutionPlanner::order_at` and `crossing_order` name the order at
  one level or crossing intent; nothing says whether the planner holds a given order.
- **In flight.** A cancel is recorded on its order (`Intent::PendingCancel`) only once the session
  reports it sent (`OrderRecord::cancel_sent`). It stays so when the venue accepts it, until the
  order ends. Through an `Unknown` or `NotFound` answer, or an `AlreadyTerminal` one on an order
  from a snapshot, it stays after fbc-oms's Unknown ladder takes the order up (0005, I5; 0108 item 4
  for `AlreadyTerminal` on an order from a snapshot), until the order ends (its terminal event,
  trustworthy snapshots ending it Lost, or the ladder's tombstone accepted or refused as already
  ended) or the venue refuses the tombstone other than as already ended or not found. An
  `AlreadyTerminal` answer on another order leaves it until the order ends, and any other refusal of
  it clears it. A cancel the session reports not sent is never recorded, and leaves an earlier
  cancel's record as it was. A cancel-all records nothing on the orders it covers. The link knows
  each cancel it submitted before the session reports it, and which orders a cancel-all covered
  (`Coverage`, `crates/fbc-live/src/link.rs`).
- **A session's end.** A session's commands still waiting when its run returns, when the session is
  dropped, or when the shard host drops its run (0100 item 7) are dropped unreported (0057;
  `crates/fbc-runtime/src/exec_orders.rs`, `Shared::end`), but for the one ladder command the host
  keeps, which the host takes back (`Decide::withdrawn`, `Link::host_withdrew`, 0167 item 5). So the
  link holds each other such request with no report ever to come. A session's run future dropped off
  the shard host ends nothing at once: its orders end when the `ExecSession` is dropped, or at its
  next `run` or `set_journal` when the dropped run left an epoch open (0053, 0078 item 4;
  `crates/fbc-runtime/src/exec_session.rs`, `end_left_epoch`); until then `ExecOrders::ended` reads
  false, and a submission is queued and never reported. A session that drains reports each command
  waiting `NotSent(Disconnected)` at the drain's beginning, but not the host's kept command, which
  the host takes back, nor those a stop during that report leaves unreported (0169 item 5;
  `ExecSession::begin_drain`).
- **The shard host.** A consumer on fbc-runtime's shard host (0100) decides in `Decide::decide`,
  whose commands go on the `Ladder` and are submitted one at a time after it returns, each
  recorded in the link through `Decide::submitted` and `Link::host_submitted` (0167, FBC-0vjl).
  Between two ladder commands the host polls every member, so handlers run while a ladder goes
  out (0100 item 4). A command submitted directly through an `ExecOrders` from `decide` is not a
  ladder command and goes out with the next poll, ahead of the ladder's commands (0100's
  Consequences). One submitted from `Decide::submitted` is queued behind the ladder command just
  submitted on that session, and is taken before the host submits the next (0167 item 3).
- **Which market a fill moved.** FBC-l0y7 (PR #334) has the link name the markets a fill moved
  (`Link::markets_filled`, `Link::take_markets_filled`): a fill the registry counts, a
  venue-initiated one included; an order event raising the venue's cumulative fill on an order of
  ours, which may come before its fill event; and the answer to a query of the Unknown ladder
  raising it. A resync's rows name none, so the pass after `Note::Resynced` judges them. A
  consumer acting on the link runs `ExecutionPlanner::on_fill` on those markets (0168 item 2, 0106
  rule 6).
- **0155 item 2** says that, of fbc-live's pieces, only the link (a Safety cancel for each
  unprotected order of ours, 0080) and the sweep, once started, send cancels. The link also sends
  the Unknown ladder's tombstones, by client id through `Link::submit`, when the consumer runs
  `Link::ladder` (FBC-2cv0).
- **Who waits.** FBC-vvit (Paradex's 24/7 consumer) and the unattended QFEX admission (FBC-i6v1).

## Decision

This amends 0155 item 2 and augments 0057, 0058, 0078 item 4, 0080, 0168 item 6, 0168's
Consequences, 0170 item 6, 0170's Consequences and 0171 item 1, as item 9 says. It changes no rule
of fbc-oms's: the planner still never changes an order it does not hold (0065 rule 2), and an order
is judged as it rests as 0168 item 1 judges it, on 0063's rules, its mark on a flag venue read as
0170 item 6 says.

1. **What is ended.** On a market in Exit, every order of ours the account's registry holds, not
   terminal, that Exit's admission refuses as it rests, judged as 0168 item 1 judges it (each order
   against its side's total as Exit counts it, terminal orders' fills the inventory does not hold
   yet included; on a flag venue (0170 item 1), an order placed without the venue's flag refused
   (0170 item 6)), and that the planner that plans the market for the account (item 3) does not hold
   at a level or a crossing intent. Such an order is cancelled; one Exit's admission admits as it
   rests is left. An order not ours (another namespace's, non-canonical, or with no client id under
   a venue id no order of ours had; 0158) is never cancelled: it is not the registry's, and fbc-oms
   grants it no permit (0005, I4).
2. **The reads.** None sends anything, takes a lease or needs arming; `exit_refused_on` changes
   the registry only as `reap_dropped` changes it at any mutating call.
   - `Registry::exit_refused_on(&mut self, inst) -> Vec<(ClientOrderId, ExitRefusal)>`: first
     runs `reap_dropped`, as every mutating call does (it applies a trip to Cancel-only that came
     since, 0139, and releases what dropped commands and authorizations held), then lists every
     order of ours the registry holds on `inst`, not terminal, that `exit_refuses` refuses, with
     why, in client id order. Empty while `inst` is not in Exit.
   - `Registry::cancel_can_name(&self, cid, caps) -> bool`: whether a cancel of our order `cid`
     built now could name it, as `Registry::cancel_many` would build it: first as an item of the
     venue's cancel-many, where it declares one with room for an item, then as a single cancel. Each
     names the order by the first reference it declares that the order carries, the venue id, then
     our client id, then the placement nonce (`permit::cancel_of`). A client id chosen so is usable
     only once the order is acknowledged, unless the venue takes a cancel before the acknowledgement
     (`cancel_before_ack`), so an order not yet acknowledged waits wherever the client id comes
     first, even where a nonce is declared after it (FBC-03fi). While an amend not yet confirmed may
     have moved the order's venue id, or once one was confirmed without naming the new id
     (`OrderRecord::vid_retired`), on a venue whose amend does not keep it
     (`AmendCaps::keeps_venue_id` false), the cancel carries no venue id, only our client id and the
     placement nonce if one is recorded (`order_ref`, `permit::cancel_of`). It marks nothing:
     `Registry::cancel_many` marks an order no reference can name yet (`CancelChoice::AwaitAck`),
     and `Registry::cancels_due` then lists it once the venue's single cancel can name it.
   - `ExecutionPlanner::holds(acct, market, cid) -> bool`: whether the planner holds our order
     `cid` for `acct` at a level or a crossing intent of `market`, as `order_at` and
     `crossing_order` would name it, until a pass or `on_fill` frees its slot.
   - `Link::cancel_in_flight(cid, now) -> bool`: whether a cancel of ours may still end our
     order `cid`, read from the link's coverage of cancels (`Coverage`), which `Link::release`
     and `Link::forget` leave in place. It counts a request that names `cid` or, a cancel-all,
     covered it at submit:
     - before its session reports it, released or not, while that session has not ended;
     - once its session reports it sent, while `cid` lives and the intent timeout of the link's
       `LadderConfig` has not passed since that report, if the venue accepted it for `cid`, or
       if it has had no answer for `cid` while the link still holds it (`Link::release` not
       called) and its session has not ended.

     A refusal ends its count for `cid`, and so does an `Unknown` answer, since nothing settles it:
     an explicit cancel answered so keeps `Intent::PendingCancel` in the registry (item 3 (b)), and
     the orders a cancel-all answered so are cancelled by reference at the next call. An accepted
     cancel-all whose order still rests past the intent timeout is likewise no longer counted, as
     fbc-oms's ladder takes up an explicit cancel sent that long ago whose order still rests (0005,
     I9). An answer to a request the consumer released before it came reaches neither the coverage
     nor the registry (the link notes it as the session's own), so a request reported sent and
     released with no answer for `cid` no longer counts for it; `Link::release` is for a request
     whose answers the consumer already has. Today `Coverage` records each request as pending until
     its session reports it, then, for each order it covers, whether the venue accepted it, dropping
     the order on a refusal; it records no `Unknown` answer, no time and no session. It gains, for
     each request, the `ExecOrders` it was submitted through (`Link::submit`) or the host submitted
     it through (`Link::host_submitted`) and when its session reported it sent, and, for each order
     and request, whether an `Unknown` answer came; its public calls are unchanged.
   - `ExecOrders::ended() -> bool` (`crates/fbc-runtime/src/exec_orders.rs`, today `pub(crate)`)
     becomes public: whether the session takes no more commands, because its run has returned or
     been dropped, the session has been dropped, or its drain has begun (0169 item 5). A session's
     run future dropped once it has been polled now ends its orders at once, as its return does and
     as the shard host's drop of its run does (0100 item 7): a session runs once, so nothing waiting
     in it would ever be sent, and a submission after the drop is refused `Ended` (0057) rather than
     queued, but for the shard host's kept ladder command, which the host hands back (0100 item 7,
     0167 item 5). A future dropped before its first poll started no run: off the shard host the
     session can still run, and its orders stay open. From the drop, `ExecOrders::may_place` and
     `may_place_on` read false, `unprotected` is empty and `resync` is refused `Ended`. The epoch
     the dropped run left open is still ended at the session's next `run` or `set_journal`, or its
     drop, its `Closed` journaled as 0078 item 4 has it, and the handler told then unless the
     session drops as a panic unwinds (0053, 0115 item 8).
3. **fbc-live's path,** the module `exit`, in two forms that judge alike:
   - `exit::build_unheld(link, orders, planner, call) -> ExitBuild`, which builds and authorizes
     the cancels and submits nothing, for a consumer on the shard host to push on its `Ladder`;
   - `exit::cancel_unheld(link, orders, planner, call) -> ExitRound`, which builds them as
     `build_unheld` does and submits each through `Link::submit` to the session `orders`
     reaches, for a consumer off the shard host.

   `orders` is the `ExecOrders` of the account's session that carries its orders. `planner` is an
   `Option<&ExecutionPlanner>`: the planner that plans `call`'s market for its account (one planner
   may serve several accounts, 0068), or `None` where none does, every order item 1 names then being
   unheld. An order another planner holds is judged unheld, so item 6 holds only where one planner
   plans that market for that account and it is the one passed. `call` (`ExitCall`) carries the
   account, the market, the consumer's `RateHold`, `now` (on the shard's monotonic clock, 0155 item
   3) and `skip`, the orders the consumer's other cancels of this turn name or, an instrument
   cancel-all, cover, that the link does not yet hold (items 5 and 8).

   While that session does not place (`ExecOrders::may_place` false: no epoch of its order
   connection authenticated, that epoch's arm not yet accepted or its resync not yet ended, its
   rotation due (0160), or the session ended or draining; 0058, 0171 item 1), a call lists the
   orders as (a) does, builds nothing, and says that the session did not place (f). Before an epoch
   places, its resync may not be applied yet. And on a venue whose arm does not cover the orders
   already open (0080), the link's Safety cancels, which ask nothing of what is in flight, are sent
   only in the session call that lets the epoch place; from then on they are in flight in the link,
   and the path leaves their orders out. While the session places, at each call:
   - (a) It lists `Registry::exit_refused_on(inst)` through the link's registry, leaving out each
     order the planner holds (item 2).
   - (b) It leaves out each order:
     - whose cancel is in flight: `Intent::PendingCancel` in the registry, or
       `Link::cancel_in_flight` at the call's `now`;
     - in `skip`;
     - whose place the session has not reported sent (`OrdState::PendingNew` with no send
       recorded, `OrderRecord::sent_at`): its cancel is built at the first call after that
       report, so it never reaches the venue before the place;
     - that no cancel can name yet (`Registry::cancel_can_name` false): it marks nothing, and the
       order's cancel is built at the first call at which one can name it, if Exit still refuses it
       then. That is after its acknowledgement lands, or, after an amend that may have moved its
       venue id, where the venue's cancels declare neither our client id nor a placement nonce the
       order carries, once that amend is refused or confirmed naming the new id. There, an order
       whose amend was confirmed without naming it stays unnamed, and is listed as such (f).
   - (c) Under the owner's choice (c1), while the consumer's `RateHold` holds at `now` (item 7),
     it leaves out each order whose cancel would be a resend: one the registry records a cancel
     sent for (`OrderRecord::cancels_sent` above zero) that is not in flight. A cancel-all records
     none, so an order only a cancel-all covered is not left out.
   - (d) It builds the cancels of the rest by `Registry::cancel_many` under the link's order caps:
     explicit cancels by reference, batched as the venue's cancel-many declares. It never builds
     an account cancel-all, which fbc-oms never issues (0045), nor an instrument cancel-all
     (Alternatives).
   - (e) Each command is authorized for the account by the link's registry; `cancel_unheld` then
     submits each through `Link::submit`. At the first command not authorized, or not submitted,
     the call authorizes and submits nothing more and says why. The commands built after it are
     dropped (a cancel holds nothing, 0152) and built again at the next call.
   - (f) What it gives (`ExitBuild`, `ExitRound`): whether the session placed; the orders item 1
     names now, each an `ExitJudged` (its client id and its `ExitRefusal`), whatever the hold and
     whether or not the session placed; the authorizations built (`ExitBuild`) or the requests sent
     with the orders each names (`ExitRound`); those left out by (b), by reason, and by (c), each
     list apart; the command not handed over and why; and, when (c) left one out, until when the
     hold holds.

   It keeps no state between calls, reads no clock, waits on nothing and has no end. It judges no
   answer: the consumer reads them as notes, as for any request of its own. An order named by a
   cancel it built is held from retention while the command or its authorization lives, as any
   command's order is (0157); retention is unchanged.
4. **No cap or kill switch blocks a cancel; the hold delays only a resend.** The path's cancels pass
   no cap and no kill switch (0012, 0013 rule 2) and need no lease. Under (c1) the consumer's hold
   delays only the cancel of an order a cancel was recorded sent for (item 3 (c)), as the sweep's
   hold delays only its resend (0155 item 5). It delays no first cancel: each is built at the first
   call, while its session places, that finds its order reported sent, named by a reference a cancel
   can use, with no cancel of it in flight and not in `skip` (item 3 and its (b)), and handed over
   at that call unless an earlier command was not (item 3 (e)). The path builds its cancels only
   while the market is in Exit. One it built still goes out if the market leaves Exit before its
   session encodes it (on the shard host, between two ladder commands, 0100 items 4 and 5), as the
   planner's cancels and every other cancel do; after a Kill, the kill switch's cancel everything
   may name such an order again. In Killed the kill switch's cancel everything ends our orders
   (0012). A market in Cancel-only (a fresh registry's, one the kill switch's lift left, one
   disarmed from Exit or Quoting, or one 0139's trip moved from Quoting) is not the path's: an order
   of ours resting there stays until another cancel ends it (the consumer's sweep or its own
   cancels, the kill switch's cancel everything, 0080's Safety cancels, 0108's `cancel_orphans`), or
   until the owner's Flatten or Wind-down moves the market to Exit, where the path judges it.
5. **When the consumer runs it** (the owner's choice (b1), below). A turn here is one round of the
   consumer's own decisions on a market: on the shard host one `Decide::decide`; off it one round
   of its own loop, a planner pass with what it submits. It is not a session's encode turn (0057).
   The consumer runs the path from its own turn, never inside a session's handler call or the
   wake `LinkHandler` calls. The session call that lets an epoch place hands the last of the
   arm's acceptance and the resync's end, then tells that epoch's unprotected orders, whose Safety
   cancels (0080) ask nothing of what is in flight; `may_place` is already true while the
   handler is handed that last event. A path run inside that call would cancel an order the
   link's Safety cancel then cancels again, and a path run before it builds nothing (item 3). On
   each market in Exit it runs the path:
   - at the owner's Flatten or Wind-down, in the turn of the first planner pass;
   - in the turn of each `ExecutionPlanner::plan` pass there;
   - after each `ExecutionPlanner::on_fill` there, from one take: the consumer takes
     `Link::take_markets_filled` once (FBC-l0y7) and, on each market it hands, runs the planner's
     `on_fill` and then the path, in the same turn. A consumer that runs `on_fill` inside a
     handler's wake, as 0100 item 5 lets a handler submit its protective cancels ahead of the
     ladder, runs the path for those markets at its next turn;
   - after each resync applied there (`Note::Resynced`: an epoch's own, or one asked on demand
     and applied by `Registry::resync_on_demand` at the ask's time; 0171 items 9 and 10). An
     on-demand snapshot the link notes as a problem and applies nowhere triggers nothing, since it
     changed nothing. An epoch's own resync applied before the epoch places is acted on at the
     first turn after it places.

   A consumer with no planner runs it at the same points, with no pass: at Flatten or Wind-down,
   in each of its own turns on the market, on each market a take of `Link::take_markets_filled`
   hands, and after each resync applied. How it composes with the turn:
   - **On the shard host,** in `Decide::decide`: `exit::build_unheld` after the pass and after the
     consumer's other cancels of the turn are built, the orders those name, or an instrument
     cancel-all among them covers, in `skip`; each authorization pushed on the `Ladder` with the
     pass's commands (cancels before places, as the planner orders its own), so each goes out one at
     a time and is recorded through `Decide::submitted` and `Link::host_submitted`, and one the host
     takes back through `Link::host_withdrew` (0167). The next `decide` runs once that ladder has
     gone out, so no call of the path meets a cancel of its own still waiting on the ladder. A
     cancel the path built while one epoch placed waits on the ladder until no order-entry session
     of the shard holds a command (0100 item 3), and the host asks only that its own session has not
     ended. While another session of the shard holds one (a write held up to its `WriteStall`
     window, 0036), that epoch may drop and the next authenticate first. The cancel is then sent on
     that next epoch before it places, as any cancel is (0058). On a venue whose arm does not cover
     the orders already open, that epoch's Safety cancels (0080) may then cancel the same order
     again, and the second cancel's `NotFound` can put it on the Unknown ladder. Every cancel on the
     ladder, the planner's Exit cancels included, meets the same.
   - **Off the shard host,** `exit::cancel_unheld` once the pass's or `on_fill`'s commands are
     submitted.

   Each call judges the registry as it is then, so a resync that registered an order or a fill that
   left an order the planner does not hold past the position is acted on at the first call after it
   at which the session places (item 3). Running it more often names no order that item 1 does not
   name at that call. On the shard host, a second call in one `decide` would build its cancels again
   unless the first call's orders are in its `skip`.

   A session whose drain has begun or that has ended does not place, so the path builds nothing
   for it (its submissions would be refused `Ended`: 0057, as item 9 augments it; for a drain,
   0169 item 5). A cancel-all reported sent before that and left unanswered is then no longer
   counted in flight (item 2), which is harmless, since the path builds nothing more on that
   session; the next session's first call once it places judges afresh.
6. **With the planner.** The planner cancels the orders it holds that Exit refuses (0168 items 1 to
   3); the path cancels the others. The two never name the same order when the path is given the
   planner that plans the market for the account (item 3), whichever the consumer runs first in a
   turn, so neither builds a cancel the other built. Each order on a side is judged against the same
   total (0168 item 1, 0168's choice (a1)), so while the orders the planner does not hold pass the
   position's size, both cancel every order of theirs on that side. Once an order the path cancelled
   has ended, the side's total counts only the fills it reported that the inventory does not hold
   yet (0063 rule 4), and the next pass places each level still wanted, judged by Exit's admission
   as any place is (0168 item 3), and builds a crossing intent it refused for that total (0168 items
   5 and 6). It was refused `PlanRefusal::NoRoomToReduce` where the orders it is sized against took
   its room (0156 item 3 without the flag, 0110 point 3 with it), and `CrossesZero` where Exit's
   admission refused its place. A crossing intent that fits beside the orders the path is cancelling
   is built in the same pass, sized against those on its side that its rule counts: on a venue
   without the flag every one, at its exposure (0156 item 3), and on one with it each counted
   reducing (0110 point 3). Where they clip it, it spends its attempt on less than it would cross
   once they end (0110 point 5), and the consumer's next attempt crosses the rest.
7. **The rate** (the owner's choice (c1), below). The consumer's `RateHold` (0155 items 5 and 8)
   is the one the sweep reads: the consumer records each refusal for its rate it reads. It may
   keep one per market, fed by the refusals of cancels on that market (`Link::is_cancel_on`), as
   the sweep's resend is. Under (c1) item 3 (c) applies it to a resend alone, so a cancel the
   venue refused for its rate is not sent again at every pass during the refusal, and a cancel of
   an order newly refused is not delayed by another request's refusal.
8. **With the consumer's other cancels.** In one turn on one market the consumer runs, in this
   order: the sweep, when it runs one (0155 item 5, unchanged); the cancels `Registry::cancels_due`
   names, when it sends them itself (as the samples do); fbc-oms's `cancel_orphans` (0108), which
   builds the cancels of the market's orphans in every state, a cancel in flight included, or, above
   the consumer's level limit, an instrument cancel-all where 0108 item 4 allows one; and then the
   path. Off the shard host their cancels are then in flight in the link and item 3 (b) leaves their
   orders out; on the shard host the orders their cancels name are given in `skip`, and, for an
   instrument cancel-all among them, every order of ours on the market. A Safety cancel of the
   link's (0080) is in flight in the link from its submit. The path is not a sweep: it does not end,
   and nothing waits on it. A later `cancel_orphans` still builds a cancel of an orphan whose path
   cancel is in flight, as 0108 builds one beside any cancel in flight. A sweep polled at a wake
   between the path's submit and the session's report that it was sent still builds a cancel of that
   order when it resends. Of the orders the link holds live on the market (`Link::live_on`), its
   explicit cancels leave out only one marked as waiting for its acknowledgement to be cancelled,
   and one not gone Unknown for which the registry records a cancel or an amend in flight
   (`Sweep::explicit`, `crates/fbc-live/src/sweep.rs`), not one whose cancel the link holds
   unreported. So it is for any cancel of ours not yet reported sent, the planner's included.
9. **What it amends and augments.**
   - **0155 item 2:** "Only the link (a Safety cancel for each unprotected order of ours ...,
     0080) and the sweep, once started, send cancels" reads "Only the link (its Safety cancels,
     0080, and the Unknown ladder's tombstones when the consumer runs `Link::ladder`, FBC-2cv0),
     the sweep, once started, and the Exit path's `cancel_unheld`, when the consumer calls it,
     send cancels", and fbc-live holds a module `exit` (items 3 and 7). Its `build_unheld` sends
     nothing.
   - **0057** (augmented): its "Once the session has run or dropped, both refuse with
     `SubmitRefusal::Ended`" holds from the moment a session's run future, once polled, is dropped,
     off the shard host as on it (0100 item 7), and what waited in it is then dropped unreported,
     but for the shard host's kept ladder command, which the host hands back (0167 item 5; item 2).
   - **0078 item 4** (augmented): a session's orders end when its run future, once polled, is
     dropped (item 2), not when the epoch that run left connected is ended. Ending that epoch, at
     the session's next `run` or `set_journal` or its drop, still journals its `Closed` as 0078 item
     4 has it and tells the handler as 0053 has it, not as a panic unwinds.
   - **0058, 0080 and 0171 item 1** (augmented): from the moment a session's run future, once
     polled, is dropped, `ExecOrders::may_place` and `may_place_on` read false, `unprotected` reads
     empty and `resync` is refused `Ended` (item 2), as from a drain's beginning (0169 items 5 and
     10).
   - **0168 item 6** (augmented): the orders the planner does not hold are still not cancelled by
     0168's rule. Each of them that Exit's admission refuses as it rests is cancelled by this
     record's path, which the consumer runs as item 5 says; one it admits as it rests is left.
   - **0168's Consequences** (augmented), the bullet on orders the planner does not hold: each of
     them that Exit's admission refuses as it rests stays only until the path's cancel, run as item
     5 says, ends it; those it admits rest as they are. The path joins fbc-live's `Sweep`, the kill
     switch's `Registry::cancel_everything` and the consumer's own cancels as a means of ending
     them. "Ending them is the consumer's" holds, the path being the means fbc-live gives it.
   - **0170 item 6** (augmented): on a flag venue, an order the planner does not hold placed
     without the flag is refused as it rests in Exit, and so is cancelled by the path.
   - **0170's Consequences** (augmented), the bullet on orders the planner does not hold resting
     without the flag "until the consumer ends them": the path, run as item 5 says, is how the
     consumer ends them. Such an order still rests, and a fill of it can still pass zero, until a
     cancel the path builds, at the first call after Exit refuses it at which item 3 lets it be
     built, has ended it (The window, below).

## What the owner decides

The owner approved this record's text in the main session's chat on 2026-12-10. Asked "Approve the
final text of decision record 0172 (FBC-aaeu)?", the owner answered "Approve 0172". That approves
(0149) items 1 to 9 and the recommended option of each choice below, which the Decision states;
another option would have changed the items named.

The owner had chosen the options there the same day. Asked "Which options for record 0172
(FBC-aaeu)?", the owner answered "a1, b1, c1". That answer was given on an earlier text. Since then:

- (a1) has gained, in items 2, 3 and 9:
  - `Registry::cancel_can_name`, in place of marking an order no cancel can name yet;
  - a link read that takes the call's `now`. A cancel-all the venue accepted keeps its order out
    after the consumer releases or forgets it, but only until the link's intent timeout has passed
    since its send was reported, and one answered `Unknown` keeps none out. The path then cancels
    by reference an order such a cancel-all still covers;
  - a path that builds nothing while its session does not place, which has no bound while the
    venue's arm or resync keeps failing (Epochs that never place);
  - a dropped run ending its session's orders, which augments 0057, 0058, 0078 item 4, 0080 and
    0171 item 1.
- Item 9 also augments 0168's Consequences.
- (b1)'s item 5 now runs the path only from the consumer's own turn, never in a handler's call or
  its wake, so after an `on_fill` run in a wake the path runs at the next turn (The window).
- (c1) is now stated as item 3 (c) always applied it: an order that only a cancel-all covered is
  not delayed.

The approval covers each of these.

- **(a) A library path, a library read, or a stated duty (items 1 to 9).**
  - (a1) The library path of items 2 and 3, the consumer running it as item 5 says.
    Recommended: the judgement is 0168's own (`exit_refuses`), so a consumer cannot judge it
    differently; which cancels are in flight needs the link's own records (a cancel not yet
    reported, a cancel-all's coverage, a session that ended), which the path reads for it; it
    composes with the planner's cancels without a duplicate (item 6); and the cost is three reads
    in fbc-oms, one in fbc-runtime made public with a dropped run ending its session's orders, one
    in the link with more kept in its coverage, and one module in fbc-live.
  - (a2) The reads of item 2 alone, and this record stating the consumer's duty: at the points of
    item 5, the consumer cancels every order `Registry::exit_refused_on` lists that its planner does
    not hold (`ExecutionPlanner::holds`), that has no cancel in flight (`Intent::PendingCancel`,
    `Link::cancel_in_flight`), whose place the session reported sent, and that a cancel can name
    (`Registry::cancel_can_name`), while its session places, by explicit reference through
    `Registry::cancel_many`, never a cancel-all. Item 3 becomes that duty and the module is not
    written; items 4 to 8 bind the consumer's cancels as they bind the path; in item 9 0155 item 2
    is not amended, and the 0168 and 0170 bullets name the consumer's own cancels where they name
    the path. Each consumer then writes the in-flight test, the unsent-place test, the can-name
    test, the placing test, the hold and the shard-host composition itself.
  - (a3) No code: this record states the consumer's duty with no read. Items 2 and 3 are dropped,
    and with item 2 its fbc-runtime change, so item 9 neither amends 0155 item 2 nor augments 0057,
    0058, 0078 item 4, 0080 or 0171 item 1, and its 0168 and 0170 bullets name the consumer's own
    cancels where they name the path. Items 1 and 5 become that duty, and items 4 and 6 to 8 bind
    the consumer's cancels, item 3 (c)'s hold read as the consumer's. No public read gives Exit's
    judgement of a resting order, so a consumer would cancel every order of ours its planner does
    not hold on the market at Flatten, the admitted ones included, or judge 0063 itself. FBC-aaeu is
    done when this record lands and AGENTS.md's Layout names the duty.
- **(b) When the consumer runs it (item 5).**
  - (b1) At the owner's Flatten or Wind-down, in the turn of every planner pass, after every
    `on_fill`, and after every resync applied on a market in Exit. Recommended: a fill can leave
    an order the planner does not hold past the position (0168's Context lists such fills), a
    resync can register one (0108's orphans, an order ended Lost that a row shows open included,
    on an epoch's own resync or one asked on demand, 0171 item 9), and each call is a read of the
    registry that sends nothing when nothing is refused.
  - (b2) At the owner's Flatten or Wind-down and after each resync applied in Exit. Fewer calls, but
    an order a fill left past the position, one a call left out (item 3 (b), (c) and (e)) and one
    whose cancel the venue refused each rest until the next resync, and while they do the planner's
    orders on their side can be cancelled and its places refused (0168 item 6).
- **(c) A refusal for its rate (items 3 (c), 4 and 7).**
  - (c1) The consumer's `RateHold` delays only the resend of a cancel: the cancel of an order a
    cancel was recorded sent for. Recommended: it delays no first cancel, as the sweep's hold delays
    none of its first round, and a cancel the venue refused for its rate is not sent again at every
    pass while the venue refuses. The cost is that a resend after a refusal for another reason waits
    out a hold the consumer recorded then.
  - (c2) The hold delays every cancel of the path. Fewer requests during a refusal, but a hold
    set by any refusal the consumer read, another market's or a place's included, delays the
    first cancel of an order Exit refuses, while the planner's own Exit cancels go at each pass.
  - (c3) No hold. No cancel waits on the consumer's hold, as the planner sends its own Exit
    cancels at each pass (0168 item 3); a venue refusing for its rate is sent the refused cancels
    again at every call until it takes them.

## Alternatives

- **Cancel every order Exit refuses, the planner's included, and leave the planner to skip:** not
  taken. The planner's Exit cancels skip only an order whose cancel the session reported sent, so
  in one turn both would build a cancel of the same order (item 6).
- **Run the existing sweep at Flatten:** not taken. The sweep cancels every order of ours on the
  market, the planner's admitted exits included, and it ends; an order a later fill leaves past
  the position would wait for another sweep.
- **Have the planner cancel the orders it does not hold:** not taken. 0065 rule 2 and its
  Alternatives keep those orders out of the planner. And the planner reads only the registry,
  which records no cancel not yet reported sent and nothing of a cancel-all's coverage, so it
  would cancel again what the link knows is in flight (item 2).
- **Have the link run the path itself on each fill and resync:** not taken. The link holds no
  planner, and 0155 item 2, as item 9 amends it, keeps it sending only its Safety cancels and the
  Unknown ladder's tombstones when the consumer runs `Link::ladder`; when to cancel stays the
  consumer's call, as with the sweep.
- **Have the link's Safety cancels skip an order whose cancel is in flight:** not taken. It would
  amend 0080 for a case the path avoids by building nothing while its session does not place (item
  3) and the consumer by running it from its own turn (item 5). The exception is a cancel the shard
  host's ladder sends on a later epoch than the one it was built on (item 5). Such an order, and one
  whose path cancel is still unanswered when its connection drops, is Safety-cancelled again on the
  next epoch, as 0080 cancels every order it is told is unprotected.
- **Mark an order no cancel can name yet, as `Registry::cancel_many` does:** not taken. The mark
  outlives the call: if Exit admits the order once its acknowledgement lands,
  `Registry::cancels_due`, which a sweep's poll and the samples send, would cancel an order the
  path no longer names, and until then the mark refuses every amend of it (`IntentPending`).
- **Leave a dropped run's orders open until the epoch it left is ended or its session drops (0078
  item 4), and have the consumer drop the session with its run:** not taken. A session runs once, so
  nothing waiting in it after its run is dropped would ever be sent; the shard host already ends
  them at its run's drop (0100 item 7), and the link's read would otherwise keep such a cancel's
  order out until the session drops.
- **An instrument cancel-all of the market, then the planner places again:** not taken. It would
  cancel the orders Exit admits; 0165 keeps it, with fbc-live's link, from every venue whose
  snapshot lag bound is not zero (0165 items 5 and 7), and an on-demand resync never views the
  account (0171 item 9).
- **Amend the order within the position:** not taken. For a side past the position no amend
  helps: until the venue acknowledges an amend, Exit judges the order at the larger of its old and
  new totals (0168 item 4). An earlier run's order that a resync registered gets no `Live` permit
  (`PermitRefusal::FromSnapshot`), so it cannot be amended at all. On a flag venue no amend adds
  the flag, and a classification marks nothing (0170 item 6). On a venue without the flag, an
  amend classified reducing would mark the consumer's own unmarked order, but the library would
  then classify an order the consumer did not, which 0168 item 4 keeps the planner from doing too.
- **Count only the registry's `Intent::PendingCancel` as in flight:** not taken. A cancel not yet
  reported, and a cancel-all reported sent, record nothing on the order, so a call in that window
  would cancel the order again, and the second cancel's answer can put the order on the Unknown
  ladder (`NotFound`, as for any order; or `AlreadyTerminal` on an order from a snapshot, an
  orphan's included, 0108 item 4). The link's read is bounded by the request's session, so a
  request a session ended without reporting keeps no order out.
- **Clear the link's unreported requests when the consumer attaches a new session:** not taken.
  The link may be attached to a session while another it submitted through still runs
  (`crates/fbc-live/tests/link_clock.rs`), and the request's own session says whether it ended.

## Consequences

- After a call in Exit while the session places, every order of ours the planner does not hold that
  Exit's admission refuses as it rests has a cancel built or in flight. A call while the session
  does not place builds nothing. The exceptions are those in the consumer's `skip`, those whose
  place the session has not reported sent, those no cancel can name yet (before their
  acknowledgement, or after an amend that may have moved their venue id; item 3 (b)), under (c1)
  those whose resend the consumer's hold delays, and, when a command was not authorized or not
  submitted, those it and the commands after it would have named (item 3 (e)). What the call gives
  says which, why and until when.
- **The cost.** An order of the consumer's own that Exit refuses as it rests is cancelled
  whatever the consumer meant by it: in Exit the consumer's own exits are marked (on a flag venue,
  flagged, 0170) and, with every other order of ours on their side, within the position, or they
  are cancelled. Each order cancelled loses its place in the queue. While a market in Exit has its
  position unknown, Exit refuses every order as it rests (0063 rule 1,
  `ExitRefusal::PositionUnknown`), so the path cancels every order of ours there the planner does
  not hold, the consumer's flagged exits included, as 0168 item 1 does with the planner's own.
  Nothing in the process seeds a position that became unknown after the seed (0055), so the
  owner's exits are built again after a restart, once the first trustworthy resync seeds the
  position and the owner's Flatten or Wind-down arms the market again (0013 rule 1). On a venue
  without the flag (QFEX), a cross built in the pass that sees an order on its side that the path
  then cancels is sized against that order (0156 item 3) and spends its attempt (0110 point 5);
  the rest waits for the consumer's next attempt once the order has ended.
- **The window.** From the owner's Flatten or Wind-down to the first call, from a fill to the call
  after the consumer's `on_fill` (its next turn, when it runs `on_fill` inside a handler's wake),
  from a resync that registers an order to the call after it, and from a reconnect to the first
  call once the session places, an order the path will cancel still rests and can fill past
  zero. It can still do so from that call until its cancel reaches the venue and ends it, and,
  for one the call leaves out (item 3 (b), (c) and (e)), until a later call's cancel does, as
  0168's window says of the planner's.
- **Epochs that never place.** While each epoch's arm fails, or its resync misses its deadline, the
  session reconnects without ever placing (0058), and the path builds nothing on any of those
  epochs, though a cancel passes the session's gate there. The link's Safety cancels wait for an
  epoch to place too, while the planner's own Exit cancels still go out. An order of ours the
  planner does not hold that Exit refuses then rests until an epoch places, its own end or the
  venue's cancel-on-disconnect, with no bound of the library's, unless the consumer cancels it: its
  sweep, its own cancels and the kill switch's cancel everything ask nothing of the gate. What each
  call gives says that the session did not place and which orders Exit refuses, so a consumer can
  alarm on it.
- **Self-trades (0156's Consequences).** On a venue with no self-trade prevention (QFEX,
  `stp_scope: None`, 0148 item 6), an order of ours the planner does not hold on the side that
  adds can still meet the planner's crossing order until the path's cancel ends it. The path
  cancels it in the turn the pass builds the cross, not seen to end first, as 0156's Consequences
  say of the planner's own Exit cancels. On the shard host the path's cancel goes on the ladder
  before the pass's places; off it, `cancel_unheld` runs once the pass's commands are submitted,
  so the crossing order is sent first.
- **A cancel the session never took.** A cancel still waiting is dropped unreported (0057) when its
  session's run returns or is dropped, when the session is dropped, or when the shard host's run
  holding it returns or is dropped, but for the host's kept ladder command, which the host hands
  back and the link undoes (`Link::host_withdrew`, 0167 item 5); one waiting at a drain's beginning
  is reported not sent, but for that kept command and any a stop during that report leaves
  unreported (0169 item 5; `ExecSession::begin_drain`). The link's read counts it in flight only
  while that session has not ended, so the first call once the next session places builds it again,
  unless that epoch's Safety cancel of the order (0080) is then in flight.
- **An unanswered cancel at a session's end.** A cancel reported sent and never answered keeps
  `Intent::PendingCancel` until its order ends, or until the venue refuses the ladder's
  tombstone other than as already ended or not found (In flight, above). fbc-oms's Unknown
  ladder, which the consumer runs on its timer (`Link::ladder`), puts the order on the ladder
  once the cancel is the intent timeout old (0005, I9). The order then ends by its own terminal
  event, its query's answer showing it ended, a trustworthy resync's absence or its tombstone
  (0005, I5). Until then the path leaves the order out, as the planner does, and the owner's
  Flatten waits for it. After such a refusal of the tombstone the path cancels the order again
  at its next call, a resend under (c1). On a venue whose cancel cannot name a client id (QFEX),
  no tombstone is built (`LadderPlan::no_tombstone`): if the venue's cancel-on-disconnect did not
  end such an order and the venue still shows it resting, it stays on the ladder with that
  cancel's fate unanswered, left out by the path and the planner, until its own terminal event
  ends it or the consumer's sweep or kill switch, which cancel an order gone Unknown again, does.
- **A sweep's resend beside the path.** A sweep polled at a wake between the path's submit and
  the session's report that it was sent still builds a cancel of that order when it resends
  (item 8), as for any cancel of ours not yet reported sent. On a venue where the sweep's cancels
  are explicit (0165), the second cancel's `NotFound` can put the order on the Unknown ladder.
- **The API.** fbc-oms gains `Registry::exit_refused_on`, `Registry::cancel_can_name` and
  `ExecutionPlanner::holds`; fbc-runtime makes `ExecOrders::ended` public and has a dropped run end
  its session's orders, `ExecSession::run`'s, `set_journal`'s and `end_left_epoch`'s documentation
  saying so; fbc-live gains `Link::cancel_in_flight`, the link's record of each cancel request's
  session, send report and `Unknown` answers (`Coverage`'s public calls unchanged), and the `exit`
  module (`build_unheld`, `cancel_unheld`, `ExitCall`, `ExitJudged`, `ExitBuild`, `ExitRound`). No
  signature changes. The sweep's sending is shared with the path (`sweep::Sent` and
  `sweep::SendError`, reused), its behaviour unchanged.
- **No sample changes.** No sample runs the planner in Exit. The QFEX probe's flatten cancels every
  other order of ours on its market before its IOC (0148 items 5 and 6) and keeps doing so.
- **Proof.**
  - In `crates/fbc-oms/tests/`: `exit.rs`, `Registry::exit_refused_on` listing an unmarked order
    (`Ordinary`), a side past the position (`CrossesZero`), the side that adds, a flat and an
    unknown position, nothing outside Exit, no terminal order, in client id order, each market's
    orders alone with two markets in Exit, a dropped place not yet reaped making no order refused,
    and on a flag venue an order without the flag (`Unflagged`, 0170); and
    `Registry::cancel_can_name` false for an order not acknowledged on a venue that takes no cancel
    before the acknowledgement and declares no other usable reference, true once it is acknowledged,
    true by a reference the venue's cancel-many declares, false for an order with a placement nonce,
    not acknowledged, on a venue whose single cancel declares the client id and the nonce, whose
    batch declares the venue id alone, and which takes no cancel before the acknowledgement
    (FBC-03fi), false while an amend may have moved its venue id, on a venue whose cancels name
    neither a client id nor a placement nonce and whose amend does not keep the venue id, and
    marking nothing; `planner.rs`, `ExecutionPlanner::holds` true of a level's and a crossing
    intent's order, false once a pass or `on_fill` freed the slot, for another account, for another
    market, for an order the consumer placed and for one another planner placed.
  - In `crates/fbc-live/tests/exit.rs`, on the conformance toy against the conformance stub on a
    paused runtime, its session placing unless a case says otherwise, since a call builds nothing
    until it does (item 3) and an order would be left out whatever (b) says; its order caps varied
    where a case needs them, as `tests/sweep.rs`'s `awaiting_caps` varies them (no cancel before the
    acknowledgement and a batch cancel by venue id alone for an order no cancel can name yet; an
    account cancel-all declared for the venue that declares both; and, for an order an epoch's own
    resync registers and for one whose cancel was left waiting when its session ended, an arm
    declared to cover the orders already open, in the caps the session's own factory gives as well
    as the link's, since on the toy as declared the link's Safety cancel of such an order (0080) is
    in flight once the epoch places and the path leaves it out). A session never run, the link
    handed what it would report, serves only `Link::cancel_in_flight` read by itself and the call
    before the first epoch places. In Exit, an order a resync registered and an order the consumer
    placed itself, each unmarked, cancelled by the path, while a flagged order of the consumer's
    within the position is left; the planner's level, cancelled `CrossesZero` by the planner beside
    them, placed again at the next pass within the position once both end; a side's crossing intent
    refused `CrossesZero` beside the consumer's own unmarked order, built at the pass after the
    path's cancel ended that order; an order the planner holds and Exit refuses cancelled by the
    planner alone in either order; an order whose cancel is pending in the link, reported sent,
    covered by a cancel-all, gone `Unknown`, in `skip` or covered by a cancel-all `skip` names, or
    whose place is not reported sent left out, and cancelled again after the venue refused its
    cancel; an order left out while its place was not reported sent cancelled at the first call
    after that report; an order no cancel can name yet left out unmarked, cancelled at the call
    after its acknowledgement, and left alone when Exit admits it by then; a cancel-all the venue
    accepted and the consumer released still counted while its order lives within the intent
    timeout, and its order, still resting after it, cancelled by reference at the first call after;
    a cancel-all answered `Unknown` no longer counted; a cancel-all the consumer released before the
    venue refused it no longer counted, its order cancelled at the next call; a cancel left waiting
    when its session ended built again through the next session once it places; nothing built while
    the session does not place, before its first epoch places, while it reconnects and once its
    drain has begun; with the arm accepted after the resync's end, no path cancel before the Safety
    cancels, and none of the same order while they are in flight; under (c1), a first cancel sent
    while the hold holds and the resend held until it passes; another market's refused order never
    named; an order not ours shown resting on the market never named; no instrument or account
    cancel-all built, on a venue that declares both; nothing outside Exit or with nothing refused; a
    command not authorized or not submitted ending the call, the rest sent at the next; with no
    planner, every refused order cancelled; after a venue-initiated fill the link hands as moving
    the market (FBC-l0y7), the consumer's flagged order now past the position cancelled by the call
    after `on_fill`; and after an on-demand resync applied in Exit, an orphan it registered
    cancelled at the next call.
  - In `crates/fbc-live/tests/shard_ladder.rs`, on the shard host: the path's authorizations
    pushed on the ladder from `decide`, recorded through `Link::host_submitted`, and their orders
    left out at the next pass while in flight.
  - In `crates/fbc-runtime/tests/exec_endpoints.rs`: `ExecOrders::ended` false before a session runs
    and while it runs; true once its run returned, once its run's future is dropped after a poll (a
    submission then refused `Ended`, and what waited in it dropped unreported), and still false once
    a future never polled is dropped, the session then running as before; true once the session is
    dropped, once a shard host's run holding it returned or was dropped, and once its drain has
    begun (`ExecControl::drain_then_stop`); and `crates/fbc-runtime/tests/exec_authorized.rs`'s
    `a_journal_set_after_a_run_dropped_on_a_ready_epoch_ends_its_orders` changed: once the run is
    dropped, before the journal is set, its orders no longer place and a place is refused `Ended`,
    and setting the journal still ends the epoch the run left open.

## What would show this was wrong

- An order of ours the planner does not hold that Exit's admission refuses as it rests, left in Exit
  after a call that saw it with no cancel of it built or in flight, when all of these held: the
  session placed at that call; it was not in the consumer's `skip`; its place had been reported
  sent; a cancel could name it; every command the call built was authorized and handed over (item 3
  (e)); and, under (c1), either the consumer's hold did not hold at the call's `now` or no cancel of
  it had been reported sent before.
- An order cancelled by both the path and the planner it was given in one turn, a cancel the path
  built of an order while the link's Safety cancel of it was in flight, or a cancel the path built
  of an order Exit's admission admitted as it rested at that call.
- An order of ours left marked awaiting its acknowledgement by the path
  (`OrderRecord::cancel_awaits_ack`).
- An order kept out by the link's read after the session its cancel was submitted through ended
  without reporting it, past the intent timeout after that cancel's send was reported, or, once that
  send was reported, after the consumer released it with no answer for the order; or a submission to
  a session whose run future was dropped, once polled, taken and never reported.
- A level's place refused `CrossesZero`, or a crossing intent refused `CrossesZero` or
  `PlanRefusal::NoRoomToReduce`, at a pass after every order on its side that the path cancelled
  had ended, for a total those orders made beyond the fills their
  ends reported that the inventory does not hold yet (item 6; as 0168's falsifier for its own
  cancels).
- A venue that resizes or cancels a resting reduce-only order its position no longer covers, so
  that the path's cancels of flagged orders past the position only lose queue place (0168's
  Alternatives on flagged orders: no capability declares whether a venue does; 0112's falsifier
  names the converse, a venue that does not enforce its flag).
