# 0168 — In Exit the execution planner cancels each order it holds that Exit's admission would refuse as it rests, at every pass and on every fill, amending 0065 rule 8, 0106 rule 6, 0110 point 5 and 0156 point 5 and augmenting 0158

Status: accepted
Date: 2026-12-04

## Context

- **The gap (FBC-mfcm).** 0065 rule 8 has the planner cancel, in Exit, each order it holds on a
  side that does not reduce the position, and on both sides while the position is flat or
  unknown. Its last sentence leaves the reducing side to be planned as in any state: "one placed
  there before Exit that is unmarked, or larger than the position, is left as it is for now
  (FBC-mfcm)". 0063 judges new places and amends only. In `crates/fbc-oms/src/planner.rs`
  (`ExecutionPlanner::plan`, main at `ea058460`), `adds_in_exit` (line 1105) is rule 8's test,
  and an order equal to its quote is left by `!config.differs(rec, q)` (line 1181). A quote from
  Quoting on the reducing side that is unmarked, or whose side's exposure passes the position,
  can then fill past zero during the owner's Flatten or Wind-down.
- **Inside Exit too.** A fill of one of our live tracked orders moves the inventory toward zero
  and that order's `OrderRecord::exposure` down by the same amount, so the side's total against
  the position does not change. These fills do change it, as no counted exposure held them:
  - a venue-initiated fill (0120, `FillRouted::Venue`);
  - an own fill of an order the registry does not track (`FillRouted::OursUntracked`);
  - a late fill of an order the registry already ended, beyond the part its updates stated (an
    ended order counts only those, `OrderRecord::exposure`). QFEX's `fill_response` trailing an
    end that stated no filled part is one (0166 rule (c)).

  Each can leave our orders on the reducing side past the position, marked ones included. 0066
  and 0153 refuse at submit what was built before such a fill; nothing cancels what already
  rests.
- **The crossing intent.** `crossing_room` (line 1734) subtracts only what reducers have resting
  (0110 point 3), while Exit's admission counts every order on the side at its exposure (0063
  rule 4). A cross beside a pre-Exit ordinary order whose total with it passes the position is
  refused `ExitRefusal::CrossesZero` at every pass, and nothing ends that order
  (`crates/fbc-oms/tests/crossing.rs`,
  `a_crossing_intent_in_exit_beside_an_ordinary_order_on_its_side_is_refused_by_exit`).
- **What an amend can do.** In Exit, `Live::amend` judges the order at
  `OrderRecord::exposure_if_amended`, the larger of its old and new totals until the venue
  acknowledges the amend (`crates/fbc-oms/src/permit.rs`, `judge_amend`, line 629). An amend
  keeps the placement's flags (`permit::amend_shape`, line 701; the planner's `same_flags`), so
  no amend adds the venue's reduce-only flag. An amend classified reducing marks the order, and
  the planner classifies an amend so only when the consumer's quote is classified.
- **The pass's mark.** When a pass reads a level whose fitted quote reduces the position, it
  records the order there as counted reducing (0106 rule 6, `OrderRecord::reduces`;
  `planner.rs` line 1081), before it decides the level.
- **Orders the planner does not hold.** The consumer's own orders and an earlier run's that a
  resync registered are not the planner's to change (0065 rule 2), but Exit's admission counts
  them on their side (0063 rule 4).
- **0156 point 5**, on a venue without the flag, cancels a crossing IOC "never before" a fill is
  reported on it or the risk window has passed. Today the planner refuses every crossing intent
  there (0110 point 2); FBC-a4wm builds 0156.
- **Who waits.** FBC-vvit (Paradex's 24/7 consumer); FBC-a4wm, which waits on FBC-mfcm in the
  queue; and the unattended QFEX admission (0166 items 11 and 16).

## Decision

This amends 0065 rule 8, 0106 rule 6, 0110 point 5 and 0156 point 5, and augments 0158, as item
8 says. It adds no public type and changes no public signature.

1. **The rule.** In a market in Exit, every order the planner holds there, a level's or a side's
   crossing intent's, that Exit's admission would refuse as it rests is cancelled, whatever the
   desired book wants at its level, and is never amended. Exit's admission as it rests is 0063's
   rules 1 to 4 (`Exposure::admit_exit`) judged on the order as it is, not as a new place:
   - **its mark:** placed with the venue's reduce-only flag or the OMS's reducing
     classification, or counted reducing since (`OrderRecord::reduces`): an amend classified
     reducing was built for it, or a pass found its level's fitted quote reducing (0106 rule
     6). A pass records that mark as it reads the level, before it judges the order, so an
     unmarked order from before Exit whose level the consumer's Exit book classifies reducing is
     marked from that pass on and judged as any marked order, then kept, amended or replaced as
     its quote asks;
   - **what it brings:** its own `OrderRecord::exposure`;
   - **its side:** every other order of ours on that side at its `OrderRecord::exposure`, the
     orders the planner does not hold and the fills terminal orders reported that the inventory
     does not hold yet included (0063 rule 4's measure).

   So an order is cancelled when the position is unknown or flat, or the order is on the side
   that adds to it (0065 rule 8 as it stands); when it is unmarked (`ExitRefusal::Ordinary`);
   and when what our orders on its side may move the position by, its own included, exceeds the
   position's size (`ExitRefusal::CrossesZero`). Each order on a side is judged against the same
   total, so once that total passes the position's size every order the planner holds on that
   side is cancelled.
2. **When.**
   - At every `ExecutionPlanner::plan` pass while the market is in Exit, the first pass after
     the owner's Flatten or Wind-down included, as the pass decides each level and before it
     builds anything (0065 rule 6).
   - In `ExecutionPlanner::on_fill` while the market is in Exit: the same judgement of every
     order the planner holds there, building only those cancels, before 0106 rule 6's overshoot
     cancels, which skip an order cancelled here. `on_fill` reads no desired book, so it judges
     each order's mark as it stands.
   - The consumer is to run `on_fill`, for a market in Exit, after every fill on that market and
     every order update there that reports one, and to submit what it returns, as 0106's
     Consequences ask of a consumer that emulates reduce-only. A consumer that cannot tell which
     market a fill moved runs it for every market of the account in Exit.
3. **The cancel.** Built as 0065 rule 8 builds one: through the order's `Cancellable` permit, in
   the pass's cancel stage, with the side's removal reason only when the book no longer wants
   the level (0098); `on_fill`'s carry none.
   - It is not built again while a cancel of the order is in flight. One waiting for the order's
     acknowledgement is listed in `Plan::awaiting_ack` and carried through at later passes (0065
     rule 5). One the venue answered without ending the order is built again by the next pass or
     `on_fill`.
   - Once the order is terminal, a level still wanted is placed again and judged by Exit's
     admission like any place: refused `Ordinary` when its quote is unmarked; when marked, built
     while its side stays within the position's size and refused `CrossesZero` past it.
4. **Cancel, not amend.** No amend the planner may build brings such an order within Exit's
   admission:
   - one whose side passes the position: until the venue acknowledges an amend, Exit judges the
     order at the larger of its old and new totals, so it refuses an amend that shrinks the order
     as it refuses the order (Context);
   - an unmarked one: no amend adds the venue's flag, and an amend classified reducing is built
     only for a quote the consumer classified, in which case the pass has already marked the
     order (item 1) and plans it as any marked order. The planner never classifies an order the
     consumer did not.

   A cancel is never blocked (0012, 0013 rule 2).
5. **The crossing intent.**
   - **On a venue with the flag (0110).** While an order item 1 cancels still counts on its
     side, a crossing intent whose total with our orders on that side would pass the position is
     refused `CrossesZero` by Exit's admission. Nothing built, it is planned again at a later
     pass (0110 point 5), and once that order is terminal it is built, sized as 0110 point 3
     says. A cross whose total fits beside that order is built in the same pass.
   - **On a venue without the flag** the planner refuses every crossing intent today (0110 point
     2, `PlanRefusal::ReduceOnlyUnsupported`). After FBC-a4wm, 0156 point 3 sizes it against
     every order on its side at its exposure instead.
   - **A live crossing order.** One that item 1 refuses (one an uncounted fill left past the
     position) is cancelled at that pass or `on_fill` as any order is, whether or not a fill was
     reported on it or a risk window has passed. Its attempt stays spent (0110 point 5). On a
     venue without the flag this replaces 0156 point 5's wait for such an order; 0156 point 5
     still governs a crossing order Exit's admission admits as it rests.
6. **Orders the planner does not hold.** The consumer's own orders and an earlier run's that a
   resync registered count in item 1's total and are not cancelled by this rule (0065 rule 2).
   While they hold their side past the position's size, every order the planner holds there is
   cancelled, every marked place there is refused `CrossesZero` and every unmarked one
   `Ordinary`, and a crossing intent whose total with them passes the position is refused
   `CrossesZero`, until they end.
7. **Unchanged.** Exit's admission of new places and amends (0063), the checks at submit (0066,
   0153), 0106's emulated-order rules but rule 6's `on_fill`, 0110's crossing size, 0156's
   crossing size, and every state other than Exit.
8. **What it amends and augments.**
   - **0065 rule 8:** its last sentence ("Orders on the reducing side are planned as in any
     state ... left as it is for now (FBC-mfcm)") is replaced by items 1 to 3 and this: orders on
     the reducing side that Exit's admission admits as they rest are planned as in any state,
     each place and amend judged by Exit's admission.
   - **0106 rule 6:** `ExecutionPlanner::on_fill` also builds item 2's cancels in Exit, so its
     "builds only those cancels" reads "builds only cancels".
   - **0110 point 5:** "A live crossing order is held" holds while Exit's admission admits it as
     it rests; one it refuses is cancelled (item 5).
   - **0156 point 5,** on a venue without the flag: "never before either" does not hold for a
     crossing order Exit's admission refuses as it rests, which is cancelled at once (item 5).
   - **0158** (augmented), the 0065 bullet of its "What it amends and augments": in Exit an order
     on the reducing side placed before Exit that its item 2 would refuse as it rests is
     cancelled at the first pass whether or not the consumer moves it, since item 1 refuses it
     too.

## What the owner decides

Approving this text (0149) approves items 1 to 8 and the recommended option of each choice
below, which the Decision states; another option changes the items named.

- **(a) Once a side's total passes the position (item 1).**
  - (a1) Every order the planner holds on the side is cancelled. Recommended: one rule, Exit's
    own measure, nothing to rank between orders. The cost is queue place, as 0106's
    Consequences accept for two emulated orders, and each level still wanted is placed again
    within the position once its order has ended.
  - (a2) The fewest are cancelled, keeping the orders nearest the touch while they fit. More
    queue place is kept, but orders are ranked by a rule no record states, which a later change
    to the planner's levels would have to keep.
- **(b) A live crossing order on a venue without the flag that Exit refuses as it rests (items 5
  and 8).** No venue reaches this before FBC-a4wm.
  - (b1) Cancelled at once, before a fill or the risk window. Recommended: the planner keeps no
    order Exit's admission would refuse, and the IOC, sized within the position when built, can
    pass zero by the uncounted move that left it oversized. The cost is the attempt; the
    consumer names another, sized to the new position.
  - (b2) Left to 0156 point 5's wait. The IOC keeps its chance to fill after a speed bump's
    match, and the position can pass zero by that move, as 0156's Consequences accept for a move
    after the build.

On 2026-12-07, in the main session's chat, asked "Take all 11 recommended record choices?" of the
eleven choices put to the owner that day for FBC-mfcm, FBC-s3p2, FBC-zsfz and FBC-rqz0, the owner
answered, quoted exactly: "Yes, all recommended". The owner chose (a1) and (b1).

## Alternatives

- **Amend to a marked order within the position:** rejected (item 4).
- **Cancel only orders placed before Exit:** rejected. The fills that move the position inside
  Exit (Context) leave marked orders past it too.
- **Leave it to the consumer's book:** rejected. An order equal to its quote is never changed,
  and 0065 rule 8 already took the adding side from the consumer.
- **Clip the crossing intent by every order on its side so it is built beside them:** not taken
  on a venue with the flag. 0110's Alternatives keep reducers alone in its room, and a smaller
  cross would spend the attempt; the cross waits one cancel round trip instead. 0156 point 3
  sizes by every order on a venue without the flag.
- **Run the rule only in `plan`:** rejected, as 0106's Alternatives rejected it for emulated
  orders: a fill between passes would leave the side past the position until the next pass.
- **Leave flagged orders past the position resting on a venue with the flag:** not taken. 0063
  rule 4 sizes flagged orders by the same measure, and no capability declares whether a venue
  resizes or cancels a resting reduce-only order its position no longer covers (0112's
  falsifier names a venue that does not enforce its flag).
- **Cancel the orders the planner does not hold too:** not taken here. 0065 rule 2 and its
  Alternatives keep them the consumer's and the resync's, and the kill switch and fbc-live's
  `Sweep` already end them.

## Consequences

- After a pass or an `on_fill` in Exit, every order the planner holds that Exit's admission
  would refuse as it rests has a cancel built, in flight, or waiting for its acknowledgement.
- **The cost.**
  - The owner's Flatten or Wind-down pulls each unmarked quote on the reducing side that the
    Exit book does not classify, and its level stays empty for a cancel round trip and is
    refused after it.
  - A fill that no order of the side held and that leaves the side past the position cancels
    every order the planner holds there, and each level still wanted is placed again, within the
    position, once its order is terminal, losing its place in the queue.
  - An `on_fill` run before a pass cancels an unmarked order that pass would have marked from
    its level's quote.
  - A cancel built and not yet reported sent is built again by an `on_fill` or pass meanwhile:
    a duplicate cancel, 0065's Consequences' cost.
- **Orders the planner does not hold** (item 6) rest as they are. One Exit's admission would
  refuse can fill past zero, and while they hold their side past the position the planner builds
  nothing there, the owner's crossing intent included, so the Flatten waits for them. After a
  restart a resync registers an earlier run's open orders, which the new planner does not hold.
  Ending them is the consumer's: fbc-live's `Sweep`, which the samples that trade run after each
  reconnect before any place, the kill switch's `Registry::cancel_everything` (0012), or its own
  cancels.
- **The window.**
  - From the owner's Flatten or Wind-down to the first pass or `on_fill` after it, an order this
    rule cancels still rests.
  - Between a fill and its cancel reaching the venue, an order can still fill past zero; so can
    an order between one pass and the next, if the consumer runs no `on_fill`.
  - A fill an order's end did not state counts nowhere until it arrives, so a level placed again
    after that end can pass zero by it; on QFEX, 0166 rule (d)'s wait and FBC-tfxk still apply.
  - On a venue with a reduce-only flag only that flag closes these for an order carrying it
    (0066's Consequences, FBC-zsfz).
- A cross beside a pre-Exit ordinary order whose total with it passes the position goes out one
  cancel round trip after the Flatten, or, if that cancel goes unanswered, once the Unknown
  ladder or a resync ends the order (0005's I5).
- **0166.** This record does not cancel every order from before Exit: a marked one within the
  position stays (item 1). It is not 0166 rule (d)'s first phase, which stands as written, and a
  record that lifts rule (d) cannot rest on this one for it.
- **The consumer's duty** (item 2). No code in this repository calls `on_fill` outside fbc-oms's
  tests, and fbc-live's `Note::Fill` names no market, so a consumer that reads only the link's
  notes runs `on_fill` for every market of the account in Exit.
- **Proof**, in `crates/fbc-oms/tests/`:
  - `planner.rs`: an unmarked order and a side past the position from before Exit each
    cancelled at the first pass, and the levels placed again within the position with no
    further change at the pass after; marked orders within the position left; an unmarked order
    whose level the Exit book classifies kept within the position and cancelled once a fill
    leaves its side past it; marked orders a venue-initiated fill, an untracked own fill or a
    late fill of an ended order left past the position cancelled by `on_fill` and at the next
    pass; `on_fill` cancelling every order once a fill flattens the position and the old
    reducing side once one flips it, and listing a cancel that waits for the acknowledgement;
    an order the planner does not hold left, and the planner's order beside it cancelled;
    nothing cancelled by `on_fill` outside Exit;
  - `crossing.rs`: a cross beside a pre-Exit ordinary order built once that order has been
    cancelled and ended, and a live crossing order a venue fill left past the position cancelled;
  - `not_ours_resting.rs`: an ordinary order past the position cancelled at the first pass in
    Exit with or without an order not ours shown resting.

  On a venue without the flag, item 5's cancel of a live crossing order waits for FBC-a4wm,
  whose proof adds it.

## What would show this was wrong

- An order the planner holds that Exit's admission would refuse as it rests, left in Exit with
  no cancel of it built, in flight or waiting for its acknowledgement, after a pass or an
  `on_fill` that saw it.
- A level cancelled and placed again at successive passes while the position, the book and the
  orders the planner does not hold stayed as they were.
- A crossing intent refused `CrossesZero` at a pass after every order of ours on its side that
  item 1 refuses had ended, for a total those orders made.
- An exit the owner needed that this rule kept from resting, on a venue whose fills no order
  holds arrive so often that every level is cancelled before it fills.
- On a venue without the flag, a Flatten held back attempt after attempt by item 5's cancels of
  crossing orders that would have filled within the position.
