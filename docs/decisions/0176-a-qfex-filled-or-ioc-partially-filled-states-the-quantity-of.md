# 0176 — A QFEX FILLED or IOC_PARTIALLY_FILLED states the quantity of its trade, so an order's filled part is the quantity we placed less what is left, amending 0132 item 8, 0164 item 2 and 0173 item 2

Status: accepted
Date: 2026-12-15

## Context

- FBC-p4rt. 0132 item 8 reads an `order_response`'s filled part as its `quantity` less its
  `quantity_remaining`, and 0164 item 2 and 0173 item 2 keep the largest that a `FILLED` or an
  `IOC_PARTIALLY_FILLED` states. That takes `quantity` as the order's on every status. The
  committed captures could not test it: production had shown `FILLED` on whole fills only, and
  their scrub zeroed every number (0166's Context).
- The owner's journals of live runs on production in December 2026 hold six partial fills, each of
  a resting post-only order of ours. In all six:
  - the `FILLED`'s `quantity` was the part that traded, equal to the `quantity` of the
    `fill_response` with the same `trade_id`;
  - its `quantity_remaining` was what was left of the order, and the two added up to the quantity
    we placed;
  - the order's `ACK` before it, and the `CANCELLED` that ended the rest, each stated the quantity
    we placed.
- So the codec misread each one. Where less than half had traded, more was left than traded, and it
  refused the frame as malformed: one such frame stopped a live consumer, which stops on a frame it
  cannot read. Where more than half had traded, it stated too small a part, and a total smaller
  than the order's.
- Not seen: a second fill of one order, so whether a later `quantity` is that trade's or the sum so
  far; an `IOC_PARTIALLY_FILLED`; and a partial fill of an order another client placed.

## Decision

1. **An order the codec holds** (0164 item 2). The update of a `FILLED` states as the order's total
   the quantity the codec placed, which the v1 scope never amends (0132), and as its filled part
   that quantity less the frame's `quantity_remaining`. This is right whether a later `quantity` is
   the trade's, the sum so far or the order's.
2. **An `IOC_PARTIALLY_FILLED` of one** states the same total, and the smaller of that part and the
   frame's `quantity`: no capture shows whether a cancelled remainder is still in its
   `quantity_remaining`, and a part never filled would be owed for good.
3. **An order it does not hold.** The frame's `quantity` is stated as the filled part, the least
   that has filled by the six frames above, and no total.
4. **What is refused.** For these two statuses a `quantity_remaining` above the frame's `quantity`
   is no longer an error. One above the quantity the codec placed is. Every other status, and a
   page's order row, is read as before, `quantity` as the order's.
5. **The rest stands**: when the order ends (0132 item 8), what makes it owing (0164 item 3, 0173
   item 3), and fence (c) (0166 item 4, 0175 item 5).

## Alternatives

- **The frame's two numbers added up as the order's total.** Not taken: it holds for a first fill
  only if a later `quantity` is the sum so far.
- **The sum of each frame's `quantity`, or of the `fill_response`s.** Not taken: a missed or a
  repeated frame would miscount, and the filled part is kept as a check on the fills heard.
- **No filled part from these statuses, as from a cancel.** Not taken: fbc-oms and 0164 item 3 use
  it to notice a fill that was missed.

## Consequences

- A partial fill no longer fails to decode, and fbc-oms's record keeps the order's total through it.
- The filled part of an order another client placed may be understated after a second fill.
- No committed capture shows these frames: the tests hold frames of the same members and
  arithmetic, with synthetic ids and quantities.

## What would show this was wrong

- A `FILLED` of an order of ours whose `quantity_remaining`, taken from the quantity placed, differs
  from the sum of its `fill_response`s once all have come.
- An `IOC_PARTIALLY_FILLED` that states a part other than the one its `fill_response`s add up to.
