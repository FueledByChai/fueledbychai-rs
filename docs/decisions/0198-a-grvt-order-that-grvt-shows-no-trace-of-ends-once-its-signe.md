# 0198 — A GRVT order that GRVT shows no trace of ends once its signed expiry has passed, amending 0194 and augmenting 0005 and 0187

Status: accepted
Date: 2026-12-27

## Context

0194 item 5 says what ends a GRVT order: its own event, a query's answer or a trustworthy resync. It also wants the
Unknown ladder not to hold one for ever. An order GRVT never received has none of the three:

- it has no event;
- a read by our id finds nothing, which proves nothing, since the order may still be on its way;
- each cancel is answered only as received;
- GRVT's snapshot is declared untrustworthy, so an absence from it does not count (0109).

Such an order would stay Unknown, counted whole on both caps, until a restart (0005).

GRVT differs from the venues before it in one way. Every order carries a signed expiry, which the consumer sets
(0194 item 7). Its trading API page (https://api-docs.grvt.io/trading_api/, read 2026-12-26) lists a refusal for a
create whose signature has expired (2001), and a reason for a resting order cancelled because it has expired. Neither
has been seen live.

## Decision

1. **A fourth way to end a GRVT order.** GRVT's codec may end an order that GRVT has never named to us, once all of
   this holds:
   - its signed expiry passed more than 10 s ago, by our clock;
   - after that moment the codec asked for the order by our id, for the order history and for the fill history;
   - the first answered that nothing was found, and both histories were read to their last page, from at least 10 s
     before the order was sent;
   - none of them names the order, except as refused with nothing traded.
2. **Anything less ends nothing.** A read that failed, was refused, was cut short or cannot be decoded is made again,
   and the order stays counted whole. A stream, an answer or a row that names the order any other way takes it out of
   this rule for good: from then on GRVT has it, and 0194 item 5 alone says what ends it. One refusal does
   neither: that an active order already has this client id (2012). It does not end our order, since the active one
   may be that very order, resting until its expiry; and it does not take our order out of this rule.
3. **The end is the codec's inference, and says so.** It is one order event, cancelled with nothing filled, with no
   venue time or sequence, since GRVT sent none. The codec counts each one apart, and the journal holds the reads it
   rests on. An end the order already has stands.
4. **Why this may free the inventory cap where 0187 would not.** 0187 reads a venue's not knowing an order as no
   proof of a fill of zero, "since its records may lag or forget". Here the fill history is read whole after the last
   moment the order could trade, and an order that filled would be in it. No other venue gains this rule, and
   fbc-oms does not change.
5. **10 s is a reading**, as GRVT's lag bound is. It covers how far GRVT's records may lag, and our clock ahead of
   GRVT's by less than that.

## Alternatives

- **Hold it until a restart**, as QFEX's and Monaco's are (0132, 0187). It is the safest. But one lost request would
  shrink a market's room for the rest of a run that may last weeks, and 0194 asks for a way out.
- **Declare the snapshot trustworthy.** Nothing supports it yet, and the order would then end Lost, whose quantity
  0187 keeps on the inventory cap for ever.
- **End it after a fixed time, with no expiry.** A create still on its way could then rest after its order was called
  gone.
- **Ask for the order by our id alone.** No page says how long GRVT can find an ended order that way, so one that
  filled could be called gone.

## Consequences

- An order GRVT never received takes up both caps until its expiry. A consumer that wants the room back sooner sets
  a shorter one, which also shortens how long any order rests.
- An order GRVT acknowledged, and then shows no trace of, stays counted whole until a restart. Records that
  contradict themselves prove nothing.
- Each such order costs a read by its id and both histories, in the reads' budget. A long history takes many pages,
  so on a busy account the ending comes later than the expiry and its 10 s.
- No page says how long GRVT keeps its histories. This assumes at least as long as the longest expiry, 30 days, and
  the owner's run checks it for the expiry it uses.
- FBC-llua builds the ending and which orders are due. FBC-ry5q builds the reads. Until then nothing calls it.

## What would show this was wrong

- An order ended this way that later fills, rests or appears in any of GRVT's records.
- A create that GRVT accepts after its signed expiry.
- A fill that GRVT's fill history lacks more than 10 s after it happened.
- A clock more than 10 s ahead of GRVT's.
