# 0197 — A venue that takes a 64-bit client id gets a layout and a sequence floor that fit it, augmenting 0004

Status: accepted
Date: 2026-12-26

## Context

0004 gives every client id a tag, a namespace of 16 bits, a sequence of 64 bits and a check value. No layout fits
in 64 bits. `CidMint` also starts each sequence at the wall clock's milliseconds times 4096, so that ids never
repeat even when the stored high-water mark is lost. In 2026 that start needs 53 bits. With the namespace it is 69.

GRVT's client id is an unsigned 64-bit number written in decimal (https://api-docs.grvt.io/trading_api/,
`client_order_id`). It asks API clients to generate a random id from 2^63 to 2^64 - 1, since its own web interface
draws from below that. Ours are in that range but not random, so that they can be recognised as ours. It refuses an
id that an active order of the sub-account already has.

`ClientIdFormat::Numeric` takes 20 digits as its limit, but refuses every id minted today as too long for it. Such a
session would send no order at all.

## Decision

1. **A new layout, `ClientIdFormat::U64`.** From the top: one bit set, the namespace (16), the sequence (38) and
   a check value (9), written in decimal with no leading zero. Every id is at least 2^63.
2. **The top bit stands for the tag.** There is no room for a version number. A second 64-bit layout would be a
   format of its own.
3. **A sequence floor that fits.** For this format `CidMint` starts at the seconds since 2026-01-01 00:00 UTC,
   times 256, or above the high-water mark or the snapshot's highest, whichever is largest. The other formats
   keep their floor.
4. **The mint is told its format**, and refuses to mint past what the format holds (`IdError::Exhausted`). An id
   that cannot be written is then never made.
5. **Decoding stays exact.** Only what this codec would write decodes. Anything else is `Unparseable`, a number
   below 2^63 included.

## Alternatives

- **Shorten the sequence in `Numeric`.** Its fixed digits leave 7 for the sequence in 19, which is 9,999,999
  orders, and it falls below 2^63.
- **Keep a table from random 64-bit ids to ours.** An id would then mean nothing after a restart that lost the
  table, and an order found resting could not be recognised as ours (0013).
- **A smaller namespace.** 0004 has one namespace across every venue. A second kind would need its own lease.
- **Drop the clock from the floor.** A lost high-water file would then always repeat ids.
- **Give the mint the time of each id, and refuse one ahead of the clock.** It would close the gap a lost mark
  leaves. It would also refuse orders in a burst, and change every caller, to cover a file the consumer already
  keeps.

## Consequences

- The floor lasts until 2060.
- The high-water mark matters more than it did. A start that has lost it repeats ids whenever its floor is not above
  every sequence the namespace has already minted. That happens within the same second, after a clock set back, or
  after any earlier run, not only the last, minted faster than 256 a second and the clock has not yet caught up.
  GRVT refuses a repeat only while the first order is active, so a late event of an ended order could then be read
  as the new one's. The consumer that loses the mark waits, or takes another namespace.
- A mark written under another format is too large for this one. A namespace stays with one format.
- The check is weak: 9 bits. Of random ids at or above 2^63 from other software, one in 512 reads as canonical,
  and one in about 34 million as our own namespace's. The first kind changes nothing, since fbc-oms treats
  another namespace's order as it treats one it cannot read. The second would be taken for ours.
- Every caller of `CidMint::new` states its format.

## What would show this was wrong

- An order of another program that this library took for its own.
- A venue that returns the number changed, for example through a JSON reader that keeps 53 bits.
- An id repeated by a session that had its high-water mark.
