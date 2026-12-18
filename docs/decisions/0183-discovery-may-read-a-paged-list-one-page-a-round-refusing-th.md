# 0183 — Discovery may read a paged list one page a round, refusing the whole list when it shows it changed while read, augmenting 0035 and 0048

Status: accepted
Date: 2026-12-17

## Context

0035 made instrument discovery one round of HTTP requests and said that a venue that pages its
list needs a later record. 0048 let a round name the next, for Paradex's login. No venue here
has paged its list until now.

Monaco does (0180). `GET /api/v1/market/pairs` lists its trading pairs by page number from 1, at
most 100 to a page, and each answer states the page, the page size, the total and the number of
pages. Its API caps the page number at 10000. Its market-data page says pairs "are listed,
delisted and reconfigured while you run", so the list can change between two pages, and no page
says in what order the pairs come.

## Decision

1. **A page is a round.** Discovery may read a paged list through 0048's rounds. The first round
   asks for the first page. Each later round is built only once the answer before it has been
   read, and asks for the next page. A page round signs nothing and reserves no nonce.
2. **The first page fixes how many are read.** The number of pages the first answer states is the
   number read, and never more. A stated number past the limit the venue documents refuses the
   answer, so no answer can keep the plan reading.
3. **A list that shows it changed is refused whole.** The answer is refused, and nothing from it
   is kept, when a later page states another number of pages or another total than an earlier
   page stated, or when any page, the first included, states a page other than the one asked
   for, holds more rows than the page size asked for, or repeats an instrument read on it or on
   an earlier page. A stated page size other than the one asked for refuses it too, since the
   pages would not line up. So do counts that cannot fix how many pages to read: counts the venue
   marks as capped, or a first page that states no pages and still holds rows. The caller runs
   discovery again.
4. **What the reading cannot see is a missed pair, never a wrong one.** A list that changes
   between two pages, or comes back in another order, can move a pair onto a page already read,
   where it is missed. It can also bring a row of another kind, one the reader leaves unread, back
   onto a second page, and that row is not looked at. Neither refuses the answer, and neither
   does a short page or fewer rows than the stated total. Each instrument still comes from one
   row, read whole, and no instrument is listed twice. A missed pair is left out of this
   discovery, as one not yet listed would be, and a later discovery may find it. A pair that is
   not discovered cannot be traded.

## Alternatives

- **Read until a short page, ignoring the stated counts.** No stated number would bound the plan,
  and a list that grew while read would show no sign of it.
- **Refuse a short page or a row count below the total.** A delisting would then fail discovery,
  and so would every run if the venue counts pairs it does not list, which nothing documents
  either way. The pair it protects is one that would not be traded anyway.
- **Refuse a repeated row of any kind.** It would catch a few more changes, but the reader would
  have to read rows it otherwise leaves unread, so a row of a kind the venue adds later could
  refuse the list. A change of order that moves rows onto pages already read would still show
  nothing.
- **Retry inside the plan when the list changes.** It would hide a venue that keeps changing its
  list. The caller already runs discovery again.
- **Ask the venue to filter the list to perpetuals.** Fewer pages, but the venue would decide what
  counts as a perpetual. The rows decide instead, and the count of pages stays small.

## Consequences

- Monaco's discovery (FBC-0b29) reads its pairs this way, one REST request a page.
- A discovery run while Monaco lists a pair may fail and is run again. One run while it lists,
  delists or reorders pairs may miss a pair once.
- A later venue that pages by cursor rather than by number needs its own reading of item 3, since
  no page number can be checked.

## What would show this was wrong

- A discovery that asked for a page past the number its first page stated.
- An instrument built from more than one row, or one instrument listed twice.
- A discovery that fails on every run while the venue's list is not changing.
- A pair the venue lists that discovery misses run after run.
