# 0178 — With both of the consumer's status keys set, QFEX's adapter re-reads each subscribed market's trading status from GET /refdata; a lost read changes nothing, and a market no read has shown for the consumer's bound is halted, augmenting 0130

Status: accepted
Date: 2026-12-15

## Context

- FBC-64hq. The QFEX adapter reads a market's trading status once, from discovery's `GET /refdata`,
  and declares `FeedSource::None` (0130 item 2). A market QFEX suspends later is never reported, and
  one suspended at discovery stays halted after QFEX resumes it. 0175 lets a session go on trading by
  itself, so nobody may be there to run discovery again.
- What QFEX's documentation says (docs.qfex.com, read 2026-12-15):
  - A symbol is `ACTIVE`, `INACTIVE` (suspended for a time) or `DELISTED` (for good). An order on a
    symbol QFEX takes no orders for is answered `REJECTED_MARKET_CLOSED`.
  - Markets trade around the clock. No page names an auction, a pre-open or a schedule of closes. A
    stock split suspends trading and re-opens positions at once; which status shows it is not said.
  - No limit on REST reads is given.
- What the public endpoint answered (read without credentials, 2026-12-15):
  - The whole list was 586 kB for 342 symbols, suspended and delisted ones among them. With
    `?ticker=` and one symbol it was 1 to 2 kB, that symbol alone, and for a symbol that does not
    exist an empty list. Two tickers in one request gave one symbol or none.
  - `Cache-Control` was `public, max-age=5, s-maxage=5, stale-while-revalidate=30`, and copies of the
    whole list came up to 64 s old by their `Age`. No field of the body says when it was made.
- What a halt does. fbc-oms plans no place and no amend on a halted market, reducing orders
  included, while a replace's cancel still goes out (0111 item 2). So a wrong halt takes a market's
  quotes away one by one and holds back a Flatten. A late halt, by QFEX's pages, costs refused
  places, and repeated ones are a stop that waits for the owner (0166 item 10 (i), kept by 0175 item
  7).
- Hibachi's poll halts every market on one failed read (0130 item 4), because a reopening auction may
  hide behind it. QFEX documents none, and a poll that runs all day will lose reads.

## Decision

1. **Off unless the consumer sets both keys**, `qfex.status_interval` and `qfex.status_max_age`, each
   a positive whole `<n>ms` or `<n>s`. With neither, nothing changes: no endpoint is planned and the
   caps declare `None`. With both, `plan_md` plans a poll endpoint (0027) beside the socket, with the
   same subscriptions, and the caps declare `Poll`, whatever `qfex.exec.mode` says. Refused before
   anything opens, naming the key: one key without the other, a zero, an interval no longer than
   `qfex.rest_timeout`, a maximum age shorter than three intervals, and, with both, discovery's
   `qfex.rest_url` or `qfex.rest_timeout` missing or malformed. An empty set still plans nothing.
2. **The reads.** One `GET /refdata?ticker=<symbol>` for each subscribed market, the first as soon
   as it is subscribed and then one per interval, each charged as discovery's read is
   (`OpKind::Rest`, Normal). A market has one read in flight: a read due while the last is
   unanswered waits for that answer. A market removed and subscribed again is read afresh, and the
   answer to a read sent before its removal changes nothing.
3. **What an answer shows.** For the market it was asked for: `ACTIVE` is Trading, `INACTIVE` Halted
   and `DELISTED` Delisted, by the one function discovery uses. Any other status, or none that can be
   read, is Halted. A status is reported once, when it differs from the last reported (0130 item 1).
   Discovery keeps its own rule and refuses a list with an unknown status whole.
4. **What shows nothing changes nothing.** That is a read that fails, an answer that is not a refdata
   list, and a list without the market, a null or empty one included.
5. **The bound.** A market is Halted once the last read that showed it was sent longer ago than the
   maximum age. This is checked just before each read is sent, so at most one interval late. Until a
   read has shown a market, its age counts from the first timer after it was subscribed. A market
   reported Delisted stays so. By item 1's rules, while the process runs on time, one read that
   shows nothing never halts a market: it takes at least two in a row. A process that stood still
   past the bound halts each market until its next answer, with no read lost.
6. **Resuming.** The next read that shows the market `ACTIVE` reports it Trading. There is no window
   after a reopening.
7. **A cached answer counts as of its read's send.** The codec reads neither `Cache-Control` nor
   `Age`. So the bound says how long QFEX's endpoint has not answered, not how old an answer is.
8. **A market just subscribed**, for the first time or again, is reported at its first answer. Until
   then the status last reported for it stands, or the spec's if none was (0130 item 2). The codec
   keeps nothing of a market whose last subscription was removed, nor of any once the set was empty.
   So its age starts again too, and in an outage what was last reported may stand for one more
   maximum age. 0130 item 4 keeps Hibachi's poll open on an empty set so that no halt is forgotten
   before its reopening window has passed; here there is no window (item 6).

## Alternatives

- **Halt every market on one failed or refused read, as Hibachi's poll does.** Not taken: it would
  save refused places, and the stop repeated ones bring, only where a read is lost just as QFEX
  suspends a market, and would cost a halt on every network fault.
- **Never halt on age.** Not taken: a poll that had stopped answering would still be declared `Poll`.
  A consumer that wants nearly this sets a long maximum age.
- **One read of the whole list.** Not taken: it is some 300 times the bytes, parsed on the thread that
  trades and journaled whole, which could fill the journal to its soft limit (0139).
- **Halt a market at once when a list leaves it out.** Not taken: no page says what an absence means.
- **Required keys.** Not taken: every consumer would have to configure the poll, and take its halts,
  to get any later fix, and a replay of an older recording would plan another endpoint.
- **The refdata WebSocket channel.** Not taken: its page shows no status and no subscribe message.

## Consequences

- A consumer that sets neither key sees no change. One that sets both gives the venue two connection
  numbers, not one, for each time its desired set goes from empty to not, and passes each
  `MdEvent::Status` on as `PlanVenue::status`.
- A change is seen late by up to an interval, the answer's time and the cache's age. By the headers
  above, at an interval of up to 35 s a read may be answered with the copy an earlier one fetched,
  and under 5 s it usually is; copies older than that were seen. The poll does not prevent the
  refusals of places sent meanwhile, so the rule that repeated ones are a stop stands with the poll
  on (0166 item 10 (i), 0175 item 7).
- An outage of QFEX's REST longer than the bound halts every market, though the markets may trade.
  No place is then planned on them, reducing orders included, so a Flatten or Wind-down places
  nothing until a read is answered, and the owner's way out meanwhile is by hand (0166 item 10 (d),
  0175 item 6). The event does not tell such a halt from QFEX's own; the journal does.
- Each read opens a connection of its own, its TLS handshake included, on the thread that trades,
  and markets subscribed together are read at the same instant. So each interval costs that thread a
  little work for every market, and a cancel due at that instant waits for the step under way.
- Each answer is journaled whole, headers included, under Normal. The journal's format does not
  change, and decoder replay gives the same events.

## What would show this was wrong

- A market that refuses orders `REJECTED_MARKET_CLOSED` while `/refdata` shows it `ACTIVE` for longer
  than an interval and the cache's age.
- An `Age` in the journaled headers longer than the consumer's maximum age.
- An order of ours filled in an auction, or at a price only a reopening explains, after Trading.
- A suspended market that QFEX leaves out of its answer, not shows `INACTIVE`.
