# 0201 — GRVT's order entry opens on production, and its lists are trusted, on the owner's run

Status: accepted
Date: 2026-12-29

## Context

Order entry on GRVT's production exists under `production_probe` alone until a record rests on the owner's run (0200
item 12), and stays closed if the timer was not seen to fire (0196 item 7). GRVT's lists are declared untrustworthy
until a run measures them. An untrusted list seeds no position, so today no normal session on GRVT can arm a market
at all (0067, 0200).

The owner ran the program on 2026-12-29, on one market, for about five minutes. Every step ended well. Its report,
evidence and a README are in `fixtures/grvt/exec-recorded/run-production/`. What they show:

- **The timer.** Set to 90 s, it cancelled the resting order twice, 0.8 s and 0.2 s after its time: once an order
  that was open at the last refresh, once, set again in a new session after it had fired, an order placed after the
  last refresh. GRVT gave its own reason for it both times.
- **A lost connection.** GRVT left the order open for the 10 s watched. A new session, knowing nothing, found it by
  its client id and cancelled it.
- **The lists.** Read at most every 1.25 s, open orders and positions agreed with the stream 12 times each and fills 6
  times, each time at the first reading.
- **Answers.** Places were answered in 0.12 to 0.21 s, cancels in 0.12 to 0.18 s.
- **A cancel sent right behind its place** won. A post-only order that would cross was accepted, then ended unfilled.

GRVT was also seen to refuse a login by location with HTTP 403 and the error "Access from this location is not
allowed.", and to answer a login without a key with 401. 0194 item 8 counts HTTP 451 alone "until another is seen".

## Decision

1. **`orders` may name GRVT's production.** Under it the four origins are exactly the hosts 0200 item 1 lists, or all
   four are loopback hosts. Any other, or a mix, is refused by its key. This replaces 0194 item 9's limit for
   `orders`. `production_probe` keeps its fence.
2. **GRVT's lists are trusted for positions and for what is open.** `snapshot_source` becomes `Trustworthy`. A resync
   then seeds a market's position. The lag bound stays 10 s: the run saw no lag, and one quiet run is no reason to
   shorten it.
   - **A consumer lets no order end because a list leaves it out.** Trust would allow it, once the Unknown ladder's
     settle time has passed since the order was sent. On GRVT a consumer sets that time to `Duration::MAX`, so it never
     passes.
   - Otherwise an order GRVT never received could end as Lost before 0198 ends it. 0187 would then keep its size on the
     inventory cap until a restart, since GRVT will never show it ended. A lost closing order so held can stop the
     position from being closed.
   - No shorter time is safe. 0198 acts only after the expiry, on whole reads, and an outage or a long history delays
     it with no fixed limit.
   - The library cannot check this: the settle time is fbc-oms's and the consumer's. The crate's documentation says it,
     and `grvt_production` follows it.
3. **A disagreement stops trading.** As 0094 has it for Paradex: a consumer whose position by its fills differs from
   GRVT's, and still differs after one more reading, Stops and places nothing after it.
4. **One supervised session comes first.** The library allows production once this lands. The owner runs FBC-pwzb's
   session before any program quotes on GRVT unattended.
5. **The timer's length is the consumer's.** GRVT does not cancel orders when a connection drops, so an order can rest,
   and fill, for that long. Only 90 s was shown. The range declared stays 2 to 300 s, and the documentation says which
   part was seen.
6. **A login answered 403 with that error is a refusal by region**, as 451 is, and is never worked around. A 403 with
   any other error, or none, stays a refused credential. This amends 0194 item 8 and 0195; FBC-069l builds it.

## Alternatives

- **Open `orders` and leave the lists untrusted.** It would open nothing: no market could be armed.
- **A second fenced mode for the supervised session.** The owner's caps already bound that session, and every order
  passes them in one place (0013). A mode would be built, reviewed and removed for one run.
- **Wait for more runs.** A longer probe repeats these steps. What is still unknown, load and larger sizes, shows only
  in a real session.
- **Shorten the lag bound to what was seen.** It would free exposure sooner on the evidence of a quiet market.

## Consequences

- A program that sets `orders` with GRVT's hosts can place orders of any size its own caps allow.
- 0198 turned down trusting the snapshot because nothing supported it yet and because of 0187's effect. The run is the
  support, and item 2's settle time avoids the effect. 0198's rules are unchanged, its limits too: an order GRVT named
  and then shows no trace of stays counted whole until a restart.
- An order whose fate is not known counts whole on both caps until it is heard of or 0198 ends it, and a close behind
  it waits as long. A shorter expiry shortens that wait.
- Not shown, and so relied on from GRVT's pages or not at all: a partial fill; a short position; a resting order that
  fills; a busy market; the rate limits; a used nonce; how an untriggered stop order is listed; how long the histories
  are kept; any timer length but 90 s.
- The answer times are one machine's over its own network path, and promise nothing to another.

## What would show this was wrong

- A list that omits an open order, or a position that differs from the fills, more than 10 s after the change.
- An order of the account that rested well past the timer's length after the last refresh.
- A 403 with that error given to a caller whose location GRVT accepts.
