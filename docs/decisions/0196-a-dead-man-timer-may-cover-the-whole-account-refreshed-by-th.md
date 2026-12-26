# 0196 — A dead-man timer may cover the whole account, refreshed by the one session that trades it, amending 0182

Status: accepted
Date: 2026-12-26

## Context

0182 lets a session trade behind a timer the venue keeps for each instrument. It leaves out "a venue whose only
timer covers the whole account": one session's refresh would keep another's quotes alive, and the timer would
cancel every client's orders. "It needs its own record."

GRVT's is such a timer (https://api-docs.grvt.io/trading_api/, Cancel On Disconnect):

- Each call sets a countdown for the sub-account, in milliseconds, rounded down to whole seconds.
- When it runs out, GRVT cancels all open orders of that sub-account.
- A value above 300,000 is refused. One from 0 to 1,000 stops the timer by one sentence, while another calls
  1,000 the smallest value accepted.
- The page does not say how late it acts, or whether a timer that fired must be set again.

0121 already has an account-wide protection, but one that acts when a connection drops.

## Decision

1. **The capability states the timer's reach.** `CancelOnDisconnect::DeadMan` gains a mandatory scope,
   `Instrument` or `Account`. Monaco declares the first, and nothing about it changes.
2. **The refresh says what it refreshes:** an instrument or the account. A codec refuses the one its venue does
   not have, `Unsupported`. A length its request cannot state exactly stays `Unencodable`.
3. **0182 holds, with the account in the place of a market.** There is one timer, one refresh in flight and one
   protected time. Until the epoch's first refresh is accepted, and from the margin before the end, every
   market's places, batches and amends are held. Cancels never are. The end of the protection ends the epoch. No
   session stops the timer.
4. **One session for each account.** Only one order-entry session may refresh the timer, since a second would
   keep the first one's orders alive after it died. The session takes the `AccountLease` (0013) and holds it
   until it is dropped. The authority names the lease's venue and account, and a mismatch is refused. A venue
   whose nonces are per account needs the same lease to arm, so such a venue with this timer is refused until a
   record says how the two share it. GRVT's nonces are random. The lease reaches one machine, and one name for
   the account. Item 5 covers the rest.
5. **The consumer's authority is for the whole account.** It says three things: that the timer may cancel every
   order there, whoever placed it, on every market; that each refresh keeps every order there resting; and that
   nothing else sets this timer. An authority that names markets is refused for such a venue, and one for an
   account is refused for a venue with a timer for each instrument.
6. **The markets are still named.** The session takes places on the markets its consumer lists, and on no other,
   as 0182 item 12 has it. That list limits the session, not the timer. An order of ours that a resync shows on
   a market not listed is told to the consumer as unprotected (0080), since each refresh keeps it resting with
   no session working it.
7. **GRVT declares 2 s to 300 s.** Two seconds is the shortest length on which both of the page's sentences
   agree. Its codec refuses a length that is not whole seconds, since GRVT would round it down. GRVT's answer
   says only that the call was received and gives back no length. It is taken as the acceptance all the same,
   since nothing better is documented. The owner's run must show the timer firing before order entry opens
   beyond that run.

## Alternatives

- **Set an account's timer once for each market.** It fits 0182 as written, and is wrong: a refresh for one
  market would extend the protection of another whose own refreshes had failed.
- **Allow several sessions, sharing one refresher.** The refresher could outlive a session that hung, and its
  orders would then rest unprotected.
- **Use 0121's `AccountWide`.** Its protection acts on a drop. A session would think itself covered the moment
  its connection was lost, up to 300 s too soon.
- **GRVT's own cancel on a lost connection.** One of its reject reasons names a connection setting,
  `cancelOrdersOnTerminate`. No page says how to set it. It would cut the time an order rests after a drop, so
  GRVT is asked before the owner's run.
- **Read the account's use from the venue before starting.** No read shows whether another client sets the
  timer.

## Consequences

- One stalled market does not matter, since there is one timer. One stalled session stops every market of its
  account.
- An account can run one session on such a venue. Trading more markets apart means more sub-accounts.
- An order placed by hand on any market of the account is cancelled when the timer runs out, up to its length
  after a Stop.
- fbc-core, fbc-runtime, fbc-oms, fbc-sim and fbc-conformance change where they name `DeadMan` or its refresh.
  The conformance toy and SimVenue gain an account-wide timer, and `caps_truthful` checks each scope.
- The two gaps 0182 leaves open stay open here, over the whole account.

## What would show this was wrong

- An order of the account that rested past the last refresh's arrival plus its length and the time GRVT takes to
  sweep.
- A timer that acts sooner than the length it was given.
- An accepted refresh that leaves the orders already open uncovered.
- Two sessions of this library refreshing one account's timer.
