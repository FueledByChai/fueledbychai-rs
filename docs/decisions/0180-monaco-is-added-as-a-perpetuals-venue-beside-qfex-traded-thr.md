# 0180 — Monaco is added as a perpetuals venue beside QFEX, traded through a delegated agent that cannot withdraw, with order entry gated on a testnet run, amending 0117

Status: accepted
Date: 2026-12-17

## Context

On 2026-12-17 the owner asked what it would take to add Monaco (https://docs.0xmonaco.com) to this
library in well under the six weeks QFEX took, and confirmed a draft of the work the same day.
Monaco is an exchange on the Sei chain for spot and perpetual futures. Decision 0117 orders the
venues and does not name it.

What Monaco's pages say, read 2026-12-17, that shapes the work:

- Orders and cancels go over HTTP or gRPC. Its WebSocket carries market data and account events only.
- It has no API keys. A wallet signs a challenge, which registers an ed25519 session key, and that key
  signs every request (https://docs.0xmonaco.com/developers/accounts/wallets.md).
- An owner can register a second wallet as a **delegated agent**, under a policy naming its markets,
  actions, order types, times in force, leverage, order size, source addresses and expiry. Monaco
  refuses withdrawals and collateral moves out of the account from such a session whatever the policy
  (https://docs.0xmonaco.com/reference/details/delegated-agent-rules.md).
- No page describes cancel-on-disconnect. A timer cancels resting orders unless it is set again in
  time (`POST /api/v1/orders/cancel-all-after`), from 5 to 900 seconds.
- A cancel names an order by Monaco's order id only.
- It has a testnet with the same API. Its pages also say that reads can lag, without a firm bound.
- A signed request is accepted again, unchanged, for 30 seconds
  (https://docs.0xmonaco.com/reference/http-message-signatures.md).

## Decision

1. **Monaco starts now, beside QFEX.** This adds to 0117's order and changes nothing else in it:
   Hibachi's work is paused at the owner's word, and GRVT, IBKR and Hyperliquid keep their later place.
2. **The first version is small.** One account, one perpetual market per session, post-only GTC and
   IOC limit orders, the reduce-only flag, and cancels by order id. Replace, batches, market orders,
   spot, margin sub-accounts, requests for quotes, TWAP, take-profit and stop-loss orders are each a
   later ticket.
3. **The library signs in as a delegated agent, and only as one.** Its configuration names the owner's
   Monaco id and the agent wallet's key. A sign-in with no active delegation from that owner is
   refused. The owner's own wallet key is never given to this library, its configuration or the
   machine it runs on. The owner sets and renews the policy in Monaco; no code here does.
4. **Cancel-all is declared unsupported.** A place still in flight over HTTP can reach Monaco after a
   cancel-all written later (0181), and rest. fbc-oms then cancels each order by name, as it does on any
   venue that declares no instrument cancel-all. The timer is the backstop once the session stops
   refreshing it (0182), and not before.
5. **No place is repeated.** Monaco answers a repeated `idempotencyKey` with the first result for 15
   minutes. That is never used to send a place again: one whose fate is not known is `Unknown` (0005).
6. **A region refusal is reported, never worked around.** Monaco answers HTTP 451 `REGION_RESTRICTED` to
   a write from a place it does not serve. The adapter reports it apart from every other refusal, sends
   no further place in that session, and leaves stopping to the consumer. Whether an account may trade
   there is for the consumer and Monaco's terms.
7. **Order entry is gated.** The factory declares `exec: None` and `Readiness::Record` until its order
   entry is built, and then opens it on Monaco's testnet or a loopback address only. Mainnet order entry
   needs a later record, based on an owner-run testnet session (BT-803).
8. **A request's signature is kept as a credential.** 0006 keeps order signatures in clear because they are
   not secret. Monaco's can be used again for 30 seconds, as a bearer header can, so the journal keeps it
   only as a keyed hash, as 0006 has it for authorization headers. An exact replay does not compare it
   (0142).

## Alternatives

- **Sign in with the owner's own wallet.** Simpler by two sign-in rounds, but that key can withdraw
  everything, and it would sit on the trading machine.
- **Have the owner sign in by hand and give the library only the session key.** A session key is also
  the account's full credential until it ends, and a session lost overnight would need the owner.
- **Use Monaco's Rust SDK.** It owns its sockets, clock and retries, and resends orders on its own
  schedule, against 0002 and 0005. It may serve as a test oracle.
- **gRPC instead of HTTP.** The runtime speaks HTTP/1.1 and WebSocket only (0019), and gRPC adds a
  stack with no order path that HTTP lacks.
- **Wait for Hibachi.** Its work is paused, and Monaco shares nothing with it that would have to
  come first.

## Consequences

- Monaco needs two things of the runtime that no venue has needed yet: orders over HTTP (0181) and a
  dead-man timer (0182). They come before its order entry, and both stay free of Monaco's name.
- The owner has steps no agent can take: a client id for each network from Monaco, an agent wallet and
  its policy, testnet funds, and renewing the policy before it expires (at most 180 days).
- A session never outlives the delegation. Monaco says open orders are not cancelled when the owner
  shortens or revokes it, and does not say what happens to them when it expires. The timer covers both.
- The timer cancels every order the account has resting on the session's market, one the owner placed by
  hand included (0182 item 12).
- It leaves two kinds resting: untriggered take-profit and stop-loss orders on an open position, and
  reduce-only TWAPs (https://docs.0xmonaco.com/build/manage-orders.md). The first version places neither.
  A ticket that adds one says what protects it.
- With cancel-all undeclared, stopping costs one request an order. The first version holds few orders.
- A place that was never answered has no Monaco id until an order event or a resync shows it. No cancel
  can name it before then. What ends it is the session stopping, so that the timer fires.

## What would show this was wrong

- A withdrawal or a collateral move out of the account that a delegated session was allowed to make.
- Monaco's testnet answering orders, cancels or the timer otherwise than its mainnet does.
- A need for cancel-all: more resting orders than can be cancelled by name in the time a stop has.
