# 0194 — GRVT is added as a perpetuals venue, its orders over the WebSocket and its first order-entry run on production, amending 0117 and 0193

Status: accepted
Date: 2026-12-26

## Context

On 2026-12-26 the owner asked for GRVT (https://api-docs.grvt.io) to be added to this library as Monaco was (0180),
and chose the full plan, order entry included. 0117 has GRVT keep its "later place in the roadmap".

What GRVT's pages say, read 2026-12-26, that shapes the work:

- Orders, cancels and every account read are JSON-RPC calls on the trade WebSocket, or HTTP requests
  (https://api-docs.grvt.io/trading_api/).
- An API key, posted to a login endpoint, returns a session cookie and an account id. The WebSocket's opening
  handshake carries both (https://api-docs.grvt.io/, https://api-docs.grvt.io/api_setup/).
- Each order is signed with a secp256k1 key as EIP-712 typed data, under a random 32-bit nonce and an expiry at
  most 30 days away.
- `cancel_on_disconnect` is a countdown of at most 300 s. Unless it is called again in time, it cancels every
  open order of the sub-account.
- A cancel names an order by GRVT's order id or by ours. One by ours also blocks a create that arrives after it,
  for a time to live of 100 ms by default and 5 s at most. The answer to a cancel says only that it was
  received.
- Cancel-all "may not match new orders in flight".
- Rate limits count by main account, across all its sub-accounts, WebSocket calls included
  (https://help.grvt.io/en/articles/9636566).
- GRVT bans people and entities of some countries
  (https://help.grvt.io/en/articles/9711621-restricted-jurisdictions).

This library is public and open source (0001), so its users are not the owner alone.

## Decision

1. **GRVT starts now.** This adds to 0117's order and changes nothing else in it.
2. **The first version is small.** One sub-account, one perpetual market per session, post-only good-till-time
   and IOC limit orders, the reduce-only flag, and cancels by either id. Bulk orders, replace, market orders,
   fill-or-kill, RPI, trigger orders, requests for quotes, spot, options and the stable perpetuals are each a
   later ticket.
3. **Orders go over the WebSocket.** Account reads go there too. The one HTTP request of its order entry is the
   login. 0181 is not needed.
4. **The key can trade and no more.** The consumer makes the API key and its signing key in GRVT with the trade
   permission alone. No code here builds a transfer, a withdrawal or a change to a key. The library cannot check
   which permissions a key has, and its documentation says so.
5. **A cancel's answer ends no order.** The codec reports it as provisional, never final. The order's own event,
   a query's answer or a trustworthy resync ends the order. A cancel by our id asks for the longest time to
   live. fbc-oms's Unknown ladder takes a final answer to its last-resort cancel as the order's end, and waits
   for one otherwise. The ticket that builds GRVT's cancels first shows, in a test, that the ladder neither ends
   such an order early nor holds it for ever.
6. **Cancel-all is declared unsupported**, since it can miss an order in flight. fbc-oms cancels each order by
   name. The timer is the backstop.
7. **Every order's expiry is the consumer's setting**, with no default. GRVT cancels a resting order when its
   signature expires, so it is also the longest an order rests.
8. **Who may trade there is for each consumer and GRVT's terms.** The library does not judge it. A refusal by
   region is reported apart from every other, and never worked around. No further place goes out in that
   session, and stopping is left to the consumer. GRVT's pages give no code for one, so only HTTP 451 counts as
   one until another is seen. Any other refusal is reported as a refusal, with its status.
9. **Order entry is gated.** The factory declares `exec: None` and `Readiness::Record` until its order entry is
   built. It then opens on a loopback address, or on GRVT's production under a `production_probe` mode alone
   (0193 item 8). Every origin, the login's included, is GRVT's exact production host for it, or all are
   loopback. That mode needs a record of its own before the first run. 0193 item 8 has a later venue's first run
   at its smallest size. That cannot hold here: on some GRVT markets the smallest size is worth less than the
   smallest order value GRVT accepts. The mode's record sets the fence.

## Alternatives

- **Orders over HTTP, as Monaco.** It works, but the WebSocket keeps one connection in order and needs no
  request of its own for each order.
- **Log in with a wallet's signature in place of an API key.** GRVT offers it, for the account's main wallet.
  That key would then sit on the trading machine.
- **Market data only.** It needs none of the records beside this one. The owner chose the full plan.
- **GRVT's testnet first.** 0193 item 8 already decides against it for a venue added later.

## Consequences

- GRVT needs three things no venue has needed yet: a login before the handshake, a timer over the whole account,
  and a client id that fits in 64 bits. Each has a record beside this one, and none names GRVT in code outside
  its crate.
- It needs a source of random nonces for production, which fbc-runtime does not have.
- Sessions on sub-accounts of one main account share its rate limits, and none can see what the others spend.
  The consumer divides them. A session whose refresh is refused for its rate loses its timer's protection.
- A 25 ms hold applies to every order that is not post-only. The scope FBC-xmll adds states it exactly. Until
  then GRVT's caps overstate it, as Monaco's do.
- The timer, the login's lifetime and the lag of account reads are known from GRVT's pages alone, or not at all,
  until the owner's production run.

## What would show this was wrong

- An order, a cancel or an account read that GRVT takes over HTTP only.
- A transfer or a withdrawal that a key with the trade permission alone was allowed to make.
- A need for cancel-all: more resting orders than can be cancelled by name in the time a stop has.
