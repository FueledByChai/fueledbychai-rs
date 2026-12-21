# 0185 — QFEX's get_user_orders page may carry a timestamp beside its orders and TWAPs, which is taken and not read, amending 0132

Status: accepted
Date: 2026-12-21

## Context

- FBC-t5mp. Since about 2026-12-20 18:00 UTC QFEX production answers `get_user_orders` with a
  member no page documents beside the page's arrays. An account with no open order answered:
  `{"all_orders_response":{"orders":[],"twaps":[],"timestamp":1797790412.715}}`.
- The [get_user_orders page](https://docs.qfex.com/websocket/channels/trade/get_user_orders) and
  the [trade AsyncAPI](https://docs.qfex.com/websocket/trade.yaml)'s `AllOrdersResponse`, read
  2026-12-21, still list only `orders` and `twaps`.
- `account_reads::page_rows` refused every member but those two ("an undocumented page
  member"), as 0132's reading of the page asked, so that a page carrying another class of open
  order (a `stop_orders` member) is never taken as complete. The order-entry codec's resync reads
  its pages through it, so every resync failed and every live run on QFEX stopped quoting: the
  owner's live account stopped trading at 2026-12-20 18:13 UTC with no order open.

## Decision

1. An `all_orders_response` may carry one `timestamp` member beside `orders` and `twaps`,
   anywhere among them. It is a JSON number of at least zero; it is taken and not read, so it
   changes neither the page's rows, its fullness nor the resync.
2. A `timestamp` that is not such a number (a string, null, a negative number) refuses the page,
   as a malformed member does today.
3. Every other member beside `orders` and `twaps`, `stop_orders` among them, is still refused,
   since it may list open orders the page would otherwise leave out.

## Alternatives

- Taking any unknown member of the page: a new member here can be a new class of open order, and
  a resync that misses one starts quoting beside an order it does not know. Which unknown members
  may be ignored on every venue is a wider rule, left to its own record.
- Reading the timestamp as the page's as-of time: no page says what kind of time it is, and
  nothing in the resync needs one.

## Consequences

- Live QFEX runs resync again against production as it answers today.
- The page's other members are judged as before, so a further new member stops the resync again
  until a record names it.

## What would show this was wrong

QFEX documenting a different meaning or type for the member, or a page whose `timestamp` turns
out to stand for something the resync must read.
