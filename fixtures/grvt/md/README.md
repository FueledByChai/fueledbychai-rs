# GRVT market-data fixtures

Hand-built frames of GRVT's public market-data WebSocket, one per file, for
`crates/venues/fbc-venue-grvt`'s codec tests (FBC-asng). Nothing here was recorded from GRVT, and no
test sends anything to it; `SYNTHETIC` says where the values come from.

Sources, cited below by name, each read 2026-12-26:

- **API**: GRVT's overview, <https://api-docs.grvt.io/>: the JSON-RPC request and its answer, the
  `/ws/full` and `/ws/lite` variants, and what a sequence number and an event time are.
- **STREAMS**: GRVT's market-data streams, <https://api-docs.grvt.io/market_data_streams/>: each
  stream's selectors, its feed's fields and its error codes.
- **FUNDING** and **MD TICKER**: GRVT's market data API,
  <https://api-docs.grvt.io/market_data_api/>, Funding Rate and Ticker.
- **Watch**: two short reads of the public WebSocket, and one of the FUNDING call, on 2026-12-26
  without a login. Only the shapes and the unit below that the pages leave open are taken from them,
  and no value of theirs is in a fixture.

## Hosts

No host is written in code: the consumer configures `grvt.data_ws_url`. The pages' examples give the
market-data hosts: production `wss://market-data.grvt.io`, testnet
`wss://market-data.testnet.grvt.io`, staging `wss://market-data.staging.gravitymarkets.io`, each
with the path `/ws/full`.

## Answers

| File | Shape |
| --- | --- |
| `subscribed` | the answer to a subscription: `result` with `stream`, `subs`, `unsubs`, `num_snapshots` and `first_sequence_number` (STREAMS); that number as a string, and `latest_sequence_number` beside it (Watch; STREAMS writes the first as a number) |
| `unsubscribed` | the answer to its end: `result` with `stream` and `unsubs` (STREAMS, Watch; `method` is `"unsubscribe"` by Watch and `"subscribe"` in STREAMS's example, and the codec does not read it) |
| `refused` | an `error` with a `code` and a `message`, naming no stream (Watch; code 3000 is STREAMS's); the tests put other codes in it |

The tests set each one's id, stream and selector to those of the request it answers. The answers
came out of the order the requests were sent in, each ahead of its stream's first frame (Watch).
`num_snapshots` was 1 for a book and a ticker, and for trades as many as the past ones that then
came (Watch).

## Stream frames

Each holds `stream`, `selector`, `sequence_number`, `feed` and `prev_sequence_number` (STREAMS). A
snapshot, and each past trade, is numbered 0 (API) and names 0 before it (Watch); each change is one
more than the last (API). A stream ended and asked for again sends a new snapshot numbered 0, and
its changes go on from the numbers before (Watch). The selector carries its rate (Watch; STREAMS's
examples leave it out). Prices are on the grid of `fixtures/grvt/rest/`: BTC's tick 0.2 and step
0.002, ETH's 0.05 and 0.01.

- `v1.book.d` (STREAMS, Orderbook Delta): `bids` and `asks` of `price`, `size` and `num_orders`, a
  removed level's size `"0.0"` (Watch). `book_snapshot`, then `book_101` to `book_104` in sequence;
  `book_snapshot_102` is the whole book at `book_102`'s event time; `book_snapshot_2` and `book_201`
  follow a second subscription; `book_snapshot_eth`, `book_eth_51`, and `book_eth_53`, one lost
  before it.
- `v1.mini.d` (STREAMS, Mini Ticker Delta): `mini_snapshot` states every field; `mini_301` the bid's
  size alone, `mini_302` nothing of the touch, `mini_303` the ask, `mini_305` one lost before it.
- `v1.trade` (STREAMS, Trade): `trade_past` and `trade_past_2`, sent first on every subscription;
  `trade_501`, `trade_502` and `trade_504` live, `trade_503_rfq` agreed off the book, `trade_506`
  one lost before it. A `trade_id` is two numbers joined by a hyphen (STREAMS, Watch).
- `v1.ticker.d` (STREAMS, Ticker Delta): `ticker_snapshot` every field; `ticker_701` the mark alone,
  `ticker_702` one side of the volume and the open interest, `ticker_703_reduce_only` the status,
  `ticker_704_funding` the funding rate alone, and negative, `ticker_705` one lost before it;
  `ticker_snapshot_eth` the other market's. The prices of a perpetual that do not apply are
  `"0.0"` (Watch). `status` was `ACTIVE` in the snapshot of a live market and `DELISTED` in a
  delisted one's, whose `next_funding_time` was long past (Watch).

`funding_rate` is a percentage an interval of `funding_interval_hours`, a JSON number the snapshot
carries (Watch); STREAMS speaks of it but lists no such field. FUNDING gives its own rate in
percentage points, and the stream's current rate and that call's last settled ones were on one
scale, 0.01 for both among them (Watch). STREAMS and MD TICKER disagree: both say centibeeps. No
page says who pays when an ordinary perpetual's rate is positive. The rate was a string in every
frame seen (Watch), as STREAMS's table lists it, while STREAMS's example shows a JSON number. A
known limit: the codec counts a number as unreadable and reports no funding from it.

`open_interest` has nine decimals, finer than BTC's step of 0.002 (Watch; STREAMS says "base asset
decimal units").

`ticker_snapshot`'s `funding_rate_long_apr_pct`, `funding_rate_short_apr_pct`, `long_open_interest`
and `short_open_interest` follow STREAMS's example; none was seen on the public WebSocket, and the
codec reads none.
