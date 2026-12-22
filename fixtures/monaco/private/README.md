# Monaco private frames and account reads

What `crates/venues/fbc-venue-monaco` holds its order-entry codec's decoding to (FBC-rpu3), in
`tests/exec_codec.rs`; `fixtures/monaco/conformance/` holds cases built from them. Nothing here was
recorded from Monaco, and no test sends anything to it; `SYNTHETIC` says where the values come from.
One frame or answer a file, and the tests make every other by changing these.

Sources, cited below by name, each read 2026-12-21:

- **ACCOUNT**: <https://docs.0xmonaco.com/reference/details/ws-account.md>, the account channels'
  payloads.
- **WS**: <https://docs.0xmonaco.com/reference/websockets.md>, the socket's messages.
- **SPEC**: Monaco's OpenAPI document,
  <https://docs.0xmonaco.com/proto-openapi/api/openapi.yaml>.
- **LIFECYCLE**: <https://docs.0xmonaco.com/reference/details/order-lifecycle.md>, an order's
  statuses and why it ended.

| File | What it is | Shape |
| - | - | - |
| `authenticated.json` | the answer to `Authenticate`, for the agent's own user | WS |
| `orders_snapshot.json`, `positions_snapshot.json` | a channel's snapshot, with nothing open | ACCOUNT, "Orders snapshot", "Positions snapshot" |
| `account_snapshot.json` | the margin account's health as the channel opens | ACCOUNT, "Account snapshot" |
| `order_placed.json` | a buy that rests | ACCOUNT, "Order event frame", "Order fields" |
| `order_maker_fill.json` | the same order, partly filled by one trade as the maker, its fee a rebate | the same |
| `order_taker_fill_of_three.json` | an order filled by three trades in one event: the first one's id and price, the sums of size and fee | the same |
| `order_matched_nothing.json` | an order accepted, matching nothing | the same |
| `order_partially_cancelled.json` | part of an order cancelled, the rest open | the same |
| `order_cancelled.json`, `order_rejected.json`, `order_expired.json` | an order's end, each with its reason | the same; LIFECYCLE, "Terminal reasons" |
| `position_open.json` | a long position | ACCOUNT, "Position update frame" |
| `position_closed.json` | the same position closed, its size the one traded in its life | the same |
| `position_valuation.json` | its value at a mark, with no size | ACCOUNT, "Position valuation frame" |
| `account_update.json` | the margin account's health, live | ACCOUNT, "Account frame" |
| `trades_of_three.json` | the trade history's rows of the three-trade fill, newest first | SPEC, `GET /api/v1/accounts/trades` |
| `trades_maker.json` | its row of the maker fill | the same |
| `positions_list.json` | an open short, as the resync reads it | SPEC, `GET /api/v1/positions` |

The rows of an order are those of `fixtures/monaco/exec/replies/`.
