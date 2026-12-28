# GRVT private streams and reads

What `crates/venues/fbc-venue-grvt` holds its order-entry codec to (`src/exec/codec.rs`, FBC-ry5q):
`tests/exec_codec.rs`, `tests/session.rs`, `tests/conformance.rs` and `tests/no_leak.rs`. Nothing here
was recorded from GRVT, and no test sends anything to it; `SYNTHETIC` says where the values come from.

Sources, cited below by name, each read 2026-12-26:

- **STREAMS**: GRVT's trading streams page, <https://api-docs.grvt.io/trading_streams/>: the
  subscription, its answer, and the frame of each stream, in the full form.
- **TRADE**: GRVT's trading API page, <https://api-docs.grvt.io/trading_api/>: the reads, in the full
  form, sent over the WebSocket in the envelope STREAMS gives.

| File | What it is | Shape |
| - | - | - |
| `subscribed.json` | a subscription answered, no snapshot announced | STREAMS, `WSSubscribeResult` |
| `subscribe_refused.json` | a subscription refused | STREAMS, JSONRPC Wrappers; Order, Errors |
| `order.json` | `v1.order`: an order that rests | STREAMS, Order |
| `fill.json` | `v1.fill`: a trade of that order, as maker, with a rebate | STREAMS, Fill |
| `liquidation.json` | `v1.fill`: a trade GRVT made to liquidate, off the price grid | the same |
| `position.json` | `v1.position`: a short | STREAMS, Position |
| `open_orders.json` | the open orders | TRADE, Open Orders |
| `positions.json` | the positions | TRADE, Positions |
| `order_history.json` | the order history, its last page | TRADE, Order History |
| `fill_history.json` | the fill history, its last page | TRADE, Fill History |
| `account_summary.json` | the account, read for its `event_time` alone | TRADE, Sub Account Summary |

The answer to a read of one order is `fixtures/grvt/exec/replies/order_open.json` or
`order_cancelled.json`, and that of one GRVT has no trace of is `replies/refused.json` with code 1004,
"Data Not Found" (TRADE, errors of Get Order).

What the pages leave open, and how these stand for it:

- The page's frames show an instrument as `selector` though a sub-account is what is subscribed to. So
  do these, and the codec reads nothing of it.
- No page says what a private stream's snapshot holds. The tests make one of a frame by numbering it 0.
- A liquidation's `client_order_id` is not described. `0` is the page's default for none.
