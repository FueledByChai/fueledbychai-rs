# GRVT order requests and answers

What `crates/venues/fbc-venue-grvt` holds its order requests and its reading of their answers to
(`src/exec`, FBC-llua): `requests/` for `tests/exec_encode.rs`, `replies/` for
`tests/exec_replies.rs`. Nothing here was recorded from GRVT, and no test sends anything to it;
`SYNTHETIC` says where the values come from.

Sources, cited below by name, each read 2026-12-26:

- **TRADE**: GRVT's trading API page, <https://api-docs.grvt.io/trading_api/>, in its full form
  (long member names, not the short ones it also takes).
- **STREAMS**: GRVT's trading streams page, <https://api-docs.grvt.io/trading_streams/>, JSONRPC
  Wrappers: the envelope of every answer on the socket, and its error object, a `code` and a
  `message`.
- **SDK**: GRVT's Python SDK, <https://github.com/gravity-technologies/grvt-pysdk> at commit
  `bb77839e`: which members an order is sent with, and the `0x` before `r` and `s`, which TRADE
  shows in its examples and forbids beside error 2006. A comment of its `grvt_ccxt_ws.py` holds a
  recorded answer to a create.

## `requests/`

One frame a file, its exact bytes, with no line end after them.

`requests/oracle.py` wrote them. It uses Python's standard library only and takes the signatures
from `fixtures/grvt/signing/oracle.py`, which first checks itself against GRVT's published vectors,
so no byte of a frame comes from the crate held to them but the client id, which is fbc-core's own
(`SYNTHETIC`). It was run on 2026-12-27 with Python 3.9.6:

```
python3 -I fixtures/grvt/exec/requests/oracle.py
```

Run again it writes the same files. The check never runs it.

| File | Request | Shape |
| - | - | - |
| `place_post_only.json` | a post-only buy, good till time | TRADE, Create Order; SDK |
| `place_good_till_time.json` | the same, not post-only | the same |
| `place_ioc.json` | a buy, immediate or cancel | the same |
| `place_reduce_only.json` | a reduce-only post-only sell | the same |
| `place_reduce_only_ioc.json` | a reduce-only sell, immediate or cancel | the same |
| `cancel.json` | a cancel by GRVT's id, with no time to live | TRADE, Cancel Order |
| `cancel_by_client.json` | a cancel by our id, with a time to live of 5 s | the same |
| `dead_man.json` | the account's timer set to 30 s | TRADE, Cancel On Disconnect |
| `query.json` | one order read by GRVT's id | TRADE, Get Order |
| `query_by_client.json` | one order read by our id | the same |

## `replies/`

One answer a file, in the envelope STREAMS gives. The tests make every other answer by changing these.

| File | Answers | Shape |
| - | - | - |
| `create_open.json` | a create that rests | TRADE, Create Order, `Order` and `OrderState` |
| `create_pending.json` | a create not yet processed, its `order_id` `0x00` | the same; `OrderStatus`, `PENDING` |
| `create_filled.json` | a create filled at once | the same |
| `create_cancelled.json` | an IOC partly filled, then cancelled | the same; `OrderRejectReason`, `IOC_CANCEL` |
| `create_rejected.json` | a post-only that would have crossed | the same; `FAIL_POST_ONLY` |
| `create_nested.json` | a create that rests, the order one `result` deeper | SDK, `grvt_ccxt_ws.py`, whose comment shows a recorded answer so; TRADE gives the shape above |
| `cancel.json` | a cancel received | TRADE, `AckResponse` |
| `dead_man.json` | the timer received | the same |
| `order_open.json` | a query: an order resting, partly filled | TRADE, Get Order |
| `order_cancelled.json` | a query: the same order, cancelled by its owner | the same; `CLIENT_CANCEL` |
| `refused.json` | an error | STREAMS, `Error`; TRADE, code 2064 |
