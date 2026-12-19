# Monaco order requests and answers

What `crates/venues/fbc-venue-monaco` holds its order requests and its reading of their answers to
(`src/exec`, FBC-7pvr): `requests/` for `tests/exec_encode.rs`, `replies/` for
`tests/exec_replies.rs`. Nothing here was recorded from Monaco, and no test sends anything to it;
`SYNTHETIC` says where the values come from.

Sources, cited below by name, each read 2026-12-17:

- **SPEC**: Monaco's OpenAPI document,
  <https://docs.0xmonaco.com/proto-openapi/api/openapi.yaml>. Of the answers' properties it lists
  only the timer's `timeoutMs` as required. Every other one is nullable but a place's `matchResult`
  and that object's `executionPriceRange`, which may be left out.
- **FIELDS**: <https://docs.0xmonaco.com/reference/details/order-fields.md>: each field of an order
  and the combinations taken.
- **MANAGE**: <https://docs.0xmonaco.com/build/manage-orders.md>: the cancel and the dead man's
  switch.
- **LIFECYCLE**: <https://docs.0xmonaco.com/reference/details/order-lifecycle.md>: an order's
  statuses, why it ended, and the answer to an order accepted and then refused.
- **ERRORS**: <https://docs.0xmonaco.com/reference/errors.md>: the envelope, its classes, and the
  one refusal that is plain text.
- **LIMITS**: <https://docs.0xmonaco.com/developers/rate-limits.md>: a 429 and a block at the edge.
- **SIGNING**: <https://docs.0xmonaco.com/reference/http-message-signatures.md>: what is signed.

## `requests/`

One request a file: the method and URL, each header on a line of its own, marked `[redacted]` when
the journal keeps only a keyed hash of its value, an empty line, then the body's exact bytes with no
line end after them.

`requests/oracle.py` wrote them. It uses Python's standard library only and takes the signatures
from `fixtures/monaco/signing/oracle.py`, which first checks itself against published vectors, so no
byte of a request comes from the crate held to them but the client id, which is fbc-core's own
(`SYNTHETIC`). It was run on 2026-12-19 with Python 3.9.6:

```
python3 -I fixtures/monaco/exec/requests/oracle.py
```

Run again it writes the same files. The check never runs it.

| File | Request | Shape |
| - | - | - |
| `place_post_only.http` | a post-only buy, GTC | SPEC `CreateOrderRequest`, FIELDS |
| `place_gtc.http` | a sell, GTC, not post-only, on another pair | the same |
| `place_ioc.http` | a buy, IOC | the same |
| `place_reduce_only.http` | a reduce-only sell, IOC: it states no leverage | the same; FIELDS, `leverage` |
| `place_reduce_only_post_only.http` | a reduce-only post-only sell, GTC | the same |
| `place_cross.http` | a post-only buy under cross margin, at a leverage with a fraction | the same |
| `cancel.http` | a cancel by order id | SPEC `CancelOrderRequest` |
| `dead_man.http` | a pair's timer set to 30 s | SPEC `CancelAllAfterRequest` |
| `query.http` | one order read by id | SPEC `get_order_by_id` |

## `replies/`

One answer a file. The tests name the status each comes with, and make every other answer by
changing these.

| File | Answers | Shape |
| - | - | - |
| `place_resting.json` | 200 to a place that rests | SPEC `CreateOrderResponse`, `MatchResult` |
| `place_filled.json` | 200 to a place filled at once | the same |
| `place_unfilled.json` | 200 to an IOC accepted, then ended with no fill | the same; LIFECYCLE, "Rejected before or after acceptance" |
| `cancel.json` | 200 to a cancel | SPEC `CancelOrderResponse` |
| `dead_man.json` | 200 to the timer, its length and pair echoed | SPEC `CancelAllAfterResponse` |
| `order_resting.json` | 200 to a query: an order resting | SPEC `GetOrderResponse`, bare |
| `order_cancelled.json` | 200 to a query: an order partly filled, then cancelled by the timer | the same; LIFECYCLE, "Terminal reasons" |
| `refusal_code.json` | 400 with a `code` | ERRORS, its own example |
| `refusal_plain.json` | 400 with no `code` | ERRORS |
| `refusal_rate.json` | 429 over a budget | ERRORS, LIMITS |
| `refusal_edge.json` | 429 from the edge | LIMITS, "An edge block" |
| `refusal_region.json` | 451 | ERRORS |
| `refusal_session.txt` | 401 to a request whose session did not verify | ERRORS: plain text, no envelope |
| `refusal_session_envelope.json` | 401 as an envelope with no `code` | ERRORS |
