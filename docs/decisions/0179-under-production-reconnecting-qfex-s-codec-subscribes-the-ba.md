# 0179 — Under production_reconnecting, QFEX's codec subscribes the balances channel and pushes each balance_response as the account's balance, and a balance refused, missing or not as documented does not stop trading but in the cases listed, augmenting 0175, amending 0134 items 5 and 6 for this mode and 0166 items 10 (h) and 16

Status: accepted
Date: 2026-12-15

## Context

- FBC-b4l1. The owner wants the live dashboard to show the account's balance. fbc-core has
  `ExecEvent::Balance { equity, available }`, which Paradex's codec pushes and QFEX's does not.
  Nothing in fbc-oms, fbc-live or fbc-runtime acts on it: it is for display.
- What QFEX documents (read 2026-12-15):
  - The trade connection has a `balances` channel (https://docs.qfex.com/websocket/trade.yaml). QFEX
    confirms the subscription, then sends a `balance_response` at once from a cache, "a default
    zero-valued object" when the cache is empty, then one every 60 s and on events such as a trade.
  - Its definitions page (https://docs.qfex.com/qfex/definitions) gives the equity: available
    balance is equity less margin, and margin is position margin plus order margin. Equity counts
    unrealised profit and loss.
  - Its API keys page (https://docs.qfex.com/api-reference/api-keys) says a key needs the View
    balance (`view_balance`) permission to read balances. It does not name this channel. The live
    key may lack the permission, and the channel may then be refused.
  - Its errors page (https://docs.qfex.com/websocket/errors) gives one error message for every
    channel, with the code `PermissionDenied` for a missing permission. It quotes the request only
    "when available", and the page's own sample program reads another shape. No capture shows this
    refusal, and no page says whether a confirmation or a balance may come before it, or whether
    QFEX then closes the connection.
- Two rules made to protect trading would let this display stop it:
  - **Errors from QFEX (0134 item 5).** Before the connection is ready, almost any error ends it.
    After, `PermissionDenied` and any undocumented code still do. A balance refused on every
    connection would mean reconnecting for ever and never placing an order.
  - **Messages the codec cannot read (0134 item 6).** Each ends the connection as a decode error,
    and the consumer stops trading on one (0166 item 10 (c)), since it may have been a fill.
- The codec reads a message as the journal keeps it, so that a replay sees what the live run saw.
  What the journal blanks, the codec cannot read. Today the journal keeps a balance's amounts and
  blanks its ids (0166 item 10 (h)). Open ticket FBC-iqmf asks it to blank the amounts too.

## Decision

1. **Asked for last, in this mode alone.** Under `qfex.exec.mode = production_reconnecting` the
   codec subscribes `balances` only once QFEX has confirmed the order, fill and position channels.
   It is Normal traffic: when the rate budget has no room it is not sent. Every other mode is
   unchanged.
2. **Trading never waits for it**, neither for the confirmation nor for a balance. QFEX confirming
   the channel, or saying that it has ended it, is counted and ends nothing.
3. **A refusal does not end the connection**, and is no decode error. The codec takes as a refusal:
   - an error from QFEX that quotes our subscribe request back, whatever its code. No other
     subscription is left to refuse by then;
   - one message per connection that does not say what it answers: an error quoting no request, or a
     message the codec cannot read or does not know, plain text for one. This holds only until the
     opening check of positions and open orders has finished. No order can be sent before that
     (0058), and what else can be waiting for an answer has a deadline of its own. A readable
     message that names an order, a fill or a position is never taken for a refusal.

   An error that says RateLimited is the exception. It is QFEX's word that the request budget is
   spent, so it holds back every place, and it is a stop, as from any request (0166 item 10 (c)).

   **At most two connections in a row.** A connection that asked has come to nothing unless it both
   brought a balance and finished its opening check. After two such connections in a row the codec
   stops asking. That lasts through every reconnect, until the consumer opens a new order-entry
   session: at a process start, for a reason 0175 item 6 lists under "What else starts over", or
   after a stop, when the owner asks for a connection. Each new session may lose two connections
   again.
4. **Each `balance_response` is the account's balance**, in USD:
   - `available` is QFEX's `available_balance`;
   - `equity` is `available_balance + order_margin + position_margin`, by QFEX's definitions page.

   Digits past the ninth decimal are dropped. A `balance_response` that lacks one of the three,
   gives one that is no number, or repeats a member is counted and pushes nothing, and is no decode
   error, unless an order, a fill or a position is in the same message. One that is not readable
   JSON still is, once the opening check has finished: the journal blanks it, so it cannot be told
   from a garbled fill.
5. **The journal keeps the balance's amounts readable**, or the codec would read every amount as a
   run of 2s and show a false balance. So the owner drops FBC-iqmf, and the unattended admission of
   0166 item 16 no longer waits for it. FBC-i6v1 no longer waits for it either. The journal stays on
   the owner's machines (0166 item 10 (h)), and no live message comes to this repository unscrubbed
   (0009).

## What the owner decided

- 2026-12-15: the balance is for the live mode only. The owner approves this text, with items 3 and
  5 among it, before it merges.

## Alternatives

- **QFEX's balance read over REST:** it needs `view_balance`, and a timed read this mode has none
  of.
- **The balance inside `GET /user/positions`:** read once per connection, so as old as the
  connection.
- **Keeping 0134's rules whole:** simpler, but a key without the permission would never trade.
- **Asking for ever:** if QFEX closes on the request, every reconnect would lose more connections.

## Consequences

- With no balance the dashboard shows none, and nothing tells the consumer why. The first thing to
  check is the key's `view_balance` permission. The session's journal may show QFEX's answer: only
  the code of an error that quotes our request; QFEX's own words in one that quotes nothing, or in
  readable JSON of another shape; nothing of plain text. There may be no answer at all.
- A balance shown earlier is not withdrawn when a later connection brings none, so the consumer
  marks one as old by its own clock.
- The first balance of a connection may be all zeros, which nothing tells from an empty account.
- Two connections in a row that asked and then dropped before their opening check had finished, or
  whose request had no room, also stop the asking. One that drops before it asks counts for nothing.
- The one message taken for a refusal may have been something else:
  - a garbled fill of an earlier connection's order. If QFEX's answer on positions already counted
    it, the position is right, but the fill is never seen and the consumer does not start over for
    it, as 0175 item 6 would have it. Otherwise the streamed position differs from the one stated,
    and the consumer places nothing on that market and starts over;
  - a RateLimited error that the journal blanks. Nothing is then held back until QFEX says it again.
- A refusal that does not quote our request, or that the journal blanks, can still end a connection
  or stop trading as a decode error: when it comes after the opening check, or is a connection's
  second such message.
- If QFEX sends a balance, lets the opening check finish and then closes the connection because of
  the channel, the codec goes on asking, and trades between the closes.

## What would show this was wrong

- QFEX's app shows another equity than item 4's at the moment the dashboard shows it.
- A journal shows QFEX refusing the balance in a way item 3 does not cover.
- A message taken for a refusal turns out to have answered something else that mattered.
- A live run's journal has to go to anyone but the owner: its balances must be scrubbed first.
