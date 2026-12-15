# 0179 — Under production_reconnecting, QFEX's codec subscribes the balances channel and pushes each balance_response as the account's balance, the journal keeping its numbers in clear, augmenting 0175 and 0122 item 3

Status: proposed
Date: 2026-12-15

## Context

- FBC-b4l1. The owner wants the live consumer's dashboard to show the account's balance, with a
  button that hides it. fbc-core has had `ExecEvent::Balance { equity, available }` from the
  start, but no venue pushes one, and nothing in fbc-oms, fbc-live or fbc-runtime reads it.
- QFEX's trade AsyncAPI (<https://docs.qfex.com/websocket/trade.yaml>, read 2026-12-15) offers a
  `balances` channel on the trade socket the codec already holds: `subscribe_balance` answers
  `{"subscribed":"balances"}`, then at once a `balance_response` from QFEX's cache (all zeros when
  none is cached), then one every 60 s and on every trade, deposit, withdrawal, funding, reward and
  margin change, about once a second at most for reserved margin. Its `BalancePayload` holds `id`,
  `user_id`, `deposit`, `realised_pnl`, `order_margin`, `position_margin`, `unrealised_pnl`,
  `net_funding`, `available_balance`, `referral_rewards`, `builder_rewards` and `fees`, all numbers
  but the two ids. It states no equity, and no page gives a formula for it.
- Today the codec subscribes `order_responses`, `fills` and `positions` (its `CHANNELS`) and, in
  every mode, reads a confirmation of any other channel as a frame it does not recognise, which ends
  the epoch (`tests/private_subscribe.rs`). Under `production_reconnecting` (0175) a balance frame
  would therefore restart the connection.
- 0122 item 3 keeps the account's balance out of the journal: the REST `balance` member that
  `GET /user/positions` answers is redacted (`src/auth/redact.rs`). The codec reads every frame as
  the journal gives it back, with each redacted span blanked to `2`s (0024, 0028), so that decoder
  replay reads what the live run read. A value the journal redacts is therefore one the codec can
  never read, live included. A `balance_response` names its values by members that are not
  redacted today (`deposit`, `available_balance` and the rest); its `id` and `user_id` are.

## Decision

1. **Live mode only.** Under `qfex.exec.mode = production_reconnecting`, and no other mode, the codec
   sends a fourth subscription, `{"type":"subscribe","params":{"channels":["balances"]}}`, after the
   other three on a successful auth reply, charged and classed as they are. `CHANNELS` and every
   other mode's frames are unchanged, so no probe capture or fixture changes.
2. **It gates nothing.** The epoch's `Conn { Authenticated }` report still waits for the three
   confirmations alone. The `balances` confirmation and an `{"unsubscribed":"balances"}` are
   counted (`balance_replies`) and change nothing else; neither ends the epoch. A balance that never comes
   stops no trading. In every other mode a `balances` confirmation stays unrecognised, as today.
3. **Each `balance_response` is the account's balance.** Under that mode the codec pushes it as
   `ExecEvent::Balance` with no venue time, in USD (`AssetSym` `USD`), each number read exactly
   from its own text, as every QFEX number is, and the result rounded toward zero to the nano:
   - `available` is `available_balance` as QFEX states it;
   - `equity` is `available_balance + order_margin + position_margin`: what is free plus what the
     orders and the positions hold. QFEX states no equity on this channel; this sum is the owner's
     to confirm against QFEX's app on the first live run (see the falsifiers).
   A `balance_response` missing any of those three numbers, or with one that is not a JSON
   number, is a decode error that pushes nothing and keeps the epoch, as any private frame not as
   documented is under this mode. The other members are not read. Nothing in fbc-oms or fbc-live
   reads the event, so it moves no order, position or cap.
4. **The journal keeps a balance's numbers in clear.** No member of a `balance_response` but its
   `id` and `user_id`, redacted already, joins the redacted members, so the codec reads the
   numbers live and decoder replay reads the same numbers and pushes the same balance. This
   departs from 0122 item 3 for this frame alone, and only the consumer's own journal holds it:
   the journal stays on the consumer's machines (0006), and no frame of a live run comes to this
   repository unscrubbed (0009). The REST `balance` member stays redacted.

## What the owner decided

- 2026-12-15: the owner chose, on a decision card in the consumer's project, to make this change in
  live mode only. The owner approves this record's text, item 4 among it, before it merges.

## Alternatives

- **The REST `GET /user/subaccounts/balance`**, which states equity: it needs the key's
  `view_balance` permission, which the live key may not hold, and a timed REST read the codec does
  not make in this mode. Not taken.
- **The `balance` member the resync's `GET /user/positions` already answers:** read once per epoch
  only, so the dashboard would show a balance as old as the connection. Not taken.
- **Every mode:** it would change the probe's captured frames and tests for no use. Not taken.
- **Redacting the balance's numbers in the journal, as 0122 item 3 does the REST `balance`:** the
  codec reads frames as the journal gives them back, so it would read only blanks, live as in
  replay, and push a meaningless balance. Not taken.

## Consequences

- `production_reconnecting` journals one more outbound frame per epoch and a `balance_response`
  about every 60 s and on each fill, under Safety as every private frame is, its numbers in clear.
- The consumer (chaiwala-rs) shows `equity` and `available` on its live dashboard behind a hide
  button.

## What would show this was wrong

- QFEX's app shows the account's equity other than `available_balance + order_margin +
  position_margin` at a moment the dashboard shows it: the formula of item 3 changes in a new record.
- A `balance_response` whose `available_balance` is absent on a live connection.
- A need to share a live run's journal with anyone but the owner: the numbers of item 4 would then
  have to be scrubbed first, as the probe's committed captures are.
