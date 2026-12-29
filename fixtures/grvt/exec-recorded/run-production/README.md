# GRVT production: the owner's first order-entry run (decision 0200)

Recorded on 2026-12-29 on GRVT's production, under the mode `production_probe`. The owner ran
`grvt_production` (crates/fbc-examples) with `--allow-fill` on SOL_USDT_Perp (FBC-12p1). Every step ended well.

`report.md` and `evidence.json` are the program's, word for word. These are recorded results, not synthetic ones, so
this directory carries no `SYNTHETIC` marker. Neither file holds a credential, an id, a price, a size, a cap or an
amount. No frame is committed: the journal holds account data and stays with the owner.

## What BT-903 asks

| Question | What the run showed |
| --- | --- |
| Does the timer cancel on time? | Yes, twice. Set to 90 s, it cancelled 769 ms and 170 ms after its time |
| Does it cover orders already open? | Yes: step 8's order was open at the last refresh |
| Does it protect again once set after it fired? | Yes: step 9, in a new session, for an order placed after the last refresh |
| How far do the open orders lag the stream? | Not seen behind: 12 of 12 agreed at the first reading |
| How far do the positions lag? | Not seen behind: 12 of 12 agreed at the first reading |
| How far do the fills lag? | Not seen behind: 6 of 6 agreed at the first reading |
| How soon is a place answered? | In 119 to 211 ms, over 9 orders |
| How soon is a cancel answered? | In 115 and 181 ms, over the two that were timed |
| What does a reconnect show? | GRVT did not cancel the order in the 10 s after the drop. A new session found it by its client id and cancelled it |

A list was read at most every 1250 ms, so a lag shorter than that could go unseen. The times are one machine's, over
its own network path.

## Also seen

- An order ended 85 ms after its signed expiry of 30 s, `EXPIRED`.
- A cancel by our id, sent at once behind its place, was accepted and won: `CLIENT_CANCEL`.
- A post-only buy that would cross was accepted, then ended with nothing filled: `FAIL_POST_ONLY`.
- A buy IOC and the reduce-only sell IOC that closed it each filled whole.
- A second login and socket did not end the first, in four sessions.
- The order and fill histories held every order and trade of the run.

## Not shown

- A partial fill, a short position, a resting order that fills, or what the fees were.
- What GRVT does with a used nonce: showing it means sending an order again.
- How the open list shows an untriggered stop order.
- How long the histories are kept beyond the run.
- A timer of any length but 90 s, a busy market, or a rate limit reached.
