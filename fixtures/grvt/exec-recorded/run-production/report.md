# grvt_production

- network: GRVT's PRODUCTION, real money, under the adapter's production_probe (decision 0200); each session on a declared probe's registry, seeded flat by hand
- market: SOL_USDT_Perp
- timer: 90 s, set again every 22500 ms; 8 refreshes were accepted
- order expiry: 30 s in steps 2 and 3, 600 s after them
- order-entry sessions opened: 4
- how fine the readings are: a list is read at most every 1250 ms and an order at most every 500 ms, so a lag below may be up to one round of readings shorter than it says
- you confirmed with --sole-trader what this program cannot check: nothing else trades the sub-account or sets its timer, it holds no trigger order, no other sub-account spends the main account's rate limits, and the API key may only trade
- not shown by this run: what GRVT does with a used nonce; how long it keeps its histories beyond the run; how the open list shows an untriggered stop order; what a short position looks like
- the journal beside this file holds account data, sizes and prices among it, and stays with the owner
- every step ended well

## Steps

### account

ok

- the sub-account holds no open order and no position
- the size fits at every price the steps would use now

### 1-open

ok

- a session opened, its timer set and its first reading applied, in 2066 ms
- the reading socket stayed open and still answers after the session's login

### 2-expiry

ok

- a buy rests: answered after 204 ms, its event on the reading socket after 200 ms
- the order ended 85 ms after its expiry: EXPIRED (refreshes of the timer meanwhile: 1)

### 3-race

ok

- the place was accepted, its cancel sent at once accepted
- the cancel won: it ended the order, which was not seen to rest (CLIENT_CANCEL, 123 ms after it was sent)

### 4-cancel

ok

- a session opened, its timer set and its first reading applied, in 2083 ms
- the reading socket stayed open and still answers after the session's login
- a buy rests: answered after 119 ms, its event on the reading socket after 121 ms
- its cancel was answered after 181 ms, and its end came after 180 ms: CLIENT_CANCEL

### 5-cross

ok

- a post-only buy that would cross was accepted, and ended 208 ms after it was sent: FAIL_POST_ONLY

### 6-fill

ok

- a buy IOC filled whole: answered after 123 ms, its event after 219 ms, 1 trade
- a reduce-only sell IOC ended: answered after 198 ms, its event after 216 ms, the position is closed

### 7-drop

ok

- a buy rests: answered after 197 ms, its event on the reading socket after 194 ms
- the session's socket was dropped with no close, 233 ms after the last refresh
- GRVT did not cancel the order in the 10 s after the connection dropped
- a session opened, its timer set and its first reading applied, in 2063 ms
- the reading socket stayed open and still answers after the session's login
- a new session, on a registry that knew nothing, found the order by its client id
- its cancel was answered after 115 ms, and its end came after 113 ms: CLIENT_CANCEL

### 8-timer

ok

- a buy rests: answered after 185 ms, its event on the reading socket after 182 ms
- the session's socket was dropped with no close, 152 ms after the last refresh
- the timer cancelled the order 769 ms after its time
- GRVT's own time for the end is 90778 ms after this machine's when the last refresh was sent; the timer's length is 90000 ms

### 9-timer

ok

- a session opened, its timer set and its first reading applied, in 1861 ms
- the reading socket stayed open and still answers after the session's login
- a buy rests: answered after 209 ms, its event on the reading socket after 209 ms
- the session's socket was dropped with no close, 748 ms after the last refresh
- the timer cancelled the order 170 ms after its time
- GRVT's own time for the end is 90180 ms after this machine's when the last refresh was sent; the timer's length is 90000 ms

### 10-history

ok

- the order history holds every order GRVT was seen to have, and the fill history every trade the run was told of

### stop

ok

- every order of the run was seen to end
- the last reading shows no position on SOL_USDT_Perp, and what the run's orders filled adds up to nothing

## How far the account's lists lag the stream

Timed from the answer that changed them to the first reading that agreed; 0 ms: no reading was behind.

| List | Agreed | Did not agree in time | Longest behind |
| --- | --- | --- | --- |
| fills | 6 | 0 | 0 ms |
| open orders | 12 | 0 | 0 ms |
| positions | 12 | 0 | 0 ms |

## Left for the owner

- wait 90 s before you place an order by hand on the sub-account: until then the timer may still run out, and it cancels every order there
