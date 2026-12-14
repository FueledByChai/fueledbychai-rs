# QFEX production trades by order: decision 0164 item 11's read-only capture

FBC-cz6w, the step the owner's run FBC-0hkx makes; decisions 0164 items 5 and 11, 0132 items 5 and 7, and 0159. Environment: QFEX production, under the probe mode `production_probe`. Started 2026-12-03 16:55:02Z against QFEX production. Result: complete.

Records the journal's sink dropped: 0 Normal, 0 Safety. Sessions whose capture is partial: none.

## The accounts read before each session and around the trades-by-order step

Accounts named by the run's configuration, to be read before every session: 2 (primary, subaccount; ids not shown), not a list QFEX gave: the probe sends no `GET /user/subaccounts` (decision 0144). The table below lists the reads made. The probe never reads, arms or places on a subaccount the configuration does not name. Every run rests on conditions the probe cannot check, whether or not such a subaccount exists: that before the run the owner stops every client of every account of the user, clears every account of the user and checks in QFEX's app that none holds a position or an open order, TWAP or stop order on any market and that nothing is pending into or out of a subaccount the configuration does not name, then closes the app session of that check and starts the run at least one declared rate window after it closed (the check's time); that from that stopping until the owner's look after the run, each such subaccount holds no position and no open order, TWAP or stop order from the check on, no program or API client connects to it, a read-only one included, no transfer, deposit or withdrawal moves funds into or out of it, and no app session acts on it but that clearing, while no client but the probe connects to any account of the user and the owner opens app sessions only for these steps; that a run that arms goes through a SOCKS5 proxy whose connections to QFEX leave from a host the owner controls, other than the probe's, and which the owner restarts there after the run, before the hand actions, no hand action following a run that armed with no such proxy, after which each such subaccount stays empty and idle until a decision record decides; and that after any other run the owner makes the hand actions, the probe's read where decision 0159 item 5 asks for one, and that look at each such subaccount's history since the check's time (decision 0159 items 2 to 5). So what the checks below show covers the named accounts alone; of a subaccount the configuration does not name the probe shows nothing. A session starts only when every account it reads shows no open order on `get_user_orders` (a socket that never arms) and flat REST positions (decision 0132 item 7), and, reading that strictly, no REST `open_orders` either. The trades-by-order step reads them as a session does before it opens, and again after it ends, whatever ended it, as the hold does.

| read | account | position rows | flat | REST open_orders | page orders | page TWAPs | page full |
| --- | --- | --- | --- | --- | --- | --- | --- |
| before the trades-by-order step | primary (by order) | blanked | yes | 0 | 0 | 0 | no |
| before the trades-by-order step | subaccount | blanked | yes | 0 | 0 | 0 | no |
| after the trades-by-order step | primary (by order) | blanked | yes | 0 | 0 | 0 | no |
| after the trades-by-order step | subaccount | blanked | yes | 0 | 0 | 0 | no |

## Trades by order (FBC-cz6w, decision 0164 item 11)

On QFEX production, for each named account in turn, one trade socket that sent its authentication and then `get_user_trades` pages alone: it never armed, placed, cancelled or subscribed, so it made no fill. Each frame was charged to the run's shared limiter first. Each page asked by order is decision 0164 item 5's request, written by the adapter's `user_trades_by_order_body` for the order's venue id: `{"type":"get_user_trades","params":{"limit":L,"offset":O,"order_id":"V"}}`, with no `start_ts` and no `end_ts`. First the account's whole trade history, from `start_ts` 0 at the configured page size, as the read before a session reads it (FBC-qc6y, cut at 60 s or at a full page repeating the page before it); then, for each order it named, up to --trades-by-order (20), its trades asked by order id at the configured page size (1000) and at a page size of 1, each paged by offset to a short page, a full page that gave no new row, or its bound of pages (the order's rows and one page more); then one page asked for an id this run made, which no row of the whole read named, and never placed. Every id was kept in memory alone, for the run, and none is written here: what follows are counts and fences met. Ended by: every named account's reads ran. Result: complete.

Every account the run's configuration names was read before the step and again after it (the accounts table's rows `before the trades-by-order step` and `after the trades-by-order step`). **Conditions of the run, which the probe cannot check:** that before the run the owner stops every client of every account of the user, clears every account of the user and checks in QFEX's app that none holds a position or an open order, TWAP or stop order on any market and that nothing is pending into or out of a subaccount the configuration does not name, then closes the app session of that check and starts the run at least one declared rate window after it closed (the check's time); that from that stopping until the owner's look after the run, each such subaccount holds no position and no open order, TWAP or stop order from the check on, no program or API client connects to it, a read-only one included, no transfer, deposit or withdrawal moves funds into or out of it, and no app session acts on it but that clearing, while no client but the probe connects to any account of the user and the owner opens app sessions only for these steps; that a run that arms goes through a SOCKS5 proxy whose connections to QFEX leave from a host the owner controls, other than the probe's, and which the owner restarts there after the run, before the hand actions, no hand action following a run that armed with no such proxy, after which each such subaccount stays empty and idle until a decision record decides; and that after any other run the owner makes the hand actions, the probe's read where decision 0159 item 5 asks for one, and that look at each such subaccount's history since the check's time (decision 0159 items 2 to 5); and that from the first read before the step to the last read after it nothing but the probe connects to or trades on any account of the user (decision 0159 item 8).

### primary

- Socket opened: yes; authenticated: yes
- Frames written: 1 authentication, blanked pages of the whole read, blanked pages asked by order_id; besides them, frames whose write did not finish, which may still have reached QFEX: 0
- The whole read: whole; blanked pages, blanked rows, blanked distinct orders named (20 kept, blanked past --trades-by-order, 0 in no venue id's form), 0 rows naming no order, 0 rows with no trade id
- The whole read's pages: `user_trades_response` on blanked pages, 0 of them with a whole count; the most rows one gave: blanked, beside the limit asked, 1000
- Orders asked by order_id: 20; kept and not asked, its reads having ended first: 0
- Rows on a page asked by order_id naming another order: 0; naming no order: 0
- At the configured page size (1000): orders whose trade ids equal those the whole read listed 20; differing 0 (rows missing 0, rows extra 0); not judged 0; their reads ended by: a short page 20
- At a page size of 1: of 2 orders the whole read listed with two or more rows: each next offset gave a row no page before it gave on 2; a page repeated a row on 0; a trade the whole read listed never came on 0; not judged 0; their reads ended by: a short page 20
- The never-placed id: an empty page (a short page)
- Envelopes of the pages asked by order_id: `user_trades_response` on blanked pages, 0 of them with a whole count
- The most rows one page asked by order_id gave, beside the limit asked: limit 1: 1 rows; limit 1000: 2 rows
- Error: none

### subaccount

- Socket opened: yes; authenticated: yes
- Frames written: 1 authentication, blanked pages of the whole read, blanked pages asked by order_id; besides them, frames whose write did not finish, which may still have reached QFEX: 0
- The whole read: whole; blanked pages, blanked rows, blanked distinct orders named (2 kept, blanked past --trades-by-order, 0 in no venue id's form), 0 rows naming no order, 0 rows with no trade id
- The whole read's pages: `user_trades_response` on blanked pages, 0 of them with a whole count; the most rows one gave: blanked, beside the limit asked, 1000
- Orders asked by order_id: 2; kept and not asked, its reads having ended first: 0
- Rows on a page asked by order_id naming another order: 0; naming no order: 0
- At the configured page size (1000): orders whose trade ids equal those the whole read listed 2; differing 0 (rows missing 0, rows extra 0); not judged 0; their reads ended by: a short page 2
- At a page size of 1: no order the whole read listed and the step asked had two or more rows, so no offset after the first was judged; their reads ended by: a short page 2
- The never-placed id: an empty page (a short page)
- Envelopes of the pages asked by order_id: `user_trades_response` on blanked pages, 0 of them with a whole count
- The most rows one page asked by order_id gave, beside the limit asked: limit 1: 1 rows; limit 1000: 1 rows
- Error: none

Accounts read after it: every named account showed no open order and flat positions, as before it.

Not measured by the step: how long QFEX's history takes to list a fill after its fill_response (decision 0164 item 12: the step places nothing, so it makes no fill); the read of an order placed or filled while it reads; orders past --trades-by-order, and every order and row past a cut of the whole read; and a page cut below its limit before an order's last row, which reads as a short page (the most rows one page gave are given beside each limit asked, for decision 0164 item 11's last count). Likewise the whole read counts as whole at its first short page, so a page QFEX cut below its limit before the history's end would read as that end (the most rows one of its pages gave are given beside its limit).

## The sessions

None: the run asked for no session (no --arm).

## Provider rate refusals

Decision 0135 item 2: how many provider rate refusals each session and each read socket met. The probe provokes none (0135 item 1). Each is counted three ways: how much the run's provider-user limiter's `counts().rejected` rose while it ran (a session's holds, which the runtime makes for its codec's `RateLimited`, decision 0126, and a read socket's, which the probe makes for each `RateLimited` err the adapter reads in one of its frames); its frames in an `err` whose `error_code` is `RateLimited`; and its `order_response`s whose `status` is `RATE_LIMITED`. A session's frames are those its journal kept; a read socket's, which are not journaled, the two it read (the authentication reply and the page), each read as a journal would keep it.

A frame the journal keeps whole (decision 0134 item 2: an echo of authentication, a JSON escape, a repeated member) shows no code and holds no budget (0134 item 6), so none of those counts can see a refusal in it: each such frame, and each that is not JSON, is counted unread. A read socket's unread frames are read once more in memory, as they arrived (nothing of them is written), for a refusal kept whole; a session's reach only its codec and the journal, so a refusal in one it keeps whole is not seen here. The REST reads' answers are not read for refusals: a 429 or 418 on one stops the probe, its status named where it stopped.

What one met is at least the larger of the limiter's count and the refusals its frames show: the two count the same refusals, but each can miss one the other sees (a hold whose frame a partial capture lost, a frame the codec held no budget for), so the larger is a lower bound, not a total.

Each socket of the trades-by-order step (decision 0164 item 11) is counted as a read socket is, every data frame it read counted the same way, and is listed under "the trades-by-order step" with the read sockets before it.

No provider rate refusal was counted.

Frames unread, kept whole or not JSON: 0. A refusal in a session's unread frame would not show in its counts.

Met by each session, at least, with the read sockets before it: the trades-by-order step 0; after the trades-by-order step 0.

| session | on | limiter rejected | RateLimited errs | RATE_LIMITED order responses | frames unread | refusals in frames kept whole | met, at least | refusal frames |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| the trades-by-order step | read socket: primary (by order) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the trades-by-order step | read socket: subaccount | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the trades-by-order step | read socket: primary (the step's socket) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the trades-by-order step | read socket: subaccount (the step's socket) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| after the trades-by-order step | read socket: primary (by order) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| after the trades-by-order step | read socket: subaccount | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |

## Files

Fixtures written: none. Withheld: none. Not written or not checked: none.

Members whose string value a fixture keeps as received: none. The privacy check knows credential and address shapes only: read every fixture for an identifying string (an email, a user name, an address in another form) before committing it.

The trades-by-order step writes no frame slice and no fixture: its frames are journaled nowhere, and its report and evidence hold counts, flags, names and fences met alone. Not checked by the probe: the conditions of the run of decision 0159 items 2 to 5, as the accounts section states them, and that nothing but the probe connected to or traded on any account of the user from the first read to the last (decision 0159 item 8).
