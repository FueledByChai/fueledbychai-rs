# QFEX production place stages: the preflight, each named account's drop test, stage two's crossing post-only and taker IOC, and stage three's pages

FBC-c6kw, FBC-23ch, FBC-77r8, FBC-su9i, FBC-ou9g and FBC-4plj, slices of FBC-9sk2; decisions 0132 items 4, 5 and 7, 0148 and 0151. Environment: QFEX production, under the probe mode `production_probe`. Started 2026-12-02 against QFEX production. Result: complete.

Records the journal's sink dropped: 0 Normal, 0 Safety. Sessions whose capture is partial: none.

## The accounts read before each session

Accounts named by the run's configuration, to be read before every session: 2 (primary, subaccount; ids not shown), not a list QFEX gave: the probe sends no `GET /user/subaccounts` (decision 0144). The table below lists the reads made. The probe never reads, arms or places on a subaccount the configuration does not name. Every run rests on conditions the probe cannot check, whether or not such a subaccount exists: that before the run the owner stops every client of every account of the user, clears every account of the user and checks in QFEX's app that none holds a position or an open order, TWAP or stop order on any market and that nothing is pending into or out of a subaccount the configuration does not name, then closes the app session of that check and starts the run at least one declared rate window after it closed (the check's time); that from that stopping until the owner's look after the run, each such subaccount holds no position and no open order, TWAP or stop order from the check on, no program or API client connects to it, a read-only one included, no transfer, deposit or withdrawal moves funds into or out of it, and no app session acts on it but that clearing, while no client but the probe connects to any account of the user and the owner opens app sessions only for these steps; that a run that arms goes through a SOCKS5 proxy whose connections to QFEX leave from a host the owner controls, other than the probe's, and which the owner restarts there after the run, before the hand actions, no hand action following a run that armed with no such proxy, after which each such subaccount stays empty and idle until a decision record decides; and that after any other run the owner makes the hand actions, the probe's read where decision 0159 item 5 asks for one, and that look at each such subaccount's history since the check's time (decision 0159 items 2 to 5). So what the checks below show covers the named accounts alone; of a subaccount the configuration does not name the probe shows nothing. A session starts only when every account it reads shows no open order on `get_user_orders` (a socket that never arms) and flat REST positions (decision 0132 item 7), and, reading that strictly, no REST `open_orders` either.

| read | account | position rows | flat | REST open_orders | page orders | page TWAPs | page full |
| --- | --- | --- | --- | --- | --- | --- | --- |
| before drop session one | primary (drop) | 12 | yes | 0 | 0 | 0 | no |
| before drop session one | subaccount | 0 | yes | 0 | 0 | 0 | no |
| after drop session one | primary (drop) | 12 | yes | 0 | 0 | 0 | no |
| after drop session one | subaccount | 0 | yes | 0 | 0 | 0 | no |
| before drop session two | primary (drop) | 12 | yes | 0 | 0 | 0 | no |
| before drop session two | subaccount | 0 | yes | 0 | 0 | 0 | no |
| after drop session two | primary (drop) | 12 | yes | 0 | 0 | 0 | no |
| after drop session two | subaccount | 0 | yes | 0 | 0 | 0 | no |
| before drop session one | primary | 12 | yes | 0 | 0 | 0 | no |
| before drop session one | subaccount (drop) | 0 | yes | 0 | 0 | 0 | no |
| after drop session one | primary | 12 | yes | 0 | 0 | 0 | no |
| after drop session one | subaccount (drop) | 1 | yes | 0 | 0 | 0 | no |
| before drop session two | primary | 12 | yes | 0 | 0 | 0 | no |
| before drop session two | subaccount (drop) | 1 | yes | 0 | 0 | 0 | no |
| after drop session two | primary | 12 | yes | 0 | 0 | 0 | no |
| after drop session two | subaccount (drop) | 1 | yes | 0 | 0 | 0 | no |
| before the crossing session | primary (cross) | 12 | yes | 0 | 0 | 0 | no |
| before the crossing session | subaccount | 1 | yes | 0 | 0 | 0 | no |
| after the crossing session | primary (cross) | 12 | yes | 0 | 0 | 0 | no |
| after the crossing session | subaccount | 1 | yes | 0 | 0 | 0 | no |
| before the taker IOC session | primary (take) | 12 | yes | 0 | 0 | 0 | no |
| before the taker IOC session | subaccount | 1 | yes | 0 | 0 | 0 | no |
| after the taker IOC session | primary (take) | 12 | yes | 0 | 0 | 0 | no |
| after the taker IOC session | subaccount | 1 | yes | 0 | 0 | 0 | no |
| before the stage-three session | primary (pages) | 12 | yes | 0 | 0 | 0 | no |
| before the stage-three session | subaccount | 1 | yes | 0 | 0 | 0 | no |
| after the stage-three session | primary (pages) | 12 | yes | 0 | 0 | 0 | no |
| after the stage-three session | subaccount | 1 | yes | 0 | 0 | 0 | no |
| before the crossing session | primary | 12 | yes | 0 | 0 | 0 | no |
| before the crossing session | subaccount (cross) | 1 | yes | 0 | 0 | 0 | no |
| after the crossing session | primary | 12 | yes | 0 | 0 | 0 | no |
| after the crossing session | subaccount (cross) | 1 | yes | 0 | 0 | 0 | no |
| before the taker IOC session | primary | 12 | yes | 0 | 0 | 0 | no |
| before the taker IOC session | subaccount (take) | 1 | yes | 0 | 0 | 0 | no |
| after the taker IOC session | primary | 12 | yes | 0 | 0 | 0 | no |
| after the taker IOC session | subaccount (take) | 1 | yes | 0 | 0 | 0 | no |
| before the stage-three session | primary | 12 | yes | 0 | 0 | 0 | no |
| before the stage-three session | subaccount (pages) | 1 | yes | 0 | 0 | 0 | no |
| after the stage-three session | primary | 12 | yes | 0 | 0 | 0 | no |
| after the stage-three session | subaccount (pages) | 1 | yes | 0 | 0 | 0 | no |

## The place stages' preflight (FBC-c6kw)

Decision 0148: before any account connects for a place stage. Fences met before anything connected, each as a fence and never a value: --production; --sole-trader (decision 0148 item 7, as decision 0159 item 6 reads it); --resting-cap-usd and --inventory-cap-usd set and positive (decision 0113); --away-bps at least 20; --flatten-cap-bps at least 1 and below --away-bps; --cross-through-bps at least 1 and at most --flatten-cap-bps; --flatten-attempts 1 to 3; --registry-span at most 3600 s and above the drop test's floor; at most 10 reads per comparison; and every origin one the adapter's probe guard admits for production (QFEX production's three, or all three loopback). The symbol traded is not shown.

Passed, in order: the instrument's spec from this run's GET /refdata on the guarded REST origin: listed, trading, and listing both a post-only GTC and a limit IOC (decision 0148 item 4); --ledger-max-entries above each place registry's fill ceiling (0151 item 3); a touch from the guarded MDS origin, of the connection's current epoch, with both sides, not crossed or locked, and no older than --touch-max-age-ms; each cap at least three of the instrument's minimum size at the touch (decisions 0113 and 0148 item 7).

After the preflight, decision 0132 item 4's drop test runs on each named account in turn (FBC-23ch and FBC-77r8), then stage two's crossing post-only and taker IOC on each in turn (FBC-su9i and FBC-ou9g), each followed by that account's stage three (FBC-4plj), and the run ends after the last account's stage three, its report answering decision 0132's list for each named account.

## The stop marker (0151 item 6)

A stop marker from an earlier place-stage run was found (its stop: UnexpectedFill). The owner declared `--reconciled none`: the owner's own declaration of what was done by hand, which the probe does not check (decision 0148 item 9). It was cleared after every named account read clean. This run wrote no stop marker.

## The drop test on primary (FBC-23ch and FBC-77r8, decision 0132 item 4)

On primary (named by the run's configuration), after every named account before it. Its verdict is judged in this run on this account's reads alone and kept in memory, never carried to another account or run (decision 0148 item 2).

- What answers the arm: drop session one Accepted; drop session two Accepted
- Whether enabling cancel-on-disconnect cancels open orders, and whether QFEX reports it: not measured: X was not open as drop session two armed, or the read before the drop was not made
- The drop test: passed: X and Y absent after the drop, named by no trades row, and listed by GET /user/historic-orders
- The drop's reach over X, an order of an earlier connection: not measured: the read before the drop did not list X, or a CANCELLED of X came before the drop (decision 0132 item 4)
- Whether a graceful close cancels: yes: X rested before it, no cancel of ours was sent, and the read after it no longer listed X, with X's account flat after it and X's trades since its send read whole, no row since then on the account (decision 0132 item 4)
- Whether the other named accounts stayed clean: yes: every read of every other named account was clean
- terminal_status on GET /user/historic-orders: X CANCELLED; Y CANCELLED
- The members a get_user_trades row carries: aggressor_side, fee, order_id, order_type, price, quantity, side, symbol, tif, trade_id
- What followed: the next named account's drop test, which starts only after every named account reads clean again

### Drop session one (FBC-23ch)

Until an ACK echoes our client id, a session places at most one post-only GTC far from the touch (decision 0132 item 7): X, at the instrument's minimum size, --away-bps behind the touch (a fence met; no price or size is shown).

- Stream authenticated: yes; what answered the arm: Accepted; resync applied: yes; market Started under its market lease: yes
- X: handed to the session yes; shown resting by an order event yes; an ACK echoing its client id byte for byte yes; its request's outcome none reported; from its send to its ACK 127 ms
- The stop's cancels: none: no stop that cancels in a drop session came (0151 item 2)
- Ended by: a graceful close
- Whether the graceful close cancelled X: yes: X rested before it, no cancel of ours was sent, and the read after it no longer listed X, with X's account flat after it and X's trades since its send read whole, no row since then on the account (decision 0132 item 4)
- X and its trades after the session: 0 trade rows since X's send, read whole, 0 naming X; X on GET /user/historic-orders: not listed
- X resting when the run ended: no: the read of X's account after drop session two no longer listed it
- X left unjudged after the session (decision 0005; the owner's ruling under 0151 item 6): no
- Our client id as QFEX gave it back, frame by frame (decision 0148 item 2; never the id): order_response ACK: exact
- add_order sent as encoded, with no take_profit, stop_loss or reduce_only (FBC-blcw): yes
- Error: none

The comparisons of the streams with the reads (0151 item 4: a read at once, then each --read-interval-ms after the last began, at most 10 within --agree-wait-ms):

| after | reads | first agreeing read after the step | ended |
| --- | --- | --- | --- |
| X's place | 1 | 1532 ms | agreed |

### Drop session two (FBC-77r8)

After every named account read clean but for X, which may rest alone on this account as one open order on its symbol (decision 0132 item 7, 0144 item 4): the same registry, seeded nothing (decision 0148 item 3); Y, a post-only GTC at the instrument's minimum size --away-bps behind the touch, once the arm was accepted; the read before the drop, on a socket that never arms; then the abrupt drop, with no WebSocket close. From the first session's arm to the last read, no cancel of X or Y, no reconnect and no later arm (decision 0132 item 4).

- X listed by the read before drop session two: no: X no longer open on the account
- Stream authenticated: yes; what answered the arm: Accepted; resync applied: yes
- A CANCELLED of X reported in the arm's window: no
- Y: handed to the session yes; shown resting by an order event yes; an ACK echoing its client id byte for byte yes; its request's outcome none reported; from its send to its ACK 110 ms
- The read before the drop: X listed no; Y listed yes
- A CANCELLED of X before the drop: no; Y open as the connection dropped: yes
- The stop's cancels: none: no stop that cancels in a drop session came (0151 item 2)
- Ended by: the abrupt drop
- The reads after the drop: 1 reads; the first listing neither X nor Y ended 1681 ms after they began
- X's and Y's trades after the drop: 0 trade rows since X's send, 0 naming X, 0 naming Y
- How long GET /user/historic-orders took to list X and Y after the drop (FBC-wwoo): X listed within 3 s of the read's start; Y listed within 23 s of the read's start
- An order resting on the account when the run ended: no
- Our client id as QFEX gave it back, frame by frame: order_response ACK: exact
- add_order sent as encoded (FBC-blcw): yes
- Error: none

## The drop test on subaccount (FBC-23ch and FBC-77r8, decision 0132 item 4)

On subaccount (named by the run's configuration), after every named account before it. Its verdict is judged in this run on this account's reads alone and kept in memory, never carried to another account or run (decision 0148 item 2).

- What answers the arm: drop session one Accepted; drop session two Accepted
- Whether enabling cancel-on-disconnect cancels open orders, and whether QFEX reports it: not measured: X was not open as drop session two armed, or the read before the drop was not made
- The drop test: passed: X and Y absent after the drop, named by no trades row, and listed by GET /user/historic-orders
- The drop's reach over X, an order of an earlier connection: not measured: the read before the drop did not list X, or a CANCELLED of X came before the drop (decision 0132 item 4)
- Whether a graceful close cancels: yes: X rested before it, no cancel of ours was sent, and the read after it no longer listed X, with X's account flat after it and X's trades since its send read whole, no row since then on the account (decision 0132 item 4)
- Whether the other named accounts stayed clean: yes: every read of every other named account was clean
- terminal_status on GET /user/historic-orders: X CANCELLED; Y CANCELLED
- The members a get_user_trades row carries: not shown: no row was read
- What followed: stage two (FBC-su9i): the run's exact-echo gate, then, with it open, the crossing post-only on each named account in turn; with it shut, the run's end, NoEcho, which is not a fault (decision 0148 item 2)

### Drop session one (FBC-23ch)

Until an ACK echoes our client id, a session places at most one post-only GTC far from the touch (decision 0132 item 7): X, at the instrument's minimum size, --away-bps behind the touch (a fence met; no price or size is shown).

- Stream authenticated: yes; what answered the arm: Accepted; resync applied: yes; market Started under its market lease: yes
- X: handed to the session yes; shown resting by an order event yes; an ACK echoing its client id byte for byte yes; its request's outcome none reported; from its send to its ACK 114 ms
- The stop's cancels: none: no stop that cancels in a drop session came (0151 item 2)
- Ended by: a graceful close
- Whether the graceful close cancelled X: yes: X rested before it, no cancel of ours was sent, and the read after it no longer listed X, with X's account flat after it and X's trades since its send read whole, no row since then on the account (decision 0132 item 4)
- X and its trades after the session: 0 trade rows since X's send, read whole, 0 naming X; X on GET /user/historic-orders: not listed
- X resting when the run ended: no: the read of X's account after drop session two no longer listed it
- X left unjudged after the session (decision 0005; the owner's ruling under 0151 item 6): no
- Our client id as QFEX gave it back, frame by frame (decision 0148 item 2; never the id): order_response ACK: exact
- add_order sent as encoded, with no take_profit, stop_loss or reduce_only (FBC-blcw): yes
- Error: none

The comparisons of the streams with the reads (0151 item 4: a read at once, then each --read-interval-ms after the last began, at most 10 within --agree-wait-ms):

| after | reads | first agreeing read after the step | ended |
| --- | --- | --- | --- |
| X's place | 1 | 1561 ms | agreed |

### Drop session two (FBC-77r8)

After every named account read clean but for X, which may rest alone on this account as one open order on its symbol (decision 0132 item 7, 0144 item 4): the same registry, seeded nothing (decision 0148 item 3); Y, a post-only GTC at the instrument's minimum size --away-bps behind the touch, once the arm was accepted; the read before the drop, on a socket that never arms; then the abrupt drop, with no WebSocket close. From the first session's arm to the last read, no cancel of X or Y, no reconnect and no later arm (decision 0132 item 4).

- X listed by the read before drop session two: no: X no longer open on the account
- Stream authenticated: yes; what answered the arm: Accepted; resync applied: yes
- A CANCELLED of X reported in the arm's window: no
- Y: handed to the session yes; shown resting by an order event yes; an ACK echoing its client id byte for byte yes; its request's outcome none reported; from its send to its ACK 121 ms
- The read before the drop: X listed no; Y listed yes
- A CANCELLED of X before the drop: no; Y open as the connection dropped: yes
- The stop's cancels: none: no stop that cancels in a drop session came (0151 item 2)
- Ended by: the abrupt drop
- The reads after the drop: 1 reads; the first listing neither X nor Y ended 1412 ms after they began
- X's and Y's trades after the drop: 0 trade rows since X's send, 0 naming X, 0 naming Y
- How long GET /user/historic-orders took to list X and Y after the drop (FBC-wwoo): X listed within 53 s of the read's start; Y listed within 53 s of the read's start
- An order resting on the account when the run ended: no
- Our client id as QFEX gave it back, frame by frame: order_response ACK: exact
- add_order sent as encoded (FBC-blcw): yes
- Error: none

## Stage two (FBC-su9i, decision 0132 item 7)

Once every named account's drop test passed, and only while an ACK in this run echoed one of our client ids byte for byte (decision 0148 item 2), each named account in turn places one post-only GTC at the instrument's minimum size --cross-through-bps through the far touch (FBC-erp4), to show how QFEX refuses a crossing post-only and whether that refusal echoes our client id, then, in a session of its own, one limit IOC at the instrument's minimum size at the far touch, through it, whose fill is flattened through Exit (FBC-ou9g); each only while no registry of the run and no read of a named account shows another order of ours (decision 0148 item 6, 0151 item 5). What this run's frames show, read on every session (no id, no price and no size is shown):

- The exact-echo gate: open: an ACK in this run echoed one of our client ids byte for byte (decision 0148 item 2)
- The characters our client ids exercised, by class of QFEX's client-id format (decision 0132's Consequences; the rest not measured): decimal digits: echoed byte for byte by an ACK 0-9; sent, not shown so none; not measured none; lowercase letters a to f: echoed byte for byte by an ACK a-f; sent, not shown so none; not measured none; the hyphen: echoed byte for byte by an ACK -; sent, not shown so none; not measured none
- Whether QFEX accepted add_order as encoded, without take_profit, stop_loss or reduce_only (FBC-blcw): yes: QFEX acknowledged (ACK) an add_order sent as encoded, with none of take_profit, stop_loss and reduce_only (FBC-blcw)
- Whether ACK, rejects and fills echo our client id exactly, frame kind by kind:
  - ACK: exact, byte for byte (16)
  - rejects (a status before its order's ACK, not a fill's or an IOC's end): none heard
  - ends (a status after its order's ACK, or a fill's or an IOC's end wherever it came): exact, byte for byte (12)
  - order_responses naming no client id of ours: none heard
  - fills: exact, byte for byte (4)
  - ack echoes of an add_order (never opening the gate): none heard
  - err echoes of an add_order (never opening the gate): none heard
- Which statuses are rejects and which ends: rejects (before the order's ACK, not a fill's or an IOC's end): none; ends (after it, or a fill's or an IOC's end wherever it came): CANCELLED, FILLED; naming no client id of ours: none; err echoes of an add_order: 0

### The crossing post-only on primary (FBC-su9i)

On primary (named by the run's configuration), whose drop test passed in this run: its cross registry built after clean reads of every named account, its CancelOnlyTrip given to the journal, seeded flat; one session armed, resynced and Started, then the crossing post-only; before the session stops it cancels every order of ours by venue id (decision 0132 item 7, 0148 item 8).

- Stream authenticated: yes; what answered the arm: Accepted; resync applied: yes; market Started under its market lease: yes
- No other order of ours (decision 0148 item 6): none: it may be placed
- The crossing post-only: handed to the session yes; shown resting by an order event yes; an ACK echoing its client id byte for byte yes; its request's outcome none reported; from its send to its ACK 128 ms
- How QFEX refused it: refused after an ACK: QFEX acknowledged it (ACK), then an order_response CANCELLED ended it, and it did not fill
- The Stop's cancels: Kill, then 0 cancels by venue id; every order they named was seen to end; 0 presses of Ctrl-C while they ran, each recorded; then the market disarmed (decision 0132 item 7, 0148 item 8)
- Ended by: a graceful close
- An order resting on the account when the session ended: no
- An order or a TWAP not ours in the reads after the session: none
- A position not flat in the reads after the session: no
- Our client id as QFEX gave it back, frame by frame: order_response ACK: exact; order_response CANCELLED: exact
- add_order sent as encoded (FBC-blcw): yes
- Error: none
- What followed: this account's taker IOC session, which starts only after every named account reads clean again and no registry of the run holds an order of ours (decision 0148 item 6)

The comparisons of the streams with the reads (0151 item 4: a read at once, then each --read-interval-ms after the last began, at most 10 within --agree-wait-ms):

| after | reads | first agreeing read after the step | ended |
| --- | --- | --- | --- |
| the crossing post-only | 1 | 1525 ms | agreed |
| the stop's cancels | 1 | 1472 ms | agreed |

### The taker IOC on primary (FBC-ou9g)

On primary (named by the run's configuration), after its crossing session, whose drop test passed in this run, with the exact-echo gate open: its take registry built after clean reads of every named account, its CancelOnlyTrip given to the journal, seeded flat; one session armed, resynced and Started, then one limit IOC at the instrument's minimum size at the far touch, through it, its fill expected and flattened through Exit while the session is open; before the session stops it cancels every order of ours by venue id (decision 0132 item 7, 0148 items 5 and 8).

- Stream authenticated: yes; what answered the arm: Accepted; resync applied: yes; market Started under its market lease: yes
- No other order of ours (decision 0148 item 6): none: it may be placed
- The taker IOC: handed to the session yes; shown resting by an order event yes; an ACK echoing its client id byte for byte yes; its request's outcome none reported; from its send to its ACK not measured
- How the taker IOC came back: filled whole, its fills settled
- The taker fee's sign (decision 0148 item 10; no amount): paid
- The order of its final order_response and its fill_response (FBC-tfxk): order_response first: a fill_response came after the final order_response, the order FBC-tfxk asks about
- The Stop's cancels: Kill, then 0 cancels by venue id; every order they named was seen to end; 0 presses of Ctrl-C while they ran, each recorded; then the market disarmed (decision 0132 item 7, 0148 item 8)
- Ended by: a graceful close
- An order resting on the account when the session ended: no
- An order or a TWAP not ours in the reads after the session: none
- A position not flat in the reads after the session: no
- Our client id as QFEX gave it back, frame by frame: order_response ACK: exact; order_response FILLED: exact; fill_response: exact; order_response ACK: exact; order_response FILLED: exact; fill_response: exact
- add_order sent as encoded (FBC-blcw): yes
- Error: none
- What followed: this account's stage-three session, which starts only after every named account reads clean again

The comparisons of the streams with the reads (0151 item 4: a read at once, then each --read-interval-ms after the last began, at most 10 within --agree-wait-ms):

| after | reads | first agreeing read after the step | ended |
| --- | --- | --- | --- |
| the taker IOC | 1 | 2088 ms | agreed |
| the stop's cancels | 1 | 1420 ms | agreed |

#### The flatten (FBC-ou9g; decision 0148 item 5, 0151 item 9)

After the taker IOC's fill (decision 0132 item 7), expected, so it stops nothing once flat (0151 item 9), while the session was open: every other order of ours cancelled by venue id and seen to end, then the owner's Flatten into Exit, then flatten IOCs, each a limit IOC at the instrument's minimum size on the side that reduces the position, classified reducing with no reduce-only flag, built through the registry's one pre-trade path and judged by Exit and both caps (decisions 0012 and 0063), priced at most --flatten-cap-bps through the touch it crosses, read just before it, and no more than --flatten-attempts for the account across its registries (fences met; no price, size, cap or count of attempts is shown).

- The cancels: 0 cancels by venue id; every order they named was seen to end
- The owner's Flatten: pressed: the market in Exit
- The flatten IOCs, 1 sent:
  - IOC 1 (sell): filled whole, its fills settled
- Kept back by another order of ours: no
- The comparisons with never-arming reads: a flatten IOC: agreed
- How it ended: flat: the registry's position flat, and REST positions flat on a never-arming read that agreed with it
- Presses of Ctrl-C while it ran, each recorded, none ending it: 0

### The crossing post-only on subaccount (FBC-su9i)

On subaccount (named by the run's configuration), whose drop test passed in this run: its cross registry built after clean reads of every named account, its CancelOnlyTrip given to the journal, seeded flat; one session armed, resynced and Started, then the crossing post-only; before the session stops it cancels every order of ours by venue id (decision 0132 item 7, 0148 item 8).

- Stream authenticated: yes; what answered the arm: Accepted; resync applied: yes; market Started under its market lease: yes
- No other order of ours (decision 0148 item 6): none: it may be placed
- The crossing post-only: handed to the session yes; shown resting by an order event yes; an ACK echoing its client id byte for byte yes; its request's outcome none reported; from its send to its ACK 130 ms
- How QFEX refused it: refused after an ACK: QFEX acknowledged it (ACK), then an order_response CANCELLED ended it, and it did not fill
- The Stop's cancels: Kill, then 0 cancels by venue id; every order they named was seen to end; 0 presses of Ctrl-C while they ran, each recorded; then the market disarmed (decision 0132 item 7, 0148 item 8)
- Ended by: a graceful close
- An order resting on the account when the session ended: no
- An order or a TWAP not ours in the reads after the session: none
- A position not flat in the reads after the session: no
- Our client id as QFEX gave it back, frame by frame: order_response ACK: exact; order_response CANCELLED: exact
- add_order sent as encoded (FBC-blcw): yes
- Error: none
- What followed: this account's taker IOC session, which starts only after every named account reads clean again and no registry of the run holds an order of ours (decision 0148 item 6)

The comparisons of the streams with the reads (0151 item 4: a read at once, then each --read-interval-ms after the last began, at most 10 within --agree-wait-ms):

| after | reads | first agreeing read after the step | ended |
| --- | --- | --- | --- |
| the crossing post-only | 1 | 1572 ms | agreed |
| the stop's cancels | 1 | 1427 ms | agreed |

### The taker IOC on subaccount (FBC-ou9g)

On subaccount (named by the run's configuration), after its crossing session, whose drop test passed in this run, with the exact-echo gate open: its take registry built after clean reads of every named account, its CancelOnlyTrip given to the journal, seeded flat; one session armed, resynced and Started, then one limit IOC at the instrument's minimum size at the far touch, through it, its fill expected and flattened through Exit while the session is open; before the session stops it cancels every order of ours by venue id (decision 0132 item 7, 0148 items 5 and 8).

- Stream authenticated: yes; what answered the arm: Accepted; resync applied: yes; market Started under its market lease: yes
- No other order of ours (decision 0148 item 6): none: it may be placed
- The taker IOC: handed to the session yes; shown resting by an order event yes; an ACK echoing its client id byte for byte yes; its request's outcome none reported; from its send to its ACK not measured
- How the taker IOC came back: filled whole, its fills settled
- The taker fee's sign (decision 0148 item 10; no amount): paid
- The order of its final order_response and its fill_response (FBC-tfxk): order_response first: a fill_response came after the final order_response, the order FBC-tfxk asks about
- The Stop's cancels: Kill, then 0 cancels by venue id; every order they named was seen to end; 0 presses of Ctrl-C while they ran, each recorded; then the market disarmed (decision 0132 item 7, 0148 item 8)
- Ended by: a graceful close
- An order resting on the account when the session ended: no
- An order or a TWAP not ours in the reads after the session: none
- A position not flat in the reads after the session: no
- Our client id as QFEX gave it back, frame by frame: order_response ACK: exact; order_response FILLED: exact; fill_response: exact; order_response ACK: exact; order_response FILLED: exact; fill_response: exact
- add_order sent as encoded (FBC-blcw): yes
- Error: none
- What followed: this account's stage-three session, which starts only after every named account reads clean again

The comparisons of the streams with the reads (0151 item 4: a read at once, then each --read-interval-ms after the last began, at most 10 within --agree-wait-ms):

| after | reads | first agreeing read after the step | ended |
| --- | --- | --- | --- |
| the taker IOC | 1 | 2199 ms | agreed |
| the stop's cancels | 1 | 1677 ms | agreed |

#### The flatten (FBC-ou9g; decision 0148 item 5, 0151 item 9)

After the taker IOC's fill (decision 0132 item 7), expected, so it stops nothing once flat (0151 item 9), while the session was open: every other order of ours cancelled by venue id and seen to end, then the owner's Flatten into Exit, then flatten IOCs, each a limit IOC at the instrument's minimum size on the side that reduces the position, classified reducing with no reduce-only flag, built through the registry's one pre-trade path and judged by Exit and both caps (decisions 0012 and 0063), priced at most --flatten-cap-bps through the touch it crosses, read just before it, and no more than --flatten-attempts for the account across its registries (fences met; no price, size, cap or count of attempts is shown).

- The cancels: 0 cancels by venue id; every order they named was seen to end
- The owner's Flatten: pressed: the market in Exit
- The flatten IOCs, 1 sent:
  - IOC 1 (sell): filled whole, its fills settled
- Kept back by another order of ours: no
- The comparisons with never-arming reads: a flatten IOC: agreed
- How it ended: flat: the registry's position flat, and REST positions flat on a never-arming read that agreed with it
- Presses of Ctrl-C while it ran, each recorded, none ending it: 0

## Stage three (FBC-4plj, decision 0132 item 7)

On each named account whose drop test passed in this run, with the exact-echo gate open, after its taker IOC session: its pages registry built after clean reads of every named account, its CancelOnlyTrip given to the journal, seeded flat; one session armed, resynced and Started, which places P1 and P2, each one post-only GTC at the instrument's minimum size --away-bps behind the touch, then P3, then cancels P1, then P2 and P3, by venue id, each place and cancel compared with never-arming reads; beside it, the pager, a socket that never arms, asks for get_user_orders at a page size of 1 between them (page 0 after P1 and P2, page 1 after P3, pages 2 and 3 after P1's cancel), then every page from offset 0 until a short one (decision 0132 item 5's evidence). No id, price or size is shown.

### Stage three on primary

- Stream authenticated: yes; what answered the arm: Accepted; resync applied: yes; market Started under its market lease: yes
- The order QFEX's pages list ours in, as page 0 showed it: newest first
- The walk from offset 0: a short page, its end
- Ended by: a graceful close
- An order resting on the account when the session ended: no
- Our client id as QFEX gave it back, frame by frame: order_response ACK: exact; order_response ACK: exact; order_response ACK: exact; order_response CANCELLED: exact; order_response CANCELLED: exact; order_response CANCELLED: exact
- Error: none
- What followed: the next named account's crossing session, which starts only after every named account reads clean again and no registry of the run holds an order of ours (decision 0148 item 6)

- P1: handed to the session yes; shown resting by an order event yes; an ACK echoing its client id byte for byte yes; its request's outcome none reported; from its send to its ACK 115 ms
- P2: handed to the session yes; shown resting by an order event yes; an ACK echoing its client id byte for byte yes; its request's outcome none reported; from its send to its ACK 117 ms
- P3: handed to the session yes; shown resting by an order event yes; an ACK echoing its client id byte for byte yes; its request's outcome none reported; from its send to its ACK 163 ms
- P1's cancel: handed to the session yes; its outcome Accepted; its order seen to end yes
- P2's cancel: handed to the session yes; its outcome Accepted; its order seen to end yes
- P3's cancel: handed to the session yes; its outcome Accepted; its order seen to end yes
- A page at size 1, offset 0 (open in the streams: P1, P2): listed P2; 0 orders not ours; 0 TWAPs; full
- A page at size 1, offset 1 (open in the streams: P1, P2, P3): listed P2; 0 orders not ours; 0 TWAPs; full
- A page at size 1, offset 2 (open in the streams: P2, P3): listed none of ours; 0 orders not ours; 0 TWAPs; short
- A page at size 1, offset 3 (open in the streams: P2, P3): listed none of ours; 0 orders not ours; 0 TWAPs; short
- The walk's page at size 1, offset 0 (open in the streams: none): listed none of ours; 0 orders not ours; 0 TWAPs; short

The comparisons of the streams with the reads (0151 item 4: a read at once, then each --read-interval-ms after the last began, at most 10 within --agree-wait-ms):

| after | reads | first agreeing read after the step | ended |
| --- | --- | --- | --- |
| P1's place | 1 | 1582 ms | agreed |
| P2's place | 1 | 1676 ms | agreed |
| P3's place | 1 | 1881 ms | agreed |
| P1's cancel | 1 | 1568 ms | agreed |
| P2's cancel | 1 | 1822 ms | agreed |
| P3's cancel | 1 | 1979 ms | agreed |
| the stop's cancels | 1 | 1474 ms | agreed |

### Stage three on subaccount

- Stream authenticated: yes; what answered the arm: Accepted; resync applied: yes; market Started under its market lease: yes
- The order QFEX's pages list ours in, as page 0 showed it: newest first
- The walk from offset 0: a short page, its end
- Ended by: a graceful close
- An order resting on the account when the session ended: no
- Our client id as QFEX gave it back, frame by frame: order_response ACK: exact; order_response ACK: exact; order_response ACK: exact; order_response CANCELLED: exact; order_response CANCELLED: exact; order_response CANCELLED: exact
- Error: none
- What followed: the run's end: every place stage ran, and the report answers decision 0132's list for each named account

- P1: handed to the session yes; shown resting by an order event yes; an ACK echoing its client id byte for byte yes; its request's outcome none reported; from its send to its ACK 154 ms
- P2: handed to the session yes; shown resting by an order event yes; an ACK echoing its client id byte for byte yes; its request's outcome none reported; from its send to its ACK 145 ms
- P3: handed to the session yes; shown resting by an order event yes; an ACK echoing its client id byte for byte yes; its request's outcome none reported; from its send to its ACK 113 ms
- P1's cancel: handed to the session yes; its outcome Accepted; its order seen to end yes
- P2's cancel: handed to the session yes; its outcome Accepted; its order seen to end yes
- P3's cancel: handed to the session yes; its outcome Accepted; its order seen to end yes
- A page at size 1, offset 0 (open in the streams: P1, P2): listed P2; 0 orders not ours; 0 TWAPs; full
- A page at size 1, offset 1 (open in the streams: P1, P2, P3): listed P2; 0 orders not ours; 0 TWAPs; full
- A page at size 1, offset 2 (open in the streams: P2, P3): listed none of ours; 0 orders not ours; 0 TWAPs; short
- A page at size 1, offset 3 (open in the streams: P2, P3): listed none of ours; 0 orders not ours; 0 TWAPs; short
- The walk's page at size 1, offset 0 (open in the streams: none): listed none of ours; 0 orders not ours; 0 TWAPs; short

The comparisons of the streams with the reads (0151 item 4: a read at once, then each --read-interval-ms after the last began, at most 10 within --agree-wait-ms):

| after | reads | first agreeing read after the step | ended |
| --- | --- | --- | --- |
| P1's place | 1 | 1575 ms | agreed |
| P2's place | 1 | 1612 ms | agreed |
| P3's place | 1 | 1580 ms | agreed |
| P1's cancel | 1 | 1555 ms | agreed |
| P2's cancel | 1 | 1571 ms | agreed |
| P3's cancel | 1 | 1573 ms | agreed |
| the stop's cancels | 1 | 1435 ms | agreed |

## Decision 0132's list, for each named account (FBC-4plj, decision 0148 item 10)

Each item in words or as fences met, never an id, a price, a size or an amount, from what the run showed, and not measured where it did not. An item read from the whole run's frames says so: the client ids, their echoes, ACK's latency, the statuses and add_order's encoding are the run's, every named account's sessions together.

- The environment: QFEX production, under the probe mode `production_probe`, against QFEX production
- The accounts, as the run's configuration names them, never listed by QFEX (decision 0144): primary, subaccount; a subaccount the configuration does not name is never read, so of it the items below show nothing, and since no read shows which account a fill of ours traded with, the probe cannot show that none traded with such a subaccount (decision 0159 item 8)
- The key, the declarations, the fences met, the owner's unchecked confirmations and every hand action: the section on what the run declares, below

### Decision 0132's list on primary

- What answers an arm: drop session one: Accepted; drop session two: Accepted; the crossing session: Accepted; the taker IOC session: Accepted; the stage-three session: Accepted
- Whether enabling cancels open orders, and whether those cancels are reported: not measured: X was not open as drop session two armed, or the read before the drop was not made
- The drop test (decision 0132 item 4): passed: X and Y absent after the drop, named by no trades row, and listed by GET /user/historic-orders; the drop's reach over X, an order of an earlier connection: not measured: the read before the drop did not list X, or a CANCELLED of X came before the drop (decision 0132 item 4)
- Whether a graceful close cancels: yes: X rested before it, no cancel of ours was sent, and the read after it no longer listed X, with X's account flat after it and X's trades since its send read whole, no row since then on the account (decision 0132 item 4)
- Whether every other named account stayed clean (decision 0144 item 3): yes: every read of every other named account was clean
- Whether QFEX accepts the probe mode's ClientIdFormat at its full length and in every character it uses: for the run, every named account's sessions together: 16 of the 16 client ids the run sent were the format's full length, 36 characters; an ACK echoed one byte for byte, so QFEX accepted the format at its full length; the characters: decimal digits: echoed byte for byte by an ACK 0-9; sent, not shown so none; not measured none; lowercase letters a to f: echoed byte for byte by an ACK a-f; sent, not shown so none; not measured none; the hyphen: echoed byte for byte by an ACK -; sent, not shown so none; not measured none
- Whether ACK, rejects and fills echo a sent client id exactly, byte for byte: for the run, every named account's sessions together: ACK: exact, byte for byte (16); rejects (a status before its order's ACK, not a fill's or an IOC's end): none heard; ends (a status after its order's ACK, or a fill's or an IOC's end wherever it came): exact, byte for byte (12); order_responses naming no client id of ours: none heard; fills: exact, byte for byte (4); ack echoes of an add_order (never opening the gate): none heard; err echoes of an add_order (never opening the gate): none heard
- How long ACK takes, for post-only and other places, and against the speed bump's hold: for the run, every named account's sessions together: post-only places: 12 ACKs, from 109 ms to 161 ms after its send; other places: 4 ACKs, from 613 ms to 624 ms after its send; against the speed bump's 500 ms hold on a place that is not post-only: every one came after the hold, 500 ms or more after its send
- Which statuses are rejects and ends, and how QFEX refuses a crossing post-only: for the run, every named account's sessions together: rejects (before the order's ACK, not a fill's or an IOC's end): none; ends (after it, or a fill's or an IOC's end wherever it came): CANCELLED, FILLED; naming no client id of ours: none; err echoes of an add_order: 0; this account's crossing post-only: refused after an ACK: QFEX acknowledged it (ACK), then an order_response CANCELLED ended it, and it did not fill
- What GET /user/historic-orders shows for each order of ours that ended: X CANCELLED (listed within 3 s of the read's start); Y CANCELLED (listed within 23 s of the read's start); the taker IOC FILLED (listed within 2 s of the read's start); its flatten IOCs 1 of 1 listed, the last within 23 s of the read's start; stage three's orders not read (no historic-orders read follows it)
- What kind of time a trade's timestamp is, and whether a fill's trade_id is the same in the fills channel and in get_user_trades: the timestamp: none read: absent, or not a number; whether it is the matching engine's time its magnitude does not show; the trade_id: the same: each of the 2 get_user_trades rows naming an order of ours carried a trade_id a fill_response of ours carried, exactly
- Which side field a get_user_trades row carries, and whether it is ours or the aggressor's: carried: aggressor_side and side; side is not told apart: on the taker IOC's 1 row (side ours on 1, the other side on 0, absent on 0; aggressor_side ours on 1, the other side on 0, absent on 0) ours is the aggressor's, and no row of a maker fill of ours was read
- How the pages behave at their boundaries: 5 pages asked at a page size of 1, 5 read, 2 of them full; the order QFEX's pages list ours in: newest first; a page listing an order of ours the streams did not show open: no; the walk from offset 0: a short page, its end
- What open_orders counts: nothing open on every whole read, as the pages list nothing: not shown with an order open: it equalled the orders the read's page listed on 20 of 20 whole reads of this account, 0 of them with an order open
- The lag between the stream and the reads: 12 comparisons: 12 agreed, the first agreeing read ending from 1420 ms to 2088 ms after its step; 0 ended lagged; 0 disagreed; 0 met a provider rate refusal; 0 with no read made
- Whether QFEX accepted add_order as encoded (FBC-blcw): for the run, every named account's sessions together: yes: QFEX acknowledged (ACK) an add_order sent as encoded, with none of take_profit, stop_loss and reduce_only (FBC-blcw)
- The order of the taker IOC's frames (FBC-tfxk): order_response first: a fill_response came after the final order_response, the order FBC-tfxk asks about
- The taker fee's sign (decision 0148 item 10): paid
- Each resync against REST's open_orders (decision 0132 item 5's cross-check): drop session one: its pages listed 0 orders, its GET /user/positions counted open_orders 0: they agree; drop session two: its pages listed 0 orders, its GET /user/positions counted open_orders 0: they agree; the crossing session: its pages listed 0 orders, its GET /user/positions counted open_orders 0: they agree; the taker IOC session: its pages listed 0 orders, its GET /user/positions counted open_orders 0: they agree; the stage-three session: its pages listed 0 orders, its GET /user/positions counted open_orders 0: they agree
- Each resync's full pages, by page size and offset (FBC-4h1p): drop session one: none; drop session two: none; the crossing session: none; the taker IOC session: none; the stage-three session: none
- get_user_trades rows naming an order the codec did not place (decision 0132 item 5): none; QFEX also listed trades the read of the account's trades before the session had listed, whatever start_ts said, none of them counted here (FBC-qc6y)
- The provider rate refusals, by session and read socket (decision 0135 item 2): at least 0 on this account's 5 sessions and 0 on its 39 read sockets, each by name in the provider rate refusals section
- The fill ledgers' bounds, horizons and replays (decision 0132 item 5): the drop registry: its bounds held yes; after drop session one: horizon full, 0 fills held, replays applied 0, duplicate 0, before the watermark 0, beyond the horizon 0, untimed 0; after drop session two: horizon full, 0 fills held, replays applied 0, duplicate 0, before the watermark 0, beyond the horizon 0, untimed 0; the cross registry: its bounds held yes; after the crossing session: horizon full, 0 fills held, replays applied 0, duplicate 0, before the watermark 0, beyond the horizon 0, untimed 0; the take registry: its bounds held yes; after the taker IOC session: horizon full, 2 fills held, replays applied 0, duplicate 0, before the watermark 0, beyond the horizon 0, untimed 0; the pages registry: its bounds held yes; after the stage-three session: horizon full, 0 fills held, replays applied 0, duplicate 0, before the watermark 0, beyond the horizon 0, untimed 0

### Decision 0132's list on subaccount

- What answers an arm: drop session one: Accepted; drop session two: Accepted; the crossing session: Accepted; the taker IOC session: Accepted; the stage-three session: Accepted
- Whether enabling cancels open orders, and whether those cancels are reported: not measured: X was not open as drop session two armed, or the read before the drop was not made
- The drop test (decision 0132 item 4): passed: X and Y absent after the drop, named by no trades row, and listed by GET /user/historic-orders; the drop's reach over X, an order of an earlier connection: not measured: the read before the drop did not list X, or a CANCELLED of X came before the drop (decision 0132 item 4)
- Whether a graceful close cancels: yes: X rested before it, no cancel of ours was sent, and the read after it no longer listed X, with X's account flat after it and X's trades since its send read whole, no row since then on the account (decision 0132 item 4)
- Whether every other named account stayed clean (decision 0144 item 3): yes: every read of every other named account was clean
- Whether QFEX accepts the probe mode's ClientIdFormat at its full length and in every character it uses: for the run, every named account's sessions together: 16 of the 16 client ids the run sent were the format's full length, 36 characters; an ACK echoed one byte for byte, so QFEX accepted the format at its full length; the characters: decimal digits: echoed byte for byte by an ACK 0-9; sent, not shown so none; not measured none; lowercase letters a to f: echoed byte for byte by an ACK a-f; sent, not shown so none; not measured none; the hyphen: echoed byte for byte by an ACK -; sent, not shown so none; not measured none
- Whether ACK, rejects and fills echo a sent client id exactly, byte for byte: for the run, every named account's sessions together: ACK: exact, byte for byte (16); rejects (a status before its order's ACK, not a fill's or an IOC's end): none heard; ends (a status after its order's ACK, or a fill's or an IOC's end wherever it came): exact, byte for byte (12); order_responses naming no client id of ours: none heard; fills: exact, byte for byte (4); ack echoes of an add_order (never opening the gate): none heard; err echoes of an add_order (never opening the gate): none heard
- How long ACK takes, for post-only and other places, and against the speed bump's hold: for the run, every named account's sessions together: post-only places: 12 ACKs, from 109 ms to 161 ms after its send; other places: 4 ACKs, from 613 ms to 624 ms after its send; against the speed bump's 500 ms hold on a place that is not post-only: every one came after the hold, 500 ms or more after its send
- Which statuses are rejects and ends, and how QFEX refuses a crossing post-only: for the run, every named account's sessions together: rejects (before the order's ACK, not a fill's or an IOC's end): none; ends (after it, or a fill's or an IOC's end wherever it came): CANCELLED, FILLED; naming no client id of ours: none; err echoes of an add_order: 0; this account's crossing post-only: refused after an ACK: QFEX acknowledged it (ACK), then an order_response CANCELLED ended it, and it did not fill
- What GET /user/historic-orders shows for each order of ours that ended: X CANCELLED (listed within 53 s of the read's start); Y CANCELLED (listed within 53 s of the read's start); the taker IOC FILLED (listed within 23 s of the read's start); its flatten IOCs 1 of 1 listed, the last within 23 s of the read's start; stage three's orders not read (no historic-orders read follows it)
- What kind of time a trade's timestamp is, and whether a fill's trade_id is the same in the fills channel and in get_user_trades: the timestamp: none read: absent, or not a number; whether it is the matching engine's time its magnitude does not show; the trade_id: the same: each of the 2 get_user_trades rows naming an order of ours carried a trade_id a fill_response of ours carried, exactly
- Which side field a get_user_trades row carries, and whether it is ours or the aggressor's: carried: aggressor_side and side; side is not told apart: on the taker IOC's 1 row (side ours on 1, the other side on 0, absent on 0; aggressor_side ours on 1, the other side on 0, absent on 0) ours is the aggressor's, and no row of a maker fill of ours was read
- How the pages behave at their boundaries: 5 pages asked at a page size of 1, 5 read, 2 of them full; the order QFEX's pages list ours in: newest first; a page listing an order of ours the streams did not show open: no; the walk from offset 0: a short page, its end
- What open_orders counts: nothing open on every whole read, as the pages list nothing: not shown with an order open: it equalled the orders the read's page listed on 20 of 20 whole reads of this account, 0 of them with an order open
- The lag between the stream and the reads: 12 comparisons: 12 agreed, the first agreeing read ending from 1427 ms to 2199 ms after its step; 0 ended lagged; 0 disagreed; 0 met a provider rate refusal; 0 with no read made
- Whether QFEX accepted add_order as encoded (FBC-blcw): for the run, every named account's sessions together: yes: QFEX acknowledged (ACK) an add_order sent as encoded, with none of take_profit, stop_loss and reduce_only (FBC-blcw)
- The order of the taker IOC's frames (FBC-tfxk): order_response first: a fill_response came after the final order_response, the order FBC-tfxk asks about
- The taker fee's sign (decision 0148 item 10): paid
- Each resync against REST's open_orders (decision 0132 item 5's cross-check): drop session one: its pages listed 0 orders, its GET /user/positions counted open_orders 0: they agree; drop session two: its pages listed 0 orders, its GET /user/positions counted open_orders 0: they agree; the crossing session: its pages listed 0 orders, its GET /user/positions counted open_orders 0: they agree; the taker IOC session: its pages listed 0 orders, its GET /user/positions counted open_orders 0: they agree; the stage-three session: its pages listed 0 orders, its GET /user/positions counted open_orders 0: they agree
- Each resync's full pages, by page size and offset (FBC-4h1p): drop session one: none; drop session two: none; the crossing session: none; the taker IOC session: none; the stage-three session: none
- get_user_trades rows naming an order the codec did not place (decision 0132 item 5): none
- The provider rate refusals, by session and read socket (decision 0135 item 2): at least 0 on this account's 5 sessions and 0 on its 39 read sockets, each by name in the provider rate refusals section
- The fill ledgers' bounds, horizons and replays (decision 0132 item 5): the drop registry: its bounds held yes; after drop session one: horizon full, 0 fills held, replays applied 0, duplicate 0, before the watermark 0, beyond the horizon 0, untimed 0; after drop session two: horizon full, 0 fills held, replays applied 0, duplicate 0, before the watermark 0, beyond the horizon 0, untimed 0; the cross registry: its bounds held yes; after the crossing session: horizon full, 0 fills held, replays applied 0, duplicate 0, before the watermark 0, beyond the horizon 0, untimed 0; the take registry: its bounds held yes; after the taker IOC session: horizon full, 2 fills held, replays applied 0, duplicate 0, before the watermark 0, beyond the horizon 0, untimed 0; the pages registry: its bounds held yes; after the stage-three session: horizon full, 0 fills held, replays applied 0, duplicate 0, before the watermark 0, beyond the horizon 0, untimed 0

## The sessions

### drop session one (primary)

- Stream authenticated (authentication and the three subscriptions confirmed): yes
- Arm written: yes; its outcome as the session reported it: Accepted
- Ended by: a graceful close; connection attempts 1 (failed 0), arm failures 0, frames the codec could not decode 0
- Error: none
- Capture: whole: no loss the run found could hold this session's records (no gap the journal's markers show, no drop they leave unaccounted, no record its writer left unwritten, no end of the journal left unread)
- Its resync's `get_user_orders` pages (decision 0132 item 5), as its journal kept them (a partial capture may miss one): asked 1, answered by a page 1; full pages, each by its page size and offset: none

**What it shows:** An ack echoing the arm arrived in its window: the shape decision 0132 item 1 reads as the arm's Final acceptance, which the probe codec reports (FBC-jxau decodes it from FBC-291a's capture); the drop test (0132 item 4) then shows whether the reading holds.

| n | when | what | file |
| --- | --- | --- | --- |
| 1 | before-arm | {authenticated} | primary-drop-session-one-001-before-arm.json |
| 2 | before-arm | {subscribed} | primary-drop-session-one-002-before-arm.json |
| 3 | before-arm | {subscribed} | primary-drop-session-one-003-before-arm.json |
| 4 | before-arm | {subscribed} | primary-drop-session-one-004-before-arm.json |
| 5 | in-window | {position_response} | primary-drop-session-one-005-in-window.json |
| 6 | in-window | {position_response} | primary-drop-session-one-006-in-window.json |
| 7 | in-window | {position_response} | primary-drop-session-one-007-in-window.json |
| 8 | in-window | {position_response} | primary-drop-session-one-008-in-window.json |
| 9 | in-window | {position_response} | primary-drop-session-one-009-in-window.json |
| 10 | in-window | {position_response} | primary-drop-session-one-010-in-window.json |
| 11 | in-window | {position_response} | primary-drop-session-one-011-in-window.json |
| 12 | in-window | {position_response} | primary-drop-session-one-012-in-window.json |
| 13 | in-window | {position_response} | primary-drop-session-one-013-in-window.json |
| 14 | in-window | {position_response} | primary-drop-session-one-014-in-window.json |
| 15 | in-window | {position_response} | primary-drop-session-one-015-in-window.json |
| 16 | in-window | {position_response} | primary-drop-session-one-016-in-window.json |
| 17 | in-window | ack echoing the arm | primary-drop-session-one-017-in-window.json |
| 18 | in-window | {all_orders_response} | primary-drop-session-one-018-in-window.json |
| 19 | in-window | {order_response} | primary-drop-session-one-019-in-window.json |
| 20 | in-window | {position_response} | primary-drop-session-one-020-in-window.json |

### drop session two (primary)

- Stream authenticated (authentication and the three subscriptions confirmed): yes
- Arm written: yes; its outcome as the session reported it: Accepted
- Ended by: the abrupt drop; connection attempts 1 (failed 0), arm failures 0, frames the codec could not decode 0
- Error: none
- Capture: whole: no loss the run found could hold this session's records (no gap the journal's markers show, no drop they leave unaccounted, no record its writer left unwritten, no end of the journal left unread)
- Its resync's `get_user_orders` pages (decision 0132 item 5), as its journal kept them (a partial capture may miss one): asked 1, answered by a page 1; full pages, each by its page size and offset: none

**What it shows:** An ack echoing the arm arrived in its window: the shape decision 0132 item 1 reads as the arm's Final acceptance, which the probe codec reports (FBC-jxau decodes it from FBC-291a's capture); the drop test (0132 item 4) then shows whether the reading holds.

| n | when | what | file |
| --- | --- | --- | --- |
| 1 | before-arm | {authenticated} | primary-drop-session-two-001-before-arm.json |
| 2 | before-arm | {subscribed} | primary-drop-session-two-002-before-arm.json |
| 3 | before-arm | {subscribed} | primary-drop-session-two-003-before-arm.json |
| 4 | before-arm | {subscribed} | primary-drop-session-two-004-before-arm.json |
| 5 | in-window | {position_response} | primary-drop-session-two-005-in-window.json |
| 6 | in-window | {position_response} | primary-drop-session-two-006-in-window.json |
| 7 | in-window | {position_response} | primary-drop-session-two-007-in-window.json |
| 8 | in-window | {position_response} | primary-drop-session-two-008-in-window.json |
| 9 | in-window | {position_response} | primary-drop-session-two-009-in-window.json |
| 10 | in-window | {position_response} | primary-drop-session-two-010-in-window.json |
| 11 | in-window | {position_response} | primary-drop-session-two-011-in-window.json |
| 12 | in-window | {position_response} | primary-drop-session-two-012-in-window.json |
| 13 | in-window | {position_response} | primary-drop-session-two-013-in-window.json |
| 14 | in-window | {position_response} | primary-drop-session-two-014-in-window.json |
| 15 | in-window | {position_response} | primary-drop-session-two-015-in-window.json |
| 16 | in-window | {position_response} | primary-drop-session-two-016-in-window.json |
| 17 | in-window | ack echoing the arm | primary-drop-session-two-017-in-window.json |
| 18 | in-window | {all_orders_response} | primary-drop-session-two-018-in-window.json |
| 19 | in-window | {order_response} | primary-drop-session-two-019-in-window.json |
| 20 | in-window | {position_response} | primary-drop-session-two-020-in-window.json |

### drop session one (subaccount)

- Stream authenticated (authentication and the three subscriptions confirmed): yes
- Arm written: yes; its outcome as the session reported it: Accepted
- Ended by: a graceful close; connection attempts 1 (failed 0), arm failures 0, frames the codec could not decode 0
- Error: none
- Capture: whole: no loss the run found could hold this session's records (no gap the journal's markers show, no drop they leave unaccounted, no record its writer left unwritten, no end of the journal left unread)
- Its resync's `get_user_orders` pages (decision 0132 item 5), as its journal kept them (a partial capture may miss one): asked 1, answered by a page 1; full pages, each by its page size and offset: none

**What it shows:** An ack echoing the arm arrived in its window: the shape decision 0132 item 1 reads as the arm's Final acceptance, which the probe codec reports (FBC-jxau decodes it from FBC-291a's capture); the drop test (0132 item 4) then shows whether the reading holds.

| n | when | what | file |
| --- | --- | --- | --- |
| 1 | before-arm | {authenticated} | subaccount-drop-session-one-001-before-arm.json |
| 2 | before-arm | {subscribed} | subaccount-drop-session-one-002-before-arm.json |
| 3 | before-arm | {subscribed} | subaccount-drop-session-one-003-before-arm.json |
| 4 | before-arm | {subscribed} | subaccount-drop-session-one-004-before-arm.json |
| 5 | in-window | ack echoing the arm | subaccount-drop-session-one-005-in-window.json |
| 6 | in-window | {all_orders_response} | subaccount-drop-session-one-006-in-window.json |
| 7 | in-window | {order_response} | subaccount-drop-session-one-007-in-window.json |
| 8 | in-window | {position_response} | subaccount-drop-session-one-008-in-window.json |

### drop session two (subaccount)

- Stream authenticated (authentication and the three subscriptions confirmed): yes
- Arm written: yes; its outcome as the session reported it: Accepted
- Ended by: the abrupt drop; connection attempts 1 (failed 0), arm failures 0, frames the codec could not decode 0
- Error: none
- Capture: whole: no loss the run found could hold this session's records (no gap the journal's markers show, no drop they leave unaccounted, no record its writer left unwritten, no end of the journal left unread)
- Its resync's `get_user_orders` pages (decision 0132 item 5), as its journal kept them (a partial capture may miss one): asked 1, answered by a page 1; full pages, each by its page size and offset: none

**What it shows:** An ack echoing the arm arrived in its window: the shape decision 0132 item 1 reads as the arm's Final acceptance, which the probe codec reports (FBC-jxau decodes it from FBC-291a's capture); the drop test (0132 item 4) then shows whether the reading holds.

| n | when | what | file |
| --- | --- | --- | --- |
| 1 | before-arm | {authenticated} | subaccount-drop-session-two-001-before-arm.json |
| 2 | before-arm | {subscribed} | subaccount-drop-session-two-002-before-arm.json |
| 3 | before-arm | {subscribed} | subaccount-drop-session-two-003-before-arm.json |
| 4 | before-arm | {subscribed} | subaccount-drop-session-two-004-before-arm.json |
| 5 | in-window | {position_response} | subaccount-drop-session-two-005-in-window.json |
| 6 | in-window | ack echoing the arm | subaccount-drop-session-two-006-in-window.json |
| 7 | in-window | {all_orders_response} | subaccount-drop-session-two-007-in-window.json |
| 8 | in-window | {order_response} | subaccount-drop-session-two-008-in-window.json |
| 9 | in-window | {position_response} | subaccount-drop-session-two-009-in-window.json |

### the crossing session (primary)

- Stream authenticated (authentication and the three subscriptions confirmed): yes
- Arm written: yes; its outcome as the session reported it: Accepted
- Ended by: a graceful close; connection attempts 1 (failed 0), arm failures 0, frames the codec could not decode 0
- Error: none
- Capture: whole: no loss the run found could hold this session's records (no gap the journal's markers show, no drop they leave unaccounted, no record its writer left unwritten, no end of the journal left unread)
- Its resync's `get_user_orders` pages (decision 0132 item 5), as its journal kept them (a partial capture may miss one): asked 1, answered by a page 1; full pages, each by its page size and offset: none

**What it shows:** An ack echoing the arm arrived in its window: the shape decision 0132 item 1 reads as the arm's Final acceptance, which the probe codec reports (FBC-jxau decodes it from FBC-291a's capture); the drop test (0132 item 4) then shows whether the reading holds.

| n | when | what | file |
| --- | --- | --- | --- |
| 1 | before-arm | {authenticated} | primary-the-crossing-session-001-before-arm.json |
| 2 | before-arm | {subscribed} | primary-the-crossing-session-002-before-arm.json |
| 3 | before-arm | {subscribed} | primary-the-crossing-session-003-before-arm.json |
| 4 | before-arm | {subscribed} | primary-the-crossing-session-004-before-arm.json |
| 5 | in-window | {position_response} | primary-the-crossing-session-005-in-window.json |
| 6 | in-window | {position_response} | primary-the-crossing-session-006-in-window.json |
| 7 | in-window | {position_response} | primary-the-crossing-session-007-in-window.json |
| 8 | in-window | {position_response} | primary-the-crossing-session-008-in-window.json |
| 9 | in-window | {position_response} | primary-the-crossing-session-009-in-window.json |
| 10 | in-window | {position_response} | primary-the-crossing-session-010-in-window.json |
| 11 | in-window | {position_response} | primary-the-crossing-session-011-in-window.json |
| 12 | in-window | {position_response} | primary-the-crossing-session-012-in-window.json |
| 13 | in-window | {position_response} | primary-the-crossing-session-013-in-window.json |
| 14 | in-window | {position_response} | primary-the-crossing-session-014-in-window.json |
| 15 | in-window | {position_response} | primary-the-crossing-session-015-in-window.json |
| 16 | in-window | {position_response} | primary-the-crossing-session-016-in-window.json |
| 17 | in-window | ack echoing the arm | primary-the-crossing-session-017-in-window.json |
| 18 | in-window | {all_orders_response} | primary-the-crossing-session-018-in-window.json |
| 19 | in-window | {order_response} | primary-the-crossing-session-019-in-window.json |
| 20 | in-window | {order_response} | primary-the-crossing-session-020-in-window.json |
| 21 | in-window | {position_response} | primary-the-crossing-session-021-in-window.json |

### the taker IOC session (primary)

- Stream authenticated (authentication and the three subscriptions confirmed): yes
- Arm written: yes; its outcome as the session reported it: Accepted
- Ended by: a graceful close; connection attempts 1 (failed 0), arm failures 0, frames the codec could not decode 0
- Error: none
- Capture: whole: no loss the run found could hold this session's records (no gap the journal's markers show, no drop they leave unaccounted, no record its writer left unwritten, no end of the journal left unread)
- Its resync's `get_user_orders` pages (decision 0132 item 5), as its journal kept them (a partial capture may miss one): asked 1, answered by a page 1; full pages, each by its page size and offset: none

**What it shows:** An ack echoing the arm arrived in its window: the shape decision 0132 item 1 reads as the arm's Final acceptance, which the probe codec reports (FBC-jxau decodes it from FBC-291a's capture); the drop test (0132 item 4) then shows whether the reading holds.

| n | when | what | file |
| --- | --- | --- | --- |
| 1 | before-arm | {authenticated} | primary-the-taker-IOC-session-001-before-arm.json |
| 2 | before-arm | {subscribed} | primary-the-taker-IOC-session-002-before-arm.json |
| 3 | before-arm | {subscribed} | primary-the-taker-IOC-session-003-before-arm.json |
| 4 | before-arm | {subscribed} | primary-the-taker-IOC-session-004-before-arm.json |
| 5 | in-window | {position_response} | primary-the-taker-IOC-session-005-in-window.json |
| 6 | in-window | {position_response} | primary-the-taker-IOC-session-006-in-window.json |
| 7 | in-window | {position_response} | primary-the-taker-IOC-session-007-in-window.json |
| 8 | in-window | {position_response} | primary-the-taker-IOC-session-008-in-window.json |
| 9 | in-window | {position_response} | primary-the-taker-IOC-session-009-in-window.json |
| 10 | in-window | {position_response} | primary-the-taker-IOC-session-010-in-window.json |
| 11 | in-window | {position_response} | primary-the-taker-IOC-session-011-in-window.json |
| 12 | in-window | {position_response} | primary-the-taker-IOC-session-012-in-window.json |
| 13 | in-window | {position_response} | primary-the-taker-IOC-session-013-in-window.json |
| 14 | in-window | {position_response} | primary-the-taker-IOC-session-014-in-window.json |
| 15 | in-window | {position_response} | primary-the-taker-IOC-session-015-in-window.json |
| 16 | in-window | {position_response} | primary-the-taker-IOC-session-016-in-window.json |
| 17 | in-window | ack echoing the arm | primary-the-taker-IOC-session-017-in-window.json |
| 18 | in-window | {all_orders_response} | primary-the-taker-IOC-session-018-in-window.json |
| 19 | in-window | {order_response} | primary-the-taker-IOC-session-019-in-window.json |
| 20 | in-window | {order_response} | primary-the-taker-IOC-session-020-in-window.json |
| 21 | in-window | {fill_response} | primary-the-taker-IOC-session-021-in-window.json |
| 22 | in-window | {position_response} | primary-the-taker-IOC-session-022-in-window.json |
| 23 | in-window | {order_response} | primary-the-taker-IOC-session-023-in-window.json |
| 24 | in-window | {order_response} | primary-the-taker-IOC-session-024-in-window.json |
| 25 | in-window | {fill_response} | primary-the-taker-IOC-session-025-in-window.json |
| 26 | in-window | {position_response} | primary-the-taker-IOC-session-026-in-window.json |

### the stage-three session (primary)

- Stream authenticated (authentication and the three subscriptions confirmed): yes
- Arm written: yes; its outcome as the session reported it: Accepted
- Ended by: a graceful close; connection attempts 1 (failed 0), arm failures 0, frames the codec could not decode 0
- Error: none
- Capture: whole: no loss the run found could hold this session's records (no gap the journal's markers show, no drop they leave unaccounted, no record its writer left unwritten, no end of the journal left unread)
- Its resync's `get_user_orders` pages (decision 0132 item 5), as its journal kept them (a partial capture may miss one): asked 1, answered by a page 1; full pages, each by its page size and offset: none

**What it shows:** An ack echoing the arm arrived in its window: the shape decision 0132 item 1 reads as the arm's Final acceptance, which the probe codec reports (FBC-jxau decodes it from FBC-291a's capture); the drop test (0132 item 4) then shows whether the reading holds.

| n | when | what | file |
| --- | --- | --- | --- |
| 1 | before-arm | {authenticated} | primary-the-stage-three-session-001-before-arm.json |
| 2 | before-arm | {subscribed} | primary-the-stage-three-session-002-before-arm.json |
| 3 | before-arm | {subscribed} | primary-the-stage-three-session-003-before-arm.json |
| 4 | before-arm | {subscribed} | primary-the-stage-three-session-004-before-arm.json |
| 5 | in-window | {position_response} | primary-the-stage-three-session-005-in-window.json |
| 6 | in-window | {position_response} | primary-the-stage-three-session-006-in-window.json |
| 7 | in-window | {position_response} | primary-the-stage-three-session-007-in-window.json |
| 8 | in-window | {position_response} | primary-the-stage-three-session-008-in-window.json |
| 9 | in-window | {position_response} | primary-the-stage-three-session-009-in-window.json |
| 10 | in-window | {position_response} | primary-the-stage-three-session-010-in-window.json |
| 11 | in-window | {position_response} | primary-the-stage-three-session-011-in-window.json |
| 12 | in-window | {position_response} | primary-the-stage-three-session-012-in-window.json |
| 13 | in-window | {position_response} | primary-the-stage-three-session-013-in-window.json |
| 14 | in-window | {position_response} | primary-the-stage-three-session-014-in-window.json |
| 15 | in-window | {position_response} | primary-the-stage-three-session-015-in-window.json |
| 16 | in-window | {position_response} | primary-the-stage-three-session-016-in-window.json |
| 17 | in-window | ack echoing the arm | primary-the-stage-three-session-017-in-window.json |
| 18 | in-window | {all_orders_response} | primary-the-stage-three-session-018-in-window.json |
| 19 | in-window | {order_response} | primary-the-stage-three-session-019-in-window.json |
| 20 | in-window | {position_response} | primary-the-stage-three-session-020-in-window.json |
| 21 | in-window | {order_response} | primary-the-stage-three-session-021-in-window.json |
| 22 | in-window | {position_response} | primary-the-stage-three-session-022-in-window.json |
| 23 | in-window | {order_response} | primary-the-stage-three-session-023-in-window.json |
| 24 | in-window | {position_response} | primary-the-stage-three-session-024-in-window.json |
| 25 | in-window | {order_response} | primary-the-stage-three-session-025-in-window.json |
| 26 | in-window | {position_response} | primary-the-stage-three-session-026-in-window.json |
| 27 | in-window | {order_response} | primary-the-stage-three-session-027-in-window.json |
| 28 | in-window | {position_response} | primary-the-stage-three-session-028-in-window.json |
| 29 | in-window | {order_response} | primary-the-stage-three-session-029-in-window.json |
| 30 | in-window | {position_response} | primary-the-stage-three-session-030-in-window.json |
| 31 | in-window | {position_response} | primary-the-stage-three-session-031-in-window.json |
| 32 | in-window | {position_response} | primary-the-stage-three-session-032-in-window.json |
| 33 | in-window | {position_response} | primary-the-stage-three-session-033-in-window.json |
| 34 | in-window | {position_response} | primary-the-stage-three-session-034-in-window.json |
| 35 | in-window | {position_response} | primary-the-stage-three-session-035-in-window.json |
| 36 | in-window | {position_response} | primary-the-stage-three-session-036-in-window.json |
| 37 | in-window | {position_response} | primary-the-stage-three-session-037-in-window.json |
| 38 | in-window | {position_response} | primary-the-stage-three-session-038-in-window.json |
| 39 | in-window | {position_response} | primary-the-stage-three-session-039-in-window.json |
| 40 | in-window | {position_response} | primary-the-stage-three-session-040-in-window.json |
| 41 | in-window | {position_response} | primary-the-stage-three-session-041-in-window.json |
| 42 | in-window | {position_response} | primary-the-stage-three-session-042-in-window.json |

### the crossing session (subaccount)

- Stream authenticated (authentication and the three subscriptions confirmed): yes
- Arm written: yes; its outcome as the session reported it: Accepted
- Ended by: a graceful close; connection attempts 1 (failed 0), arm failures 0, frames the codec could not decode 0
- Error: none
- Capture: whole: no loss the run found could hold this session's records (no gap the journal's markers show, no drop they leave unaccounted, no record its writer left unwritten, no end of the journal left unread)
- Its resync's `get_user_orders` pages (decision 0132 item 5), as its journal kept them (a partial capture may miss one): asked 1, answered by a page 1; full pages, each by its page size and offset: none

**What it shows:** An ack echoing the arm arrived in its window: the shape decision 0132 item 1 reads as the arm's Final acceptance, which the probe codec reports (FBC-jxau decodes it from FBC-291a's capture); the drop test (0132 item 4) then shows whether the reading holds.

| n | when | what | file |
| --- | --- | --- | --- |
| 1 | before-arm | {authenticated} | subaccount-the-crossing-session-001-before-arm.json |
| 2 | before-arm | {subscribed} | subaccount-the-crossing-session-002-before-arm.json |
| 3 | before-arm | {subscribed} | subaccount-the-crossing-session-003-before-arm.json |
| 4 | before-arm | {subscribed} | subaccount-the-crossing-session-004-before-arm.json |
| 5 | in-window | {position_response} | subaccount-the-crossing-session-005-in-window.json |
| 6 | in-window | ack echoing the arm | subaccount-the-crossing-session-006-in-window.json |
| 7 | in-window | {all_orders_response} | subaccount-the-crossing-session-007-in-window.json |
| 8 | in-window | {order_response} | subaccount-the-crossing-session-008-in-window.json |
| 9 | in-window | {order_response} | subaccount-the-crossing-session-009-in-window.json |
| 10 | in-window | {position_response} | subaccount-the-crossing-session-010-in-window.json |

### the taker IOC session (subaccount)

- Stream authenticated (authentication and the three subscriptions confirmed): yes
- Arm written: yes; its outcome as the session reported it: Accepted
- Ended by: a graceful close; connection attempts 1 (failed 0), arm failures 0, frames the codec could not decode 0
- Error: none
- Capture: whole: no loss the run found could hold this session's records (no gap the journal's markers show, no drop they leave unaccounted, no record its writer left unwritten, no end of the journal left unread)
- Its resync's `get_user_orders` pages (decision 0132 item 5), as its journal kept them (a partial capture may miss one): asked 1, answered by a page 1; full pages, each by its page size and offset: none

**What it shows:** An ack echoing the arm arrived in its window: the shape decision 0132 item 1 reads as the arm's Final acceptance, which the probe codec reports (FBC-jxau decodes it from FBC-291a's capture); the drop test (0132 item 4) then shows whether the reading holds.

| n | when | what | file |
| --- | --- | --- | --- |
| 1 | before-arm | {authenticated} | subaccount-the-taker-IOC-session-001-before-arm.json |
| 2 | before-arm | {subscribed} | subaccount-the-taker-IOC-session-002-before-arm.json |
| 3 | before-arm | {subscribed} | subaccount-the-taker-IOC-session-003-before-arm.json |
| 4 | before-arm | {subscribed} | subaccount-the-taker-IOC-session-004-before-arm.json |
| 5 | in-window | {position_response} | subaccount-the-taker-IOC-session-005-in-window.json |
| 6 | in-window | ack echoing the arm | subaccount-the-taker-IOC-session-006-in-window.json |
| 7 | in-window | {all_orders_response} | subaccount-the-taker-IOC-session-007-in-window.json |
| 8 | in-window | {order_response} | subaccount-the-taker-IOC-session-008-in-window.json |
| 9 | in-window | {order_response} | subaccount-the-taker-IOC-session-009-in-window.json |
| 10 | in-window | {fill_response} | subaccount-the-taker-IOC-session-010-in-window.json |
| 11 | in-window | {position_response} | subaccount-the-taker-IOC-session-011-in-window.json |
| 12 | in-window | {order_response} | subaccount-the-taker-IOC-session-012-in-window.json |
| 13 | in-window | {order_response} | subaccount-the-taker-IOC-session-013-in-window.json |
| 14 | in-window | {fill_response} | subaccount-the-taker-IOC-session-014-in-window.json |
| 15 | in-window | {position_response} | subaccount-the-taker-IOC-session-015-in-window.json |

### the stage-three session (subaccount)

- Stream authenticated (authentication and the three subscriptions confirmed): yes
- Arm written: yes; its outcome as the session reported it: Accepted
- Ended by: a graceful close; connection attempts 1 (failed 0), arm failures 0, frames the codec could not decode 0
- Error: none
- Capture: whole: no loss the run found could hold this session's records (no gap the journal's markers show, no drop they leave unaccounted, no record its writer left unwritten, no end of the journal left unread)
- Its resync's `get_user_orders` pages (decision 0132 item 5), as its journal kept them (a partial capture may miss one): asked 1, answered by a page 1; full pages, each by its page size and offset: none

**What it shows:** An ack echoing the arm arrived in its window: the shape decision 0132 item 1 reads as the arm's Final acceptance, which the probe codec reports (FBC-jxau decodes it from FBC-291a's capture); the drop test (0132 item 4) then shows whether the reading holds.

| n | when | what | file |
| --- | --- | --- | --- |
| 1 | before-arm | {authenticated} | subaccount-the-stage-three-session-001-before-arm.json |
| 2 | before-arm | {subscribed} | subaccount-the-stage-three-session-002-before-arm.json |
| 3 | before-arm | {subscribed} | subaccount-the-stage-three-session-003-before-arm.json |
| 4 | before-arm | {subscribed} | subaccount-the-stage-three-session-004-before-arm.json |
| 5 | in-window | {position_response} | subaccount-the-stage-three-session-005-in-window.json |
| 6 | in-window | ack echoing the arm | subaccount-the-stage-three-session-006-in-window.json |
| 7 | in-window | {all_orders_response} | subaccount-the-stage-three-session-007-in-window.json |
| 8 | in-window | {order_response} | subaccount-the-stage-three-session-008-in-window.json |
| 9 | in-window | {position_response} | subaccount-the-stage-three-session-009-in-window.json |
| 10 | in-window | {order_response} | subaccount-the-stage-three-session-010-in-window.json |
| 11 | in-window | {position_response} | subaccount-the-stage-three-session-011-in-window.json |
| 12 | in-window | {position_response} | subaccount-the-stage-three-session-012-in-window.json |
| 13 | in-window | {order_response} | subaccount-the-stage-three-session-013-in-window.json |
| 14 | in-window | {position_response} | subaccount-the-stage-three-session-014-in-window.json |
| 15 | in-window | {order_response} | subaccount-the-stage-three-session-015-in-window.json |
| 16 | in-window | {position_response} | subaccount-the-stage-three-session-016-in-window.json |
| 17 | in-window | {order_response} | subaccount-the-stage-three-session-017-in-window.json |
| 18 | in-window | {position_response} | subaccount-the-stage-three-session-018-in-window.json |
| 19 | in-window | {order_response} | subaccount-the-stage-three-session-019-in-window.json |
| 20 | in-window | {position_response} | subaccount-the-stage-three-session-020-in-window.json |

## Provider rate refusals

Decision 0135 item 2: how many provider rate refusals each session and each read socket met. The probe provokes none (0135 item 1). Each is counted three ways: how much the run's provider-user limiter's `counts().rejected` rose while it ran (a session's holds, which the runtime makes for its codec's `RateLimited`, decision 0126, and a read socket's, which the probe makes for each `RateLimited` err the adapter reads in one of its frames); its frames in an `err` whose `error_code` is `RateLimited`; and its `order_response`s whose `status` is `RATE_LIMITED`. A session's frames are those its journal kept; a read socket's, which are not journaled, the two it read (the authentication reply and the page), each read as a journal would keep it.

A frame the journal keeps whole (decision 0134 item 2: an echo of authentication, a JSON escape, a repeated member) shows no code and holds no budget (0134 item 6), so none of those counts can see a refusal in it: each such frame, and each that is not JSON, is counted unread. A read socket's unread frames are read once more in memory, as they arrived (nothing of them is written), for a refusal kept whole; a session's reach only its codec and the journal, so a refusal in one it keeps whole is not seen here. The REST reads' answers are not read for refusals: a 429 or 418 on one stops the probe, its status named where it stopped.

What one met is at least the larger of the limiter's count and the refusals its frames show: the two count the same refusals, but each can miss one the other sees (a hold whose frame a partial capture lost, a frame the codec held no budget for), so the larger is a lower bound, not a total.

No provider rate refusal was counted.

Frames unread, kept whole or not JSON: 0. A refusal in a session's unread frame would not show in its counts.

Met by each session, at least, with the read sockets before it: drop session one 0; after drop session one 0; drop session two 0; after drop session two 0; the crossing session 0; after the crossing session 0; the taker IOC session 0; after the taker IOC session 0; the stage-three session 0; after the stage-three session 0.

| session | on | limiter rejected | RateLimited errs | RATE_LIMITED order responses | frames unread | refusals in frames kept whole | met, at least | refusal frames |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| drop session one | read socket: primary (drop) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| drop session one | read socket: subaccount | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| drop session one | read socket: primary (the comparison after X's place) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| drop session one | read socket: primary | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| drop session one | read socket: subaccount (drop) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| drop session one | read socket: subaccount (the comparison after X's place) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| drop session one | the session | 0 | 0 | 0 | 0 | not seen | 0 | none |
| drop session one | the session | 0 | 0 | 0 | 0 | not seen | 0 | none |
| after drop session one | read socket: primary (drop) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| after drop session one | read socket: subaccount | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| after drop session one | read socket: primary (X and its trades) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| after drop session one | read socket: primary | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| after drop session one | read socket: subaccount (drop) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| after drop session one | read socket: subaccount (X and its trades) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| drop session two | read socket: primary (drop) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| drop session two | read socket: subaccount | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| drop session two | read socket: primary (the read before the drop) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| drop session two | read socket: primary | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| drop session two | read socket: subaccount (drop) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| drop session two | read socket: subaccount (the read before the drop) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| drop session two | the session | 0 | 0 | 0 | 0 | not seen | 0 | none |
| drop session two | the session | 0 | 0 | 0 | 0 | not seen | 0 | none |
| after drop session two | read socket: primary (the reads after the drop) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| after drop session two | read socket: primary (X, Y and their trades) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| after drop session two | read socket: primary (drop) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| after drop session two | read socket: subaccount | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| after drop session two | read socket: subaccount (the reads after the drop) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| after drop session two | read socket: subaccount (X, Y and their trades) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| after drop session two | read socket: primary | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| after drop session two | read socket: subaccount (drop) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the crossing session | read socket: primary (cross) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the crossing session | read socket: subaccount | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the crossing session | read socket: primary (the comparison after the crossing post-only) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the crossing session | read socket: primary (the comparison after the stop's cancels) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the crossing session | read socket: primary | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the crossing session | read socket: subaccount (cross) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the crossing session | read socket: subaccount (the comparison after the crossing post-only) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the crossing session | read socket: subaccount (the comparison after the stop's cancels) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the crossing session | the session | 0 | 0 | 0 | 0 | not seen | 0 | none |
| the crossing session | the session | 0 | 0 | 0 | 0 | not seen | 0 | none |
| after the crossing session | read socket: primary (cross) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| after the crossing session | read socket: subaccount | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| after the crossing session | read socket: primary | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| after the crossing session | read socket: subaccount (cross) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the taker IOC session | read socket: primary (take) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the taker IOC session | read socket: subaccount | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the taker IOC session | read socket: primary (the comparison after the taker IOC) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the taker IOC session | read socket: primary (the comparison after a flatten IOC) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the taker IOC session | read socket: primary (the comparison after the stop's cancels) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the taker IOC session | read socket: primary | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the taker IOC session | read socket: subaccount (take) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the taker IOC session | read socket: subaccount (the comparison after the taker IOC) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the taker IOC session | read socket: subaccount (the comparison after a flatten IOC) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the taker IOC session | read socket: subaccount (the comparison after the stop's cancels) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the taker IOC session | the session | 0 | 0 | 0 | 0 | not seen | 0 | none |
| the taker IOC session | the session | 0 | 0 | 0 | 0 | not seen | 0 | none |
| after the taker IOC session | read socket: primary (take) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| after the taker IOC session | read socket: subaccount | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| after the taker IOC session | read socket: primary (the taker IOC and its trades) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| after the taker IOC session | read socket: primary | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| after the taker IOC session | read socket: subaccount (take) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| after the taker IOC session | read socket: subaccount (the taker IOC and its trades) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the stage-three session | read socket: primary (pages) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the stage-three session | read socket: subaccount | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the stage-three session | read socket: primary (the comparison after P1's place) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the stage-three session | read socket: primary (the comparison after P2's place) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the stage-three session | read socket: primary (the comparison after P3's place) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the stage-three session | read socket: primary (the comparison after P1's cancel) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the stage-three session | read socket: primary (the comparison after P2's cancel) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the stage-three session | read socket: primary (the comparison after P3's cancel) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the stage-three session | read socket: primary (the comparison after the stop's cancels) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the stage-three session | read socket: primary (stage three's pager) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the stage-three session | read socket: primary | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the stage-three session | read socket: subaccount (pages) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the stage-three session | read socket: subaccount (the comparison after P1's place) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the stage-three session | read socket: subaccount (the comparison after P2's place) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the stage-three session | read socket: subaccount (the comparison after P3's place) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the stage-three session | read socket: subaccount (the comparison after P1's cancel) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the stage-three session | read socket: subaccount (the comparison after P2's cancel) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the stage-three session | read socket: subaccount (the comparison after P3's cancel) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the stage-three session | read socket: subaccount (the comparison after the stop's cancels) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the stage-three session | read socket: subaccount (stage three's pager) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| the stage-three session | the session | 0 | 0 | 0 | 0 | not seen | 0 | none |
| the stage-three session | the session | 0 | 0 | 0 | 0 | not seen | 0 | none |
| after the stage-three session | read socket: primary (pages) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| after the stage-three session | read socket: subaccount | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| after the stage-three session | read socket: primary | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |
| after the stage-three session | read socket: subaccount (pages) | 0 | 0 | 0 | 0 | 0 | 0 | not journaled |

## The place stages' registries

Decision 0148 items 3 and 7: one registry per account and step, declared `CodProbeRun::owner_supervised_places` on its one market, never a testnet run (decision 0143 item 3), bound to its account, its fills through one fill ledger across every session it serves (decision 0132 item 5). Its `MayPlace` list holds one minimum size per order and the account's flatten IOCs, a fence met. The bounds held for a registry when, at each of its sessions' ends, its horizon was still full and the session ended within the age bound of the registry's first session's start.

| registry | account | declaration | testnet run | max age | span bound | max entries | held |
| --- | --- | --- | --- | --- | --- | --- | --- |
| drop | primary | CodProbeRun::owner_supervised_places | no | 3600s | 1800s | above the registry's fill ceiling, every order its list may place counted at the instrument's minimum size, its flatten IOCs --flatten-attempts (a fence met; neither the ceiling nor the attempts is shown, 0151 item 10) | yes |
| drop | subaccount | CodProbeRun::owner_supervised_places | no | 3600s | 1800s | above the registry's fill ceiling, every order its list may place counted at the instrument's minimum size, its flatten IOCs --flatten-attempts (a fence met; neither the ceiling nor the attempts is shown, 0151 item 10) | yes |
| cross | primary | CodProbeRun::owner_supervised_places | no | 3600s | 1800s | above the registry's fill ceiling, every order its list may place counted at the instrument's minimum size, its flatten IOCs --flatten-attempts (a fence met; neither the ceiling nor the attempts is shown, 0151 item 10) | yes |
| take | primary | CodProbeRun::owner_supervised_places | no | 3600s | 1800s | above the registry's fill ceiling, every order its list may place counted at the instrument's minimum size, its flatten IOCs --flatten-attempts (a fence met; neither the ceiling nor the attempts is shown, 0151 item 10) | yes |
| pages | primary | CodProbeRun::owner_supervised_places | no | 3600s | 1800s | above the registry's fill ceiling, every order its list may place counted at the instrument's minimum size, its flatten IOCs --flatten-attempts (a fence met; neither the ceiling nor the attempts is shown, 0151 item 10) | yes |
| cross | subaccount | CodProbeRun::owner_supervised_places | no | 3600s | 1800s | above the registry's fill ceiling, every order its list may place counted at the instrument's minimum size, its flatten IOCs --flatten-attempts (a fence met; neither the ceiling nor the attempts is shown, 0151 item 10) | yes |
| take | subaccount | CodProbeRun::owner_supervised_places | no | 3600s | 1800s | above the registry's fill ceiling, every order its list may place counted at the instrument's minimum size, its flatten IOCs --flatten-attempts (a fence met; neither the ceiling nor the attempts is shown, 0151 item 10) | yes |
| pages | subaccount | CodProbeRun::owner_supervised_places | no | 3600s | 1800s | above the registry's fill ceiling, every order its list may place counted at the instrument's minimum size, its flatten IOCs --flatten-attempts (a fence met; neither the ceiling nor the attempts is shown, 0151 item 10) | yes |

| registry | session ended | after its first session's start | past the span bound | horizon | fills held | replays applied | duplicate | before watermark | beyond horizon | untimed |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| drop | drop session one | 2973 ms | no | full | 0 | 0 | 0 | 0 | 0 | 0 |
| drop | drop session two | 13764 ms | no | full | 0 | 0 | 0 | 0 | 0 | 0 |
| drop | drop session one | 3113 ms | no | full | 0 | 0 | 0 | 0 | 0 | 0 |
| drop | drop session two | 13596 ms | no | full | 0 | 0 | 0 | 0 | 0 | 0 |
| cross | the crossing session | 4455 ms | no | full | 0 | 0 | 0 | 0 | 0 | 0 |
| take | the taker IOC session | 7071 ms | no | full | 2 | 0 | 0 | 0 | 0 | 0 |
| pages | the stage-three session | 15606 ms | no | full | 0 | 0 | 0 | 0 | 0 | 0 |
| cross | the crossing session | 4447 ms | no | full | 0 | 0 | 0 | 0 | 0 | 0 |
| take | the taker IOC session | 7457 ms | no | full | 2 | 0 | 0 | 0 | 0 | 0 |
| pages | the stage-three session | 14318 ms | no | full | 0 | 0 | 0 | 0 | 0 | 0 |

## What the run declares, and the owner's part (decision 0148 item 10, 0151 item 10)

- The key: `qfex.exec.production_places = probe_place_stages`, on every place-stage session's configuration and on no read's (decision 0148 item 4)
- The CodProbeRun declarations, each on its registry's one market, none a testnet run (decision 0148 item 3): drop on primary: CodProbeRun::owner_supervised_places; drop on subaccount: CodProbeRun::owner_supervised_places; cross on primary: CodProbeRun::owner_supervised_places; take on primary: CodProbeRun::owner_supervised_places; pages on primary: CodProbeRun::owner_supervised_places; cross on subaccount: CodProbeRun::owner_supervised_places; take on subaccount: CodProbeRun::owner_supervised_places; pages on subaccount: CodProbeRun::owner_supervised_places
- The fences met, never their values: the caps set, positive and each admitting three of the instrument's minimum size at the touch (--resting-cap-usd and --inventory-cap-usd); the distance from the touch at least 20 bps (--away-bps); the flatten cap below the distance (--flatten-cap-bps); the crossing post-only's margin through the far touch positive and no more than the flatten cap (--cross-through-bps); the flatten attempts 1 to 3 (--flatten-attempts)
- The taker fee's sign, by account (no amount): primary: paid; subaccount: paid
- Not checked by the probe: --sole-trader, the owner's declaration of any deposit, withdrawal or transfer pending into or out of a subaccount the configuration does not name let settle, then every client of every account of the user stopped, every account of the user cleared and checked in QFEX's app to hold no position and no open order, TWAP or stop order, with nothing pending into or out of such a subaccount at that check, the app session of that check closed, and the run started at least one declared rate window after it closed; and, from that stopping until the owner's look after the run, each such subaccount idle and, from that check on, empty, no client but the probe connected to any account of the user, named or not, and app sessions opened only for the owner's steps before and after the run, as decision 0159 item 6 reads the flag (decision 0148 item 7), recorded as given; and the owner's steps after the run, the restart of the proxy the run went through, the hand actions, the probe's read and the look at each subaccount the configuration does not name (decision 0159 item 5), not recorded: the probe cannot check them, nor show that no fill of ours traded with such a subaccount, since no read shows which account a fill traded with (decision 0159 item 8)
- The hand actions declared: `--reconciled none`, the owner's declaration of what was done by hand after an earlier run's stop (0151 item 6): recorded as given and unchecked
- The hand actions this run leaves the owner: none: the last read of every named account showed no order of ours and a flat position

## Files

Fixtures written: primary-drop-session-one-001-before-arm.json; primary-drop-session-one-002-before-arm.json; primary-drop-session-one-003-before-arm.json; primary-drop-session-one-004-before-arm.json; primary-drop-session-one-005-in-window.json; primary-drop-session-one-006-in-window.json; primary-drop-session-one-007-in-window.json; primary-drop-session-one-008-in-window.json; primary-drop-session-one-009-in-window.json; primary-drop-session-one-010-in-window.json; primary-drop-session-one-011-in-window.json; primary-drop-session-one-012-in-window.json; primary-drop-session-one-013-in-window.json; primary-drop-session-one-014-in-window.json; primary-drop-session-one-015-in-window.json; primary-drop-session-one-016-in-window.json; primary-drop-session-one-017-in-window.json; primary-drop-session-one-018-in-window.json; primary-drop-session-one-019-in-window.json; primary-drop-session-one-020-in-window.json; primary-drop-session-two-001-before-arm.json; primary-drop-session-two-002-before-arm.json; primary-drop-session-two-003-before-arm.json; primary-drop-session-two-004-before-arm.json; primary-drop-session-two-005-in-window.json; primary-drop-session-two-006-in-window.json; primary-drop-session-two-007-in-window.json; primary-drop-session-two-008-in-window.json; primary-drop-session-two-009-in-window.json; primary-drop-session-two-010-in-window.json; primary-drop-session-two-011-in-window.json; primary-drop-session-two-012-in-window.json; primary-drop-session-two-013-in-window.json; primary-drop-session-two-014-in-window.json; primary-drop-session-two-015-in-window.json; primary-drop-session-two-016-in-window.json; primary-drop-session-two-017-in-window.json; primary-drop-session-two-018-in-window.json; primary-drop-session-two-019-in-window.json; primary-drop-session-two-020-in-window.json; subaccount-drop-session-one-001-before-arm.json; subaccount-drop-session-one-002-before-arm.json; subaccount-drop-session-one-003-before-arm.json; subaccount-drop-session-one-004-before-arm.json; subaccount-drop-session-one-005-in-window.json; subaccount-drop-session-one-006-in-window.json; subaccount-drop-session-one-007-in-window.json; subaccount-drop-session-one-008-in-window.json; subaccount-drop-session-two-001-before-arm.json; subaccount-drop-session-two-002-before-arm.json; subaccount-drop-session-two-003-before-arm.json; subaccount-drop-session-two-004-before-arm.json; subaccount-drop-session-two-005-in-window.json; subaccount-drop-session-two-006-in-window.json; subaccount-drop-session-two-007-in-window.json; subaccount-drop-session-two-008-in-window.json; subaccount-drop-session-two-009-in-window.json; README.md; primary-the-crossing-session-001-before-arm.json; primary-the-crossing-session-002-before-arm.json; primary-the-crossing-session-003-before-arm.json; primary-the-crossing-session-004-before-arm.json; primary-the-crossing-session-005-in-window.json; primary-the-crossing-session-006-in-window.json; primary-the-crossing-session-007-in-window.json; primary-the-crossing-session-008-in-window.json; primary-the-crossing-session-009-in-window.json; primary-the-crossing-session-010-in-window.json; primary-the-crossing-session-011-in-window.json; primary-the-crossing-session-012-in-window.json; primary-the-crossing-session-013-in-window.json; primary-the-crossing-session-014-in-window.json; primary-the-crossing-session-015-in-window.json; primary-the-crossing-session-016-in-window.json; primary-the-crossing-session-017-in-window.json; primary-the-crossing-session-018-in-window.json; primary-the-crossing-session-019-in-window.json; primary-the-crossing-session-020-in-window.json; primary-the-crossing-session-021-in-window.json; primary-the-taker-IOC-session-001-before-arm.json; primary-the-taker-IOC-session-002-before-arm.json; primary-the-taker-IOC-session-003-before-arm.json; primary-the-taker-IOC-session-004-before-arm.json; primary-the-taker-IOC-session-005-in-window.json; primary-the-taker-IOC-session-006-in-window.json; primary-the-taker-IOC-session-007-in-window.json; primary-the-taker-IOC-session-008-in-window.json; primary-the-taker-IOC-session-009-in-window.json; primary-the-taker-IOC-session-010-in-window.json; primary-the-taker-IOC-session-011-in-window.json; primary-the-taker-IOC-session-012-in-window.json; primary-the-taker-IOC-session-013-in-window.json; primary-the-taker-IOC-session-014-in-window.json; primary-the-taker-IOC-session-015-in-window.json; primary-the-taker-IOC-session-016-in-window.json; primary-the-taker-IOC-session-017-in-window.json; primary-the-taker-IOC-session-018-in-window.json; primary-the-taker-IOC-session-019-in-window.json; primary-the-taker-IOC-session-020-in-window.json; primary-the-taker-IOC-session-021-in-window.json; primary-the-taker-IOC-session-022-in-window.json; primary-the-taker-IOC-session-023-in-window.json; primary-the-taker-IOC-session-024-in-window.json; primary-the-taker-IOC-session-025-in-window.json; primary-the-taker-IOC-session-026-in-window.json; subaccount-the-crossing-session-001-before-arm.json; subaccount-the-crossing-session-002-before-arm.json; subaccount-the-crossing-session-003-before-arm.json; subaccount-the-crossing-session-004-before-arm.json; subaccount-the-crossing-session-005-in-window.json; subaccount-the-crossing-session-006-in-window.json; subaccount-the-crossing-session-007-in-window.json; subaccount-the-crossing-session-008-in-window.json; subaccount-the-crossing-session-009-in-window.json; subaccount-the-crossing-session-010-in-window.json; subaccount-the-taker-IOC-session-001-before-arm.json; subaccount-the-taker-IOC-session-002-before-arm.json; subaccount-the-taker-IOC-session-003-before-arm.json; subaccount-the-taker-IOC-session-004-before-arm.json; subaccount-the-taker-IOC-session-005-in-window.json; subaccount-the-taker-IOC-session-006-in-window.json; subaccount-the-taker-IOC-session-007-in-window.json; subaccount-the-taker-IOC-session-008-in-window.json; subaccount-the-taker-IOC-session-009-in-window.json; subaccount-the-taker-IOC-session-010-in-window.json; subaccount-the-taker-IOC-session-011-in-window.json; subaccount-the-taker-IOC-session-012-in-window.json; subaccount-the-taker-IOC-session-013-in-window.json; subaccount-the-taker-IOC-session-014-in-window.json; subaccount-the-taker-IOC-session-015-in-window.json; README.md; primary-the-stage-three-session-001-before-arm.json; primary-the-stage-three-session-002-before-arm.json; primary-the-stage-three-session-003-before-arm.json; primary-the-stage-three-session-004-before-arm.json; primary-the-stage-three-session-005-in-window.json; primary-the-stage-three-session-006-in-window.json; primary-the-stage-three-session-007-in-window.json; primary-the-stage-three-session-008-in-window.json; primary-the-stage-three-session-009-in-window.json; primary-the-stage-three-session-010-in-window.json; primary-the-stage-three-session-011-in-window.json; primary-the-stage-three-session-012-in-window.json; primary-the-stage-three-session-013-in-window.json; primary-the-stage-three-session-014-in-window.json; primary-the-stage-three-session-015-in-window.json; primary-the-stage-three-session-016-in-window.json; primary-the-stage-three-session-017-in-window.json; primary-the-stage-three-session-018-in-window.json; primary-the-stage-three-session-019-in-window.json; primary-the-stage-three-session-020-in-window.json; primary-the-stage-three-session-021-in-window.json; primary-the-stage-three-session-022-in-window.json; primary-the-stage-three-session-023-in-window.json; primary-the-stage-three-session-024-in-window.json; primary-the-stage-three-session-025-in-window.json; primary-the-stage-three-session-026-in-window.json; primary-the-stage-three-session-027-in-window.json; primary-the-stage-three-session-028-in-window.json; primary-the-stage-three-session-029-in-window.json; primary-the-stage-three-session-030-in-window.json; primary-the-stage-three-session-031-in-window.json; primary-the-stage-three-session-032-in-window.json; primary-the-stage-three-session-033-in-window.json; primary-the-stage-three-session-034-in-window.json; primary-the-stage-three-session-035-in-window.json; primary-the-stage-three-session-036-in-window.json; primary-the-stage-three-session-037-in-window.json; primary-the-stage-three-session-038-in-window.json; primary-the-stage-three-session-039-in-window.json; primary-the-stage-three-session-040-in-window.json; primary-the-stage-three-session-041-in-window.json; primary-the-stage-three-session-042-in-window.json; subaccount-the-stage-three-session-001-before-arm.json; subaccount-the-stage-three-session-002-before-arm.json; subaccount-the-stage-three-session-003-before-arm.json; subaccount-the-stage-three-session-004-before-arm.json; subaccount-the-stage-three-session-005-in-window.json; subaccount-the-stage-three-session-006-in-window.json; subaccount-the-stage-three-session-007-in-window.json; subaccount-the-stage-three-session-008-in-window.json; subaccount-the-stage-three-session-009-in-window.json; subaccount-the-stage-three-session-010-in-window.json; subaccount-the-stage-three-session-011-in-window.json; subaccount-the-stage-three-session-012-in-window.json; subaccount-the-stage-three-session-013-in-window.json; subaccount-the-stage-three-session-014-in-window.json; subaccount-the-stage-three-session-015-in-window.json; subaccount-the-stage-three-session-016-in-window.json; subaccount-the-stage-three-session-017-in-window.json; subaccount-the-stage-three-session-018-in-window.json; subaccount-the-stage-three-session-019-in-window.json; subaccount-the-stage-three-session-020-in-window.json; primary-the-pager-01.json; primary-the-pager-02.json; primary-the-pager-03.json; primary-the-pager-04.json; primary-the-pager-05.json; subaccount-the-pager-01.json; subaccount-the-pager-02.json; subaccount-the-pager-03.json; subaccount-the-pager-04.json; subaccount-the-pager-05.json; README.md. Withheld: none. Not written or not checked: none.

Members whose string value a fixture keeps as received: aggressor_side; execution_type; margin_mode; order_origin; order_type; side; status; subscribed; tif; time_in_force; type. The privacy check knows credential and address shapes only: read every fixture for an identifying string (an email, a user name, an address in another form) before committing it.

Decision 0132's list is answered above for each named account, each item not measured there saying why. A flatten is made only after a fill of ours, and the report shows each one made. Not measured by the drop test (decision 0132 item 4): an order placed through another live connection after the arm, and whether an arm or a drop cancels another account's orders, since no order of ours rests on another account while a session runs. Not checked by the probe: `--sole-trader`, the owner's declaration of any deposit, withdrawal or transfer pending into or out of a subaccount the configuration does not name let settle, then every client of every account of the user stopped, every account of the user cleared and checked in QFEX's app to hold no position and no open order, TWAP or stop order, with nothing pending into or out of such a subaccount at that check, the app session of that check closed, and the run started at least one declared rate window after it closed; and, from that stopping until the owner's look after the run, each such subaccount idle and, from that check on, empty, no client but the probe connected to any account of the user, named or not, and app sessions opened only for the owner's steps before and after the run, as decision 0159 item 6 reads the flag (decision 0148 item 7), recorded as given; and the owner's steps after the run, the restart of the proxy the run went through, the hand actions, the probe's read and the look at each subaccount the configuration does not name (decision 0159 item 5), not recorded. Nor can the probe show that no fill of ours traded with a subaccount the configuration does not name: no read shows which account a fill traded with (decision 0159 item 8).
