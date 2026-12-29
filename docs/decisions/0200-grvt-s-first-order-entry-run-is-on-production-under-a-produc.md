# 0200 — GRVT's first order-entry run is on production, under a production_probe mode whose fence is twice the smallest order value, amending 0140, 0148 and 0196

Status: accepted
Date: 2026-12-28

## Context

0194 item 9 opens GRVT's order entry on a loopback address, or on GRVT's production under a `production_probe` mode
that needs a record of its own. 0193 item 8 has a later venue's first run at its smallest size, and 0194 says why that
cannot hold here: on some GRVT markets the smallest size is worth less than the smallest order value GRVT accepts. On
2026-12-26 GRVT's public list gave 184 perpetuals: 179 with a smallest value of 5 in their quote currency, four with
20 and one, BTC, with 100. BTC's smallest size was then worth about half its smallest value, and ETH's about a
twelfth.

What GRVT's pages say that shapes the fence (https://api-docs.grvt.io/trading_api/, read 2026-12-26):

- An order below the smallest value is refused, a reducing one too: 2066, and 2067, "Please try reducing your position
  again with a higher price or size". No page says at which price GRVT takes the value.
- So a position opened at exactly the smallest value cannot be closed at a lower price.

The codec knows an order's limit price and no market price. For a buy, the limit is the most it can pay. For a sell it
is the least it can receive, so a sell's own limit bounds nothing.

GRVT's timer covers the whole sub-account (0196). Its snapshot is declared untrustworthy, so no resync seeds a market.
A market seeded by hand arms only in a declared testnet run (0067) or, seeded flat, a declared probe's (0140 item 6,
0148 item 3).

## Decision

1. **A mode of its own.** `grvt.exec.mode` takes a second value, `production_probe`. Under it the hosts are exactly
   `market-data.grvt.io` for market data's REST and WebSocket origins, `edge.grvt.io` for the login and
   `trades.grvt.io` for trading, each over TLS on its default port; or all four are loopback hosts. Any other host, or
   a mix, is refused by its key. `orders` keeps its rule, loopback alone.
2. **The fence, in the codec.** Under `production_probe` a place is refused unsent, `Unsupported`, unless it is one of
   two:
   - **a buy**, post-only good-till-time or IOC, no larger than the fence. The fence is the smallest whole number of
     size steps whose value, at the order's own limit price, is at least twice the instrument's `min_notional`, or
     `min_size` where that is larger. A buy on an instrument with no `min_notional` is refused;
   - **a reduce-only IOC sell**, which can only close a long position.

   The size, the value and the step are GRVT's. The one number of ours is the two: it leaves room to close the
   position at a lower price, or if GRVT takes the value at another one. The capabilities are the same in both modes.
   This departs from 0003 as 0148 item 4 does: a capability cannot say it.
3. **The run opens long only.** It follows from item 2. What a short position looks like in GRVT's answers is reported
   as not shown.
4. **The sub-account is the run's alone.** The sample has a login and a socket of its own that only read.
   - Before it opens any order-entry session, it reads the positions and open orders of the whole sub-account there.
     If there is any, it opens none, so it never sets the timer, and it says what it found.
   - Each session that may place gets a new registry, built with `CodProbeRun::owner_supervised_places(market)`, never
     with `TestnetRun`, and seeded flat. Before each seed the sample reads the sub-account again, and each earlier
     order of the run by GRVT's id, or by ours where GRVT gave none. One that 0198 ended may be found nowhere. It
     seeds only if there is no position, no earlier order traded but in the finished step 6, and no order is open but,
     in step 7, the run's own. Otherwise it places nothing more and Stops.
   - Stop's own session is under item 11, not under these two.
   - This departs from 0140 item 6 and 0148 item 3 in one way: step 7 seeds a registry while the run's own order may
     rest, which is what it tests.
5. **What the owner confirms, and the program cannot check.** `--sole-trader` says that until the run has ended:
   - nothing else trades this sub-account or sets its timer;
   - it holds no take-profit, stop-loss or other trigger order, which the open list may not show;
   - no other sub-account of the main account spends its rate limits;
   - the API key has the trade permission alone (0194 item 4).
6. **The flags.** Each is required and has no default: the market; the size; both caps; the distance from the touch,
   at least 20 bps (0113 item 4); how far through the touch an IOC may be priced; how far the price may fall and still
   leave the position large enough to close; the timer's length, 60 to 300 s; a long order expiry, at least twice the
   timer's length and a minute more; a short one, at least 15 s and shorter than the timer's length; and the run's
   longest duration, at most an hour. The floors of 60 and 15 s are a judgement: they leave time for step 7's new
   login and for step 3's cancel to be judged.
   - The program prints first, on the terminal alone, that the money is real, that the timer cancels every order of
     the sub-account, and what both caps are (0113).
   - Before the first session, and again just before each buy, it checks the size at the price of the buy. The size
     must be within the fence, and still worth `min_notional` after the stated fall and the IOC's distance. Before the
     first session it checks that for every price the steps would use. If it fails, it places nothing and says which
     sizes would do. It never changes the size.
7. **The steps**, in this order. Each buy that rests is post-only. At most one order of the run is open or in doubt at
   a time, and no buy is placed while one is or while a position is held.

   Under the short expiry:
   1. Open the session with the reading socket still up, and see whether the second login ends the first: whether the
      reading socket stays open and still answers a read. If not, the steps end there. The same is checked after each
      later session opens. The session sets the timer by itself, and its answer is checked.
   2. Rest a buy, and see when GRVT ends it at its expiry, while the timer is kept alive.
   3. Place a buy that would rest, and cancel it by our id without waiting for its answer. See which of the two wins.
      If GRVT shows no trace of the order, wait until 0198 ends it.

   Under the long expiry:

   4. Rest a buy, and cancel it by GRVT's id.
   5. Send a post-only buy that would cross, priced as far through the touch as an IOC may be, so that a quote that
      moves does not leave it resting. It should be refused or cancelled with nothing filled.
   6. Behind `--allow-fill` alone: a buy IOC, then a reduce-only sell IOC of what it filled.
   7. Rest a buy, then drop the socket with no close. See on the reading socket whether GRVT cancels it at once.
      Before the timer can run out, open a new session as after a restart, find the order by its client id, and cancel
      it.
   8. Let the timer run out over an order that was already open at the last refresh, by dropping the session.
   9. Set the timer again in a new session, place an order after its last refresh, drop the session, and let it run
      out again.
   10. Read the order history and the fill history back to the run's first order. Check that the first holds every
       order GRVT was seen to accept, and the second every trade the run was told of.

   Steps 8 and 9 each wait for the timer's length and 30 s from the last refresh. An order still open then means that
   the timer was not seen to fire, and the steps end.

   The run records how soon each place and cancel is answered, how soon the order's own event comes, and how far
   behind it the lists of open orders, positions and fills run. The sample's reads share the run's limits and are
   paced to stay within them, and the report says how fine that makes each reading. A place that is never answered is
   never sent again (0005). A step whose result makes the next one unsafe ends the steps.
8. **What counts as the timer firing.** GRVT's own reason for the order's end is
   `CLIENT_CANCEL_ON_DISCONNECT_TRIGGERED`, and it came no sooner than the timer's length after the last refresh was
   sent. That is judged by when each was sent or arrived here, on this machine's steady clock. GRVT's own times are
   reported beside it. Any other end is not the timer's. If GRVT cancels as the connection drops, steps 8 and 9 are
   reported as not shown.
9. **What ends the steps early.** After any of these no buy is placed, and Stop follows:
   - a 451 to any request, the login included, or a rate refusal;
   - a fill the step did not ask for, or an order or a position that is not the run's;
   - a place, a cancel or a timer refresh that is refused or left unanswered where the step expects otherwise. Step 3
     waits for 0198;
   - the reading socket or the session lost, other than by a step, and not back in 30 s;
   - a reading that still disagrees with the stream after 30 s;
   - a size that no longer passes item 6;
   - the duration, or Ctrl-C.
10. **Flattening.** With `--allow-fill`, a position that the open session's registry knows of is closed by at most
    three reduce-only IOCs. None is sent while another order of the run is open or in doubt. Ctrl-C does not interrupt
    them. The position is the owner's to close without the flag, after a 451, after a fill made while no session was
    open, or if another order stays open or in doubt.
11. **Stop.** Ctrl-C does not cut it short.
    - If no session is open and an order of the run is not seen to have ended, Stop opens one on the registry that
      last held the order. That session only cancels: nothing is seeded, started or placed. If it cannot be opened,
      Stop goes on to its readings.
    - That registry cannot cancel an order it holds as refused, or as never received (0198). If GRVT shows such an
      order open, Stop opens the same kind of session, which only cancels, on a new registry, finds the order there by
      its client id and cancels it.
    - It cancels every order of ours by name and reads each by its id, for at most 30 s. Then it flattens, where item
      10 allows it.
    - Whatever came of either, it closes its session, so that the timer runs out. It reads until every order is seen
      to end, or until the timer's length and 30 s have passed since the last refresh, or since the session closed if
      none was sent.

    It names for the owner:
    - every order of the run not seen to end;
    - the position, unless a reading shows it flat and what the run's orders filled adds up to nothing;
    - every order and position it saw that is not the run's.

    What could not be read is said to be unknown, never flat or ended.
12. **What the run may change.** Its scrubbed report and evidence are what FBC-12p1's record rests on: how late the
    timer acts, how far the reads lag, and whether `orders` may name production. Until that record, order entry on
    GRVT's production exists under `production_probe` alone. A timer not seen to fire keeps it closed (0196 item 7).
13. **What the run leaves unshown**, and its report says so: a used nonce, since showing it means sending an order
    again; how long GRVT keeps its histories beyond the run's own length; how the open list shows an untriggered stop
    order; and, without `--allow-fill`, anything of fills, fees and positions, their lag included.
14. **GRVT is not asked first about `cancelOrdersOnTerminate`.** 0196 said it would be before this run. Step 7 shows
    what a lost connection does by default, which is what the code relies on.

## Alternatives

- **The smallest accepted order exactly.** It is less money, but a price that fell a little would leave a position
  that GRVT refuses to close.
- **Measure the fence at a sell's limit too.** A sell of any size passes when its limit is low enough, and trades at
  the market's price.
- **Give the codec the market's price.** A codec of order entry sees no market data, and an old price would be a fence
  that moves.
- **A largest size in the configuration.** Any program that set the mode could set it to anything.
- **Only allow markets whose smallest size is worth enough.** The fence would be 0193's, but a market falls out of it
  when its price does, and some of the busiest markets are not in it.
- **Let `orders` name the production hosts.** It would open unlimited order entry on behaviour nobody has measured.

## Consequences

- The run can lose money: fees, the spread twice with `--allow-fill`, and a fill of an order that was to rest.
- One buy costs at most twice GRVT's smallest value plus one size step, or its smallest size where that is worth more,
  before fees. The run holds at most one such position. Each order meets both of the owner's caps besides.
- Some positions are left to the owner to close on GRVT's site: a buy that filled in part and left less than the
  smallest value, a price that fell further than the owner allowed for, a sell that the owner's own caps refuse
  because the price rose, and those item 10 leaves.
- An order can rest after the program ends, if the timer does not fire. The program names it. If the program is
  killed, nothing names it, and the owner looks on GRVT's site.
- An order that fills between the readings and the seed, on a list that lags, seeds a market flat that is not. The
  comparison after the step tells of it.
- A reduce-only sell has no bound of its own. It rests on GRVT honouring the flag. Another program that set this mode
  on an account already holding a long position could sell that position.
- The sub-account must be empty before each run, so a leftover from one run stops the next until the owner clears it.

## What would show this was wrong

- A place past the fence, or any order under `orders`, reaching GRVT's production.
- A reduce-only sell that opened a short position.
- An order within the fence, worth its smallest value at its own limit, that GRVT refused as too small.
- A position the run opened that it could not close for its size, though it filled whole.
