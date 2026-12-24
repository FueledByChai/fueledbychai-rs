# 0193 — Monaco's first order-entry run is on production, at the smallest size, under a production_probe mode, and a later venue's is too, amending 0180 and 0190

Status: accepted
Date: 2026-12-24

## Context

0180 item 7 opens Monaco's order entry on its testnet or a loopback host alone, and has mainnet wait for a
record based on a testnet session. 0190 item 1 builds that: `monaco.exec.mode` takes the one value `orders`,
refused on any other origin until FBC-u93h's testnet run. That run has not been made.

On 2026-12-24 the owner was offered testnet first or a small production account, with the cost of each:
production needs this record and a mode of its own, and risks a small sum, since a run drops its connection
on purpose to see whether Monaco's timer cancels what rests. The owner chose "Straight to production", said
that testing "in a prod acct, with very small position sizes" is fine, and then: "let's keep this decision
for any future exchanges as well".

What a testnet shows is the testnet's: 0180 names a testnet that answers otherwise than production as a
thing that would show it wrong. QFEX's probe went to production the same way, under a mode of its own (0143)
and a fence on its places (0148).

Monaco's order snapshot is declared untrustworthy, so no resync seeds a market there (0055), and a market
seeded by hand arms only in a declared testnet run (0067) or, seeded flat, in a declared probe's (0140 item
6, 0148 item 3).

## Decision

1. **The owner's choice.** FBC-u93h's run is on Monaco's production, on the owner's own account, started by
   the owner, at the pair's smallest order size. A testnet run is no longer needed before it. This replaces
   the last sentence of 0180 item 7 and the testnet condition of 0190 item 1 for that run alone.
2. **A mode of its own.** `monaco.exec.mode` takes a second value, `production_probe`. Under it the REST
   origin's host is exactly `apimonaco.xyz` and the WebSocket origin's exactly `ws.apimonaco.xyz`, or both
   are loopback hosts. Any other origin, the testnet's included, is refused by its key. `orders` keeps its
   rule, so no production origin passes it.
3. **The smallest size alone.** Under `production_probe` the codec refuses unsent, `Unsupported`, any place
   above the instrument's `min_size`, a reducing one included. The minimum is Monaco's, so no number of ours
   enters the code. The capabilities are otherwise the same in both modes. This departs from 0003 as 0148
   item 4 does: a capability cannot say it.
4. **The seed.** The sample builds each production registry with
   `CodProbeRun::owner_supervised_places(market)`, never with `TestnetRun`, and seeds it flat. Before each
   seed it reads the position. If that does not read flat, nothing is seeded, armed or placed, and Stop only
   cancels, waiting for no reading first. This departs from the words of 0140 item 6 and 0148 item 3 in two
   ways, since Monaco's timer and the run's lease are for one market. They ask that no other process trade
   the account: the owner confirms it of the market alone (`--sole-trader`). They ask that no order be open
   on the account: the market alone is read, empty before the run's first order. The registry a restart
   builds afresh is seeded while the run's own order may rest, which is what that step tests.
5. **The sample's `--production` flag.** Without it the program runs on testnet as before, but that item 4's
   reading before each seed and item 6 hold there too. With it the program sets item 2's mode,
   defaults to the production origins, and keeps its leases and its client-id mark apart from the testnet
   runs'. It prints first, on the terminal alone, that the money is real and what both caps are (0113), and
   refuses a `--size` that is not the pair's smallest. A size, a cap and a distance stay required flags.
6. **A region refusal ends the run.** A 451 to any order request, the timer's included, ends the steps, and
   no further place or session follows but what Stop needs to cancel (0180 item 6).
7. **What the run may change.** Its report and evidence are what FBC-u93h's record rests on: whether the
   snapshot is trustworthy, with what lag, and whether `orders` may name a production origin. Until that
   record, order entry on Monaco's production exists under `production_probe` alone.
8. **Later venues.** The first owner-run order test of a venue added after this one is planned for that
   venue's production, at its smallest size, and a testnet run is not a condition of it. Each still needs
   its own record for its mode and its fence, the owner's approval of that record and of its credential
   code, the owner's own caps, and the owner to start the run. Nothing paused or parked is reopened by this.

## Alternatives

- **Testnet first**, as 0180 had it: no code and no money at risk. The owner declined it.
- **Let `orders` name the production hosts.** One value would then open unlimited order entry on
  capabilities nobody has measured, for every consumer of the library.
- **Keep the size fence in the sample.** Another program that set the mode would have none.
- **Allow a multiple of the smallest size.** A number to choose, for nothing the run has to measure.
- **`TestnetRun` on production.** It arms any hand seed, whatever its size, and would be false.
- **A new declaration in fbc-oms for this run.** 0148's says what is needed: one market, seeded flat, Start
  only while flat.

## Consequences

- The run can lose money: fees, the spread twice with `--allow-fill`, and a fill of an order that was to
  rest, which the owner closes by hand.
- An order can be left resting on production, by a timer that does not fire say. The program cancels it on a
  new connection, and otherwise names it for the owner's hand cancel.
- A fill between the position's read and the seed, on a list that lags, seeds a market flat that is not. The
  comparison after the step and Stop's read of each order by its id tell of it, and nothing opens a position
  meanwhile but at the smallest size, under both caps.
- A flatten above the smallest size is refused. The run opens at most one order's size at a time and stops at
  a fill it did not ask for, so it needs none.

## What would show this was wrong

- A place above the smallest size, or any order under `orders`, reaching Monaco's production.
- A production run that opened a position while another of its own was held.
- Monaco's production differing between this run and a later one in what the capabilities state.
