# fbc-examples: owner-run sample programs

Each program here is an example target the owner runs by hand. CI builds every one and tests its
wiring against the conformance kit's stub server; nothing in CI runs one against a venue. The
library target is empty. `cargo run -p fbc-examples --example <name> -- --help` lists each
program's flags.

| Program | What it does |
| --- | --- |
| `md_watch` | Prints live Paradex, Binance USD-M, Hibachi, Monaco and GRVT touches and books through fbc-runtime. No orders, no credentials. See below. |
| `testnet_trade` | Paradex TESTNET only: places one post-only order well away from the touch through fbc-oms, cancels it, Stops, drains its session and audits after it (FBC-x69b; FBC-s3p2, decision 0169). |
| `testnet_quote` | A plumbing test, not a strategy: keeps one post-only order a side a fixed offset behind the touch through fbc-oms's execution planner, cancel-and-replace only, until Ctrl-C, `--duration` or `--cycles`, then Stops (FBC-elg7). Paradex TESTNET, or with `--mainnet` a supervised short session on Paradex MAINNET (FBC-tyft). See below. |
| `paradex_testnet_acceptance` | Paradex TESTNET only: FBC-8xr's acceptance run. It writes the evidence report that the snapshot-trust decision (FBC-2f7w) cites (FBC-xji8). |
| `mainnet_smoke` | Paradex MAINNET, real money: testnet_trade's round trip (one post-only order of `--order-usd`, the operator's own size, well away from the touch, its cancel, Stop, the session's drain and the audit after it) on a separate small account, behind `--mainnet` and `--sole-trader` (FBC-p0aa). It Starts only after a trustworthy resync seeded the market (Paradex's snapshot source is trustworthy, decision 0094) and the account is flat. See below. |
| `qfex_preprod_probe` | QFEX PRE-PRODUCTION, or with `--production` QFEX PRODUCTION (decision 0143): stage one of decision 0132 item 7's probe (FBC-l931). It arms cancel-on-disconnect once per account and records what answers the arm, placing nothing; with `--hold-secs` it first holds one trade connection that never arms and records each server ping and close (decision 0146); with `--production --trades-by-order` it makes the read-only capture of decision 0164 item 5's per-order `get_user_trades` read that decision 0164 item 11 asks for (FBC-cz6w). See below. With `--production --place-stages`, the place stages (FBC-9sk2, decision 0148): each named account's drop test, then on each in turn a crossing post-only, a taker IOC whose fill is flattened, and stage three's pages at a page size of 1, its report answering decision 0132's list for each named account. |
| `monaco_testnet` | Monaco's testnet, or with `--production` its production with real money at the pair's smallest size (decision 0193): a fixed list of order-entry steps on one perpetual through fbc-oms, the account's lists compared with the stream after each, then Stop and a report of what Monaco did (FBC-hwz4). The dead-man timer it sets cancels EVERY order the account has on the market, one placed by hand included. See below. |
| `grvt_production` | GRVT's PRODUCTION, real money, on a sub-account of its own: decision 0200's fixed list of order-entry steps on one perpetual through fbc-oms, each buy held to a fence of about twice GRVT's smallest order value, then Stop and a report of what GRVT did (FBC-o7bh). The timer it sets cancels EVERY order of the sub-account, one placed by hand included. See below. |
| `grvt_session` | GRVT's PRODUCTION, real money, on a sub-account of its own: one short supervised session under your own caps, a plumbing test, not a strategy (FBC-pwzb). It keeps one post-only order a side a fixed distance behind the touch through fbc-oms's execution planner until `--duration-s`, Ctrl-C or anything it does not expect, then Stops and reads the sub-account. It never closes a position. The timer it sets cancels EVERY order of the sub-account, one placed by hand included. See below. |

## md_watch

Public market data only: md_watch reads no credential and sends no order. Each venue named runs
on connections of its own, and `--help` lists every flag and every kind of line. Every line
after the first is led by a UTC time: a `TOUCH`, `TRADE`, `HEALTH`, `BOOK` or `STATUS` line by
the time the runtime stamped the input that brought it (a frame's or an HTTP answer's receive
time, the instant a codec's timer fired, or, for a `stale` line, the instant the runtime's
silence alarm went off), and a
`MARKET`, `COUNTS`, `RECONNECT` or `CLOSED` line, which no input carries, by the time md_watch
printed it, as is the `STATUS` line of a GRVT market's listed status, printed at the start. Nothing
in the repository runs it against a venue: its test (`tests/md_watch.rs`) drives each venue's wiring
against the conformance stub on 127.0.0.1 with hand-built frames.

```text
cargo run -p fbc-examples --example md_watch -- --paradex BTC-USD-PERP --binance BTCUSDT
cargo run -p fbc-examples --example md_watch -- --hibachi ETH/USDT-P --binance ETHUSDT
cargo run -p fbc-examples --example md_watch -- --monaco BTC/USDC --top 5
cargo run -p fbc-examples --example md_watch -- --grvt BTC_USDT_Perp --top 5
```

**Hibachi** (FBC-9o7e). `--hibachi <SYMBOL>` first reads the contract from
`GET /market/exchange-info` on `--hibachi-rest`, through `fbc-venue-hibachi`'s discovery: its
tick, step, book granularity, status and session calendar, so nothing is decoded on a grid of
md_watch's own. Then it subscribes the contract's `ask_bid_price`, `trades` and `orderbook` on
the anonymous `/ws/market` of `--hibachi-ws`, and prints the two touches apart:

- `TOUCH hibachi <symbol> ask_bid_price`: the venue's own touch, on the contract's tick. It
  carries no server timestamp and can sit frozen for long stretches, so read each line's receive
  time. A frame without both sides' sizes gives no line and is counted (`unsized_touches`); one
  that follows a touch in force also prints `HEALTH hibachi <symbol> ask_bid_price gap`, since
  that touch is no longer confirmed.
- `BOOK hibachi <symbol> orderbook`: the book's touch and, with `--top`, its best levels. The
  levels are buckets of the subscription's granularity (the contract's quote grid, which
  md_watch's first line names), so the book's touch can sit up to one bucket from the venue's.

`MARKET` says whether the contract is open. It is closed when the read lists it as anything but
trading (an FX pair `PAUSED` for its weekend, the exchange in maintenance), or while its session
calendar closes it (an FX pair from Friday 17:00 to Sunday 17:00 New York time). Whether a closed
contract's feed stays live is not known yet: a stream silent for 30 s is reported stale and
reconnected, so should Hibachi stop sending a closed contract's frames, `HEALTH hibachi <symbol>
<channel> stale` and `RECONNECT` lines would repeat about every 30 s while `MARKET` says closed.
The owner's first run over a closure (an FX pair at its weekend) tells which; a feed that falls
silent is then a ticket for md_watch to expect it.

Only the session calendar is judged again for `MARKET`, at each flush. Its listed status is the
start read's, and holds there for the whole run in both directions:

- A contract the read finds closed stays closed: one listed `PAUSED`, or the exchange in
  maintenance, prints `MARKET hibachi <symbol> closed: listed Halted` for the whole run, even
  after Hibachi reopens it. An FX pair started during its weekend still reads closed after Sunday
  17:00 New York time, while its `TOUCH` and `BOOK` lines flow.
- A contract the read finds trading stays open, but for its calendar: a halt Hibachi lists later
  does not close it, and nor does a maintenance window published after the start read. A window
  the start read published is in the calendar, so `MARKET` reads closed through it (FBC-ord5).

The status poll re-reads the status while md_watch runs (FBC-1632, decision 0130): Hibachi's plan
holds it beside `/ws/market`, a `GET /market/exchange-info` every `--hibachi-status` seconds, and
md_watch prints each status it reports as `STATUS hibachi <symbol> <status>`, once each time it
changes. So a halt Hibachi lists later is seen there, a published maintenance window halts the
contract from its begin, and after each reopening the poll knows of it reports the contract
`halted` for `--hibachi-auction-halt` seconds, for the call auction Hibachi may run then, whose
status no source gives yet (FBC-vg2n). `MARKET` does not follow it. The poll's endpoint takes the
connection number after the socket's, and its end prints a `CLOSED` line of its own.

`COUNTS` prints what the market-data codec counted on the `/ws/market` connection (decision
0129): each kind as it is first counted, and all of them before each of that connection's
`RECONNECT` or `CLOSED` lines, `none` when it counted nothing. `refused_frames` beside them is
md_watch's own count of the frames the codec refused as not what it reads. The defaults are
`--hibachi-rest https://data-api.hibachi.xyz`, `--hibachi-ws wss://data-api.hibachi.xyz`,
`--hibachi-timeout 5000`, `--hibachi-depth 15`, `--hibachi-retry 2000`, `--hibachi-status 60`
and `--hibachi-auction-halt 900`; the orderbook is subscribed at the contract's quote grid unless
`--hibachi-granularity` names another, a whole number of its ticks, asked for in its shortest
spelling (`0.10` as `0.1`), the tick itself asking for the book on the tick.

**Does Hibachi honour the orderbook subscription's `granularity` and `depth`?** That is PR
#210's open point (FBC-2kmp; decision 0129, "What would show this was wrong"). No source shows
where the two fields go in a subscription, so the codec writes them beside `symbol` and `topic`
and holds every orderbook frame's own `granularity` and `depth` to them, before anything else
in the frame. The owner's first live run settles it, each outcome below told by its own
signature in the `hibachi` lines:

```text
cargo run -p fbc-examples --example md_watch -- --hibachi ETH/USDT-P --binance ETHUSDT --top 3 --seconds 60
```

- **Not honoured**: the book gaps on every frame. Each Snapshot comes back at the venue's own
  granularity or depth, so `HEALTH hibachi ETH/USDT-P orderbook gap` repeats about every
  `--hibachi-retry` (each resubscribe brings another such Snapshot), no `BOOK hibachi` line
  prints, and the `COUNTS` lines name `param_mismatches`, with `resubscribes` (and
  `updates_without_book`, the Updates passed over meanwhile) beside it. The fields then go
  somewhere else, or the topic takes none: a ticket of its own, under a record superseding
  0129's first item.
- **Not answered**: no Snapshot came at all, so nothing gaps the book until the codec's wait for
  one runs out. The first `HEALTH hibachi ETH/USDT-P orderbook gap` prints `--hibachi-retry`
  after a connection subscribes the orderbook, on no frame; the codec then resubscribes and,
  when that brings no Snapshot either within another `--hibachi-retry`, asks for a reconnect, so
  a `RECONNECT` line follows on every connection. The `COUNTS` lines name no orderbook counter but `resubscribes`
  and `reconnects` (no `param_mismatches`, `thin_sides`, `bounds_failures`, `off_granularity`,
  `empty_snapshots`, `malformed_books`, `null_sides`, `locked_books` or
  `updates_without_book`), and no `BOOK hibachi` line prints, while `ask_bid_price` touches can
  still print. Hibachi refused the orderbook subscription that carries the two fields (a
  refusal is a frame md_watch does not print) or ignored it: the topic does not take the fields
  where the codec writes them. As for "Not honoured", a ticket of its own under a record
  superseding 0129's first item. Any other orderbook counter means an orderbook frame did come:
  read the run against the other outcomes.
- **Honoured, or the venue's defaults happen to be what was asked**: `BOOK hibachi` lines print,
  and the closing `COUNTS` line names no `param_mismatches`. To tell the two apart, run once more
  with another depth and another granularity the contract lists, coarser than the one
  md_watch's first line names: `--hibachi-depth 5 --hibachi-granularity <G>`, `<G>` taken from
  the contract's `orderbookGranularities` in `GET /market/exchange-info` on `--hibachi-rest`. A
  book that prints both times, its levels on `<G>` the second time, cannot have come at the
  venue's defaults both times. A `<G>` the contract does not list may gap the book for that
  reason alone, so take it from the live list: the granularities of the repository's ETH/USDT-P
  fixture (0.01 to 10) are the API docs' and the SDK's public example values
  (`fixtures/hibachi/rest/README.md`), not a reading of the live contract.
- **Taken, but the book fails another check**: the Snapshots come back at the granularity and
  depth asked for, yet each gaps the book. `HEALTH hibachi ETH/USDT-P orderbook gap` prints on
  each Snapshot, about every `--hibachi-retry`, no `BOOK hibachi` line prints, and the `COUNTS`
  lines name `thin_sides`, `bounds_failures`, `off_granularity` or `empty_snapshots`, with
  `resubscribes` (and `updates_without_book`) beside it, but no `param_mismatches` and no
  `reconnects`. A frame is counted under any of those four only once its `granularity` and
  `depth` were found to be the ones asked for, so Hibachi took the fields, or its defaults happen
  to be what was asked: for the open point this reads as the outcome above, and the same second
  run tells the two apart (no `param_mismatches` either time). A run whose `BOOK hibachi` lines
  print between such gaps reads the same way. The counter named is evidence against one of
  0129's bounds assumptions ("What would show this was wrong"), for a ticket of its own.
  `thin_sides` may only mean the live book is shallower than the depth asked for: at the
  default `--hibachi-depth 15`, a side with fewer than 15 non-empty buckets. A run at a smaller
  `--hibachi-depth` (`3`, say) shows whether the side is just shallow: its `BOOK hibachi` lines
  then print. `malformed_books` beside these says less, since a frame whose `messageType` or
  `timestamp_ms` cannot be read is counted malformed before its fields are.

A run that fits none of these, one whose only orderbook counters are `malformed_books` or
`updates_without_book` and that prints no `BOOK hibachi` line, say, settles nothing: it is a
ticket of its own.

Record only the conclusion in the queue. The run's lines, prices, sizes, counts and timings stay
in the owner's private notes, as the 2026-10-22 capture's did (decisions 0001, 0009).

**Monaco** (FBC-e25h). `--monaco <SYMBOL>` first reads the pair from
`GET /api/v1/market/pairs` on `--monaco-rest`, every page of it, through `fbc-venue-monaco`'s
discovery, each request carrying its fixed `User-Agent`: the perpetual listed under the symbol
(the live one, where several share it), its pair id, tick and step, so nothing is decoded on a
grid of md_watch's own. A symbol the read keeps no perpetual under (none listed, or several and
none live) is refused before anything connects; one whose one perpetual is inactive is read,
and its status shows it halted. Then it subscribes the pair's `bbo`, `trades` and `depth` channels on `/ws` of
`--monaco-ws`, the codec adding the `market_stats` and `instrument` channels its trading status
comes from, and prints:

- `TOUCH monaco <symbol> bbo`: the venue's own touch, from each frame past the one it holds.
  One whose bid is at or above its ask, or that sizes one side alone, prints no line; one that
  follows a touch in force prints `HEALTH monaco <symbol> bbo gap` instead.
- `BOOK monaco <symbol> depth`: the book's touch and, with `--top`, its best levels. A lost
  frame, or one that would leave the book crossed, prints `HEALTH monaco <symbol> depth gap`;
  the codec subscribes the channel again and the next snapshot heals the book. md_watch sets
  `monaco.resubscribe_wait` to 2 s: a resubscribe no snapshot answers by then reconnects.
- `TRADE monaco <symbol>`: each live trade, the side the taker's (the one opposite the resting
  order's). A trade lost prints `HEALTH monaco <symbol> trades gap`, and the channel is
  subscribed again.
- `STATUS monaco <symbol> <status>`: the pair's trading status, once each time it changes, the
  more restrictive of `market_stats`' and `instrument`'s, either alone as soon as it is more
  restrictive than trading and trading only once both agree; halted while either cannot be read.

The codec pings every 10 s and a stream silent for 30 s is reported stale and reconnected.
The defaults are `--monaco-rest https://apimonaco.xyz`, `--monaco-ws wss://ws.apimonaco.xyz`
(Monaco's mainnet; its testnet is `https://staging.apimonaco.xyz` and
`wss://ws-staging.apimonaco.xyz`) and `--monaco-timeout 5000`, each page's wait. Nothing has run
it against Monaco yet: its test drives the wiring against the conformance stub with the
hand-built frames of `fixtures/monaco/md/`, so the owner's first run is its first against the
venue, and what it shows stays in the owner's private notes (decisions 0001, 0009).

**GRVT** (FBC-127k). `--grvt <SYMBOL>` first reads the market from
`POST /full/v1/all_instruments` on `--grvt-rest` through `fbc-venue-grvt`'s discovery, a public
request with no credential: its tick, step and listed status, so nothing is decoded on a grid of
md_watch's own. A symbol the read keeps no perpetual under (none listed, delisted, or off the order
book) is refused by name before anything connects. Then it subscribes the market's `v1.mini.d`,
`v1.trade` and `v1.book.d` streams on `/ws/full` of `--grvt-ws`, the codec adding the `v1.ticker.d`
stream its trading status comes from, and prints:

- `TOUCH grvt <symbol> mini.d`: the venue's own touch, as each frame leaves it.
- `BOOK grvt <symbol> book.d`: the book's touch and, with `--top`, its best levels. A lost frame,
  or one that would leave the book crossed, prints `HEALTH grvt <symbol> book.d gap`; the codec
  subscribes the stream again and the next snapshot heals the book. md_watch sets
  `grvt.resubscribe_wait` to 2 s: a stream whose snapshot has not come by then is asked for again
  or reconnected, as the codec decides.
- `TRADE grvt <symbol>`: each live trade on the order book, the side the taker's. The past trades
  GRVT sends first on every connection, and trades agreed off the book, are counted and never
  printed.
- `STATUS grvt <symbol> <status>`: the market's trading status each time it changes. A market
  listed but not trading is watched all the same: its listed status is printed right after the
  first line, since GRVT may send nothing else of it, and again only once its ticker states
  another.
- `COUNTS grvt <symbol> ...`: what the codec counted on this connection, as for Hibachi. `answers`
  (one for each of the four streams) and `past_trades` are expected; `refused_frames`, a gap, a
  failure or a resubscribe is worth a look.

**A market GRVT sends nothing of.** GRVT may answer for a market that is not trading and send no
snapshot. Its listed status is printed at the start; then, about every 4 s, the codec's 2 s wait
runs out twice: at the first it asks for the streams again (`HEALTH ... book.d gap`, and
`trades gap` when GRVT had announced past trades, then `COUNTS` with `resubscribes`), at the
second for a reconnect (`COUNTS` with `reconnects 1`, then `RECONNECT`). The codec reports the market halted on
each connection too, since no ticker states its status, so `STATUS ... halted` is printed as well,
but not the first time for a market listed as halted. This goes on for as long as md_watch runs, but
with at most ten connections a minute: after ten, some 43 s in, nothing is printed for about 18 s,
and then it starts again. It is the market that is silent, not md_watch that is broken. md_watch
watches one GRVT market, but a program of yours that subscribes several on one connection has them
all reconnect with it.

Once the snapshots have come, a connection silent for 60 s is reported stale and reconnected: GRVT
documents no keepalive. No proxy is used unless `--socks5` names one. The defaults are
`--grvt-rest https://market-data.grvt.io`, `--grvt-ws wss://market-data.grvt.io` (production; the
testnet is `https://market-data.testnet.grvt.io` and `wss://market-data.testnet.grvt.io`) and
`--grvt-timeout 5000`. Its test drives the wiring against the conformance stub with the hand-built
frames of `fixtures/grvt/md/`.

## mainnet_smoke

The owner's first Paradex mainnet order (owner answer "Library smoke first"). Paradex's adapter
declares its snapshot source trustworthy (decision 0094, accepted by the owner 2026-10-16), so
the resync seeds the market's position; a mainnet market is armed only after a trustworthy
resync and is never seeded by hand, so a venue declaring otherwise is refused before anything
connects. Stop sends the kill switch and cancels each order of ours still open by its venue
id, in `order.cancel_batch`, never an instrument or account cancel-all: on Paradex's 6 s
snapshot lag bound no resync the session asks views the account's open orders, so fbc-oms
builds no `order.cancel_all` (decision 0165). An order the venue has not yet acknowledged has
no venue id, so no cancel can name it: Stop asks Paradex about it first ("A place never
acknowledged", below), and one still unacknowledged at the end may rest: check Paradex and
cancel it by hand. An order of an earlier run that the registry does not hold is not reached, so
the owner checks the account by hand after a run.

**Positions follow fills** (the owner's condition in decision 0094, FBC-hpg6). `testnet_trade`
(so `mainnet_smoke`) and `testnet_quote` read `GET /positions` over REST, through the rate
limiter the session charges, after the first fill the session sees and at Stop once Stop's
cancels are answered (every run, fills or not, while the market's lease is still held: before
the market is disarmed and its leases released), and compare the market's size with the registry's
position exactly in lots, printing a `POSITION` line. A mismatch is read once more after
`--step-timeout`, both readings printed with their times, the venue's size, the registry's and
the fills applied: a re-read that agrees goes on (`GET /positions` lagged the fills); one that
still disagrees Stops the run (kill switch + cancel all, nothing placed after) and fails it with
"check the position by hand". The check logs in over REST on its own (`src/auth_rest.rs`, the
acceptance program's reader), so the run makes one more `POST /auth` and reads its credentials
from the environment twice.

**A place never acknowledged** (FBC-gkdz, decisions 0005, 0081). When nothing answers the place,
`testnet_trade` (so `mainnet_smoke`) goes to Stop, and Stop asks Paradex about the order once, by
its client id (`GET /orders-history`), before the session closes, through fbc-oms's Unknown
ladder. It waits for the answer, a late acknowledgement or an order event at most
`--step-timeout`, and `NOTE` lines say what it asked and what came back:

- shown resting: the order has a venue id, and Stop cancels it and waits for its end;
- shown ended: the line says how, and nothing is sent;
- not listed, or the query not sent, refused, failed or not answered in time: the order stays in
  doubt. It may rest, since the session's stop closes its connection with a close frame, which a
  venue may read as a graceful close that cancels nothing (decisions 0160, 0169). A `NOTE` names
  it as possibly live, with its side, size, price and client id: check Paradex and cancel it by
  hand.

One that comes to be shown resting after that wait, while Stop compares the positions, is
cancelled then, before the session closes.

The run ends `DONE failed` whatever the answer, and never places the order again. An order of ours
that had ended here and that a reconnect's resync shows resting (decision 0080) cannot be
cancelled by the run either: it is asked about the same way, and named the same way unless the
answer shows it ended.

**The drain after Stop** (FBC-s3p2, decision 0169 item 9). Once Stop is done, `testnet_trade`
(so `mainnet_smoke`) asks its session to drain then stop within a 1 s bound and waits at most
5 s for it: the session hands on every frame and HTTP answer it had already received, then
closes, and a `DRAIN` line says how many. The checks `DONE` reports run after it, so a fill, a
position or an order event that came in just before Stop counts. A drain the bound cut, or a
session that did not end within the wait, is a `NOTE` and fails the run. The other samples still
stop their sessions at once.

Prerequisites:

- A SEPARATE Paradex mainnet account from the one the Java quoter trades (one quoter per
  account), funded small, with no open orders and no position on any market.
- Its Paradex (Starknet) address and its main L2 (Stark) key, in the mainnet-only variables. The
  testnet samples' variables must be unset: either one refuses the run.

```text
unset PARADEX_ACCOUNT_ADDRESS PARADEX_PRIVATE_KEY
export PARADEX_MAINNET_ACCOUNT_ADDRESS=...   # the separate mainnet account
export PARADEX_MAINNET_PRIVATE_KEY=...       # its main L2 key
cargo run -p fbc-examples --example mainnet_smoke -- --mainnet --sole-trader --namespace <N> \
    --market BTC-USD-PERP --tick <price_tick_size> --step <order_size_increment> \
    --min-notional <min_notional> --resting-cap-usd <USD> --inventory-cap-usd <USD> \
    --order-usd <USD> --side buy --away-bps 300
```

Read the market's `price_tick_size`, `order_size_increment` and `min_notional` from
`GET https://api.prod.paradex.trade/v1/markets`. The program checks that `GET /system/config`
names `PRIVATE_SN_PARACLEAR_MAINNET`, reads the mark price from `GET /markets/summary`, and refuses
an order whose size at the mark is below the minimum notional (Paradex judges it there). The caps
are yours: `--resting-cap-usd` and `--inventory-cap-usd` are required, with no defaults and no
ceiling (owner 2026-10-19, FBC-thks, decision 0113), and each must be positive; the run prints
both (the `CAPS` line) before anything connects. The resting cap is judged at the order's own
price (the notional a fill costs), not at the mark. `--help` lists every flag and output line.

**A cancel not ours** (FBC-aoh5). Paradex does not say who sent a user cancel. When the order
ends cancelled by one that the program did not send (another program on the account, such as a
Java quoter's orphan reconcile, or you in the Paradex UI), it prints a `WARN` line saying so:
one quoter per account. The round trip did not happen, so the run fails (no repeat is possible
with one order).

## testnet_quote --mainnet

The fixed-offset loop on Paradex MAINNET, real money (FBC-tyft; owner answer "Yes, small and
supervised"): a short session the owner runs and watches, on the same SEPARATE small mainnet
account as `mainnet_smoke` (its variables, its lease directory `$HOME/.fueledbychai/mainnet_smoke`).
A plumbing test of requoting, reconnects and Stop on prod before any model; it prices nothing
from a model.

Refused before anything connects unless both `--mainnet` and `--sole-trader` are given, the URLs
are exactly mainnet's, `PARADEX_CHAIN_ID` (when set) is mainnet's, both caps are given and positive
(`--resting-cap-usd` and `--inventory-cap-usd` are yours: required, no defaults, no ceiling,
owner 2026-10-19, FBC-thks, decision 0113; the `SUPERVISED` line prints them before anything
connects), both `--bid-bps` and `--ask-bps` are at least 20, `--duration` is at most 3600 s
(one hour; `MAINNET_DURATION_MAX` in `examples/testnet_quote/args.rs`), `--interval-ms` is at most 20000 (two thirds of the 30 s
window for a cancel not ours, `mainnet_interval_max`: a conservative bound kept beside the
requote rule below, which Stops a co-tenant cancelling every requote however long a cycle
takes), and the venue
declares its snapshot trustworthy. Then, before
the order socket connects, `GET /system/config` must name `PRIVATE_SN_PARACLEAR_MAINNET` and
`GET /positions` must show no position on any other market. The resync must seed the market (never
by hand on mainnet). Every cycle reads the touch and the mark price together, both charged to the
session's rate limiter, and leaves out (and prints) a side whose size at the mark is below the
minimum notional. Every change is a cancel, acknowledged and ended, before the next place: no
amend frame is ever sent.

It Stops (kill switch + each order of ours still open cancelled by venue id, nothing placed
after; never an instrument cancel-all on Paradex's 6 s snapshot lag bound, decision 0165) on
Ctrl-C, at `--duration` or `--cycles`, on a resync mismatch, an order of ours gone Unknown, a
refused login, a permanent refusal of a place or a cancel (or an asynchronous
`ORDER_SIZE_BELOW_MIN`, a sizing error), a position on another market, a `GET /positions`
mismatch the re-read confirms, and a repeated cancel not ours (below). A request refused for its
rate waits the venue's retry time (2 s when Paradex states none). `DONE ok` only when the loop
ended as asked and Stop did all it must.

**Cancels not ours** (FBC-aoh5; owner answer "Warn once, Stop on repeat", 2026-10-18). The
owner's first supervised session found a Java chaiwala instance on the same account cancelling
every order on its ticker it did not place, every 3 s, while the loop just requoted: Paradex does
not say who sent a user cancel, and the Java instance was flat with no orders at the start, so
neither the resync nor `--sole-trader` could see it. The loop now counts a cancel not ours when
an order of ours ends cancelled by a user while no cancel of ours covering it was sent (no
replace's or side's cancel, no cancel-all, no start, reconnect or Stop sweep, in flight or
answered). Those of one action of the other program's (one reconcile, one cancel-all in the UI)
are one event: two are one when Paradex stamped the second within 1 s of the event's first and
its order was placed before the event was seen; a cancel seconds later, of any order however old,
or of a quote placed after the event, is another (so both quotes cancelled by hand one at a
time, seconds apart, are two: on mainnet that Stops the run). The first prints a `WARN` line (another program on the
account, or the Paradex UI; one quoter per account) and the loop requotes. A second on a later
cycle within 30 s of the first Stops the run and fails it ("another program cancelled our
orders: one quoter per account"), which catches a 3 s reconcile within about 6 s; so does one
that cancels the loop's requote (the first order placed on a side after the event before; a
place refused, not sent or that would cross never rested, so the next place on its side is the
requote: RB-aoh5-10), or a replace of it the loop made, within 30 s of that requote's place, however long the cycle that placed it took (its reads, settle and
rate-limit waits do not count: Codex r4309154208 on PR #159); after 30 s with no second the
window starts again. A cancel of ours that Paradex refuses (for its rate, say) stops covering its
order at the refusal, so another program's cancel of it while ours waits is counted (Codex
r4309154204); when the order's cancel event comes before the refusal, it is counted at the
refusal (Codex r4310042612). Once one was seen, the reconnect sweeps and Stop cancel
our orders explicitly and never send an instrument cancel-all, which would cancel the other
program's orders too; on Paradex they already do so from the start, since no resync the session
asks views the account's open orders on its 6 s snapshot lag bound (decision 0165). Without
`--mainnet` each only warns. `SUMMARY` ends with `cancels not ours N`, the orders of ours they
ended.

```text
unset PARADEX_ACCOUNT_ADDRESS PARADEX_PRIVATE_KEY
export PARADEX_MAINNET_ACCOUNT_ADDRESS=...   # the separate mainnet account
export PARADEX_MAINNET_PRIVATE_KEY=...       # its main L2 key
cargo run -p fbc-examples --example testnet_quote -- --mainnet --sole-trader --namespace <N> \
    --market <MARKET> --tick <price_tick_size> --step <order_size_increment> \
    --min-notional <min_notional> --resting-cap-usd <USD> --inventory-cap-usd <USD> \
    --order-usd <USD> --bid-bps <N> --ask-bps <N> --duration <SECONDS>
```

Read the market's `price_tick_size`, `order_size_increment` and `min_notional` from
`GET https://api.prod.paradex.trade/v1/markets`; the caps, the size, the offsets and the duration
are yours, within the limits above (the caps have none but being positive). `--help` lists every
flag and output line.

## qfex_preprod_probe

Stage one of decision 0132 item 7's QFEX probe (FBC-l931): an owner-assisted run on QFEX's
PRE-PRODUCTION environment, with the credentials QFEX supplied for it, as a declared testnet run
(decision 0067), or, with `--production`, on QFEX PRODUCTION with your production keys and no
such declaration (decision 0143; below). It arms
cancel-on-disconnect once per account and records what answers the arm. It places nothing, and
it sends no command but each session's arm, its resync's reads and its own reads. With
`--production --place-stages` it runs FBC-9sk2's place stages on production instead (decision
0148; [below](#the-place-stages-on-qfex-production---place-stages)). With `--hold-secs` it
first holds one trade connection that never arms, to record how QFEX keeps it alive (the
liveness hold, decision 0146; below), and a run may hold without arming. With `--production
--trades-by-order <N>`, a run of its own, it makes the read-only capture of the codec's per-order
trades read (decision 0164 item 11; [below](#trades-by-order-on-qfex-production---trades-by-order)).

Before anything connects, it refuses:

- any origin but the environment's own, or, for a test stub, all three loopback addresses, and
  any mix of the two (the guard of the adapter's probe mode: decision 0132 item 6, decision 0143
  item 2). Without `--production` that is QFEX's pre-production origins (the defaults:
  `wss://trade.qfex.io`, `https://api.qfex.io`, `wss://mds.qfex.io`), and any `qfex.com` host is
  refused. With it, QFEX's production origins (the defaults then: `wss://trade.qfex.com`,
  `https://api.qfex.com`, `wss://mds.qfex.com`), and any `qfex.io` host is refused;
- an account decision 0122 item 1 refuses, and a `QFEX_SUBACCOUNT_ID` that selects the primary
  account (decision 0144): when set, it must be a lowercase subaccount UUID, as QFEX writes one,
  whether or not a session arms on it;
- a missing or empty credential, and a subaccount credential with one half set;
- `--socks5` with loopback origins: the proxy would reach its own host's loopback;
- with `--arm`, a missing, zero or malformed `--registry-span`, `--ledger-max-age` or
  `--ledger-max-entries` (each required with it, with no default; below), a ledger age not longer
  than the span bound, a span bound not longer than `--connect-wait-ms`, QFEX's 60 s
  authentication deadline and the longer of `--rpc-timeout-ms` and the resync's 30 s deadline
  together, and a ledger count not above the fill ceiling; without `--arm`, any of the three;
- a run with neither `--arm` nor `--hold-secs`, a `--hold-secs` outside 1 to 86400, and a
  `--hold-account` without `--hold-secs`;
- a `--trades-by-order` outside 1 to 100 or given twice, one without `--production`, and one beside
  `--arm`, `--place-stages` or `--hold-secs`;
- an `--evidence-dir` that is not empty.

A refusal names the setting or the variable, never its value. Then:

1. It reads the accounts its configuration names, and no others (decision 0144): the primary
   account, and the subaccount `QFEX_SUBACCOUNT_ID` names when it is set. It sends no
   `GET /user/subaccounts`, which QFEX refused with HTTP 403 to the primary account's
   single-account key in FBC-291a's first production run; its docs suggest only an All-accounts
   key may list (decision 0144). It never reads, arms or places on a subaccount the configuration
   does not name: a run may proceed while the user has any number of them, on the owner's steps
   under "Before and after every run" below, which hold for every run, whether or not one exists
   (decision 0159 items 1 to 5). The probe can check none of them, and its report states them as
   conditions of the run. `--arm subaccount` arms the subaccount `QFEX_SUBACCOUNT_ID` names.
2. Before each session, for each of those accounts, it reads `GET /user/positions` (a
   subaccount selected by `x-qfex-requested-account-id`) and one `get_user_orders` page, on a
   trade socket of that account's own that sends only its authentication and that read, and
   never arms. The subaccount is read with its own credential when that is set, and with the
   primary credential otherwise. A session starts only when every account can be read and holds
   no open order, no TWAP and only flat positions; otherwise the run stops there and writes its
   report. Decision 0132 item 7 asks only an empty page and flat positions. The run also refuses
   an account whose REST positions count any `open_orders` while its page lists none: an order
   the page does not list (no page says whether stop orders are) could be cancelled by the arm,
   and its report would confound the capture. Every read, write and close on a read socket waits
   at most `--read-wait-ms`.
3. It runs one session per `--arm`, in the order given, one after the other, so no two of its arms
   are ever in flight at once, and no other connection of the user arms meanwhile, since none
   connects (decision 0159 item 2). Each is fbc-runtime's `ExecSession`, unchanged, with the
   `AccountWideCodAuthority` for the account it arms on (decision 0121). The session sends the
   arm itself once QFEX has authenticated the stream and confirmed its three subscriptions.
   With the arm it asks for its resync, whose reads the adapter's probe codec sends (decision
   0132 item 5): one signed `GET /user/positions` of the session's account, on the REST origin,
   and `get_user_orders` pages on the session's own socket until a short page. It sends no
   `get_user_trades`, since the session places nothing and so has no start time. The program
   stops the session once the arm has its outcome (its answer, or `Unknown` at
   `--rpc-timeout-ms`) and the resync has ended, in either order, so the journal holds each read
   with its answer; or at the connection's end (the codec ends the epoch on a read that fails or
   outlasts the resync's 30 s deadline), at `--session-wait`, or at its registry's span bound
   (`--registry-span`), whichever comes first, always through the session's stop control.
   `--session-wait` and `--registry-span` must each be longer than `--connect-wait-ms`, QFEX's
   60 s authentication deadline and the longer of `--rpc-timeout-ms` and the resync's 30 s
   deadline together, so neither stops a session with its arm or its resync in flight.
   Its reconnect pacing allows one attempt a day, so no second attempt starts meanwhile.
   The codec answers the arm from its own echo (FBC-jxau, decision 0132 item 1): an ack
   accepts it at Final, as FBC-291a's capture of QFEX production shows, and an err rejects it
   unless its code is `RateLimited`, which answers nothing; an arm nothing answers, a
   `RateLimited` one included, ends `Unknown` at its deadline.
   Under `--production` an accepted arm opens decision 0058's gate, and the codec still refuses
   every place unsent (decision 0145).

Every request takes its origin from the guarded configuration, through the adapter's
`account_reads`, and is charged first to the one rate limiter the sessions share for the
provider user (decision 0123). A read the limiter has no room for is not sent.

**Provider rate refusals** (decision 0135 item 2, FBC-m9rj). The probe provokes no rate limit
(0135 item 1), but it reports every one it can count. For each read socket and each session, the
report and the evidence state how much the shared limiter's `counts().rejected` rose while it
ran, how many of its frames were an `err` whose `error_code` is `RateLimited`, how many an
`order_response` whose `status` is `RATE_LIMITED`, and how many were unread: kept whole by
decision 0134 item 2 (an echo of authentication, a JSON escape, a repeated member) or not JSON,
so that no code can be read from what the journal keeps. A session's frames are those its
journal kept. A read socket's, which are not journaled, are the two it reads (the
authentication reply and the page), each read as a journal would keep it, and each unread one
read once more in memory as it arrived, never written, for a refusal kept whole: the case
0135's "What would show this was wrong" names, since such a frame holds no budget (0134 item
6). A session's frames reach only its codec, so a refusal kept whole in one is not seen; its
unread count says how many such frames it had. A `RateLimited` err answering a read socket's
authentication or its page holds the shared budget, as a session's runtime does for its codec's
(decision 0126), and stops the run as any refused read does. What one met is at least the larger
of the limiter's count and the refusals its frames show: a lower bound, since each can miss one
the other sees. The REST reads' answers are not read for refusals: a 429 or 418 stops the run,
its status named where it stopped. A refusal does not fail a run by itself; a count above zero
is named in the report as provider rate-limit evidence to record under FBC-s5ox, which records a
session's refusal from its journal; a refusal met on a read socket has only its count. The report
says that the run's session journals are every journal of the user's sessions only by decision 0159
item 2, and that the read sockets and the hold are journaled nowhere, so where either charged
traffic in that window the verdict decision 0135 item 2 asks for is "not determinable" (decision
0159 item 8).

**The resync's full pages** (decision 0132 item 5, FBC-4h1p). The codec counts every full
`get_user_orders` page its resync reads, one listing as many orders and TWAPs together as the
page size (`--page-size`), and the probe records each one with its page size and offset. The
codec's own record of them cannot be reached from outside an unchanged `ExecSession`, so the
probe reads them from the session's journal, as it reads its frames: each `get_user_orders`
request the session wrote, with its `limit` and `offset`, paired with the first page that
answered it on that connection before its epoch closed, its orders and TWAPs counted from the
bytes the journal kept. A frame the journal holds after the close, one waiting as the probe
stopped the session, reached no codec and answers no request.
A frame is read as a page only where the codec reads one on the probe's sessions, whose spec
table is empty: a text frame (the codec refuses a binary one as no JSON object), no member
repeated, the page's shape, and each order row naming an `order_id` and, unless it is a stop
order, a non-empty `symbol`. A frame the codec refuses ends the session with a decode error, and
its ask is counted asked and not answered. For each session the report and the evidence state
how many pages it asked for, how many a page answered, and each full page by its page size and
offset; a session whose pages were all short records none. Nothing of a page's rows is recorded:
no id, no amount. A partial capture may miss a page.

**The fill ledger's bounds** (decision 0132 item 5, FBC-5hif). Each session runs on a registry
of its own (each arms its own account, and a registry is for one account), built as decision
0132 item 7 says on pre-production and with no testnet declaration on production (decision
0143), with one fill ledger kept across every session the registry serves. A ledger
forgets a fill older than its age bound or beyond its count bound, and a fill heard live that
it forgot is refused `Untimed` when a resync reads it again, which stops the probe (0132
item 7). So the three bounds are yours, with no defaults:

- `--registry-span <S>`: the longest from a registry's first session's start to its last
  session's end, 1 to 86400 seconds. A session that reaches it is stopped; stage one places
  nothing, so its stop control alone ends it, a moment after the bound (the report shows by how
  much).
- `--ledger-max-age <S>`: how long the ledger keeps a fill, 1 to 604800 seconds. It must be
  longer than `--registry-span`, so nothing a registry's sessions applied ages out before the
  last of them ends.
- `--ledger-max-entries <N>`: the most fills it keeps, 1 to 1000000. It must be above the fill
  ceiling: every order a registry's sessions may place, each at its largest size in size steps,
  since every fill moves at least one step. Stage one places nothing, so its ceiling is zero and
  any count is above it; FBC-9sk2's place stages add their orders to it.

The report and the evidence state each registry's bounds and, at each of its sessions' ends,
how long after the registry's first session's start it ended, by how much past the span bound,
and its ledger's horizon and replay counts. The bounds held when every horizon is still full
and every session ended within the age bound of its registry's first session's start: the
ledger forgot no fill, and none it applied could have aged out. A run where one did not is
incomplete.

Prerequisites, which the run cannot check (decision 0132 item 2, asserted by the
`AccountWideCodAuthority` it gives): nothing else is connected to or trades on any account of the
user. No QFEX web session, no other program, no other API client. And every account of the user, a
subaccount the configuration does not name included, is as "Before and after every run" below sets
out (decision 0159). The accounts read must also be flat with no open order; the run checks that.

**Before and after every run** (decision 0159). These steps hold for every run, stage one, a hold or
the place stages, whether or not the user has a subaccount the configuration does not name; with
none, the steps that name such a subaccount cover nothing. The probe can check none of them, and its
report and evidence state them as conditions of the run. Here "QFEX's app" is QFEX's site for the
run's environment or its app on a device, and a stop order includes take-profit and stop-loss
orders. Once any earlier run's window has closed, in this order:

1. **Stopped.** Any deposit, withdrawal or transfer pending into or out of a subaccount the
   configuration does not name is let settle. Then the owner stops every client that may connect to
   any account of the user, named or not, a read-only one included, and anything that would start
   one again, and signs out of any app session left open on another device, or quits the app there,
   since every account of the user shares one login. The window opens here.
2. **Cleared.** In QFEX's app the owner cancels every open order, TWAP and stop order on every
   account of the user, named or not, and only once none rests on any account closes every position
   on every account, each close seen ended (filled, or cancelled if it rested) before the next is
   made. Any collateral may stay. Revoking each key that reaches a subaccount the configuration does
   not name is recommended here, and required only as step 3 says.
3. **Checked.** The owner checks in QFEX's app that every account of the user shows no position and
   no open order, TWAP or stop order on any market, and that nothing is pending into or out of a
   subaccount the configuration does not name. Anything shown, but a position the app will not
   close, sends the owner back to step 1; for anything but a pending movement, a client may still be
   connected, so every key that reaches its account is revoked before step 2 again, the probe's
   included, and a new key made in its place. A position the app will not close keeps every run from
   starting until it is gone. After the last check the owner signs out of that session, or quits the
   app, and notes when it closed: the check's time.
4. **The wait.** The run starts at least 60 s (decision 0128's declared window) after the check's
   time; a longer wait lowers more the chance of a refusal the probe did not cause.

From step 1 until the look below, each subaccount the configuration does not name stays idle, and
from the check on also empty: it holds no position and no open order, TWAP or stop order; no program
or API client connects to it, a read-only one included; no app session acts on it but step 2's; and
nothing moves into or out of it, no transfer, deposit or withdrawal. No client but the probe
connects to any account of the user, and app sessions are opened only for these steps. In a
place-stage run `--sole-trader` declares steps 1 to 4 and this paragraph (decision 0159 item 6). An
invocation the probe refuses before anything connects is no run: the window stays open, and the run
may start again in it.

After the run, once its process has exited, which closes each connection whose path still reaches
QFEX:

- **The proxy.** A connection whose path was lost may stay open, and armed, at QFEX, which no run
  has measured, and no report tells a lost path from a server's close. So a run that arms (stage one
  with `--arm`, or the place stages) goes through a SOCKS5 proxy (`--socks5`, which the commands
  below give) whose connections to QFEX leave from a host the owner controls, other than the
  probe's. After the run, once that host can reach QFEX, the owner stops the proxy there (for an SSH
  tunnel, whose SOCKS port is on the probe's host, the tunnel's session on the far host, not only
  its client) and starts it again, before the hand actions, so that no connection of the user is
  armed for them. After a run that armed with no such proxy, no hand action follows, and the window
  stays open, every subaccount the configuration does not name empty and idle, until a decision
  record decides.
- **The hand actions.** In app sessions acting on named accounts alone, each signed out of as step
  3's is, the owner cancels every open order, TWAP or stop order a named account shows, whatever the
  report calls it, then closes their positions as step 2 does. No position is closed until every
  order the report asks to be cancelled, or counts resting, is seen ended in the app: in none of its
  lists of open orders, TWAPs and stop orders, and ended in its account's order history where that
  shows it. Where such an order was on the position's account and market, or the run wrote no
  report, the position is closed only once the probe's read below, made after the cancels, shows no
  open order on that account: the position keeps the read's hold from opening (decision 0146 item
  3), but the read before the hold records each named account it reads, in turn, until one is not
  clean, so such positions on two accounts are closed one account at a time. A position kept, or one
  the app will not close, keeps the window open until it is gone or a decision record decides;
  meanwhile app sessions only view that position or close it, and no stop order guards it.
- **The probe's read.** After every place-stage run, any run that wrote no report and any whose hand
  actions cancelled or closed anything: once the hand actions' cancels are seen ended, and at least
  60 s after the last app session since the run closed, one run that only holds (`--hold-secs 5`,
  with neither `--arm` nor `--place-stages`) on the configuration of the run it follows, so that it
  reads the same named accounts. The window's Stopped (step 1) holds for it, the hand actions stand
  for its Cleared and Checked (steps 2 and 3), and it is no run for the hand actions or the
  falsifiers (what decision 0159 names as showing it wrong, below): what it shows is judged as the
  run before it left it. Unless both its reads, before and after the hold, show every named account
  flat with no open order, the owner goes back to the hand actions, then makes this read again; a
  hold that fails otherwise after clean reads does not matter here. While the app shows nothing more
  to cancel or close and a read still shows an order or a position, the window stays open until a
  read is clean or a decision record decides. The read measures no liveness, and its report is not
  committed.
- **The look.** Once every named account shows empty and the probe's read, where made, is clean,
  before any client stopped for the window starts again and before the next run's step 1, the owner
  looks in QFEX's app at the history of each subaccount the configuration does not name since the
  check's time. It must show no order, TWAP or stop order placed, triggered or cancelled, no trade,
  no position, and no transfer, deposit or withdrawal. A credit or debit QFEX itself makes, such as
  a fee or a rebate, is none of these. What the owner notes stays in the owner's own notes. The
  window then closes.

If the hand actions, the look or anything else finds what decision 0159 names as showing it wrong,
no further run of the probe is made until a decision record decides, but the probe's read is still
made so that the look and the window's close follow. Of what was found, a ticket, epic, report,
fixture or commit says only that a falsifier of decision 0159 was seen, and no capture, report or
evidence of that run is committed until that record decides what of it may be.

**The keys** (decision 0144). One key per account, each scoped to that account alone ("A
specific account" on QFEX's [API keys page](https://docs.qfex.com/api-reference/api-keys)), so
each can be revoked alone:

- the primary account's as `QFEX_PUBLIC_KEY` and `QFEX_SECRET_KEY`, and the subaccount's as
  `QFEX_SUBACCOUNT_PUBLIC_KEY` and `QFEX_SUBACCOUNT_SECRET_KEY`;
- each with Execute orders, View orders, View positions and View balance. `GET /user/positions`
  answers with the account's `balance` object, so a key without View balance is untested;
- never Deposit and withdraw, and no All-accounts key: the run lists no subaccounts, so it needs
  no key that reaches every account.

A subaccount with no pair of its own is read with the primary account's key. A key scoped to the
primary account is not expected to reach it: QFEX then refuses the read, and the run stops before
any session.

**On production** (`--production`, decision 0143, FBC-3prm). The owner chose on 2026-11-10 to
run stage one on QFEX production, keeping a minimal balance on the accounts it reads and arms:
QFEX supplies pre-production credentials, and a production key is refused there (HTTP 401 at
the first request of FBC-291a's first run, on pre-production).

- `--production` sets the adapter's `production_probe` mode, and `--trade-url`, `--rest-url` and
  `--mds-url` default to QFEX's production origins. A pre-production origin is then refused, and
  a production origin without `--production` is refused too, before anything connects.
- Every check above runs unchanged: the reads of the accounts the configuration names before
  every session, one session at a time, one arm each, the stop with no second attempt.
- Each registry is built with no testnet declaration (decision 0067: a consumer trading a live
  venue never makes it). Stage one seeds and arms no market, so it needs none. With none, and
  QFEX's resync seeding nothing (decision 0132 item 5), no market of the probe's can arm, so it
  can place nothing. Beneath that, the adapter's codec under `production_probe` refuses every
  place, batch place and amend unsent (decision 0145).
- `report.md`, `evidence.json` (`environment`, `exec_mode`, and each registry's `testnet_run`)
  and the fixtures' README name the environment. The fixtures are scrubbed exactly as a
  pre-production run's (decision 0009): read every file before committing it, as below.
- The keys: the same variables as on pre-production, set to production keys, one per account
  as **The keys** above says.
- If an order of ours is ever left resting, decision 0132 item 7's hand cancel is on QFEX's
  production site, outside any session and while nothing of the user is armed. Stage one places
  nothing, so it should never be needed.

```text
export QFEX_PUBLIC_KEY=...             # the primary account's key, for the environment run on
export QFEX_SECRET_KEY=...
export QFEX_SUBACCOUNT_ID=...          # the subaccount to read and arm on, lowercase
export QFEX_SUBACCOUNT_PUBLIC_KEY=...  # the key scoped to that subaccount
export QFEX_SUBACCOUNT_SECRET_KEY=...  # (both or neither; neither reads it with the primary's)
# pre-production:
cargo run -p fbc-examples --example qfex_preprod_probe -- \
    --evidence-dir "$HOME/fbc-qfex-probe/$(date -u +%Y%m%dT%H%M%SZ)" \
    --arm primary --arm subaccount --socks5 <HOST:PORT> \
    --registry-span <SECONDS> --ledger-max-age <SECONDS> --ledger-max-entries <N>
# production (decision 0143), with production keys:
cargo run -p fbc-examples --example qfex_preprod_probe -- --production \
    --evidence-dir "$HOME/fbc-qfex-probe/$(date -u +%Y%m%dT%H%M%SZ)" \
    --arm primary --arm subaccount --socks5 <HOST:PORT> \
    --registry-span <SECONDS> --ledger-max-age <SECONDS> --ledger-max-entries <N>
```

`--help` lists every flag. The evidence directory holds:

- `report.md`: the accounts as each check read them (counts only, never an id or an amount),
  how many the configuration named, and that they came from it and not from QFEX,
  and for each session whether the stream authenticated, whether the arm was written, its
  outcome, every frame QFEX sent placed against the arm (before it, in its window, after it),
  and what that shows under decision 0132 item 1. An ack echoing the arm is the shape 0132 reads
  as its Final acceptance, which the codec reports (FBC-jxau). Frames in the window that echo
  nothing of the arm are listed by kind (the resync's `{all_orders_response}` page among them),
  and an echo of the arm after the window is named late; neither, nor an empty window, is read
  as the arm's answer: a new record decides what answers the arm.
  It also names every member whose string value a fixture keeps, gives each registry's
  fill-ledger bounds, its horizon and replay counts at each session's end, and whether the
  bounds held, states the provider rate refusals each read socket and session met, at least,
  and, for each session, its resync's full `get_user_orders` pages by page size and offset
  (none when every page was short).
- `evidence.json`: the same, machine-readable.
- `journal/`: the sessions' journal. Credentials and account ids appear in it only as keyed
  hashes under a key the run draws and never writes. Keep it local.
- `fixtures/`: every frame QFEX sent on a session's socket, read back from the journal with
  its spans blanked, and a README. A frame that is not a top-level `ack` or `err` envelope
  echoing a request has its numbers zeroed, so no amount of the account is published. Each file
  passed the privacy check's patterns before it was written, and the run then ran
  `scripts/privacy-check.sh` over the directory, removing it when the check fails. Those
  patterns know credential and address shapes only, and string values are kept as QFEX sent
  them (but the codec's spans). So before committing, read every file for an identifying string
  (an email, a user name, a wallet address in another form, a name), starting from the members
  `report.md` names as keeping a string value; remove or blank any you find. Then commit the
  directory as `fixtures/qfex/exec-recorded/arm/`, or a production run's as
  `fixtures/qfex/exec-recorded/arm-production/` (decision 0143 item 4, so a capture from each
  environment can be compared), with `report.md`, in the PR that records the capture, and run
  the check again after copying.

If QFEX does not confirm a subscription in the shape the adapter reads, the stream is never
reported authenticated and no arm is sent. The report then says so, and the fixtures hold the
confirmations as QFEX sent them (FBC-bsou's note on FBC-l931).

The journal's sink never blocks, so a record it has no room for is dropped (decision 0006). A
session's capture is whole only when no loss the run found could hold its records: no gap a
`Degraded` marker shows, no drop the markers leave unaccounted, no record a stopped writer left
unwritten, and no end of the journal left unread. The report marks partial every session that
could have lost a record, and says why. A partial session's report concludes
nothing of what answered its arm and places none of its frames against the arm, and its fixture
files are named `<account>-<n>-partial.json`.

**The liveness hold** (decision 0146, FBC-39ks). It measures how QFEX's trade WebSocket stays
alive, whether QFEX closes an idle one, and how long one may live, on one connection that never
arms. This matters because an armed connection that drops cancels every open order of the
account. QFEX's
[authenticate page](https://docs.qfex.com/websocket/channels/trade/authenticate) says only that
the server pings an authenticated connection from time to time. On production the owner's
hour-long hold saw a ping about every 10 s after authentication and no server close
(`fixtures/qfex/exec-recorded/hold-production/README.md`, FBC-sbbl). A longer lifetime,
pre-production and an armed connection remain unmeasured.

With `--hold-secs <S>` (whole seconds, 1 to 86400, no default), the run holds one trade
connection before any session, while no other connection of the probe is open:

1. It reads every account the configuration names, as before a session (decision 0144), and
   holds only when each shows no open order and flat positions.
2. It opens one trade connection on the account `--hold-account` names: `primary` unless it
   says `subaccount` (the one `QFEX_SUBACCOUNT_ID` names). Its origin, authentication and rate
   charges are the read sockets': the adapter's `account_reads` and the shared limiter.
3. It sends its authentication and, once QFEX answers it with success, the three subscriptions a
   session sends (`order_responses`, `fills`, `positions`), and reads their confirmations, all
   within QFEX's 60 s authentication deadline. Then it sends nothing but the pongs and the close
   reply the WebSocket layer writes to each server ping and server close, each recorded on the
   shared limiter as a session records one (decision 0030). It never arms, places, cancels or
   reads, and sends no ping of its own.
4. It ends at `--hold-secs` from the connection's opening or at the owner's Ctrl-C, each with a
   close (charged as a control frame, as a session's is: when the limiter has no room, none is
   sent and the connection is dropped) and the server's echo read for at most `--read-wait-ms`;
   at a server close; at the connection's end; or at a refusal (the authentication refused, a
   confirmation missing at the deadline, an err such as `RateLimited`, which holds the shared
   budget as on a read socket; an err a journal would keep whole is read in memory as it
   arrived, for its code alone, and holds none), with a close as at its duration; whichever
   comes first. An err read while it closes, whatever ended it, is a refusal too, unless one
   already refused it. Nothing reconnects.
5. Once its connection is over, whatever ended it, it reads every named account again, as in
   step 1, each whatever another showed; the report gives both reads (the accounts table's
   `before the hold` and `after the hold` rows). A hold whose connection never opened held
   nothing and is not read after.

A hold that did not authenticate and confirm its three subscriptions, an order or fill frame on
it, an account read after it that shows an open order or a position, and Ctrl-C in a run that
also arms each stop the run, so no session starts. Ctrl-C from the hold's connection's opening
until its close and the read of the echo are over is the hold's: before the hold ended, it ends
the hold; while the hold closes, it is recorded as the owner's interrupt as it closed; either
way the reads and the report follow. At any other time Ctrl-C ends the program at once, writing
no report, as it always has.

It records each ping, pong and close it receives with its time since the connection opened, a
payload or a close reason by its length only and a close code in full (decision 0041). It counts
its data frames by kind (each kind's name read in memory from what a journal would keep of the
frame: `auth`, `subscribed`, `position_response`, `order_response`, `fill_response`, an err or
an ack, never a value), reads each for a provider rate refusal, and never keeps, prints or
writes one; an `order_response`, `stop_order_response` or `fill_response` on it is reported as
an order or fill frame. Its frames are not journaled. Its section of `report.md`, and `hold` in
`evidence.json`, state the account, the duration and the environment; that it never armed or
placed; each frame it wrote, as it recorded writing it (its authentication and three
subscriptions when nothing refused it); whether any ping came before authentication; the
intervals between the pings after it; each server close with its code and its time since the
connection opened, or that none came within the hold; how it ended; its own close, a close read
after it began one counted as the echo of it and flagged when its code is not an echo's (none,
or 1000); the replies the WebSocket layer wrote for it; its data frames by kind and any order or
fill frame; what the reads after it showed; and that a lifetime longer than the hold was not
measured. It states as conditions of the run, which the probe cannot check (decision 0146 item 3, as
decision 0159 item 8 reads it), the owner's steps of decision 0159 items 2 to 5, as "Before and
after every run" above sets them out, and, in place of decision 0146 item 3's assertion, that
nothing but the probe connects to or trades on any account of the user from the first read to the
last. Its provider rate refusals are reported under "the hold", beside the read sockets before it,
and those of the reads after it under "after the hold".

On production the owner runs it with no `--arm` (FBC-291a already captured the arm there), as an
owner-assisted run, under its two conditions (decision 0146 item 3, as decision 0159 item 8 reads
it): the owner's steps of "Before and after every run" above, and, in place of decision 0146 item
3's assertion, nothing but the probe connecting to or trading on any account of the user from the
first read to the last. Choose a `--hold-secs` long enough to show at least three server pings:

```text
export QFEX_PUBLIC_KEY=...             # the primary account's production key
export QFEX_SECRET_KEY=...
export QFEX_SUBACCOUNT_ID=...          # when set, read before and after the hold too
export QFEX_SUBACCOUNT_PUBLIC_KEY=...
export QFEX_SUBACCOUNT_SECRET_KEY=...
cargo run -p fbc-examples --example qfex_preprod_probe -- --production \
    --evidence-dir "$HOME/fbc-qfex-probe/$(date -u +%Y%m%dT%H%M%SZ)" \
    --hold-secs <SECONDS> --socks5 <HOST:PORT>
```

A run that only holds writes no frame: its `fixtures/` holds a README alone, and its journal
holds nothing of the hold. Read `report.md` before committing it, then commit it as
`fixtures/qfex/exec-recorded/hold-production/report.md` (a pre-production hold's as
`fixtures/qfex/exec-recorded/hold/`) beside a README that records the result (decision 0146 item 6).
A run that only holds made as decision 0159 item 5's read measures no liveness, and its report is
not committed. The result speaks for the environment it was measured on only. FBC-sbbl committed the
owner's production holds there: an hour with no server close, and an earlier run a server
close ended during a QFEX outage (`first-run/`).

### Trades by order on QFEX production (`--trades-by-order`)

Decision 0164 lets QFEX's codec with no probe mode read a held order's missed fills by its venue
id, `{"type":"get_user_trades","params":{"limit":L,"offset":O,"order_id":"V"}}` with no `start_ts`
and no `end_ts` (item 5), and item 11 lets FBC-cnyh's record admit that read on production only
once an owner-run, read-only capture has sent exactly that request on a socket that never arms.
QFEX's get_user_trades page documents `order_id`, but production has never been sent it, and it
answered `start_ts` with an account's earlier trades whatever it said (FBC-qc6y). This step is
that capture (FBC-cz6w); the owner runs it under FBC-0hkx.

With `--production --trades-by-order <N>` (N from 1 to 100, no default), a run of its own, beside no
`--arm`, `--place-stages` or `--hold-secs`, so nothing in it arms or places:

1. It reads every account the configuration names, as before a session (decision 0144), and goes on
   only when each shows no open order and flat positions.
2. On each named account in turn it opens one trade socket, through the same adapter functions and
   shared limiter as the read sockets, that sends its authentication and then `get_user_trades`
   pages alone, one in flight at a time: no arm, no subscription, no place, no cancel. Every frame
   is charged to the shared limiter first, and one without room is not sent and is recorded.
3. The whole read: the account's whole trade history from `start_ts` 0 at `--page-size`, as the
   read before a place stage's session reads it, cut at 60 s or at a full page repeating the page
   before it. Each distinct order id its rows name is kept in memory, in the order first seen, up
   to N, with the trade ids it was listed with. The report says whether the read was whole or cut,
   and, if cut, that each comparison is of the rows read.
4. For each kept order, decision 0164 item 5's request, its body the adapter's
   `user_trades_by_order_body` for the order's venue id, byte for byte: first at `--page-size`,
   then at a page size of 1, each paged by offset to a short page, a full page that gives no new
   trade id, or its bound (the order's rows in the whole read and one page more), and cut at 60 s.
5. One page, at `--page-size`, asked for an id the run makes from its own nonce source (QFEX's OS
   random source) and that no row of the whole read named: an order never placed.
6. Once the last socket closed, it reads every named account again, as in step 1, each whatever
   another showed.

A provider rate refusal on a step socket (a `RateLimited` err, a refusal in a frame kept whole read
in memory, a rise in the shared limiter's rejected count) stops the step and the run, as does an
account read before it or after it that is not clean. A page the shared limiter has no room for is
not sent, nothing written, and ends that read alone, as does any other answer that is no page, an
err among them, each recorded. A page whose write did not finish (the socket refused its frame, or
took it not within `--read-wait-ms`, after it may have been queued, so it could still go out with
the socket's next write) and a page not answered within `--read-wait-ms` each end that account's
reads, no further request written on its socket, only its close, which may carry the queued frame
out, since a later answer could no longer be paired with its request. Ctrl-C from the first step
socket's opening until the last one has closed, one pressed while a socket closes included, is the
step's: it stops the run, and the reads after it and the report follow; one pressed as a socket
closes after the step already stopped is dropped, unrecorded. At any other time Ctrl-C ends the
program at once, writing no report, as for the hold.

Its section of `report.md`, and `trades_by_order` in `evidence.json` (whose `ticket` is FBC-0hkx),
give, for each named account, counts, flags, names and fences met alone, never an order id, trade
id, client id, price, size, amount, fee or time of day: the frames written, and apart from them
any whose write did not finish, which may still have reached QFEX; the whole read, whole
or cut, its pages, rows and orders, its envelopes and the most rows one of its pages gave beside
its limit; the rows on a page asked by `order_id` naming another order or none; at `--page-size`,
how many orders gave exactly the trade ids the whole read listed and how many differed, by rows
missing and extra, and whether that whole read was whole; at a page size of 1, among orders the
whole read listed with two or more rows, how many gave a new row at each next offset, repeated one
or skipped one, or that no order had two rows; whether the never-placed id's page was read and
empty, and its rows if not (a page not sent, whose write did not finish, not answered or answered
with no page, an err among them, is said no page read, never empty); each envelope the pages
asked by `order_id` came in (`user_trades` or `user_trades_response`) and how many stated a whole
`count`; and the most rows one such page gave beside each limit asked. It names what it does not
measure: how long QFEX's history takes to list a fill (decision 0164 item 12), since it makes none.
It states as conditions of the run, which the probe cannot check, the hold's two: the owner's steps
of decision 0159 items 2 to 5, as "Before and after every run" above sets them out, and nothing but
the probe connecting to or trading on any account of the user from the first read before the step
to the last read after it (decision 0159 item 8). Its sockets' provider rate refusals are reported
under "the trades-by-order step", beside the read sockets before it, and those of the reads after
it under "after the trades-by-order step". It writes no frame and no fixture: its frames are
journaled nowhere, and its `fixtures/` directory is not written.

The owner runs it on production under those conditions, from the probe's host or from the
deployment box alike: export that environment's production keys in that shell only, give a fresh
`--evidence-dir` on that machine, and keep the run's other flags as below. It arms nothing, so
decision 0159 item 5 asks no proxy of it; the command below goes through one as the hold's does,
and without `--socks5` it connects directly. Choose N to cover the orders whose rows you want
compared, at least one with two or more rows:

```text
export QFEX_PUBLIC_KEY=...             # the primary account's production key
export QFEX_SECRET_KEY=...
export QFEX_SUBACCOUNT_ID=...          # when set, read before and after the step, and read by order
export QFEX_SUBACCOUNT_PUBLIC_KEY=...
export QFEX_SUBACCOUNT_SECRET_KEY=...
cargo run -p fbc-examples --example qfex_preprod_probe -- --production \
    --evidence-dir "$HOME/fbc-qfex-probe/$(date -u +%Y%m%dT%H%M%SZ)" \
    --trades-by-order <N> --socks5 <HOST:PORT>
```

Read `report.md` and `evidence.json` before committing them, then commit them under
`fixtures/qfex/exec-recorded/trades-by-order-production/` beside a README that names each count of
decision 0164 item 11 and what the run showed (FBC-0hkx). Its journal stays with you. If the capture
shows QFEX ignoring `order_id` or the offset, FBC-cnyh's record does not admit the read.

The exit status is 0 only when the hold, when asked for, authenticated, had its three
subscriptions confirmed, received no order or fill frame and ended at its duration, the owner's
Ctrl-C, a server close or the connection's end, with nothing refusing it, and every account read
after it showed no open order and flat positions; the trades-by-order step, when asked for, ran on
every named account with every record whole (its socket authenticated, its whole read whole, every
order read at both page sizes to a short page, a page that gave no new row or its bound, and the
never-placed id's page read) and every account read after it clean; every session authenticated,
wrote its arm, saw its outcome with one connection attempt and kept a whole capture; every
registry's ledger bounds held; and every file was written. Agents never run this program against
QFEX, pre-production or production; its test (`tests/qfex_preprod_probe.rs`) runs it against a
QFEX-shaped conformance stub.

### The place stages on QFEX production (`--place-stages`)

The place stages (FBC-9sk2; decisions 0132 item 7, 0148 and 0151) are an owner-supervised run on
QFEX PRODUCTION alone, with production keys. In order:

1. A `CAPS` line with the environment and both caps, before any request: check it.
2. The lease directory: tagged production on its first use, a stop marker from an earlier run
   refusing the run unless `--reconciled` is given (below), and the client-id namespace's lease
   taken for the run.
3. The hold first, when `--hold-secs` is given (above), then the preflight: the instrument's spec
   from this run's `GET /refdata`, the MDS touch, and both caps at least three minimum sizes at
   the touch.
4. Each named account's drop test in turn (decision 0132 item 4): drop session one rests X and
   closes gracefully; drop session two rests Y and drops its connection abruptly; the reads after
   the drop give that account's verdict, judged in this run alone. QFEX production answers
   `get_user_trades` with an account's earlier trades whatever its `start_ts` says, so the
   account's read before drop session one (and before the taker IOC session) reads its trades
   too, and the reads after a session judge only a trade new since then, or one naming an order
   of the session (FBC-qc6y). `GET /user/historic-orders`, which keeps an account's latest 1000
   ended orders, is read from 600 s before the first order judged was sent and never past those
   1000; a refused read's title and detail reach standard output alone, ids blanked. QFEX's
   history lags its cancels (FBC-wwoo: on FBC-9sk2's third place-stage run X and Y were not
   listed by the read after the drop, and were listed within about 160 s of that read's start,
   the true lag not known), so the read after the drop, once the reads after the drop show X and
   Y absent, the account flat and no other order, and the taker IOC's are read again every 5 s
   until they list every order they are read for, or `--history-wait-ms` (default 300000, five
   minutes) from their start runs out; an order not listed by then fails the drop test as
   before. The report and the evidence give each order's lag in whole seconds from the read's
   start, a fence met, and the bound only as the bound you set.
5. With the run's exact-echo gate open (an `ACK` in this run echoed one of our client ids byte for
   byte), on each account whose drop test passed, in turn: a crossing post-only, priced
   `--cross-through-bps` through the far touch (above the ask for a buy, below the bid for a
   sell), so a quote that moved away before it arrived still leaves it crossing (FBC-erp4: on
   FBC-9sk2's fourth place-stage run one priced at the far touch rested and was filled as a
   maker), a fill of it said to be a taker's or a maker's by its `aggressor_side` and flattened
   before the run stops; a taker IOC at the far touch whose fill is flattened through Exit before
   its session stops, its trades and historic orders read
   after it; and stage three, which rests P1, P2 and P3 and cancels them while a pager that never
   arms reads `get_user_orders` at a page size of 1 between them. With the gate shut the run ends
   `NoEcho`, not a fault.

Every order is at the instrument's minimum size, every place and cancel is an fbc-oms
authorization through an unchanged `ExecSession`, and every session outside the drop test cancels
every order of ours by venue id before it stops. The first stop ends the run with the read of
every named account, its report and its stop marker; an order still resting is reported for your
hand cancel. Ctrl-C is a stop too (`Interrupted`), cancelling by venue id first in a session.

Before each run, confirm by hand what the probe cannot check, which its report states as
unchecked:

- that steps 1 to 4 of "Before and after every run" above were made (decision 0159 items 2 to 4),
  every named account included, and that each subaccount the configuration does not name stays empty
  and idle and no client but the probe connects to any account of the user until the owner's look
  after the run;
- that `--sole-trader` is the owner's declaration of the line above (decision 0148 item 7, as
  decision 0159 item 6 reads it); the look after the run is not declared;
- that every named account is flat with no open order and no TWAP; the probe reads this too, and
  starts nothing otherwise.

After the run, the proxy's restart, the hand actions, the probe's read and the owner's look follow
as "Before and after every run" sets out (decision 0159 item 5).

```text
export QFEX_PUBLIC_KEY=...             # the primary account's production key
export QFEX_SECRET_KEY=...
export QFEX_SUBACCOUNT_ID=...          # the subaccount to run on too, lowercase
export QFEX_SUBACCOUNT_PUBLIC_KEY=...  # the key scoped to that subaccount
export QFEX_SUBACCOUNT_SECRET_KEY=...
cargo run -p fbc-examples --example qfex_preprod_probe -- --production --place-stages \
    --evidence-dir <NEW-EMPTY-ABSOLUTE-DIR> \
    --symbol <SYMBOL> --side <buy|sell> --sole-trader \
    --resting-cap-usd <USD> --inventory-cap-usd <USD> \
    --away-bps <BPS> --flatten-cap-bps <BPS> --cross-through-bps <BPS> --flatten-attempts <N> \
    --namespace <N> --agree-wait-ms <MS> --read-interval-ms <MS> --touch-max-age-ms <MS> \
    --registry-span <SECONDS> --ledger-max-age <SECONDS> --ledger-max-entries <N> \
    [--lease-dir <ABSOLUTE-DIR>] [--reconciled <hand-cancel|hand-close|both|none>] \
    [--hold-secs <SECONDS> --hold-account <ACCOUNT>] [--rpc-timeout-ms <MS>] \
    [--read-wait-ms <MS>] [--connect-wait-ms <MS>] [--history-wait-ms <MS>] \
    [--page-size <N>] --socks5 <HOST:PORT>
```

`--cross-through-bps` is how far through the far touch the crossing post-only is priced, at least
1 and at most `--flatten-cap-bps`, snapped back toward the touch so never further through than
asked; give it more than the far touch is likely to move between the probe's read of it and the
order's arrival. A margin that moves the order no whole tick through the far touch at the traded
price is refused at the preflight, naming the flag and not its value, and again as the order is
placed, which then places nothing.

Each flag's range and meaning is in `--help`, which names every flag. Every value is yours: none is
written to the report, the evidence or a slice, and the caps reach standard output on the `CAPS`
line alone. The origins are QFEX production's own (the defaults with `--production`); any other is
refused before anything connects.

After a run that stopped, its stop marker stays in the lease directory, and the next place-stage run
refuses to start until you reconcile: on QFEX production's site, while no connection of the user is
armed, cancel by hand any order of ours the report lists, and close by hand any position it says is
yours (decision 0148 item 9). These are the hand actions of "Before and after every run" above, made
after the proxy's restart, in QFEX's app on the named accounts alone, and `--reconciled` names them,
never step 2's clearing; the probe's read and the owner's look follow them before the next run's
steps (decision 0159 items 5 and 10). Then start the next run with `--reconciled hand-cancel`,
`hand-close`, `both` or `none`, saying what you did. The probe does not check that declaration: it
reads every named account after its preflight and clears the marker only if every read is clean.
`--reconciled` with no marker is refused.

The evidence directory holds `report.md` and `evidence.json` (decision 0132's list answered for
each named account, each item in words or as fences met, never an id, a price, a size or an
amount, and not measured where the run did not measure it; the key, the declarations, the fences
met, the unchecked confirmations, every hand action, the refusal counts per session and per read
socket, the resyncs' full pages and the fill ledgers), its journal (`journal/`; keep it local),
and three scrubbed slices, each with a README:

- `drop-production/`: both sessions of each named account's drop test;
- `places-production/`: stage two's crossing and taker IOC sessions;
- `pages-production/`: stage three's sessions and each pager's pages.

Each slice's identifiers are blanked, every number of a frame that echoes no request is zeroed
but each fee's sign, and the traded symbol is one placeholder (decision 0148 item 10); the run
passes each through `scripts/privacy-check.sh`. That check knows credential and address shapes
only, so read every file of each slice before you copy it, for an identifying string (an email, a
user name, an address in another form, a name), starting from the members `report.md` names as
keeping a string value. Then copy each slice into `fixtures/qfex/exec-recorded/` under its own
name, run the check again, and commit them with `report.md` in the PR that records the run,
which waits for the owner's review.

The exit status is 0 only when every place stage ran with no stop and every file and record of the
run is whole. Agents never run this program against QFEX; its test (`tests/qfex_preprod_probe.rs`)
runs every stage against a QFEX-shaped conformance stub on loopback origins.

## monaco_testnet

Monaco's testnet (FBC-hwz4), or its production with `--production`, below: any other origin but a
loopback stub is refused before anything connects. The market is seeded by hand, flat, each time just
after the position read flat; one that does not read flat ends the steps. A market that is not empty
at the start is left alone.

**The timer cancels everything on the market.** Monaco's dead-man timer, which protects the orders
the program places, cancels every order the account has on that market when it fires, one you placed
by hand included. The program says so first and again at its end. Wait `--timer-s` after it ends
before you place an order by hand there.

```bash
export MONACO_AGENT_WALLET_KEY=...   # the delegated agent wallet's private key
export MONACO_SESSION_SEED=...       # 64 hex digits, a secret of its own: openssl rand -hex 32
export MONACO_OWNER_ID=...           # the user id of the account that delegated to the agent
export MONACO_CLIENT_ID=...          # the client id Monaco issued you
cargo run -p fbc-examples --example monaco_testnet -- --sole-trader --namespace <N> \
  --symbol BTC/USDC --side buy --size <DEC> --away-bps <BPS> --resting-cap-usd <USD> \
  --inventory-cap-usd <USD> --leverage <DEC> --margin-mode isolated --timer-s 30 \
  --duration-s 1800 --allow-fill <BPS> --by-hand 120 --evidence-dir <an absolute path, not there yet>
```

`--help` lists every flag and step. The order's size, its distance, both caps, the timer and the
longest the steps may take have no default. Without `--allow-fill` nothing takes. With `--by-hand`
the first timer step waits for you to place one order by hand, far from the touch, to see whether the
timer cancels it too.

**With `--production` the money is real** (FBC-es3s, decision 0193). The same steps run on Monaco's
production, on the account of `MONACO_OWNER_ID`, under the adapter's `production_probe`, which refuses
any order above the pair's smallest:

- `--size` must be the pair's smallest order, or the program ends before it signs in.
- It prints first that the money is real and what your two caps are. The caps are not in the report.
- It can cost fees, the spread twice with `--allow-fill`, and a fill of an order that was to rest,
  which you close by hand. It drops its connection with an order resting, three or four times: if
  Monaco's timer does not cancel one, the program cancels it on a new connection, or tells you to.
- Trade nothing else on that market while it runs, and stay beside it until it says `DONE`.
- Use a client id Monaco issued you for production, and an account holding only what the run needs.
- If Monaco refuses the place you run it from (HTTP 451), the steps end and nothing more is placed.

What the report (`report.md`) says, and what it rests on:

- **A fill of an order that was to rest ends the steps**, yours placed by hand included, and so does
  a position the list still shows after `--wait-s`, which may be one since closed: nothing more is
  placed, and Stop says whether a position is left for you to close.
- **An order missing from a list is never taken for a cancelled one**, since Monaco's lists may lag.
  An order is over when its own event, or its row read by its id, says so. At the end each order of
  the run is read by its id. When the run may have placed an order whose id it never learnt, it waits
  until the timer would have ended that order before it believes a list.
- **A position left is told whatever a list shows.** The run begins flat, so what its orders filled,
  each read by its id, is its position; a flat list is not taken over that.
- **A Stop before the order that takes is sent opens nothing**; one after it waits until the position
  is closed. A read of the order book that fails is made again for `--wait-s`, so that the position
  is not left for want of one.
- **Your caps are in USD at the price now**: an order beyond one at the touch just read is not sent.
- **A place that is never answered is not sent again** (decision 0005): the step fails and the run
  Stops, cancelling the order once the account shows it.
- After each step before Stop the open orders, the position and the trades are read until they
  agree with the stream. The table gives the longest each was seen behind. Stop's own last look
  waits for the account to show nothing left, and is not in the table.
- The timer steps drop the socket, so nothing sets the timer again, and watch the order from a
  second connection: when it ended, for what reason, and whether the stream showed it. If that
  connection itself closed, the report says that it does not know.
- The same kind of connection tells what the stream alone sent of an order that takes, beside what
  the trade list shows, and what a socket just opened is sent from before it.
- It says whether the text the agent's wallet signs is as the adapter requires, by how our key stands
  in it, its length and the names of its lines; never its text.
- No key, address, account or order id is in it or on the terminal. The journal beside it holds
  account data: keep that to yourself.

Ctrl-C, `--duration-s` or a failed step goes to Stop: the kill switch, a cancel of every order of
ours, a last look at the account. A position it could not flatten, or an order it could not show
ended, is an `OWNER` line. While it holds a position it does not Stop until the flatten has ended.

`tests/monaco_testnet.rs` runs every step, and a Stop from each, against a Monaco-shaped model on the
conformance stub, on 127.0.0.1.

## grvt_production

GRVT's PRODUCTION, with real money (FBC-o7bh, decision 0200). It has no testnet mode: any origin but
GRVT's production ones or a loopback stub's is refused before anything connects.

**The timer cancels everything on the sub-account.** GRVT's cancel-on-disconnect timer, which protects
the orders the program places, cancels every order of the sub-account when it runs out, on every
market, one you placed by hand included. The program says so first and again at its end.

Before you run it:

- Give it a sub-account of its own, funded with only what the run needs, holding no position and no
  order. Look for take-profit, stop-loss and other trigger orders on GRVT's site: its list of open
  orders may not show them, and the program cannot check.
- Make an API key for that sub-account with the Trade permission alone. The program cannot check that
  either.
- Stop everything else that trades the sub-account or sets its timer, and anything on the main
  account's other sub-accounts that spends its rate limits.

```bash
export GRVT_API_KEY=...          # the API key
export GRVT_SIGNING_KEY=...      # its signing key: 0x and 64 hex digits
export GRVT_SUB_ACCOUNT_ID=...   # the sub-account's id
cargo run -p fbc-examples --example grvt_production -- --sole-trader --namespace <N> \
  --symbol <NAME> --size <DEC> --resting-cap-usd <USD> --inventory-cap-usd <USD> \
  --away-bps <BPS> --through-bps <BPS> --fall-bps <BPS> --timer-s <S> --long-expiry-s <S> \
  --short-expiry-s <S> --duration-s <S> --allow-fill \
  --evidence-dir <an absolute path, not there yet>
```

`--help` lists every flag with its bounds, and every step. Each flag above but `--allow-fill` is
required and has no default. Every buy is of `--size`, which the program never changes: when it does not
fit, nothing more is placed and the sizes that would do are printed. Without `--allow-fill` nothing here
takes, and a position that a resting order leaves is yours to close.

With `--allow-fill` the position is held for up to 5 s, while GRVT's lists are compared with it, and then
closed by a reduce-only order. At most three closes are sent in the whole run, the step's and Stop's
together. A position under GRVT's smallest order value is never closed by the program: it is yours. A
connection that Stop opens only cancels and never closes a position, which is then yours too.

What it can cost: fees, the spread twice with `--allow-fill`, and a fill of an order that was to rest.
It drops its connection with an order resting, three times. If GRVT's timer does not cancel one, the
program cancels it on a new connection, or tells you to. Stay beside it until it says `DONE`.

After it:

- Read the `OWNER` lines, which are under "Left for the owner" in the report too: each order not seen
  to end, a position that may be left, and whatever it saw that is not the run's. What could not be read
  is said to be unknown. An order's client id, to find it by, is on the terminal alone.
- Look at the sub-account on GRVT's site: no position, no open order.
- Wait `--timer-s` before you place an order there by hand.
- If the program was killed, nothing names what it left. The timer runs out by itself, but look.

What the report rests on:

- What GRVT did is seen on a second login and socket that only read. When that login ends the first
  one's, the steps end there.
- An order missing from a list is never taken for an ended one. It is over when its own event, or its
  row read by its id or in the history, says so, or when decision 0198's reading found that GRVT never
  had it. GRVT may keep no trace of an order it refused, so one found nowhere is no fault then.
- An order whose place was refused, or that GRVT was taken never to have had, and that GRVT then shows open
  ends the steps: Stop cancels it and the report names its step. One that GRVT's own row ended and that its
  list of open orders still shows at the end is named for you, and the run fails.
- An event that comes late never makes an end look later than it was first known.
- When a place and its cancel are sent at once, the report says which won only where GRVT's reason does. A
  place refused for a reason of its own ends the steps.
- If GRVT cancels an order as the connection drops, the timer's own cancel, and that a new connection finds
  an order by its client id, are not shown, and the report says so with GRVT's reason.
- The timer counts as fired only when GRVT gives that reason and the end came no sooner than the timer's
  length after the last refresh was sent, by this machine's steady clock. GRVT's own times are beside it.
- A stream begins with a snapshot, which says nothing of when. An end known only so, or only by a reading,
  counts as the timer's when a reading asked for after its time still showed the order open; otherwise the
  steps end, with the timer not seen to fire.
- Orders that were over, and trades, from before the run are the account's past. An open order or a new
  trade that is not the run's ends the steps.
- While the reading socket is down, or when a frame of it is lost or cannot be read, another program's order
  that was placed and ended, or its trade, is seen only by what it leaves: an open order or a position.
- GRVT may send a client id as a number that lost its last digits. An open order or a new trade under one that
  no order the run waits for explains may be the run's: it ends the steps, and unless GRVT then finds it by
  its id, it is not cancelled, is named for you as one that may be the run's, and the run fails.
- A place that is never answered is not sent again (decision 0005).
- After each step the open orders, the positions and, once something traded, the fills are read until
  they agree with the stream. The table gives how far behind each was seen, and the report says how fine
  that is.
- `report.md` and `evidence.json` hold no credential, id, size, price, cap or amount; an error of the
  program's own is there by its name, and whole on the terminal alone. The journal beside them holds
  account data, the sizes and prices of your orders included: keep that to yourself.

Ctrl-C, `--duration-s` or anything decision 0200 item 9 lists goes to Stop, which Ctrl-C does not cut
short: it can take the timer's length and a few minutes. While a position is being closed, Ctrl-C waits.

`tests/grvt_production.rs` runs every step, and a Stop from each, against a GRVT-shaped model on the
conformance stub, on 127.0.0.1.

## grvt_session

One short supervised session on GRVT's PRODUCTION, with real money, under your own caps (FBC-pwzb). A
plumbing test, not a strategy: one post-only order a side, `--away-bps` behind the touch, placed again when
the touch has moved it `--requote-bps` from where it would be placed now. It has no testnet mode: any origin
but GRVT's production ones or a loopback stub's is refused before anything connects.

Everything `grvt_production` says of the sub-account, the API key, the environment and the timer holds here
too: read "Before you run it" above. Run `grvt_production` first: it shows whether your sub-account takes
this program's kind of order at all.

```bash
cargo run -p fbc-examples --example grvt_session -- --production --sole-trader --namespace <N> \
  --symbol <NAME> --size <DEC> --resting-cap-usd <USD> --inventory-cap-usd <USD> \
  --away-bps <BPS> --requote-bps <BPS> --timer-s <S> --duration-s <S> \
  --evidence-dir <an absolute path, not there yet>
```

Each flag above is required and has no default; `--help` gives their bounds. The size is never changed: one
that a cap or GRVT's smallest order value does not admit on both sides at the start opens no session.

What it can cost: every fill, and the position fills leave, which moves with the market until you close it.
**The program never closes a position.** Its orders are there to be filled: `--away-bps` decides how soon.
A side whose fill would pass the inventory cap is not quoted, by the program and again by fbc-oms.

What Stops it, beside `--duration-s` and Ctrl-C:

- GRVT's position differs from the one the fills add up to, or cannot be read, and still so when read once
  more 10 s later (decision 0201). Nothing is placed from the first such reading on. It is compared on a
  second login and socket that only read, every 15 s and soon after each fill.
- An order in doubt for a minute. It is asked about, and never sent again (decision 0005).
- An open order, a fill or a position on another market that is not the session's, or an order of the
  session's cancelled by anything else. Another order on this market that opens and ends at once, with no
  trade, may go unseen: it leaves nothing behind.
- A refusal it does not expect. One for an order that would cross is placed again behind the next touch, and
  one for the rate holds everything back for a while.
- The session, the reading socket or the touch not back in 30 s. After a reconnect every order of the
  connection before is cancelled before anything is placed.

Stop turns the kill switch on, cancels every order of the session and waits until each ended, closes the
session, then reads each order not seen to end by its id, the open orders and the position. An order that no
cancel ended is left to the timer, which nothing sets any more. Stop can take the timer's length and a
minute or two more, and Ctrl-C does not cut it short.

After it:

- Read the `OWNER` lines, which are under "Left for the owner" in the report too: a position that is left,
  each order not seen to end, and what could not be read.
- Look at the sub-account on GRVT's site, and wait `--timer-s` before you place an order there by hand.
- If the program was killed, nothing names what it left. The timer runs out by itself, but look. An order
  can rest no longer than `--duration-s` and twice `--timer-s` after it was placed.

`report.md` holds no credential, id, size, price, cap or amount; your caps are on the terminal alone. The
journal beside it holds account data, the sizes and prices of your orders included: keep that to yourself.
A position that is flat and lists that agree say that the plumbing works, not that quoting on GRVT pays.

`tests/grvt_session.rs` runs it whole against `grvt_production`'s model of GRVT, on 127.0.0.1.

## paradex_testnet_acceptance

This program runs FBC-8xr's script on Paradex testnet through fbc-oms. Each command type runs
once: place, amend, cancel, batch create, cancel-many, an IOC that expires, with
`--allow-fill` the two fill steps, and cancel-on-disconnect twice (once on a dropped socket,
once on a graceful close). Every order is
tiny (`--order-usd`, at most the resting cap per side). Every order is post-only, except the
IOC, which is priced where it cannot fill. Every order rests at least `--away-bps` behind a
touch read just before the order is built.

After each step, the program reads GET /orders and GET /positions over REST and compares them
with what the order stream showed. It also reads each new order's
GET /orders-history?client_id=.

The program refuses any URL or chain id other than the testnet's before it connects. It uses
the same flags, testnet guard, lease directory and client-id namespace as `testnet_trade`, plus
four flags of its own:

- `--evidence-dir` (required)
- `--cod-wait` (default 30 s)
- `--rest-wait` (default 15 s)
- `--allow-fill` (off by default): runs the two fill steps below

### The fill steps (`--allow-fill`, FBC-6fnc)

Testnet only, and only with `--allow-fill`. Each runs only when both sides of the book have
resting liquidity, so what fills can always be flattened at once; otherwise it is skipped with
the reason. No take is sent that could pass `--inventory-cap-usd`, and every order still goes
through fbc-oms under the caps.

- `fill`: one IOC of about `--order-usd` at the far touch (the ask for `--side buy`) takes
  resting liquidity. GET /positions is compared with the fills before and after it. A
  reduce-only IOC on the other side then flattens what filled (up to three, each priced where
  the book's depth covers what is left), and the comparison runs again.
- `fill-partial`: when the far touch's level is smaller than the order, a GTC limit that is not
  post-only, at that level, fills in part and rests the rest. That order is amended once, away
  from the touch, with its size sent as the total. The report records whether Paradex read
  order.modify's size as the total or the remainder (FBC-b0z9). The order is then cancelled and
  what filled is flattened. When no such level exists, the step is not exercised and the report
  says why. Paradex declares an amend of a partly filled order refused (decision 0054); this run
  admits it for that one amend only (every other order, B1 included, is judged under Paradex's
  caps), and only when the larger reading (the whole size resting on top of what filled) still
  fits the caps.

Nothing is flattened from an inventory the stream has not settled. If an order of a fill step
(the take, the partly filled order, or a flatten IOC) does not end with every fill its order
events state within the step timeout, or GET /positions disagrees after the take, or GET
/orders or GET /positions disagrees once the partly filled order ended, the step
fails with `FAIL <step> ... flatten by hand on testnet`, no further IOC is sized, and the
phase stops. Nothing is added to an inventory REST and the stream disagree on either: when GET
/orders or GET /positions never agrees with the stream before the take, no take is sent, and
when either disagrees while the partly filled order is partly filled (it is then cancelled,
not amended) or after a flatten (a take or partly filled order whose placement failed and was
settled and flattened included), no further order is sent; the step fails and the phase stops. A step whose order-book read failed never passes, even when a later read flattened what
filled.

For decision 0092 (2) the report counts only the refusals of the fill steps' own IOC
placements (the take and the flattens), never a rejected amend or cancel; a NOT_ENOUGH_MARGIN
refusal is reported as its own case, not as that question's risk refusal. The answer follows
the IOC placements the fill steps actually sent: with `--allow-fill` and none sent (the steps
skipped, or stopped before a placement), it is not exercised.

The report lists every fill as received (fill id, side, fee and fee currency, realized P&L and
funding) and every PositionEvent.

### Run it on your machine

```text
export PARADEX_ACCOUNT_ADDRESS=...   # the testnet account (the Paradex/Starknet address)
export PARADEX_PRIVATE_KEY=...       # its main Stark key on testnet
cargo run -p fbc-examples --example paradex_testnet_acceptance -- \
    --evidence-dir "$HOME/fbc-acceptance/$(date -u +%Y%m%dT%H%M%SZ)" \
    --sole-trader --namespace <N> \
    --market BTC-USD-PERP --tick <price_tick_size> --step <order_size_increment> \
    --min-notional <min_notional> \
    --resting-cap-usd 11 --inventory-cap-usd 50 --order-usd 11 \
    --side buy --away-bps 300
```

Read the tick, size step and minimum notional from the market's entry in
`GET https://api.testnet.paradex.trade/v1/markets`. A book price or size off that grid is
reported as "not on the --tick (or --step) grid; check --tick and --step against GET /markets".

With the fill steps, on HYPE-USD-PERP (tick 0.0001, size step 0.01, minimum notional 10). Its
book is wide, so the resting cap in lots, taken at the dearer side's price, is too small for an
$11 order at `--resting-cap-usd 11`; `--resting-cap-usd 40` lets each order stay about $11
(the conversion is deferred, FBC-iaft):

```text
cargo run -p fbc-examples --example paradex_testnet_acceptance -- \
    --evidence-dir "$HOME/fbc-acceptance/$(date -u +%Y%m%dT%H%M%SZ)" \
    --sole-trader --namespace 4242 \
    --market HYPE-USD-PERP --tick 0.0001 --step 0.01 --min-notional 10 \
    --resting-cap-usd 40 --inventory-cap-usd 50 --order-usd 11 \
    --side buy --away-bps 300 --allow-fill
```

Before you run it, check two things:

- The account has no open order on the market that another program placed. The run refuses one
  it does not own.
- The account has no position or open order on any other market. The resync refuses that
  whole.

Orders this program or `testnet_trade` left open from an earlier run are cancelled as each
connection opens (decision 0080).

Ctrl-C aborts at once. The socket closes, and Paradex's cancel-on-disconnect cancels what was
resting.

The exit status is 0 only when every step passed. A cancel-on-disconnect step passes once it
has been measured, whatever Paradex did: the report records whether the order was cancelled.
It is measured only when a GET /orders answer read after the disconnect showed the order gone,
or the last read of the wait answered and still listed it. Every read of the wait is recorded.
If none answered within `--cod-wait`, or a read after a listing failed, the step fails as not
measured: an early listing never stands for the whole wait.

A placement is recorded only once its final phase came on an order event (decision 0092), the
reply's provisional acceptance not enough; a step whose placement got none within
`--step-timeout` fails. A GET /orders answer naming a further page (a non-null `next`) is never
agreement: the program reads only the first page. The IOC step passes only when
GET /orders-history listed the IOC CLOSED with a cancel reason; otherwise it fails, and the
report's 0092 answer says not measured.

The evidence directory holds:

- `report.md`: the answers to FBC-2f7w's questions (a) to (e) (with three limits the report
  states: (b) gives no bound when any comparison never agreed; (c) is no evidence about fills
  when no fill event arrived, since each phase seeds its position from REST; and (e)'s two
  disconnect histories are timed from the socket's end, so they include cancel-on-disconnect's
  latency and the GET /orders wait); what cancel-on-disconnect did on
  a dropped socket and on a graceful close (FBC-gkdz); the IOC's cancel reason (decision 0092);
  request_info persistence and the requestId echo (FBC-g3bw); and the items the run does not
  exercise. For each step it then gives what was sent, every outcome, each order's states in the
  order lattice, and the REST-versus-stream table. It ends with every order event as received.
- `evidence.json`: the same, machine-readable.
- `journal/`: the run's journal. Credentials appear in it only as keyed hashes under a key the
  run draws and never writes. Keep it local.
- `fixtures/`: the scrubbed slice of the journal, with its README. Commit it as
  `fixtures/paradex/exec-recorded/`, together with `report.md`, in FBC-8xr's PR. Each file
  passed the privacy check's patterns before it was written, and the repository's
  `scripts/privacy-check.sh` then scanned every file of the directory. `report.md` and
  `evidence.json` pass the same patterns before they are written: one they find something in is
  withheld, a note naming what was found written in its place, and the run fails. Run the
  check again after copying.

### Run it from the deployment box (design §13.3, the per-IP limit check)

Paradex's per-IP rate limit is counted per IP address, so this question can only be answered
from the address that will trade. Run the same command once on the deployment box, with:

- the testnet credentials exported in that shell only;
- a fresh `--evidence-dir` on that machine;
- a fresh `--namespace`, or the same lease directory as your other runs.

The report's last answer lists, for each comparison, the rate-limit headers Paradex returned on
its first GET /orders. Beside them it lists what was sent since the comparison before:

- this program's own REST requests: its reads, its logins and the order-book reads;
- the REST requests the order sessions asked for (each login, resync read and token refresh),
  counted from what their journal records them sending, and how many of those were never sent
  (refused by the limiter or failed before a byte was written);
- the WebSocket order methods: the steps' requests, each connection's cancel-on-disconnect arm,
  the Safety cancels a reconnect sends and the Stop cancels;
- the connections the sessions opened, reconnects included.

Every request the program sends, its own REST reads and logins and the order-book reads included,
is charged to the same rate limiter as the order sessions. A read waits for room in that limiter,
and if no room comes before the read's wait ends, it fails without being sent.

The per-IP limit covers WebSocket order methods only if the remaining count fell by more than
every one of those REST requests, the program's and the sessions'. If it fell by no more than them, the run says nothing about the
WebSocket methods. If Paradex returns no such header, the run says so. In either case the
question stays open, and the record names what would settle it (for example, a dedicated burst
of WebSocket methods with no REST request between two reads).

Agents never run this program, against testnet or anything else, and never touch the deployment
box.
