# GRVT REST fixtures

A hand-built answer in the shape GRVT publishes, for `crates/venues/fbc-venue-grvt`'s discovery
tests (FBC-tw23). Nothing here was recorded from GRVT, and no test sends anything to it;
`SYNTHETIC` says where the values come from.

Sources, cited below by name, each read 2026-12-26:

- **MD**: GRVT's market data API page, <https://api-docs.grvt.io/market_data_api/>, Get All
  Instruments: the request, `ApiGetAllInstrumentsResponse`, `InstrumentDisplay`, and the values of
  `Kind`, `Venue`, `InstrumentSettlementPeriod`, `AssetClass` and `InstrumentStatus`.
- **API**: GRVT's overview, <https://api-docs.grvt.io/>: the full-name and short-name variants of
  each call (Encoding), and the login's hosts.
- **TRADE**: GRVT's trading API page, <https://api-docs.grvt.io/trading_api/>: order errors 2062
  (below the minimum size), 2064 (price tick), 2065 ("Order size too granular") and 2066 (below
  the minimum notional).

## Hosts

No host is written in code: the consumer configures `grvt.data_rest_url`. MD's examples give the
market-data hosts: production `https://market-data.grvt.io`, testnet
`https://market-data.testnet.grvt.io`, staging `https://market-data.staging.gravitymarkets.io`.
Trading and the login are on other hosts (API).

## The answer

`all_instruments.json` is one answer to `POST /full/v1/all_instruments` (MD): the top level holds
`result`, a list, and nothing pages it. The request names `kinds` alone. MD says of its
`is_active` filter only "Fetch only active instruments" (default `false`), not which statuses that
keeps, so it is not sent, and the answer holds rows of every status. All of a row's fields are
`InstrumentDisplay`'s (MD):

| Field | What MD says | Read |
| --- | --- | --- |
| `instrument` | "The readable instrument name", `ETH_USDT_Perp` | the venue symbol |
| `instrument_hash` | "The asset ID used for instrument signing" | the native id |
| `base`, `quote` | the base and the quote currency | the asset key |
| `kind` | `PERPETUAL`, `FUTURE`, `CALL`, `PUT`, `STABLE_PERP` | which rows are listed |
| `venues` | where it trades: `ORDERBOOK`, `RFQ` | which rows are listed |
| `status` | the lifecycle status; not required | the trading status, and which rows are listed |
| `base_decimals`, `quote_decimals` | an integer, "+3 represents 0.001, -3 represents 1000, 0 represents 1" | the signing parameters |
| `tick_size` | "The size of a single tick" | the price grid |
| `min_size` | "The minimum contract size", in the base asset | the smallest order, and the size step |
| `min_notional` | "The minimum order notional value", in the quote currency | the smallest order value |
| `max_position_size` | in the base asset; not required | the position limit, zero included |
| `funding_interval_hours`, `adjusted_funding_rate_cap`, `adjusted_funding_rate_floor` | the funding interval, and the rate's cap and floor over it, with no unit | no |
| `settlement_period`, `create_time`, `asset_class` | as named | no |

No field states a size step. `min_size` is assumed to be it, and TRADE's error 2065 is what would
show that wrong. MD's optional fields the rows leave out (`guaranteed_exit_band` and those after
it) are not read.

| Row | What it pins |
| --- | --- |
| `BTC_USDT_Perp` | listed; the smallest size is worth less than the smallest order value at any price below 65000 |
| `ETH_USDT_Perp` | listed; its own grids and values, none a placeholder |
| `KPEPE_USDT_Perp` | listed; a tick of seven decimals, 4 base decimals |
| `AAPL_USDT_Perp` | listed; an equity, a size that is not a power of ten, a fractional order value |
| `XAU_USDT_Perp` | listed; the order book its only venue, 0 base decimals, a size above one, an order value of one nano over 7, no position limit |
| `BTC_USDT_Fut_20Oct23`, `ETH_USDT_Call_20Oct23_2800`, `ETH_USDT_Put_20Oct23_2800`, `EUR_USDC_SFP` | another kind: left out |
| `SOL_USDT_Perp` | a perpetual on `RFQ` alone: left out |
| `DOGE_USDT_Perp` | `REDUCE_ONLY`: listed as reduce-only |
| `ADA_USDT_Perp`, `TSLA_USDT_Perp` | `MAINTENANCE` and `CLOSED`, each "cancel-only" in MD: listed as cancel-only |
| `NVDA_USDT_Perp`, `SUI_USDT_Perp` | `HALTED` and `PENDING`: listed as halted, a cautious reading, since MD does not say which orders either takes |
| `LUNA_USDT_Perp` | `DELISTED`, "permanently removed": left out |

The tests edit this answer in memory for every refusal (a field absent, `null`, malformed or zero;
an instrument or a hash listed twice), for a status that is missing or not known, listed as halted,
and for a perpetual quoted in USDC, so no variant file is kept.

The names are real markets' where MD's own examples or the ticker rule need one. No number is: each
row that shares its name with a market in GRVT's public answer of 2026-12-26 differs from it in
every hash, decimals, tick, size, order value, position limit, funding term and creation time.
