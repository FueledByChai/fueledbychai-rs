# Monaco REST fixtures

Hand-built answers in the shape Monaco publishes, for `crates/venues/fbc-venue-monaco`'s
discovery tests (FBC-0b29). Nothing here was recorded from Monaco, and no test sends anything to
it; `SYNTHETIC` says where the values come from.

Sources, cited below by name, each read 2026-12-17:

- **SPEC**: Monaco's OpenAPI document,
  <https://docs.0xmonaco.com/proto-openapi/api/openapi.yaml>, operation `list_trading_pairs`
  (`GET /api/v1/market/pairs`): its query parameters (`page` 1 to 10000, `pageSize` 1 to 100),
  `ListTradingPairsResponse` and `TradingPairData`. Every property is nullable and none is
  listed as required.
- **SDK**: the TypeScript SDK's market page, <https://docs.0xmonaco.com/sdk/typescript/market.md>:
  the `TradingPair` table, whose field names agree with SPEC's.
- **MD**: the market-data page, <https://docs.0xmonaco.com/build/market-data.md>: ask for the
  next page while it is below `totalPages`; a spot and a perpetual pair can share a symbol;
  `isActive` and delisting; pairs listed, delisted and reconfigured while a client runs.
- **REST**: the REST API page, <https://docs.0xmonaco.com/api-reference.md>: the required
  non-empty `User-Agent` (a request without one is refused with 403), decimal strings for
  prices and quantities, and that this endpoint pages by number from 1 with `pageSize` capped at
  100.
- **TESTNET**: the testnet page, <https://docs.0xmonaco.com/testnet.md>: the BTC/USDC reference
  values, and the hosts.

## Hosts

No host is written in code: the consumer configures `monaco.rest_url`. TESTNET gives the REST
base as the origin followed by `/api`, the routes under `/api/v1`: testnet
`https://staging.apimonaco.xyz`, mainnet `https://apimonaco.xyz` (SPEC's one server, "Production
(Sei mainnet)").

## The answer

`pairs_page_1.json` and `pairs_page_2.json` are the two pages of one answer to
`GET /api/v1/market/pairs?page=N&pageSize=100`: the top level SPEC's
`ListTradingPairsResponse`, `tradingPairs` (a list), `page`, `pageSize`, `total` (103) and
`totalPages` (2); page 1 holds 100 pairs, page 2 the last 3.

Each pair has every `TradingPairData` field (SPEC, SDK): `id` (SPEC `format: uuid`, the trading
pair id Monaco's other calls take), `symbol` (`BASE/QUOTE`, SPEC's and SDK's `BTC/USDC`),
`baseToken`, `quoteToken`, `baseAssetName`, `quoteAssetName`, `baseAssetId` and `quoteAssetId`
(UUIDs), `baseTokenContract` and `quoteTokenContract` (made-up addresses, `0x` then `fbc0` nine
times and a four-digit number; see `SYNTHETIC`), `baseDecimals` and `quoteDecimals`
(integers), `baseIconUrl` and `quoteIconUrl` (`null`), `marketType` (`SPOT` or `MARGIN`, the
perpetual), `category` (`crypto`, `equities`, `commodities`, `fx`), `isActive` ("Pair active", SPEC;
"Whether the pair is active", SDK), `isolatedOnly`, `tickSize`, `quantityStepSize`, `minOrderSize` and `maxOrderSize`
(decimal strings, REST; SPEC's examples `"0.01"`, `"0.00001"`, `"0.0001"`, `"100.0"`), and
`minLeverage` and `maxLeverage` (strings, or `null` for a spot pair: "Leverage bounds for perp
pairs"). No field states a minimum notional, a status beyond `isActive`, or trading hours, and
none is added here.

| Page | Pair | What it pins |
| --- | --- | --- |
| 1 | `BTC/USDC` `MARGIN` | TESTNET's reference perpetual: tick 0.01, step 0.00001, smallest order 0.0001, largest 150, 50x; active |
| 1 | `BTC/USDC` `SPOT` | shares the perpetual's symbol (MD), with TESTNET's spot values (largest order 100): left out |
| 1 | `ETH/USDC` `MARGIN` | its own grids and sizes, none a placeholder |
| 1 | `AAPL/USDC` `MARGIN` | `category` `equities` |
| 1 | `XAU/USDC` `MARGIN` | `category` `commodities` |
| 1 | `EUR/USDC` `MARGIN` | `category` `fx`, a whole-number step |
| 1 | `DOGE/USDC` `MARGIN` | `isActive` `false`: not trading; `maxOrderSize` `null` |
| 1 | `T008/USDC` to `T100/USDC` `SPOT` | 93 spot pairs made from one template, filling page 1 to its 100 |
| 2 | `SOL/USDC` `MARGIN` and `SPOT` | a perpetual and a spot pair sharing a symbol on the second page |
| 2 | `LINK/USDC` `MARGIN` | active, `maxOrderSize` `null` |

The tests edit these pages in memory for every refusal and paging case (a pair's field absent,
`null`, malformed or zero; `totalPages` absent, changed or past 10000; a `pageSize` other than 100
or a `totalCapped` `true`; a page over 100 pairs; a short page or a `total` above the pairs read,
both read (decision 0183); a duplicated perpetual id; perpetuals sharing a symbol), so no variant
file is kept.
