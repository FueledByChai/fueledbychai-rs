# Monaco market-data fixtures

Hand-built frames of Monaco's public market-data WebSocket, one frame a file, for
`crates/venues/fbc-venue-monaco`'s market-data tests (FBC-e25h). Nothing here was recorded from
Monaco, and no test sends anything to it; `SYNTHETIC` says where the values come from.

Sources, cited below by name, each read 2026-12-17:

- **WS**: Monaco's WebSocket API page, <https://docs.0xmonaco.com/reference/websockets.md>:
  subscribing (`Subscribe`, `Unsubscribe`, the `Subscribed` and `Unsubscribed` acks), the
  `Ping` and `Pong` keepalive, the `Error` frame and its codes, keeping a local book from
  `depth`, and sequenced trades.
- **MKT**: its market-data channel reference,
  <https://docs.0xmonaco.com/reference/details/ws-market.md>: the envelopes (a live frame
  `{"type":"Event","channel","data"}`, a snapshot `{"type":"Snapshot","channel","data",
  "timestamp"}`, snake_case keys, decimals as strings, RFC 3339 times unless a field says
  milliseconds) and each channel's `data`.
- **TESTNET**: its testnet page, <https://docs.0xmonaco.com/testnet.md>, Endpoints, which lists
  the WebSocket as `wss://ws-staging.apimonaco.xyz/ws` on testnet and `wss://ws.apimonaco.xyz/ws`
  on mainnet. `fbc-venue-monaco`'s `monaco.ws_url` takes the origin alone
  (`wss://ws-staging.apimonaco.xyz`, `wss://ws.apimonaco.xyz`), the codec connecting to `/ws` on
  it; the tests use the testnet origin as a configuration value and connect to a local stub.

Every key a frame below holds is one the codec requires, `null` only where MKT types a field
"or `null`" (a bbo side's price and size, the trades `cursor` and `prev_match_index`): MKT's
Market stats says "Optional fields are omitted, not `null`", and the codec reads a key left out
as `null` nowhere, nor `null` as a key left out. Of the fields MKT says may be left out
(`open_interest` "until known", `last_funding_time` "until the first settlement",
`open_interest_limit` "only when the market has a cap"), `stats_quiet` leaves out the first two.

The pairs are those of `fixtures/monaco/rest/`: BTC/USDC's perpetual
(`5f0e0000-0000-4000-8000-000000000001`, tick 0.01, step 0.00001, orders 0.0001 to 150) and
ETH/USDC's (`...0003`, tick 0.05, step 0.001). A perpetual's channels name its mode, `MARGIN`.

## depth (MKT Depth; WS Keeping a local book)

A Snapshot's `data` is one object: `trading_pair_id`, `trading_mode`, `book_seq`, `bids` and
`asks` best first, each level `price`, `quantity` and `order_count`, and `bids_complete` and
`asks_complete`. A live frame's `data` adds `prev_book_seq`, `timestamp_ms` (an integer) and
`stale` (a boolean), on every live frame and never `null`, and lists only the levels that
changed, each quantity absolute at `book_seq`, `"0"` with `order_count` 0 removing the level.

| File | What it pins |
| --- | --- |
| `depth_snapshot` | BTC's book at `book_seq` 100, three levels a side, both sides complete |
| `depth_101` | in sequence (`prev_book_seq` 100): a bid removed, an ask's size replaced |
| `depth_overlap` | `book_seq` 103, `prev_book_seq` 100, at or below the 101 held: applied |
| `depth_old` | `book_seq` 102, at or below the 103 held: ignored |
| `depth_lost` | `prev_book_seq` 105, above the 103 held: a frame was lost |
| `depth_snapshot_2` | a Snapshot at `book_seq` 120 that replaces the book (MKT: one can come mid-stream) |
| `depth_121` | in sequence after it |
| `depth_stale` | in sequence after `depth_121`, flagged `stale` |
| `depth_crossed` | in sequence after `depth_121`, a bid at the best ask: no book Monaco keeps, so taken as a frame lost |
| `depth_no_time` | in sequence after `depth_121`, with no `timestamp_ms`: refused, changing nothing |
| `depth_off_tick` | in sequence after `depth_121`, a price off BTC's 0.01 tick |
| `depth_snapshot_incomplete` | both sides flagged incomplete (cut at their deepest level, MKT) |
| `depth_beyond` | a level beyond each incomplete side's deepest, and one inside the bid side |
| `depth_empties` | removes every bid the incomplete bid side holds |
| `depth_snapshot_eth`, `depth_eth_51` | ETH's book and a frame in sequence, on its own grid |

## bbo (MKT BBO)

A Snapshot's `data` is `trading_pair_id`, `trading_mode`, `book_seq`, `best_bid`, `bid_qty`,
`best_ask` and `ask_qty`, a side's price and size `null` when it is empty; a live frame adds
`prev_book_seq`, `timestamp_ms` and `stale`. Each frame restates the top.

| File | What it pins |
| --- | --- |
| `bbo_snapshot` | BTC's top at `book_seq` 100 |
| `bbo_101` | the bid's size changed |
| `bbo_old` | `book_seq` 100, not past the one held: ignored |
| `bbo_empty_ask` | the ask side empty: both its fields `null`, the empty side MKT documents (a key left out refuses the frame) |
| `bbo_crossed` | the bid at the ask |
| `bbo_unsized` | a bid price with its size `null`, a shape the pages never show |
| `bbo_105` | a top again, flagged `stale` |

## trades (MKT Trades; WS Sequenced trades)

A Snapshot's `data` is the newest trades, newest first, each `trade_id`, `price`, `quantity`,
`quantity_raw`, `maker_side` (the resting order's side) and `executed_at`, and `cursor`, beside
`data`, the key `{"seq","match_index"}` of the newest trade the live frames continue from, or
`null` (the first live trade is then the base). A live frame's `data` is `event_type` `trade`,
`trading_pair_id`, `trading_mode`, the trade under `data`, `seq`, `match_index`, `prev_seq` (an
integer: "When the server knows no previous trade, a sequence at or below which it has none,
often `0`") and `prev_match_index` (an integer or `null`, `null` for a trade with no known
predecessor).

| File | What it pins |
| --- | --- |
| `trades_snapshot` | two past trades, cursor (118, 0) |
| `trades_snapshot_empty` | no past trade, cursor `null` |
| `trade_119_0` | linked to (118, 0); the maker bought, so the taker sold |
| `trade_119_1` | the same `seq`'s next match, linked to (119, 0); the maker sold |
| `trade_121_0` | linked to (120, 0), a trade not seen |
| `trade_first` | no known predecessor: `prev_match_index` `null`, `prev_seq` 0 |

## market_stats (MKT Market stats)

A live frame's `data` is `{trading_pair_id, data:{...}}`, each frame the market's whole state.
A per-market Snapshot's `data` is a list holding the market's stats alone, as MKT says in its
text: "A per-market subscription gets one element: that market's latest complete frame, in the
live per-market `data.data` shape." The stats carry every field MKT lists for a perpetual;
`open_interest` and `last_funding_time` are omitted until known, and left out of `stats_quiet`
to show a frame without them; every other field it carries, as MKT says of a frame whose open
interest is not yet known: "while every other field still arrives".

MKT states no unit for `funding_rate`. The codec reads it as a fraction per
`funding_interval_seconds`, an inference from three things MKT says: the rate is `premium`
divided by the market's premium divisor (60, or 15 on commodity markets); the sample's
`funding_rate` is its `premium` divided by 60; and the clamp it is capped to is "the maximum
funding rate per settlement", a settlement being one interval.

| File | What it pins |
| --- | --- |
| `stats_snapshot` | `TRADABLE`, a funding rate of 0.0000125 per 3600 s, the next boundary at 1760014800000 ms |
| `stats_post_only` | `POST_ONLY`, a negative funding rate |
| `stats_quiet` | `HALTED`, no `open_interest`, no `last_funding_time` |
| `stats_fine_funding` | a funding rate of 1e-13, finer than the 1e-12 units an event holds |
| `stats_unlisted_status` | a `market_status` MKT does not list |

## instrument (MKT Instrument)

A Snapshot's `data` is an array of rows, each with `change` `listing`; a live frame's `data` is
`{trading_pair_id, data:{row}}`. A row is the market's whole configuration: `change`
(`listing`, `delisting` or `config_change`), `trading_pair_id`, `symbol`, `is_active`,
`tick_size`, `quantity_step_size`, `min_order_size`, `max_order_size`, `market_type`,
`category`, the asset fields, the margin fields, `changed_fields` and `updated_at`. MKT types
`max_order_size` "decimal string", as it does the other order rules, where it types the fields
that may be `null` as "string or `null`"; so every row here states it.

| File | What it pins |
| --- | --- |
| `instrument_snapshot` | BTC listed and active, its grids and sizes those of `fixtures/monaco/rest/` |
| `instrument_inactive` | a `config_change` making it inactive |
| `instrument_active` | a `config_change` making it active again |
| `instrument_delisting` | a `delisting` |
| `instrument_tick_change` | a `config_change` of `tick_size` to 0.1 |

## Acks, keepalive and errors (WS)

| File | What it pins |
| --- | --- |
| `subscribed`, `unsubscribed` | the acks, listing the channels the request added or removed |
| `pong` | the answer to the client's `Ping` |
| `error_snapshot_unavailable` | a per-channel `SNAPSHOT_UNAVAILABLE` on BTC's depth (the subscription stays) |
| `error_invalid_subscription` | a per-channel `INVALID_SUBSCRIPTION` on BTC's trades |
| `error_invalid_message` | `INVALID_MESSAGE`, naming no channel |
| `error_unlisted_code` | a code WS does not list, on BTC's bbo (WS: keep a default branch) |
| `unlisted_type` | a frame `type` the pages do not list |
