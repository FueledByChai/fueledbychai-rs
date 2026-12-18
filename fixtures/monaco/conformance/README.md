# Monaco conformance fixtures

The fixture directory the named conformance suite (`fbc_conformance::suite!`) is given for
fbc-venue-monaco, in `crates/venues/fbc-venue-monaco/tests/conformance.rs` (FBC-e25h). What the
fixtures assume (the spec table and configuration) is
`crates/venues/fbc-venue-monaco/tests/conformance/setup.rs`: the spec table discovery reads
from `fixtures/monaco/rest/` (BTC/USDC, ETH/USDC and DOGE/USDC). Monaco's adapter declares no
order entry (`exec: None`), so the suite's order-entry checks skip by name and this directory
holds only what the market-data checks read, all of it on the `depth` channel. Every frame is
hand-built; nothing here is recorded from Monaco (decision 0009, `SYNTHETIC`).

- `continuity/depth.frames`: each `depth` Event names the `book_seq` of the frame before it
  (`prev_book_seq`), so the channel is declared `Continuity::PrevId`. The case marks, with
  `gap=<symbol>`, the frame whose `prev_book_seq` is past the `book_seq` held: on BTC/USDC and
  then on ETH/USDC, each gapping its own book alone. A frame that overlaps what was applied (its
  `prev_book_seq` at or below the `book_seq` held) is applied, and one at or below it ignored,
  neither a gap; a frame of a gapped book before its next snapshot is passed over.
- `no_exch_ts_synthesized/depth.frames`: a snapshot carries no venue time and is not tagged;
  each Event carries `timestamp_ms`, as every live `depth` frame does (an Event without it is
  refused), and is tagged `ts=<ns>` with it.
- `book_channels/depth.frames`: the `depth` channel shows public liquidity; each frame that
  pushes a level is tagged `public`.

No `continuity/longer_block/`: Monaco's frames are JSON, with no binary block. No
`legacy_symbols/`: no Java-era ticker rule is declared for Monaco (`SymbolError::NoRule`).
