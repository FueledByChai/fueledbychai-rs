# Monaco conformance fixtures

The fixture directory the named conformance suite (`fbc_conformance::suite!`) is given for
fbc-venue-monaco, in `crates/venues/fbc-venue-monaco/tests/conformance.rs` (FBC-e25h, and
FBC-rpu3 for order entry). What the fixtures assume is
`crates/venues/fbc-venue-monaco/tests/conformance/setup.rs`: the spec table discovery reads
from `fixtures/monaco/rest/` (BTC/USDC, ETH/USDC and DOGE/USDC), a configuration with order
entry on at Monaco's testnet origins, and a codec signed in with the synthetic seed of
`fixtures/monaco/signing/`. Every frame and answer is hand-built; nothing here is recorded from
Monaco (decision 0009, `SYNTHETIC`).

Market data, on the `depth` channel:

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

Order entry, each frame and answer one of `fixtures/monaco/private/` or
`fixtures/monaco/exec/replies/`, a few with a value changed:

- `signing_golden/`: each request the setup's golden commands are written as, in the form decision
  0189 gives. `oracle.py` there wrote them, with Python's standard library alone, on 2026-12-22 with
  Python 3.9.6: `python3 -I fixtures/monaco/conformance/signing_golden/oracle.py`. Run again it
  writes the same files. The session's key and the signature are blanked there, as the journal
  keeps them, so the signature's bytes are held by `fixtures/monaco/exec/requests/` instead.
- `fee_sign/`: a maker fill Monaco paid a rebate on and a taker fill that paid its fee.
- `liquidity_reported/`: a maker fill and a taker fill.
- `position_signed/`: a long and a short, on the stream and in a resync.
- `decoder_deterministic/account.frames`: each kind of private frame, then a resync.
- `ids_roundtrip/java_era.txt`: client ids that are not ours.
- `restart_cid/resting.frames`: a resync that shows orders an earlier process placed.
- `reject_coverage/table.txt`: each refusal of an order Monaco documents and what it reads as, and
  which are left out and why.

No `amend_ack/` and no `mixed_batch/`: the adapter declares no amend and no batch.
No `continuity/longer_block/`: Monaco's frames are JSON, with no binary block. No
`legacy_symbols/`: no Java-era ticker rule is declared for Monaco (`SymbolError::NoRule`).
