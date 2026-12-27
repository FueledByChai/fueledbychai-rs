# GRVT conformance fixtures

The fixture directory the named conformance suite (`fbc_conformance::suite!`) is given for
fbc-venue-grvt, in `crates/venues/fbc-venue-grvt/tests/conformance.rs` (FBC-asng). What the fixtures
assume is `crates/venues/fbc-venue-grvt/tests/conformance/setup.rs`: the spec table discovery reads
from `fixtures/grvt/rest/` (BTC, ETH and DOGE against USDT) and a configuration at GRVT's testnet
origins. Every frame is hand-built, a copy of one in `fixtures/grvt/md/`, the answers with their id,
selector and first number set; nothing here is recorded from GRVT (decision 0009, `SYNTHETIC`).

A frame is read only once its subscription is answered, so each case starts with the answers. The
suite subscribes the book of the three markets, which the codec asks for as requests 1, 3 and 5,
each followed by its market's ticker.

- `continuity/v1.book.d.frames`: each change names the one before it (`prev_sequence_number`), so the
  stream is declared `Continuity::PrevId`. The case marks, with `gap=<symbol>`, the change that names
  one past the one held: on BTC and then on ETH, each gapping its own book alone. A repeated change
  is ignored, no gap; BTC's stream is then ended, asked for again and healed by its snapshot.
- `no_exch_ts_synthesized/v1.book.d.frames`: each stream frame carries `event_time` and is tagged
  `ts=<ns>` with it. An answer carries no time: the refusal of DOGE's book, not tagged, reports the
  feed refused with none.
- `book_channels/v1.book.d.frames`: the stream shows public orders; each frame that pushes a level is
  tagged `public`.
- `legacy_symbols/tickers.txt`: Java-era tickers, read by the Java library's rule.

GRVT declares no order entry (`exec: None`), so there is no case for an order-entry check.
