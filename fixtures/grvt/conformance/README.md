# GRVT conformance fixtures

The fixture directory the named conformance suite (`fbc_conformance::suite!`) is given for
fbc-venue-grvt, in `crates/venues/fbc-venue-grvt/tests/conformance.rs` (FBC-asng, and FBC-ry5q for
order entry). What the fixtures assume is `crates/venues/fbc-venue-grvt/tests/conformance/setup.rs`: the
spec table discovery reads from `fixtures/grvt/rest/` (BTC, ETH and DOGE against USDT), a configuration
with order entry on and every origin a loopback host's, and a codec whose private streams the setup's
bootstrap brings up. Every frame is hand-built; nothing here is recorded from GRVT (decision 0009,
`SYNTHETIC`).

Market data, each frame a copy of one in `fixtures/grvt/md/`, the answers with their id, selector and
first number set. A frame is read only once its subscription is answered, so each case starts with the answers. The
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

Order entry, each frame and answer one of `fixtures/grvt/private/`, a few with a value changed. A case's
stream frames are numbered from 1, as the bootstrap's answers announce, and a `resync` is answered by its
four reads in the order the codec asks them, the open orders, the positions, the order history and the fill
history, as requests 0xf0000003 to 0xf0000006:

- `signing_golden/`: the frame each of the setup's golden commands is written as, a copy of the one in
  `fixtures/grvt/exec/requests/`, which `oracle.py` there writes.
- `fee_sign/`: a maker fill GRVT paid a rebate on and taker fills that paid their fee.
- `liquidity_reported/`: a maker fill and taker fills.
- `position_signed/`: a long and a short, on the stream and in a resync.
- `decoder_deterministic/account.frames`: each private stream's rows, then a resync.
- `ids_roundtrip/java_era.txt`: client ids that are not ours.
- `restart_cid/resting.frames`: a resync that shows orders an earlier process placed.
- `reject_coverage/table.txt`: each refusal of an order GRVT documents and what it reads as, and which are
  left out and why. `tests/session.rs` reads it too, up to what the consumer's registry hears.

No `amend_ack/` and no `mixed_batch/`: the adapter declares no amend and no batch.
