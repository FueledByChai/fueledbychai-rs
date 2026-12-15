# QFEX conformance fixtures

The fixture directory the named conformance suite (`fbc_conformance::suite!`) is given for
fbc-venue-qfex in `crates/venues/fbc-venue-qfex/tests/conformance.rs` (FBC-jdj7), the suite run
on the QFEX factory under the pre-production probe (decisions 0132 item 6 and 0145 item 3). What
the fixtures assume (the spec table, configuration, synthetic credentials, golden commands,
bootstrap and stub answers) is `crates/venues/fbc-venue-qfex/tests/conformance/setup.rs`;
`crates/venues/fbc-venue-qfex/tests/ids.rs` reads `ids_roundtrip/` too, and
`crates/venues/fbc-venue-qfex/tests/unprobed.rs` runs the same suite on these fixtures with no
probe mode, through a factory of the test's own building the codec with no probe mode
(`QfexExec::unprobed`, FBC-aecm). Every frame and value is hand-built and made up; nothing here
is recorded from QFEX or from an account (decision 0009).
The order and fill frames take the members, in their order, that QFEX production sent the place
stages (`fixtures/qfex/exec-recorded/`), and the market-data frames the shape of
`fixtures/qfex/md/level2.json`. The instrument is a made-up `XMPL-USD`.

- `signing_golden/`: the exact frame of each golden command, an unsigned `add_order` (limit
  GTC, post-only GTC, limit IOC), `cancel_order` and `get_order`, QFEX signing no order frame
  (`SYNTHETIC` says where the values come from).
- `legacy_symbols/tickers.txt`: tickers in the common `BASE/QUOTE` form, read as perpetuals,
  made up: no Java-era QFEX ticker is kept.
- `ids_roundtrip/java_era.txt`: client ids in the shapes other systems send QFEX (a random
  UUID in either case, short hyphenated labels, the Java library's decimal millisecond
  counter), each of which must decode Unparseable under the crate's client-id format; every
  value is made up.
- `fee_sign/`: a taker `fill_response` whose fee is positive, paid, as the place stages' taker
  fills kept their fee's sign, and the same with a negative fee, a rebate. QFEX documents no
  rebate and the run captured none: the rebate case proves the sign convention alone.
- `position_signed/`: a `position_response` long and one short.
- `decoder_deterministic/orders.frames`: a post-only GTC's `ACK` and `CANCELLED` under one
  `request_id`, as a crossing one's are (decision 0177), a limit IOC's `ACK` and `FILLED`, and its
  fill.
- `restart_cid/resting.frames`: what a restarted process is shown of the suite's ids 1 to 8: a
  resync, its positions read answered flat over HTTP, then a `get_user_orders` page with our ids
  8 and 5 resting beside an order whose client id is not ours.
- `reject_coverage/table.txt`: each status QFEX's enums page describes as refusing a new order,
  with the kind the codec maps it to (`src/exec/private.rs`, `REJECTS`, which
  `tests/conformance.rs` holds the table to); the run captured no reject, so the list is the
  page's, read 2026-12-10. The table's header names the statuses it leaves out, and why
  (decision 0132 item 8).
- `book_channels/level2.frames` and `no_exch_ts_synthesized/level2.frames`: pulsed `level2`
  snapshots, which show the public book alone and each carry their time, and, in the second, an
  err refusing the subscription, whose refusal carries none. `continuity/` holds nothing: the
  `level2` book is windowed, so the check has nothing to chain.
