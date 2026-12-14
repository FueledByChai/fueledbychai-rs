# QFEX trade-socket frames: stage two's crossing post-only and taker IOC

Recorded 2026-12-02 on QFEX production (the probe mode `production_probe`), from QFEX production, by the owner-run program `qfex_preprod_probe` (crates/fbc-examples, FBC-su9i and FBC-ou9g, slices of FBC-9sk2; decisions 0132 item 7, 0148 and 0151): each named account's crossing session, then its taker IOC session (the crossing session on primary then the taker IOC session on primary then the crossing session on subaccount then the taker IOC session on subaccount). The crossing session places one post-only GTC at the instrument's minimum size --cross-through-bps through the far touch (FBC-erp4), placed only once that account's drop test passed and an ACK in the run echoed one of our client ids byte for byte (decision 0148 item 2), to show how QFEX refuses a crossing post-only and whether that refusal echoes our client id. The taker IOC session places one limit IOC at the minimum size at the far touch, through it, for the taker fee's sign, the IOC's statuses and the order of its final order_response and its fill_response (FBC-tfxk), and flattens its fill through Exit with reducing limit IOCs (decision 0148 item 5). Each session cancels every order of ours by venue id before it stops. These are recorded frames, not synthetic ones: this directory carries no SYNTHETIC marker.

Each file is one frame QFEX sent on a session's trade socket, in the order received, named `<account>-the-crossing-session-<n>-<when>.json` or `<account>-the-taker-IOC-session-<n>-<when>.json` against the session's arm: `before-arm`, `in-window` or `after-window`, or `partial` for a partial capture.

Method: as the drop test's slice (`drop-production/`): the journal read back with every span the codec named blanked to `2`s, then scrubbed member by member as decision 0148 item 10 asks and 0151 item 7 reads it: each `symbol` becomes `22222222`; a top-level ack or err echo is otherwise as the codec's spans left it; in any other frame every number and every decimal string is zeroed, each `fee` kept as its sign alone, and every `id` and `*_id` member blanked to `2`s at its length. No frame we wrote is kept. Every file passed the privacy check's patterns before it was written, and scripts/privacy-check.sh then scanned the directory; the owner reads every file before committing this directory as `fixtures/qfex/exec-recorded/places-production/`, starting from the members the run found keeping a string value: aggressor_side; execution_type; margin_mode; order_origin; order_type; side; status; subscribed; tif; time_in_force; type.

## The run's report and evidence

`report.md` and `evidence.json` beside these frames are the run's report and evidence as the probe
wrote them, but for the run's time of day, withheld (below). `drop-production/` and
`pages-production/` hold the same two files, so each slice stands alone. Besides the frames, this
directory holds only this README and those two files; the run's journal stays with the owner. This
README is the probe's, word for word, with this section and the ones after it added (FBC-9sk2).

The run started on 2026-12-02 (UTC) and its report says "Result: complete": its journal's sink
dropped no record, no session's capture was partial, no stop came, and the run wrote no stop
marker.

On the owner's direction (FBC-9sk2), the run's start is given by its date alone: the probe wrote
its time of day, to the second, in `report.md`'s third line and in `evidence.json`'s `started`,
and it was cut from both after the run. With every `symbol` blanked to `22222222`, the run's
trades then cannot be found by their minute on QFEX's public trade history. Nothing else in
either file differs from what the probe wrote.

## What stage two showed

Stage two ran on the primary account, then on the subaccount, each after that account's drop
test had passed (`drop-production/`): a crossing session, then a taker IOC session. The run's
exact-echo gate was open, since an `ACK` earlier in the run had echoed one of our client ids
byte for byte (decision 0148 item 2). Each session armed, and each arm was answered by an ack
echoing it and reported `Accepted`.

- **How QFEX refused the crossing post-only: an `ACK`, then `CANCELLED`, and no fill.** On each
  account QFEX acknowledged the crossing post-only with an `order_response` `ACK` (type `ALO`,
  time in force `GTC`), 128 ms after the probe handed it to its session on the primary account
  and 130 ms on the subaccount (the report's times, which the bullet on how long `ACK` took
  explains), then ended it with an `order_response` `CANCELLED`, each echoing its client id byte
  for byte (`primary-the-crossing-session-019-in-window.json` and `-020-`,
  `subaccount-the-crossing-session-008-in-window.json` and `-009-`). No `fill_response` and no err
  came in either crossing session, and no status came before an order's `ACK` anywhere in the
  run. Each session's Stop then found no order of ours to cancel, and the session ended by a
  graceful close.
- **The taker IOC filled whole.** On each account the taker IOC, one limit IOC (type `LIMIT`,
  time in force `IOC`) at the instrument's minimum size through the far touch, came back as an
  `order_response` `ACK`, then an `order_response` `FILLED`, then one `fill_response`, each
  echoing its client id byte for byte (`primary-the-taker-IOC-session-019-in-window.json` to
  `-021-`, `subaccount-the-taker-IOC-session-008-in-window.json` to `-010-`): filled whole, its
  fills settled. Each `fill_response`'s `aggressor_side` is its `side`: the IOC took.
- **The taker fee's sign: paid, on each account.** Each taker `fill_response` keeps its `fee` as
  its sign alone, and it is `1`: positive, a fee we paid (decision 0004).
- **The final `order_response` came before the `fill_response` (FBC-tfxk).** On each account the
  taker IOC's final `order_response`, `FILLED`, came before its `fill_response`: the order
  FBC-tfxk asks about.
- **The flatten.** After the taker IOC's fill, while the session was open, no other order of
  ours was open, so no cancel was sent; the owner's Flatten put the market in Exit, and one
  flatten IOC was sent on each account, a limit IOC at the instrument's minimum size on the side
  that reduces the position. It filled whole, its fills settled, in the same three frames in the
  same order, its fee's sign `1`, paid (`primary-the-taker-IOC-session-023-in-window.json` to
  `-025-`, `subaccount-the-taker-IOC-session-012-in-window.json` to `-014-`). REST positions then
  read flat on a never-arming read that agreed with the registry, and the reads after each
  session showed every named account flat with no open order.
- **How long `ACK` took.** Across the run's sessions, the 12 post-only places were acknowledged
  from 109 ms to 161 ms after their sends, and the 4 other places, the two taker IOCs and the two
  flatten IOCs, from 613 ms to 624 ms, every one after the speed bump's 500 ms hold on a place
  that is not post-only. The run reads these on its journal's clock, from each `add_order`'s
  write to its `ACK`'s arrival. The time the report gives for a single order, here and in the
  other slices' READMEs, is the probe's own: its code (`stage.rs`) takes it from its handing the
  place to its session, before the session writes the `add_order`, to its seeing the order
  answered, after the `ACK` arrives, so it is no shorter than that order's time on the journal's
  clock. The frames and the evidence cannot show that order by order. They show that no single
  order's time is below the run-wide shortest, 109 ms, and that one, P3's 163 ms on the primary
  account, is above the run-wide longest, 161 ms.
- **Client ids and `add_order`.** Each of the 16 client ids the run sent was the format's full
  length, 36 characters, and every `ACK` (16), end (12) and fill (4) echoed its client id byte
  for byte. QFEX accepted `add_order` as encoded, with none of `take_profit`, `stop_loss` and
  `reduce_only` (FBC-blcw).
- **Trades and historic orders.** On each account the taker IOC's `get_user_trades` row carried
  `aggressor_side` and `side`, both ours, and each of the 2 rows naming an order of ours carried
  a `trade_id` a `fill_response` of ours carried, exactly. `GET /user/historic-orders` listed the
  taker IOC `FILLED` within 2 s of the read's start on the primary account and within 23 s on the
  subaccount, and its flatten IOC within 23 s on each.

What stage two did not measure, and why:

- **Whether a `get_user_trades` row's `side` is ours or the aggressor's.** On the taker IOC's row
  the two are the same, and no row of a maker fill of ours was read: the crossing post-only did
  not fill.
- **What kind of time a trade's `timestamp` is.** No row's `timestamp` was read: absent, or not
  a number.

`crates/venues/fbc-venue-qfex/tests/place_stages_production.rs` holds the sections from "The
run's report and evidence" on to the run's evidence and frames.
