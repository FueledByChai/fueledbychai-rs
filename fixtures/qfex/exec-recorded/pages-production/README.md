# QFEX trade-socket frames: stage three's pages

Recorded 2026-12-02 on QFEX production (the probe mode `production_probe`), from QFEX production, by the owner-run program `qfex_preprod_probe` (crates/fbc-examples, FBC-4plj, a slice of FBC-9sk2; decisions 0132 item 7, 0148 and 0151): each named account's stage-three session (the stage-three session on primary then the stage-three session on subaccount), placed only once that account's drop test passed and an ACK in the run echoed one of our client ids byte for byte (decision 0148 item 2). The session rests P1, P2 and P3, each one post-only GTC at the instrument's minimum size behind the touch, and cancels them by venue id, while the pager, a socket that never arms, asks for get_user_orders at a page size of 1 between them (decision 0132 item 5's evidence). These are recorded frames, not synthetic ones: this directory carries no SYNTHETIC marker.

Each `<account>-the-stage-three-session-<n>-<when>.json` file is one frame QFEX sent on the session's trade socket, in the order received, against the session's arm: `before-arm`, `in-window` or `after-window`, or `partial` for a partial capture. Each `<account>-the-pager-<n>.json` file is one page QFEX sent the pager, in the order read, from page 0 to the walk's last page; the report gives each page's size and offset.

Method: as the drop test's slice (`drop-production/`): each frame read with every span the adapter names blanked to `2`s, then scrubbed member by member as decision 0148 item 10 asks and 0151 item 7 reads it: each `symbol` becomes `22222222`; a top-level ack or err echo is otherwise as the codec's spans left it; in any other frame every number and every decimal string is zeroed, each `fee` kept as its sign alone, and every `id` and `*_id` member blanked to `2`s at its length. No frame we wrote is kept. Every file passed the privacy check's patterns before it was written, and scripts/privacy-check.sh then scanned the directory; the owner reads every file before committing this directory as `fixtures/qfex/exec-recorded/pages-production/`, starting from the members the run found keeping a string value: aggressor_side; execution_type; margin_mode; order_origin; order_type; side; status; subscribed; tif; time_in_force; type.

## The run's report and evidence

`report.md` and `evidence.json` beside these frames are the run's report and evidence as the probe
wrote them, but for the run's time of day, withheld (below). `drop-production/` and
`places-production/` hold the same two files, so each slice stands alone. Besides the frames and the
pages, this directory holds only this README and those two files; the run's journal stays with the
owner. This README is the probe's, word for word, with this section and the ones after it added
(FBC-9sk2). The probe's list above of the members keeping a string value is the whole run's
(`evidence.json`'s `kept_string_members`): this directory's frames and pages keep one only in
`margin_mode`, `order_origin`, `side`, `status`, `subscribed`, `time_in_force` and `type`.

The run started on 2026-12-02 (UTC) and its report says "Result: complete": its journal's sink
dropped no record, no session's capture was partial, no stop came, and the run wrote no stop
marker.

On the owner's direction (FBC-9sk2), the run's start is given by its date alone: the probe wrote
its time of day, to the second, in `report.md`'s third line and in `evidence.json`'s `started`,
and it was cut from both after the run. With every `symbol` blanked to `22222222`, the run's
trades then cannot be found by their minute on QFEX's public trade history. Nothing else in
either file differs from what the probe wrote.

## What stage three showed

Stage three ran on the primary account, then on the subaccount, each after that account's taker
IOC session (`places-production/`). On each, the session rested P1 and P2, then P3, each one
post-only GTC at the instrument's minimum size away from the touch, and cancelled P1, then P2
and P3, by venue id. Between them the pager, a second socket that never arms, read
`get_user_orders` at a page size of 1: `<account>-the-pager-01.json` to `-05.json` are its
pages, in the order read.

- **The places and cancels.** QFEX acknowledged P1, P2 and P3 with an `order_response` `ACK`
  echoing each client id byte for byte, 115, 117 and 163 ms after the probe handed each to its
  session on the primary account and 154, 145 and 113 ms on the subaccount, the report's times
  (`places-production/`'s README says how the probe takes them). It answered each cancel with an
  `order_response` `CANCELLED` echoing its order's client id byte for byte; each cancel's outcome
  was `Accepted` and its order was seen to end. Each session's frames hold those three `ACK`s,
  then those three `CANCELLED`s. The comparisons of the streams with never-arming reads after
  each place and cancel, and after the Stop's cancels, agreed, 7 on each account.
- **The pages list ours newest first.** Page 0 (`-01.json`), read while P1 and P2 were open,
  listed P2, the newer of the two. Page 1 (`-02.json`), read once P3 rested too, listed P2
  again, the second of three when the newest comes first.
- **The boundaries.** Pages 0 and 1 were full: each `all_orders_response` holds one order, its
  `status` `ACK`, and an empty `twaps`. After P1's cancel, with P2 and P3 open, pages 2 and 3
  (`-03.json`, `-04.json`) were short and empty: an offset past the open orders gives an empty
  page, not an error. On each account 5 pages were asked at a page size of 1, 5 read, 2 of them
  full. No page listed an order of ours the streams did not show open, an order not ours or a
  TWAP.
- **The walk.** After the last cancel, the walk from offset 0 read one page (`-05.json`), short
  and empty: its end.
- **`open_orders` against the pages.** On 20 of 20 of the run's whole reads of each account,
  REST's `open_orders` equalled the orders the read's page listed, but none of those reads had an
  order open: each was made before or after a session, none while P1 to P3 rested. Each
  session's resync agreed too: its `get_user_orders` pages listed no order, its
  `GET /user/positions` counted `open_orders` 0, and no resync read a full page.

What stage three did not measure, and why:

- **What `open_orders` counts while an order of ours rests.** None of the 20 whole reads the
  report counts on each account had an order open, so the report gives it as not shown; stage
  three's comparisons, some made while its orders rested, are not among those reads.
- **Stage three's orders on `GET /user/historic-orders`.** No historic-orders read follows stage
  three.

`crates/venues/fbc-venue-qfex/tests/place_stages_production.rs` holds the sections from "The
run's report and evidence" on to the run's evidence, frames and pages.
