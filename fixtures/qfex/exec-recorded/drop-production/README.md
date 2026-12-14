# QFEX trade-socket frames: the drop test's sessions

Recorded 2026-12-02 on QFEX production (the probe mode `production_probe`), from QFEX production, by the owner-run program `qfex_preprod_probe` (crates/fbc-examples, FBC-23ch and FBC-77r8, slices of FBC-9sk2; decisions 0148 and 0151): both sessions of each named account's drop test of decision 0132 item 4 (drop session one on primary then drop session two on primary then drop session one on subaccount then drop session two on subaccount), on accounts named by the run's configuration, not listed by QFEX (decision 0144). Drop session one ends by a graceful close; drop session two by an abrupt drop, with no WebSocket close, so its frames end at the drop and its connection's end is taken as the next session's first record, or the journal's end. These are recorded frames, not synthetic ones: this directory carries no SYNTHETIC marker.

Each file is one frame QFEX sent on a session's trade socket, in the order received, named `<account>-<session>-<n>-<when>.json` against the session's arm: `before-arm`, `in-window` (from the arm's write to its own deadline or the connection's end) or `after-window`, or `partial` for a partial capture.

Method: the sessions' journal (decision 0006), read back with every span the codec named blanked to `2`s (decisions 0028 and 0122 item 3), then scrubbed member by member as decision 0148 item 10 asks and 0151 item 7 reads it: in every frame each `symbol` becomes `22222222`; a top-level ack or err echo is otherwise as the codec's spans left it; in any other frame every number and every decimal string is zeroed, each `fee` is kept as its sign alone (-1, 0 or 1), and every `id` and `*_id` member is blanked to `2`s at its length. No frame we wrote is kept. Every file passed the privacy check's patterns before it was written, and scripts/privacy-check.sh then scanned the directory. Those patterns know credential and address shapes only, so the owner reads every file before committing this directory as `fixtures/qfex/exec-recorded/drop-production/`, starting from the members the run found keeping a string value: margin_mode; order_origin; side; status; subscribed; time_in_force; type.

## The run's report and evidence

`report.md` and `evidence.json` beside these frames are the run's report and evidence as the probe
wrote them, but for the run's time of day, withheld (below). `places-production/` and
`pages-production/` hold the same two files, so each slice stands alone. Besides the frames, this
directory holds only this README and those two files; the run's journal stays with the owner. This
README is the probe's, word for word, with this section and the ones after it added (FBC-9sk2).

The run started on 2026-12-02 (UTC) and its report says "Result: complete": its journal's sink
dropped no record, no session's capture was partial, no stop came, and the run wrote no stop
marker. It found the stop marker an earlier run had written (its stop: `UnexpectedFill`) and
cleared it once every named account read clean, on the owner's declaration `--reconciled none`:
that neither a hand cancel nor a hand close was done (decision 0151 item 6), which the probe does
not check (decision 0148 item 9).

On the owner's direction (FBC-9sk2), the run's start is given by its date alone: the probe wrote
its time of day, to the second, in `report.md`'s third line and in `evidence.json`'s `started`,
and it was cut from both after the run. With every `symbol` blanked to `22222222`, the run's
trades then cannot be found by their minute on QFEX's public trade history. Nothing else in
either file differs from what the probe wrote.

## What the drop test showed

The drop test of decision 0132 item 4 ran on the primary account, then on the subaccount, each
named by the run's configuration (decision 0144). As in the report, X is drop session one's
order and Y drop session two's, each one post-only GTC at the instrument's minimum size, away
from the touch. An order's time to its `ACK` below is the report's, which the probe takes from its
handing the place to its session to its seeing the order answered, not on the journal's clock
(`places-production/`'s README says how the two differ).

- **The verdict.** The drop test passed on both accounts. After the drop, the reads listed
  neither X nor Y, no `get_user_trades` row named either, and `GET /user/historic-orders` listed
  both with `terminal_status` `CANCELLED`. Every read of the other named account stayed clean,
  and every read of a named account before and after each session showed it flat with no open
  order.
- **What answered each arm.** Each of the four sessions authenticated, had its three
  subscriptions (`order_responses`, `fills`, `positions`) confirmed and wrote the arm once.
  QFEX answered each arm with an ack echoing it, as in stage one's run (`arm-production/`), and
  each session reported the arm `Accepted`: `primary-drop-session-one-017-in-window.json`,
  `primary-drop-session-two-017-in-window.json`, `subaccount-drop-session-one-005-in-window.json`
  and `subaccount-drop-session-two-006-in-window.json`. No session received an err.
- **A graceful close cancelled X.** In drop session one QFEX acknowledged X with one
  `order_response`, status `ACK`, type `ALO` and time in force `GTC`
  (`primary-drop-session-one-019-in-window.json`,
  `subaccount-drop-session-one-007-in-window.json`), echoing its client id byte for byte,
  127 ms after the probe handed it to its session on the primary account and 114 ms on the
  subaccount. No cancel of ours was sent, and the session ended by a graceful close. The read
  after it no longer listed X, the account read flat, and X's trades since its send were read
  whole with no row, so the graceful close cancelled X on both accounts (decision 0132 item 4).
  No frame shows that cancel: the session's last frame, after X's `ACK`, is a
  `position_response`, and the read before drop session two found X no longer open.
- **The abrupt drop cancelled Y.** In drop session two QFEX acknowledged Y as it had X
  (`primary-drop-session-two-019-in-window.json`,
  `subaccount-drop-session-two-008-in-window.json`), 110 ms after the probe handed it to its
  session on the primary account and 121 ms on the subaccount. The read before the drop listed Y
  and not X, and Y was open as the connection dropped, with no WebSocket close. The first read
  after the drop already listed neither: it ended 1681 ms after it began on the primary account
  and 1412 ms on the subaccount. No trades row named X or Y, and `GET /user/historic-orders`
  listed Y `CANCELLED`, so the drop's cancel took Y on both accounts. No `CANCELLED` of X or Y
  came on any drop session's socket: drop session two's frames end at the drop, Y's `ACK`
  followed by a `position_response`.
- **How long historic orders took (FBC-wwoo).** `GET /user/historic-orders` listed X within
  3 s and Y within 23 s of the read's start on the primary account, after 4 reads made after
  the first, and both within 53 s on the subaccount, after 10.
- **A trades row's members.** The `get_user_trades` rows QFEX listed on the primary account
  carried `aggressor_side`, `fee`, `order_id`, `order_type`, `price`, `quantity`, `side`,
  `symbol`, `tif` and `trade_id`. None was a trade since X's send: QFEX lists earlier trades
  whatever `start_ts` says, and the probe counts none of them (FBC-qc6y). No row was read on the
  subaccount.

What the drop test did not measure, and why:

- **Whether enabling cancel-on-disconnect cancels open orders, and whether QFEX reports it.** No
  order of ours was open when drop session two armed: the graceful close had already cancelled X.
- **The drop's reach over X, an order of an earlier connection.** For the same reason: the read
  before the drop did not list X.
- **An order placed through another live connection after the arm, and whether an arm or a drop
  cancels another account's orders.** No order of ours rests on another account while a session
  runs, as the report's last paragraph says.

`crates/venues/fbc-venue-qfex/tests/place_stages_production.rs` holds the sections from "The
run's report and evidence" on to the run's evidence and frames.
