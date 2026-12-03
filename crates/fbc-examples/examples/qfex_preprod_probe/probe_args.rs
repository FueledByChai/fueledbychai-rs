//! qfex_preprod_probe's command line, parsed by hand (no argument-parsing dependency). No value
//! typed is ever echoed: a key pasted into the wrong flag would be printed.
//!
//! `--place-stages` (FBC-c6kw, the first slice of FBC-9sk2) parses into [`Places`] beside the
//! [`Options`] every run takes ([`Parsed::Places`]): the place stages' flags, each refused before
//! anything connects, naming the flag and never its value (decisions 0113 and 0148 item 7, and
//! 0151 items 1 and 4).
//!
//! `--trades-by-order` (FBC-cz6w) parses into [`Parsed::ByOrder`]: the trades-by-order step, on
//! production alone and refused beside `--arm`, `--place-stages` and `--hold-secs`, naming each
//! (decision 0164 item 11).

use std::ffi::OsString;
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

use fbc_core::Side;
use fbc_runtime::{ProxyConfig, RateUserKey};
use fbc_venue_qfex::exec::AUTH_DEADLINE;
use fbc_venue_qfex::probe::{
    Environment, PREPROD_MDS, PREPROD_PROBE, PREPROD_REST, PREPROD_TRADE, PRODUCTION_MDS,
    PRODUCTION_PROBE, PRODUCTION_REST, PRODUCTION_TRADE,
};
use rust_decimal::Decimal;

use crate::auth_qfex::{Armed, PUBLIC_VAR, SECRET_VAR, SUB_ID_VAR, SUB_PUBLIC_VAR, SUB_SECRET_VAR};
use crate::by_order::{self, ByOrder};
use crate::ledger::{self, Bounds, MAX_AGE_S, MAX_ENTRIES, MAX_FLATTEN_ATTEMPTS, MAX_SPAN_S};
use crate::testnet;

/// The provider user a run's rate limiter counts for: one user, its accounts sharing QFEX's
/// buckets (decision 0123). The program's own numbering: a process probes one user.
pub const USER: RateUserKey = RateUserKey::new(1);

/// The probe codec's resync deadline, which each session's configuration gives it as
/// `qfex.exec.resync_timeout`: a resync not ended by then ends the epoch (decision 0132 item 5).
pub const RESYNC_TIMEOUT: Duration = Duration::from_secs(30);

/// The help text `--help` prints.
pub fn usage() -> String {
    let resync = RESYNC_TIMEOUT.as_secs();
    let max_by_order = by_order::MAX_ORDERS;
    format!(
        "\
qfex_preprod_probe: stage one of the QFEX probe (decision 0132 item 7, FBC-l931): on QFEX's
PRE-PRODUCTION environment, or with --production on QFEX PRODUCTION (decision 0143), an
owner-assisted run that arms cancel-on-disconnect once per account and records what answers
the arm: on pre-production a declared testnet run (decision 0067), on production with no such
declaration (decision 0143). A stage-one run places nothing and sends no command but each
session's arm, its resync's reads (one GET /user/positions and get_user_orders pages, decision
0132 item 5) and the probe's own reads. With --hold-secs it first holds one trade connection
that never arms (the liveness hold, decision 0146, FBC-39ks), and a run may hold without arming
at all.

With --place-stages (FBC-c6kw, FBC-23ch, FBC-77r8, FBC-su9i, FBC-ou9g and FBC-4plj, slices of
FBC-9sk2; decisions 0148 and 0151) it runs the place stages' preflight, then decision 0132 item 4's
drop test on each named account in turn, then stage two's crossing post-only and taker IOC and
stage three's pages on each in turn (decision 0132 item 7): on production alone (--production;
0151 item 1), on QFEX production's own origins, or, for a test stub, every origin (trade, REST
and MDS) a loopback address, as the adapter's probe guard admits them (decision 0143 item 2). It
prints a CAPS line with the environment and both caps first, before any request; runs the hold
first, alone, when --hold-secs is given; reads the instrument --symbol names from this run's
GET /refdata on the guarded REST origin, refusing one that is not listed, not trading, or that
does not list both a post-only GTC and a limit IOC (decision 0148 item 4); holds
--ledger-max-entries above each place registry's fill ceiling (0151 item 3); opens the MDS touch
(bbo) on the guarded MDS origin and refuses a touch older than --touch-max-age-ms, a crossed or
locked one, or one from before the MDS connection's current epoch;
and refuses either cap below three of the instrument's minimum size at the touch.

Each account's drop test starts only once the one before ended with no stop. Drop session one:
every named account read clean, the account's own read also reading its trades, whose trade ids the
reads after the session leave out (QFEX answers an account's earlier trades whatever start_ts
says), the account's drop registry built (CodProbeRun::owner_supervised_places on its one market,
its CancelOnlyTrip given to the journal before any market arms, decision 0139) and seeded flat
(decision 0148 item 3); one session that arms cancel-on-disconnect, its arm accepted and its resync
applied; Start under the market lease; X, one post-only GTC at the instrument's minimum size
--away-bps behind the touch, its client id minted under the run's namespace lease, as an fbc-oms
authorization (until an ACK echoes our client id, a session places at most one post-only GTC far
from the touch, decision 0132 item 7); X's ACK or its deadline; the streams compared with
never-arming reads at --read-interval-ms, at most 10 within --agree-wait-ms, every frame charged to
the shared limiter first; a graceful close; then the read of every named account and of X and its
trades. Drop session two: every named account read again, X alone admitted, as one open order on
its symbol (decision 0132 item 7, 0144 item 4); a session on the same registry, seeded nothing, its
arm accepted (a CANCELLED of X in the arm's window recorded); Y, placed as X was; Y's ACK or its
deadline; one never-arming read before the drop; then the abrupt drop of its connection, with no
WebSocket close. From the first arm to the last read nothing cancels X or Y, nothing reconnects and
no later arm is sent. After the drop: reads of the account at --read-interval-ms until X and Y are
absent or --agree-wait-ms ends, then the trades since X's send (each row naming X or Y, or new
since the read before drop session one) and GET /user/historic-orders from 600 s before X's send,
never past the latest 1000 orders QFEX keeps (a refused page's title and detail printed, ids
blanked), and, once those reads show X and Y absent, the account flat and no other order, read
again every 5 s until it lists X and Y or --history-wait-ms from its start ends, since QFEX's
history lags its cancels, each order's lag kept as a fence met; the account's verdict, judged in
this run and never carried to another, passes only when X and Y are absent, named by no trades row
and listed by historic-orders (decision 0132 item 4, 0151 item 13); then the read of every named
account. A failed verdict, an arm-time cancel of X QFEX did not report, or a fill of X or Y the
reads show (the position yours, 0151 item 9) stops the run, so nothing more is placed on that
account or any other. With no stop, stage two follows.

Stage two (FBC-su9i) is judged on this run alone, in memory: its exact-echo gate opens only once an
order_response ACK in this run echoed one of our client ids byte for byte (decision 0148 item 2; an
upper-cased or escaped one keeps it shut, and an ack or err echo of an add_order never opens it; an
ACK whose client id is absent, null or empty names no order of ours, so it stops the run in drop
session one, StrayOrder, before the gate is judged: 0151 item 13). Shut, every account's drop test
still runs and the run then ends NoEcho, which is not a fault and writes no stop marker. Open, each
named account whose drop test passed in this run in turn: every named account read clean, its cross
registry built, tripped and seeded flat; one session armed, resynced and Started; then, only while
no registry of the run holds another order of ours open, in flight or Unknown and no named account's
read shows one (decision 0148 item 6, X and Y counted ended only on 0151 item 5's three reads after
the drop), one post-only GTC at the instrument's minimum size --cross-through-bps through the far
touch (above the ask for a buy, below the bid for a sell), to show how QFEX refuses it (CANCELLED, a
status the adapter does not map, or an err echo, each recorded); its end or its deadline
(--rpc-timeout-ms), a place never answered, or refused by a status the adapter does not map or by an
err echo, ending Unknown, never resent and counted resting (decision 0005); the streams compared
with the reads; then every order of ours cancelled by venue id before the session stops, and the
read of every named account. A fill of it is flattened (below) and stops the run (UnexpectedFill),
the report telling it by the fill's aggressor_side: our side, it crossed and traded as a taker; the
other side, it rested, not crossing on arrival, and filled as a maker; absent or unreadable, not
known (FBC-erp4); an order of ours still resting after the session, read or counted resting, an
Unknown place included, stops it too (LeftResting), as does a named account that cannot be read
after it. With no stop the account's taker IOC session follows, before the next account's crossing
session (FBC-ou9g): every named account read clean, its take registry built, tripped and seeded
flat; one session armed, resynced and Started; then, only while no other order of ours is open, in
flight or Unknown on any registry or named account's read, one limit IOC at the instrument's minimum
size at the far touch, through it, its fill expected; its end with its fills settled, or its
deadline, never resent; the streams compared with the reads. Filled, it is flattened (below) while
its session is open, and once flat the run goes on; expired unfilled, it is recorded and flattens
nothing; left open with a fill, as the adapter decodes QFEX's IOC_PARTIALLY_FILLED with a remainder,
it stops the run not flat with no flatten (IocRemainder; 0151 item 8, until FBC-jdj7); ended with
fills its order events state that had not all reached the session by its deadline, it stops the run
not flat with no flatten too (IocUnsettled), since the flatten judges the registry's position, which
is then not QFEX's. Then every order of ours cancelled by venue id before the session stops, and the
read of every named account, as after a crossing session. With no stop the account's stage three
follows (FBC-4plj): every named account read clean, its pages registry built, tripped and seeded
flat; one session armed, resynced and Started; P1 and P2, each one post-only GTC at the instrument's
minimum size --away-bps behind the touch, then P3, then P1's cancel, then P2's and P3's, by venue
id, each place and cancel compared with the reads; beside it a pager, a second socket that never
arms, asks for get_user_orders at a page size of 1, every frame charged to the shared limiter
first: page 0 after P1 and P2, page 1 after P3, pages 2 and 3 after P1's cancel, then every page
from offset 0 until a short one, each recorded with its size and offset. A provider rate refusal on
the pager stops the run (RateRefused(Pager)); a fill of a stage-three order is flattened (below) and
stops it (UnexpectedFill). Then every order of ours cancelled by venue id before the session stops,
and the read of every named account. After a taker IOC session that did not stop the run, the taker
IOC's and its flatten IOCs' get_user_trades rows since its send and GET /user/historic-orders are
read on a socket that never arms, for the trade items below, the rows judged being those naming one
of them or new since the account's read before the session, which reads its trades too. With no
stop the run ends after the last account's stage three. The report answers decision 0132's list for
each named account, each item in words or as fences met, from what the run showed, and not measured
where it did not: what answers an arm, whether enabling cancels open orders and whether QFEX
reports it, the drop test, whether a graceful close cancels, whether the other named accounts
stayed clean, the client ids' full length, how long ACK takes for post-only and other places
against the speed bump's hold, what historic-orders shows of each order of ours that ended, what
kind of time a trade's timestamp is and whether its trade_id is the fills channel's, which side
field a trades row carries, how the pages behave at their boundaries, what open_orders counts, the
lag between the streams and the reads, each resync against REST's open_orders and its full pages,
any trades row naming an order the codec did not place, the refusals by session and read socket,
and the fill ledgers. It also gives the characters our client ids exercised (the rest not
measured), whether QFEX accepted add_order as encoded, whether ACK, rejects and fills echo our
client id exactly, which statuses are rejects and ends, how each crossing post-only was refused,
and, of each taker IOC, how it came back, the taker fee's sign (paid, zero or received; no amount)
and the order of its final order_response and its fill_response (FBC-tfxk); and what the run
declares and leaves you: the key qfex.exec.production_places = probe_place_stages, the CodProbeRun
declarations, the fences met (never their values), --sole-trader and your confirmations as
unchecked, and every hand action (the --reconciled declaration, and any hand cancel or hand close
the run leaves).

Each stop decisions 0132 item 7 and 0148 item 8 name stops the run by name, with the read of every
named account after it, the report and the stop marker: an order event or fill of ours without our
client id, an order_response naming no order of ours (0151 item 13), a replayed fill refused for its
time, a resync that disagrees or leaves a fill unsettled, a provider rate refusal on the session, a
read socket or REST, a read showing an order or a position the streams did not, an unplanned end of
the connection, the span bound, a fill of X, Y or the crossing post-only, a taker IOC left open with
a fill or with its fills unsettled, a position not flat, an order left resting, and Ctrl-C. In a
drop session only Ctrl-C and a fill of ours cancel (0151 item 2): Kill, every order of ours
cancelled by venue id, a wait of up to --rpc-timeout-ms for each to end (a second Ctrl-C meanwhile
recorded), the market disarmed, then a graceful close; cancels held by a provider rate refusal or
refused locally end it by a graceful close too (0151 item 11). Every other stop sends no cancel and
ends the session by a graceful close. A crossing or taker IOC session also cancels every order of
ours by venue id before it stops, at every stop, Ctrl-C and its span bound included, and once it ran
its course (decision 0132 item 7, 0148 item 8); its span bound is met one --rpc-timeout-ms early, so
its cancels begin before it; and cancels held by a provider rate refusal or refused locally end it
by the abrupt drop, since its account's drop test passed in this run (0151 item 11).

A fill of ours (X's, Y's, the crossing post-only's or the taker IOC's) other than a flatten IOC's is
flattened while its session is still open, before its Stop (FBC-ou9g; decision 0148 item 5, 0151
item 9): every other order of ours on the market cancelled by venue id and seen to end, else no
flatten IOC (Flatten(NotEnded)); the owner's Flatten, into Exit; then, while the account's one
budget of --flatten-attempts across its registries lasts, and only while no registry of the run and
no named account's read shows another order of ours open, in flight or Unknown (decision 0148 item
6), one limit IOC at the instrument's minimum size on the side that reduces the position, classified
reducing with no reduce-only flag, priced at most --flatten-cap-bps through the touch it crosses,
read just before it, as an fbc-oms authorization judged by Exit and both caps; its end with its
fills settled, or its deadline (an Unknown one never resent); the streams compared with a
never-arming read; the position read again from the registry. A read agreeing with the registry's
flat position shows REST positions flat. A residual below the minimum size, a refusal (of the
owner's Flatten, by fbc-oms, by the session or by an err echoing the IOC, or no client id minted for
it), no price on the grid within the cap, the budget used up, a flatten IOC whose fills had not all
reached the session by its deadline, or no fresh and uncrossed touch to price one from stops the run
not flat, Flatten(BelowMinimum), Flatten(Refused), Flatten(Capped), Flatten(UsedUp),
Flatten(Unsettled) or Flatten(NoTouch), the position yours; Ctrl-C meanwhile is recorded and ends
nothing. The run then stops on the fill, or on the flatten's own stop; the taker IOC's fill is
expected, so once flat it stops nothing. A fill seen only when no session is open stops the run not
flat, the position yours (0151 item 9).

Before anything connects, a place-stage run opens its lease directory (0151 items 1 and 6): it
tags the directory production on its first use and refuses one tagged for another environment;
it refuses to start while a stop marker an earlier place-stage run wrote is in it or in
production's default lease directory, unless --reconciled is given, and refuses --reconciled
when there is none; and it takes the client-id namespace's lease there for the run, refused
while another run holds it, beside the high-water mark its ids are minted above. With
--reconciled it reads every named account after the preflight and clears the marker only if
every read is clean; the declaration is the owner's, which the probe does not check. A run that
stops (any stop but NoEcho, each named in its report) writes a marker with the stop's name and
its start time. In a place-stage run Ctrl-C outside the hold's connection never ends the
program: a press from the hold's first read to its last, its connecting included, is the hold's
(below), and a press during the preflight, the reads, a drop session, a crossing session or a
session's stop's cancels stops the run, Interrupted, and its report and its marker are written;
between the drop test's sessions it stops the run once the reads under way end, X still resting
reported for your hand cancel; in a drop session or a crossing session it cancels by venue id
first.

Before anything connects it refuses any origin but the environment's own (or, for a test stub,
all of them loopback addresses): without --production, a production origin is refused; with it,
a pre-production one. It also refuses an account decision 0122 refuses, missing or empty
credentials, a SOCKS5 proxy with loopback origins, and a missing or unaccepted --registry-span,
--ledger-max-age or --ledger-max-entries: fill-ledger bounds that cannot outlast a registry's
sessions and fills (decision 0132 item 5). Then, before each session, it reads the accounts its
configuration names: the primary account, and the subaccount {SUB_ID_VAR} names when it is set
(GET /user/positions, and get_user_orders on a trade socket that never arms). A session starts
only when every one of them holds no open order (none on the page, none counted by REST) and a
flat position. It sends no GET /user/subaccounts (decision 0144), and never reads, arms or
places on a subaccount the configuration does not name. Every run, whether or not such a
subaccount exists, rests on the owner's steps of decision 0159 items 2 to 5, which the probe
cannot check and the examples' README gives in full. Before the run the owner lets any deposit,
withdrawal or transfer pending into or out of such a subaccount settle, then stops every client
of every account of the user, a read-only one included, and anything that would start one; in
QFEX's app cancels every open order, TWAP and stop order (take-profit and stop-loss included) on
every account of the user, and only then closes every position; checks there that no account
shows any of them and that nothing is pending into or out of such a subaccount, anything shown
but a position the app will not close sending the owner back to the first step, and a position
the app will not close keeping every run from starting until it is gone; then closes that
session, noting when it closed (the check's time), and starts the run at least 60 s after the
check's time. From that stopping until the owner's look after the run (the window) each such
subaccount stays idle: no program or API client connects to it, a read-only one included, no
transfer, deposit or withdrawal moves funds into or out of it, and no app session acts on it but
that clearing; from the check on it also stays empty, holding no position and no open order,
TWAP or stop order; and no client but the probe connects to any account of the user. A run that
arms (stage one with --arm, or the place stages) goes through a SOCKS5 proxy (--socks5) whose
connections to QFEX leave from a host the owner controls, other than the probe's; after the run,
once that host can reach QFEX, the owner stops the proxy there (for an SSH tunnel, whose SOCKS
port is on the probe's host, the tunnel's session on the far host, not only its client) and
starts it again, before the hand actions. After a run that armed with no such proxy, no hand
action follows, and the window stays open, each such subaccount empty and idle, until a decision
record decides. The hand actions, on the named accounts alone, cancel every open order, TWAP or
stop order they show, then close their positions; once those cancels are seen ended and at least
60 s after the last app session since the run closed, where decision 0159 item 5 asks for it,
the owner makes the probe's read, one run that only holds (--hold-secs 5, with neither --arm nor
--place-stages) on the same configuration, for which the window's first step holds and the hand
actions stand for its clearing and check, and which is no run for the hand actions or for what
would show decision 0159 wrong; a position decision 0159 item 5 holds back for that read is
closed only after it; last, the owner looks in QFEX's app at each such subaccount's history
since the check's time. If that look shows an order, TWAP or stop order placed, triggered or
cancelled, a trade, a position, or a transfer, deposit or withdrawal, no further run is made
until a decision record decides. {SUB_ID_VAR} must name a subaccount, never the primary account.
Each session arms once and resyncs. Once the arm has its outcome (its answer, or Unknown at its
deadline) and the resync has ended, or at the connection's end, --session-wait or its registry's
span bound, the program stops it, through its stop control, with no second connection attempt.
The sessions run one after the other, so no two of the probe's arms are ever in flight at once,
and no other connection of the user arms meanwhile, since none connects (decision 0159 item 2).

The liveness hold (decision 0146), before any session and while no other connection of the
probe is open, reads the named accounts as before a session, then opens one trade connection on
the --hold-account: it sends its authentication and the three subscriptions a session sends,
then nothing but the pongs and the close reply the WebSocket layer writes to each server ping
and server close, and never arms, places, cancels or reads. Each frame it writes, and each such
reply, is charged to the run's shared rate limiter as a session's is. It records each ping, pong
and close it receives with its time since the connection opened, and counts its data frames by
kind, keeping none; an order or fill frame on it is reported and stops the probe. It ends at
--hold-secs, at Ctrl-C, at a server close, at the connection's end or at a refusal (its
authentication refused, an err frame, or a subscription unconfirmed at QFEX's 60 s deadline),
with no reconnection. Once its connection is over, whatever ended it, the named accounts are
read again, and the report gives both reads. Ctrl-C is the hold's from its connection's opening
until its close and the read of the echo are over: before the hold ended it ends the hold, and
while the hold closes it is recorded; either stops a run that also arms, so no session starts.
Ctrl-C at any other time ends the program at once, writing no report, as it always has, except
in a place-stage run. There Ctrl-C from the hold's first read to its last stops the run before its
preflight, with its report and no stop marker: one before the connection opens keeps it from
opening, and one during the reads after it lets them end first. Ctrl-C at any other time stops
it with its report (above). A run that holds needs no
--arm, and one with neither --arm nor --place-stages takes no --registry-span, --ledger-max-age
or --ledger-max-entries.

To hold on QFEX production (decision 0146 item 1), with no session:

  cargo run -p fbc-examples --example qfex_preprod_probe -- --production \\
      --evidence-dir /abs/new/dir --hold-secs <S> --socks5 <HOST:PORT>

Two conditions of such a run, which the probe cannot check and its report states (decision 0146
item 3, as decision 0159 item 8 reads it): the owner's steps of decision 0159 items 2 to 5
above, and, in place of decision 0146 item 3's assertion, that nothing but the probe connects to
or trades on any account of the user from the first read to the last. Read report.md before
committing it, beside a README of your own, under fixtures/qfex/exec-recorded/hold-production/
(hold/ for pre-production); no frame is committed. A run that only holds made as decision 0159
item 5's read measures no liveness, and its report is not committed.

With --trades-by-order (FBC-cz6w, decision 0164 item 11), on production alone (--production) and
as a run of its own, beside no --arm, --place-stages or --hold-secs, so nothing in it arms or
places, it makes the read-only capture decision 0164 item 11 asks for before FBC-cnyh's record
may admit the codec's per-order trades read on production. After the reads of every named account
as before a session, on each named account in turn, one trade socket sends its authentication and
then get_user_trades pages alone (no arm, subscription, place or cancel): the account's whole
trade history from start_ts 0 at --page-size, as the read before a session reads it (cut at 60 s,
or at a full page repeating the page before it), each order it names kept in memory up to N; for
each kept order, decision 0164 item 5's request,
{{\"type\":\"get_user_trades\",\"params\":{{\"limit\":L,\"offset\":O,\"order_id\":\"V\"}}}},
its body the adapter's user_trades_by_order_body, first at --page-size, then at a page size of 1,
each paged by offset to a short page, a full page that gave no new row, or the order's rows and one
page more; then one page asked for an id the run made and never placed. Every frame is charged to
the shared limiter first, and one without room is not sent; a provider rate refusal or Ctrl-C
stops the step and the run; any other answer that is no page ends that read alone, and a page not
answered ends the account's reads. Then every named account is read again. Its report and
evidence give counts alone, never an id, price, size or amount: the rows naming another order on
a page asked by order_id, whether each order's trade ids equal those the whole read listed,
whether each next offset at a page size of 1 gave a new row, whether the never-placed id gave an
empty page, the envelope and the most rows one page gave beside its limit. It writes no frame and
no fixture. Its two conditions are the hold's, its second read from the first read before the step
to the last after it. Ctrl-C from the step's first socket until its last closed is the step's; at
any other time it ends the program at once, writing no report.

  cargo run -p fbc-examples --example qfex_preprod_probe -- --production \\
      --evidence-dir /abs/new/dir --trades-by-order <N> --socks5 <HOST:PORT>

Read report.md and evidence.json before committing them, beside a README of your own, under
fixtures/qfex/exec-recorded/trades-by-order-production/ (FBC-0hkx).

Usage: cargo run -p fbc-examples --example qfex_preprod_probe -- [OPTIONS]

Options:
  --production             run on QFEX PRODUCTION: the adapter's production_probe mode, the
                           production origins as the defaults, and registries built with no
                           testnet declaration (decision 0143); without it, {PREPROD_PROBE} on
                           pre-production
  --evidence-dir <DIR>     required: an absolute path, empty or not there, where the run writes
                           report.md, evidence.json, its journal (journal/) and the scrubbed
                           fixtures (fixtures/, to commit as fixtures/qfex/exec-recorded/arm/,
                           or as fixtures/qfex/exec-recorded/arm-production/ with --production);
                           a run that only holds writes no frame, and its report.md is committed
                           under fixtures/qfex/exec-recorded/hold/, or hold-production/ with
                           --production, beside the owner's README (decision 0146 item 6); a
                           place-stage run writes its scrubbed slice into drop-production/, to
                           commit as fixtures/qfex/exec-recorded/drop-production/ once every
                           file is read (0151 item 7), and stage two's crossing sessions' frames
                           into places-production/, to commit as
                           fixtures/qfex/exec-recorded/places-production/, and stage three's
                           sessions' frames and the pagers' pages into pages-production/, to
                           commit as fixtures/qfex/exec-recorded/pages-production/
  --arm <ACCOUNT>          once or twice, in run order: primary, or subaccount (the one
                           {SUB_ID_VAR} names); required unless --hold-secs is given, or
                           --place-stages, which refuses it
  --hold-secs <S>          hold one trade connection that never arms for S whole seconds from
                           its opening, 1 to {MAX_HOLD_S} (a day), before any session (decision
                           0146); no default: without it there is no hold, and a run with
                           none of it, --arm and --place-stages is refused
  --hold-account <ACCOUNT> the account the hold authenticates as: primary (the default with
                           --hold-secs), or subaccount (the one {SUB_ID_VAR} names)
  --trades-by-order <N>    the read-only capture of decision 0164 item 11 (above): each named
                           account's trades read by order_id for up to N orders of its whole
                           history, 1 to {max_by_order}; no default; with --production alone, and
                           refused with --arm, --place-stages or --hold-secs, or given twice
  --rpc-timeout-ms <MS>    the arm's deadline, its window of capture: 501 to 60000 (default
                           10000); it must exceed QFEX's 500 ms speed bump
  --page-size <N>          the get_user_orders page each read asks for, 1 to 1000 (default 1000);
                           also each session's qfex.exec.page_size and the trades-by-order step's
                           configured page size
  --read-wait-ms <MS>      how long each read waits for its answer, 1 to 120000 (default 10000)
  --connect-wait-ms <MS>   how long a connection may take to open, 1 to 120000 (default 10000)
  --session-wait <S>       the longest one session runs before the program stops it, up to 3600
                           (default 120); longer than --connect-wait-ms, QFEX's 60 s
                           authentication deadline and the longer of --rpc-timeout-ms and the
                           resync's {resync} s deadline together, so the program never stops a
                           session while its arm or its resync is in flight
  --registry-span <S>      required with --arm, no default, refused without it or
                           --place-stages: the longest from a registry's first session's start
                           to its last session's end, 1 to {MAX_SPAN_S}; a session that
                           reaches it is stopped. Longer than --connect-wait-ms, QFEX's 60 s
                           authentication deadline and the longer of --rpc-timeout-ms and the
                           resync's {resync} s deadline together, as --session-wait is. Stage
                           one gives each session its own registry
  --ledger-max-age <S>     required with --arm, no default, refused without it or
                           --place-stages: how long each registry's fill ledger keeps a fill,
                           1 to {MAX_AGE_S}; longer than --registry-span (decision 0132 item 5)
  --ledger-max-entries <N> required with --arm, no default, refused without it or
                           --place-stages: the most fills it keeps, 1 to {MAX_ENTRIES}; above
                           the fill ceiling, every order a registry's sessions may place at its
                           largest size in size steps (stage one places nothing: 0)
                           With --place-stages the three are required too, --registry-span is
                           at most 3600 (decision 0148 item 7) and longer than the drop test's
                           two sessions, each --connect-wait-ms, QFEX's 60 s authentication
                           deadline, the longer of --rpc-timeout-ms and the resync's {resync} s
                           deadline and --agree-wait-ms, and the reads of every named account
                           between them, each --read-wait-ms (0151 item 3)
  --place-stages           the place stages' preflight, drop tests, stage two's crossing
                           post-only and taker IOC, and stage three's pages (above): refused
                           with --arm, and without --production; needs every flag below, each
                           of which it alone takes
  --symbol <SYMBOL>        required: the venue symbol traded, at most 32 ASCII letters, digits
                           and punctuation; never written to the report, the evidence or a
                           fixture
  --side <SIDE>            required, buy or sell, no default: the side of every place but a
                           flatten's, which takes the other
  --sole-trader            required: the owner's declaration of any deposit, withdrawal or
                           transfer pending into or out of a subaccount the configuration does
                           not name let settle, then every client of every account of the user
                           stopped, every account of the user cleared and checked in QFEX's app
                           to hold no position and no open order, TWAP or stop order, with
                           nothing pending into or out of such a subaccount at that check, the
                           app session of that check closed, and the run started at least one
                           declared rate window after it closed; and, from that stopping until
                           the owner's look after the run, each such subaccount idle and, from
                           that check on, empty, no client but the probe connected to any
                           account of the user, named or not, and app sessions opened only for
                           the owner's steps before and after the run, as decision 0159 item 6
                           reads the flag (decision 0148 item 7)
  --resting-cap-usd <USD>  required, positive, no default: the resting cap (decision 0113)
  --inventory-cap-usd <USD>
                           required, positive, no default: the inventory cap; both caps are
                           printed on the CAPS line before any request, and neither is written
                           to the report or the evidence
  --away-bps <BPS>         required: how far behind the touch a resting order rests, 20 to 10000
  --flatten-cap-bps <BPS>  required: how far through the touch it crosses a flatten IOC may be
                           priced, at least 1 and below --away-bps
  --cross-through-bps <BPS>
                           required: how far through the far touch stage two's crossing
                           post-only is priced (above the ask for a buy, below the bid for a
                           sell), at least 1 and at most --flatten-cap-bps, snapped back toward
                           the touch, so a quote moved away before it arrives still leaves it
                           crossing (FBC-erp4), and refused at the preflight and as the order is
                           placed where it moves it no whole tick through; the taker IOC stays
                           at the far touch
  --flatten-attempts <N>   required: the flatten IOCs an account may place in a run, 1 to 3
  --namespace <N>          required: the client-id namespace, 1 to 65535
  --lease-dir <DIR>        the place stages' lease directory, an absolute path (default
                           $HOME/.fueledbychai/{LEASE_DIR_NAME}); never the Paradex testnet
                           samples' default; tagged production on its first use, and refused
                           tagged otherwise (0151 item 1)
  --reconciled <WHAT>      hand-cancel, hand-close, both or none: what the owner did by hand
                           after an earlier place-stage run's stop, which the probe does not
                           check; required while that run's stop marker exists, and refused
                           otherwise (0151 item 6)
  --agree-wait-ms <MS>     required, 1 to 60000: how long a read may lag the streams, after
                           each place, cancel and fill of a drop session, and how long the
                           reads after the drop wait for X and Y to be absent
  --read-interval-ms <MS>  required, 1000 to 60000: the time between two reads of a comparison;
                           one read, then one each --read-interval-ms within --agree-wait-ms,
                           at most {MAX_READS} in all (0151 item 4)
  --touch-max-age-ms <MS>  required, 1 to 60000: a touch older than this is not priced from,
                           in the preflight and when X and Y are priced
  --history-wait-ms <MS>   1 to 600000 (default {HISTORY_WAIT_MS}): how long the read after the
                           drop, once the reads after it show X and Y absent, the account flat
                           and no other order, and the taker IOC's read GET /user/historic-orders
                           again, every 5 s, until it lists every order they are read for, since
                           QFEX's history lags its cancels; an order not listed by then fails the
                           drop test as before (FBC-wwoo)
  --trade-url <URL>        default {PREPROD_TRADE}, or {PRODUCTION_TRADE} with --production
  --rest-url <URL>         default {PREPROD_REST}, or {PRODUCTION_REST} with --production
  --mds-url <URL>          default {PREPROD_MDS}, or {PRODUCTION_MDS} with --production
  --socks5 <HOST:PORT>     connect through this SOCKS5 proxy (default: directly); a run that
                           arms goes through one whose connections to QFEX leave from a host the
                           owner controls, other than the probe's (decision 0159 item 5)
  --help                   print this help, and run nothing

Credentials, from the environment only:
  {PUBLIC_VAR}, {SECRET_VAR}   the primary account's credential (required)
  {SUB_ID_VAR}                   the subaccount the run reads before every session and arms
                                       on with --arm subaccount, or holds on with --hold-account
                                       subaccount (required with either)
  {SUB_PUBLIC_VAR}, {SUB_SECRET_VAR}
                                       a credential scoped to that subaccount (optional, both
                                       or neither); otherwise the primary credential reads it
  The same variables on either environment, set to that environment's keys (QFEX refused a
  production key on pre-production). With --production the mode is {PRODUCTION_PROBE}. No
  All-accounts key is needed: give each account a key scoped to it alone.
"
    )
}

/// The longest hold `--hold-secs` takes: a day (decision 0146 item 4).
pub const MAX_HOLD_S: u64 = 86_400;

/// The liveness hold a run asks for (decision 0146).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct Hold {
    /// `--hold-secs`: how long the connection is held from its opening.
    pub duration: Duration,
    /// `--hold-account`: the account it authenticates as, the primary unless it names the
    /// subaccount.
    pub account: Armed,
}

/// What to run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Options {
    /// Where the evidence is written.
    pub evidence_dir: PathBuf,
    /// The accounts a session arms on, in run order, each at most once: none for a run that
    /// only holds.
    pub arms: Vec<Armed>,
    /// The liveness hold, before any session, when `--hold-secs` asks for one.
    pub hold: Option<Hold>,
    /// `--production`: the run is on QFEX production, under the adapter's `production_probe`
    /// mode (decision 0143 item 3); otherwise on pre-production, under `preprod_probe`.
    pub production: bool,
    pub trade_url: String,
    pub rest_url: String,
    pub mds_url: String,
    pub proxy: ProxyConfig,
    /// Each request's deadline, the arm's included, in milliseconds.
    pub rpc_timeout_ms: u64,
    /// The get_user_orders page size.
    pub page_size: u16,
    pub read_wait: Duration,
    pub connect_wait: Duration,
    pub session_wait: Duration,
    /// Each registry's fill-ledger bounds and the span bound they outlast (decision 0132 item
    /// 5), accepted against stage one's fill ceiling: given exactly when a session arms.
    pub ledger: Option<Bounds>,
    /// The provider user the run's rate limiter counts for, and whose shared budget a refusal
    /// holds (decision 0123): always [`USER`] from the command line. A test that runs several
    /// probes at once in one process gives each its own, since a user's budget is process-wide.
    pub rate_user: RateUserKey,
}

impl Options {
    /// The environment the run's probe mode names.
    pub fn environment(&self) -> Environment {
        environment(self.production)
    }
}

/// The environment `--production` names, or its absence.
fn environment(production: bool) -> Environment {
    match production {
        true => Environment::Production,
        false => Environment::PreProduction,
    }
}

/// The place stages' lease directory's name under `$HOME/.fueledbychai`: production's own, apart
/// from the Paradex testnet samples' (decision 0148 item 7). No pre-production place path is
/// built (0151 item 1), so there is no pre-production one.
pub const LEASE_DIR_NAME: &str = "qfex_probe_production";

/// The most reads one comparison of the streams against the reads makes: one, then one each
/// `--read-interval-ms` within `--agree-wait-ms` (0151 item 4).
pub const MAX_READS: u64 = 10;

/// The longest `--registry-span` a place-stage run takes: an hour (decision 0148 item 7).
pub const MAX_PLACE_SPAN_S: u64 = 3600;

/// `--history-wait-ms`'s default: five minutes (FBC-wwoo). On FBC-9sk2's third place-stage run
/// QFEX production's history listed neither of the drop test's orders on the read after the drop,
/// and listed both within about 160 s of that read's start; the true lag is not known.
pub const HISTORY_WAIT_MS: u64 = 300_000;

/// The longest venue symbol `--symbol` takes.
pub const MAX_SYMBOL: usize = 32;

/// What a place-stage run asks for (`--place-stages`, FBC-c6kw), beside the [`Options`] every
/// run takes: each value the owner's, with no default but the lease directory's, and refused
/// before anything connects (decisions 0113 and 0148 item 7). `--sole-trader` is required, so a
/// parsed run always gave it; it is not kept.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Places {
    /// `--symbol`: the venue symbol traded, shape-checked only, and never written to a fixture,
    /// the report or the evidence.
    pub symbol: String,
    /// `--side`: the side of every place but a flatten's, which takes the other.
    pub side: Side,
    /// `--resting-cap-usd` and `--inventory-cap-usd`: positive, printed on the CAPS line alone.
    pub resting_cap_usd: Decimal,
    pub inventory_cap_usd: Decimal,
    /// `--away-bps`: how far behind the touch a resting order rests, 20 to 10000.
    pub away_bps: u32,
    /// `--flatten-cap-bps`: how far through the touch it crosses a flatten IOC may be priced, at
    /// least 1 and below `away_bps`.
    pub flatten_cap_bps: u32,
    /// `--cross-through-bps`: how far through the far touch stage two's crossing post-only is
    /// priced, at least 1 and at most `flatten_cap_bps` (FBC-erp4); one that moves it no whole
    /// tick through the far touch is refused (`market::NOT_THROUGH`).
    pub cross_through_bps: u32,
    /// `--flatten-attempts`: the flatten IOCs an account may place in a run, 1 to 3.
    pub flatten_attempts: u64,
    /// `--namespace`: the client-id namespace, which the run mints under its lease in
    /// `lease_dir` (`places::Mint`).
    pub namespace: u16,
    /// `--lease-dir`, or its default under `$HOME` ([`LEASE_DIR_NAME`]): the run's lease
    /// directory, where it holds its leases and writes its stop marker (`places`, 0151 items 1
    /// and 6).
    pub lease_dir: PathBuf,
    /// Production's default lease directory under `$HOME`, when `$HOME` gives one: a stop marker
    /// there holds a run as one in `lease_dir` does (0151 item 6).
    pub default_lease_dir: Option<PathBuf>,
    /// `--reconciled`: what the owner declares was done by hand after an earlier run's stop
    /// (0151 item 6), which the probe does not check.
    pub reconciled: Option<Reconciled>,
    /// `--agree-wait-ms`: how long a read may lag the streams (FBC-23ch's comparisons), which
    /// the span bound's floor counts.
    pub agree_wait: Duration,
    /// `--read-interval-ms`: the time between two reads of one comparison (FBC-23ch).
    pub read_interval: Duration,
    /// `--touch-max-age-ms`: a touch older than this is not priced from.
    pub touch_max_age: Duration,
    /// `--history-wait-ms`, or [`HISTORY_WAIT_MS`]: how long the reads that judge or report the
    /// ends of orders of ours on `GET /user/historic-orders` wait for it to list them, from each
    /// read's start (FBC-wwoo). The report names it only as the bound the owner set.
    pub history_wait: Duration,
    /// What a test asks of the run beyond its flags ([`TestHooks`]): never in the program.
    #[cfg(test)]
    pub test: TestHooks,
}

/// What a place-stage test asks of the run beyond its command line, to reach a path no flag and
/// no answer of the QFEX model reaches. Compiled into the test binary alone, so the program has
/// none, and every parsed run has each off.
#[cfg(test)]
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TestHooks {
    /// X spent from the drop registry's list before drop session one runs, so its place is
    /// beyond the list (`places::Stop::BeyondList`).
    pub x_spent: bool,
    /// The run's journal answering every Normal record dropped (`tee::Tee::refusing_normal`), so
    /// its soft limit is reached on the session's first Normal record (decision 0139).
    pub refuse_normal: bool,
    /// X not priced once the market armed, so drop session one fails with no stop
    /// (`stage::Halt::Error`), its reads after it made as after any session.
    pub x_unpriced: bool,
    /// The drop test's `n`th order, from 0 (X, then Y), answered, and then its session fails
    /// with no stop (`stage::Halt::Error`), that order left resting: a failure after a place,
    /// which no answer of the QFEX model makes (FBC-77r8's review).
    pub fail_after_place: Option<usize>,
    /// Y not priced once the arm was accepted, so drop session two fails with no stop
    /// (`stage::Halt::Error`), its reads after it made as after any failure (FBC-gisx).
    pub y_unpriced: bool,
    /// Before the `n`th crossing session's check for no other order of ours (0 the first named
    /// account's), an order of ours, never sent, held in the first named account's cross
    /// registry (FBC-su9i): decision 0148 item 6's refusal, which the reads before each session
    /// and the stop an order left resting after one is keep the QFEX model from reaching.
    pub other_order: Option<usize>,
    /// As [`TestHooks::other_order`], before the `n`th taker IOC session's check (FBC-ou9g).
    pub take_other_order: Option<usize>,
    /// The account's flatten budget spent from its drop registry's list once its drop test
    /// ran, as a flatten there would have (FBC-ou9g): the one budget its cross registry then
    /// finds used up (decision 0148 item 7), which no run reaches, since a flatten stops it.
    pub flatten_spent: bool,
    /// The market the flatten works on Killed, at the step given, so fbc-oms refuses what it
    /// builds there (FBC-ou9g): a refusal no answer of the QFEX model reaches.
    pub kill_in_flatten: Option<KillAt>,
    /// The first named account's read the flatten judges a flatten IOC by lists an order
    /// (FBC-ou9g): a read no answer of the QFEX model gives there, since every named account
    /// reads clean before each session, which [`crate::stage_two::no_other_order`] then refuses.
    pub listed_in_flatten: bool,
    /// The flatten's client id refused before each flatten IOC (FBC-ou9g): a refusal of the run's
    /// mint no answer of the QFEX model reaches.
    pub refuse_mint_in_flatten: bool,
    /// Every Stop cancel of a session outside the drop test (crossing, taker IOC or stage three)
    /// refused locally, as a failed submit, before it is handed to the session (FBC-3xzn): 0151
    /// item 11's local cause, which no answer of the QFEX model reaches, since a cancel is
    /// refused locally only for an order whose venue id is not known.
    pub refuse_stop_cancels: bool,
    /// The start the run's mint takes its floor from ([`crate::places::RunLeases::open`]) in
    /// place of now on the wall clock (FBC-uply): the digits of the client ids it mints follow
    /// from that floor, so a test asserting which characters an `ACK` echoed fixes it.
    pub mint_start: Option<fbc_core::WallNs>,
}

/// What a trades-by-order test asks of the step beyond its command line ([`ByOrder::test`]), as
/// [`TestHooks`] does of a place-stage run, to reach a path no flag and no answer of the QFEX
/// model reaches: compiled into the test binary alone, so the program has none, and every parsed
/// run has each off. `Copy`, as [`ByOrder`] is.
#[cfg(test)]
#[derive(Copy, Clone, Debug, Default, PartialEq, Eq)]
pub struct StepHooks {
    /// The step's `n`th frame written on a step socket, from 0 across the run, each socket's
    /// authentication included, queued on the socket and not flushed, and then its write ended
    /// as [`Uncertain`] says (FBC-cz6w, Codex's review of PR #319): a write whose frame may yet go
    /// out with the socket's next write, which no answer of the QFEX model reaches, since on
    /// loopback every write finishes at once.
    pub uncertain_step_write: Option<(usize, Uncertain)>,
    /// The step's `n`th step socket, from 0 across the run, held as it closes, its close frame
    /// written (or, the shared limiter having no room for it, the socket dropped), for the time
    /// given before its close returns (FBC-cz6w, Codex's review of PR #319): a close still under
    /// way, as one over a slow network is, during which a test presses Ctrl-C; on loopback every
    /// close finishes at once.
    pub step_close_wait: Option<(usize, Duration)>,
    /// On each account, the step's first drawn never-placed id the first order the whole read
    /// kept, in place of one from the run's nonce source (FBC-beva): a draw the redraw must pass
    /// over, which no run meets in practice, since a random version-4 UUID's colliding with an
    /// order id is not expected.
    pub never_listed: bool,
}

/// How [`StepHooks::uncertain_step_write`] ends the write it queued.
#[cfg(test)]
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Uncertain {
    /// It never finishes, so `--read-wait-ms` ends it, as a peer that stopped reading would.
    Hangs,
    /// It fails as the socket's refusal of a frame would.
    Fails,
}

/// Where [`TestHooks::kill_in_flatten`] Kills the flatten's market.
#[cfg(test)]
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum KillAt {
    /// Before the owner's Flatten, which fbc-oms then refuses.
    Flatten,
    /// Before the first flatten IOC is built, which fbc-oms then refuses.
    Ioc,
}

/// What `--reconciled` declares the owner did by hand after an earlier place-stage run's stop
/// (0151 item 6): 0132 item 7's hand cancel, 0148 item 9's hand close, both, or neither.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Reconciled {
    HandCancel,
    HandClose,
    Both,
    None,
}

impl Reconciled {
    /// As `--reconciled` takes it and the report gives it.
    pub fn name(self) -> &'static str {
        match self {
            Reconciled::HandCancel => "hand-cancel",
            Reconciled::HandClose => "hand-close",
            Reconciled::Both => "both",
            Reconciled::None => "none",
        }
    }
}

/// `hand-cancel`, `hand-close`, `both` or `none`.
fn reconciled(value: &str) -> Result<Reconciled, String> {
    let all = [
        Reconciled::HandCancel,
        Reconciled::HandClose,
        Reconciled::Both,
        Reconciled::None,
    ];
    let found = all.into_iter().find(|r| r.name() == value);
    found.ok_or_else(|| {
        "--reconciled: hand-cancel, hand-close, both or none (the value is not shown)".to_owned()
    })
}

/// What the command line asked for.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Parsed {
    Help,
    Run(Box<Options>),
    /// A place-stage run (`--place-stages`): its options, and what the place stages ask for.
    Places(Box<Options>, Box<Places>),
    /// A trades-by-order run (`--trades-by-order`, FBC-cz6w): its options, and the most orders
    /// it reads by order id.
    ByOrder(Box<Options>, ByOrder),
}

/// The place stages' flags as typed, each checked as it is read, before they are put together
/// ([`places`]).
#[derive(Default)]
struct PlaceArgs {
    /// `--place-stages`.
    asked: bool,
    /// The place-stage flags typed so far, in order: the first for the refusal of one given
    /// without `--place-stages`, each for the refusal of one given twice.
    seen: Vec<&'static str>,
    symbol: Option<String>,
    side: Option<Side>,
    sole_trader: bool,
    resting_cap_usd: Option<Decimal>,
    inventory_cap_usd: Option<Decimal>,
    away_bps: Option<u32>,
    flatten_cap_bps: Option<u32>,
    cross_through_bps: Option<u32>,
    flatten_attempts: Option<u64>,
    namespace: Option<u16>,
    lease_dir: Option<PathBuf>,
    reconciled: Option<Reconciled>,
    agree_wait: Option<Duration>,
    read_interval: Option<Duration>,
    touch_max_age: Option<Duration>,
    history_wait: Option<Duration>,
}

impl PlaceArgs {
    /// Reads `flag`, a place stage's, taking its value from `value` when it has one: `Ok(false)`
    /// when `flag` is none of them. A flag given twice is refused, naming it and neither value,
    /// rather than the last one kept: each sets the direction or the size of real orders.
    fn read(
        &mut self,
        flag: &str,
        value: &mut dyn FnMut() -> Result<String, String>,
    ) -> Result<bool, String> {
        // Only a place-stage flag is ever seen, so a flag seen before is one given twice.
        if self.seen.contains(&flag) {
            return Err(format!(
                "{flag} is given twice: each place-stage flag is given once (the values are not \
                 shown)"
            ));
        }
        let name: &'static str = match flag {
            "--symbol" => {
                self.symbol = Some(symbol(&value()?)?);
                "--symbol"
            }
            "--side" => {
                self.side = Some(side(&value()?)?);
                "--side"
            }
            "--sole-trader" => {
                self.sole_trader = true;
                "--sole-trader"
            }
            "--resting-cap-usd" => {
                self.resting_cap_usd = Some(testnet::positive(flag, &value()?)?);
                "--resting-cap-usd"
            }
            "--inventory-cap-usd" => {
                self.inventory_cap_usd = Some(testnet::positive(flag, &value()?)?);
                "--inventory-cap-usd"
            }
            "--away-bps" => {
                self.away_bps = Some(number(flag, &value()?, 20, 10_000)? as u32);
                "--away-bps"
            }
            "--flatten-cap-bps" => {
                self.flatten_cap_bps = Some(number(flag, &value()?, 1, 9_999)? as u32);
                "--flatten-cap-bps"
            }
            "--cross-through-bps" => {
                self.cross_through_bps = Some(number(flag, &value()?, 1, 9_999)? as u32);
                "--cross-through-bps"
            }
            "--flatten-attempts" => {
                let attempts = number(flag, &value()?, 1, MAX_FLATTEN_ATTEMPTS)?;
                self.flatten_attempts = Some(attempts);
                "--flatten-attempts"
            }
            "--namespace" => {
                self.namespace = Some(number(flag, &value()?, 1, 65_535)? as u16);
                "--namespace"
            }
            "--lease-dir" => {
                self.lease_dir = Some(testnet::absolute(&value()?)?);
                "--lease-dir"
            }
            "--reconciled" => {
                self.reconciled = Some(reconciled(&value()?)?);
                "--reconciled"
            }
            "--agree-wait-ms" => {
                let ms = number(flag, &value()?, 1, 60_000)?;
                self.agree_wait = Some(Duration::from_millis(ms));
                "--agree-wait-ms"
            }
            "--read-interval-ms" => {
                let ms = number(flag, &value()?, 1_000, 60_000)?;
                self.read_interval = Some(Duration::from_millis(ms));
                "--read-interval-ms"
            }
            "--touch-max-age-ms" => {
                let ms = number(flag, &value()?, 1, 60_000)?;
                self.touch_max_age = Some(Duration::from_millis(ms));
                "--touch-max-age-ms"
            }
            "--history-wait-ms" => {
                let ms = number(flag, &value()?, 1, 600_000)?;
                self.history_wait = Some(Duration::from_millis(ms));
                "--history-wait-ms"
            }
            _ => return Ok(false),
        };
        self.seen.push(name);
        Ok(true)
    }
}

/// The place stages' flags `args` put together, every one but `--lease-dir` and `--reconciled`
/// required, for a run
/// on production (`production`) that arms nothing (`arms`); `home` is `$HOME`, for the lease
/// directory's default and the testnet samples' default it must not be. Refused naming the flag,
/// never its value (decisions 0113 and 0148 item 7, 0151 items 1 and 4).
fn places(
    args: PlaceArgs,
    production: bool,
    arms: &[Armed],
    home: Option<OsString>,
) -> Result<Places, String> {
    if !arms.is_empty() {
        return Err(
            "--place-stages and --arm: the place stages arm their own sessions on each \
                    named account in turn; give one or the other"
                .to_owned(),
        );
    }
    if !production {
        return Err(
            "--place-stages runs on QFEX production alone: give --production. No \
                    pre-production place path is built (0151 item 1), since decision 0144 item \
                    6 leaves which accounts the place stages read on pre-production undecided"
                .to_owned(),
        );
    }
    let need = |flag: &str| format!("{flag} is required with --place-stages: it has no default");
    if !args.sole_trader {
        return Err(format!(
            "{}: it is the owner's declaration of any deposit, withdrawal or transfer pending into \
             or out of a subaccount the configuration does not name let settle, then every client \
             of every account of the user stopped, every account of the user cleared and checked \
             in QFEX's app to hold no position and no open order, TWAP or stop order, with nothing \
             pending into or out of such a subaccount at that check, the app session of that check \
             closed, and the run started at least one declared rate window after it closed; and, \
             from that stopping until the owner's look after the run, each such subaccount idle \
             and, from that check on, empty, no client but the probe connected to any account of \
             the user, named or not, and app sessions opened only for the owner's steps before and \
             after the run, as decision 0159 item 6 reads the flag (decision 0148 item 7)",
            need("--sole-trader")
        ));
    }
    let away_bps = args.away_bps.ok_or_else(|| need("--away-bps"))?;
    let flatten_cap_bps = args
        .flatten_cap_bps
        .ok_or_else(|| need("--flatten-cap-bps"))?;
    if flatten_cap_bps >= away_bps {
        return Err(
            "--flatten-cap-bps must be below --away-bps (decision 0148 item 7; the values \
                    are not shown)"
                .to_owned(),
        );
    }
    let cross_through_bps = args
        .cross_through_bps
        .ok_or_else(|| need("--cross-through-bps"))?;
    if cross_through_bps > flatten_cap_bps {
        return Err(
            "--cross-through-bps must be at most --flatten-cap-bps (FBC-erp4; the values are not \
             shown)"
                .to_owned(),
        );
    }
    let agree_wait = args.agree_wait.ok_or_else(|| need("--agree-wait-ms"))?;
    let read_interval = args
        .read_interval
        .ok_or_else(|| need("--read-interval-ms"))?;
    if reads(agree_wait, read_interval) > MAX_READS {
        return Err(format!(
            "--agree-wait-ms with --read-interval-ms allows more than {MAX_READS} reads per \
             comparison: one read, then one each --read-interval-ms within --agree-wait-ms \
             (0151 item 4; the values are not shown)"
        ));
    }
    let default_lease_dir = testnet::lease_dir_named(home.clone(), LEASE_DIR_NAME).ok();
    let lease_dir = match args.lease_dir {
        Some(dir) if dir.components().any(|c| c == Component::ParentDir) => {
            return Err(
                "--lease-dir: a path with a `..` component, which could name the Paradex \
                 testnet samples' default lease directory: give it without one (the path is not \
                 shown)"
                    .to_owned(),
            );
        }
        Some(dir) => dir,
        None => testnet::lease_dir_named(home.clone(), LEASE_DIR_NAME)?,
    };
    if testnet::lease_dir_under(home).is_ok_and(|testnet| same_dir(&testnet, &lease_dir)) {
        return Err(
            "--lease-dir: the Paradex testnet samples' default lease directory: the place \
                    stages keep their leases apart from it (decision 0148 item 7; the path is not \
                    shown)"
                .to_owned(),
        );
    }
    Ok(Places {
        symbol: args.symbol.ok_or_else(|| need("--symbol"))?,
        side: args.side.ok_or_else(|| need("--side"))?,
        resting_cap_usd: args
            .resting_cap_usd
            .ok_or_else(|| need("--resting-cap-usd"))?,
        inventory_cap_usd: args
            .inventory_cap_usd
            .ok_or_else(|| need("--inventory-cap-usd"))?,
        away_bps,
        flatten_cap_bps,
        cross_through_bps,
        flatten_attempts: args
            .flatten_attempts
            .ok_or_else(|| need("--flatten-attempts"))?,
        namespace: args.namespace.ok_or_else(|| need("--namespace"))?,
        lease_dir,
        default_lease_dir,
        reconciled: args.reconciled,
        agree_wait,
        read_interval,
        touch_max_age: args
            .touch_max_age
            .ok_or_else(|| need("--touch-max-age-ms"))?,
        history_wait: (args.history_wait).unwrap_or(Duration::from_millis(HISTORY_WAIT_MS)),
        #[cfg(test)]
        test: TestHooks::default(),
    })
}

/// Whether `a` and `b` are one directory: equal as written (a trailing slash or a `.` aside), or,
/// where both exist, once each symbolic link is resolved.
fn same_dir(a: &Path, b: &Path) -> bool {
    let resolved = |p: &Path| std::fs::canonicalize(p).ok();
    a == b || resolved(a).is_some_and(|a| resolved(b) == Some(a))
}

/// The reads one comparison makes within `agree_wait` at `read_interval`: one, then one each
/// interval, none beginning at or past the wait's end (0151 item 4).
pub fn reads(agree_wait: Duration, read_interval: Duration) -> u64 {
    let each = read_interval.as_millis().max(1);
    let within = agree_wait.as_millis().div_ceil(each).max(1);
    u64::try_from(within).unwrap_or(u64::MAX)
}

/// The floor a place-stage run's `--registry-span` must be above (0151 item 3): the drop
/// test's two sessions, each opening within `--connect-wait-ms`, authenticating within QFEX's
/// deadline, waiting out the longer of `--rpc-timeout-ms` and the resync's deadline, and its
/// reads lagging the streams by up to `--agree-wait-ms`, and between them the reads of each of
/// the `accounts` named accounts, each within `--read-wait-ms`.
pub fn place_span_floor(opts: &Options, places: &Places, accounts: usize) -> Duration {
    let settled = Duration::from_millis(opts.rpc_timeout_ms).max(RESYNC_TIMEOUT);
    let session = opts.connect_wait + AUTH_DEADLINE + settled + places.agree_wait;
    let reads = opts.read_wait * u32::try_from(accounts).unwrap_or(u32::MAX);
    session * 2 + reads
}

/// Refuses a place-stage run whose span bound is not above [`place_span_floor`] for its
/// `accounts` named accounts, naming `--registry-span` and never a value: the span bound could
/// otherwise stop the drop test's second session before its reads end (0151 item 3).
pub fn check_place_span(opts: &Options, places: &Places, accounts: usize) -> Result<(), String> {
    let span = opts.ledger.as_ref().map(Bounds::span);
    match span.is_some_and(|span| span > place_span_floor(opts, places, accounts)) {
        true => Ok(()),
        false => Err(format!(
            "--registry-span must be longer than the drop test's two sessions, each \
             --connect-wait-ms, QFEX's {} s authentication deadline, the longer of \
             --rpc-timeout-ms and the resync's {} s deadline and --agree-wait-ms, and the reads of \
             every named account between them, each --read-wait-ms, or the span bound could stop \
             its second session before its reads end (0151 item 3; the values are not shown)",
            AUTH_DEADLINE.as_secs(),
            RESYNC_TIMEOUT.as_secs()
        )),
    }
}

/// A venue symbol as `--symbol` takes it: non-empty, ASCII graphic, at most [`MAX_SYMBOL`]
/// bytes. Its shape only: discovery says whether QFEX lists it. Refused, never shown.
fn symbol(value: &str) -> Result<String, String> {
    let shaped = !value.is_empty()
        && value.len() <= MAX_SYMBOL
        && value.bytes().all(|b| b.is_ascii_graphic());
    match shaped {
        true => Ok(value.to_owned()),
        false => Err(format!(
            "--symbol: not a venue symbol of at most {MAX_SYMBOL} ASCII letters, digits and \
             punctuation (the value is not shown)"
        )),
    }
}

/// `buy` or `sell`.
fn side(value: &str) -> Result<Side, String> {
    match value {
        "buy" => Ok(Side::Buy),
        "sell" => Ok(Side::Sell),
        _ => Err("--side: buy or sell (the value is not shown)".to_owned()),
    }
}

/// Parses the arguments after the program name, `$HOME` read for a place-stage run's lease
/// directory ([`places`]).
pub fn parse(argv: impl IntoIterator<Item = String>) -> Result<Parsed, String> {
    parse_with_home(argv, std::env::var_os("HOME"))
}

/// Parses the arguments after the program name, `home` standing for `$HOME`.
pub fn parse_with_home(
    argv: impl IntoIterator<Item = String>,
    home: Option<OsString>,
) -> Result<Parsed, String> {
    let mut evidence_dir = None;
    let mut arms = Vec::new();
    let mut production = false;
    // Each defaults to the environment's own origin once the flags are read.
    let (mut trade_url, mut rest_url, mut mds_url) = (None, None, None);
    let mut proxy = ProxyConfig::Direct;
    let (mut rpc_timeout_ms, mut page_size) = (10_000, 1000);
    let mut read_wait = Duration::from_millis(10_000);
    let mut connect_wait = Duration::from_millis(10_000);
    let mut session_wait = Duration::from_secs(120);
    // The fill ledger's bounds and the span bound: required with --arm, with no defaults.
    let (mut span, mut max_age, mut max_entries) = (None, None, None);
    // The hold: none unless --hold-secs asks for one.
    let (mut hold_secs, mut hold_account) = (None, None);
    // The place stages' flags (FBC-c6kw): none unless --place-stages asks for them.
    let mut place = PlaceArgs::default();
    // The trades-by-order step (FBC-cz6w): none unless --trades-by-order asks for it.
    let mut by_order: Option<u16> = None;
    let mut argv = argv.into_iter();
    while let Some(arg) = argv.next() {
        let mut value = || {
            let value = argv
                .next()
                .filter(|v| !v.is_empty() && !v.starts_with("--"));
            value.ok_or_else(|| format!("{arg} needs a value"))
        };
        if place.read(&arg, &mut value)? {
            continue;
        }
        match arg.as_str() {
            "-h" | "--help" => return Ok(Parsed::Help),
            "--production" => production = true,
            "--place-stages" => place.asked = true,
            "--evidence-dir" => evidence_dir = Some(absolute(&value()?)?),
            "--arm" => arms.push(armed(&value()?, &arms)?),
            "--hold-secs" => hold_secs = Some(secs(&arg, &value()?, MAX_HOLD_S)?),
            "--hold-account" => hold_account = Some(held(&value()?)?),
            "--trades-by-order" if by_order.is_some() => {
                return Err(
                    "--trades-by-order is given twice: it is given once (the values are \
                            not shown)"
                        .to_owned(),
                );
            }
            "--trades-by-order" => {
                let max = number(&arg, &value()?, 1, u64::from(by_order::MAX_ORDERS))?;
                by_order = Some(max as u16);
            }
            "--rpc-timeout-ms" => rpc_timeout_ms = number(&arg, &value()?, 501, 60_000)?,
            "--page-size" => page_size = number(&arg, &value()?, 1, 1000)? as u16,
            "--read-wait-ms" => read_wait = millis(&arg, &value()?)?,
            "--connect-wait-ms" => connect_wait = millis(&arg, &value()?)?,
            "--session-wait" => session_wait = secs(&arg, &value()?, 3600)?,
            "--registry-span" => span = Some(secs(&arg, &value()?, MAX_SPAN_S)?),
            "--ledger-max-age" => max_age = Some(secs(&arg, &value()?, MAX_AGE_S)?),
            "--ledger-max-entries" => {
                max_entries = Some(number(&arg, &value()?, 1, MAX_ENTRIES)? as usize);
            }
            "--trade-url" => trade_url = Some(value()?),
            "--rest-url" => rest_url = Some(value()?),
            "--mds-url" => mds_url = Some(value()?),
            "--socks5" => proxy = socks5(&value()?)?,
            _ => return Err("an unknown argument (not shown); --help lists the flags".to_owned()),
        }
    }
    let evidence_dir = evidence_dir.ok_or("--evidence-dir is required")?;
    let hold = match (hold_secs, hold_account) {
        (Some(duration), account) => Some(Hold {
            duration,
            account: account.unwrap_or(Armed::Primary),
        }),
        (None, Some(_)) => {
            return Err("--hold-account names the hold's account: give --hold-secs too".to_owned());
        }
        (None, None) => None,
    };
    if by_order.is_some() {
        refuse_beside_by_order(&arms, hold.is_some(), place.asked, production)?;
    }
    if let (false, Some(flag)) = (place.asked, place.seen.first()) {
        return Err(format!(
            "{flag} is a place stage's flag: give --place-stages too"
        ));
    }
    if arms.is_empty() && hold.is_none() && !place.asked && by_order.is_none() {
        return Err(
            "--arm or --hold-secs is required, or --place-stages: arm on primary, subaccount or \
             both, hold a connection, run the place stages' preflight, or hold first"
                .to_owned(),
        );
    }
    let places = match place.asked {
        true => Some(places(place, production, &arms, home)?),
        false => None,
    };
    if places.is_some() && span.is_some_and(|span| span > Duration::from_secs(MAX_PLACE_SPAN_S)) {
        return Err(format!(
            "--registry-span: at most {MAX_PLACE_SPAN_S} s with --place-stages (decision 0148 \
             item 7; the value is not shown)"
        ));
    }
    let ledger = match arms.is_empty() && places.is_none() {
        true if span.is_some() || max_age.is_some() || max_entries.is_some() => {
            return Err(
                "--registry-span, --ledger-max-age and --ledger-max-entries bound the \
                        registries --arm and --place-stages build: a run with no --arm takes none \
                        of them, unless it runs --place-stages"
                    .to_owned(),
            );
        }
        true => None,
        false => Some(ledger_bounds(
            (connect_wait, rpc_timeout_ms, session_wait),
            span,
            max_age,
            max_entries,
        )?),
    };
    let [trade, rest, mds] = environment(production).origins();
    let opts = Box::new(Options {
        evidence_dir,
        arms,
        hold,
        production,
        trade_url: trade_url.unwrap_or_else(|| trade.to_owned()),
        rest_url: rest_url.unwrap_or_else(|| rest.to_owned()),
        mds_url: mds_url.unwrap_or_else(|| mds.to_owned()),
        proxy,
        rpc_timeout_ms,
        page_size,
        read_wait,
        connect_wait,
        session_wait,
        ledger,
        rate_user: USER,
    });
    Ok(match (places, by_order) {
        (Some(places), _) => Parsed::Places(opts, Box::new(places)),
        (None, Some(max_orders)) => Parsed::ByOrder(
            opts,
            ByOrder {
                max_orders,
                #[cfg(test)]
                test: StepHooks::default(),
            },
        ),
        (None, None) => Parsed::Run(opts),
    })
}

/// Refuses `--trades-by-order` beside `--arm` (`arms`), `--hold-secs` (`held`) or
/// `--place-stages` (`places`), naming each, since the step is a run of its own that nothing in
/// arms or places, and without `--production` (decision 0164 item 11 asks its capture of
/// production).
fn refuse_beside_by_order(
    arms: &[Armed],
    held: bool,
    places: bool,
    production: bool,
) -> Result<(), String> {
    let modes = [
        ("--arm", !arms.is_empty()),
        ("--hold-secs", held),
        ("--place-stages", places),
    ];
    let beside: Vec<&str> = (modes.iter().filter(|(_, on)| *on))
        .map(|(f, _)| *f)
        .collect();
    if !beside.is_empty() {
        return Err(format!(
            "--trades-by-order and {}: the trades-by-order step is a run of its own, read-only, \
             so nothing in it arms or places (decision 0164 item 11); give one or the other",
            beside.join(" and ")
        ));
    }
    match production {
        true => Ok(()),
        false => Err(
            "--trades-by-order runs on QFEX production alone: give --production \
                      (decision 0164 item 11 asks for a capture of production)"
                .to_owned(),
        ),
    }
}

/// The ledger's bounds of a run that arms, from its three flags, each required, and the waits
/// `(connect_wait, rpc_timeout_ms, session_wait)` a session's arm and resync take.
fn ledger_bounds(
    (connect_wait, rpc_timeout_ms, session_wait): (Duration, u64, Duration),
    span: Option<Duration>,
    max_age: Option<Duration>,
    max_entries: Option<usize>,
) -> Result<Bounds, String> {
    // A session opens and authenticates within QFEX's deadline, then arms and resyncs at once,
    // waiting out the arm's deadline and the resync's: a --session-wait no longer than the
    // three could stop it with its arm in flight, spending that account's capture with no
    // outcome, or with a resync read unanswered in its journal. The span bound stops a session
    // too, so it must outlast the same three.
    let settled = Duration::from_millis(rpc_timeout_ms).max(RESYNC_TIMEOUT);
    let to_settle = connect_wait + AUTH_DEADLINE + settled;
    let (auth_s, resync_s) = (AUTH_DEADLINE.as_secs(), RESYNC_TIMEOUT.as_secs());
    if session_wait <= to_settle {
        return Err(format!(
            "--session-wait must be longer than --connect-wait-ms, QFEX's {auth_s} s \
             authentication deadline and the longer of --rpc-timeout-ms and the resync's \
             {resync_s} s deadline together, or a session could be stopped with its arm or its \
             resync in flight (the values are not shown)"
        ));
    }
    let span = span.ok_or("--registry-span is required: it has no default")?;
    let max_age = max_age.ok_or("--ledger-max-age is required: it has no default")?;
    let max_entries = max_entries.ok_or("--ledger-max-entries is required: it has no default")?;
    if span <= to_settle {
        return Err(format!(
            "--registry-span must be longer than --connect-wait-ms, QFEX's {auth_s} s \
             authentication deadline and the longer of --rpc-timeout-ms and the resync's \
             {resync_s} s deadline together, or the span bound could stop a session with its \
             arm or its resync in flight (the values are not shown)"
        ));
    }
    Bounds::new(max_age, max_entries, span, &ledger::stage_one())
}

/// An absolute path; refused, never shown, otherwise.
fn absolute(value: &str) -> Result<PathBuf, String> {
    let dir = PathBuf::from(value);
    match dir.is_absolute() {
        true => Ok(dir),
        false => Err("--evidence-dir: not an absolute path (the value is not shown)".to_owned()),
    }
}

/// `primary` or `subaccount`, not already in `arms`.
fn armed(value: &str, arms: &[Armed]) -> Result<Armed, String> {
    let armed = match value {
        "primary" => Armed::Primary,
        "subaccount" => Armed::Subaccount,
        _ => return Err("--arm: primary or subaccount (the value is not shown)".to_owned()),
    };
    match arms.contains(&armed) {
        true => Err(format!("--arm {value} given twice: each account arms once")),
        false => Ok(armed),
    }
}

/// `primary` or `subaccount`, the hold's account.
fn held(value: &str) -> Result<Armed, String> {
    match value {
        "primary" => Ok(Armed::Primary),
        "subaccount" => Ok(Armed::Subaccount),
        _ => Err("--hold-account: primary or subaccount (the value is not shown)".to_owned()),
    }
}

/// A whole number from `lo` to `hi`.
fn number(flag: &str, value: &str, lo: u64, hi: u64) -> Result<u64, String> {
    match value.parse::<u64>() {
        Ok(n) if (lo..=hi).contains(&n) => Ok(n),
        _ => Err(format!(
            "{flag}: not a whole number from {lo} to {hi} (not shown)"
        )),
    }
}

/// Whole seconds from 1 to `hi`.
fn secs(flag: &str, value: &str, hi: u64) -> Result<Duration, String> {
    number(flag, value, 1, hi).map(Duration::from_secs)
}

/// Whole milliseconds from 1 to 120000.
fn millis(flag: &str, value: &str) -> Result<Duration, String> {
    number(flag, value, 1, 120_000).map(Duration::from_millis)
}

/// `host:port`, the port from 1 to 65535, the host one a resolver takes (a name, IPv4, or a
/// bracketed IPv6 address, whose brackets the connector does not take).
fn socks5(value: &str) -> Result<ProxyConfig, String> {
    let bad = || "--socks5: not host:port (the value is not shown)".to_owned();
    let (host, port) = value.rsplit_once(':').ok_or_else(bad)?;
    let port = port
        .parse::<u16>()
        .ok()
        .filter(|p| *p > 0)
        .ok_or_else(bad)?;
    let host = host
        .strip_prefix('[')
        .and_then(|h| h.strip_suffix(']'))
        .unwrap_or(host);
    let name = |b: u8| b.is_ascii_alphanumeric() || b".-:".contains(&b);
    match !host.is_empty() && host.len() <= 253 && host.bytes().all(name) {
        true => Ok(ProxyConfig::Socks5 {
            host: host.to_owned(),
            port,
        }),
        false => Err(bad()),
    }
}
