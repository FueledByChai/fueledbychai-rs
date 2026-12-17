# 0182 — An order-entry session may trade behind a venue's dead-man timer, which it alone refreshes, holding places as the protection runs out, amending 0045, 0056, 0058, 0073, 0097 and 0141

Status: accepted
Date: 2026-12-17

## Context

0058 lets a session trade only where the venue cancels its orders when the connection drops. It refused
`CancelOnDisconnect::DeadMan` because no planned venue needed a timer "and the refresh schedule is a
decision of its own". Monaco needs one (0180). No page of Monaco's describes cancel-on-disconnect. What
it has is `POST /api/v1/orders/cancel-all-after`
(https://docs.0xmonaco.com/build/manage-orders.md):

- A call cancels the account's or one market's resting orders after a length of 5 to 900 seconds, unless
  another call comes first. A delegated agent must name a market. The page says "your resting orders" and
  sets no limit by session or client.
- Calls apply in the order they arrive. A timer that fired stays spent until set again. Setting one with
  nothing resting is allowed (https://docs.0xmonaco.com/developers/market-maker-runbook.md).
- Zero stops the timer, but a refresh still in flight then starts it again.

Such a timer differs from cancel-on-disconnect in one way that matters. It does not act when the
connection drops. It acts a fixed time after the last refresh, whatever the connection does.

## Decision

1. **The capability.** `CancelOnDisconnect::DeadMan` means a timer for each instrument, and declares
   `min_ttl` and `max_ttl`. `RefreshDeadMan` names the instrument and the length. One command both starts
   a timer and restarts it. A venue whose only timer covers the whole account is not covered here: one
   session's refresh would keep another's quotes alive, and its timer would cancel every client's orders
   (0121). It needs its own record.
2. **No disarm.** `DeadMan` loses `offers_disarm`, and `CancelOnDisconnect::offers_disarm()` is `false`
   for it by definition (0141 item 1 asks the record to say why): the session never stops a timer, because
   a refresh in flight could arrive after the stop and start it again. `ArmCancelOnDisconnect`, on or off,
   is `NotSent(Unsupported)` on such a venue.
3. **The consumer's numbers.** A session on a `DeadMan` venue requires the timer's length, the refresh
   interval, a margin, and item 12's authority for the markets it will trade, with no default.
   Construction is refused, before anything is planned or opened, when they are missing, when one is zero,
   when the authority is for another account (as 0121 refuses one), when the length is outside the venue's
   range, or when twice the interval plus the margin is more than the length, which would leave one failed
   refresh no time to be made good. A refresh whose own request may take longer than the interval ends the
   session with an error, since the next one waits for it (item 7). `CancelOnDisconnect::None` stays
   refused (0058).
4. **When a market takes places.** On each epoch, once authenticated, the session asks the resync. Only
   once the resync has ended does it write a refresh for each market. No market takes a place, a batch or
   an amend until every market's first refresh on that epoch is accepted. Until then, and in a market's own
   margin (item 5), each is `NotSent(Disconnected)`, counted, with nothing written. A first refresh that is
   refused or unanswered ends the epoch, as a failed arm does (0058).
5. **How long the protection lasts.** It ends at the instant just before the last accepted refresh was
   written, or its HTTP request started, plus the length. The venue counts from the later instant the
   refresh arrived, so its timer runs out no sooner. The end has come when either the monotonic or the
   wall clock says so, since a monotonic clock may stand still while the host sleeps. From the margin
   before the end the market takes no place, batch or amend, since one still in flight could reach the
   venue after the timer fired and rest with no protection. 0181's last check applies this again just
   before the first byte. One whose own request may take longer than the margin could do the same at any
   time, so it is `NotSent(Unencodable)`: waiting would not help, and the reason shows that a setting is
   wrong.
6. **Cancels are never held**, whatever the timer's state (0012).
7. **Refreshing.** The session alone refreshes, from its own turn and no other task or thread, so a
   stalled shard stops refreshing. One refresh per market is in flight at a time. It may use the safety
   reserve, as the session's own arm may (0073 item 2). One that is refused or unanswered leaves the
   earlier end standing, and the next goes at the next interval. A refresh a consumer submits as a
   control command (0045) is `NotSent(Unsupported)`, in place of 0073 item 1's charge for it. No codec
   asks for one on its own timer, though 0056 foresaw that.
8. **When nothing is refreshed.** No refresh is written while the session has no epoch whose resync has
   ended, nor once a stop or a drain begins (0169). That holds for one whose connection is still opening
   then (0181 item 2). So a timer is renewed only while the consumer can cancel what it protects, and an
   outage longer than the length, or a connection that keeps dropping before its resync ends, cancels what
   rests.
9. **Running out.** When the protection a market was given on the current epoch ends, the session sends
   the cancels waiting and ends the epoch as a drop, counted. The next one authenticates, resyncs and
   refreshes before any place. What the venue cancelled is read from its order events and that resync,
   within the venue's snapshot lag (0109). Once a drain has begun this ends no epoch, as a failed arm or
   a resync deadline ends none then (0169).
10. **Orders already resting.** An accepted refresh covers every order resting on its market, those of an
    earlier epoch included, so 0080 holds no market for them.
11. **The exposure.** After a crash, a hang or a lost network, quotes keep resting until the timer runs
    out. With cancel-on-disconnect they are gone once the venue notices the drop. The same holds when only
    the WebSocket drops: quotes rest, and no cancel can be sent (0181 item 2), until the session is back or
    the timer fires. The owner accepts this for a venue that offers nothing better, and the length is the
    consumer's choice within the venue's range.
12. **Whose orders it cancels.** When a market's timer fires, it cancels every order the account has resting
    on that market, whoever placed it: an order the owner placed by hand, or another client's. fbc-oms
    never cancels such an order by name (0005's I4) and sends no cancel-all while it sees one (I7, 0012).
    The timer is the venue's and looks at neither. So the session requires an explicit authority, as 0121
    does for an account-wide protection. It names the account and each market where the consumer accepts
    this, and nothing infers it from a lease. A timer is set on those markets alone. A place, a batch or an
    amend on any other is `NotSent(Unencodable)`, as in item 5.

## Alternatives

- **Keep refusing such a venue.** Monaco could then be recorded and never traded.
- **Refresh as soon as the epoch is authenticated, beside the resync,** as 0058 sends its arm. Places
  would start one round trip sooner. But a connection that keeps dropping before its resync ends would
  then renew the timer each time, over quotes nothing can cancel.
- **Let the codec refresh on its own timer.** Whether a market is protected is the session's to know
  before it takes a place (0058), and a codec that failed to refresh would not stop one.
- **Let the consumer refresh.** A consumer that forgot would trade unprotected.
- **Count the protection from the answer, or from the expiry time the venue states.** The answer comes
  after the timer started, so the session would think itself covered for longer than it is. The venue's
  time needs its clock and ours to agree.
- **Keep the epoch open when the protection runs out, and only hold places.** The venue may have cancelled
  everything by then. The next epoch reads it again already.
- **Stop the timer at a clean Stop.** It would spare an order of the owner's resting there. But a place
  that was never answered may rest with no id to cancel it by (0180), and the timer is what ends it.

## Consequences

- fbc-core's `CancelOnDisconnect::DeadMan` and `RefreshDeadMan` change shape. No venue declares the first
  today. The conformance toy gains a timer for its tests, and `caps_truthful` checks the new shape.
  SimVenue keeps a timer for each instrument, of the length each refresh names, started by the first one.
  That replaces 0097's one timer of `max_ttl`, started by an arm.
- The margin costs quoting time only when refreshes fail. With each accepted, places are never held.
- After a Stop the timer still fires once, within its length of the last refresh. An order the owner places
  by hand on that market before then is cancelled too, so the owner waits that long first.
- Two gaps stay open, and the read of open orders at the next start shows what they leave (0013):
  - A place delayed after its last check, in this host or in the network, until the timer has fired can
    still reach the venue. It then rests with no timer until the session's next accepted refresh on that
    market, and until someone cancels it if there is none. There is none after the process has died or
    stopped, and none for as long as the session cannot reconnect, when it cannot send a cancel either. A
    larger margin makes this rarer.
  - Each call replaces the venue's earlier deadline. A shorter one from elsewhere, such as a late refresh
    of an earlier process set to a shorter length, or someone stopping the timer by hand, ends the
    protection sooner than the session knows, until its next refresh. One quoter per market (0013) and one
    length per market keep it out.
- A longer length means fewer held places and more exposure after a crash. Records and tickets state no
  number, since it is the consumer's configuration.
- A session that trades several markets on such a venue writes one refresh a market each interval, which
  counts against the venue's rate limits. One market whose first refresh keeps failing ends every epoch
  (item 4), so none of them takes a place, while each epoch renews the others' timers. Cancels still go out
  on each. Monaco's first version trades one market a session (0180).

## What would show this was wrong

- An order resting on the venue past the arrival of the last refresh, accepted or not, plus the length and
  the time the venue takes to sweep, other than through a gap named above.
- A place, a batch or an amend written once its market's protection had ended, or, other than through a gap
  named above, one that reached the venue after the market's timer had fired.
- An order cancelled by a timer on a market the consumer's authority did not name.
- Refreshes from a process whose shard no longer takes its turns.
