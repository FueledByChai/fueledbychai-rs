# 0165 — The account's open orders are viewed only from a trustworthy resync requested at least the venue's snapshot lag bound after the consumer reported the account's private stream live, amending 0094's Consequences and augmenting 0057, 0108 item 4, 0109 and 0161

Status: accepted
Date: 2026-12-03

## Context

- **Terms.**
  - The account's open orders are *viewed* while `Registry::cancel_everything` and the orphan
    escalation may build an instrument cancel-all (0005's I7, 0108 item 4). While they are not
    viewed, both cancel our orders by explicit reference (`CancelAllRefusal::NotViewed`).
  - An *end* is an order-entry epoch end the consumer reports
    (`Registry::order_entry_epoch_ended`, 0161).
  - The private stream is *live* on a connection once the venue carries every event of the
    account's private channels on it.
- **The rule as built (FBC-9svb).** Any trustworthy resync requested after the latest end views
  the account's open orders, and so does any trustworthy resync before the first end. It reads
  no lag bound (`ForeignView::viewed`, fbc-oms `src/sweep.rs`). 0161 item 4 kept that rule and
  left the restore to this record.
- **The gap.**
  - A trustworthy snapshot may miss an order sent less than the venue's lag bound before its
    watermark (0109). Paradex declares 6 s.
  - fbc-live takes the next epoch's resync as requested at its authentication (0157 item 8).
  - Paradex's codec reports Authenticated on the auth reply, and only then subscribes the
    private channels. A subscribe reply reports nothing.
  - So an order not ours, placed after the watermark less the bound and before the stream is
    live, is in no snapshot and on no stream. A cancel-all built after the restore can reach it,
    against I7. The first view after a start has the same gap.
- **Why the end is no anchor.** Orders placed between the end and the moment the new stream is
  live are shown by neither source, unless the snapshot was requested at least the bound after
  that moment. 0158 stamps a sighting at the next end or retention pass, which suffices there:
  it lifts a sighting already held. Here the question is what no source has shown.
- **What each venue does.**
  - QFEX's codec reports Authenticated only once every subscription it sends is confirmed (0132
    item 1, 0146). It declares an untrustworthy snapshot, a zero bound and no cancel-all.
  - The conformance toy and SimVenue subscribe nothing: their events ride the connection from
    the auth ack. The toy declares a trustworthy snapshot, a zero bound and a native instrument
    cancel-all.
  - Hibachi and Binance USD-M declare no order entry.
- **What the session does.** It asks one resync per epoch, right after the arm, once the codec
  reports Authenticated (0058). No event reports the stream live.

## Decision

This amends 0094's Consequence "The instrument cancel-all" and augments 0057, 0108 item 4, 0109
and 0161. It supersedes nothing.

1. **The condition.** After a start and after each end, the account's open orders are viewed
   only once both of these hold:
   - the consumer has reported the account's private stream live since the latest end (item 3);
   - a trustworthy resync requested at least the venue's snapshot lag bound after the latest
     such report has been applied.

   "At least" is inclusive, and an instant past the clock's end is never reached
   (`retain::reached`). An untrustworthy resync never views them. Every end clears the view and
   the live report.

   Why this is enough: a snapshot requested at R lists every order sent before R less the bound
   (0109), and a stream live since L shows every order placed after L, so R at or after L plus
   the bound leaves none out. It rests on the stream staying live until the next end (the
   remaining races, below).
2. **After a start.** A fresh registry holds no live report, so nothing is viewed until the
   first report and a resync that meets item 1. Seeding (0055), Start, Flatten and Wind-down are
   unchanged. Only the instrument cancel-all and the orphan escalation read the view.
3. **The live report.** The consumer calls `Registry::order_entry_stream_live(at)` once the
   stream is live on every connection that carries the account's events (0115), and before it
   applies that epoch's resync.
   - `at` is on the shard's clock, no earlier than the receive time of the codec's report that
     the stream is live.
   - The registry keeps the latest report made after the latest end. A report at or before that
     end changes nothing.
   - A report later than the one the view was restored from clears the view, and voids every
     instrument cancel-all built before it, as an end does (0161): on one connection it means an
     end went unreported.
4. **What Authenticated means.** A codec reports `ConnState::Authenticated` for a stream only
   once the venue has authenticated it and has confirmed every private channel the connection
   subscribes. QFEX's codec, the conformance toy and SimVenue meet this. Paradex's codec does
   not: it reports Authenticated on the auth reply. Item 7 keeps that safe today. A record that
   lets a resync view the account on Paradex first makes its codec meet this, gives it an
   authentication deadline as QFEX's has, and ends the epoch on any sign that a private channel
   stopped.
5. **fbc-live.** The link reports live at the `recv_mono` of each `Conn { Authenticated }`
   envelope, the latest counting. It takes a snapshot's `requested_at` from the Authenticated of
   the connection whose epoch asked the resync, the one that carries the orders (0115). On a
   session of several connections that fails closed.
6. **The request time.** For the view and for 0158's lift, a `requested_at` earlier than the
   resync's `EncodeCtx.mono` only fails closed. Its other uses keep 0055 and 0157 item 8.
7. **What follows today.**
   - **A zero bound** (the toy, SimVenue, the stubs): the epoch's own resync views the account
     once live is reported, as before.
   - **Paradex** (6 s): with fbc-live's `requested_at`, which equals its live report, no
     resync the session asks views the account. The cancel everything and the orphan escalation
     stay explicit (`NotViewed`), and no `order.cancel_all` is sent. Every cancel still goes out
     (0012). Until item 4 holds for Paradex, a consumer on Paradex takes `requested_at` no later
     than its live report, as fbc-live does.
   - **QFEX:** unchanged. It declares no instrument cancel-all and an untrustworthy snapshot.
8. **The read.** `Registry::account_view(caps)` gives an `AccountView`: `Viewed`; `NotLive`, no
   live report since the start or the latest end; `From(at)`, a trustworthy resync requested at
   or after `at` would view the account; or `Never`, when the venue's snapshot is not
   trustworthy or the live report plus the bound lies past the clock's end.
9. **No way back here.** On Paradex only a trustworthy resync requested at least 6 s after the
   live report views the account, and this record adds none. One asked mid-epoch touches 0058's
   one resync per epoch and 0108's one resync in flight, so it waits for a record of its own,
   which meets item 4 first.
10. **Nothing else.**
    - 0161 items 1 to 3 and 5 to 7 stand; item 4's restore is item 1 here.
    - `CancelAllRefusal::NotViewed` keeps its variant; its text names the live report.
    - 0158's stamps and lift stand. No event, capability or journal record changes.

## What the owner decides

Approving this text (0149) approves items 1 to 10 and the recommended option of each choice
below, which the Decision states; another option changes the items named.

- **Where live comes from (items 3 and 5).**
  - (a) An explicit call, which fbc-live makes at Authenticated. Recommended: it names the instant
    the argument needs, does not trust every applied resync to have been asked after the stream
    was live, and extends to several connections.
  - (b) No call: the anchor is the earliest trustworthy resync requested after the latest end.
    No new call and fewer test changes, with the same outcome on every venue today.
- **Paradex's codec (items 4 and 7).**
  - (a) Change it here: Authenticated after its four subscribe results, with an authentication
    deadline to the last of them. It costs one round trip on every Paradex epoch, during which a
    command, a Stop's and a Kill's cancels included, is refused `NotSent(Disconnected)` (0057,
    0071 item 1). Paradex journals recorded before it no longer replay as they were, and today it
    buys nothing for I7, since item 7 keeps Paradex unviewed whatever its codec reports.
  - (b) Defer it to the record of item 9. Recommended.
- **The way back on Paradex (item 9).**
  - (a) None here; a follow-up ticket. Recommended: QFEX, the venue going live, has no instrument
    cancel-all either way.
  - (b) The session asks a view resync at live plus the bound (amends 0058).
  - (c) Each epoch's one resync is delayed to live plus the bound (amends 0058). It holds every
    Paradex place at least 6 s after each authentication, against 0058's aim of shortening the
    time an epoch cannot place.

## Alternatives

- **The end plus the bound, as 0158 stamps:** rejected. It misses orders placed between the end
  and the moment the stream is live.
- **FBC-9svb's rule kept:** rejected. It leaves the gap.
- **A new `ExecEvent::StreamLive` and a capability for it:** not taken. It breaks every codec
  for what item 4 gives with none.
- **No instrument cancel-all on any venue with a non-zero bound:** rejected. Today it has the
  same outcome, but it closes the way back.
- **Holding the cancel everything until the view returns:** rejected. Cancels are never held
  (0012, 0013 rule 2).

## Consequences

- **Paradex has no instrument cancel-all** at the start sweep, the reconnect sweeps, Stop or the
  orphan escalation, until item 9's record.
  - Our orders with a venue id are cancelled in `order.cancel_batch` by venue id. A PendingNew or
    Unknown order with no venue id waits for its acknowledgement, since Paradex declares no
    cancel before it. Until then only the connection's cancel-on-disconnect and the Unknown
    ladder's tombstone by client id cover it, where the cancel-all reached it.
  - More frames and more rate charge. fbc-live's rate hold resends after a rate refusal.
  - An order of ours the registry does not hold (a previous run's, say, sent within 6 s of the
    new snapshot, that its connection's cancel-on-disconnect did not cancel) waits until it
    changes or a later resync registers it (0108). 0094 counted on the cancel-all to reach it;
    I7 outranks that.
- **QFEX** is unchanged.
- **A consumer that never reports live** gets no cancel-all on any venue. This fails closed, and
  `NotViewed` and `account_view` say why.
- **The remaining races.** 0161's stand. A private channel lost mid-epoch, on a connection that
  still hears pings, goes unnoticed, and a cancel-all built then could reach an order placed
  after it. No venue here views the account through such a stream today: Paradex is never
  viewed, QFEX never, and the toy and SimVenue subscribe nothing.
- **The API.** fbc-oms gains `order_entry_stream_live`, `account_view` and `AccountView`. No
  variant changes.
- **Proof.** `crates/fbc-oms/tests/view_restore.rs` holds the done line on a 6 s bound, with an
  oracle over random ends, live reports and resyncs. The Paradex rehearsal runs on Paradex's own
  caps: a snapshot omits an order not ours, and no `order.cancel_all` is written. fbc-live's
  tests run the toy with a non-zero bound, and with several connections.

## What would show this was wrong

- An instrument cancel-all built from a view restored by a resync requested less than the bound
  after the latest live report, or with no live report since the latest end.
- A cancel-all built on a view this rule restored that reached an order not ours placed before
  the stream was reported live: that would show the bound or item 4 wrong for that venue.
- An order not ours, placed after a codec reported Authenticated, that its stream does not show
  until the order changes, on a codec item 4 says meets it.
- On a zero-bound venue, an epoch's own trustworthy resync no longer viewing the account after
  the live report.
- A cancel held back because the view is not restored.
- A Paradex `GET /orders` that omits an order the stream acknowledged more than 6 s before the
  read and that the stream does not end (0109's falsifier).
- Paradex sweeps leaving orders of ours resting often enough to matter, where a cancel-all would
  have ended them and cancel-on-disconnect did not: the way back is then needed sooner.
