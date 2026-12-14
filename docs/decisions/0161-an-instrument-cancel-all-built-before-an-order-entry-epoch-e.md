# 0161 — An instrument cancel-all built before an order-entry epoch end the consumer reports is refused at submit after it, and one built after a trustworthy resync requested after that end goes through, augmenting 0060

Status: accepted
Date: 2026-11-30

## Context

- **Terms.**
  - An *order-entry epoch* is one life of an order-entry connection, from its open to its end
    (0053).
  - The consumer *reports* an end by calling `Registry::order_entry_epoch_ended` from its
    `ExecHandler::on_epoch_end`. The session calls that handler after the epoch's last event and
    before any event of the next.
  - The account's open orders are *viewed* from the first trustworthy resync on. They stop
    being viewed at each reported end, until a trustworthy resync requested after the latest
    end is applied. While they are not viewed, `Registry::cancel_everything` and the orphan
    escalation build no instrument cancel-all (`CancelAllRefusal::NotViewed`) and cancel our
    orders by explicit reference instead. FBC-9svb built this rule, and no record decides it.
    This record does not decide it either: it relies on it as built (item 4).
  - A cancel-all is *built* when `cancel_everything` or the orphan escalation returns it, and
    *authorized* when `Registry::authorize` makes an `Authorization` of it (0045, 0060).
- **What 0060 checks.** An instrument cancel-all carries 0005's I7 inputs as counts taken at
  its build:
  - how many times the registry's hold of the market's exclusive lease changed;
  - how many events showed an order not ours open on the market.

  At submit it is refused once either count has moved, and for no other change. So the kill
  switch, its lift, Flatten and Wind-down never hold it back (Reviewer B's RB94-1 on PR #94).
- **The gap (FBC-vkju, story BT-402).**
  - FBC-9svb builds no new cancel-all after an end until the view is restored. But it reads the
    view only at build, and an end moves neither of 0060's counts.
  - So a cancel-all built before an end can be held across the reconnect and submitted after the
    next epoch authenticates, and it passes its check at submit.
  - Written, it reaches every order on the market. That includes an order not ours placed while
    the account's private stream was down (0005's I4 and I7, 0012).
  - If the next epoch's resync lists such an order, the second count advances, and the held
    cancel-all is refused from then on. But a trustworthy snapshot may miss an order sent within
    the venue's lag bound of its watermark (0109), and then nothing refuses it.
- **Why the window opens no earlier.**
  - A command queued on the ended epoch, or submitted before the next epoch authenticates, is
    already `NotSent(Disconnected)` (0057).
  - The place gate holds places and amends until the next epoch's arm and resync. It holds no
    cancel, and no instrument cancel-all (0058).
  - Authorization re-judges nothing of I7 for a cancel-all. So one built before an end and
    authorized after it is as exposed as one authorized before it.
- **Who holds one.** fbc-live's sweep builds, authorizes and submits in one call. The shard host
  holds a decide pass's authorizations between the steps of its ladder (0100). A consumer may
  hold its own.
- **Where it matters.** Paradex declares a native instrument cancel-all and a trustworthy
  snapshot, as the conformance toy does. QFEX declares no instrument cancel-all.

## Decision

This augments 0060. It supersedes nothing.

1. **The count.** The registry counts the order-entry epoch ends the consumer reports for its
   account.
   - Every call to `Registry::order_entry_epoch_ended` advances it by one. That includes an end
     earlier than the latest one already reported, and an end on any connection or session of
     the account.
   - Nothing else advances it: not a resync, a retention pass (0157), or a change of a
     market's state.
   - It is a shared atomic, as 0060's counts are, so a gateway reads it without the registry.
2. **What a cancel-all carries.**
   - An instrument cancel-all carries this count as it stood at its build, with a live handle.
     It sits beside 0060's two counts as a third of 0005's I7 inputs: it tells whether the
     account's open orders went out of view after the build.
   - This holds for the kill switch's cancel everything and the orphan escalation alike.
   - Its authorization takes nothing more.
3. **How an end voids it.** Once an end has been reported since its build, an instrument
   cancel-all is refused at submit, with nothing written:
   `StaleAuthorization::EpochEnded(market)`.
   - It is refused whether it was authorized before the end or after it.
   - The count is the registry's, so an end refuses every cancel-all built before it, on every
     market.
   - It stays refused after a resync restores the view. The end voids it for good.
   - This check runs after 0060's two. A cancel-all whose lease hold changed, or on whose market
     an order not ours was seen, is still refused for that reason.
   - A cancel-all whose guard carries no such count is refused, as 0060 refuses a guarded kind
     that carries no guard (fail closed).
4. **What passes after.**
   - `cancel_everything` and the orphan escalation build no cancel-all until the view is
     restored (FBC-9svb's `NotViewed`). Which resync restores it stays FBC-9svb's rule as built.
     This record does not decide it (Consequences, *The view's restore*).
   - A cancel-all built after the view is restored carries the count as it then stands. It
     passes at submit unless, since its build:
     - the registry's hold of the market's exclusive lease changed;
     - an order not ours was seen on its market;
     - or another end was reported.
   - An order not ours that the restoring snapshot lists open keeps that market's cancel
     everything explicit (0005's I7), so no cancel-all is built to reach it.
5. **Nothing else.**
   - An end refuses no place, batch, amend, cancel or cancel-many at submit.
   - It moves none of these: a market's state generation, the exclusive-lease count, the count
     of orders not ours seen, a position revision, the trips to Cancel-only (0139), or the
     count of orders not ours shown resting (0158 item 7).
   - The kill switch, its lift, Flatten and Wind-down still never hold back a cancel-all
     (RB94-1).
6. **The consumer's report.** The consumer reports to a registry every end of every order-entry
   session that carries that registry's commands or feeds it the account's events. It reports
   each before it submits anything on that session's next epoch. `ExecHandler::on_epoch_end` is
   called at that point. fbc-live's link, which pairs one registry with one session at a time,
   reports the end there. fbc-oms cannot know of an end it was not told about.
7. **What the consumer sees.**
   - The order-entry session reports the refusal as `NotSent(StaleAuthorization)`, as it reports
     every refusal of the check at submit. It reserves no nonce and writes nothing (0062). Only a
     test, or a gateway that runs the check itself, reads `EpochEnded`.
   - The explicit cancels built with a cancel-all cover only our PendingNew and Unknown orders.
     So a consumer whose cancel-all is refused at submit builds the cancel everything again at
     once:
     - until the view is restored, it cancels our orders by explicit reference, which go out in
       every state (0012);
     - after that, it may be a cancel-all again, where 0005's I7 holds (item 4).
   - Each resync names the Killed markets, whose cancel everything the consumer builds again
     (0060's Consequences).
   - No journal record or field changes.

## What it amends and augments

It amends nothing.

- **0060.**
  - Its Decision's *What it carries* gains a third input for an instrument cancel-all: item 1's
    count.
  - *The check* gains item 3's refusal, checked after 0060's two. The fail-closed rule also
    covers a guard without the count.
  - An end is not a change of a market's state. So 0060's rule that no other change of state
    holds a cancel-all back stands.
  - Its fourth falsifier gains a case: a cancel-all written after an end reported since its
    build.
- **Not amended.**
  - 0012: every cancel and cancel-many still goes through in every state.
  - 0058: the gate still holds no cancel-all.
  - 0062: the refusal is its `NotSent(StaleAuthorization)`, already in the journal.
  - 0153 item 4: the instrument cancel-all is still checked against 0005's I7 guard alone,
    since the count is one of its inputs.
  - 0158: its counts and its refusal are unchanged.

## What the owner decides

Approving this text (0149) approves items 1 to 7 and the recommended option of each choice
below, which the Decision states. Choosing another option changes the items named.

- **How an end reaches a cancel-all already built (items 1 to 3).**
  - (a) A count of its own, as a third I7 input with its own refusal, which voids the
    cancel-all for good.
  - (b) Count the end as an order not ours seen on every market, refused as `ForeignSeen`,
    with the refusal's text naming both causes.
  - (c) Read the account's view at submit: refuse the cancel-all only until a restoring resync,
    then judge it by 0060's two counts.

  Recommended: (a).
  - It fits 0060's I7 inputs, which are counts taken at build.
  - Nothing depends on the order in which a resync moves two shared values. (c) needs a resync
    to advance the count of orders not ours seen before it restores the view, and the check to
    read the view first, kept so by nothing but comments.
  - Under (b), a refusal for an end reads as an order seen. 0060 kept the orders not ours seen
    out of the state generation for a like reason: the generation counts state changes, which
    no resync or fill makes (its Alternatives).
  - A refused cancel-all is built again, as 0060's Consequences build again any cancel-all
    refused at submit. (c) saves that rebuild only for one held past the restoring resync.
- **What restores the view (item 4).**
  - (a) FBC-9svb's rule as built, not decided here. A ticket of its own decides it.
  - (b) Decided here: the account's open orders are viewed, after a start and after each end,
    only from a trustworthy resync requested at least the venue's lag bound (0109) after the
    consumer reports the account's private stream live on every connection that carries its
    events.

  Recommended: (a).
  - Item 3 is needed under any restore rule.
  - (b) needs a report that no event carries today: Paradex's codec reads its private channels'
    subscription replies and reports nothing. It would change fbc-core's events, fbc-runtime,
    fbc-live and Paradex's codec.
  - A session asks one resync per epoch, and fbc-live starts none (0158's Consequences). So
    under (b) no instrument cancel-all is built until a later resync is asked for.

## Alternatives

- **Advance the exclusive-lease count at an end:** rejected. The hold did not change, and the
  refusal would say it had.
- **Advance the market's state generation at an end:** rejected.
  - A cancel-all does not watch the generation (RB94-1).
  - It would void every place, batch and amend, the owner's Exit orders among them.
- **Hold every instrument cancel-all in the session's gate until its epoch's resync has
  ended:** rejected.
  - Whether the account's open orders are viewed is known to the registry, which the session
    does not hold (0057).
  - 0060 puts I7's check in fbc-oms.
  - The gate holds no cancel (0058).
- **Refuse it at authorization as well:** not taken. 0060 keeps one refusal point, so a stale
  command has one fate: not sent.
- **Leave it as a duty on the consumer not to hold a cancel-all across a reconnect:** rejected.
  Nothing would enforce it, and the shard host's ladder holds authorizations itself (0100).
- **Take the count at authorization, as 0139's trips are:** rejected. Authorization re-judges
  nothing of I7, so a cancel-all built before an end and authorized after it would go out.
- **Count only a report that moves the latest end:** rejected. Either way, the report of the
  latest end refuses every cancel-all built before it. Counting every call also refuses one
  built after a restore and before a late report of an earlier end. That report clears the view
  again (FBC-9svb), so counting every call fails closed where the other would let it through.
- **Check the end before the orders not ours seen, or name the refusal `ViewLost`:** rejected.
  Every refusal 0060 gives today stays as it is, and an order not ours seen is the more specific
  cause. The view may be restored by the time the refusal is read, so `ViewLost` could mislead.
- **Take the sweep's resend after a refused cancel-all into this record's ticket:** not taken.
  On a session of one connection, fbc-live's sweep never meets this refusal. Its not sending its
  cancel of everything again after a refusal at submit is older than this record, and a ticket
  of its own takes it (Consequences).
- **The other options of each choice** in What the owner decides.

## Consequences

- **A refused cancel-all.** A cancel-all built before an end and submitted after it is not
  sent. No nonce is reserved, nothing is written, and the authorization is spent (0062).
  - Until the consumer builds the cancel everything again (item 7), only the venue's
    cancel-on-disconnect covers our Open orders on the market. Paradex's is armed on each
    connection and cancels the orders placed or tracked on one that drops unexpectedly, as its
    order caps cite.
  - Built again, its explicit cancels reach the orders of ours the registry holds. An order of
    ours the registry does not hold (an orphan) waits for the restoring resync, which the next
    epoch requests at its authentication. FBC-9svb already has it so for a cancel everything
    built after the end.
- **After the restore.** A cancel-all built before an end and submitted after the restoring
  resync is refused too, although I7 may hold again by then. One rebuild gives a cancel-all, as
  after any of 0060's refusals.
- **Any connection's end.** An end on any connection or session of the account voids every
  cancel-all of the registry built before it, on every market, even while another connection
  stays up. This fails closed, as the account-wide view does. Every venue here plans one
  order-entry connection.
- **fbc-live's sweep.** It builds, authorizes and submits at once. On a session of one
  connection, a cancel-all it submitted and not yet written at an end is
  `NotSent(Disconnected)`. One it builds after an end is explicit until the view is restored.
  So it never meets this refusal.
  - It could meet it when a second connection of the account ends between the sweep's submit
    and its send.
  - It then records the request as not sent and does not send its cancel of everything again,
    as it does today for any refusal at submit. That is a ticket of its own.
- **The shard host's ladder.** A ladder cancel-all built before an end and submitted after it is
  refused at its encode and reported not sent, as any stale authorization is (0062).
- **Ends not reported.** A consumer that does not report ends, or reports one only after it has
  submitted on the next epoch, keeps the gap.
- **The view's restore (not decided here).** FBC-9svb restores the view with any trustworthy
  resync requested after the latest end, and this record leaves that rule as it is. That rule
  does not bring into view every order not ours placed while the stream was down:
  - a trustworthy snapshot may miss an order sent less than the venue's lag bound before its
    watermark (0109), and Paradex declares 6 s;
  - fbc-live's link takes the next epoch's resync as requested at its authentication, and
    Paradex's codec subscribes the private channels only once authenticated, so the new stream
    shows an order placed before then only once it changes.

  Such an order is in no view, and a cancel-all built after the restore can reach it, against
  0005's I7. The first view after a start has the same gap. A ticket of its own decides how the
  view is restored (the owner's choice on it).
- **The remaining races.**
  - Within an epoch, an order not ours that is placed and not yet shown on the stream when a
    cancel-all is written can still be reached. 0060's falsifier counts only orders in view
    before the write.
  - A connection that hears nothing is ended only once the consumer's silence window runs out
    (0160). Until then no end is reported, so a cancel-all written on it before then passes.
    Where the venue still takes what the connection writes while its stream is silent, the
    cancel-all can reach an order not ours placed after the stream went quiet. The silence
    window bounds that time. One built in it and written after the end is refused (item 3).
- **The API.** `StaleAuthorization` is not `#[non_exhaustive]`, so a consumer's exhaustive match
  on it gains an arm. The journal, `NotSentReason`, replay and the conformance kit are
  unchanged.
- **Proof.** `crates/fbc-oms/tests/authorization.rs` holds the done line, through the recording
  gateway that runs the check at submit as a live gateway does. It reads the acceptance's second
  case as a cancel-all built and authorized after a trustworthy resync requested after the end,
  and shows that one built before the end and authorized after that resync stays refused
  (item 3). The unit tests in fbc-oms's `src/grant.rs`, `crates/fbc-oms/tests/orphans.rs`,
  `crates/fbc-runtime/tests/exec_authorized.rs` and `crates/fbc-live/tests/link_epoch_end.rs`
  hold the rest. Every one runs on a venue whose lag bound is zero, so none speaks to the
  restore's gap above.

## What would show this was wrong

- An instrument cancel-all built before an order-entry epoch end the consumer reported, written
  after that report, whether it was authorized before the end or after it.
- A place, batch, amend, cancel or cancel-many refused at submit for an end alone.
- An instrument cancel-all built after the view was restored, refused at submit although, since
  its build, no end was reported, no order not ours was seen on its market, and the registry's
  hold of its exclusive lease did not change.
- An instrument cancel-all that reached an order not ours placed while the account's private
  stream was down, whatever a snapshot listed. Built before the latest end, it shows item 3
  wrong. Built after the restore, it shows that leaving the restore undecided here was wrong
  (item 4).
- A consumer that must keep an instrument cancel-all across a reconnect, so that building it
  again after the restoring resync comes too late.
