# 0167 — The shard host hands the consumer each ladder command it submits, with its account and request id, before any member runs again, and names both for one it takes back, amending 0100's first Consequence and item 7 and augmenting 0100 item 3 and 0138 item 4

Status: accepted
Date: 2026-12-04

## Context

- **Where a ladder command's request id is today.** A decide pass pushes its commands onto the
  shard host's `Ladder` (0100 item 3). The host submits each through its session's `ExecOrders`
  (`submit` for an fbc-oms authorization, `submit_control` for a control command), once every
  order-entry member's session, and the command's own, holds nothing. The submission returns the
  command's `RpcId` (0057), which the host keeps only to take the command back. `Ladder::push`,
  `Ladder::push_control` and `Decide::decide` return no id. The consumer hears the id first in
  `ExecHandler::on_submitted`, in a `SubmitHandle` that names no command. Request ids are unique
  only per account (0057), so a consumer keys a request by account and request id (0138 item 4).
- **When the session reports it.** Right after a submission the host lets the members run until
  those sessions hold nothing again (0100 item 3). In that run the session takes the command and
  checks it. Unless it reports it not sent before encoding it, it journals the command's context,
  encodes it, and calls `on_submitted` before it writes the command's frames (0057). So any
  hand-over made once the host lets the members run comes after the report, and after the
  context of a command that was encoded.
- **Who needs the id, and before what.**
  - 0138 item 4: a consumer that wants self-contained order-entry journals writes each command
    it submits as one of 0101's annotations, keyed by account and request id, and supplies it to
    `ExecReplay::set_commands` on replay. Item 4 names the gap: a ladder command cannot be keyed,
    so a replay counts its context unsupplied, until the host hands back each ladder command's
    request id with the command (FBC-tpyv).
  - 0155's Consequences: fbc-live's link knows only what goes through `Link::submit`. A ladder
    command is the session's own to it: no send time, its places not among the link's live
    orders, its outcomes not routed. So a consumer using the link submits outside the ladder,
    and a protective cancel a handler submits then waits behind a whole decide pass, giving up
    0002's one-signature bound. A follow-up `Link` method (FBC-0vjl) records a ladder command
    with its id. It needs the id before the session reports the command sent, which happens as
    the host lets the members run.
  - So the id has to reach the consumer between the host's submission and its next poll of the
    members.
- **A command taken back.** 0100 item 7 hands a ladder command back through
  `Decide::unsubmitted` in two cases: one never submitted (its session had ended at its turn, or
  the run ended first), and one the host submitted and withdrew because its session or the run
  ended before the session encoded it. Neither carries an id today. Once the consumer is told a
  command's account and id at its submission, a withdrawn command has to name both, or the
  consumer keeps as in flight a request that nothing will answer. `Unsubmitted::Control` names no
  account.

## Decision

This amends 0100's first Consequence and item 7's hand-back of a command the host withdrew, and
augments 0100 item 3 and 0138 item 4. It supersedes nothing.

1. **The hand-over at submission.** `Decide` gains `submitted(&mut self, submission:
   LadderSubmission<'_>)`, which does nothing by default. `LadderSubmission`
   (`crates/fbc-runtime/src/shard.rs`, exported by fbc-runtime) is built only by the host and
   read through its accessors:
   - `orders() -> &ExecOrders`: the handle of the order-entry session the command was submitted
     through;
   - `account() -> AccountKey`: that session's account (`ExecOrders::account`);
   - `rpc() -> RpcId`: the request id the submission returned;
   - `command() -> &VenueCommand`: for an authorization, a clone of its
     `Authorization::command()` taken just before the host submitted it; for a control command,
     `ControlCommand::into_command()` of a clone of it.
2. **When it is called.** Once for each ladder command the host submits, right after the
   submission returns its request id, and before the host next polls any member. So it comes
   before the command's session takes it, checks it, encodes it, reports it to `on_submitted` or
   journals anything of it (its nonces, its context, its frames, its write result), and before
   any input a member reads after the submission reaches a handler. The host submits only to a
   session holding nothing, so no ladder submission is refused for want of room and journaled as
   it is queued (0105). No handler is running: the call is outside every member's poll. The
   host submits the same commands, in the same order, at the same points as 0100 item 3 has it,
   and lets the members run once the call returns. The call is synchronous: until it returns no
   member is polled, so the ladder command's own encode and write wait for it as well.
3. **What the consumer may do in it.** It is the consumer's code on the shard's thread between
   two of the host's steps, as the decide pass is. It may offer records to the shard's journal
   sink (0101 item 3). It is given no `Ladder`. A command it submits there through an
   `ExecOrders` is not a ladder command. It is a direct submission, as one the decide pass makes
   (0100's Consequences):
   - On the ladder command's own session it is queued behind the ladder command. The session's
     next turn takes both, unless that turn's epoch ends first (0057). A protective cancel a
     handler submits while that turn goes out waits behind both, which is past 0100 item 5's
     bound. A consumer that keeps the bound submits nothing there.
   - On that session and on every order-entry member's session, it is taken before the host
     submits its next ladder command.
   - If its session ends before taking it, it is dropped unreported, as 0057 has it, not handed
     back.
4. **A command never submitted gets no id.** A ladder command the host hands back because its
   session had ended when its turn came, or because the run ended before its turn, is handed
   back through `Decide::unsubmitted`, as 0100 item 7 has it, and `submitted` is never called
   for it.
5. **A command withdrawn names its account and id.** `Decide` gains `withdrawn(&mut self,
   withdrawal: LadderWithdrawal)`. It is called with the command the host submitted and took back
   because its session, or the run, ended before the session encoded it (0100 item 7, a consumer
   dropping the run included). `LadderWithdrawal` (`shard.rs`, exported) is built only by the host.
   Its accessors are:
   - `account()` and `rpc()`: the account and request id `submitted` named for the command;
   - `command() -> &Unsubmitted`: the command, an authorization unspent;
   - `into_command(self) -> Unsubmitted`: the same command, taken out.

   By default `withdrawn` hands `into_command()` to `Decide::unsubmitted`, so a consumer that
   implements neither new method is handed back what 0100 item 7 hands back. Nothing of the
   command reached a codec: no context names its request id, nothing answers it, and
   `on_submitted` never reports it. `ShardHost::unsubmitted` counts both kinds of hand-back, as
   before.
6. **What reaches the consumer.** For each ladder command the host makes one of two sequences of
   calls:
   - `Decide::unsubmitted` alone, for a command never submitted (item 4);
   - `Decide::submitted`, then exactly one of `ExecHandler::on_submitted` (its session took it, as
     0057 has it) or `Decide::withdrawn` (item 5).

   `withdrawn`'s default passes the command on to `unsubmitted` with no account or id. A consumer
   that implements `submitted` and keeps that default cannot tell a withdrawn command from one
   never submitted, and keeps whatever it recorded in `submitted` for a request nothing will
   answer. So a consumer that implements `submitted` implements `withdrawn` too, as the docs of
   both say. As a panic unwinds, the host hands nothing back, as 0100 item 7 has it.
7. **Keying a ladder command for replay (0138 item 4).** A consumer that wants self-contained
   journals keys each ladder command from `Decide::submitted`, by `account()` and `rpc()`, as
   0138 item 4 has it for the commands it submits itself.
   - It journals the command there as one of 0101's annotations, into the sink the command's
     session journals into (0101 item 3), under the command's own class
     (`VenueCommand::traffic_class`). That is the class the session journals the command's
     context under (0078 item 3).
   - Offered there, the annotation comes before every record that session journals of the
     request in the shard's total order, the encode's nonces included.
   - A withdrawn command's annotation names a request no context names, so a replay never asks
     for it.

   This lifts 0138 item 4's limit. A consumer that decides through the ladder can key every
   ladder command. A decoder replay of one session run's records with no `Degraded` span (0138's
   Consequences), supplied from those annotations, counts none of their contexts unsupplied.
   Across a `Degraded` span the sink may have dropped an annotation and kept its context (0006,
   0138's Consequences). The library still defines no encoding for these records and reads none
   of them (0101 item 2, 0138 item 4).
8. **What does not change.**
   - `Ladder::push`, `Ladder::push_control`, `Decide::decide` and `Decide::unsubmitted` keep
     their signatures, and `Unsubmitted` keeps its variants.
   - `ExecOrders`, `ExecHandler` and `SubmitHandle` are unchanged.
   - The journal format is unchanged: no record kind or field is added, and the format version
     does not change.
   - A decide pass written as a closure keeps both defaults, so it is given no id and is handed
     back what it was before.
   - The host reads each command before it submits it, since the submission spends an
     authorization. It clones every ladder command it submits for the call, whether or not the
     consumer implements `submitted`.

## Alternatives

- **The id at push time** (`Ladder::push` reserving and returning the id): rejected. A command
  never submitted would hold an id no session ever had, against item 4. The link would record as
  submitted a command that may never be. And `RpcIds` gives an id only as a session queues a
  submission (`ExecOrders::submit`), not apart from one.
- **The id before the submission, for the decide pass to read**: rejected. The account's
  `RpcIds` is shared by every session built for the account, on any thread, so the next id is
  known only once the submission takes it.
- **A handle on each pushed entry, filled at submission**: rejected. The consumer reads it only
  when it next looks. The link could read it at `on_submitted`, but an annotation written then
  follows the request's context in the journal, and both uses need a call at submission
  anyway.
- **The id handed back after the run, or with `Decide::unsubmitted`**: rejected. It comes too
  late for the link, since the session reports the command sent as the host lets the members run
  (0100 item 3).
- **A new `ExecHandler` call as the session queues a command**: rejected. The handler is
  reachable only inside the session's run. The call would change `ExecHandler` for every
  consumer, and it would report the commands the consumer submits itself, whose ids it already
  has.
- **The command in `SubmitHandle`**: rejected, as 0155 rejected the encode time there. It changes
  fbc-core's contract for every gateway, and `on_submitted` comes after the encode.
- **The host journals each ladder command itself**: rejected, for the reasons 0138's first
  alternative gives (a hand-written encoding of every command, a format change).
- **A withdrawn command named by its request id alone**: rejected. Request ids are unique only per
  account (0057), and `Unsubmitted::Control` names no account. A consumer with a link per account
  could not tell which link's request was taken back. One routed to the wrong link would drop
  that link's own request of the same number.
- **A withdrawn command handed back through `Decide::unsubmitted` with its id** (an id field on
  `Unsubmitted`): rejected. It changes every match on `Unsubmitted`, and it mixes a command that
  had an id with one that never had one, which item 4 keeps apart.
- **`withdrawn` with no default**: rejected. Every implementor of `Decide`, and the closure impl,
  would have to write one, though a consumer that keeps nothing from `submitted` has nothing to
  undo. The default and the docs carry item 6's rule.
- **Public fields on `LadderSubmission` and `LadderWithdrawal`**: not taken. A consumer could
  build one for a command the host never submitted. What it records from it, such as a link's
  request and its place among the live orders, would then wait on an answer that never comes.
- **Lending the queued command instead of a clone**: rejected. The command sits in its session's
  queue. A consumer that submits to that session from `submitted` (item 3) would push onto the
  queue the command is lent from.
- **The clone only for a consumer that asks for it**: not taken. One clone per ladder command,
  beside its signature, costs little, and a flag would be one more thing a consumer could set
  wrong.
- **Is this 0100's rejected between-command callback?** No. That callback would have handed on
  the events of frames read between two commands, which belong to the handlers. `submitted` is
  called after a submission and before any member runs again. It hands on no input's events, and
  0100 item 4's poll between commands is unchanged.

## Consequences

- **Replay.** A consumer keys its ladder commands for decoder replay from `Decide::submitted`
  (item 7). 0138's falsifier, "a consumer that still cannot learn a command's request id when it
  journals the command", becomes testable.
- **fbc-live (FBC-0vjl, 0155).**
  - With `LadderSubmission` and `LadderWithdrawal`, fbc-live's link can record a ladder command as
    `Link::submit` records its own, and undo that record for a command taken back.
  - `LadderSubmission::orders` is the `ExecOrders` the host submitted the command through. A link
    that takes its clock from it does what 0155 item 3 has the link do with the `ExecOrders` it
    submits through.
  - A consumer using the link can then decide through the ladder. If it submits nothing from
    `submitted` (item 3), a protective cancel a handler submits during a pass waits for at most
    one command in progress (0002, 0100 item 5), and 0155's trade-off no longer binds that
    consumer.
- **The cost.** The host clones every ladder command it submits. The consumer's call adds its
  own time before the members are next polled, and so before the ladder command's encode and
  write. A consumer keeps the call short.
- **Closed-loop replay** (0107) runs the decide pass through the host, so `submitted` and
  `withdrawn` are called there as live, with the replay's request ids.
- **Existing consumers.** A consumer that implements neither new method sees no change: a
  withdrawn command still reaches its `unsubmitted`.
- **Proof.**
  - `crates/fbc-runtime/tests/ladder_ids.rs` holds FBC-tpyv's done line. A decide pass pushes
    places, an amend and a cancel, and a place for a session that has ended. Each command
    submitted is handed over with its account and request id before `on_submitted` reports it.
    Each is journaled as an annotation ahead of every record of its request. A decoder replay
    supplied from those annotations alone counts no command unsupplied. Its handler hears what the
    live handler heard of the calls a decoder replay makes (0138 item 1, which makes no
    `on_submitted` call). The place for the ended session is handed back with no id.
  - The shard host's unit tests hold items 3 to 6, including two accounts whose requests share a
    request id, of which only one is withdrawn.
  - `tests/shard_host.rs` holds items 4 to 6 on real sessions.

## What would show this was wrong

- A ladder command that its session reported (`on_submitted`), or journaled any record of, before
  `Decide::submitted` was called for it.
- For a consumer that implements `withdrawn`, either of these:
  - a ladder command handed to `Decide::unsubmitted` after `Decide::submitted` was called for it;
  - a command handed to `Decide::withdrawn` whose request id reached a codec (a context journaled
    under it, or an answer to it), or whose account and request id are not those `submitted` named
    for it.
- A submitted ladder command that reaches neither `on_submitted` nor `Decide::withdrawn`, or
  both, before the run returns or is dropped (not as a panic unwinds).
- A consumer that journals every ladder command from `Decide::submitted`, as item 7 says, whose
  decoder replay of one session run's records with no `Degraded` span, supplied from those
  annotations, counts a ladder command's context unsupplied.
- A ladder command the host submitted at another point, or in another order, than 0100 item 3
  has it.
- A consumer that needs a ladder command's request id within the decide pass that pushed it.
