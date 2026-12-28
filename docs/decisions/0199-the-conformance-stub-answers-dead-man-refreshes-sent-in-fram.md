# 0199 — The conformance stub answers dead-man refreshes sent in frames, augmenting 0188

Status: accepted
Date: 2026-12-27

## Context

Six checks of the conformance suite run a venue's order-entry session against a local stub (0083, 0085). Behind a
dead-man timer the session refreshes it on a timer of its own (0182), so a refresh can come between any two requests
a check planned. 0188 let the stub answer such refreshes over HTTP alone, since no venue sent them in frames, and
said that a venue that does would show the limit wrong. GRVT does: its orders, cancels and timer all go in frames on
one connection (0194, 0196). Without a change, those checks refuse to run on it.

## Decision

1. **The setup says what each frame carries**, as it already says for each HTTP request: a command, a refresh, or
   neither, which is a read of the codec's own. It gives the answer to each. So neither a refresh nor such a read is
   taken for the request a check planned next, or counted as one. One exception: in the checks that count how often a
   placement was written, a frame that names its client id counts, whatever the setup says it carries. The first
   frames of a connection that are no refresh are its opening's, whatever the setup says of them.
2. **A refresh is answered at once and on its own**, on the connection it came on, whatever the check is waiting for,
   and the setup's reply is asked to accept it. Once the stub has read the connection's opening frames, a frame
   carrying neither is answered the same way, and the setup's reply is told no answer to give.
3. **The clock waits for it.** A check moves the clock only once each refresh the stub has read on the open
   connection has been answered and the session has read the answer, or the setup withholds that answer. A refresh
   the session holds as sent and the stub has not read yet holds the clock too, as 0188 has it. So do a read of the
   codec's own, a connection's upgrade once the stub has accepted the connection, and the stub's close of one. A wait
   that never ends fails the check, as in 0188, and only then does the clock move without it.
4. **What ends an epoch, and what fails a check for it, stays as 0188 says:** a first refresh refused, unanswered or
   not sent, or a protection run out. A first refresh withheld on a reconnect fails the check as the check ends,
   naming the epoch if the refresh's deadline ended it, and otherwise the connection.
5. **Every setup that exists passes and fails as it did.** Two things change outside the frames' way. A login declared
   as one (`HttpRouter::login`) no longer counts among the requests the setup's routes answered, where it could hide
   a resync the codec made up. And item 4's rule for a reconnect holds over HTTP too. A venue behind a dead-man timer
   that states neither way still fails each check, saying so, and so does any setup that states both, with a timer or
   without one.

## Alternatives

- **Leave the checks out for GRVT**, and prove the same in its crate's own tests. Those tests would then be written
  by whoever wrote the codec, which the shared suite exists to avoid.
- **Give the check's plan a step for each refresh.** The session decides when it refreshes, so the plan would have to
  guess.
- **Stop the refreshes while a check runs.** The session places nothing without its protection, and the check would
  no longer run the session a consumer runs.

## Consequences

- GRVT's order entry is done only once these checks pass on its factory (FBC-ry5q).
- A venue may carry its orders one way and its refreshes the other only if a later ticket needs it.
- Nothing outside fbc-conformance changes.

## What would show this was wrong

- A check whose verdict changes with when a refresh happens to arrive.
- A refresh counted as a command, or a command answered as a refresh.
- A venue whose frames do not tell a refresh from a command.
