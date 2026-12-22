# 0189 — signing_golden holds a command written as one HTTP request to a golden in the form the journal reads it back, augmenting 0142 and 0188

Status: accepted
Date: 2026-12-22

## Context

`signing_golden` (0009, 0025) held each golden command to the exact bytes of one frame, and
breached a command written as an HTTP request. A venue whose orders go over HTTP (0181) could not
pass it: the conformance toy's HTTP form, and Monaco once FBC-rpu3 gives it order entry. 0188 left
this to FBC-gyzx. A request is not one run of bytes, and it can carry credentials, which the
journal reads back blanked (0024) and exact replay compares only by their place and length (0142
item 2). So the kit has to say what its golden file holds.

## Decision

- **What passes.** A golden command is written as exactly one frame, or as exactly one HTTP
  request, and nothing else is written. Two frames, two requests, or one of each stay a breach.
  A frame's golden is unchanged: its exact bytes.
- **A request's golden is the request as the journal reads it back**
  (`HttpRequestRec::blanked`), as text, in `<fixtures>/signing_golden/<name>.golden`:
  1. the method, a space and the whole URL;
  2. a line `[redacted url A..B]` for each redaction span of the URL, then `[redacted body A..B]`
     for each of the body, A its first byte and B the byte after its last;
  3. each header in the order sent, `Name: value`, preceded by `[redacted] ` when it is secret, by
     the codec's mark or by its name;
  4. an empty line, then the body's exact bytes.

  Each line ends with one line feed, and nothing follows the body.
- **Credentials.** Every byte of a span and of a secret header's value is written as the
  journal's blank, `2`. So a credential is compared by its place and length, and everything
  outside one byte for byte, signatures included.
- **What that form cannot hold is a breach:** a line break in the URL or a header's value, or a
  header name that is no HTTP token.
- **What is not compared:** the request's tag, request id, timeout, traffic class and charge, as a
  frame's are not.

## Alternatives

- The credentials verbatim, since goldens are synthetic: rejected. The kit would then compare a
  request otherwise than exact replay does, and a golden would hold key-shaped values it need not.
- The body alone: rejected. A wrong path, method or header would pass.
- A golden file of another extension for a request: rejected. One name for each command keeps the
  check for goldens nothing names simple. The check does not read which form a file holds: a frame
  whose bytes were a request's golden text would pass, but no venue's frame starts with a method
  and a URL.

## Consequences

- Monaco's setup (FBC-rpu3) lists golden commands. The goldens of Paradex and QFEX do not change.
- A signature the codec marks secret is compared by its length only, as 0142 says of exact replay.
  Monaco sends its signature in such a header, so `signing_golden` does not prove its bytes. The
  adapter's own tests do (`fixtures/monaco/exec/requests/`), and such a venue must keep them.
- A golden's URL holds the base the setup's configuration gives, which must be fixed.

## What would show this was wrong

- A venue whose signature is marked secret found to sign wrongly while its suite passes, with no
  test of its own holding the bytes.
- A command that a venue takes only as two requests.
