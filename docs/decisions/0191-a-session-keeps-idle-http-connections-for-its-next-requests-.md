# 0191 — A session keeps idle HTTP connections for its next requests, as many and as long as the consumer says, and a request leaves a kept one for a new one only when no byte of it was written, augmenting 0027, 0030 and 0181

Status: accepted
Date: 2026-12-22

## Context

The runtime opened a connection for every HTTP request a codec asked for: a TCP connect, through the
proxy when there is one, then a TLS handshake (0002, 0019, 0020). For a poll or a resync that costs a
little time. For a venue that takes its orders over HTTP (0181, 0190) it is several round trips before
an order's first byte leaves, on every place and every cancel. It also charges the venue's limit on new
connections for every request (0030). 0181 left connection reuse to a ticket of its own and fixed the one
thing it may change: a request of which no byte was written, because the kept connection had closed, may
go out on a new one.

## Decision

1. **The consumer says what is kept.** Every session's configuration carries an `HttpKeep`: how many idle
   connections are kept, and how long one may be idle and still be used. Neither has a default, and zero
   of either is refused (0009). `HttpKeep::none()` keeps nothing, which is what the runtime did before.
2. **Each connection a session drives keeps its own.** The count covers its idle connections whatever
   they lead to. When it is full, the one idle longest makes room. Nothing is shared between sessions,
   so none waits on another or uses what another's proxy or trust settings opened.
3. **A request never waits for a busy connection.** It takes the connection to the same scheme, host and
   port that has been idle for the shortest time, and opens another when there is none. One connection
   carries one request at a time.
4. **What is kept.** A connection goes back only once its response was read whole, it is still open and
   the server did not say it closes it. A failure, a timeout or a body over the limit closes it.
5. **Nothing outlives its epoch.** The idle connections are closed as each connection epoch opens, and one
   in use then is not kept afterwards. What ended the epoch may have ended them too without a word, and a
   request written on such a connection would only time out.
6. **An idle connection is looked at, not watched.** No task reads it. The session looks when a request
   would take it, and passes over one the server closed or sent something on. The connection is read once
   more in the poll that would write the request, and whatever the server says before the request's first
   byte, a close or a whole response, ends that connection with nothing written. One past its time is
   closed when the session next takes or keeps a connection, so it may stay open a little longer, unused.
7. **Charging.** A request that takes a kept connection is charged for itself alone. One that does not is
   charged for itself and its new connection together, or not at all, as before (0030, 0181 item 3).
8. **A second connection, never a second request.** When the kept connection has closed or failed, or its
   time has run out, and the stream beneath TLS knows that no byte of the request was written on it and
   that none can be, the request goes out on one new connection. It keeps its deadline. The new connection
   is charged then, in the class the request was charged as, and when the buckets refuse it the request is
   `NotSent`. An order's last check is asked again before its first byte there (0181 items 2 and 6). In
   every other case the failure stands as 0027 has it: `NotSent` when the new connection did not open, and
   once it had, `TimedOut` at the deadline and `Lost` for anything else.

## Alternatives

- **One pool for a shard or a venue.** Fewer handshakes, but a connection would outlive the epoch of the
  session that opened it, and sessions with different proxies or trust would have to be kept apart.
- **A task that watches each idle connection.** It would close one as soon as the server did. The look at
  taking and at writing finds the same close, and a request can lose the race with a close either way.
- **Keep connections across epochs.** The first requests after a reconnect would be faster, and those are
  the ones most likely to meet a dead connection.
- **HTTP/2.** Many requests on one connection, with none waiting. It needs another client, its own flow
  control and its own reading of what was written, and no venue here requires it.
- **Send a cancel again after `Lost`, since cancelling twice does no harm.** 0181 item 6 says never twice,
  and the ladder already settles such an order (0005).

## Consequences

- An order that finds an idle connection leaves without a handshake. The first request of an epoch, and
  each one that finds every kept connection busy or closed, still pays for one.
- There is a new way to lose a request: the server closes an idle connection at the moment a request is
  written on it. That request is `Lost`, so its order is `Unknown` until the ladder or a resync settles it.
  The consumer makes this rare by setting the idle time shorter than the venue, or anything between, keeps
  an idle connection open.
- A connection that died without a word, within its idle time and its epoch, costs the request its
  timeout.
- Requests on different connections still reach the venue in any order (0181 item 7).
- The setting is a new field of every session configuration, so a consumer has to state it when it moves
  to the release that carries this.

## What would show this was wrong

- A venue receiving one request twice.
- A request `NotSent` of which the venue received a byte.
- A request written on a connection that had been idle for its whole time, or that an earlier epoch
  opened.
- `Lost` requests that follow idle spells shorter than the idle time, which would mean it is too long.
- A venue's limit on new connections reached although the buckets had room.
