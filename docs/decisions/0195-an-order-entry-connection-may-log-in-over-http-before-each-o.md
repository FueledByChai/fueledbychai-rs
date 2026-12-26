# 0195 — An order-entry connection may log in over HTTP before each opening, and its handshake carries what the login returned, amending 0116

Status: accepted
Date: 2026-12-26

## Context

0116 has the runtime copy each handshake credential out of `Secrets` once, as a session is built, and send the
same value on every connection. It names what would show it wrong: "a venue that wants a credential header whose
value changes per connection".

GRVT is one (https://api-docs.grvt.io/api_setup/). An API key posted to its login endpoint returns a session cookie, in
`Set-Cookie`, and an account id, in `X-Grvt-Account-Id`. The WebSocket's handshake must carry both. The cookie
expires, and no page says when. A cookie fetched once at the start would fail on a reconnect hours later, when the
consumer most needs the connection back.

Nothing runs before a connection opens today: a codec's requests belong to an epoch, and an epoch starts at the
opening (0027).

## Decision

1. **An endpoint says which it is.** `ExecEndpoint` states its handshake as one of two: fixed headers, as 0116
   has them, or a login. A login names the headers it will give, by name alone. The field stays mandatory.
2. **The venue plans the login and the runtime sends it.** The codec builds an `HttpPlan` (0048) from an
   `EncodeCtx`. Its result is one value for each header named, held as a `Secret`. The plan reserves no nonce
   and changes nothing in the codec, so replay misses nothing. A login that needs a nonce needs another record.
   A codec still owns no socket and reads no clock (0002).
3. **One login for each connection attempt.** Nothing is kept from one attempt to the next. The login and the
   opening share the attempt's deadline and its place in `ReconnectPacing`. A login that fails, is refused or
   returns no value for a named header fails that attempt, and nothing is opened.
4. **0116's rules hold for both.** They cover header names, values, cleartext and what is sensitive. The login's
   URL must be `https://`, or `http://` to this machine's loopback without a proxy. No redirect is followed.
5. **The runtime keeps the values, and only for the opening.** Its own copies are zeroed once the attempt ends.
   The bytes of the request and the answer are not, as 0116 item 7 has it. The codec gives them up as its plan
   returns, and is not handed them again. A venue whose later requests need the value needs another record.
6. **Nothing of a login is journaled**, as no handshake is (0116 item 5): no request, answer or header. Replay
   needs none, since the login gives the codec nothing it decodes by. A failed one is counted, and reported by
   its step, its status and its class: refused by region, credential refused, or other. The codec reads the
   class from the status and the body, so a login's answer reaches it whatever the status, unlike 0048's other
   plans. None of the venue's text is kept.
7. **It is charged.** Each request goes to the limits its codec names, beside the connection attempt's charge.
8. **The code that builds and reads a login is credential code**, in `src/auth` on the review path (0009).

## Alternatives

- **Log in once and refresh on a timer.** Fewer logins, but the session must then track an expiry the venue does
  not document, and a stale value would show only as a failed opening.
- **Reuse the last value, and log in again when an opening is refused.** The common reconnect would save a round
  trip. A refused opening does not always say why, so a real refusal and a stale cookie would look alike.
- **Let the consumer log in and hand over the cookie.** Every consumer would write the same credential code, and
  a session could not reconnect alone.
- **Journal the login with its secrets hashed.** It would help in finding a fault. It would also put requests in
  the journal that belong to no epoch, which no reader expects.

## Consequences

- A reconnect costs one more round trip, to another host. Cancels wait for it, and the venue's own protection
  covers that time.
- A login endpoint that is down keeps order entry down while the exchange itself is up.
- No venue's endpoints name a header today, so none changes in effect. Hibachi's will state fixed ones when its
  order entry is built (0116).
- A refused credential is tried again only as far as `ReconnectPacing`'s attempt budget allows.
- The conformance stub gains a login: one that answers, one that refuses, and one that never answers.

## What would show this was wrong

- A venue that limits logins more tightly than `ReconnectPacing` lets a session reconnect.
- A cookie, an API key or an account id found in a journal, a log line or an error.
- A venue that ends an open connection when its login expires, so often that trading suffers.
