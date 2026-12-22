# 0188 — The conformance stub answers orders and dead-man refreshes a venue carries over HTTP, augmenting 0047, 0083 and 0085

Status: accepted
Date: 2026-12-21

## Context

FBC-7z00 runs the six order-entry checks of 0083 and 0085 on a venue that carries its orders and
its dead-man refreshes over HTTP (0181, 0182), as Monaco's codec will. The stub answered only
frames (0047). A check counted a request answered once a barrier after the reply showed the
session had read it, and over HTTP there is no frame to put a barrier after. 0181 item 7 gives no
order between two requests, so the stub could not tell which of the check's requests had reached
it first. A `Setup` stated no dead-man settings or authority, so the session was refused as it
was built.

## Decision

- **The setup states it on its `Replier`.** `Replier::over_http(carries, reply)` names which of
  the session's HTTP requests are the check's commands (`Carried::Command`) and which are
  refreshes (`Carried::Refresh`), and answers each with an `HttpAnswer`: a response, or none, and
  frames sent on the session's socket before it. `Replier::dead_man(settings)` states the
  consumer's settings. Every `OrderEntryStub` literal stays as it is.
- **What answers an HTTP request.** The replier's reading is tried before 0047's routes, and a
  request it does not claim goes to the router.
  - A command is answered in the order the check plans, as 0083's frames are. It is read in the
    check's order: the check sends its next command only once the stub has taken the one before,
    the session has reported that one not sent, or the stub has stopped. Requests in flight may
    still overlap.
  - A refresh is answered on its own whenever it comes, and the stub is asked to accept it. Its
    frames go on the epoch it was taken on, or nowhere once that epoch has ended.
  - A withheld response holds the connection until the session gives it up.
- **What "answered" means over HTTP.** The client closes the connection once it has read the
  response, and that close stands in for 0083's barrier. This holds because fbc-runtime opens
  one connection for each request and hands the response on in the poll that drops it. A
  command's frames still go before a barrier, and only then is the response given. A command
  whose response is withheld counts as answered once the stub has read it, so the check may move
  the clock to its deadline. The check moves the clock only once every request the stub has
  accepted, a refresh included, has been answered and read: each is on its way from its
  connection's accept until the client's close, unless its response is withheld. One still on
  its way at the watchdog fails the check.
- **A dead-man venue states an HTTP side.** The kit answers refreshes over HTTP alone, because the
  session sends them on its own timer, which no step of a frame's timeline expects. This is a
  limit of the kit, not of 0181 or 0182. A venue refreshing in frames fails each of the six checks
  naming the limit. No venue refreshes in frames today.
- **A refresh failed or lapsed on any epoch fails the check.** The breach names the epoch and the
  cause, `EndCause::ArmFailed` or `EndCause::DeadManLapsed`, whatever else the check saw. A first
  refresh withheld before its epoch places fails at once, not at the watchdog.
- **The authority covers the instrument the checks trade**, the setup's first.
- **`over_http()` means a request the router answered.** That is 0085's reading: such a request
  is answered in no order with the socket. A command or a refresh does not count.
- **`signing_golden` still breaches a command written over HTTP.** FBC-gyzx models it.

## Alternatives

- New fields on `OrderEntryStub`: rejected. Every setup literal would change.
- A barrier on a frame the session writes after the response: rejected. Nothing obliges a codec
  to write one.
- Answering in arrival order: rejected. The plan would answer one request with another's answer.
- Refreshes answered in frames: not built. No venue sends them so, and the timeline has no step
  for a timer the session keeps.

## Consequences

- Monaco's setup (FBC-rpu3) states its HTTP side and its settings. The setups of Paradex, QFEX,
  Hibachi and Monaco's market data do not change.
- A check over HTTP sends one command at a time, each once the stub has taken the one before.
- A venue refreshing in frames cannot run the six checks until a record lifts the limit.

## What would show this was wrong

- fbc-runtime keeping a connection for several requests, so a close no longer shows a response
  read.
- A venue that refreshes in frames.
- A check that needs two commands in flight before the stub takes the first.
