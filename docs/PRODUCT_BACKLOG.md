# Product backlog

The stories fueledbychai-rs builds first, in the venue order of decision 0117 (which supersedes
0016), with Monaco added by 0180. Stories are intent with acceptance criteria; the tickets that
build them live in Beads and name the story they serve (`story:BT-nnn`). The decisions they rest
on are in `docs/decisions/`; "design §n" is a section of the approved architecture design
(0001). The user throughout is a trading program built on this library, written and run by the
owner.

Build order follows design D9 (recorder, then shadow, then the first live order): Epic E
(simulation and conformance) comes before Paradex order entry (BT-402), and BT-201's
fault-script criterion runs on the stub server BT-502 delivers.

## Epic A: Core contract types and traits

### BT-101 — Exact, sealed value types for time, prices, ids and fees

**Status:** Proposed  
**User story:** As the author of a trading program, I want time, prices, quantities, ids and
fees as distinct types that cannot be mixed up or built wrongly, so that the bugs that cost
money in the Java stack (swapped ids, flipped fee signs, mixed clocks, rounded marks) fail to
compile instead of reaching a venue.

**Acceptance criteria:**

- `MonoNs`, `WallNs`, `ExchNs` and `KernelRxNs` are distinct and cannot be subtracted across
  kinds; `Ticks` index an instrument's finest `PriceGrid` (fixed, significant-figure and banded
  grids), `Lots`/`SignedLots` count size steps, and off-grid values are `PxExact`, never
  rounded (decision 0004, design §4.1).
- `ClientOrderId` is minted only by `CidMint` under a held namespace lease, its sequence floor
  survives a restart, and the canonical codec round-trips every id it mints and reports ids
  minted elsewhere as `Unparseable` (0004, 0013, design §4.3).
- `Fee` is positive when we paid and negative for a rebate, with no public constructor, `abs`,
  negation or `f64` conversion; fee rates live in a `FeeBook` per account (0004, design §4.2).
- `trybuild` compile-fail tests prove each seal: a `VenueOrderId`, `FillId` or `Fee` cannot be
  built outside `DecodeScope`, and a `ClientOrderId` cannot be built outside `CidMint`.

### BT-102 — One venue contract: instruments, capabilities, events, commands and codecs

**Status:** Proposed  
**User story:** As the author of a venue adapter, I want one contract that says what an
instrument is, what a venue can do, and which events and commands cross the boundary, so that
adding a venue is writing codecs and a capability table, never touching the runtime or the
order manager.

**Acceptance criteria:**

- `InstrumentSpec` and `VenueCaps` with all its parts have no `Default` and are not
  `#[non_exhaustive]`; a test fixture declares every field, and adding a field breaks the
  build of every adapter (0003, design §4.4, §4.5).
- `MdEvent`, `ExecEvent`, `VenueCommand` and the outcome types carry every field a venue
  needs; `MdCodec`, `ExecCodec` and `VenueFactory` take bytes, HTTP results and timer firings
  and return effects, with no socket, thread or clock in the trait (0002, design §4.6, §4.7).
- A toy codec in the tests implements the traits against recorded-shape bytes and passes
  through `DecodeScope` and `EncodeCtx` only.
- Account events arrive as normalized `ExecEvent`s like order events do: positions, balances
  and funding payments; the resync sequence (begin with its watermark, each open order, each
  position, end); query results and fee rates; and every fill carries the venue's realized
  P&L and realized funding when the venue reports them (design §4.6).

## Epic B: Runtime with SOCKS5

### BT-201 — A generic runtime that connects through SOCKS5 and survives reconnect storms

**Status:** Proposed  
**User story:** As the owner developing on a laptop behind a SOCKS proxy and deploying on a
box that shares an IP with other trading processes, I want one runtime that owns every
connection, reconnect and rate limit for every venue, so that reconnect and ordering bugs are
fixed once and no venue can reintroduce them.

**Acceptance criteria:**

- WebSocket and HTTP traffic both go through a SOCKS5 proxy when the caller configures one,
  and directly when it does not; a test proves both paths against a local stub (0002).
- Reconnects open a new connection epoch, reconcile subscriptions to the desired set without
  duplicates, and drop events from a stale epoch; the conformance stub server's reconnect-storm,
  duplicate-ack and silence scripts pass (design §4.7, §6).
- Rate limits are scoped as the venue's capabilities declare, normal traffic stops at each
  scope's safety floor, and every rejection is counted per scope (design §4.10, §5.3).
- Kernel receive timestamps are recorded on Linux and are `None` on macOS; protective-cancel
  tick-to-wire is measured from them (0002).

### BT-202 — A journal of everything that crosses the shard boundary

**Status:** Proposed  
**User story:** As the owner, I want every inbound frame, outbound byte, HTTP result and timer
recorded in daily compressed segments, so that a recorded day replays through the same code
that ran live.

**Acceptance criteria:**

- The writer records raw frames with their stamps, outbound bytes, HTTP results with headers,
  timers, nonces, encode wall times and cycle boundaries; the reader returns them in order
  (0006, design §4.8).
- Safety records (cancels, reducing orders, acks, fills) use a reserve: a test fills the
  journal to its soft limit and then its reserve and shows a cancel is still sent, the drops
  are counted, and a `Degraded` marker is written when space returns (0006, design §5.4).
- Authorization headers, bearer tokens, JWTs, cookies and API keys appear only as keyed
  hashes; order signatures are kept (0006, 0009).

## Epic C: Binance USD-M market data

### BT-301 — A Binance USD-M reference book and touch

**Status:** Proposed  
**User story:** As a trading program that prices off Binance futures, I want its best bid and
offer and a diff-depth book anchored on a REST snapshot, so that I have a reference price I can
trust and can tell when it is stale or broken.

**Acceptance criteria:**

- `fbc-venue-binance-usdm` decodes `bookTicker`, partial depth and diff depth, and anchors the
  diff-depth book on a REST snapshot; it never sends an order (0016, design §6).
- A gap in the diff-depth update ids is detected and resynced from a new snapshot; recorded
  fixtures with a gap, a duplicate and out-of-order updates prove it.
- Decoder replay of a recorded journal rebuilds the book byte-identically (0006).

## Epic D: Paradex

### BT-401 — Paradex market data from the SBE feed

**Status:** Proposed  
**User story:** As a trading program quoting on Paradex, I want its best bid and offer, book
deltas and trades decoded from the binary SBE feed into a book I can check against the venue,
so that every quote rests on a correct book.

**Acceptance criteria:**

- The SBE decoder is gated on the schema's block length and handles fixtures from both schema
  versions; `bbo`, book deltas and `trades` decode to normalized events (0016, design §6, §15).
- Every `seq_no` discontinuity is detected and resynced (design §14 M0).
- REST `/orderbook` snapshots match the delta-built book at the same `seq_no` for the top 15
  levels exactly, and the unthrottled `bbo` channel agrees with the delta-built touch in at
  least 99.9% of samples over a recorded soak (design §14 M0).
- Decoder replay of the journal rebuilds the books byte-identically (0006).

### BT-402 — Paradex signing and order entry through the order lattice

**Status:** Proposed  
**User story:** As the owner, I want to place, amend and cancel Paradex orders through a
hand-written signer and an order manager that cannot lose track of an order, so that the first
live Rust market trades with the Java stack's order bugs designed out.

Depends on BT-501 and BT-502: the shadow stage and the conformance suite come before the
first live order (design D9).

**Acceptance criteria:**

- The SNIP-12 revision 0 hash and Stark-curve signature r and s equal the Java library's for
  every vector `fixtures/paradex/signing/ParadexHashOracle.java` emits: buy and sell, limit and
  market orders, a modify (which signs the order id), the auth `Request`, and random decimal
  intents with more than eight decimal places, so the decimal-to-felt ×1e8 truncation is
  compared with Java's own scaling; the recovered benchmark (`fixtures/paradex/signing/signbench`)
  seeds the port (0016, 0009, design §6 `signing_golden`, §15).
- JWT authentication lives in the venue crate's `src/auth.rs` or `src/auth/` (a review path),
  and `exec.rs` only calls it; it runs as effects through the runtime, and no token appears in
  a log, an error or the journal (0009).
- Order WebSocket, batch create, amend, cancel, cancel-many and cancel-on-disconnect each pass
  one Paradex testnet acceptance run, and per-item outcomes map to the order lattice (design
  §12.1, §14 M2).
- The lattice invariants I1–I9 as 0005 states them hold under property tests and the fault
  scripts (reconnect storm, PENDING_CANCEL after CANCELED, fill before order event); I8 is
  tested in its library form (every raw order event reaches the audit sink in receive order
  before apply), and an order in `Unknown` is never resent (0005).
- Order entry starts disarmed after any restart, and no place or amend that would exceed the
  resting cap or the inventory cap is ever built (0013); the kill switch passes the tests that
  0012's Consequences name.
- Arming order entry for a market requires the market lease, plus the account lease when the
  nonce scope is per account; a test shows a second holder of either lease is refused and
  cannot arm (0013, design §13.2).
- `fbc-runtime` records kernel receive to write done for every protective cancel (design §5.3),
  and a Linux benchmark on a clustered-move fixture reports its p99. The 0.75 ms target on the
  shared deployment box is the consumer's deployment trigger, not this story's done line.

## Epic E: Simulation and conformance

### BT-501 — A simulated venue with a queue-position fill model, and journal replay through it

**Status:** Proposed  
**User story:** As the owner, I want a simulated venue that answers orders the way a real one
would, with fills from a queue-position model, so that a recorded day can be replayed and live
data shadow-quoted through the same code before any real order is sent.

**Acceptance criteria:**

- `fbc-sim`'s `SimVenue` implements `ExecCodec` and plugs into the runtime in place of a real
  venue, so replay and shadow run the same shard code as live (design §10.1, §10.2).
- The queue model brackets fills as Pessimistic, Middle and Optimistic: a new order queues
  behind the level's size excluding all modelled own orders, a level cancel advances it by
  none, a proportional share, or all of the cancelled size, and a trade fills it once the
  queue ahead is consumed; unit tests prove each bracket on hand-built books (design §10.2).
- An amend resets queue position unless the venue's capabilities say amends keep priority.
- Replaying a recorded journal through `SimVenue` produces the same fills on every run.
- It ships code only: no calibration, parameter or fitted output lives here (0001, 0009).

### BT-502 — An adapter conformance kit and a stub venue server with fault scripts

**Status:** Proposed  
**User story:** As the author of a venue adapter, I want one named suite and a stub server that
replays faults, so that every adapter is held to the contract and the runtime's reconnect and
ordering fixes are proven against the failures that hurt the Java stack.

**Acceptance criteria:**

- `fbc-conformance` provides the named suite of design §6 as a macro an adapter crate invokes
  with its factory and fixture directory: `fee_sign`, `ids_roundtrip`, `restart_cid`,
  `caps_truthful`, `commands_selfcontained`, `amend_ack`, `mixed_batch`, `unknown_on_timeout`,
  `resync_after_reconnect`, `subscriptions_idempotent`, `continuity`, `decoder_deterministic`,
  `encode_deterministic`, `price_grid` and `signing_golden`, among the others design §6 names.
- The stub server plays fault scripts: a reconnect storm (340 reconnects in 8 minutes),
  duplicate subscription acks, NEW or PENDING_CANCEL after CANCELED, equal-key partial and
  cancel, fills before order events, id-less error frames, an idle close, silence after
  subscription, and a journal-consumer stall (design §6).
- The toy venue from BT-102 passes the suite, and a deliberately broken toy (an absent
  capability that still sends bytes) fails `caps_truthful`.

## Epic F: Hibachi

Decision 0016 ordered Hibachi (`fbc-venue-hibachi`) after Paradex order entry had traded live,
which it did on 2026-10-17/18; decision 0117 supersedes 0016 and keeps Hibachi's implementation
going. The owner set this epic's scope on 2026-10-19 (to the coordinator). He asked "while that
is going on, can we start implementing hibachi in FBC?"; to "What should the Hibachi round build
now?" he chose "MD + signer + runtime prep (Recommended)": "Market data, the md_watch sample,
signing parameters, the offline signer, and the runtime's WS auth headers, two-socket session
and nonce source. Order entry waits for the cancel-on-disconnect decision." To "How do we settle
Hibachi's cancel-on-disconnect, which decision 0058 still refuses?" he chose "Probe only": "Skip
asking. Rely on a supervised probe's evidence for the record." To "Which Hibachi account should
the Rust stack use?" he chose "Separate account + key (Recommended)": "A new Hibachi account
only Rust uses, so nonces, the account-wide cancel-all and rate limits never collide with the
Java instances." To "First Hibachi market for Rust?" he answered "ETH" (the other options
offered, and why, are in the owner's private notes).

The coordinator's defaults, which the owner was told on 2026-10-19 and did not object to:
ECDSA secp256k1 signing only at first (Java production's scheme; HMAC later if ever);
Hibachi's MM-partner-only book topic stays out of this public repository until its entitlement
is clear; and, since no public Hibachi testnet is confirmed, the cancel-on-disconnect probe is
an owner-run, supervised, minimum-size post-only order on Hibachi mainnet from the separate
account unless the owner obtains testnet access.

BT-601 to BT-603 open no order path. Decision 0058's refusal stands for Hibachi order entry
until a new record, based on the probe's evidence, supersedes its Hibachi sentence; BT-604
begins with that record. On 2026-10-22 the owner had BT-601 to BT-603 cut down as BT-604 was on
2026-10-20: each story states what it delivers and how that is proven, and its detailed rules
live in the tickets that implement it. Those tickets carry the facts the rules rest on, from the
Java library (`commons/hibachi-common-api`, `implementations/*/hibachi-*`,
`market-data-collector`), the public SDK (`hibachi-xyz/hibachi_sdk` at 14a76b9,
`python/hibachi_xyz`) and Hibachi's API docs, cited by file, and from the owner's reads of two
public Hibachi sources on 2026-10-22, the `orderbook` feed and the settled funding history,
cited only for what they show: beyond the spacing of the funding settlements, which BT-601
states as the settlement interval, their measurements stay in his private notes (0009). Fixtures
are hand-built from those shapes and SYNTHETIC: never a recorded production frame, a credential
or an account id (0009). No test or agent sends anything to Hibachi.

### BT-601 — Hibachi market data from the anonymous feed, and md_watch on ETH

**Status:** Proposed  
**User story:** As a trading program that will quote on Hibachi, I want its instruments
discovered with the grid the book actually quotes on, and its public book, touch, trades, mark,
funding and spot decoded into normalized events, so that I can watch a Hibachi market beside
Paradex and Binance before any order path exists.

**Acceptance criteria:**

- `fbc-venue-hibachi` discovers each contract from `/market/exchange-info` into an
  `InstrumentSpec` with the venue's own price grid, sizes, signing parameters and session
  calendar, and the book's quote grid, never a placeholder. Its capabilities declare
  `exec: None` and `Readiness::Record` with a source on every value (0003, 0015).
- Each contract's trading status is mapped conservatively: only a live contract on an exchange
  in normal operation trades, and an absent, null or unlisted status is refused. After
  discovery the status is re-read and reported to the consumer as it changes, each scheduled
  halt at its time, and that lands before any Hibachi order path quotes (0003, 0111).
- The anonymous `/ws/market` feed decodes into normalized book, touch, trade, mark, funding and
  spot events. No exchange timestamp or size is synthesized, and no touch stays in force once a
  frame can no longer confirm it. Funding's settlement interval is stated as one hour, from
  Hibachi's settled history, and the funding rate is never scaled by an interval until the
  owner's evidence shows what it is a rate for.
- Hibachi's book feed carries no sequence number, and the book is never presented as valid when
  a frame shows it may be wrong. Each frame is checked against the venue's window bounds before
  any of its events is pushed, and a book that fails is gapped and recovered from a fresh
  snapshot, first by resubscribing on the same connection, which leaves the other books there
  valid. Its levels are declared as buckets of the quote grid before a simulation or a quote
  reads them. Hand-built SYNTHETIC fixtures under `fixtures/hibachi` and a stub test on a paused
  clock pin each case (0003, 0023, 0039).
- The market-data conformance checks pass on fixtures under `fixtures/hibachi`, with the
  order-entry checks skipped by name, and decoder replay of a journal rebuilds the book
  byte-identically. Hibachi's MM-partner-only book topic is neither planned nor decoded (0006,
  0009).
- `md_watch` takes `--hibachi <symbol>`, ETH/USDT-P first beside `--binance ETHUSDT`; its test
  drives the Hibachi wiring against a local stub server, and nothing in the repository runs it
  against Hibachi.

### BT-602 — The offline Hibachi signer

**Status:** Proposed  
**User story:** As the owner, I want Hibachi's orders, modifies, cancels and cancel-all signed by
a hand-written offline signer checked byte for byte against the Java library, so that order
entry starts from a proven signer that never needed a connection to be tested.

**Acceptance criteria:**

- `crates/venues/fbc-venue-hibachi/src/sign` (a review path) packs and signs offline every
  command Hibachi order entry may sign (place, modify, cancel, cancel-all and the
  cancel-on-disconnect arm), with ECDSA secp256k1 only and no HMAC path (0009).
- Golden vectors from a Java oracle on a SYNTHETIC key under `fixtures/hibachi/signing` pin
  every packed payload byte for byte and every signature, and the buffer of Hibachi's worked
  signing example is reproduced (design §6 `signing_golden`).
- A price or quantity off the instrument's grid is refused before signing, never rounded onto
  it.
- The private key reaches the signer only through the venue crate's `src/auth` (a review path),
  from `Secrets`. Neither the key nor a signed payload is logged, and the crypto crate passes
  the licence gate (0009, 0017, 0043).

### BT-603 — Runtime prerequisites for a venue on two authenticated sockets

**Status:** Proposed  
**User story:** As the author of the Hibachi adapter, I want the runtime to authenticate a
WebSocket upgrade with headers, run one order-entry session over two sockets, and issue nonces
from the wall clock, so that Hibachi order entry, once a record allows it, is codecs and a
capability table only, as BT-102 promises.

**Acceptance criteria:**

- A planned endpoint's credential headers go on the WebSocket upgrade of every connection and
  reconnect, a market-data socket sends none, and no credential reaches the journal's bytes, a
  log line or an error (0006, 0009, 0116).
- Hibachi's credential module (the venue crate's `src/auth`, a review path) authenticates
  private REST and the trade and account socket upgrades. It keeps the API key, the account id
  and the account stream's listen key out of the journal, logs and errors, and reads a test
  connection as an `AccountSummary` or a typed refusal, all with synthetic credentials (0009).
- One order-entry session drives every connection its plan names, each in its own epoch,
  routing each frame to the stream its effect names and stamping the events of all of them in
  one ingest order, proven with the conformance toy on two local servers (0115).
- A production nonce source issues monotonic wall-clock microseconds within the caller's
  window, never reissues a nonce an earlier journal holds, and its nonces replay
  byte-identically without the clock (0006, 0114).
- Nothing in this story places a Hibachi order: Hibachi's capabilities keep `exec: None`, and
  this story leaves the session's cancel-on-disconnect gate as 0058 and 0121 set it.

### BT-604 — Hibachi order entry, gated on the cancel-on-disconnect probe

**Status:** Proposed  
**User story:** As the owner, I want to place, modify and cancel Hibachi orders from the
separate Rust-only account, but only after a supervised probe has shown what Hibachi's
cancel-on-disconnect does, so that no Hibachi order rests unprotected through a dropped
connection.

Depends on BT-601, BT-602 and BT-603.

**Acceptance criteria:**

- Before any order-entry ticket other than the probe's starts, a merged decision record, based
  on the evidence of the owner-run cancel-on-disconnect probe, supersedes 0058's Hibachi
  sentence. It cites the probe's run record (date, scenarios, observed order states and times,
  and which scenarios it marks inconclusive and why). It rests on no inconclusive scenario, a
  scenario being inconclusive unless reads of `/market/exchange-info` through its window showed
  the exchange `NORMAL` and the market `LIVE`; on none the probe's two runs did not both find
  conclusive and agreeing; and on no cancel reason alone, since Hibachi has been seen to report
  a cancel it started itself as `USER_CANCELED` (Java `HibachiConfiguration.java`). It states
  the cancel delay observed for each kind of drop the probe runs, a silent loss of the link
  included (one that sends Hibachi nothing, so only Hibachi's own idle close of the connection
  can notice it: Java `HibachiTradeWebSocketClient.java`); what a consumer must assume for a
  silent loss, declaring no protection the probe did not show; and what the probe's silent loss
  cannot show, since its REST reads still reach Hibachi meanwhile, so it shows the idle close
  over a working path rather than a partition. It declares what
  `orders.enableCancelOnDisconnect` does (its scope, per connection as 0080 has it or
  account-wide as 0121 has it; whether it re-arms per connection; whether it covers orders
  already open) and so what cancel-on-disconnect Hibachi declares, or that 0058's refusal
  stands; and where the probe did not show an order cancelled after a silent loss, it states
  whether 0058's refusal may still be lifted, and on what grounds, against 0058's "What would
  show this was wrong". Until it merges, 0058's refusal stands for Hibachi order entry.

## Epic G: QFEX

### BT-701 — QFEX public market data before order entry

**Status:** Proposed  
**User story:** As a trading program evaluating QFEX, I want its public touch, depth and
trades normalized through the same runtime, so I can record and replay the venue before any
private trading path is enabled.

**Acceptance criteria:**

- `fbc-venue-qfex` plans the public MDS WebSocket, sends documented subscriptions and decodes
  BBO, the pulsed level2 window and public trades into exact normalized events. Its factory
  declares `exec: None` and `Readiness::Record` (0117).
- Hand-built fixtures from QFEX's published schemas prove timestamps, exact price and size
  conversion, malformed-frame atomicity, and subscription validation.
- Instrument discovery is a separate ticket, and private order entry is BT-702; only BT-702's
  private-path evidence can lift the recording ceiling.

### BT-702 — QFEX order entry, proven on pre-production before production admits it

**Status:** Proposed  
**User story:** As the owner, I want to place and cancel QFEX orders from an explicitly chosen
primary account or subaccount through fbc-oms and the one runtime, but only once owner-assisted
runs on QFEX's pre-production environment, or on production under its host-guarded probe mode
(0143, 0148), have shown what its replies, its cancel-on-disconnect and its resync actually do,
so that no QFEX order reaches production on behaviour its pages leave open.

Depends on BT-701 and BT-502: QFEX discovery (FBC-e3g7, under BT-701) gives order entry its
instruments, and BT-502's conformance suite runs on its factory.

**Acceptance criteria:**

- QFEX's HMAC signer and private authentication live in the venue crate's `src/sign` and
  `src/auth` (review paths), proven on SYNTHETIC vectors under `fixtures/qfex`, with credentials
  reaching them only as `Secrets`. No credential or account identifier appears in clear in a
  journal record, a log line or an error (0009, 0043). The provider account is named
  explicitly and bound to the consumer's `AccountKey`, with no fallback to the primary account
  (0122 items 1 to 3).
- Order entry covers the owner's v1 scope in 0132's Context: limit GTC, post-only (ALO) and IOC
  places, with native modify refused until a capture settles it, and cancels and queries by the
  venue's order id only (0132 item 6). Every place and cancel goes through an fbc-oms
  authorization (0013). A reply settles only the request it names, and a place unanswered at
  its deadline ends `Unknown` and is never resent (0005, 0132 item 8). A rate refusal holds the
  shared provider-user budget and settles nothing (0123, 0126, 0128). Decoder replay of a
  redacted journal gives the same events and effects as live (0006), except where the
  echo-redaction record (FBC-qyqw) narrows that for frames that echo a request.
- Each epoch's account-wide cancel-on-disconnect arm, sent under the consumer's explicit
  authority, is answered only as the pre-production capture shows, and the drop test shows
  what a graceful close, the arm and an abrupt drop each cancel (0058, 0121; 0132 items 1, 2
  and 4).
- The resync is one bracket of order pages, positions and missed fills. It is declared
  untrustworthy and seeds no position until a later record makes it trustworthy (0055; 0132
  item 5).
- Order entry opens only under the host-guarded pre-production probe mode (0132 item 6) and
  runs only as owner-assisted runs (0067; 0132 item 7) on QFEX's pre-production environment,
  with the primary and subaccount credentials QFEX supplies. The runs' report answers each
  question 0132's Consequences list for the primary account and for a subaccount, and their
  scrubbed evidence lands under `fixtures/qfex/exec-recorded/` (0009).
- Stage one of the probe, which arms and places nothing, may also run on QFEX production: under
  the host-guarded production probe mode, which admits only QFEX's production origins, behind
  the probe's `--production` flag, its registries carrying no testnet declaration (0143). A
  capture from either environment then decides how the arm is answered, where the criterion
  above names the pre-production capture, and production stays `exec: None` under every
  configuration but that probe mode, which is no admission of QFEX order entry (0143 item 4).
  Stages two and three, which place, may also run on production under that mode, behind
  `--production` and `--sole-trader`, with `qfex.exec.production_places` set to
  `probe_place_stages`: each place is a post-only GTC or a limit IOC at the instrument's minimum
  size, and their registries are declared `CodProbeRun::owner_supervised_places` on a flat hand
  seed (0148). Where the criteria above name pre-production runs, the drop test and the place
  stages' evidence may then come from either environment. That too admits no QFEX order entry
  (0148 item 1).
- Every `ExecCaps` value cites a QFEX page or a captured fixture (0054), and the named
  conformance suite passes on the QFEX factory (0025).
- Production stays `exec: None` and `Readiness::Record` until a merged record admits QFEX order
  entry under 0117 on this evidence, for the accounts the evidence covered (0132 item 4). That
  record also makes the resync trustworthy with a measured `snapshot_lag_bound` (0109; 0132
  items 4 and 5 and its Consequences).

## Epic H: Monaco

The owner asked for Monaco on 2026-12-17. Decision 0180 adds it beside QFEX, keeps its first version
small, and has the library sign in as a delegated agent that cannot withdraw. Monaco takes orders over
HTTP (0181), and the protection it offers is a timer (0182), so BT-801 gives the runtime both, under no
venue's name. Order entry opens on Monaco's testnet first. The facts each ticket rests on are cited there
from Monaco's public pages. Fixtures are hand-built and SYNTHETIC until the owner's testnet run.

### BT-801 — Order entry over HTTP, protected by a dead-man timer

**Status:** Proposed  
**User story:** As a trading program on a venue that takes orders over HTTP and has no
cancel-on-disconnect, I want the one runtime to send those orders and keep the venue's dead-man timer
running, so that no order goes out unprotected or is sent twice.

**Acceptance criteria:**

- A place or cancel carried by an HTTP request ends as answered, as `NotSent` with nothing written, or as
  `Unknown` once at its deadline. A stub server counts each request at most once. No place goes over HTTP on
  a venue whose protection would not cover it (0181).
- On a dead-man venue no place is written before the resync has ended and every timer is accepted, nor when
  it could still be in flight as the protection runs out. A cancel is written in every one of those
  states (0182).
- A place whose connection is still opening when its market's protection, its epoch or its own deadline
  ends is never written, the shard stalled past all three included (0181).
- With refreshes refused, the shard stalled past the timer, or a connection that keeps dropping before its
  resync ends, the stub's timer fires, and the session resyncs and refreshes again before its next place.
- A session on a dead-man venue is refused without the consumer's explicit authority for each market, since
  the timer cancels every order the account has there, ours or not (0182).
- Back-to-back HTTP requests to one host share a connection, and a request whose bytes were written is
  never repeated on another.

### BT-802 — Monaco public market data, recorded and replayed

**Status:** Proposed  
**User story:** As the owner evaluating Monaco, I want its book, touch, trades, funding and trading status
through the same runtime, so that I can record the venue before any order path exists.

**Acceptance criteria:**

- Discovery lists each active Monaco perpetual with its exact tick, size step, minimum and maximum size,
  and never takes a spot market for the perpetual that shares its symbol.
- The book built from the `depth` channel equals the book each later snapshot states. A broken link gaps
  that book until its next snapshot.
- A halted, post-only or delisted market is reported as such each time it changes (0130).
- `md_watch` prints a Monaco market's touch, trades and book with no credential.
- Decoder replay of a recorded journal gives the same events (0006).

### BT-803 — Monaco order entry, proven on its testnet

**Status:** Proposed  
**User story:** As the owner, I want to place and cancel Monaco orders through fbc-oms with a key that
cannot withdraw, and to see on Monaco's testnet what its answers, timer and snapshots actually do, so that
no mainnet order rests on behaviour I only read about.

Depends on BT-801, BT-802 and BT-502's conformance suite.

**Acceptance criteria:**

- The agent wallet's key, the session keys and a request's signature appear in no log line, error or journal
  record in clear (0009, 0043, 0180).
- Every place and cancel goes through an fbc-oms authorization (0013), and a place whose fate is not known
  is never sent again (0005).
- A fill counts once, whether heard live, read again after a reconnect, or both, including a taker order
  filled by several trades.
- The named conformance suite passes on the Monaco factory (0025), and every `ExecCaps` value cites a
  Monaco page or a captured fixture.
- The owner's testnet run reports, with scrubbed evidence, each of: whether the timer cancels on time,
  reaches an order placed from another sign-in, and protects again once set after it fired; how far the
  order snapshot, the positions and the trade history lag; how soon a place and a cancel are answered; and
  what a reconnect shows. Each item not shown is named as not shown.
- Mainnet order entry stays refused until a merged record admits it on that evidence (0180).

### BT-804 — A supervised Monaco mainnet session

**Status:** Proposed  
**User story:** As the owner, I want one short supervised session on Monaco mainnet under my own caps, so
that I can decide whether the venue goes to the private consumer.

Depends on BT-803.

**Acceptance criteria:**

- The session refuses to start without the mainnet flag, the sole-trader flag, both caps, a timer length
  and a duration, naming what is missing (0113).
- Stop cancels every order of ours, and a read of the account afterwards shows none resting.
- A position that disagrees with the fills after one re-read stops the session (0094).

## Epic I: GRVT

The owner asked for GRVT on 2026-12-26. Decision 0194 adds it and keeps its first version small. GRVT takes
orders over its WebSocket, after a login whose result the handshake carries (0195). Its protection is one timer
for the whole sub-account (0196), and its client id is a 64-bit number (0197). BT-901 gives the shared crates
all three, under no venue's name. The first order-entry run is on production, under a fence its own record
sets (0194). Whether someone may trade on GRVT is for each consumer of this library and GRVT's terms. Fixtures are
hand-built and SYNTHETIC until the owner's run.

### BT-901 — A login before the handshake, an account-wide timer and a 64-bit client id

**Status:** Proposed  
**User story:** As a trading program on a venue that wants a fresh login for each connection, protects a whole
account with one timer and takes only a 64-bit client id, I want the one runtime to handle all three, so that a
reconnect needs no help from me and no order rests unprotected or unrecognised.

**Acceptance criteria:**

- Each connection attempt logs in afresh. A login that is refused, or never answered, fails that attempt under the
  consumer's pacing, with nothing opened (0195).
- No API key, cookie or account id appears in a journal, a log line or an error (0195).
- On a venue with an account-wide timer, no market takes a place before the timer's first refresh on that epoch is
  accepted, nor from the margin before the protection ends. A cancel is written in each of those states (0196).
- A second session for an account whose lease a session holds is refused, and so is one without the consumer's authority
  for the whole account (0196).
- A 64-bit client id reads back as the id it was made from, is at least 2^63, and stays above every earlier one
  after a restart that kept the high-water mark (0197).

### BT-902 — GRVT public market data, recorded and replayed

**Status:** Proposed  
**User story:** As a user of this library evaluating GRVT, I want its book, touch, trades, funding and trading
status through the same runtime, so that I can record the venue before any order path exists.

**Acceptance criteria:**

- Discovery lists each active perpetual on the order book with its exact tick, smallest size, smallest order value
  and signing parameters, and refuses an answer that lacks one, naming the field.
- The book built from the delta channel equals a snapshot taken at the same event time. A broken link gaps that
  book until its next snapshot.
- A ticker frame that carries only what changed never clears a value it leaves out.
- Trades sent as history on subscribing are never reported as live.
- `md_watch` prints a GRVT market's touch, trades and book with no credential.
- Decoder replay of a recorded journal gives the same events (0006).

### BT-903 — GRVT order entry, proven on production by a small run

**Status:** Proposed  
**User story:** As a user of this library, I want to place and cancel GRVT orders through fbc-oms with a key that
can only trade, resting on what a run on GRVT showed, so that I do not rely on behaviour someone only read about.

Depends on BT-901, BT-902 and BT-502's conformance suite.

**Acceptance criteria:**

- The signer matches vectors made by an independent implementation, on synthetic keys.
- Every place and cancel goes through an fbc-oms authorization (0013), and a place whose fate is not known is never
  sent again (0005).
- GRVT's answer to a cancel ends no order, and a create that arrives after its cancel expired is still found and
  cancelled (0194).
- A fill counts once, whether heard live, read again after a reconnect, or both.
- The named conformance suite passes on the GRVT factory (0025), and every `ExecCaps` value cites a GRVT page or a
  captured fixture.
- The owner's run reports, with scrubbed evidence, each of: whether the timer cancels on time, covers orders already
  open and protects again once set after it fired; how far the open orders, positions and fills lag the stream; how
  soon a place and a cancel are answered; and what a reconnect shows. Each item not shown is named as not shown.
- Order entry on production stays refused outside that run's mode until a merged record admits it on that evidence.

### BT-904 — A supervised GRVT production session

**Status:** Proposed  
**User story:** As the owner, I want one short supervised session on GRVT under my own caps, so that I can decide
whether the venue goes to the private consumer.

Depends on BT-903.

**Acceptance criteria:**

- The session refuses to start without the production flag, the sole-trader flag, both caps, a timer length and a
  duration, naming what is missing (0113).
- Stop cancels every order of ours, and a read of the account afterwards shows none resting.
- A position that disagrees with the fills after one re-read stops the session (0094).
