//! QFEX's trade WebSocket codec (FBC-zeb0, BT-702): [`QfexExec`] authenticates each connection,
//! subscribes to the account's private channels, feeds every rate refusal back to the shared
//! provider-user budgets, reads the private state QFEX sends, and encodes the v1 order
//! commands (FBC-blcw, `order.rs`). Recording-only it normalizes nothing and settles no
//! command; in a probe mode, under `production_supervised` or `production_reconnecting`, or with
//! no mode, it decodes the
//! private state into events, and settles the arm by its own echo, a cancel by the
//! `order_response` naming its order (FBC-jxau), and a place by the `order_response` echoing its
//! client id and symbol exactly (FBC-jdj7).
//!
//! It runs in one of five modes:
//!
//! - **Recording-only** ([`QfexExec::new`]), what a test builds: it refuses the
//!   cancel-on-disconnect arm, and ends its epoch on every private state frame and on a resync.
//!   The factory never builds it: with `qfex.exec.mode` absent, `caps.exec` stays `None` and
//!   the factory builds no order-entry codec (decisions 0117, 0122).
//! - **The probe** ([`QfexExec::probe`], decision 0132 item 6, FBC-mfey), which the factory
//!   builds under `preprod_probe` or `production_probe` alone (decision 0143 item 2), its caps
//!   [`probe_exec_caps`] in both. Under `production_probe` alone, loopback origins included, it
//!   refuses every place, batch place and amend `NotSent(Unsupported)`, whatever the epoch and the
//!   order, though its caps declare places (FBC-5d7x, decision 0145), unless
//!   `qfex.exec.production_places` is `probe_place_stages`: then it encodes a single place only as
//!   a post-only GTC or a limit IOC at exactly the instrument's `min_size`, refusing every other
//!   place, batch place and amend `NotSent(Unsupported)` before the epoch is read, one below the
//!   minimum `Unencodable` as in every mode (FBC-qnv1, decision 0148 item 4); in every other way
//!   it is alike in both. It encodes one cancel-on-disconnect
//!   arm per epoch, and refuses unsent every later arm on that epoch and every disarm (item 1), so
//!   at most one arm is in flight on a connection. Only the arm's own echo answers it
//!   (`echo::arm_echo`), on its epoch, while it is in flight on the authenticated stream: an ack
//!   accepts it at `AckLevel::Final`, as FBC-291a's capture of QFEX production shows
//!   (`fixtures/qfex/exec-recorded/arm-production/`, decision 0143 item 4), and an err rejects it
//!   unless its code is `RateLimited`, which holds every frame budget for its kept hint and answers
//!   nothing, the arm then failing at its deadline whatever echoes it later (decision 0132 item 1,
//!   as 0147 item 1 reads 0134 item 5). An echo with a member added or a value of another type, a
//!   cancelled order and a position answer nothing; an arm nothing answers ends `Unknown` at its
//!   deadline, and the session ends a rejected or unknown arm's epoch (decision 0058). The journal
//!   keeps the arm's echo and, while the arm is the only request in flight, the shape of every
//!   other echo (item 3, as 0134 item 7 narrows it; `echo.rs`); an answered arm is in flight no
//!   more, so its answer closes that window, as a page of its resync in flight does. The codec
//!   decides the answer on the bytes the journal keeps, so replay answers the arm where live did.
//!   Its epoch stays open on private state, which it decodes (below), and its resync is decision
//!   0132 item 5's (`resync.rs`): a signed positions read, the open orders' pages and the trades of
//!   the orders it placed, pushed in one bracket once every read has answered, or a reconnect at
//!   its own deadline; its caps declare the snapshot untrustworthy, so no resync seeds a position.
//! - **No probe mode** ([`QfexExec::unprobed`], FBC-aecm), for a configuration with no
//!   `qfex.exec.mode`: the probe's codec without the probe's fences. It authenticates, arms,
//!   decodes, settles and resyncs as under `preprod_probe`, but for the resync's trades read and
//!   the orders it holds, which decision 0164 decides (below), so every paragraph below that
//!   says "in a probe mode" describes it too, and what it refuses unsent is what `order.rs`
//!   refuses in every mode, the instrument's listed shapes included (decision 0136): neither
//!   0145's refusal of every place nor 0148 item 4's place stages' fence applies to it. Its
//!   settings are the probe's keys, read by the probe's rules, and its trade and REST origins
//!   must be loopback addresses ([`crate::probe::unprobed`]). That rule assumes a direct
//!   connector, which the caller ensures as the probe ensures it for its own (decision 0132
//!   item 6): through a SOCKS5 proxy a loopback origin is the proxy host's.
//!
//!   The factory never builds it: with `qfex.exec.mode` absent, `caps.exec` stays `None` and
//!   the factory builds no order-entry codec (decisions 0117 and 0122 item 4, 0143 item 2). Its
//!   constructor is public, and this crate's tests build it, through a factory of their own that
//!   declares the probe's caps and plans a loopback stub alone (`tests/unprobed.rs`). Decision
//!   0166 wires the same codec into the factory under `production_supervised`, through a
//!   constructor of its own and under three fences (below), as decision 0175 does under
//!   `production_reconnecting`, and leaves this one's loopback rule
//!   standing (its item 2). Decision 0163 decides both:
//!   - its item 3 keeps FBC-blcw's refusal of the arm and FBC-zeb0's rule that a private state
//!     frame ends the epoch for the recording-only codec alone, amending decision 0132's Order
//!     of work as 0143 item 4 reads it, so this codec arms and keeps its epoch open as the
//!     probe's does;
//!   - its item 4 reads decision 0122 item 4's offline synthetic proof as including those
//!     tests' sessions against a loopback stub, through a factory a test defines, while no
//!     `ExecSession` opens QFEX's own plan outside a probe mode.
//!
//!   Its resync's read of missed fills is decision 0164's (`resync.rs`, amending 0132 item 5,
//!   0147 items 2 and 3 and 0163 items 2 and 5), since QFEX production listed an account's
//!   earlier trades whatever `start_ts` said (FBC-qc6y): once the `get_user_orders` pages end it
//!   reads, one page in flight, the `get_user_trades` of each order it holds with a venue id and
//!   placed on an earlier opening, in the order sent, by that venue id
//!   (`{"type":"get_user_trades","params":{"limit":L,"offset":O,"order_id":"V"}}`, no start
//!   time), and replays every fill its rows list. A row of another order, or of the order on
//!   another symbol, rows past its quantity, a full page adding no new trade, a page past
//!   `floor(q / L) + 1`, or a trade heard live on an earlier opening that the read leaves out each
//!   ends the epoch, counted. An order shown ended while its fills heard live fall short of the
//!   filled part a `FILLED` or `IOC_PARTIALLY_FILLED` stated is held, owing (FBC-tfxk's race),
//!   and at each `ResyncEnd` the codec forgets every order but those the pages listed open and an
//!   owing order not yet read since it became owing. Under either probe mode decision 0132 item 5
//!   and 0147 stand as decision 0173 amends them (`resync.rs`): an order shown ended short of its
//!   stated part is held owing there too, its send time bounding the start time, until a
//!   `fill_response` makes up the part or a finished resync whose trades read began after it went
//!   owing forgets it. Decision 0166 item 12 admits the read on production on FBC-0hkx's capture;
//!   under `production_supervised` its fence (a) leaves no order placed on an earlier opening, so
//!   the read is never sent.
//!
//!   With both of the consumer's history keys set (`qfex.exec.history_reread` and
//!   `qfex.exec.history_wait`, decision 0174 items 1 and 2, read by [`crate::probe::unprobed`] and
//!   refused under every mode), the epoch's own resync, as it pushes `ResyncEnd` and before it
//!   forgets anything, watches each order it holds with a venue id, not seen ended, that its
//!   pages did not list open, and arms a timer of its own at once (`resync.rs`; item 3). Each
//!   firing lets an order go once `history_wait` has passed since its first read, then, while
//!   anything is watched, writes a signed `GET /user/historic-orders` read, Normal traffic, from
//!   the oldest watched send time in whole seconds less 600 s (item 4). A whole answer (2xx,
//!   decoded, fewer than 1000 rows) lists an order when exactly one row names it, written as
//!   `add_order` wrote its client id, and says `CANCELLED` (item 5; a row naming it with an
//!   escape lists nothing and counts as a row naming it); each listed order's trades are read
//!   again by its venue id as decision 0164 reads
//!   them, pushing no fill, and their short last page ends it with one `Canceled(Venue)` update
//!   carrying the larger of its filled part and the lots its trades show. Every other answer
//!   ends nothing and is counted, and the timer fires again `history_reread` after the reads
//!   end. Nothing is cancelled or placed. A new opening clears the read in flight, its trades
//!   reads and the pending timer, keeping the watch; with neither key, none of this runs.
//! - **`production_reconnecting`** ([`QfexExec::supervised`], decision 0175): the codec under
//!   `production_supervised` below, whatever is said of that mode holding for it, but that fence
//!   (a) is lifted and fence (b) asks for no flatness. Every opening authenticates, arms and
//!   resyncs, having forgotten every order an earlier one placed, so its resync sends no trades
//!   read; a page listing a row, or a positions row counting an open order, still ends the epoch;
//!   each non-zero position on a held symbol is a `ResyncPosition`, and one on a symbol not held
//!   ends the epoch. What the consumer keeps is item 6, which nothing here checks: at each
//!   epoch's end it starts its registry, fill ledger and link over, and it reconnects after at
//!   least the lag bound and places on a market it held only once a `position_response` equals
//!   the position stated.
//! - **`production_supervised`** ([`QfexExec::supervised`], decision 0166), which the factory
//!   builds under that mode alone, its caps [`supervised_exec_caps`]: the probe's, with the
//!   resync's snapshot trustworthy and a 6 s lag bound. It is the codec with no probe mode, every
//!   paragraph below that says "with no probe mode" describing it too, its request deadline at
//!   least the 1.5 s risk window (item 3), on `production_probe`'s origins or a loopback stub,
//!   under three fences (item 4), each counted:
//!   - **(a) One connection epoch.** Its second or later `on_open` asks for no nonce
//!     (`nonces_for`), writes nothing, the authentication included, and ends the epoch
//!     (`openings_refused`), so it never authenticates, arms, resyncs or places again; a
//!     connection may still open as the consumer's pacing allows.
//!   - **(b) An empty and flat start.** Its resync ends the epoch before `ResyncEnd` when the
//!     `get_user_orders` page lists any row (`start_listed`), or a row of `GET /user/positions`,
//!     on any symbol, counts an open order or states a non-zero position (`start_not_flat`), so
//!     the session's gate places nothing and nothing is seeded (`resync.rs`).
//!   - **(c) No filled part from a cancel.** The order update it pushes for a `CANCELLED` or an
//!     `IOC_CANCELLED` carries `cum_filled` 0, set once decision 0162 item 2 has read the frame's
//!     own fields, which it still does for the place's second phase; fbc-oms keeps the larger
//!     part an earlier `FILLED` or `IOC_PARTIALLY_FILLED` stated, and fills settle by
//!     `fill_response`. Never `quantity` less the unmeasured `quantity_remaining`, which read as
//!     zero would make each cancel an owed phantom fill.
//!
//!   Neither 0145's refusal nor 0148 item 4's fence applies to it. What the record leaves to the
//!   consumer and the owner (its items 9 and 10) the codec does not check.
//!
//! - **Authentication.** On opening, the authentication frame from `src/auth` (its two nonces
//!   reserved for the open, `nonces_for`) and a timer for QFEX's deadline: the server closes a
//!   connection that has not authenticated within one minute
//!   ([authenticate](https://docs.qfex.com/websocket/channels/trade/authenticate)). The reply is
//!   the page's `{"type":"auth","result":"success"}` or the AsyncAPI's `{"authenticated":true}`
//!   ([trade.yaml](https://docs.qfex.com/websocket/trade.yaml)); anything else, or no reply when
//!   the deadline fires, ends the epoch. The deadline's tag names the epoch's opening, so a
//!   timer of an earlier epoch does nothing.
//! - **Liveness: no client keepalive (FBC-sbbl, decision 0146 item 8).** The codec sends no
//!   keepalive frame and arms no keepalive timer (an order-entry codec's keepalive is its own
//!   timer, decision 0056). Once a connection has authenticated, QFEX's server keeps it alive by
//!   periodically sending WebSocket ping frames
//!   ([authenticate](https://docs.qfex.com/websocket/channels/trade/authenticate)), and the
//!   WebSocket layer answers each with a pong (`tests/liveness.rs`).
//!
//!   The owner's hour-long hold on QFEX production measured this
//!   (`fixtures/qfex/exec-recorded/hold-production/README.md`). After its subscriptions the
//!   connection sent nothing but those pongs until its own close at the hour's end. No ping came
//!   before authentication, a ping came about every 10 s after it, and no server close came in
//!   3600 s. That speaks for production only. Not measured:
//!   - pre-production;
//!   - a lifetime longer than the hour;
//!   - an armed connection.
//!
//!   The same directory's first run recorded a server close with no code during a QFEX outage.
//!   Such a close would end an armed session's epoch: the session reconnects as its pacing
//!   allows and must arm again before it places (decision 0121). Whether QFEX cancels the
//!   account's orders at such a close, and reconnecting during an outage, were not measured.
//! - **Subscriptions, and when the stream is authenticated (FBC-bsou, decision 0132 item 1).**
//!   A successful auth reply sends `order_responses`, `fills` and `positions`, one frame each,
//!   as the AsyncAPI's `subscribe_orders`, `subscribe_fills` and `subscribe_positions` show,
//!   and pushes no connection event. The stream is reported authenticated once per epoch, on
//!   the last of the three `{"subscribed":…}` confirmations, in any order: the session sends its
//!   cancel-on-disconnect arm and resync on that report, so none of the three is outstanding
//!   when they go out, and what the arm cancels reaches a confirmed channel.
//!   Only a channel's first confirmation in the epoch confirms it; a repeat keeps the epoch
//!   open, and an ack (whose echoed channel the journal spans, 0134 item 4) confirms nothing.
//!   Every other frame meanwhile takes the path it takes once the stream is authenticated, and
//!   a confirmation of a channel the codec never subscribes is not recognised. Before the last
//!   confirmation, an err other than RateLimited ends the epoch (0134 item 5), and a
//!   RateLimited one holds the budget with the confirmation still pending. An
//!   `{"unsubscribed":…}` naming one of the three ends the epoch, before or after the report:
//!   the codec never unsubscribes, and without them the session would not hear its cancels and
//!   fills. The authentication deadline runs until the last confirmation, so a confirmation
//!   that never comes ends that epoch only.
//! - **The balance, under `production_reconnecting` alone (FBC-b4l1, decision 0179).** It is for
//!   display, and trading never waits for it. [`BALANCES`]'s subscription goes out once the three
//!   are confirmed, with the stream's report, as Normal traffic. Its confirmation and its
//!   `{"unsubscribed":…}` are counted and end nothing. Each `balance_response` is pushed as
//!   `ExecEvent::Balance` (`available_balance`, and that plus `order_margin` and
//!   `position_margin` as the equity, in USD); one not as documented, or repeating a member, is
//!   counted and pushes nothing, and is no decode error, on which a consumer stops trading. The
//!   journal keeps a balance's numbers in clear, so replay reads the same one.
//!
//!   QFEX refusing the subscription ends nothing either. An err echoing a `subscribe` once the
//!   stream is authenticated is that refusal, whatever its code. Until the epoch's resync has
//!   ended, so with no place in flight, one frame that does not say what it answers is taken for
//!   it too: an err naming no request type, or a frame the codec cannot read or does not
//!   recognise, never one that names private state. QFEX's errors page gives the err and has it
//!   quote the request only "when available", its sample client reads another shape, and no capture
//!   shows this refusal. What else such a frame could answer, the arm, the resync or a cancel, has
//!   its own deadline, and a fill garbled so is in the position the resync states, or leaves the
//!   streamed one other than it, which a consumer checks before it places (0175 item 6). After [`BALANCES_TRIES`] epochs in a row that asked and ended before both a
//!   `balance_response` had come and their resync had ended, the codec asks no more. Every other
//!   mode sends the three alone and recognises neither frame.
//! - **Errs and acks (decision 0134).** The journal keeps an err or an ack that echoes a request
//!   as its shape and the few values item 3 lists (`echo.rs`), and the codec decides from what it
//!   keeps, live as in replay: it blanks the spans `redact_inbound` names before it reads any
//!   frame. A RateLimited err, in every state, is one budget-only `Effect::RateLimited` with the
//!   bucket of a mapped echo `type` and the hint of a kept `message` (0126). Before the stream
//!   is authenticated every other err ends the epoch. Once it is, an err with a request's code
//!   is counted and settles nothing, its request left to end `Unknown` at its deadline, and one
//!   with a code about the session ([`ErrCode::ends_session`]) or an undocumented one ends the
//!   epoch. An ack is counted and settles nothing. The exceptions are the arm's own echo, which
//!   answers the arm as the probe's paragraph says, and is then read as every err or ack is, and
//!   the balance's refusal, above.
//! - **A frame that is not a JSON object**, a frame kept whole among them (which replay reads
//!   as a run of `2`s), is refused (`DecodeError::Malformed`) and ends the epoch, in every state
//!   (0134 item 6). So does a frame that repeats a member or matches two envelopes. The balance's
//!   paragraph above has the exceptions, under `production_reconnecting` alone: the one frame
//!   taken for its refusal, and a `balance_response` that repeats a member.
//! - **Private state.** An `order_response` whose status is `RATE_LIMITED` holds every frame
//!   budget, cancels included, and so, in the modes that decode, does a `get_order_response`
//!   with that status: only a request's echo names a bucket (0126), and neither frame carries
//!   one, though the second answers queries alone. Recording-only, every other private state frame
//!   is inspected, each number exactly ([`PrivateState`]), with no event, and ends the epoch
//!   (FBC-zeb0), and a resync asks to reconnect. In a probe mode, where FBC-zeb0's rule no
//!   longer holds (decision 0143 item 4), and in the codec with no probe mode (FBC-aecm, where
//!   decision 0163 item 3 keeps it from holding), each is decoded (`private.rs`, decision
//!   0132 items 5 and 8) with the epoch kept open: an `order_response` into an order update, a
//!   live `FILLED` ending the order only when its `quantity_remaining` is zero, its post-only
//!   and reduce-only flags where it echoes them (FBC-jdj7); one of a reject status into no
//!   update, but the refusal of the place it names or an error no request carries, as the
//!   commands' paragraphs below say; a `fill_response` into a fill keyed by its `trade_id`; a
//!   `position_response` into the account's position; a page no read asked for into nothing; a
//!   `get_order_response` into nothing, as the next paragraph says; and one on a symbol the spec
//!   table does not hold into nothing, counted (decision 0147 item 2).
//!   Each event carries no venue time. A frame not as documented, an unmapped status among them,
//!   is a decode error and pushes nothing; only a frame the codec does not recognise ends the
//!   epoch. A page the resync asked for is read by the resync (`resync.rs`).
//! - **The answer to a query (FBC-1ef2).** QFEX's
//!   [get_order page](https://docs.qfex.com/websocket/channels/trade/get_order) and trade
//!   AsyncAPI, read 2026-12-11, answer a `get_order` in an envelope of its own, a
//!   `get_order_response` holding an `order_response`'s members. No capture shows this answer:
//!   the probe, which took the captures, sends no `get_order`. In every mode that decodes it is
//!   held to an `order_response`'s shape (`private.rs` says where more loosely), counted
//!   (`order_answers`) and pushes nothing, asked for or not, with the epoch kept open; one not
//!   as documented is a decode error, as above. So a query still ends `Unknown` at its deadline
//!   and leaves its order to fbc-oms's Unknown ladder as it was (decision 0156's Consequences).
//!   The answer ends, revives and shrinks no order, settles no cancel or place, and holds no
//!   query as answered, whatever it states: the records do not say which query it answers, what
//!   its `status` and `quantity_remaining` mean or how QFEX answers for an order that has ended
//!   (FBC-39up). Until its deadline, then, the query counts as in flight, answered or not, and a
//!   cancel of the same order sent meanwhile is rejected by no `NO_SUCH_ORDER`, as the cancels'
//!   paragraph below says, though the order's `CANCELLED` accepts it. The recording-only codec
//!   does not recognise the answer and ends its epoch on it, as it does on every private state
//!   frame.
//! - **Commands.** A limit GTC, ALO (post-only) or limit IOC place, and a cancel or an order
//!   query by the venue's order UUID, each one frame naming its request with the consumer's
//!   deadline and labelled with its command's traffic class, sent only on an authenticated
//!   epoch (`NotSent(Disconnected)` otherwise); everything else is refused unsent (`order.rs`),
//!   and under `production_probe` every place too, before the epoch is read (decision 0145), or
//!   with `qfex.exec.production_places` every place but the place stages' two shapes at the
//!   minimum (`order::staged`, decision 0148 item 4), but the probe's one arm per epoch, [`ARM`],
//!   charged as the rate page's 0.1 for `cancel_on_disconnect` under `Control`, which charges both
//!   buckets since the page names none for it. While the resync's open-order pages run, a query
//!   is refused `NotSent(Backpressure)` with nothing written: item 5 allows one reply of a kind
//!   in flight and takes a query's answer for an `all_orders_response`, as the pages'. QFEX's
//!   pages now give each an envelope of its own, so by them neither could be read as the other,
//!   but no capture shows it, and the refusal stands until a record changes it (FBC-39up).
//!   No reply settles a request but the probe's arm, as above, its cancels and its places
//!   (decision 0132 item 8), each answer pushed before the order's update:
//!   - **A cancel** (decision 0177 items 4 and 5), the order id compared exactly. A `CANCELLED`
//!     `order_response` accepts at `AckLevel::Final` every cancel in flight that names its order,
//!     in the order sent, each under its own request. A `NO_SUCH_ORDER` one rejects the earliest
//!     sent of them `RejectKind::NotFound` and ends nothing; while a query of the order is in
//!     flight too it settles nothing, counted (`replies_naming_several`), since it does not say
//!     which it answers.
//!   - **A place** (FBC-jdj7), once the place stages' captures showed every `ACK`, end and fill
//!     echoing our client id byte for byte (`fixtures/qfex/exec-recorded/places-production/`):
//!     the first `order_response` while it is in flight whose `client_order_id` and `symbol`
//!     are the place's, byte for byte as written (an escaped or re-cased echo is not), answers
//!     it, its item naming our client id and the `order_id`. `ACK` accepts it at
//!     `AckLevel::Provisional`, as the caps' `AckModel::TwoPhase` gives (item 6); `FILLED`,
//!     `IOC_PARTIALLY_FILLED` or `IOC_CANCELLED` accepts it at Final, as executed; and a status
//!     of the enums page's refusals (`private::REJECTS`) rejects it with the status as its
//!     code, and is no update.
//!   - **A place's second phase and its refusal** (decision 0085's `two_phase_ack`: a final
//!     acceptance or an asynchronous reject; decisions 0162 and 0177). The codec holds each place
//!     an `ACK` accepted, with the `request_id` that `ACK` carried, until its order ends, until
//!     something has filled it and it is final, or until its epoch ends:
//!     - a `CANCELLED` naming its order that carries that `request_id`, with nothing filled,
//!       refuses it (`ExecEvent::AsyncReject`, `PostOnlyWouldCross` for a post-only place and
//!       `Other` otherwise). That the two share an id, and that a cancel's `CANCELLED` carries
//!       another, so that a cancel of ours in flight does not matter, is what the owner's
//!       production journals show (0177's Context): QFEX's trade AsyncAPI does not say what a
//!       `request_id` is. Ids are compared as written, byte for byte, and one absent, null,
//!       empty, written with an escape or of another type is none. Nothing filled means that no
//!       `fill_response` and no executed status has named the order since its `ACK`, and that
//!       the `CANCELLED` itself does not state a part filled and a part left; its
//!       `quantity_remaining` alone is not read for it, since the committed captures zero it and
//!       no page says whether a cancelled order's is what was left or zero;
//!     - every other `CANCELLED` is a cancel, ours or QFEX's: a place still provisional is
//!       accepted at Final first, its `ACK` having stood, and nothing is refused. An IOC's is
//!       read as any place's: QFEX's order page has one end an IOC's remainder, after a `FILLED`
//!       that may state a part (0164 item 2), and no capture shows one. QFEX ends an IOC
//!       unfilled with `IOC_CANCELLED`, an executed status;
//!     - an executed status naming its order accepts it at Final;
//!     - a reject status echoing its client id and symbol exactly refuses it, with the status as
//!       its code;
//!     - and otherwise the first `position_response` of its instrument after its `ACK` accepts
//!       it at Final. QFEX sends nothing more of an order that rests, and the codec has no clock
//!       and can push nothing from a timer (fbc-core's `ExecCodec::on_timer` takes no sink), so
//!       the window's end cannot be its final phase. In every capture QFEX followed each order's
//!       changes with a `position_response`, after the crossing post-only's `CANCELLED` too, so
//!       that frame is the first that shows the order passed. The scrub wrote every symbol as
//!       one placeholder, so the captures cannot show that the position after an `ACK` was of
//!       the order's own instrument, and positions also came with no order event before them.
//!       This frame is no reply naming the order: decision 0162 makes it the one exception to
//!       decision 0132 item 8's rule that nothing is matched by arrival order. It can be another
//!       order's, so it ends no wait for a refusal: a place it accepted is refused still by such
//!       a `CANCELLED` or reject status, and an `AsyncReject` may follow a final acceptance here
//!       (0177 item 3).
//!
//!     Each place gets at most one final acceptance and one refusal.
//!   - **A reject status that answers no place** (FBC-valg), no place in flight or held since its
//!     `ACK` being echoed exactly: it names none, or one inexactly (a re-cased or escaped client
//!     id, another symbol), or the place it names was refused already, its order has ended, it is
//!     final with something filled, it is past its deadline unanswered, or it is not one this
//!     codec sent on the epoch. It settles nothing and ends no order, so an order it names goes on
//!     counting as resting in fbc-oms (decision 0162 item 3), and the consumer is told: it is
//!     counted (`rejects_unmatched`) and pushed as `ExecEvent::UncorrelatedError`, with its kind
//!     and the status as its code, which fbc-live's link notes as a problem. One read before the
//!     stream is authenticated is pushed right after the event that reports it so, since a
//!     consumer reads an error before that event as a refused login, and is dropped, counted
//!     alone, when the epoch ends first. One on a symbol the spec table does not hold is counted
//!     and pushes nothing, as every order frame on one is (decision 0147 item 2).
//!
//!   An err or an ack settles no cancel and no place, whatever it echoes, and an
//!   `order_response` echoing no place in flight answers none: each such request ends `Unknown`
//!   at its deadline. Recording-only, no reply settles anything but its deadline.
//!
//! Each frame and its rate charge: the authentication as one tenth of a weight unit under
//! `Control` (the rate page lists no weight for it, and `Control` charges both buckets), each
//! subscription as the page's 0.1 under `Subscribe`, all Safety traffic but the balance's, which
//! is Normal; each command as `order.rs` says.

mod caps;
pub(crate) mod echo;
mod ids;
pub(crate) mod json;
mod order;
pub(crate) mod private;
mod resync;

use core::ops::Range;
use std::sync::Arc;
use std::time::Duration;

use fbc_core::{
    AccountKey, AckLevel, ConfigError, ConnState, CtxCall, DecodeError, DecodeScope, Effect,
    Effects, EncodeCtx, EncodeReceipt, ExecCodec, ExecEvent, ExecSink, HttpFailure, HttpResponse,
    HttpTag, Inbound, InboundSpans, InstrumentId, ItemRef, Lots, NotSentReason, OpKind, OrderRef,
    OrderUpdate, PathStamps, RateCharge, RawFrame, Reject, RejectKind, RpcCall, RpcId, SpecTable,
    StreamId, SubmitOutcome, TimerTag, TrafficClass, VenueCommand, VenueConfig, VenueMeta,
    VenueOrderId, WireSlice,
};

use self::echo::Envelope;
use self::json::{Kind, Member, Node};
use self::order::PlaceKey;
use self::private::{Decoded, Echo, Misread, Status};
use crate::account_reads;
use crate::auth::TradeAuth;
use crate::probe::{Environment, ExecMode, HistoryKeys, KEY_EXEC_MODE, Probe, Settings};
use crate::rate;
use crate::unknown;

pub use self::caps::{
    RISK_REJECT_WINDOW, SUPERVISED_SNAPSHOT_LAG_BOUND, probe_exec_caps, supervised_exec_caps,
};
pub use self::echo::{ARM, ErrCode};
pub use self::ids::{CLIENT_ID_FORMAT, is_venue_order_id};
pub(crate) use self::order::json_string;
pub(crate) use self::private::exact;
pub use self::private::{OrderStatus, PrivateState, REJECTS};
pub use self::resync::{ResyncEvidence, TRADES_WEIGHT};

/// The trade WebSocket, the codec's one stream.
pub const TRADE: StreamId = StreamId(0);

/// The private channels subscribed once authenticated, in this order.
pub const CHANNELS: [&str; 3] = ["order_responses", "fills", "positions"];

/// The channel subscribed once [`CHANNELS`] are confirmed, under `production_reconnecting`
/// alone, whose `balance_response` frames are the account's balance (decision 0179).
pub const BALANCES: &str = "balances";

/// How many epochs in a row may ask for [`BALANCES`] and end before both a `balance_response` has
/// come and their resync has ended, before the codec asks no more (decision 0179 item 3).
pub const BALANCES_TRIES: u8 = 2;

/// QFEX's authentication deadline, from the authenticate page, which the codec also holds the
/// confirmations of its subscriptions to (FBC-bsou).
pub const AUTH_DEADLINE: Duration = Duration::from_secs(60);

/// The authentication deadline's tag is this, plus the number of the opening it belongs to.
const AUTH_TIMER: u64 = 1 << 32;

/// What [`QfexExec::on_frame`] answers a frame it cannot read with: one answer, whatever the
/// bytes, so a frame kept whole meets live what its blanked bytes meet in replay.
const NOT_AN_OBJECT: &str = "QFEX trade frame is not a JSON object";

/// What the codec counted, across its epochs.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug, Default)]
pub struct QfexExecCounts {
    errs: [u64; 10],
    /// Errs whose `error_code` is absent, spanned, or not one of the documented ten.
    pub undocumented_errs: u64,
    /// Acks, each counted; only an ack echoing the arm in flight answers anything, the arm
    /// (decision 0132 item 1).
    pub acks: u64,
    /// Arms accepted, each by an ack echoing it (decision 0132 item 1).
    pub arm_accepted: u64,
    /// Arms rejected, each by an err echoing it whose code is not `RateLimited` (decision 0147
    /// item 1).
    pub arm_rejected: u64,
    /// `Effect::RateLimited` holds asked for, by RateLimited errs and `RATE_LIMITED` orders.
    pub rate_holds: u64,
    /// `subscribed` replies naming one of [`CHANNELS`], repeats included.
    pub subscribed: u64,
    /// `unsubscribed` replies naming one of [`CHANNELS`]; each ended its epoch.
    pub unsubscribed: u64,
    /// Under `production_reconnecting`, `subscribed` and `unsubscribed` replies naming
    /// [`BALANCES`], each alone in its frame: each ended nothing (decision 0179 item 2).
    pub balance_replies: u64,
    /// Under `production_reconnecting`, frames read as QFEX refusing [`BALANCES`]'s subscription:
    /// each ended nothing, an err among them counted by its code too (decision 0179 item 3).
    pub balance_refusals: u64,
    /// Under `production_reconnecting`, `balance_response` frames pushed as the account's balance
    /// (decision 0179 item 4).
    pub balances: u64,
    /// Under `production_reconnecting`, `balance_response` frames not as documented: each pushed
    /// nothing, and was no decode error (decision 0179 item 4).
    pub balances_unread: u64,
    /// Private state frames inspected or decoded, valid or not; recording-only, each ended its
    /// epoch.
    pub private_state: u64,
    /// Frames, in a probe mode or with none, that name no private-state envelope, no err, ack or
    /// channel reply and nothing about an order, a fill or a position, which QFEX added and the
    /// codec passes over (decision 0186).
    pub unknown_frames: u64,
    /// `order_response` frames, in a probe mode or with none, whose status it does not map
    /// (decision 0132 item 8); each was a decode error with the epoch open.
    pub unmapped_statuses: u64,
    /// Order, fill and position frames, in a probe mode or with none, on a symbol the spec
    /// table does not hold: each pushed nothing (decision 0147 item 2).
    pub unheld: u64,
    /// Pages of open orders and of trades, in a probe mode or with none, that no read of the
    /// codec asked for, and with no mode a trades page of the history's that came after its
    /// deadline (decision 0174 item 4): each was inspected and pushed nothing.
    pub pages_unasked: u64,
    /// In every mode that decodes, `get_order_response` frames read, the documented answer to a
    /// `get_order` query, which no capture shows (FBC-1ef2), one refusing the query included:
    /// each pushed nothing and settled nothing, whether a query of its order was in flight or not
    /// (decision 0156's Consequences). One whose status is `RATE_LIMITED` is counted in
    /// `rate_holds` alone, and one not as documented is a decode error, not counted here.
    pub order_answers: u64,
    /// Cancels accepted, each by a `CANCELLED` `order_response` naming its order, which may
    /// accept several (decision 0177 item 4).
    pub cancels_accepted: u64,
    /// Cancels rejected, each by a `NO_SUCH_ORDER` `order_response` of its own naming its order
    /// (decision 0177 item 5).
    pub cancels_not_found: u64,
    /// Places accepted by the first `order_response` echoing their client id and symbol exactly:
    /// provisionally by an `ACK`, at Final by an executed status (decision 0132 item 8).
    pub places_accepted: u64,
    /// Places rejected, each by a status of the enums page's refusals echoing it exactly while
    /// in flight (decision 0132 item 8).
    pub places_rejected: u64,
    /// Reject statuses that echoed no place in flight and none held since its `ACK` (decisions
    /// 0132 item 8 and 0177 item 3): each settled nothing and was pushed as an
    /// `ExecEvent::UncorrelatedError` (FBC-valg), but one on a symbol the spec table does not
    /// hold (decision 0147 item 2) and one whose epoch ended before it was authenticated.
    pub rejects_unmatched: u64,
    /// Provisional acceptances followed by a final one: an executed status naming the order, a
    /// `CANCELLED` that refused nothing, or the next position of its instrument (decisions 0085
    /// and 0177).
    pub places_final: u64,
    /// Places refused after their `ACK`, each by one asynchronous reject (decision 0085): a
    /// `CANCELLED` carrying the `ACK`'s `request_id` with nothing filled, or a reject status
    /// echoing the place exactly. One whose instrument's position came first is counted in
    /// `places_final` too (decision 0177 item 3).
    pub places_refused: u64,
    /// `NO_SUCH_ORDER` frames naming an order that both a cancel and a query in flight name, one
    /// whose answer was read included: each settled nothing (decision 0177 item 5).
    pub replies_naming_several: u64,
    /// Frames refused as not a JSON object, a repeated member, or two envelopes at once.
    pub undecodable: u64,
    /// Resyncs that pushed their `ResyncEnd` (decision 0132 item 5).
    pub resyncs: u64,
    /// Resyncs whose epoch ended before their `ResyncEnd`, by the codec or the connection.
    pub resyncs_unfinished: u64,
    /// Full `get_user_orders` pages a resync read.
    pub full_pages: u64,
    /// Order rows and trade rows a resync's pages listed again, by `order_id` or `trade_id`.
    pub duplicate_rows: u64,
    /// Trade rows a resync read, under either probe mode, for an order this codec did not place:
    /// none was pushed. With no probe mode such a row ends the epoch (`trades_other_order`).
    pub unplaced_trades: u64,
    /// Order rows and positions a resync read on a symbol the spec table does not hold: none
    /// was pushed (decision 0147 item 2).
    pub unheld_rows: u64,
    /// With no probe mode, held orders with no venue id when a resync fixed its read list: none
    /// was read, since no row could be matched to it (decision 0164 item 4).
    pub orders_unbound: u64,
    /// With no probe mode, epochs a trades row ended by naming no order or another order than
    /// the one its page was asked for (decision 0164 item 6).
    pub trades_other_order: u64,
    /// With no probe mode, epochs a trades row of the order asked for ended by naming a symbol
    /// that is not the order's instrument, held or not (decision 0164 item 6).
    pub trades_other_symbol: u64,
    /// With no probe mode, epochs ended by an order's trades rows passing its quantity
    /// (decision 0164 item 6).
    pub trades_overfilled: u64,
    /// With no probe mode, epochs ended by an order's read missing a trade id heard live on an
    /// earlier opening since the last resync that pushed `ResyncEnd` (decision 0164 item 7).
    pub trades_heard_unlisted: u64,
    /// With no probe mode, epochs ended by a full trades page adding no new `trade_id` (decision
    /// 0164 item 7).
    pub trades_repeated: u64,
    /// With no probe mode, epochs ended by an order's read asking past its last page, `floor(q /
    /// L) + 1` pages at most, or past `u32`'s offsets (decision 0164 item 7).
    pub trades_past_bound: u64,
    /// With no probe mode, orders a resync's `ResyncEnd` forgot (decision 0164 item 8).
    pub orders_forgotten: u64,
    /// In every mode that decodes, orders that became owing: their end shown while their fills'
    /// lots fell short of the filled part a `FILLED` or `IOC_PARTIALLY_FILLED` stated (decision
    /// 0164 item 3; under either probe mode decision 0173 item 3).
    pub orders_owing: u64,
    /// Under `production_supervised`, openings after the first: each wrote nothing and ended its
    /// epoch (decision 0166's fence (a)). Zero under `production_reconnecting`, which serves every
    /// opening (decision 0175 item 2).
    pub openings_refused: u64,
    /// Under `production_supervised` or `production_reconnecting`, resyncs whose
    /// `get_user_orders` page listed a row: each ended its epoch before `ResyncEnd` (decision
    /// 0166's fence (b), decision 0175 item 3). Under the second an order still open after a drop
    /// counts here on every attempt to start.
    pub start_listed: u64,
    /// Under `production_supervised`, resyncs whose `GET /user/positions` counted an open order
    /// or stated a position on any symbol, and under `production_reconnecting` those that counted
    /// an open order or stated a position on a symbol the spec table does not hold: each ended its
    /// epoch before `ResyncEnd` (decision 0166's fence (b), decision 0175 item 3).
    pub start_not_flat: u64,
    /// With no mode and both history keys, `GET /user/historic-orders` reads written (decision
    /// 0174 item 7).
    pub history_reads: u64,
    /// History reads that came back an `HttpFailure`, a status outside 2xx, or an answer
    /// `decode_historic` refuses: each ended nothing (decision 0174 items 6 and 7).
    pub history_failed: u64,
    /// History reads whose page held 1000 rows or more: each ended nothing (decision 0174
    /// items 6 and 7).
    pub history_full: u64,
    /// History answers that came when no history read of the codec's own was in flight on its
    /// epoch: each was refused and ended nothing (decision 0174 items 6 and 7).
    pub history_unasked: u64,
    /// Watched orders a whole history read named in one row under a `terminal_status` other than
    /// `CANCELLED`: each was not listed (decision 0174 items 6 and 7).
    pub history_other_status: u64,
    /// Watched orders two or more rows of a whole history read named: each was not listed
    /// (decision 0174 items 6 and 7).
    pub history_repeated: u64,
    /// Trades reads of listed orders that ended nothing: a page 0164 items 6 and 7 would refuse,
    /// or one past its deadline; each order stayed watched (decision 0174 items 5 and 7).
    pub history_trades_failed: u64,
    /// Watched orders the history ended, each by one `Canceled(Venue)` update (decision 0174
    /// item 5).
    pub history_ended: u64,
    /// Watched orders that left the watch at the bound, `qfex.exec.history_wait` past their
    /// first read (decision 0174 item 7).
    pub history_expired: u64,
}

impl QfexExecCounts {
    /// The errs counted with the documented code `code`.
    pub fn errs(&self, code: ErrCode) -> u64 {
        self.errs[code.index()]
    }
}

/// Where the codec is in its current epoch.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
enum Phase {
    /// No epoch is open, or the codec asked to end it.
    Closed,
    /// Authentication was sent; its reply has not come.
    Awaiting,
    /// Authentication succeeded and the subscriptions were sent: bit `i` is set once QFEX has
    /// confirmed `CHANNELS[i]` in this epoch.
    Subscribing(u8),
    /// Every subscription was confirmed, and the stream reported authenticated.
    Authenticated,
}

/// What the current epoch's [`BALANCES`] subscription came to (decision 0179).
#[derive(Copy, Clone, Default, Debug)]
struct Balances {
    /// It was sent.
    asked: bool,
    /// Then a frame was read as its refusal.
    refused: bool,
    /// Then a `balance_response` came, readable or not.
    answered: bool,
}

/// Every channel confirmed.
const ALL_CONFIRMED: u8 = (1 << CHANNELS.len()) - 1;

/// What a request in flight on the current epoch was sent as: the arm, a place by what a reply
/// must echo of it, or a cancel or a query naming the venue's order id.
#[derive(Clone, Debug)]
enum Sent {
    Arm,
    Place(PlaceKey),
    Cancel(VenueOrderId),
    Query(VenueOrderId),
}

/// A place an `ACK` accepted on the current epoch that a frame may still refuse (decisions 0085
/// and 0177): its request, what a reject status must echo of it ([`PlaceKey`]), its order, and
/// what decides its second phase.
#[derive(Clone, Debug)]
struct Acked {
    rpc: RpcId,
    key: PlaceKey,
    vid: VenueOrderId,
    /// The `request_id` of that `ACK`, which the `CANCELLED` that refuses the place carries too;
    /// `None` where it carried none ([`Echo::request`]).
    request: Option<String>,
    /// Whether the place awaits its second phase still: no final acceptance was pushed.
    provisional: bool,
    /// Whether a `fill_response` naming the order came since its `ACK`.
    filled: bool,
}

impl Acked {
    /// Its request's item: the order by our client id and the venue's.
    fn item(&self) -> ItemRef {
        ItemRef {
            idx: 0,
            cid: Some(self.key.cid),
            vid: Some(self.vid.clone()),
        }
    }

    /// Accepts it at Final for its request and item (decision 0085), counted, where it awaits
    /// that still.
    fn accept_final(&mut self, counts: &mut QfexExecCounts, sink: &mut dyn ExecSink) {
        if !core::mem::take(&mut self.provisional) {
            return;
        }
        counts.places_final += 1;
        let event = ExecEvent::Outcome {
            rpc: self.rpc,
            item: Some(self.item()),
            outcome: accepted(),
        };
        sink.push(VenueMeta::NONE, event);
    }

    /// Its refusal, with `kind`, the status QFEX gave as its `raw`, and `code` where the status
    /// is one of [`private::REJECTS`]: the order by our client id and the venue's.
    fn refusal(&self, kind: RejectKind, code: Option<&str>, raw: &str) -> ExecEvent {
        ExecEvent::AsyncReject {
            target: OrderRef::Both(self.key.cid, self.vid.clone()),
            op: OpKind::Place,
            reject: Reject {
                kind,
                venue_code: code.map(Into::into),
                raw: Arc::from(raw),
            },
        }
    }
}

/// Which of its five modes the codec runs in: what it decodes, answers and lets through.
#[derive(Copy, Clone, Debug)]
enum Mode {
    /// Recording-only ([`QfexExec::new`]).
    Recording,
    /// Either probe mode ([`QfexExec::probe`]), with its settings.
    Probe(Probe),
    /// No probe mode ([`QfexExec::unprobed`], FBC-aecm), with its settings.
    Unprobed(Settings),
    /// `production_supervised` ([`QfexExec::supervised`], decision 0166): the codec with no
    /// probe mode under three fences, with its settings.
    Supervised(Settings),
    /// `production_reconnecting` ([`QfexExec::supervised`], decision 0175): every epoch served,
    /// each one the first of a codec that placed nothing, started with no order open and
    /// whatever position the account holds.
    Reconnecting(Settings),
}

impl Mode {
    /// The settings of a mode that decodes: either probe mode's, or those of the codec with no
    /// probe mode; `None` for the recording-only codec.
    fn settings(self) -> Option<Settings> {
        match self {
            Mode::Recording => None,
            Mode::Probe(probe) => Some(probe.settings()),
            Mode::Unprobed(settings)
            | Mode::Supervised(settings)
            | Mode::Reconnecting(settings) => Some(settings),
        }
    }

    /// Whether it trades on production: `production_supervised` or `production_reconnecting`,
    /// whose start lists no order and whose cancels state no filled part (decision 0166's
    /// fences (b) and (c), decision 0175 items 3 and 5).
    fn production(self) -> bool {
        matches!(self, Mode::Supervised(_) | Mode::Reconnecting(_))
    }
}

/// How the codec's mode lets places through (decisions 0145 and 0148 item 4). It derives
/// nothing: it is only matched by value.
enum Placing {
    /// Recording-only, `preprod_probe`, no probe mode, `production_supervised` (decision 0166
    /// item 2) and `production_reconnecting` (decision 0175): every place `order.rs` sends.
    Sent,
    /// `production_probe` without `qfex.exec.production_places`: none (decision 0145).
    Refused,
    /// `production_probe` with it: the place stages' two shapes at the minimum (decision 0148).
    Stages,
}

/// The order-entry codec for one QFEX account's trade WebSocket. It sends no client keepalive:
/// QFEX's server pings keep an authenticated connection alive, as its authenticate page says and
/// an hour-long hold measured on production only (the module's liveness paragraph, FBC-sbbl). It
/// runs recording-only, in a probe mode, under `production_supervised` (decision 0166) or
/// `production_reconnecting` (decision 0175), or with none.
pub struct QfexExec {
    auth: TradeAuth,
    /// Each command's deadline, after which it ends `Unknown`.
    rpc_timeout: Duration,
    /// Its mode, and the mode's settings.
    mode: Mode,
    phase: Phase,
    /// How many times a stream opened: the current epoch's number.
    opens: u32,
    /// Whether the trade stream opened before: under `production_supervised` every later
    /// opening writes nothing and ends its epoch (decision 0166's fence (a)).
    opened: bool,
    /// The request the current epoch's arm was encoded as, once it was. It stays set once the
    /// arm is answered, so a later arm on the epoch is still refused and the arm's echo is still
    /// kept as its own.
    ///
    /// Both this and `in_flight` are set when a request is encoded, which is the last the codec
    /// hears of it before its deadline or its answer: a session that then finds no room in its
    /// buckets (`ExecSession`'s charge after `encode`) writes nothing and tells the codec
    /// nothing. A request refused there stays in `in_flight` until the epoch ends, which only
    /// closes the arm's window early (decision 0132 item 3), the cautious side. An arm refused
    /// there leaves `armed` set, so the frames that arrive before the epoch ends are journaled
    /// under the arm's rules though no arm was written, and an ack echoing it would answer an
    /// arm the session never sent; the session fails that epoch at once (its gate's
    /// `arm_not_sent`, which then reads no answer), so this lasts only until it closes. The
    /// session journals each encode's context before that charge, so a replay that re-runs the
    /// journaled encodes redacts and answers alike. A runtime callback for an encoded request
    /// left unwritten would make both exact.
    armed: Option<RpcId>,
    /// Whether a `RateLimited` err echoed the current epoch's arm: QFEX refused it for rate, so
    /// nothing answers it after, and it ends `Unknown` at its deadline (decision 0132 item 1).
    /// It stays in `in_flight` until then, so the arm's window is what it was.
    arm_rate_refused: bool,
    /// The requests encoded on the current epoch that neither their deadline nor an answer has
    /// ended, in order, each with what it was sent as: the arm is answered by its own echo
    /// (decision 0132 item 1), a cancel by an `order_response` naming its order (decision 0177
    /// items 4 and 5), and a place by one echoing its client id and symbol exactly (0132 item 8).
    /// Nothing else settles here.
    ///
    /// As `armed` says, a request the session's buckets refused after it was encoded stays here
    /// until the epoch ends: a `CANCELLED` or `NO_SUCH_ORDER` naming its order would then answer
    /// a cancel the consumer was told was not sent (fbc-oms reads that answer as changing
    /// nothing), and that one `NO_SUCH_ORDER` would be missing for a later cancel of the order,
    /// which then ends `Unknown`. A runtime callback for an encoded request left unwritten would
    /// make it exact.
    in_flight: Vec<(RpcId, Sent)>,
    /// The places an `ACK` accepted on the current epoch that a frame may still refuse, in the
    /// order accepted: each is forgotten once its order ends, once something has filled it and
    /// its final acceptance was pushed, or with the epoch (decision 0177 item 3), so there are no
    /// more of them than orders of the epoch whose end the codec has not read.
    acked: Vec<Acked>,
    /// The reject statuses the current epoch read before it was authenticated that answered no
    /// place, in order, pushed once it is (`confirmed`); a new epoch drops them.
    refused_early: Vec<Reject>,
    counts: QfexExecCounts,
    last: Option<PrivateState>,
    /// The REST origin its mode's guard admitted, without a trailing `/`; empty for the
    /// recording-only codec, which reads nothing over REST.
    rest: String,
    /// The orders this codec placed and has not seen end, across its epochs (decision 0132
    /// item 5): each leaves on an order update showing it ended, for `ended` or for good
    /// (`resync.rs`), or, with no probe mode, when a resync forgets it (decision 0164 item 8). As
    /// `armed` says, a place the session's buckets refused after it was encoded is recorded all
    /// the same; it only moves the trades read's start time earlier, the cautious side, or, with
    /// no probe mode, is counted unbound and forgotten at the next `ResyncEnd`, since no reply
    /// binds it a venue id.
    placed: Vec<resync::Placed>,
    /// The orders an order update ended on an epoch whose resync had not ended, placed on an
    /// earlier epoch, until a resync ends: the fills they missed are not read yet (`resync.rs`).
    /// In every mode that decodes, also each owing order, whatever its epoch (decision 0164 item
    /// 3; under either probe mode decision 0173 item 3).
    ended: Vec<resync::Placed>,
    /// Whether the current epoch's resync has pushed its `ResyncEnd`.
    resynced: bool,
    /// The latest `fill_response` time this codec decoded, in whole Unix seconds.
    latest_fill_secs: Option<u64>,
    /// How many places it recorded: the next place's place in the order sent (decision 0164
    /// item 4).
    places: u64,
    /// The resync in flight on the current epoch.
    resync: Option<resync::Resync>,
    /// What the last resync showed, finished or not.
    last_resync: Option<ResyncEvidence>,
    /// What the current epoch's [`BALANCES`] subscription came to.
    balances: Balances,
    /// How many epochs in a row, of those of this codec that sent that subscription, ended before
    /// both a `balance_response` had come and their resync had ended: from [`BALANCES_TRIES`] on
    /// it is sent no more (decision 0179 item 3).
    balances_missed: u8,
    /// With no probe mode and both of decision 0174's keys set, the orders it watches and the
    /// reads that may end them (`resync.rs`); `None` otherwise.
    history: Option<resync::History>,
}

impl QfexExec {
    /// The recording-only codec for the account `auth` authenticates as, each command it sends
    /// awaiting its reply for `rpc_timeout`, the consumer's request deadline. It refuses the
    /// cancel-on-disconnect arm, and the factory never builds it.
    pub fn new(auth: TradeAuth, rpc_timeout: Duration) -> QfexExec {
        QfexExec::with(auth, rpc_timeout, Mode::Recording, String::new())
    }

    /// The codec in the probe mode `cfg` sets (decision 0132 item 6, decision 0143 item 2), alike
    /// in both but for `production_probe`'s refusal of every place, batch place and amend (decision
    /// 0145), or of every place but the place stages' two shapes at the minimum with
    /// `qfex.exec.production_places` (decision 0148 item 4), for the account `auth` authenticates
    /// as: each command it sends, its one arm per epoch included, awaits its reply for
    /// `qfex.exec.rpc_timeout`. Its settings are those the mode's guard admitted
    /// ([`crate::probe::mode`]), and its resync reads positions from the REST origin that same
    /// guard admitted ([`crate::probe::connections`]), so the signed read never leaves the
    /// environment the mode names. Refused, naming the key and never a value, when `qfex.exec.mode`
    /// is absent, for everything `probe::connections` refuses, and when `auth` was built for
    /// another account key than `cfg` binds, or for the primary account where `cfg` selects a
    /// subaccount or the other way round.
    pub fn probe(auth: TradeAuth, cfg: &VenueConfig) -> Result<QfexExec, ConfigError> {
        let probe = crate::probe::mode(cfg)?.ok_or(ConfigError::Missing(KEY_EXEC_MODE))?;
        let connections = crate::probe::connections(cfg)?;
        bound(&auth, connections.account, cfg)?;
        let rest = connections.rest.to_owned();
        Ok(QfexExec::with(
            auth,
            probe.rpc_timeout(),
            Mode::Probe(probe),
            rest,
        ))
    }

    /// The codec with no probe mode (FBC-aecm), for a configuration with no `qfex.exec.mode`:
    /// the probe's codec without the probe's fences, for the account `auth` authenticates as. It
    /// authenticates, subscribes, answers its one arm per epoch by its own echo, decodes the
    /// private state, settles places and cancels and resyncs as under `preprod_probe`, but for
    /// the resync's trades read and the orders it holds, which decision 0164 decides (its item
    /// 10: one held order at a time, by its venue id, the module documentation);
    /// what it refuses unsent is what `order.rs` refuses in every mode, the instrument's listed
    /// shapes included (decision 0136), with no `production_probe` refusal of places (decision
    /// 0145) and no place stages' fence (decision 0148 item 4). Its settings are the probe's keys
    /// read by the probe's rules ([`crate::probe::settings`]), each command awaiting its reply
    /// for `qfex.exec.rpc_timeout`, and its resync reads positions from the REST origin
    /// [`crate::probe::unprobed`] admits: a loopback address alone, as its trade origin must be
    /// (decision 0163 item 1). The rule assumes a direct connector, which the caller ensures (the
    /// module documentation). With both of decision 0174's history keys set, it also reads
    /// `GET /user/historic-orders` after its epoch's own `ResyncEnd` and ends each order of ours
    /// the read lists `CANCELLED` (the module documentation). The factory declares `exec: None`
    /// and builds no codec for a configuration with no mode (decisions 0117 and 0122 item 4, 0143
    /// item 2), so the factory never builds this one; this crate's tests do, as decision 0163
    /// allows them (the module documentation). Decision 0166 admits QFEX order entry on
    /// production under `production_supervised`, and decision 0175 under
    /// `production_reconnecting`, through [`QfexExec::supervised`], and each leaves this rule
    /// standing (0166's items 2 and 15).
    /// Refused, naming the key and never a value, for everything `probe::unprobed` refuses, a
    /// probe mode and both production modes among it, and when `auth` was built for another
    /// account key than `cfg` binds, or for the primary account where `cfg` selects a subaccount
    /// or the other way round.
    pub fn unprobed(auth: TradeAuth, cfg: &VenueConfig) -> Result<QfexExec, ConfigError> {
        let unprobed = crate::probe::unprobed(cfg)?;
        bound(&auth, unprobed.account, cfg)?;
        let settings = unprobed.settings;
        let rest = unprobed.rest.to_owned();
        let mode = Mode::Unprobed(settings);
        let history = unprobed
            .history
            .map(|keys| resync::History::new(keys, settings));
        let codec = QfexExec::with(auth, settings.rpc_timeout(), mode, rest);
        Ok(QfexExec { history, ..codec })
    }

    /// The codec under `production_supervised` (decision 0166 items 2 to 4) or
    /// `production_reconnecting` (decision 0175 items 1 to 5), for the account
    /// `auth` authenticates as: the codec with no probe mode under three fences (the module
    /// documentation), each command it sends, its one arm an epoch included, awaiting its reply for
    /// `qfex.exec.rpc_timeout`, at least the 1.5 s risk window. Its settings are those
    /// [`crate::probe::exec_mode`] admitted under `production_probe`'s guard, and its resync
    /// reads positions from the REST origin that guard admitted. Refused, naming the key and
    /// never a value, when `qfex.exec.mode` is absent or a probe mode, for everything that
    /// reading refuses, when the account binding is missing or invalid, and when `auth` was
    /// built for another account key than `cfg` binds, or for the primary account where `cfg`
    /// selects a subaccount or the other way round (decision 0122).
    pub fn supervised(auth: TradeAuth, cfg: &VenueConfig) -> Result<QfexExec, ConfigError> {
        let supervised = match crate::probe::exec_mode(cfg)? {
            ExecMode::Supervised(supervised) => supervised,
            ExecMode::MarketData => return Err(ConfigError::Missing(KEY_EXEC_MODE)),
            ExecMode::Probe(_) => {
                return Err(ConfigError::Invalid {
                    key: KEY_EXEC_MODE,
                    reason: "a probe mode's codec is the probe's",
                });
            }
        };
        bound(&auth, crate::auth::account_key(cfg)?, cfg)?;
        let settings = supervised.settings;
        let rest = supervised.rest.to_owned();
        let mode = if supervised.reconnects {
            Mode::Reconnecting(settings)
        } else {
            Mode::Supervised(settings)
        };
        Ok(QfexExec::with(auth, settings.rpc_timeout(), mode, rest))
    }

    /// The codec the factory builds for `cfg`'s mode: [`QfexExec::supervised`] under
    /// `production_supervised` (decision 0166) or `production_reconnecting` (decision 0175),
    /// [`QfexExec::probe`] otherwise, which refuses a
    /// configuration with no mode.
    pub fn for_mode(auth: TradeAuth, cfg: &VenueConfig) -> Result<QfexExec, ConfigError> {
        match crate::probe::exec_mode(cfg)? {
            ExecMode::Supervised(_) => QfexExec::supervised(auth, cfg),
            ExecMode::MarketData | ExecMode::Probe(_) => QfexExec::probe(auth, cfg),
        }
    }

    fn with(auth: TradeAuth, rpc_timeout: Duration, mode: Mode, rest: String) -> QfexExec {
        QfexExec {
            auth,
            rpc_timeout,
            mode,
            phase: Phase::Closed,
            opens: 0,
            opened: false,
            armed: None,
            arm_rate_refused: false,
            in_flight: Vec::new(),
            acked: Vec::new(),
            refused_early: Vec::new(),
            counts: QfexExecCounts::default(),
            last: None,
            rest,
            placed: Vec::new(),
            ended: Vec::new(),
            resynced: false,
            latest_fill_secs: None,
            places: 0,
            resync: None,
            last_resync: None,
            balances: Balances::default(),
            balances_missed: 0,
            history: None,
        }
    }

    /// The probe mode's settings, `None` for the recording-only codec, the codec with no probe
    /// mode and the codec under either production mode.
    pub fn probe_settings(&self) -> Option<Probe> {
        match self.mode {
            Mode::Probe(probe) => Some(probe),
            Mode::Recording | Mode::Unprobed(_) | Mode::Supervised(_) | Mode::Reconnecting(_) => {
                None
            }
        }
    }

    /// The settings it reads, under either probe mode, under either production mode or with
    /// none; `None` for the recording-only codec.
    pub fn settings(&self) -> Option<Settings> {
        self.mode.settings()
    }

    /// Decision 0174's keys it read (items 1 and 2): with no probe mode, when both are set.
    pub fn history_keys(&self) -> Option<HistoryKeys> {
        self.history.as_ref().map(resync::History::keys)
    }

    /// How many orders it watches for decision 0174's history read (item 3).
    pub fn watched(&self) -> usize {
        self.history.as_ref().map_or(0, resync::History::watched)
    }

    /// What it counted so far.
    pub fn counts(&self) -> QfexExecCounts {
        self.counts
    }

    /// The last private state frame the recording-only codec read whole, before that frame
    /// ended its epoch; a codec in a probe mode, or with none, decodes its frames instead, and
    /// leaves this `None`.
    pub fn last_private(&self) -> Option<&PrivateState> {
        self.last.as_ref()
    }

    /// What the last resync showed, whether it pushed its `ResyncEnd` or its epoch ended first:
    /// decision 0132 item 5's evidence for the probe.
    pub fn last_resync(&self) -> Option<&ResyncEvidence> {
        self.last_resync.as_ref()
    }

    /// The current epoch's authentication deadline.
    fn deadline(&self) -> TimerTag {
        TimerTag(AUTH_TIMER | u64::from(self.opens))
    }

    /// The journal's spans of a frame: decision 0134's for one that can echo a request (one
    /// span, whole, for a binary one), as 0132 item 3 and 0134 item 7 narrow them once the
    /// epoch's arm was sent, and the account's (`TradeAuth::inbound_spans`) for the rest.
    fn spans(&self, frame: RawFrame<'_>) -> Vec<Range<u32>> {
        let account = self.auth.inbound_spans(Inbound::Frame(frame));
        match (self.armed, frame) {
            (Some(arm), RawFrame::Text(text)) if rate::can_echo(frame.bytes()) => {
                let only = matches!(self.in_flight.as_slice(), [(rpc, Sent::Arm)] if *rpc == arm)
                    && !self.resync_reading()
                    && !self.history_reading();
                echo::armed_spans(text, account.body(), only)
            }
            _ => frame_spans(account.body(), frame),
        }
    }

    /// Asks to end the epoch, and reads nothing more of it: a resync in flight ends unfinished.
    fn end(&mut self, fx: &mut Effects, reason: &'static str) {
        self.phase = Phase::Closed;
        self.drop_resync();
        fx.push(Effect::Reconnect {
            stream: TRADE,
            reason,
        });
    }

    fn undecodable(&mut self, fx: &mut Effects, what: &'static str) -> Result<(), DecodeError> {
        self.counts.undecodable += 1;
        self.end(fx, "an undecodable QFEX trade frame");
        Err(DecodeError::Malformed(what))
    }

    /// A budget-only hold (0126): it answers and resends nothing.
    fn hold(&mut self, op: Option<OpKind>, retry_after: Option<Duration>, fx: &mut Effects) {
        self.counts.rate_holds += 1;
        fx.push(Effect::RateLimited {
            stream: TRADE,
            charge: op.map(|op| RateCharge::one(op, None)),
            retry_after,
        });
    }

    /// How this codec's mode lets places through, whatever the epoch: under `production_probe`,
    /// loopback origins included, none (FBC-5d7x, decision 0145), or with
    /// `qfex.exec.production_places` the place stages' two shapes at the minimum (decision 0148
    /// item 4). Every mode is named, so a mode added later must say which fence it takes.
    fn placing(&self) -> Placing {
        match self.mode {
            Mode::Probe(p) if p.environment() == Environment::Production && p.place_stages() => {
                Placing::Stages
            }
            Mode::Probe(p) if p.environment() == Environment::Production => Placing::Refused,
            Mode::Recording
            | Mode::Probe(_)
            | Mode::Unprobed(_)
            | Mode::Supervised(_)
            | Mode::Reconnecting(_) => Placing::Sent,
        }
    }

    /// The request the arm is sent as: `on`, under either probe mode or with none, on an epoch
    /// that has not armed yet (decision 0132 item 1). Every disarm, a later arm on the epoch,
    /// and any arm of the recording-only codec are refused `Unsupported`, unsent.
    fn arm(&self, on: bool) -> Result<order::Request, NotSentReason> {
        if self.mode.settings().is_none() || !on || self.armed.is_some() {
            return Err(NotSentReason::Unsupported);
        }
        Ok(order::Request {
            frame: ARM.as_bytes().to_vec(),
            charge: RateCharge::one(OpKind::Control, None),
            sent: Sent::Arm,
        })
    }

    /// The epoch's arm, when `top`, the frame as the journal keeps it, is the arm's own echo
    /// (`echo::arm_echo`) and the arm is still in flight on this authenticated epoch: neither
    /// answered, refused for rate nor past its deadline (decision 0132 item 1). Decided on the
    /// kept bytes, so replay answers the arm where live did.
    fn arm_echoed(&self, top: &[Member<'_>]) -> Option<RpcId> {
        let rpc = self.armed.filter(|_| !self.arm_rate_refused)?;
        let in_flight = self
            .in_flight
            .iter()
            .any(|(sent, what)| *sent == rpc && matches!(what, Sent::Arm));
        (self.phase == Phase::Authenticated && in_flight && echo::arm_echo(top).is_some())
            .then_some(rpc)
    }

    /// Answers the request `rpc`, once: the runtime clears its deadline on the answer
    /// (`ExecEvent::answers`), so it leaves `in_flight` here.
    fn answer(
        &mut self,
        rpc: RpcId,
        item: Option<ItemRef>,
        outcome: SubmitOutcome,
        sink: &mut dyn ExecSink,
    ) {
        self.in_flight.retain(|(sent, _)| *sent != rpc);
        sink.push(VenueMeta::NONE, ExecEvent::Outcome { rpc, item, outcome });
    }

    /// The earliest sent of the cancels in flight that name `order`, the venue's order id
    /// compared exactly.
    fn cancel_naming(&self, order: &VenueOrderId) -> Option<RpcId> {
        (self.in_flight.iter())
            .find(|(_, sent)| matches!(sent, Sent::Cancel(vid) if vid == order))
            .map(|(rpc, _)| *rpc)
    }

    /// Answers the cancel `rpc` of `order` with `outcome`.
    fn answer_cancel(
        &mut self,
        rpc: RpcId,
        order: &VenueOrderId,
        outcome: SubmitOutcome,
        sink: &mut dyn ExecSink,
    ) {
        let item = ItemRef {
            idx: 0,
            cid: None,
            vid: Some(order.clone()),
        };
        self.answer(rpc, Some(item), outcome, sink);
    }

    /// A `CANCELLED` of `order`: accepts at Final every cancel in flight that names it, in the
    /// order sent, each under its own request; a query of it in flight beside them stands
    /// (decision 0177 item 4).
    fn accept_cancels(&mut self, order: &VenueOrderId, sink: &mut dyn ExecSink) {
        while let Some(rpc) = self.cancel_naming(order) {
            self.counts.cancels_accepted += 1;
            self.answer_cancel(rpc, order, accepted(), sink);
        }
    }

    /// A `NO_SUCH_ORDER` of `order`: rejects the earliest sent of the cancels in flight that name
    /// it, or, counted, none while a query of it is in flight too, since the frame does not say
    /// which it answers (decision 0177 item 5).
    fn reject_cancel(&mut self, order: &VenueOrderId, sink: &mut dyn ExecSink) {
        let Some(rpc) = self.cancel_naming(order) else {
            return;
        };
        let queried = |(_, sent): &(RpcId, Sent)| matches!(sent, Sent::Query(v) if v == order);
        if self.in_flight.iter().any(queried) {
            self.counts.replies_naming_several += 1;
            return;
        }
        self.counts.cancels_not_found += 1;
        let reject = Reject {
            kind: RejectKind::NotFound,
            venue_code: Some("NO_SUCH_ORDER".into()),
            raw: Arc::from("NO_SUCH_ORDER"),
        };
        self.answer_cancel(rpc, order, SubmitOutcome::Rejected(reject), sink);
    }

    /// The place in flight whose `client_order_id` and symbol `echo` repeats exactly, byte for
    /// byte (decision 0132 item 8): its request and key. A reply echoing no place in flight, an
    /// escaped or re-cased client id among them, names none.
    fn place_echoed(&self, echo: &Echo) -> Option<(RpcId, PlaceKey)> {
        let (cid, symbol) = (echo.cid.as_deref()?, echo.symbol.as_deref()?);
        self.in_flight.iter().find_map(|(rpc, sent)| match sent {
            Sent::Place(key) if key.wire == cid && key.symbol == symbol => {
                Some((*rpc, key.clone()))
            }
            _ => None,
        })
    }

    /// Answers the place in flight `update`'s order response echoes with `outcome`, its item
    /// naming our client id and the `order_id`; one accepted provisionally is then held for its
    /// second phase and its refusal. Whether a place was answered.
    fn settle_place(
        &mut self,
        update: &OrderUpdate,
        echo: &Echo,
        outcome: SubmitOutcome,
        sink: &mut dyn ExecSink,
    ) -> bool {
        let Some((rpc, key)) = self.place_echoed(echo) else {
            return false;
        };
        let item = ItemRef {
            idx: 0,
            cid: Some(key.cid),
            vid: update.vid.clone(),
        };
        let provisional = outcome == accepted_at(AckLevel::Provisional);
        self.answer(rpc, Some(item), outcome, sink);
        self.counts.places_accepted += 1;
        if let (true, Some(vid)) = (provisional, update.vid.clone()) {
            self.acked.push(Acked {
                rpc,
                key,
                vid,
                request: echo.request.clone(),
                provisional: true,
                filled: false,
            });
        }
        true
    }

    /// A position of `inst`: accepts at Final each place of it that awaits its second phase, in
    /// the order accepted. A place nothing filled is held on for its refusal (decision 0177 item
    /// 3).
    fn passed_on(&mut self, inst: InstrumentId, sink: &mut dyn ExecSink) {
        for place in self.acked.iter_mut().filter(|a| a.key.inst == inst) {
            place.accept_final(&mut self.counts, sink);
        }
        self.forget_filled();
    }

    /// An executed status naming `order`: accepts its place at Final where it awaits that, and
    /// forgets it, since nothing refuses it now.
    fn executed(&mut self, order: Option<&VenueOrderId>, sink: &mut dyn ExecSink) {
        if let Some(mut place) = self.take_acked(order) {
            place.accept_final(&mut self.counts, sink);
        }
    }

    /// A `fill_response` naming `order`: no `CANCELLED` refuses its place now (decision 0177 item
    /// 1), and a reject status does only until the place is final (item 3).
    fn filled(&mut self, order: Option<&VenueOrderId>) {
        for place in self.acked.iter_mut().filter(|a| order == Some(&a.vid)) {
            place.filled = true;
        }
        self.forget_filled();
    }

    /// Forgets each place something filled once its final acceptance was pushed.
    fn forget_filled(&mut self) {
        self.acked.retain(|a| a.provisional || !a.filled);
    }

    /// The place held of `order`, held no more.
    fn take_acked(&mut self, order: Option<&VenueOrderId>) -> Option<Acked> {
        let at = (self.acked.iter()).position(|a| order == Some(&a.vid))?;
        Some(self.acked.remove(at))
    }

    /// A `CANCELLED` of `update`'s order, which ends what is held of its place. Carrying the
    /// `request_id` of the place's `ACK`, `request`, with nothing filled, it refuses the place, a
    /// crossing post-only as such (decision 0177 item 1): neither a position nor a cancel of ours
    /// since the `ACK` matters. Any other is a cancel, ours or QFEX's, and a place that awaits its
    /// second phase still passed (item 2). Nothing filled: no `fill_response` and no executed
    /// status has named the order since its `ACK` (the place is held no more after the second,
    /// [`Self::executed`]), and this `CANCELLED` does not state a part filled and a part left. Its
    /// `quantity_remaining` alone never says so: the captures zero it, and no page says whether a
    /// cancelled order's is what was left of it or zero (decision 0162 item 2).
    fn cancelled(&mut self, update: &OrderUpdate, request: Option<&str>, sink: &mut dyn ExecSink) {
        let Some(mut place) = self.take_acked(update.vid.as_ref()) else {
            return;
        };
        let cum = update.cum_filled;
        let part_left = cum.get() > 0 && update.qty.is_some_and(|qty| cum < qty);
        let own = place.request.is_some() && place.request.as_deref() == request;
        if !own || place.filled || part_left {
            return place.accept_final(&mut self.counts, sink);
        }
        self.counts.places_refused += 1;
        let kind = match place.key.post_only {
            true => RejectKind::PostOnlyWouldCross,
            false => RejectKind::Other,
        };
        sink.push(VenueMeta::NONE, place.refusal(kind, None, "CANCELLED"));
    }

    /// A status of [`private::REJECTS`] (decision 0132 item 8): rejects the place in flight it
    /// echoes exactly, with the status as its code; refuses the place held since its `ACK` that
    /// it echoes exactly, a position after that `ACK` or not (`ExecEvent::AsyncReject`, decisions
    /// 0085 and 0177 item 3), which ends no order, as no page shows what QFEX did with it; and one
    /// echoing neither answers nothing and is told as such ([`Self::refused_unmatched`]), `unheld`
    /// when it names a symbol the spec table does not hold.
    fn refused(
        &mut self,
        status: &'static str,
        kind: RejectKind,
        echo: &Echo,
        unheld: bool,
        sink: &mut dyn ExecSink,
    ) {
        let Some((rpc, key)) = self.place_echoed(echo) else {
            if !self.refused_after_ack(status, kind, echo, sink) {
                self.refused_unmatched(status, kind, unheld, sink);
            }
            return;
        };
        self.counts.places_rejected += 1;
        let item = ItemRef {
            idx: 0,
            cid: Some(key.cid),
            vid: None,
        };
        let outcome = SubmitOutcome::Rejected(refusal_of(status, kind));
        self.answer(rpc, Some(item), outcome, sink);
    }

    /// [`Self::refused`] for a place held since its `ACK` whose client id and symbol `echo`
    /// repeats exactly, byte for byte, as a place in flight is matched. Whether one was refused.
    fn refused_after_ack(
        &mut self,
        status: &'static str,
        kind: RejectKind,
        echo: &Echo,
        sink: &mut dyn ExecSink,
    ) -> bool {
        let (cid, symbol) = (echo.cid.as_deref(), echo.symbol.as_deref());
        let echoes = |a: &Acked| cid == Some(&a.key.wire) && symbol == Some(&a.key.symbol);
        let Some(at) = self.acked.iter().position(echoes) else {
            return false;
        };
        let place = self.acked.remove(at);
        self.counts.places_refused += 1;
        sink.push(VenueMeta::NONE, place.refusal(kind, Some(status), status));
        true
    }

    /// [`Self::refused`] for a status that answers no place (FBC-valg): counted, and told to the
    /// consumer as an error no request carries, which settles nothing and ends no order, so the
    /// order it may name counts as resting as before (decision 0162 item 3). Before the stream is
    /// authenticated it is held until [`Self::confirmed`] reports it so, since a consumer reads an
    /// error before that as a refused login. An `unheld` one pushes nothing (decision 0147 item 2).
    fn refused_unmatched(
        &mut self,
        status: &'static str,
        kind: RejectKind,
        unheld: bool,
        sink: &mut dyn ExecSink,
    ) {
        self.counts.rejects_unmatched += 1;
        if unheld {
            return;
        }
        let reject = refusal_of(status, kind);
        if self.phase == Phase::Authenticated {
            sink.push(VenueMeta::NONE, ExecEvent::UncorrelatedError(reject));
        } else {
            self.refused_early.push(reject);
        }
    }

    /// An err: the arm's rejection when it echoes the arm in flight (`arm`) with a code other
    /// than `RateLimited` (decision 0132 item 1, as 0147 item 1 reads 0134 item 5), decided
    /// before the err is read as every err is, which may end the epoch. The rejection carries
    /// the documented code alone: the message is a span (0132 item 3), which the codec reads
    /// as absent (0134 item 5). A `RateLimited` one settles nothing, and leaves the arm to fail
    /// at its deadline (0132 item 1): no later echo answers it. `balances` is whether it is read
    /// as the balance's refusal ([`Self::refuses_balances`]).
    fn on_err_frame(
        &mut self,
        err: echo::Err<'_>,
        arm: Option<RpcId>,
        balances: bool,
        sink: &mut dyn ExecSink,
        fx: &mut Effects,
    ) {
        if arm.is_some() && err.code == Some(ErrCode::RateLimited) {
            self.arm_rate_refused = true;
        } else if let Some(rpc) = arm {
            self.counts.arm_rejected += 1;
            let reject = Reject {
                kind: RejectKind::Other,
                venue_code: err.code.map(|code| code.wire().into()),
                raw: Arc::from(""),
            };
            self.answer(rpc, None, SubmitOutcome::Rejected(reject), sink);
        }
        self.on_err(err, balances, fx);
    }

    /// An err, `balances` whether it is read as the balance's refusal.
    fn on_err(&mut self, err: echo::Err<'_>, balances: bool, fx: &mut Effects) {
        match err.code {
            Some(code) => self.counts.errs[code.index()] += 1,
            None => self.counts.undocumented_errs += 1,
        }
        if balances {
            self.balances_refused();
        }
        match err.code {
            Some(ErrCode::RateLimited) => self.hold(
                err.echo_type.and_then(rate::operation),
                err.message.and_then(rate::hint),
                fx,
            ),
            // Decision 0179 item 3: the balance's refusal ends nothing.
            _ if balances => {}
            _ if self.phase != Phase::Authenticated => {
                self.end(fx, "a QFEX err before the stream was authenticated");
            }
            Some(code) if !code.ends_session() => {}
            Some(_) => self.end(fx, "a QFEX err about the session"),
            None => self.end(fx, "an undocumented QFEX err"),
        }
    }

    /// Whether `err` is, or may be, QFEX refusing the epoch's [`BALANCES`] subscription (decision
    /// 0179 item 3): one echoing a `subscribe`, the only one QFEX has left to answer once the
    /// three are confirmed; or, where [`Self::may_refuse_balances`], one that names no request
    /// type and is no RateLimited err, which holds the budgets and ends nothing as it is.
    fn refuses_balances(&self, err: &echo::Err<'_>) -> bool {
        match err.echo_type {
            Some("subscribe") => self.balances.asked,
            Some(_) => false,
            None => self.may_refuse_balances() && err.code != Some(ErrCode::RateLimited),
        }
    }

    /// Whether a frame that does not say what it answers is taken for the refusal of the epoch's
    /// [`BALANCES`] subscription: it was sent, nothing was read as its refusal yet, and the
    /// epoch's resync has not ended. So no place is in flight, since the session sends none before
    /// (decision 0058), and what may be has its own deadline: the arm and the resync, whose end
    /// the epoch, and a cancel. Neither a confirmation nor a balance closes it, since no page says
    /// that QFEX refuses before it answers.
    fn may_refuse_balances(&self) -> bool {
        let Balances { asked, refused, .. } = self.balances;
        self.phase == Phase::Authenticated && asked && !refused && !self.resynced
    }

    /// A frame the codec cannot read or does not recognise, its caller having seen that it names no
    /// private state: taken for the balance's refusal where one may be (decision 0179 item 3), and
    /// `false`, for the caller to refuse it, everywhere else.
    fn taken_for_balances_refusal(&mut self) -> bool {
        let taken = self.may_refuse_balances();
        if taken {
            self.balances_refused();
        }
        taken
    }

    /// QFEX refused the [`BALANCES`] subscription, or may have: counted, and nothing else.
    fn balances_refused(&mut self) {
        self.counts.balance_refusals += 1;
        self.balances.refused = true;
    }

    /// A `balance_response` not as documented: counted alone (decision 0179 item 4).
    fn balances_unread(&mut self) {
        self.balances.answered = true;
        self.counts.balances_unread += 1;
    }

    /// Whether the codec reads the account's balance now: under `production_reconnecting` alone,
    /// on an epoch whose authentication QFEX has answered and which has not ended.
    fn reads_balances(&self) -> bool {
        matches!(self.mode, Mode::Reconnecting(_))
            && matches!(self.phase, Phase::Subscribing(_) | Phase::Authenticated)
    }

    /// Asks for the account's balance on an epoch whose three channels are confirmed, under
    /// `production_reconnecting` alone, unless [`BALANCES_TRIES`] epochs in a row asked and came
    /// to nothing (decision 0179 items 1 and 3). Normal traffic: it never uses the safety
    /// reserve, and one the buckets have no room for is dropped unwritten, the epoch open.
    fn ask_balances(&mut self, fx: &mut Effects) {
        if !matches!(self.mode, Mode::Reconnecting(_)) || self.balances_missed >= BALANCES_TRIES {
            return;
        }
        self.balances.asked = true;
        let (frame, charge, _) = subscription(BALANCES);
        fx.push(Effect::Send {
            stream: TRADE,
            frame,
            rpc: None,
            class: TrafficClass::Normal,
            charge,
        });
    }

    fn on_auth_reply(&mut self, top: &[Member<'_>], fx: &mut Effects) {
        if !auth_success(top) {
            return self.end(fx, "QFEX did not authenticate the stream");
        }
        // Not yet reported: that waits for the last confirmation.
        self.phase = Phase::Subscribing(0);
        for channel in CHANNELS {
            let (frame, charge, class) = subscription(channel);
            fx.push(Effect::Send {
                stream: TRADE,
                frame,
                rpc: None,
                class,
                charge,
            });
        }
    }

    /// QFEX confirmed the subscription of `CHANNELS[at]`. The confirmation that completes the
    /// epoch's three reports the stream authenticated, tells each refusal held until it was
    /// ([`Self::refused_unmatched`]), and asks for the balance ([`Self::ask_balances`]); a repeat,
    /// or one once reported, changes nothing.
    fn confirmed(&mut self, at: usize, sink: &mut dyn ExecSink, fx: &mut Effects) {
        self.counts.subscribed += 1;
        let Phase::Subscribing(mask) = self.phase else {
            return;
        };
        let mask = mask | 1 << at;
        if mask != ALL_CONFIRMED {
            self.phase = Phase::Subscribing(mask);
            return;
        }
        self.phase = Phase::Authenticated;
        sink.push(
            VenueMeta::NONE,
            ExecEvent::Conn {
                stream: TRADE,
                state: ConnState::Authenticated,
            },
        );
        for reject in self.refused_early.drain(..) {
            sink.push(VenueMeta::NONE, ExecEvent::UncorrelatedError(reject));
        }
        self.ask_balances(fx);
    }

    /// A frame past the auth reply, whether or not every subscription is confirmed yet.
    fn on_private(
        &mut self,
        top: &[Member<'_>],
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
        sink: &mut dyn ExecSink,
        fx: &mut Effects,
    ) -> Result<(), DecodeError> {
        if self.reads_balances() && self.on_balances(top, sink) {
            return Ok(());
        }
        if let Some((name, at)) = channel_reply(top) {
            match name {
                "subscribed" => {
                    self.confirmed(at, sink, fx);
                    return Ok(());
                }
                "unsubscribed" => {
                    self.counts.unsubscribed += 1;
                    self.end(fx, "QFEX unsubscribed a private channel");
                    return Ok(());
                }
                _ => {}
            }
        }
        let decodes = self.mode.settings().is_some();
        // Decision 0186: a member QFEX adds beside the envelope changes nothing, but a second
        // private-state envelope does.
        let mut states = top
            .iter()
            .filter(|(name, _)| private::ENVELOPES.contains(&name.as_ref()));
        if let (Some((name, value)), None) = (states.next(), states.next())
            && (name == "order_response" || decodes && name == private::ORDER_ANSWER)
            && value
                .members()
                .and_then(|order| json::get(order, "status"))
                .and_then(Node::str)
                == Some("RATE_LIMITED")
        {
            // Only a request's echo names a bucket (0126), and neither frame carries one: hold
            // them all.
            unknown::note_others("a RATE_LIMITED order answer", top, &[name.as_ref()]);
            self.hold(None, None, fx);
            return Ok(());
        }
        if decodes {
            if let Some(read) = self.on_resync_page(top, scope, specs, sink, fx) {
                return read;
            }
            if let Some(read) = self.on_history_page(top, scope, specs, sink, fx) {
                return read;
            }
            return self.on_decoded(top, scope, specs, sink, fx);
        }
        let Some(read) = private::inspect(top, scope) else {
            self.end(fx, "an unrecognised QFEX trade frame");
            return Err(DecodeError::Malformed("unrecognised QFEX trade frame"));
        };
        self.counts.private_state += 1;
        // Recording-only, private state is not normalized, and ends the epoch (FBC-zeb0).
        self.end(fx, "QFEX private state is not normalized yet");
        let state = read.map_err(|_| DecodeError::Malformed("invalid QFEX private state"))?;
        self.last = Some(state);
        Ok(())
    }

    /// Under `production_reconnecting`, whether the frame is about the balance, and then read
    /// (decision 0179 items 2 and 4): a reply about [`BALANCES`], counted and ending nothing, or
    /// a `balance_response`, pushed as the account's balance, one not as documented counted
    /// alone. A member QFEX adds beside a `balance_response` changes nothing, but private state
    /// beside one is never passed over: that frame is read as any other.
    fn on_balances(&mut self, top: &[Member<'_>], sink: &mut dyn ExecSink) -> bool {
        if let Some((_, value)) = top
            .iter()
            .find(|(name, _)| matches!(name.as_ref(), "subscribed" | "unsubscribed"))
            && value.str() == Some(BALANCES)
            && !private::names_state(top)
        {
            unknown::note_others(
                "a balances channel reply",
                top,
                &["subscribed", "unsubscribed"],
            );
            self.counts.balance_replies += 1;
            return true;
        }
        let body = json::get(top, private::BALANCE);
        let Some(body) = body.filter(|_| !private::names_state(top)) else {
            return false;
        };
        unknown::note_others("a balance_response frame", top, &[private::BALANCE]);
        match private::balance(body) {
            Some((equity, available)) => {
                self.balances.answered = true;
                self.counts.balances += 1;
                sink.push(VenueMeta::NONE, ExecEvent::Balance { equity, available });
            }
            None => self.balances_unread(),
        }
        true
    }

    /// A private state frame in a probe mode or with none (FBC-jxau, decision 0132 items 5 and
    /// 8, decision 0143 item 4, FBC-aecm), decoded into its events with the epoch kept open: a
    /// frame not as documented is a decode error, and only one the codec does not recognise
    /// ends the epoch.
    /// Each answer is pushed before the order's update or the position that gives it: an order
    /// response answers the place echoing it exactly (FBC-jdj7), an executed status gives a
    /// provisionally accepted place its second phase, a `CANCELLED` refuses its place or gives it
    /// that phase and then accepts the cancels naming its order, a reject status rejects or
    /// refuses its place, or with none to answer is told as an error no request carries, and is
    /// no update, a `NO_SUCH_ORDER` rejects a cancel and is no update, and a position makes final
    /// every place of its instrument still awaiting its second phase (the module documentation,
    /// item 8).
    fn on_decoded(
        &mut self,
        top: &[Member<'_>],
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
        sink: &mut dyn ExecSink,
        fx: &mut Effects,
    ) -> Result<(), DecodeError> {
        let Some(read) = private::decode(top, scope, specs) else {
            if self.taken_for_balances_refusal() {
                return Ok(());
            }
            // Decision 0186: a frame QFEX added that says nothing about an order, a fill or a
            // position is passed over; one that may is still a frame the codec cannot read.
            if !unknown::about_state(top) {
                self.counts.unknown_frames += 1;
                for (name, _) in top {
                    unknown::note("a trade frame of a kind the codec does not read", name);
                }
                return Ok(());
            }
            self.end(fx, "an unrecognised QFEX trade frame");
            return Err(DecodeError::Malformed("unrecognised QFEX trade frame"));
        };
        self.counts.private_state += 1;
        let decoded = match read {
            Ok(decoded) => decoded,
            Err(Misread::Status) => {
                self.counts.unmapped_statuses += 1;
                return Err(DecodeError::Malformed("unmapped QFEX order status"));
            }
            Err(Misread::Shape) => {
                return Err(DecodeError::Malformed("invalid QFEX private state"));
            }
        };
        match decoded {
            Decoded::Order {
                mut update,
                left,
                status,
                echo,
            } => {
                if let Some(left) = left {
                    self.read_fill_part(&mut update, status, left)?;
                }
                self.track_update(&update, status);
                match status {
                    Status::Ack => {
                        let provisional = accepted_at(AckLevel::Provisional);
                        self.settle_place(&update, &echo, provisional, sink);
                    }
                    Status::Cancelled => {
                        self.cancelled(&update, echo.request.as_deref(), sink);
                        if let Some(vid) = &update.vid {
                            self.accept_cancels(vid, sink);
                        }
                    }
                    Status::Filled | Status::IocPartiallyFilled | Status::IocCancelled => {
                        if !self.settle_place(&update, &echo, accepted(), sink) {
                            self.executed(update.vid.as_ref(), sink);
                        }
                    }
                }
                // Decision 0166's fence (c): under production_supervised a cancel's update states
                // no filled part, once decision 0162 item 2 has read the frame's own fields
                // above; fbc-oms keeps the larger part an earlier FILLED or IOC_PARTIALLY_FILLED
                // stated, and fills settle by fill_response.
                let cancelled = matches!(status, Status::Cancelled | Status::IocCancelled);
                if cancelled && self.mode.production() {
                    update.cum_filled = Lots::ZERO;
                }
                sink.push(VenueMeta::NONE, ExecEvent::Order(update));
            }
            Decoded::Refused {
                status,
                kind,
                echo,
                unheld,
            } => self.refused(status, kind, &echo, unheld, sink),
            Decoded::NoSuchOrder(vid) => self.reject_cancel(&vid, sink),
            Decoded::Fill { fill, secs } => {
                self.latest_fill_secs = self.latest_fill_secs.max(Some(secs));
                self.credit_fill(&fill);
                self.filled(fill.vid());
                sink.push(VenueMeta::NONE, ExecEvent::Fill(fill));
            }
            Decoded::Position {
                inst,
                qty,
                avg_entry,
            } => {
                self.passed_on(inst, sink);
                sink.push(
                    VenueMeta::NONE,
                    ExecEvent::Position {
                        inst,
                        qty,
                        avg_entry,
                    },
                );
            }
            Decoded::Page => self.counts.pages_unasked += 1,
            // It answers no request in flight: a query of the order stands until its deadline,
            // and until then no NO_SUCH_ORDER settles a cancel of the same order.
            Decoded::Answer => self.counts.order_answers += 1,
            Decoded::Unheld => self.counts.unheld += 1,
        }
        Ok(())
    }
}

/// Whether `auth` was built for the account `cfg` binds, `account` its consumer's key as the
/// configuration's guard read it: refused, naming the account key, for another key, or for the
/// primary account where `cfg` selects a subaccount or the other way round (decision 0122).
fn bound(auth: &TradeAuth, account: AccountKey, cfg: &VenueConfig) -> Result<(), ConfigError> {
    let subaccount = matches!(
        crate::auth::account_selection(cfg)?,
        crate::auth::AccountSelection::Subaccount(_)
    );
    if auth.account() != account || auth.is_subaccount() != subaccount {
        return Err(ConfigError::Invalid {
            key: crate::auth::ACCOUNT_KEY,
            reason: "the trade handle was built for another account",
        });
    }
    Ok(())
}

/// A request accepted at `AckLevel::Final`: the arm by its ack, a cancel by a `CANCELLED`
/// naming its order, a place by an executed status or its second phase. Final, since fbc-oms
/// ends a tombstone order only on a cancel accepted at Final (decision 0132 items 1 and 8).
fn accepted() -> SubmitOutcome {
    accepted_at(AckLevel::Final)
}

fn accepted_at(ack: AckLevel) -> SubmitOutcome {
    SubmitOutcome::Accepted { ack }
}

/// A `status` of [`private::REJECTS`], of `kind`, as fbc-core carries a refusal: the status is its
/// code and all QFEX's frame says of it.
fn refusal_of(status: &str, kind: RejectKind) -> Reject {
    Reject {
        kind,
        venue_code: Some(status.into()),
        raw: Arc::from(status),
    }
}

/// The journal's spans of a frame off a trade socket with no arm sent on it: decision 0134's
/// for one that can echo a request (one span, whole, for a binary one), and `account`, the
/// spans the socket's authentication names (`TradeAuth::inbound_spans`, or the probe's account
/// reads', FBC-h3z1), for the rest.
pub(crate) fn frame_spans(account: &[Range<u32>], frame: RawFrame<'_>) -> Vec<Range<u32>> {
    if !rate::can_echo(frame.bytes()) {
        return account.to_vec();
    }
    match frame {
        RawFrame::Text(text) => echo::spans(text, account),
        RawFrame::Binary(bytes) => {
            let end = u32::try_from(bytes.len()).unwrap_or(u32::MAX);
            std::iter::once(0..end)
                .filter(|span| !span.is_empty())
                .collect()
        }
    }
}

/// The frame subscribing `channel`, one of [`CHANNELS`] or [`BALANCES`], as the AsyncAPI's
/// `subscribe_orders`, `subscribe_fills`, `subscribe_positions` and `subscribe_balance` show it,
/// and what it is charged and sent as: the rate page's 0.1 under `Subscribe`, Safety traffic (the
/// balance's is sent as Normal). The codec sends one per channel of [`CHANNELS`] on a successful
/// auth reply, and the probe's liveness hold the same three (`account_reads::subscriptions`,
/// decision 0146).
pub(crate) fn subscription(channel: &str) -> (WireSlice, RateCharge, TrafficClass) {
    let body = format!(r#"{{"type":"subscribe","params":{{"channels":["{channel}"]}}}}"#);
    (
        WireSlice::plain(body.into_bytes()),
        RateCharge::one(OpKind::Subscribe, None),
        TrafficClass::Safety,
    )
}

/// A reply about one of [`CHANNELS`]: `top`, the members of a frame in none of the err and ack
/// envelopes, holds one member whose value is a string naming a channel the codec subscribes (the
/// AsyncAPI's `{"subscribed":…}` and `{"unsubscribed":…}` replies to a subscribe and an
/// unsubscribe). The member's name, and the channel's place in [`CHANNELS`]. A member QFEX adds
/// beside a `subscribed` or `unsubscribed` one is passed over and named once (decision 0186),
/// but never one of the private-state envelopes; with any other name the member must be the
/// frame's only one, as before. The codec and the probe's liveness hold
/// (`account_reads::confirmation`, decision 0146) read nothing else as one.
pub(crate) fn channel_reply<'t>(top: &'t [Member<'_>]) -> Option<(&'t str, usize)> {
    let channel = |value: &Node<'_>| {
        let channel = value.str()?;
        CHANNELS.iter().position(|ours| *ours == channel)
    };
    if let [(name, value)] = top {
        return Some((name.as_ref(), channel(value)?));
    }
    if private::names_state(top) {
        return None;
    }
    let mut replies = top
        .iter()
        .filter(|(name, _)| matches!(name.as_ref(), "subscribed" | "unsubscribed"));
    let (Some((name, value)), None) = (replies.next(), replies.next()) else {
        return None;
    };
    let at = channel(value)?;
    unknown::note_others("a channel reply", top, &[name.as_ref()]);
    Some((name.as_ref(), at))
}

/// Whether `top`, the members of a frame in none of the err and ack envelopes, is QFEX's reply
/// that the stream is authenticated: the authenticate page's `{"type":"auth","result":"success"}`
/// (with no `err` beside it) or the AsyncAPI's `{"authenticated":true}`, its one member. The
/// codec and the probe's account reads (FBC-h3z1) take nothing else as success.
pub(crate) fn auth_success(top: &[Member<'_>]) -> bool {
    let text = |name: &str| json::get(top, name).and_then(Node::str);
    let documented = text("type") == Some("auth")
        && text("result") == Some("success")
        && json::get(top, "err").is_none();
    // Decision 0186: a member QFEX adds beside `authenticated` is passed over, but never an
    // `err` or a private-state envelope.
    let observed = json::get(top, "authenticated")
        .is_some_and(|value| matches!(value.kind, Kind::Literal("true")))
        && json::get(top, "err").is_none()
        && !private::names_state(top);
    if observed {
        unknown::note_others("the authenticated reply", top, &["authenticated"]);
    }
    documented || observed
}

impl ExecCodec for QfexExec {
    fn nonces_for(&self, call: CtxCall) -> u16 {
        match call {
            // Decision 0166's fence (a): an opening under production_supervised after the first
            // writes nothing, so it asks for no nonce, and no nonce source can end the session
            // before the fence ends the epoch, counted.
            CtxCall::Open(TRADE) if self.opened && matches!(self.mode, Mode::Supervised(_)) => 0,
            CtxCall::Open(TRADE) => TradeAuth::NONCES,
            CtxCall::Resync if self.mode.settings().is_some() => TradeAuth::REST_NONCES,
            // Decision 0174 item 4: the pending history timer's firing signs its read.
            CtxCall::Timer(tag) if self.history_firing(tag) => TradeAuth::REST_NONCES,
            _ => 0,
        }
    }

    fn on_open(&mut self, stream: StreamId, ctx: &EncodeCtx, fx: &mut Effects) {
        self.opens = self.opens.wrapping_add(1);
        self.phase = Phase::Closed;
        // A new connection: nothing sent on it, no arm (QFEX's flag is per connection), and no
        // resync; the orders placed, those kept ended and the latest fill time span epochs, as
        // the history's watch does, its reads and pending timer cleared (decision 0174 item 9).
        self.drop_resync();
        // Decision 0179 item 3: what the epoch before came to, if it asked for the balance.
        let Balances {
            asked, answered, ..
        } = std::mem::take(&mut self.balances);
        if asked {
            let served = answered && self.resynced;
            self.balances_missed = if served { 0 } else { self.balances_missed + 1 };
        }
        self.resynced = false;
        self.armed = None;
        self.arm_rate_refused = false;
        self.in_flight.clear();
        self.acked.clear();
        self.refused_early.clear();
        self.history_open();
        if stream != TRADE {
            return;
        }
        // Decision 0166's fence (a): one connection epoch per codec under production_supervised.
        // A later opening writes nothing, the authentication included, and ends its epoch, so the
        // codec never authenticates, arms, resyncs or places again.
        let again = std::mem::replace(&mut self.opened, true);
        if again && matches!(self.mode, Mode::Supervised(_)) {
            self.counts.openings_refused += 1;
            return self.end(fx, "QFEX production_supervised serves one connection epoch");
        }
        // Decision 0175 item 2: each epoch is a fresh start, beside a registry that starts over
        // with it, so nothing an earlier one placed is read or matched again.
        if matches!(self.mode, Mode::Reconnecting(_)) {
            self.placed.clear();
            self.ended.clear();
            self.latest_fill_secs = None;
        }
        let Ok(frame) = self.auth.frame(ctx) else {
            return self.end(fx, "QFEX authentication could not be signed");
        };
        self.phase = Phase::Awaiting;
        fx.push(Effect::Send {
            stream: TRADE,
            frame,
            rpc: None,
            class: TrafficClass::Safety,
            charge: RateCharge::one(OpKind::Control, None),
        });
        fx.push(Effect::Timer {
            tag: self.deadline(),
            after: AUTH_DEADLINE,
        });
    }

    /// One frame for a command `order.rs` sends, or the probe's one arm per epoch, once the
    /// stream is authenticated; a command it refuses is refused for what it is, whatever the
    /// epoch, and under `production_probe` that is every place, batch place and amend, refused
    /// first, with nothing changed (decision 0145), or with `qfex.exec.production_places` every
    /// batch place and amend and every place but the place stages' two shapes at the minimum
    /// (decision 0148 item 4). QFEX signs no order and takes no nonce, so
    /// the receipt is empty.
    fn encode(
        &mut self,
        cmd: &VenueCommand,
        rpc: RpcId,
        specs: &SpecTable,
        ctx: &EncodeCtx,
        _t: &mut PathStamps<'_>,
        fx: &mut Effects,
    ) -> Result<EncodeReceipt, NotSentReason> {
        let request = match (cmd, self.placing()) {
            (
                VenueCommand::Place(_) | VenueCommand::PlaceBatch(_) | VenueCommand::Amend(_),
                Placing::Refused,
            )
            | (VenueCommand::PlaceBatch(_) | VenueCommand::Amend(_), Placing::Stages) => {
                return Err(NotSentReason::Unsupported);
            }
            (VenueCommand::Place(order), Placing::Stages) => {
                order::staged(order, specs)?;
                order::request(cmd, specs)?
            }
            (VenueCommand::ArmCancelOnDisconnect(on), _) => self.arm(*on)?,
            _ => order::request(cmd, specs)?,
        };
        if self.phase != Phase::Authenticated {
            return Err(NotSentReason::Disconnected);
        }
        // One reply of a kind in flight (decision 0132 item 5), which takes a query's answer for
        // a frame of the resync's pages: refused while they run, until a record changes it.
        if matches!(cmd, VenueCommand::Query(_)) && self.orders_paging() {
            return Err(NotSentReason::Backpressure);
        }
        self.record_place(cmd, &request.sent, ctx);
        if matches!(request.sent, Sent::Arm) {
            self.armed = Some(rpc);
        }
        self.in_flight.push((rpc, request.sent));
        fx.push(Effect::Send {
            stream: TRADE,
            frame: WireSlice::plain(request.frame),
            rpc: Some(RpcCall {
                id: rpc,
                timeout: self.rpc_timeout,
            }),
            class: cmd.traffic_class(),
            charge: request.charge,
        });
        Ok(EncodeReceipt::new())
    }

    fn on_frame(
        &mut self,
        stream: StreamId,
        frame: RawFrame<'_>,
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
        sink: &mut dyn ExecSink,
        fx: &mut Effects,
    ) -> Result<(), DecodeError> {
        // What the journal keeps of the frame, and so all replay can read (0134 item 5).
        let clear = json::blank(frame.bytes(), &self.spans(frame));
        let text = match (stream, frame) {
            (TRADE, RawFrame::Text(_)) => String::from_utf8(clear).ok(),
            _ => None,
        };
        let root = text.as_deref().and_then(json::parse);
        let Some((root, top)) = root.as_ref().and_then(|root| Some((root, root.members()?))) else {
            if self.taken_for_balances_refusal() {
                return Ok(());
            }
            return self.undecodable(fx, NOT_AN_OBJECT);
        };
        if root.repeats() {
            // Decision 0179 items 4 and 3: a balance, or what may be its refusal.
            if !private::names_state(top) {
                if self.reads_balances() && json::get(top, private::BALANCE).is_some() {
                    self.balances_unread();
                    return Ok(());
                }
                if self.taken_for_balances_refusal() {
                    return Ok(());
                }
            }
            return self.undecodable(fx, "QFEX trade frame repeats a member");
        }
        // Whether the frame is the arm's own echo, the arm in flight (decision 0132 item 1).
        let arm = self.arm_echoed(top);
        match echo::envelope(top) {
            Envelope::Ambiguous => {
                if !private::names_state(top) && self.taken_for_balances_refusal() {
                    return Ok(());
                }
                self.undecodable(fx, "QFEX trade frame is two envelopes")
            }
            Envelope::FlatErr(body) | Envelope::NestedErr(body) => {
                let err = echo::err(body);
                let balances = !private::names_state(top) && self.refuses_balances(&err);
                self.on_err_frame(err, arm, balances, sink, fx);
                Ok(())
            }
            Envelope::Ack(_) => {
                self.counts.acks += 1;
                if let Some(rpc) = arm {
                    self.counts.arm_accepted += 1;
                    self.answer(rpc, None, accepted(), sink);
                }
                Ok(())
            }
            Envelope::Other => match self.phase {
                Phase::Awaiting => {
                    self.on_auth_reply(top, fx);
                    Ok(())
                }
                Phase::Subscribing(_) | Phase::Authenticated => {
                    self.on_private(top, scope, specs, sink, fx)
                }
                Phase::Closed => {
                    self.end(fx, "a QFEX trade frame after the epoch ended");
                    Ok(())
                }
            },
        }
    }

    /// The resync's positions read (`resync.rs`), and with both history keys set decision 0174's
    /// history read, judged by its tag's kind; every other answer is refused.
    fn on_http(
        &mut self,
        tag: HttpTag,
        resp: Result<HttpResponse<'_>, HttpFailure>,
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
        sink: &mut dyn ExecSink,
        fx: &mut Effects,
    ) -> Result<(), DecodeError> {
        if self.history_answer(tag) {
            return self.on_history_answer(tag, resp, fx);
        }
        self.on_positions(tag, resp, scope, specs, sink, fx)
    }

    /// QFEX's authentication deadline, which runs from the opening until the last subscription
    /// is confirmed, and the resync's own: past either, the epoch ends. With both history keys
    /// set, decision 0174's history timer and trades pages' deadlines (`resync.rs`).
    fn on_timer(&mut self, tag: TimerTag, ctx: &EncodeCtx, fx: &mut Effects) {
        if self.on_resync_timer(tag, fx)
            || self.on_history_timer(tag, ctx, fx)
            || tag != self.deadline()
        {
            return;
        }
        match self.phase {
            Phase::Awaiting => self.end(fx, "QFEX authentication unanswered within 60 s"),
            Phase::Subscribing(_) => {
                self.end(fx, "QFEX private subscriptions unconfirmed within 60 s");
            }
            Phase::Closed | Phase::Authenticated => {}
        }
    }

    /// A sent command no reply answered ends `Unknown` at its deadline: the probe's arm, places
    /// and cancels when nothing answered them, and every command of the recording-only codec.
    fn on_rpc_timeout(&mut self, rpc: RpcId, sink: &mut dyn ExecSink) {
        self.in_flight.retain(|(sent, _)| *sent != rpc);
        sink.push(
            VenueMeta::NONE,
            ExecEvent::Outcome {
                rpc,
                item: None,
                outcome: SubmitOutcome::Unknown,
            },
        );
    }

    /// In a probe mode or with none, decision 0132 item 5's resync (`resync.rs`): its positions
    /// read, signed with the two nonces `nonces_for` asks, its first page and its own deadline.
    /// Recording-only, the epoch ends, since a session must never believe it resynced.
    fn resync(&mut self, ctx: &EncodeCtx, fx: &mut Effects) {
        self.start_resync(ctx, fx);
    }

    /// A frame's spans as [`QfexExec`]'s `spans` gives them; an HTTP answer's, the account's
    /// (`TradeAuth::inbound_spans`, the positions' `balance` values among them), or its whole
    /// body for a status outside 2xx, which nothing decodes.
    fn redact_inbound(&self, input: Inbound<'_>) -> InboundSpans {
        match input {
            Inbound::Frame(frame) => InboundSpans::frame(self.spans(frame)),
            Inbound::Http(_, resp) if !account_reads::success(resp.status) => {
                InboundSpans::response(Vec::new(), account_reads::whole(resp.body))
            }
            Inbound::Http(..) => self.auth.inbound_spans(input),
        }
    }
}
