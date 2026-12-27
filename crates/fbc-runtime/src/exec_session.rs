//! An order-entry session (FBC-oaz, decision 0053): drives one account's order-entry
//! connections, as [`VenueFactory::plan_exec`] plans them, through connection epochs on the
//! shared session core (FBC-e73), with one [`ExecCodec`] for the session's life (decisions 0002,
//! 0014, 0015, 0019, 0023). The first planned connection carries the orders; what the module
//! docs say of "the connection" is that one's, and the others' are driven beside it (FBC-tnsf,
//! decision 0115; see the last section).
//!
//! The session opens the endpoint through the consumer's [`Connector`], so its SOCKS5 proxy
//! applies (0019). Each epoch is one life of that connection; the codec is not rebuilt for it,
//! since it holds the account's state (requests waiting for answers, a resync being read) across
//! reconnects. When an epoch opens, the session asks the codec how many nonces its `on_open`
//! needs ([`ExecCodec::nonces_for`] with [`CtxCall::Open`]), reserves exactly that many from the
//! consumer's [`NonceSource`] (none when it asks for none) and calls `on_open` with an
//! [`EncodeCtx`] holding them and the shard clock's wall and monotonic time (0014 item 1).
//!
//! Every frame is stamped from the shard's [`IngestClock`] before it is decoded, and decoded
//! inside the [`DecodeScope`](fbc_core::DecodeScope) [`dispatch`] lends for the venue's own
//! [`VenueCaps`] and the consumer's engine namespace, so client ids and fees decode as
//! `caps.exec` declares them (0015). Every event the codec pushes is stamped with its frame's
//! stamp and handed to the consumer's [`ExecHandler`] at once, on the thread that drives the
//! session and before the next frame is read, as 0023 does for market data. An event of an
//! ended epoch is dropped and counted ([`ExecSession::stale`] of [`Input::Event`]): the epoch
//! ends at once when the consumer stops the session by dropping its [`ExecControl`], even inside
//! its handler, so the rest of the frame being handled reaches it no more. A consumer that would
//! rather have what each connection has already received handed on first asks the session to
//! drain then stop (the section below, decision 0169).
//!
//! The codec's effects are executed in order, each only while the session has not stopped or
//! read a drain call (but a command's reported sent, decision 0169 item 2): a frame for the
//! session's own stream is charged to the buckets and written, a reconnect of it ends the epoch
//! and opens the next through the consumer's [`ReconnectPacing`]. What `on_open` asks for is
//! charged together first: buckets that refuse it for now end the epoch as a drop, so `on_open`
//! runs again on the next, opened no sooner than they would admit it, and frames that never fit
//! together end the session. A session runs once ([`ExecSession::run`]): after an error, or once
//! stopped or drained or its run dropped, the consumer builds a new one to connect again, and its
//! [`ExecOrders`] say it has ended from then on ([`ExecOrders::ended`], decision 0172 item 2), a
//! run dropped once polled included, so nothing is built for it. A frame or reconnect for
//! another stream is a codec defect, refused and counted. A write waits on its peer at most the
//! consumer's [`WriteStall`] window (0036).
//!
//! **The journal (FBC-2pr, decisions 0006, 0078).** With a [`Journal`] set
//! ([`ExecSession::set_journal`]), the session records what crosses its boundary as a market-data
//! session does: each epoch's opening and closing, every frame and HTTP result it receives at its
//! stamp (an ended epoch's hashed whole, since the codec is never handed it) with the
//! credentials the codec names in it as keyed hashes (0028), every ping, pong and close frame it
//! receives (0041), every frame it writes with its kind and redaction spans and the result of the
//! write (none for a write that failed, stalled or was interrupted, whose outcome is unknown,
//! 0036), every HTTP request with its request id, and every codec timer that fires. It also records
//! each nonce it reserves from the consumer's [`NonceSource`], one `Nonce` record per value under
//! the number the consumer gives that source ([`ExecSessionConfig::nonce_source`]), as it is
//! reserved (a short reservation's values included), first, when the journal is set, the one
//! the source names as its high-water ([`NonceSource::high_water`]: the nonce a resumed source
//! resumed after, so a restart stays above it though this process reserves none; RB187-1 on
//! PR #187), and the [`EncodeCtx`] it then hands `on_open`,
//! `on_timer`, the resync or an `encode`, the encode's with its request id, just before the call.
//! An inbound frame or HTTP result is journaled under Safety, since an order-entry stream carries
//! acks and fills that cannot be told apart before they are decoded, and so are each epoch's
//! opening and closing, which replay places them in, and every nonce, so a restart reads every
//! value spent; a write under its frame's class; an encode's context under its command's class,
//! so a cancel's or a reducing order's is Safety; the rest under Normal. An input that came as the
//! control dropped follows the epoch's `Closed`, reaching no codec; spans a codec names that do not
//! fit their input are counted ([`ExecCounters::refused_redactions`]) and that input is hashed
//! whole. The time of an encode, `on_open` or the resync is read once its nonces are reserved; a
//! timer's is its firing's. Each request deadline the session hands `on_rpc_timeout` is journaled
//! under Safety as an `RpcTimeout` record at the stamp its events carry, just before the call,
//! connected or waiting to reconnect, so no ingest sequence the session gives goes unjournaled
//! (FBC-0hfl, decision 0090). Nothing waits on the journal: a record the sink has no room for is
//! dropped and counted there (0006).
//!
//! **HTTP requests, timers and keepalives (FBC-bnl, decision 0056).** A request the codec asks
//! for runs beside the session's reads with its own timeout, charged to the buckets, and its
//! result, or the [`HttpFailure`](fbc_core::HttpFailure) that stands for one, is stamped and
//! handed to the codec's `on_http` inside the venue's decode scope only while the epoch that
//! asked is current: one that comes back after a reconnect is dropped and counted
//! ([`ExecSession::stale`] of [`Input::Http`]), although the codec lives on, as 0027 has it for
//! market data. A timer is set for the epoch that asked; one of an ended epoch fires into
//! nothing, dropped and counted ([`Input::Timer`]), and one of the current epoch calls `on_timer`
//! with an [`EncodeCtx`] holding exactly the nonces [`ExecCodec::nonces_for`] asks for with
//! [`CtxCall::Timer`], reserved from the consumer's [`NonceSource`] as for `on_open`, and the
//! firing's stamp for its time. A source that reserves another count ends the session with
//! [`ExecSessionError::Nonces`], and the timer reaches no codec. An order-entry codec keeps its
//! stream alive with its own timer: it arms one and sends its keepalive frame, charged as it
//! declares, as each fires (design §4.8, `on_timer`). Timers keep firing, and results keep
//! coming back, while a write waits on a peer that stopped reading (FBC-ha3), and what they ask
//! for joins the rest of the write's batch, except once the session has read a drain call, when
//! neither fires nor is taken as the write waits. Once the session stops, no timer firing or
//! result reaches the codec, no effect is executed, and requests still in flight are dropped; a
//! drain first takes the results that have come back (decision 0169 item 3). Dropped, a request
//! whose connection was still opening is never written, and one already written may have reached
//! the venue: nothing more is reported of either, as of a frame written before the stop.
//!
//! **Submitting commands (FBC-0ga, decision 0057).** Commands reach the codec only through the
//! session's [`ExecOrders`] ([`ExecSession::orders`]): an order-affecting one only as the
//! fbc-oms [`Authorization`](fbc_oms::Authorization) issued for it, for the session's account
//! (0013 rule 2, 0045), kept until its command is encoded, and one that affects no order as a
//! [`ControlCommand`](fbc_oms::ControlCommand). Each is given its [`RpcId`] at once and is
//! taken on the session's next turn, after the input being handled: one submitted while the
//! stream had no epoch the codec reported authenticated
//! ([`ConnState::Authenticated`](fbc_core::ConnState::Authenticated)), or on an epoch that has
//! since ended, is `NotSent(Disconnected)`. The session takes an authorization over at its turn
//! (it has one while the order connection waits to connect or reconnect too) or as a drain begins
//! ([`Authorization::hand_over`](fbc_oms::Authorization::hand_over), decision 0152), before it
//! checks, encodes or reports it, so only what it never took (refused for another account or an
//! ended session, or still waiting when it ends) and what it took and gave back unencoded on its
//! nonce source's refusal, unless the shard host keeps it as its own ladder command, is dropped
//! unspent, releasing its place's or batch's orders or its amend's build. An
//! authorization fbc-oms's check at submit
//! ([`Handed::check_at_submit`](fbc_oms::Handed::check_at_submit), decision
//! 0060) refuses, run here just before the encode and not when it was queued, is
//! `NotSent(StaleAuthorization)` with no nonce reserved and nothing written: a place, a batch
//! or an amend whose market's state changed since it was built (the kill switch, a disarm, an
//! arming call) or whose market's position a fill the handler applied moved since it was
//! authorized (decision 0153), or an instrument cancel-all whose I7 guard moved, an order-entry
//! epoch end its registry was told of since its build included (decision 0161); a cancel and a
//! cancel-many always pass (FBC-j5bw, decision 0062). Otherwise it is encoded with an [`EncodeCtx`]
//! holding exactly [`VenueCommand::items`](fbc_core::VenueCommand::items) nonces reserved from
//! the consumer's [`NonceSource`] and the shard clock's time. What the codec refuses is
//! `NotSent` for its reason; effects that do not carry the request
//! ([`Effects::carry_request`]), or that name another stream, a reconnect, an HTTP request the
//! command may not go as (the next section) or
//! a request whose deadline is past the end of the clock, are `NotSent(Unencodable)`, and
//! frames the buckets do not admit together `NotSent(RateBudget)`, each with nothing written.
//! The frames, or the HTTP request with the connection it opens if none is kept for it (decision
//! 0191), are charged together in the
//! class of their command (FBC-e8i, decision 0073), so a command whose request the buckets refuse
//! is `NotSent(RateBudget)` with nothing requested: a normal
//! place or amend and every control command the consumer submits (an order query, an arm, the
//! fee query) stop at each bucket's safety reserve, while a cancel, a reducing order and the
//! session's own cancel-on-disconnect arm and dead-man refreshes may use it until the bucket
//! is empty; each refusal is counted under the scope whose bucket refused it. A dead-man
//! refresh the consumer submits is never sent (decision 0182 item 7, below).
//! Otherwise the handler is told it was sent, with the nonces it used
//! ([`ExecHandler::on_submitted`]), and its effects are executed. A request's deadline runs
//! from just before its frame is written; the first event that answers it
//! ([`ExecEvent::answers`]) clears it, and one still unanswered then is handed to the codec's
//! `on_rpc_timeout` once, which reports it `Unknown`: whether the connection is the one it was
//! written on, a later one, or none while the session waits to reconnect (stamped under the
//! session's current epoch, which is the one it waits to open). A write that fails or stalls
//! after bytes may have left thus reports `Unknown` too. The session never encodes or writes a
//! command twice, and a reconnect never re-sends one (0005, 0013 rule 1). A deadline that falls
//! due while a write waits on a stalled peer is handled once the write ends, within the
//! write-stall window. Once the session has stopped, nothing more is reported. A command
//! submitted while a handler is handed an input's events, on this session or another sharing
//! its [`IngestClock`], is attributed to that input when it is written (decision 0100), and
//! once a Safety one is written as frames, a cancel or a reducing order, its tick-to-wire from
//! that input's kernel receive time, when it has one, is handed to
//! [`ExecHandler::on_tick_to_wire`] (FBC-qfm, as decision 0031 for market data), and none is of
//! one that went as an HTTP request; the
//! session holds a submission, for [`ShardHost`](crate::ShardHost), from its submission until
//! the turn that takes it has written it.
//!
//! **Commands over HTTP (FBC-m8vm, FBC-4nfb, decisions 0081 and 0181).** A codec may carry a
//! command as exactly one HTTP request naming it, and no frame, in place of frames: an order query
//! or the fee query; a cancel, a cancel-many or an instrument cancel-all, on any venue; a place, a
//! batch or an amend only where the venue's caps declare a protection that covers an order
//! whatever connection brought it, a dead-man timer alone; and the session's own dead-man refresh.
//! Anything else over HTTP (a place, a batch or an amend on any other venue, an arm or a disarm, a
//! frame beside a request, two requests) is `NotSent(Unencodable)`, nothing requested; behind a
//! dead-man timer a consumer's arm or disarm never reaches its encode, `NotSent(Unsupported)`
//! (decision 0182 item 2). Every check above runs before the request starts, as for a frame, the
//! epoch's being the order connection's: with no authenticated epoch a cancel too is
//! `NotSent(Disconnected)`.
//!
//! Such a request's deadline runs from just before it starts, and is cleared by the
//! call to the codec's `on_http` for it, whatever the codec pushes, as well as by an event
//! answering it. While the epoch that asked lasts its result always comes back (the request's
//! own timeout bounds it), so its deadline stands only once that epoch ends: then its result is
//! dropped, and the request is handed to `on_rpc_timeout` once at its deadline, on a later epoch
//! or while the session waits to reconnect, which reports it `Unknown`, and it is never requested
//! again (decision 0081): the runtime neither retries a request nor follows a redirect. A dead-man
//! refresh is settled so too: one whose `on_http` pushed no final answer, nothing or a provisional
//! acceptance, is unanswered as that call returns, as a frame's is at its deadline, so the earlier
//! end stands, a market's first refresh on the epoch ends it (decision 0182 items 4 and 7), and a
//! later final acceptance changes nothing.
//!
//! A request may wait for its connection to open, as a frame never does, so an order-affecting
//! command and a refresh have a last check, asked beneath TLS in the poll that writes the request's
//! first byte, on the session's clocks read then, and again at each attempt until a byte is
//! written (decision 0181 item 2). It refuses a command whose authorization fbc-oms's check at
//! submit would refuse now, so never a cancel by name or a cancel-many; a place, a batch or an
//! amend once its epoch has ended or its codec no longer reports its stream authenticated, its
//! request's deadline has passed on either clock, a stop was asked (which ends the epoch, 0053),
//! its connection's rotation has fallen due with no drain asked (0160, 0169), or the epoch holds
//! it as it would at its turn (the margin before its market's dead-man protection ends, above
//! all); and a refresh once its epoch has ended or its stream is no longer reported authenticated,
//! its deadline has passed, or a stop or a drain was asked. Refused, no byte of it is ever
//! written, and it is counted ([`ExecCounters::last_check_refusals`]) and handed to `on_http` as
//! [`HttpFailure::Stale`](fbc_core::HttpFailure::Stale) for its authorization, or
//! [`HttpFailure::NotSent`](fbc_core::HttpFailure::NotSent) otherwise, as a connection that failed
//! while opening is, or whose replacement for a kept one that had closed the buckets refused
//! (decision 0191); the codec reports `NotSent` of a command `on_submitted` said was sent
//! ([`HttpFailure::outcome`](fbc_core::HttpFailure::outcome), item 5). A failure after the
//! connection opened is `Unknown`, since its bytes may have left. The authorization is held for
//! that check until a byte is written or the request is over, and so are the orders it names. A
//! request of an ended epoch goes on beside the next: a cancel by name is still written, and what
//! its last check refuses then is `Unknown` at its deadline, its result dropped as above.
//!
//! **Bounds with a Safety reserve (FBC-hwn, design §5.4, decision 0105).** The commands waiting
//! for the session's turn are bounded by the consumer's [`ExecSessionConfig::outbound`]: Normal
//! traffic (a place, an amend, every control command) is taken while fewer than its Normal
//! bound wait, Safety traffic (a cancel, a cancel-many, an instrument cancel-all, a reducing
//! order) while fewer than the whole bound do. One submitted past that is refused at once,
//! [`SubmitRefusal::Backpressure`](crate::SubmitRefusal::Backpressure) (not sent,
//! `NotSent(Backpressure)`), naming the request id it was given, nothing of it kept (an
//! authorization is dropped, the consumer settling it as a not-sent receipt for that id and
//! planning again; Codex P1 r4312949568 on PR #174), the refusal journaled as a `WriteResult`
//! under its class and that id on the epoch the session is in or waits to open, and counted
//! ([`ExecCounters::backpressure_refusals`]). So a peer that stops reading holds a write, and
//! the handlers of the shard's other members submitting meanwhile, to the bound, and nothing
//! grows past it (Codex P1 r4312640254 on PR #174). The
//! requests in flight (written or asked and neither answered nor timed out) are counted in the
//! consumer's [`InFlight`] table ([`ExecSessionConfig::in_flight`]), shared by the sessions it
//! is handed to: a submitted command its class finds no room for is `NotSent(RateBudget)` at
//! its encode, after the authorization's re-check and before a nonce is reserved, nothing
//! written, counted ([`ExecCounters::in_flight_refusals`]). A place is given back when its
//! request is answered, handed to `on_http` or timed out, when an encoded request is not
//! written, and for every request still in flight once the run ends or its future is dropped.
//!
//! **Cancel-on-disconnect and the resync, every epoch (FBC-w19, decision 0058).** A session
//! takes a venue whose cancel-on-disconnect is per connection, or account-wide with explicit
//! authority bound to its account (0121), or a dead-man timer for each instrument with the
//! consumer's settings and authority (decision 0182, the next section); one declaring
//! `None` is refused when it is built ([`ExecSessionError::CancelOnDisconnect`]). Before either
//! check, a venue whose configuration names the consumer account it is bound to
//! ([`VenueFactory::exec_account_key`]) is refused for any other account
//! ([`ExecSessionError::AccountBinding`], 0122). Once the
//! codec reports an epoch's stream authenticated, the session sends `ArmCancelOnDisconnect(true)`
//! as a request of its own (its id from the account's [`RpcIds`], one nonce reserved, its frames
//! charged together), on every epoch where the protection lapses with the connection and
//! otherwise until an arm is accepted, then calls the codec's `resync` with exactly the nonces
//! [`ExecCodec::nonces_for`] asks for with [`CtxCall::Resync`], its frames and HTTP reads (each
//! with the connection it opens) charged together as `on_open`'s are (buckets that refuse them
//! for now end the epoch as a drop, opened again no sooner than they would admit them; what
//! never fits ends the session, [`ExecSessionError::ResyncNeverFits`]). The arm's and the
//! resync's events reach the handler as any other. Until the venue has finally accepted the arm
//! (a provisional acceptance leaves it pending, its deadline standing) and the resync's
//! `ResyncEnd` has been handed to the handler, the epoch takes no place, batch of places or
//! amend: each is `NotSent(Disconnected)`, counted ([`ExecCounters::unready_refusals`]), with
//! no nonce reserved and nothing written, while cancels and control commands go out
//! ([`ExecOrders::may_place`], true already as the handler hears the event that opens the
//! epoch; what it submits then goes out once it returns). An arm the codec refuses, the buckets
//! do not admit, the venue rejects, or that is unanswered at its deadline fails the epoch: once
//! the input being handled and the commands waiting are taken (a cancel among them goes out),
//! the epoch ends as a drop, counted ([`ExecCounters::arm_failures`]), and the next opens
//! through the pacing, no sooner than the buckets would admit the arm when they refused it for
//! now; an arm whose frames never fit ends the session ([`ExecSessionError::ArmNeverFits`]).
//!
//! **A dead-man timer (FBC-jy2x, decision 0182).** A venue whose protection is a timer for each
//! instrument ([`CancelOnDisconnect::DeadMan`]) takes the consumer's
//! [`ExecSessionConfig::dead_man`] (the timer's length, the refresh interval, the margin) and
//! [`ExecSessionConfig::dead_man_authority`] (its account and markets, each one its spec table
//! holds), with no default, and is refused before anything is planned or opened,
//! [`ExecSessionError::DeadMan`], as [`DeadManRefusal`] says; another venue refuses either. No arm
//! is sent: the consumer's `ArmCancelOnDisconnect` there, and its `RefreshDeadMan` on any venue,
//! is `NotSent(Unsupported)`, nothing reserved or written. Once an epoch's resync has ended, while
//! its stream is authenticated, the session writes, from its own turn, one `RefreshDeadMan` of
//! each market the authority names, for the length, as a request of its own, in frames or as one
//! HTTP request (decision 0181), that may use the
//! safety reserve, one in flight a market, and the next the interval after the last one's start
//! (on either clock), its context at that start, from which its protection is counted, never from
//! its answer; none once the session has stopped or its drain
//! was asked, and none on an epoch it lets go. A refresh whose own request deadline may be longer
//! than the interval ends the session, [`ExecSessionError::RefreshOutlastsInterval`], and one
//! whose frames never fit, [`ExecSessionError::RefreshNeverFits`]. The epoch takes no place, batch
//! or amend until every market's first refresh on it is accepted, counted as above
//! ([`ExecCounters::unready_refusals`]); a first refresh refused, not sent or unanswered at its
//! deadline ends the epoch as a failed arm does ([`ExecCounters::arm_failures`],
//! [`EndCause::ArmFailed`]), the next opening no sooner than the buckets would admit it when they
//! refused it for now, and a later one leaves the earlier end standing and holds back no later
//! connection attempt. A market's protection on the epoch ends at its last accepted refresh's
//! start plus the length, on the shard clock's monotonic time or its wall time, whichever reaches
//! it first: from the margin before that end a place, a batch with an item there or an amend there
//! is `NotSent(Disconnected)`, counted ([`ExecCounters::margin_refusals`]), and from that end
//! every place, batch and amend on every market is so refused, and the epoch, once the cancels
//! waiting have gone out, ends as a drop, counted ([`ExecCounters::dead_man_lapses`],
//! [`EndCause::DeadManLapsed`]), the next authenticating, resyncing and refreshing before any
//! place; once the drain is asked a lapse ends nothing. Each place, batch and amend is judged so
//! as its turn comes, before any nonce is reserved, and again once the codec has encoded it, since
//! the nonce source and the codec may take their time: one held only then is refused and counted
//! the same way, charged nothing and not written, its nonces left reserved. A place, a batch item
//! or an amend on a market the authority does not name, or whose own request deadline may be
//! longer than the margin, the time the venue declares it may hold the order added (decision
//! 0190), is `NotSent(Unencodable)`. Cancels are never held. An accepted refresh
//! covers every order on its market, so an order resting from an earlier epoch on a market the
//! authority names holds nothing; one on a market it does not name is covered by no timer, and the
//! handler is told it as unprotected (FBC-nvxn's quarantine, below).
//!
//! **One timer for the whole account (FBC-a9ll, decision 0196).** Where the timer's scope is
//! [`DeadManScope::Account`](fbc_core::DeadManScope::Account) all of this holds with the account in
//! the place of a market: one refresh, naming the account, due and in flight at a time, the epoch
//! placing once its first is accepted, and one end, whose margin holds every market. Its authority
//! is [`DeadManAuthority::for_account`], whose markets are still the only ones that take a place,
//! a batch or an amend; an order of ours on another is told as unprotected, since each refresh
//! keeps it resting. The session takes the account's lease
//! ([`ExecSessionConfig::dead_man_lease`]) and holds it until it is itself dropped, run or not, so
//! one session at a time refreshes the timer on this machine, among those that take the lease
//! under the same name in the same directory, which every process trading the account must use; a
//! venue whose nonces are per account is refused, since arming its markets needs the same lease. A
//! consumer that restarts after a crash under another client-id namespace first lets the timer run
//! out, as that authority says.
//!
//! **The resync's deadline (FBC-nwpr, decisions 0013, 0053, 0058).** The resync an epoch asks
//! must end within the consumer's [`ExecSessionConfig::resync_deadline`], which has no default
//! (0009), counted from the time of the context the session gives the resync: its `mono`, which
//! the journal holds in the resync's `EncodeCtx` record. Whatever holds the resync (a lost
//! snapshot frame, a codec that drops a resync cut short, a resync read that came back
//! [`HttpFailure::NotSent`](fbc_core::HttpFailure::NotSent) for a reason other than the buckets
//! and is never asked again), once the deadline has passed with the epoch's `ResyncEnd` not
//! handed to the handler, the epoch ends as a drop at the end of the turn that finds it so, once
//! the input being handled and the commands waiting are taken, so a cancel among them goes out;
//! it is counted ([`ExecCounters::resync_timeouts`]), and the next epoch opens through the
//! pacing, arms and resyncs again. Until then the epoch takes cancels and control commands and
//! holds every place and amend, as above. A `ResyncEnd` handed on before that turn ends, from
//! the input the turn takes (a request's deadline falling due with the resync's, say), ends the
//! resync, and the epoch stays open. An input that arrives at the very instant of the deadline
//! is taken first only when the turn's rotation polls its wake before the deadline's, as with the
//! arm's request deadline; otherwise the epoch ends at its deadline with that input unread, and
//! either outcome is correct. The deadline runs from the resync, not from the authentication: the
//! arm's own deadline bounds the arm and this one the read of the venue, and a venue whose
//! protection outlives a connection, which sends no arm on a later epoch, still bounds its
//! resync. Its firing calls no codec and hands the handler no event, so it takes no ingest
//! sequence and has no record of its own (0090 journals the firings that do): what it does, the
//! epoch's end, is journaled as the epoch's `Closed`, as any drop's is, where decoder replay
//! ends the epoch (0138), and what the session takes between the two, the commands waiting, is
//! journaled as any encode is. Decoder replay so needs no deadline of its own to hand the
//! handler what the live session handed it (0006).
//!
//! **An on-demand resync (FBC-rqz0, decision 0171).** On a venue whose caps declare it
//! (`OrderCaps::resync_on_demand`), [`ExecOrders::resync`] asks the session for a further
//! resync of an epoch that places, one at a time. A turn reads whether one is requested once it
//! has taken its input and prepared its arm and resync, before it takes the commands waiting,
//! and asks one requested then at its end, once those commands are taken, if the epoch is still
//! current and places and the turn is not rotating, stopped or draining. One requested while
//! those commands are taken (by a handler told of a command's send, say) is the next turn's,
//! which its request wakes, so a cancel submitted with the request goes first. To ask, the
//! session reserves exactly the nonces the codec's resync asks for, journals them and the
//! context as for the epoch's own resync, and calls the codec's `resync` on the order
//! connection, on the epoch's own login. A stop read then, brought while the nonce source and
//! the codec ran, ends it there: nothing of it is charged, written or counted unwritten, the
//! handler is told nothing, and the epoch ends with the session. Otherwise what it asks for,
//! its frames on the order connection's stream and its HTTP reads with the connection each
//! opens, is charged together as Normal traffic, whatever its label, so it stops at each
//! bucket's safety reserve. Refused, none of it runs, it is counted
//! ([`ExecCounters::on_demand_unwritten`]), the handler is told [`OnDemandResync::Unwritten`]
//! unless the session stopped meanwhile, the epoch goes on, and [`ExecOrders::resync`] is
//! refused for the buckets until they would admit those reads, or for the rest of the session
//! where they never could. Admitted, its deadline runs from the context's `mono`, and its
//! effects run as a command's reported sent do, so a drain asked meanwhile still writes them
//! whole (decision 0169 item 2); a reconnect of the order connection's stream cuts what follows
//! it, and what was charged and did not run stays charged. The handler is told
//! [`OnDemandResync::Asked`] with the context's `mono` and `wall` as its first read (a frame on
//! the order connection's stream or an HTTP request, carrying no request id) is journaled,
//! before that read is written or started, and so before any input its write lets in, unless
//! the session stopped first. Admitted with no read of it journaled once its effects have run
//! (the codec asked none, or a reconnect of the stream came first), it ends as refused reads
//! do, counted and told `Unwritten`, its deadline gone, but holds no later request; once the
//! session has stopped, it is neither counted nor told. Each one asked of the codec is counted
//! ([`ExecCounters::on_demand_resyncs`]), those a stop overtook included. A drain asked from
//! another thread while one is asked, after the turn read none, leaves it to go on as at any
//! turn, written whole or refused. It holds no place or amend and adds no order to those held
//! unprotected. It ends as its `ResyncEnd` or `ResyncFailed` is handed to the handler, before
//! the handler hears it, as its reads go unwritten, or with its epoch, never asked or applied
//! after; its deadline, standing while it is asked and unanswered, passing first ends the epoch
//! as a drop at the end of that turn, counted ([`ExecCounters::on_demand_timeouts`]), as the
//! epoch's own resync's does. From the session's reading of a drain's call none is asked
//! (decision 0169 item 2): a request not yet asked then, or taken after it and before the drain
//! begins, is never asked.
//!
//! **Silence and rotation (FBC-ai32, decision 0160).** Each connection the session drives has
//! the consumer's silence window ([`ExecSessionConfig::liveness`]). It runs from its epoch's
//! open and from each WebSocket message read on it, pings, pongs and close frames included;
//! nothing else restarts it. It is judged between writes: once it has run out, no codec timer
//! fires on that connection, and the turn that finds it so, once it has taken its input, reads
//! a frame already waiting as heard. With none, it ends the epoch as a drop, counted
//! ([`ExecCounters::silences`]), before it arms, resyncs or sends a waiting command there, and
//! lets the socket go with no close frame: each command still waiting is
//! `NotSent(Disconnected)`, and each request written keeps its deadline. Where the venue
//! declares an order-entry lifetime, each connection rotates the consumer's margin before it.
//! From the turn that finds the rotation due, the epoch arms, resyncs and places nothing more,
//! a place or an amend `NotSent(Disconnected)` as before its arm and resync; that turn sends
//! the cancels and control commands waiting, then ends the epoch with no close frame, counted
//! ([`ExecCounters::rotations`]), and the next opens without the floor, within the attempt
//! budget. Neither firing calls a codec, takes a stamp or has a journal record: the journal
//! holds the epoch's `Closed`, where decoder replay ends it. An in-process stream has neither.
//!
//! **Orders resting from an earlier epoch (FBC-nvxn, decision 0080).** An arm may cover only
//! the orders placed after it. On a venue that does not declare that it covers the orders
//! already open (`CancelOnDisconnect::PerConnection::covers_open_orders`), every order of ours
//! the resync of an epoch that sent an arm shows resting was placed on an earlier epoch and is
//! unprotected: once the epoch takes places, the handler is told them, once
//! ([`ExecHandler::on_unprotected`]), and cancels them through fbc-oms, and until an order event
//! or an order query's answer shows each ended, a place, a batch with an item, or an amend on
//! its market is `NotSent(Disconnected)`, counted ([`ExecCounters::unprotected_refusals`]), with
//! no nonce reserved and nothing written ([`ExecOrders::may_place_on`]). Other markets place.
//! An accepted account-wide arm covers existing orders and those opened on other connections
//! afterward, so this quarantine does not apply to that cap (0121). Behind a dead-man timer,
//! whose accepted refresh covers the orders already open on its market, it applies only on the
//! markets the consumer's authority does not name, which no refresh covers (decision 0182 items
//! 10 and 12), or, where one timer covers the whole account, whose orders each refresh keeps
//! resting with no session working them (decision 0196 item 6).
//!
//! **An in-process stream (FBC-6mf, decision 0104).** [`ExecSession::in_process`] builds the
//! same session over an [`InProcessStream`] with a codec of the consumer's: each epoch opens the
//! stream in place of the planned URL, writes go to its peer, and the peer's answers are read
//! at their due instants as frames off a socket are; everything above is unchanged but the
//! silence window and the rotation, which it has not, since its peer may stay quiet for as long
//! as the simulation gives it nothing to answer (decision 0160 item 9).
//!
//! **Several connections (FBC-tnsf, decision 0115).** A venue whose order entry and account
//! events arrive on separate connections (Hibachi's trade and account sockets) plans more than
//! one. The first planned endpoint is the order connection: commands, the cancel-on-disconnect
//! arm and the resync go on it, and only its epochs authenticate. Endpoint `i` of the plan is
//! stamped connection `conn + i` ([`ExecSessionConfig::conn`]), each with epochs, reconnect pacing,
//! timers and HTTP requests of its own (two endpoints on one stream are refused,
//! [`ExecSessionError::SharedStream`]), and the one codec serves them all: each epoch of each
//! endpoint calls `on_open` with its stream and exactly the nonces
//! [`ExecCodec::nonces_for`] asks for, charged together as above; each frame is decoded with the
//! stream it came on; a timer or HTTP request belongs to the epoch of the endpoint whose input
//! asked for it. A frame or reconnect the codec asks for on another endpoint's stream is written
//! on, or ends the epoch of, that endpoint, charged there as its turn comes, once the effects
//! for the endpoint that asked have run; while that endpoint has no open epoch it is refused and
//! counted. An endpoint that drops, asks to reconnect, fails a write, falls silent or rotates
//! (decision 0160) reconnects through its own pacing while every other endpoint's epoch stays
//! open, and the order connection's other endpoints keep being read while it waits to
//! reconnect. Every event is stamped from the one
//! [`IngestClock`], so the endpoints' events share one ingest order. An event of another
//! endpoint's input counts for the order connection's authenticated epoch, if one is, as the
//! answer to its arm, the end of its resync or what it shows of the orders held unprotected, but
//! authenticates nothing; an outage of another endpoint holds no place yet (FBC-rta5 decides
//! that per connection). The session's one thread reads no other endpoint while one write waits
//! on a peer, within the write-stall window. A stop closes every endpoint's epoch, a frame
//! already waiting on one stamped behind its close (once stopped, no other endpoint is read; one
//! that woke as the control dropped from another thread is not stamped); an error, a dropped run
//! or the session's drop ends each as it does the order connection's. A drain reads every
//! endpoint, the order connection first, then ends each as a stop does (below). An in-process
//! stream stands in for exactly one connection.
//!
//! **Drain then stop (FBC-s3p2, decision 0169).** [`ExecControl::drain_then_stop`] asks the
//! session to hand on what each connection has received without waiting, then stop, within the
//! consumer's [`DrainBound`]; the first call's bound counts, and the call returns at once, from
//! the handler, another task or another thread. The session reads the call where it reads the
//! stop, and after each input it hands on and each command it sends (item 2). From that reading
//! on it executes no effect a codec call asks for but a command's the handler was told was sent
//! (no frame, HTTP request, timer, reconnect or routing to another endpoint), hands no request
//! deadline to the codec, sends no arm or resync, judges no silence and takes no rotation, and
//! ends no epoch for an arm failure or a resync deadline; a write waiting meanwhile fires no
//! timer and takes no HTTP result. The drain begins once the input being handed on and the
//! command being sent are done; at once while the order connection waits to reconnect, its
//! attempt abandoned; as it opens, before `on_open`, ending that epoch at once; or before the
//! run connects anything. At its beginning, [`ExecOrders`] refuses every command
//! ([`SubmitRefusal::Ended`](crate::SubmitRefusal::Ended)), reads no place and no order held
//! unprotected, and each command waiting is reported `NotSent(Disconnected)` with nothing
//! reserved or written, but the shard host's kept command, which the host withdraws (item 5).
//! The drain then yields once to the runtime, until the runtime has polled its I/O driver, so that
//! what the kernel has delivered by the drain's beginning is readable, and reads each connection
//! with an open epoch, the order connection first, then each other endpoint in plan order: every
//! WebSocket message a read gives without waiting, up to a read that would wait, the connection's
//! end or a drained input asking to reconnect its stream (nothing reconnects; nor is another
//! endpoint's stream read at all whose reconnect an input taken before the call asked for and the
//! session did not execute, item 2), then every result that has come back of that connection's
//! HTTP requests (item 3), each stamped, journaled under its class in its open epoch and decoded
//! as any turn takes it, its events handed on, and counted ([`ExecCounters::drained`]). Where such
//! a reconnect is the order connection's, its epoch ends in the turn that reads the call, its end
//! told before the drain begins, and the drain reads the other endpoints alone (items 2 and 6).
//! The drain yields so again whenever the runtime's cooperative budget is spent, then tries again
//! a read or poll the spent budget cut short, and once the control has dropped it reads and takes
//! nothing more after a yield (item 7). The bound runs from the drain's beginning on the runtime's
//! clock and is checked before each read and poll; once it has passed nothing more is taken, what
//! is left is never stamped, and the drain is counted cut ([`ExecCounters::drains_cut`]) unless it
//! had already read and polled everything (item 4). Each epoch it read then ends as at a stop, the
//! order connection's first: its `Closed` journaled after every drained input, a close frame where
//! the buckets admit one, the handler told its end once, the requests in flight and timers
//! dropped, and `run` returns `Ok(())` (item 6). Dropping the control during the drain ends it at
//! once as a stop (item 7). The journal gains no record (item 8): decoder replay feeds the drained
//! inputs as the live session took them, and [`ExecReplay`](crate::ExecReplay)'s control takes the
//! call and does nothing with it.
//!
//! **What a drain reads, by where the session runs (FBC-0imh).** In any task that a current-thread
//! runtime's scheduler polls, `block_on`'s, a spawned one, a `LocalSet`'s or a `LocalRuntime`'s,
//! the drain hands on, within its bound, every message and HTTP result the kernel had delivered
//! whole as it began, on each connection it reads to what would wait, whatever else wakes the task
//! meanwhile and though a sibling branch of it spends the task's budget at some polls. The drain
//! of a [`ShardHost`](crate::ShardHost)'s member does so too, at the polls its host gives it: what
//! starves the host starves the drain.
//!
//! It cannot promise that:
//! - where no driver poll can be waited for: on a multi-thread runtime, in the `block_on` of a
//!   runtime's `Handle`, and in a `Runtime::block_on` while another thread drives that runtime. A
//!   session run alone is not refused there. Its yield is one `yield_now`, over at the task's next
//!   poll. A message no driver poll has reported by then is left unread, its socket closed, and
//!   the drain is not counted cut;
//! - under the `Handle::enter` guard of another runtime, which the session's sockets register
//!   with: the wait says nothing of that one's driver;
//! - beside a branch of its own task that spends the whole budget before it at every poll. The
//!   drain reads nothing until its bound passes, and is counted cut.
//!
//! **Why an epoch ended (FBC-dmlw).** The handler is told one cause per epoch's end, right before
//! the end itself ([`ExecHandler::on_epoch_cause`], [`EndCause`]), on the order connection and on
//! every other endpoint. A run that ends in an error tells [`EndCause::Failed`] of every epoch
//! still open, and a run dropped, or a session dropped after one, [`EndCause::RunDropped`].
//! Otherwise the control's drop tells [`EndCause::Stopped`], during a drain too, and a drain
//! [`EndCause::Drained`] of each epoch open as it began, whatever the epoch heard meanwhile: a
//! close frame a drained read brought is not why it ended. An epoch that ended by itself is told
//! the first thing that ended it: the codec's reconnect and the reason it gave, on the order
//! connection one asked before the session read its drain call included (another endpoint's epoch
//! stays open then, for the drain to end); the venue's close frame, whatever the session did
//! before it read the connection's end; the connection lost with no close frame; a write that
//! failed or stalled; the silence window; a rotation; the arm or, behind a dead-man timer, a
//! market's first refresh; the end of a market's dead-man protection; a resync's deadline; or the
//! buckets refusing its first frames for now. The counts stay as they were: a silence judged
//! after a close frame is counted one, and told the venue's close. An attempt that never opened
//! an epoch tells neither an end nor a cause, and nor does a session dropped as its handler
//! panics. No record holds a cause, so decoder replay tells none.
//!
//! One thread drives a session (design §5.1): [`ExecSession::run`] spawns no task.

use std::fmt;
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use fbc_core::{
    AccountKey, AccountLease, CancelOnDisconnect, ConnKey, ConnState, CtxCall, DeadManTimer,
    DecodeError, Effect, Effects, EncodeCtx, EncodeReceipt, Envelope, ExecCodec, ExecEvent,
    ExecSink, HttpFailure, HttpResponse, HttpTag, Inbound, InboundSpans, KernelRxNs, MonoNs,
    Namespace, NonceBlock, NonceRefused, NonceSource, NotSentReason, OrderCaps, PathStamps,
    RawFrame, RpcCall, RpcId, Secrets, SpecTable, SpeedBumpScope, Stamp, StreamId, SubmitHandle,
    Support, TimerTag, TrafficClass, VenueCaps, VenueCommand, VenueConfig, VenueError,
    VenueFactory, VenueMeta, VenueOrderSnapshot, WallNs, dispatch,
};
use fbc_journal::{ControlEvent, NonceSourceId, Record};
use futures_util::stream::FuturesUnordered;
use futures_util::{FutureExt, StreamExt};
use tokio::sync::watch;
use tokio::time::Instant;

mod legs;

use legs::{Leg, LegWake, Legs, Primary};

use crate::auth::{HandshakeHeaders, LoginFailed, LoginFailure, LoginWith, Opening, Planned};
use crate::bounds::{InFlight, ReservedBound};
use crate::connector::Connector;
use crate::dead_man::{self, DeadManAuthority, DeadManRefusal, DeadManSettings};
use crate::drain_bound::DrainBound;
use crate::driver_turn::driver_turn;
use crate::end_cause::{EndCause, read_end};
use crate::epoch::{Admit, EpochError, Epochs, Input};
use crate::exec_gate::{At, DeadManPlan, Hold};
use crate::exec_orders::{
    EndOnDrop, ExecOrders, OnDemandHold, Queued, RpcIds, Rpcs, Shared, Taken,
};
use crate::http_keep::HttpKeep;
use crate::in_process::{InProcessStream, Link};
use crate::journal::Journal;
use crate::last_check::{AskedOn, LastCheck, places};
use crate::liveness::{Alive, Liveness};
use crate::pacing::ReconnectPacing;
use crate::ratelimit::{RateError, RateLimiter, Refused};
use crate::resync_deadline::ResyncDeadline;
use crate::session::SessionError;
use crate::session_core::{
    Answered, Attempt, Charged, Control, Core, CoreConfig, EpochInputs, IngestClock, NotLoggedIn,
    Pending, TickToWire, WsError, asked, close, next_frame, sleep_or_never, with_response,
};
use crate::session_core::{Dial, Wire};
use crate::stall::WriteStall;
use crate::ws::{self, Message};

/// Where the consumer receives an order-entry session's events: called once per event, in
/// ingest order, on the thread that drives the session, before the next frame is read
/// (decision 0053, as 0023 for market data).
pub trait ExecHandler {
    fn on_exec(&mut self, env: Envelope<ExecEvent>);

    /// Connection epoch `key` ended (a drop, a reconnect the codec asked for, a stalled write,
    /// a silence or a rotation (decision 0160), an error, a stop or a drain (decision 0169
    /// item 6)): called once per epoch,
    /// after every event of it the handler is given and before any of the next (as 0039 for
    /// market data). Nothing by default.
    ///
    /// Live, [`ExecHandler::on_epoch_cause`] tells why right before it.
    ///
    /// A consumer whose fbc-oms [`Registry`](fbc_oms::Registry) holds the account's orders
    /// calls [`Registry::order_entry_epoch_ended`](fbc_oms::Registry::order_entry_epoch_ended)
    /// here, at each end, with the last `recv_mono` of the envelopes this handler was given
    /// before it, of any of the session's connections: never earlier than the ended epoch's own
    /// last envelope, and that envelope's on a session of one connection. The end carries no
    /// stamp of its own (0039), and that value is the same in replay. The end clears the
    /// account's view: the registry builds no instrument cancel-all until the consumer reports
    /// the private stream live again
    /// ([`Registry::order_entry_stream_live`](fbc_oms::Registry::order_entry_stream_live)) and
    /// a trustworthy resync requested at least the venue's snapshot lag bound after that report
    /// is applied, since an order of another engine placed while the connection was down is in
    /// no earlier snapshot and on no stream (decision 0165). An instrument cancel-all built
    /// before the end, authorized or not, is refused at submit from then on,
    /// `NotSent(StaleAuthorization)` (decision 0161).
    fn on_epoch_end(&mut self, key: ConnKey) {
        let _ = key;
    }

    /// Why connection epoch `key` is ending (FBC-dmlw): called once per epoch, right before its
    /// [`ExecHandler::on_epoch_end`] with nothing between the two, on each of the session's
    /// connections. One cause is told: the first that ended the epoch, but that a stop or a
    /// drain which ends it is told over what it had heard ([`EndCause::Stopped`],
    /// [`EndCause::Drained`]), and a run's error or a dropped run over both.
    ///
    /// Live only: decoder replay tells none, since no record says why an epoch ended, so a
    /// handler that acts on the cause acts otherwise in replay. A cause's `Debug` and `Display`
    /// hold no secret; a close frame's reason is the venue's free text, shown by its length
    /// alone ([`VenueClose`](crate::VenueClose)). A handler that wraps another hands this on:
    /// one that does not leaves the other told of the end with no cause, never of a wrong one.
    /// Nothing by default.
    fn on_epoch_cause(&mut self, key: ConnKey, cause: &EndCause) {
        let _ = (key, cause);
    }

    /// What became of a command submitted through the session's [`ExecOrders`]: called at most
    /// once per submission, in submission order, before any event answering its request
    /// (decision 0057). `handle.receipt` holds the nonces the encode used when it was sent, or
    /// why it was not. A consumer whose OMS awaits a command's outcome implements it: a command
    /// this says was not sent is reported here only. One carried over HTTP is said to be sent as
    /// its request starts, its connection still to open, so it may come back `NotSent` after
    /// that, as an event: an outcome of its request (decision 0181 item 5).
    ///
    /// Once the session ends (a stop, an error, or its run dropped once polled, decision 0172 item
    /// 2) nothing more is reported: not the commands still waiting, nor the one whose nonces the
    /// source mis-reserved, and a command reported sent as the control dropped, or as the run was
    /// dropped, may never have been written. A drain (decision 0169 item 5) reports each command
    /// waiting as it begins not sent, `NotSent(Disconnected)`, but the shard host's kept one, which
    /// the host hands back; a command already reported sent is written, but one carried over HTTP:
    /// its request has started, and may still be refused by its last check, or dropped while its
    /// connection opens. The consumer treats every
    /// submission not reported, and every one reported sent and not answered, as unresolved until
    /// the venue is read again (0013 rule 1). A command submitted from this call waits for the
    /// session's next turn; one not sent is never resubmitted as it was (0013 rule 1).
    ///
    /// A consumer that runs fbc-oms's retention pass records here each amend's, cancel's or
    /// tombstone's report (`amend_sent`, `cancel_sent`, `tombstone_sent`, or the not-sent
    /// outcome), before the registry's next `retain_ended` (decision 0157 item 3d): the session
    /// drops the command it took over, and with it the handles that pin the orders it names,
    /// only after this call returns. Nothing by default.
    fn on_submitted(&mut self, handle: SubmitHandle) {
        let _ = handle;
    }

    /// The orders of ours this or an earlier epoch's resync showed resting, placed on an earlier
    /// epoch, which the epoch's cancel-on-disconnect arm may not cover (FBC-nvxn, decision
    /// 0080): called once per epoch, right after the handler is handed the event that lets the
    /// epoch place (the arm's acceptance or the resync's end, whichever comes last, or the last
    /// market's first dead-man refresh accepted), when there are any, on a venue that does not
    /// declare that an arm covers the orders already open (`covers_open_orders`), and, behind a
    /// venue's dead-man timer, only those on a market the consumer's authority does not name,
    /// which no refresh covers (decision 0182 items 10 and 12), or, where one timer covers the
    /// whole account, whose orders each refresh keeps resting with no session working them (0196
    /// item 6). Until an order event or an order query's answer shows each ended, the session
    /// takes no place or amend on its market
    /// ([`ExecOrders::may_place_on`]). The consumer cancels them, a Safety cancel per order built
    /// and authorized by fbc-oms ([`ExecOrders::submit`]); one whose registry already holds the
    /// order ended (a snapshot lagging an end heard on an earlier epoch) queries it instead
    /// (`ControlCommand::Query`), and the venue's answer showing it ended releases the market. One
    /// it neither cancels nor queries keeps its market held, and is told again on each later
    /// epoch. It may be told as the session drains, an input the drain hands on letting the epoch
    /// place: the cancels submitted then are refused,
    /// [`SubmitRefusal::Ended`](crate::SubmitRefusal::Ended) (decision 0169 item 5). Nothing by
    /// default.
    fn on_unprotected(&mut self, orders: &[VenueOrderSnapshot]) {
        let _ = orders;
    }

    /// A frame or HTTP answer of epoch `key` that the codec could not decode, as it is read and
    /// before the next input (also counted, `ExecCounters::decode_errors`): it may have held a
    /// fill, a position or an order event the consumer never sees, so a consumer that trades on
    /// what it heard stops here rather than once the session ended (FBC-elg7). Nothing by
    /// default.
    fn on_decode_error(&mut self, key: ConnKey) {
        let _ = key;
    }

    /// The tick-to-wire of a Safety-class write on the session's stream (design §5.3, decisions
    /// 0031, 0100; FBC-qfm): called once its write is done, when the input it is attributed to
    /// is a frame with a kernel receive time. A command is attributed to the input whose events
    /// a handler was being handed when it was submitted, on this session or another sharing its
    /// [`IngestClock`], so a protective cancel the market-data handler submits on a frame is
    /// reported here against that frame's `kernel_rx`; the codec's own Safety frames are
    /// attributed to the input they answer. Nothing is reported where the input has no
    /// `kernel_rx` (off Linux, a timer firing, an HTTP result, a consumer input, a command
    /// submitted outside any handler), for a Normal write or for one that failed or stalled.
    /// The runtime keeps no samples: the consumer aggregates them for its latency gates.
    /// Nothing by default.
    fn on_tick_to_wire(&mut self, sample: TickToWire) {
        let _ = sample;
    }

    /// What became of an on-demand resync the consumer asked through [`ExecOrders::resync`]
    /// (decision 0171 item 3): called once per resync the session asks of the codec, unless the
    /// session stopped or failed first (item 7): as its first read is journaled, before that
    /// read is written or started and so before any input its write lets in
    /// ([`OnDemandResync::Asked`]), or, with none of it written, as the buckets refuse its reads
    /// or once its effects have run with no read of it journaled
    /// ([`OnDemandResync::Unwritten`]). Its answer then comes as
    /// `ResyncBegin`, its rows and `ResyncEnd` under the asked `wall` as watermark, or as
    /// `ResyncFailed`, through [`ExecHandler::on_exec`]. A request whose epoch ends before it
    /// is asked is never reported here: [`ExecHandler::on_epoch_end`] tells the end. A consumer
    /// applying its snapshot through fbc-oms takes `at` as its `requested_at` (decision 0171
    /// item 10). A handler that wraps another hands this on. Nothing by default.
    fn on_resync(&mut self, report: OnDemandResync) {
        let _ = report;
    }

    /// The login before an opening of epoch `key` failed, so the attempt opened nothing (decision
    /// 0195 item 6): told once per failed login, on each of the session's connections, before the
    /// pacing's next attempt, which logs in afresh. `failure` says where it stopped, the status
    /// heard and the class the codec read, never the venue's text. Also counted
    /// ([`ExecCounters::failed_logins`]). One whose requests the rate limits could never admit
    /// with its opening is told, then ends the session ([`ExecSessionError::LoginNeverFits`]).
    /// None is told once the session has stopped or drains, and
    /// none in decoder replay, since nothing of a login is journaled. A handler that wraps another
    /// hands this on. Nothing by default.
    fn on_login_failed(&mut self, key: ConnKey, failure: &LoginFailure) {
        let _ = (key, failure);
    }
}

/// What became of an on-demand resync the session asked of the codec (decision 0171 item 3),
/// as [`ExecHandler::on_resync`] is told it.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum OnDemandResync {
    /// Its reads were admitted and the first of them journaled, told before it is written or
    /// started. `at` and `wall` are its context's `mono` and `wall`: the snapshot's request time
    /// and its watermark.
    Asked { at: MonoNs, wall: WallNs },
    /// Nothing of it was written, and it ended: the buckets refused its reads as Normal
    /// traffic, or no read of it was journaled once its effects had run (the codec asked none,
    /// or a reconnect of the order connection's stream came first).
    Unwritten,
}

impl<F: FnMut(Envelope<ExecEvent>)> ExecHandler for F {
    fn on_exec(&mut self, env: Envelope<ExecEvent>) {
        self(env)
    }
}

/// The consumer's explicit authority to arm an account-wide cancel-on-disconnect (0121).
/// The consumer must obtain authorization from the account owner for the possibility of
/// cancelling orders placed by other clients. A local lease alone does not establish that.
#[derive(Copy, Clone, Debug, Eq, PartialEq)]
pub struct AccountWideCodAuthority {
    account: AccountKey,
}

impl AccountWideCodAuthority {
    /// Records the consumer's account-owner authorization for the named account.
    pub fn new(account: AccountKey) -> Self {
        Self { account }
    }
}

/// What an order-entry session needs, all from the consumer.
pub struct ExecSessionConfig {
    pub venue: &'static dyn VenueFactory,
    pub cfg: VenueConfig,
    /// The account's credentials, handed to the venue's `exec_codec` once.
    pub creds: Secrets,
    /// The account they reach: [`ExecOrders::submit`] takes only its authorizations.
    pub acct: AccountKey,
    /// Required when the venue declares account-wide cancel-on-disconnect. `None` by default
    /// for other venues; this is never inferred from credentials or a local lease (0121).
    pub account_wide_cod_authority: Option<AccountWideCodAuthority>,
    /// Required when the venue's protection is a dead-man timer
    /// ([`CancelOnDisconnect::DeadMan`]): the timer's length, the refresh interval and the
    /// margin, with no default (decision 0182 item 3). Refused for any other venue.
    pub dead_man: Option<DeadManSettings>,
    /// Required with `dead_man`: the consumer's explicit authority for this account and the
    /// markets whose timers the session sets, each one `specs` holds (decision 0182 item 12), or,
    /// where the venue's one timer covers the whole account, for the account and the markets the
    /// session trades (decision 0196 items 5 and 6); never inferred from a lease. Refused for any
    /// other venue.
    pub dead_man_authority: Option<DeadManAuthority>,
    /// Required where the venue's one dead-man timer covers the whole account, and refused
    /// elsewhere: the lease on the account the authority names, which the session holds until it
    /// is dropped (decision 0196 item 4). It keeps out another session only on this machine, under
    /// the same name in the same lease directory, so every process trading the account must use
    /// one directory: see [`DeadManAuthority::for_account`].
    pub dead_man_lease: Option<AccountLease>,
    /// Where the session's request ids are given from: the account's one [`RpcIds`], a clone
    /// handed to every session built for it, so ids never repeat for the account (0057).
    pub rpc_ids: RpcIds,
    /// The engine namespace the account's client ids are minted under, which the decode scope
    /// reads ours by.
    pub ns: Namespace,
    pub specs: SpecTable,
    pub connector: Connector,
    pub pacing: ReconnectPacing,
    pub clock: IngestClock,
    /// Where the nonces each epoch's `on_open` asks for are reserved.
    pub nonces: Box<dyn NonceSource>,
    /// The number the journal names `nonces` by: one per scope the venue's
    /// [`NonceScope`](fbc_core::NonceScope) names (an account, a signing key), the same for every
    /// session that shares that source's sequence, so a restart reads every value it spent
    /// (Codex P2 r4214053442 on PR #115).
    pub nonce_source: NonceSourceId,
    /// The connection number stamped on the inputs of the session's first planned endpoint, the
    /// one that carries its orders; endpoint `i` of the plan is stamped `conn + i` (FBC-tnsf,
    /// decision 0115). Every one is unique on its shard.
    pub conn: u16,
    /// The buckets of the venue's declared limits, shared with every session that counts
    /// against the same ones; built for exactly the venue's limits.
    pub limiter: RateLimiter,
    /// The longest one write may wait on a peer that stopped reading (0036).
    pub write_stall: WriteStall,
    /// The longest an epoch's resync may run (FBC-nwpr): an epoch whose `ResyncEnd` has not
    /// reached the handler this long after the session asked the codec's resync ends as a drop,
    /// counted ([`ExecCounters::resync_timeouts`]), and reconnects through `pacing`.
    pub resync_deadline: ResyncDeadline,
    /// The consumer's silence window and rotation margin (FBC-ai32, decision 0160). A connection
    /// that hears nothing, pings included, within the window ends its epoch as a drop, counted
    /// ([`ExecCounters::silences`]). One whose venue declares an order-entry lifetime
    /// (`ExecCaps::max_conn_lifetime`) rotates the margin before it, counted
    /// ([`ExecCounters::rotations`]). No default (0009); a socket session refuses a margin not
    /// below the declared lifetime; an in-process session has neither.
    pub liveness: Liveness,
    /// The most response-body bytes an HTTP request the codec asks for may read; a longer
    /// body is [`HttpFailure::Lost`](fbc_core::HttpFailure::Lost) (0027).
    pub http_max_body: usize,
    /// How many idle HTTP connections are kept for the codec's next requests, and for how long:
    /// each planned connection keeps its own (decision 0191). No default (0009).
    pub http_keep: HttpKeep,
    /// The bound on the commands waiting for the connection (design §5.4, decision 0105): a
    /// place, an amend or a control command submitted while the Normal bound's worth wait is
    /// refused at once, `SubmitRefusal::Backpressure` (not sent, `NotSent(Backpressure)`), as is
    /// a cancel or a reducing order submitted while the reserve is full too, nothing of it kept
    /// or written and the refusal journaled as its write result.
    pub outbound: ReservedBound,
    /// The table of requests in flight the session counts against (decision 0105): one shared
    /// by every session of the venue, or the session's own. A submission its class finds no
    /// room for is `NotSent(RateBudget)`, nothing written.
    pub in_flight: InFlight,
}

/// Why an order-entry session could not start, or stopped.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExecSessionError {
    /// What a market-data session could fail with too: the configuration, the URL, the epochs
    /// or the rate limits.
    Session(SessionError),
    /// The venue refused to plan its order entry or build its codec.
    Venue(VenueError),
    /// The venue takes no orders: it declares no `exec` block, or builds no order-entry codec.
    NoOrderEntry,
    /// The venue planned this many order-entry connections: none, which leaves no connection to
    /// carry orders, or more than one for a session over an in-process stream, which stands in
    /// for exactly one (decisions 0053, 0104, 0115).
    Endpoints(usize),
    /// The venue planned two order-entry connections on this stream, so a frame or reconnect
    /// naming it could not be routed to one (decision 0115).
    SharedStream(StreamId),
    /// The consumer's nonce source reserved another number of nonces than were asked for, for
    /// `on_open`, `on_timer` or an encode.
    Nonces { asked: u16, reserved: usize },
    /// The consumer's nonce source refused a reservation for `on_open`, `on_timer`, the
    /// resync or an encode, reserving none (FBC-3bq4): a wall-clock source whose clock fell
    /// too far behind its last nonce (decision 0114), or whose next nonce would pass the lease it
    /// has persisted (FBC-ak22, decision 0133). Nothing of the call was made or written.
    NonceRefused(NonceRefused),
    /// The frames the codec's `on_open` asks for weigh more together than the venue's buckets
    /// ever admit, so no epoch could open.
    OpenNeverFits,
    /// An attempt's connection and the requests of its login, up to the round refused, weigh more
    /// together than the venue's buckets ever admit, so no attempt that logs in could open one
    /// (decision 0195 item 7). The login that showed it is counted and told first
    /// ([`ExecHandler::on_login_failed`]).
    LoginNeverFits,
    /// The venue declares no supported cancel-on-disconnect protection (0058, 0121).
    CancelOnDisconnect(CancelOnDisconnect),
    /// The venue's configured account binding differs from the account this session would use.
    /// Nothing was planned or opened.
    AccountBinding,
    /// An account-wide arm would cancel orders placed by other clients, but the consumer did
    /// not explicitly authorize this account (0121). Nothing was planned or opened.
    AccountWideCodAuthority,
    /// The frames the codec's resync asks for weigh more together than the venue's buckets ever
    /// admit, so no epoch could take places.
    ResyncNeverFits,
    /// The frames the codec's cancel-on-disconnect arm asks for weigh more than the venue's
    /// buckets ever admit, so no epoch could take places (PR #90 Reviewer B B3).
    ArmNeverFits,
    /// The consumer's dead-man settings or authority were refused (decision 0182 items 3 and
    /// 12). Nothing was planned or opened.
    DeadMan(DeadManRefusal),
    /// A dead-man refresh's own request deadline may be longer than the refresh interval, so
    /// the next one could fall due with this one still unanswered (decision 0182 item 7).
    RefreshOutlastsInterval,
    /// The frames a dead-man refresh asks for weigh more than the venue's buckets ever admit,
    /// so no epoch could take places.
    RefreshNeverFits,
    /// The venue named a credential header, fixed or a login's (decision 0195), on the planned
    /// endpoint of `stream` that no opening handshake can carry: not a header name, one the
    /// handshake sets itself (`Host`, `Connection`, `Upgrade`, a `Sec-WebSocket-` header, or one
    /// that frames a body), or one it names twice on that endpoint (decision 0116). A venue
    /// defect: nothing is opened.
    HandshakeHeader {
        stream: StreamId,
        name: &'static str,
    },
    /// The planned endpoint of `stream` names a credential header, a login's included, but its URL
    /// is plain `ws://` to a host other than this machine's loopback (`127.0.0.0/8`, `::1`,
    /// `localhost`), or plain `ws://` through a SOCKS5 proxy, so a credential would cross the
    /// network in cleartext (decisions 0116, 0195 item 4). Nothing is opened; the URL is not shown.
    CleartextHandshake { stream: StreamId },
    /// The session has run: it runs once, and a new one is built to run again.
    Ended,
}

impl fmt::Display for ExecSessionError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ExecSessionError::Session(e) => write!(f, "{e}"),
            ExecSessionError::Venue(e) => write!(f, "{e}"),
            ExecSessionError::NoOrderEntry => f.write_str("the venue takes no orders"),
            ExecSessionError::Endpoints(n) => write!(
                f,
                "the venue planned {n} order-entry connections; a session drives at least one, \
                 and exactly one over an in-process stream"
            ),
            ExecSessionError::SharedStream(stream) => write!(
                f,
                "the venue planned two order-entry connections on stream {}",
                stream.0
            ),
            ExecSessionError::Nonces { asked, reserved } => write!(
                f,
                "the nonce source reserved {reserved} nonces when {asked} were asked for"
            ),
            ExecSessionError::NonceRefused(why) => {
                write!(f, "the nonce source refused a reservation: {why}")
            }
            ExecSessionError::HandshakeHeader { stream, name } => write!(
                f,
                "the venue named header {name} for the opening handshake on stream {}, which \
                 the handshake cannot carry",
                stream.0
            ),
            ExecSessionError::CleartextHandshake { stream } => write!(
                f,
                "the planned endpoint on stream {} carries a credential over plain ws:// off this \
                 machine; give a wss:// URL",
                stream.0
            ),
            ExecSessionError::Ended => f.write_str("the session has run; it runs once"),
            ExecSessionError::OpenNeverFits => f.write_str(
                "the frames on_open asks for weigh more together than the buckets ever admit",
            ),
            ExecSessionError::LoginNeverFits => f.write_str(
                "an opening and the login before it weigh more together than the buckets ever \
                 admit",
            ),
            ExecSessionError::CancelOnDisconnect(cod) => {
                let declared = match cod {
                    CancelOnDisconnect::None => "None",
                    CancelOnDisconnect::PerConnection { .. } => "PerConnection",
                    CancelOnDisconnect::AccountWide { .. } => "AccountWide",
                    CancelOnDisconnect::DeadMan { .. } => "DeadMan",
                };
                write!(
                    f,
                    "the venue declares cancel-on-disconnect {declared}; a session places orders \
                     only behind supported protection"
                )
            }
            ExecSessionError::AccountWideCodAuthority => f.write_str(
                "account-wide cancel-on-disconnect requires explicit authority for this account",
            ),
            ExecSessionError::AccountBinding => {
                f.write_str("venue account binding does not match this session account")
            }
            ExecSessionError::ResyncNeverFits => f.write_str(
                "the frames the resync asks for weigh more together than the buckets ever admit",
            ),
            ExecSessionError::ArmNeverFits => f.write_str(
                "the frames the cancel-on-disconnect arm asks for weigh more than the buckets ever \
                 admit",
            ),
            ExecSessionError::DeadMan(why) => write!(f, "{why}"),
            ExecSessionError::RefreshOutlastsInterval => f.write_str(
                "a dead-man refresh's request deadline may be longer than the refresh interval",
            ),
            ExecSessionError::RefreshNeverFits => f.write_str(
                "the frames a dead-man refresh asks for weigh more than the buckets ever admit",
            ),
        }
    }
}

impl std::error::Error for ExecSessionError {}

impl From<SessionError> for ExecSessionError {
    fn from(e: SessionError) -> Self {
        ExecSessionError::Session(e)
    }
}

impl From<EpochError> for ExecSessionError {
    fn from(e: EpochError) -> Self {
        ExecSessionError::Session(e.into())
    }
}

impl From<RateError> for ExecSessionError {
    fn from(e: RateError) -> Self {
        ExecSessionError::Session(e.into())
    }
}

/// Stops a running session when dropped, even while a write waits on a peer that stopped
/// reading, or inside the session's own handler; asks it to drain then stop through
/// [`ExecControl::drain_then_stop`] (decision 0169). A decoder replay gives one too
/// ([`ExecReplay::new`](crate::ExecReplay::new)): a replayed handler drops it where it dropped
/// its session's, and is then handed nothing more, as live (FBC-tgt); its drain does nothing.
#[derive(Debug)]
pub struct ExecControl {
    /// Never sent on: its drop is the stop signal.
    _stop: watch::Sender<()>,
    /// The drain asked, with the first call's bound: a channel of its own, since a write under
    /// way and the session's waits read any change on the stop's as the stop (decision 0169).
    drain: watch::Sender<Option<DrainBound>>,
}

impl ExecControl {
    /// A control, what its drop is read through, and what its drain is read through.
    pub(crate) fn pair() -> (
        ExecControl,
        watch::Receiver<()>,
        watch::Receiver<Option<DrainBound>>,
    ) {
        let (stop, dropped) = watch::channel(());
        let (drain, asked) = watch::channel(None);
        let control = ExecControl { _stop: stop, drain };
        (control, dropped, asked)
    }

    /// Asks the session to hand on what each connection has received, then stop (FBC-s3p2,
    /// decision 0169): from where the session reads the call it executes nothing a codec asks
    /// for but the effects of a command it has reported sent; once the input it is handing on
    /// has been handed on and the command it is writing written, it reports each command
    /// waiting not sent, `NotSent(Disconnected)`, and takes no more
    /// ([`SubmitRefusal::Ended`](crate::SubmitRefusal::Ended)); it reads each connection with an
    /// open epoch, the order connection first, then each other endpoint in plan order, to a read
    /// that would wait, its end or a drained input asking to reconnect its stream (a stream an
    /// input taken before the call asked to reconnect is not read, the order connection's epoch
    /// then ending before the drain begins), and takes
    /// each HTTP result that has come back, handing each on as any turn does, within `bound`
    /// from the drain's beginning; then it ends every epoch as at a stop, and
    /// [`ExecSession::run`] returns `Ok(())`. The module docs say more, and where the session has
    /// to run for the drain to read all the kernel had delivered as it began: in a task that a
    /// current-thread runtime's scheduler polls. They list the places where it may leave some.
    ///
    /// It returns at once, and may be called from the handler, from another task or from
    /// another thread. The first call's bound counts; a later call changes nothing. Dropping the
    /// control stops the session at once, a drain under way included.
    pub fn drain_then_stop(&self, bound: DrainBound) {
        self.drain.send_if_modified(|asked| {
            let first = asked.is_none();
            if first {
                *asked = Some(bound);
            }
            first
        });
    }
}

/// What an order-entry session counted, besides the stale inputs [`ExecSession::stale`]
/// reports.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug, Default)]
pub struct ExecCounters {
    /// Connection attempts started.
    pub attempts: u64,
    /// Attempts that did not open, by their deadline or at all.
    pub failed_attempts: u64,
    /// Those of them whose login failed (decision 0195 item 6), each told to
    /// [`ExecHandler::on_login_failed`].
    pub failed_logins: u64,
    /// Frames and HTTP results the codec could not decode.
    pub decode_errors: u64,
    /// Effects refused as codec defects: a frame or reconnect for another stream.
    pub refused_effects: u64,
    /// Epochs ended because a write did not complete within the write-stall window.
    pub write_stalls: u64,
    /// Epochs ended because their cancel-on-disconnect arm or, behind a dead-man timer, which
    /// takes no arm, a timer's first refresh on them failed (decisions 0058, 0182 item 4): the
    /// codec refused it, the buckets did not admit it, the venue rejected it, or it was
    /// unanswered at its deadline.
    pub arm_failures: u64,
    /// Epochs ended because their own resync's `ResyncEnd` had not reached the handler by the
    /// consumer's resync deadline ([`ExecSessionConfig::resync_deadline`], FBC-nwpr).
    pub resync_timeouts: u64,
    /// On-demand resyncs the session asked of the codec (decision 0171 item 3), those whose
    /// reads went unwritten and those a stop overtook included.
    pub on_demand_resyncs: u64,
    /// On-demand resyncs with nothing of them written (decision 0171 item 3): those whose reads the
    /// buckets refused, whether or not the session read a stop after it charged them, and, unless
    /// the session read a stop or failed once their effects had run, those admitted whose effects
    /// offered no read of them to the journal (the codec asked none, or a reconnect of the order
    /// connection's stream came first; a read is offered with no journal set, or when a full sink
    /// drops it, too). One whose ask found the session stopped at the check straight after the
    /// codec's call, so that nothing of it was charged, is not counted.
    pub on_demand_unwritten: u64,
    /// Epochs ended because an on-demand resync's `ResyncEnd` or `ResyncFailed` had not reached
    /// the handler by the consumer's resync deadline (decision 0171 item 6).
    pub on_demand_timeouts: u64,
    /// Epochs ended because their connection heard nothing within the consumer's silence window
    /// ([`ExecSessionConfig::liveness`], decision 0160), on every planned endpoint together.
    pub silences: u64,
    /// Epochs ended to rotate their connection the consumer's margin before the venue's
    /// order-entry lifetime (decision 0160), on every planned endpoint together.
    pub rotations: u64,
    /// Places, batches of places and amends refused because their epoch was not yet armed and
    /// resynced.
    pub unready_refusals: u64,
    /// Places, batches of places and amends refused on an armed and resynced epoch because an
    /// order of ours on their market rests unprotected from an earlier epoch (FBC-nvxn).
    pub unprotected_refusals: u64,
    /// Places, batches of places and amends refused because a market they name was within the
    /// margin of the end of the protection its dead-man timer, or the account's, was given on the
    /// epoch, or because any timer's protection on it had ended (decision 0182 items 5 and 9), as
    /// their turn came, with no nonce reserved, or once they were encoded, with their nonces
    /// reserved.
    pub margin_refusals: u64,
    /// Epochs ended because the protection a dead-man timer was given on them ended (decision
    /// 0182 item 9).
    pub dead_man_lapses: u64,
    /// Inbound frames and HTTP responses whose codec named credential spans that do not fit
    /// them (a codec defect): journaled with the whole body and every header hashed.
    pub refused_redactions: u64,
    /// Submissions refused `NotSent(Backpressure)` because the commands waiting for the
    /// connection filled the bound their class may use ([`ExecSessionConfig::outbound`]).
    pub backpressure_refusals: u64,
    /// Submissions refused `NotSent(RateBudget)` because the requests in flight filled the
    /// bound their class may use ([`ExecSessionConfig::in_flight`]).
    pub in_flight_refusals: u64,
    /// Messages a drain read and HTTP results it took, on every planned endpoint together
    /// (decision 0169 item 3).
    pub drained: u64,
    /// Drains whose bound passed before they had read and polled each connection they read to
    /// what would wait (decision 0169 item 4).
    pub drains_cut: u64,
    /// Commands reported sent, and dead-man refreshes sent, as an HTTP request that its last
    /// check then kept from being written: its authorization had gone stale or, for a place, a
    /// batch, an amend or a refresh, its epoch had ended or its stream was no longer reported
    /// authenticated, its deadline had passed or the session held it, as it was to be
    /// written (decision 0181 item 2). Those whose epoch ended first are counted too, though their
    /// outcome is `Unknown` (item 5).
    pub last_check_refusals: u64,
}

/// One account's order-entry connection, driven by [`ExecSession::run`].
pub struct ExecSession<H: ExecHandler> {
    /// The epochs, effects, writes and pacing (FBC-e73).
    core: Core,
    /// The one codec of the session's life.
    codec: Box<dyn ExecCodec>,
    stream: StreamId,
    url: String,
    /// Where the order connection's credential headers come from (decisions 0116, 0195).
    opening: Opening,
    /// The in-process stream the session opens in place of `url` (decision 0104).
    in_process: Option<InProcessStream>,
    caps: VenueCaps,
    ns: Namespace,
    specs: SpecTable,
    nonces: Box<dyn NonceSource>,
    /// Where the nonces reserved and the contexts given are journaled (FBC-2pr).
    rec: Recorder,
    decode_errors: u64,
    /// Epochs ended by a failed arm.
    arm_failures: u64,
    /// The consumer's resync deadline (FBC-nwpr).
    resync_deadline: Duration,
    /// The consumer's silence window, on each epoch of the order connection (decision 0160).
    silence: Duration,
    /// How long after its open each epoch of the order connection rotates: `None` where the
    /// venue declares no order-entry lifetime, and on an in-process stream (decision 0160).
    rotate_after: Option<Duration>,
    /// When the order connection's latest epoch rotates, if it does: what the last check of a
    /// request it asks over HTTP reads (decision 0181 item 2).
    rotate_at: Option<Instant>,
    /// The epoch whose resync was asked for last, and when its deadline falls due: `None` when
    /// none was asked for on the open epoch, or its deadline is past the end of the clock.
    resync_by: Option<(u32, Instant)>,
    /// Epochs ended because their resync had not ended by its deadline.
    resync_timeouts: u64,
    /// On-demand resyncs asked, unwritten and timed out (decision 0171).
    on_demand: OnDemandCounts,
    /// The context's `mono` and `wall` of the on-demand resync whose effects are being executed,
    /// until its first read is journaled and the handler told it asked ([`Feed`]'s
    /// `journaled_read`): set only while that resync's own effects run (decision 0171 item 3).
    asking: Option<(MonoNs, WallNs)>,
    /// Places and amends refused on an epoch not yet armed and resynced.
    unready_refusals: u64,
    /// Places and amends refused on a market an order rests unprotected on.
    unprotected_refusals: u64,
    /// Places and amends refused within a dead-man margin (decision 0182 item 5).
    margin_refusals: u64,
    /// Epochs ended because a dead-man timer's protection on them ended (decision 0182 item 9).
    dead_man_lapses: u64,
    /// The plan the session refreshes the venue's dead-man timers by, where its protection is
    /// one (decision 0182).
    dead_man: Option<DeadManPlan>,
    /// Submissions refused for want of room in the table of requests in flight.
    in_flight_refusals: u64,
    /// What [`ExecOrders`] and the session share: the commands waiting, the authenticated
    /// epoch.
    orders: Rc<Shared>,
    /// The deadlines of the requests written (FBC-0ga).
    rpcs: Rpcs,
    /// The shard clock, for what is stamped while the core waits to connect.
    clock: IngestClock,
    /// The control's drop, as the codec's inputs see it while the core runs.
    stop: watch::Receiver<()>,
    /// The consumer's call to drain then stop, as the session reads it (decision 0169).
    drain: watch::Receiver<Option<DrainBound>>,
    /// The drain, once it has begun: its bound and what it took (decision 0169 items 3 and 4).
    drain_run: Option<DrainRun>,
    /// Why a timer firing the core took during a write ended the session: its nonce
    /// reservation, which the core cannot return.
    fault: Option<ExecSessionError>,
    /// The epoch a run is connected in, until it ends: still set when a run starts, it was
    /// left by a run cancelled mid-epoch.
    in_epoch: Option<ConnKey>,
    /// The epoch journaled closed as the control dropped, ahead of the inputs that came with
    /// the stop: neither the run's end nor a drop journals it closed again, even if stamping
    /// those inputs fails or panics (Codex P2 r4214243083 on PR #115).
    closed_early: Option<ConnKey>,
    /// Whether [`ExecSession::run`] was called.
    ran: bool,
    /// Which way an epoch's next turn polls first, of [`WAKES`] (one more with legs).
    turn: u8,
    /// The connection number of the order connection, whose events alone authenticate its
    /// epochs (decisions 0058, 0115).
    conn: u16,
    /// The endpoints planned after the first (FBC-tnsf, decision 0115).
    legs: Legs,
    handler: H,
    /// The lease on the account whose one dead-man timer the session refreshes (decision 0196
    /// item 4), held until the session is dropped. Declared last, so it is given up only after
    /// the handler was told the epoch's end and was itself dropped.
    _dead_man_lease: Option<AccountLease>,
}

/// A session dropped while a dropped run left its epoch connected tells the handler it ended
/// (Codex r4189174470), unless it is dropped as a panic unwinds: its buckets are forgotten and
/// the epoch is journaled closed if the journal is not borrowed then (Codex P2 r4213946637 on
/// PR #115), but the handler, which may have panicked itself, is not called, since a second
/// panic would abort the process (Reviewer B, B2).
impl<H: ExecHandler> Drop for ExecSession<H> {
    fn drop(&mut self) {
        self.orders.end();
        if std::thread::panicking() {
            if let Some(key) = self.in_epoch.take() {
                self.core.rates.closed(key);
                if !self.was_closed_early(key) {
                    self.core.closed_unwinding(key);
                }
            }
            self.legs.left(None);
        } else {
            self.end_left_epoch();
        }
    }
}

/// Where a session's order entry goes: the venue's planned WebSocket, or an in-process stream
/// with a codec of the consumer's (decision 0104).
enum Entry {
    Socket,
    InProcess(Box<dyn ExecCodec>, InProcessStream),
}

/// How each connection attempt opens the session's connection: its in-process stream when it
/// has one, which opens at once, or the WebSocket at its URL.
struct ExecDial<'a> {
    url: &'a str,
    /// Where the credential headers the upgrade carries come from (decisions 0116, 0195).
    opening: &'a Opening,
    in_process: Option<&'a InProcessStream>,
    clock: &'a IngestClock,
}

impl Dial for ExecDial<'_> {
    type Wire = Link;

    async fn dial(
        &mut self,
        connector: &Connector,
        attempt: Attempt,
    ) -> Result<Link, Option<LoginFailed>> {
        match self.in_process {
            Some(stream) => Ok(Link::open(stream, self.clock)),
            None => {
                // Boxed: a login and a TLS opening are large, and held in the run's future they
                // would grow every session's, one that logs in nowhere included.
                let open = Box::pin(self.opening.open(connector, self.url, attempt));
                open.await.map(Link::Socket)
            }
        }
    }
}

/// How a connected epoch ended.
enum End {
    Stop,
    Dropped,
    /// Ended to rotate before the venue's order-entry lifetime (decision 0160).
    Rotated,
}

/// What woke a connected epoch.
/// How many ways an epoch's turn can wake: [`Wake`]'s variants.
const WAKES: u8 = 6;

enum Wake {
    Frame(Option<Result<Message, tokio_tungstenite::tungstenite::Error>>),
    Timer,
    Http(Answered),
    /// A command was submitted.
    Orders,
    /// A request's deadline fell due.
    Rpc,
    Stop,
    /// One of the other endpoints woke (FBC-tnsf).
    Leg(usize, LegWake),
}

/// The codec's inputs as the core hands them on ([`Feed`]), built from the session's fields
/// other than its core, so the core can run beside them.
macro_rules! feed {
    ($s:ident) => {
        Feed {
            codec: &mut *$s.codec,
            handler: &mut $s.handler,
            nonces: &mut *$s.nonces,
            rec: &$s.rec,
            clock: &$s.clock,
            caps: &$s.caps,
            ns: $s.ns,
            specs: &$s.specs,
            stop: &$s.stop,
            drain: &$s.drain,
            decode_errors: &mut $s.decode_errors,
            fault: &mut $s.fault,
            rpcs: &mut $s.rpcs,
            orders: &$s.orders,
            asking: &mut $s.asking,
            own: $s.stream,
            conn: $s.conn,
        }
    };
}

impl<H: ExecHandler> ExecSession<H> {
    /// A session for the account `config.creds` reach, handing events to `handler`, and its
    /// control. Refused when the venue takes no orders, plans other than one order-entry
    /// connection, or that connection's URL cannot be opened, and when the consumer's rotation
    /// margin is not below the venue's order-entry lifetime (decision 0160).
    pub fn new(
        config: ExecSessionConfig,
        handler: H,
    ) -> Result<(ExecSession<H>, ExecControl), ExecSessionError> {
        ExecSession::build(config, Entry::Socket, handler)
    }

    /// A session over the in-process stream `stream` in place of the venue's planned
    /// order-entry connection (FBC-6mf, decision 0104), with `codec` as its one codec in place
    /// of the venue's: a simulated venue's, for one that stands in for it. Everything else is
    /// as [`ExecSession::new`] builds it, from the venue's caps and plan: the planned endpoint
    /// names the stream the session's frames go on, which `codec` must write on, but its URL is
    /// never opened, and `config.creds` are dropped unread. An HTTP request the codec asks for
    /// still goes through `config.connector`. Refused when the venue takes no orders or plans
    /// other than one order-entry connection.
    pub fn in_process(
        config: ExecSessionConfig,
        codec: Box<dyn ExecCodec>,
        stream: InProcessStream,
        handler: H,
    ) -> Result<(ExecSession<H>, ExecControl), ExecSessionError> {
        ExecSession::build(config, Entry::InProcess(codec, stream), handler)
    }

    fn build(
        config: ExecSessionConfig,
        entry: Entry,
        handler: H,
    ) -> Result<(ExecSession<H>, ExecControl), ExecSessionError> {
        let Parts {
            core,
            codec,
            stream,
            url,
            opening,
            in_process,
            caps,
            ns,
            specs,
            nonces,
            rec,
            orders,
            rpcs,
            clock,
            stop,
            drain,
            conn,
            legs,
            resync_deadline,
            silence,
            rotate_after,
            dead_man,
            dead_man_lease,
            control,
        } = parts(config, entry)?;
        let session = ExecSession {
            core,
            codec,
            stream,
            url,
            opening,
            in_process,
            caps,
            ns,
            specs,
            nonces,
            rec,
            decode_errors: 0,
            arm_failures: 0,
            resync_deadline,
            silence,
            rotate_after,
            rotate_at: None,
            resync_by: None,
            resync_timeouts: 0,
            on_demand: OnDemandCounts::default(),
            asking: None,
            unready_refusals: 0,
            unprotected_refusals: 0,
            margin_refusals: 0,
            dead_man_lapses: 0,
            dead_man,
            in_flight_refusals: 0,
            orders,
            rpcs,
            clock,
            stop,
            drain,
            drain_run: None,
            fault: None,
            in_epoch: None,
            closed_early: None,
            ran: false,
            turn: 0,
            conn,
            legs,
            handler,
            _dead_man_lease: dead_man_lease,
        };
        session.orders.set_conn(session.core.current());
        Ok((session, control))
    }

    /// The current connection epoch of the order connection, the first planned endpoint.
    pub fn current(&self) -> ConnKey {
        self.core.current()
    }

    /// The epoch the planned endpoint of stream `stream` is in, or waits to open; `None` for a
    /// stream the venue planned no order-entry connection on (FBC-tnsf).
    pub fn current_on(&self, stream: StreamId) -> Option<ConnKey> {
        if stream == self.stream {
            Some(self.core.current())
        } else {
            self.legs.current_on(stream)
        }
    }

    /// Records everything the session sends and receives into `journal` from now on, with the
    /// nonces it reserves and the contexts it gives its codec (0006); the module docs say what
    /// is recorded, and under which class. An epoch a dropped run left connected is ended first,
    /// the handler told, so its `Closed` goes to the journal that holds its `Opened` (Codex P2
    /// r4213946641 on PR #115); that run's orders ended when it was dropped (decision 0172 item 2).
    pub fn set_journal(&mut self, journal: Journal) {
        self.end_left_epoch();
        self.rec.journal = Some(journal.clone());
        // The nonce the source resumed after, or last reserved, first, under Safety: a journal
        // then names it for a restart though this process reserves none (RB187-1 on PR #187).
        if let Some(value) = self.nonces.high_water() {
            let block = NonceBlock::new(vec![value]);
            self.rec.nonces(self.clock.now().1, &block);
        }
        // A submission refused for want of room is journaled where it is refused (0105).
        self.orders.set_journal(journal.clone());
        self.legs.set_journal(&journal);
        self.core.journal = Some(journal);
    }

    /// What commands reach the session through: authorizations for its account, and control
    /// commands (decision 0057). It takes none once the session has ended
    /// ([`ExecOrders::ended`]): its run returned or was dropped once polled, the session dropped,
    /// or its drain began.
    pub fn orders(&self) -> ExecOrders {
        ExecOrders {
            shared: Rc::clone(&self.orders),
        }
    }

    /// Inputs of an ended epoch dropped, by kind, on every planned endpoint.
    pub fn stale(&self, input: Input) -> u64 {
        let legs = self.legs.iter().map(|leg| leg.core.epochs.stale(input));
        self.core.epochs.stale(input) + legs.sum::<u64>()
    }

    /// What the session counted, on every planned endpoint together.
    pub fn counters(&self) -> ExecCounters {
        let mut core = self.core.counters;
        let mut refused_redactions = self.core.refused_redactions();
        for leg in self.legs.iter() {
            let c = &leg.core.counters;
            core.attempts += c.attempts;
            core.failed_attempts += c.failed_attempts;
            core.failed_logins += c.failed_logins;
            core.refused_effects += c.refused_effects;
            core.write_stalls += c.write_stalls;
            core.silences += c.silences;
            core.rotations += c.rotations;
            refused_redactions += leg.core.refused_redactions();
        }
        ExecCounters {
            attempts: core.attempts,
            failed_attempts: core.failed_attempts,
            failed_logins: core.failed_logins,
            decode_errors: self.decode_errors,
            refused_effects: core.refused_effects,
            write_stalls: core.write_stalls,
            arm_failures: self.arm_failures,
            resync_timeouts: self.resync_timeouts,
            on_demand_resyncs: self.on_demand.asked,
            on_demand_unwritten: self.on_demand.unwritten,
            on_demand_timeouts: self.on_demand.timeouts,
            silences: core.silences,
            rotations: core.rotations,
            unready_refusals: self.unready_refusals,
            unprotected_refusals: self.unprotected_refusals,
            margin_refusals: self.margin_refusals,
            dead_man_lapses: self.dead_man_lapses,
            refused_redactions,
            backpressure_refusals: self.orders.backpressured(),
            in_flight_refusals: self.in_flight_refusals,
            drained: self.drain_run.as_ref().map_or(0, |run| run.taken),
            drains_cut: u64::from(self.drain_run.as_ref().is_some_and(|run| run.cut)),
            last_check_refusals: self.orders.last_check_refusals(),
        }
    }

    /// Connects, reconnects as paced, and delivers events until the [`ExecControl`] is
    /// dropped, or until a drain the consumer asked through it has ended every epoch
    /// ([`ExecControl::drain_then_stop`], decision 0169), returning `Ok(())` either way.
    ///
    /// A session runs once (decision 0053): a run that ended, in an error or not, or whose
    /// future was dropped, leaves nothing to run again, and a later call returns
    /// [`ExecSessionError::Ended`] without connecting (Codex r4189174493, r4189174502). Its
    /// orders end as the run returns or, once polled, as its future is dropped
    /// ([`ExecOrders::ended`], decision 0172 item 2); a future dropped before its first poll
    /// started no run. A run dropped while connected leaves its epoch to be ended there or when
    /// the session drops: the handler is told it ended either way (Codex r4188995359,
    /// r4189174470). A run that ends in an error retires its epoch as a drop (Codex r4188802893).
    ///
    /// HTTP requests still in flight when it ends are dropped (0027).
    pub async fn run(&mut self) -> Result<(), ExecSessionError> {
        self.end_left_epoch();
        if std::mem::replace(&mut self.ran, true) {
            return Err(ExecSessionError::Ended);
        }
        let ran = {
            // Dropped with the run's future too: a run dropped mid-epoch gives back the places
            // its requests hold in the consumer's table, which the session, kept, never reports
            // again (decision 0105; Codex P1 r4312949559 on PR #174).
            let _give_back = self.rpcs.give_back_on_drop();
            // Dropped with the run's future too: a session runs once, so the orders of a run
            // dropped once polled end at once, not only as the session is next used or dropped
            // (decision 0172 item 2).
            let _end = EndOnDrop(Rc::clone(&self.orders));
            // Dropped with the run's future too: an attempt under way on another endpoint ends with
            // it, as the order connection's does, its login's values zeroed (decision 0195 item 5).
            let _let_go = self.legs.let_go_with();
            // A drain asked before the run connects nothing (decision 0169 item 2): the wait to
            // connect sees the drain before it makes an attempt, and no leg is polled.
            let ran = self.run_epochs().await;
            // A drain that found the order connection with no open epoch, or ended it as it
            // opened, takes the other endpoints alone, after that end was told (item 2).
            let ran = match ran {
                Ok(()) if self.draining() && !self.stopped() => self.drain_legs().await,
                ran => ran,
            };
            // The other endpoints' epochs end with the run: closed on a stop or once drained,
            // retired on an error, the handler told (decisions 0115, 0169 item 6).
            let failed = ran.is_err();
            ran.and(self.legs.finish(&mut feed!(self), failed))
        };
        self.core.http.clear();
        // Nothing more is reported: the requests still in flight give back their places in the
        // consumer's table (decision 0105).
        self.rpcs.clear();
        ran
    }

    /// Opens epoch after epoch, as paced, until the session stops or fails, every other
    /// endpoint connected beside the order connection as its own pacing allows.
    async fn run_epochs(&mut self) -> Result<(), ExecSessionError> {
        self.legs.start();
        loop {
            // A submission refused for want of room is journaled under the epoch the session is
            // in, or waits to open (0105).
            self.orders.set_conn(self.core.current());
            // While it waits to connect, the session still reports each deadline that falls
            // due, and each command submitted, under the epoch it waits to open.
            let mut ctl = Between {
                stop: self.core.stop.clone(),
                drain: self.drain.clone(),
                orders: &self.orders,
                rpcs: &mut self.rpcs,
                codec: &mut *self.codec,
                handler: &mut self.handler,
                clock: &self.clock,
                rec: &self.rec,
                key: self.core.current(),
                legs: &mut self.legs,
                nonces: &mut *self.nonces,
                caps: &self.caps,
                ns: self.ns,
                specs: &self.specs,
                decode_errors: &mut self.decode_errors,
                fault: &mut self.fault,
                own: self.stream,
                opening: &self.opening,
                pending: None,
                after_leg: false,
            };
            let mut dial = ExecDial {
                url: &self.url,
                opening: &self.opening,
                in_process: self.in_process.as_ref(),
                clock: &self.clock,
            };
            let Some(ws) = self.core.connect_with(&mut dial, &mut ctl).await? else {
                // A leg's input taken meanwhile may have ended the session (decision 0115).
                return self.faulted();
            };
            let key = self.current();
            self.in_epoch = Some(key);
            let end = self.connected(ws).await;
            match end {
                // `connected` forgot the epoch's buckets.
                Ok(End::Stop) => return Ok(()),
                Ok(End::Dropped) => self.retire(key)?,
                Ok(End::Rotated) => self.rotated(key)?,
                // The run's own error, not one retiring the epoch might add.
                Err(e) => {
                    let _ = self.retire(key);
                    return Err(e);
                }
            }
        }
    }

    /// Ends the epoch a dropped run left connected, if one did: its orders ended, since the
    /// session runs once and can never send them (Codex P2 r4214607587 on PR #115; they ended as
    /// the run dropped, decision 0172 item 2, unless its future was leaked), its per-connection
    /// buckets forgotten (Codex r4189428438) and the handler told.
    fn end_left_epoch(&mut self) {
        if let Some(key) = self.in_epoch.take() {
            self.orders.end();
            self.core.rates.closed(key);
            if !self.was_closed_early(key) {
                self.core.control(|| ControlEvent::Closed(key));
            }
            tell_end(&mut self.handler, key, &EndCause::RunDropped);
        }
        self.legs.left(Some(&mut self.handler));
    }

    /// Whether epoch `key` was journaled closed as the control dropped; forgets it either way.
    fn was_closed_early(&mut self, key: ConnKey) -> bool {
        self.closed_early.take() == Some(key)
    }

    /// Ends connected epoch `key` as a drop: its buckets forgotten, the pacing told, the next
    /// epoch opened.
    fn retire(&mut self, key: ConnKey) -> Result<(), ExecSessionError> {
        self.core.rates.closed(key);
        self.core.pacer.dropped(Instant::now());
        self.core.epochs.advance()?;
        Ok(())
    }

    /// Ends connected epoch `key` at a rotation (decision 0160 item 6): its buckets forgotten
    /// and the next epoch opened, with no floor to wait, since a planned end is not a drop and
    /// its attempt counts against the budget as any other (0033).
    fn rotated(&mut self, key: ConnKey) -> Result<(), ExecSessionError> {
        self.core.rates.closed(key);
        self.core.epochs.advance()?;
        Ok(())
    }

    /// Whether the control has dropped.
    fn stopped(&self) -> bool {
        self.core.stop.has_changed().is_err()
    }

    /// Whether the consumer has asked the session to drain then stop (decision 0169).
    fn draining(&self) -> bool {
        self.drain.borrow().is_some()
    }

    /// The reason the codec gave for a reconnect of the order connection's stream asked for
    /// before the session read the drain call, and not made since (decision 0169 item 2): by the
    /// order connection's own calls, or by another endpoint's, routed to it (0115 item 4).
    fn reconnect_dropped(&self) -> Option<&'static str> {
        let own = self.stream;
        let dropped = self.core.reconnect_dropped(own);
        dropped.or_else(|| self.legs.reconnect_dropped(own))
    }

    /// The drain begins, once (decision 0169 items 3 to 5): another endpoint's attempt under way,
    /// its login or its upgrade, is let go at once, neither told nor counted; its bound runs from
    /// now; the commands waiting are taken over and each reported not sent,
    /// `NotSent(Disconnected)`, with nothing reserved or written, but the shard host's kept one,
    /// left for the host to withdraw;
    /// from then on the session takes no command and places nothing ([`Shared::stop_taking`]).
    /// Another endpoint's stream whose reconnect an input taken before the session read the call
    /// asked for, not executed since, is read no more, as one a drained input asks to reconnect
    /// (decision 0169 item 2). Then it yields once to the runtime ([`drain_yield`]), so the I/O
    /// driver reports what the kernel has delivered. A stop while it reports leaves the rest
    /// unreported, released (0053, 0152).
    async fn begin_drain(&mut self) {
        if self.drain_run.is_some() {
            return;
        }
        self.legs.let_go();
        let bound = *self.drain.borrow();
        let after = bound.map_or(Duration::MAX, |bound| bound.after());
        let mut run = DrainRun {
            until: Instant::now().checked_add(after),
            taken: 0,
            cut: false,
            legs_done: false,
            ended: Vec::new(),
        };
        let dropped = std::mem::take(&mut self.core.reconnects_dropped);
        let dropped = dropped
            .into_iter()
            .chain(self.legs.take_reconnects_dropped());
        dropped.for_each(|(stream, _)| run.end(stream));
        self.drain_run = Some(run);
        for queued in self.orders.stop_taking() {
            if self.stopped() {
                break;
            }
            report_disconnected(&mut self.handler, queued);
        }
        drain_yield(&mut false).await;
    }

    /// The drain of the other endpoints alone, the order connection having no open epoch as it
    /// began, or its epoch having ended as it opened or in the turn that read the call
    /// (decision 0169 item 2).
    async fn drain_legs(&mut self) -> Result<(), ExecSessionError> {
        self.begin_drain().await;
        let stopped = self.stopped();
        let run = self.drain_run.as_mut().filter(|run| !run.legs_done);
        let Some(run) = run.filter(|_| !stopped) else {
            return Ok(());
        };
        let taken = legs::drain(&mut feed!(self), &mut self.legs, run).await;
        run.legs_done = true;
        taken
    }

    /// The drain of the order connection's open epoch `key` on `ws`, then of every other
    /// endpoint (decision 0169 item 3): every message a read gives without waiting, until one
    /// would wait, the connection ends or a drained input asks to reconnect its stream; then
    /// every result that has come back of the HTTP requests its calls asked for. Each is taken
    /// as any turn takes it, stamped, journaled in its open epoch and handed to the codec, its
    /// events to the handler, and counted; nothing the codec asks for is executed. It reads
    /// nothing more once the bound has passed (item 4) or the control has dropped (item 7).
    async fn drain_open(
        &mut self,
        ws: &mut Option<Link>,
        key: ConnKey,
    ) -> Result<(), ExecSessionError> {
        let own = self.stream;
        while !self.stopped()
            && let Some(run) = self.drain_run.as_mut()
            && !run.ended.contains(&own)
            && let Drained::Took(Some(Ok(message))) = read_drained(ws, run, &self.core.stop).await
        {
            run.taken += 1;
            let rx = ws.as_ref().and_then(Wire::kernel_rx);
            let mut fx = Effects::new();
            self.decode(key, rx, &message, &mut fx);
            self.drain_run
                .iter_mut()
                .for_each(|run| run.asked(&fx, own));
        }
        while !self.stopped()
            && let Some(run) = self.drain_run.as_mut()
            && let Drained::Took(done) =
                poll_drained(&mut self.core.http, run, &self.core.stop).await
        {
            run.taken += 1;
            // A result of an epoch that has ended is dropped and counted, as a turn drops it.
            let fx = self
                .take_http(done)?
                .map_or_else(Effects::new, |(_, fx)| fx);
            self.drain_run
                .iter_mut()
                .for_each(|run| run.asked(&fx, own));
        }
        let stopped = self.stopped();
        if let Some(run) = self.drain_run.as_mut().filter(|_| !stopped) {
            legs::drain(&mut feed!(self), &mut self.legs, run).await?;
            run.legs_done = true;
        }
        Ok(())
    }

    /// One epoch on the open socket `ws`, until it drops or the session stops; the handler is
    /// told it ended either way.
    async fn connected(&mut self, ws: Link) -> Result<End, ExecSessionError> {
        let key = self.current();
        self.core.opened(key);
        let end = self.epoch(ws, key).await;
        self.orders.set_ready(None);
        // The epoch's resync deadline ends with it (FBC-nwpr).
        self.resync_by = None;
        // What the epoch asked over HTTP comes back to no codec now (decision 0081).
        self.rpcs.ended(key);
        // Cleared before the handler is called, so a handler that panics is never told twice
        // (Codex r4189618551).
        self.in_epoch = None;
        self.core.rates.closed(key);
        if !self.was_closed_early(key) {
            self.core.control(|| ControlEvent::Closed(key));
        }
        // An epoch that dropped is followed by the one the session waits to open: what the
        // handler submits as it is told of the end, and is refused, is journaled under that
        // one, not the epoch journaled closed (0105; Codex P2 r4312949575 on PR #174).
        if matches!(end, Ok(End::Dropped | End::Rotated))
            && let Some(epoch) = key.epoch.checked_add(1)
        {
            self.orders.set_conn(ConnKey { epoch, ..key });
        }
        // A stop or a drain that ended it is told over what the epoch had heard, an error over
        // both (FBC-dmlw).
        let cause = match &end {
            Err(_) => EndCause::Failed,
            Ok(End::Stop) if self.stopped() => EndCause::Stopped,
            Ok(End::Stop) if self.drain_run.is_some() => EndCause::Drained,
            Ok(End::Stop | End::Dropped | End::Rotated) => self.core.end_cause(),
        };
        tell_end(&mut self.handler, key, &cause);
        end
    }

    /// The epoch `key`, opened on `ws`.
    async fn epoch(&mut self, ws: Link, key: ConnKey) -> Result<End, ExecSessionError> {
        let mut ws = Some(ws);
        // The window and the rotation run from the open, before `on_open`, on a socket alone;
        // the keepalive is the codec's own timer (decision 0160 items 2, 6 and 9; 0056).
        let socket = self.in_process.is_none();
        let (mut alive, _) = Alive::open(socket, None, self.silence, self.rotate_after);
        self.rotate_at = alive.rotate_at;
        let mut rotated = false;
        // A control that dropped as the connection opened stops the session before the codec
        // is told of it, so nothing is reserved or sent; a drain asked by then begins there,
        // and the epoch ends at once as a drained one ends, nothing read on it, before the
        // drain takes the other endpoints (decision 0169 item 2).
        let at_open = !self.stopped() && self.draining();
        let mut open = !self.stopped() && !at_open && {
            let fx = self.open()?;
            let never = ExecSessionError::OpenNeverFits;
            self.execute_together(&mut ws, fx, never).await?
        };
        let mut drained = at_open;
        if at_open {
            self.begin_drain().await;
        }
        // Whether a reconnect of the order connection, asked for before the session read the
        // drain call, ended the epoch in the turn that read it (decision 0169 item 2).
        let mut ended_at_call = false;
        while open {
            // The drain begins once the input being handed on has been handed on and the
            // command being written has been written: the order connection first, then every
            // other endpoint, after which the epoch ends as at a stop (decision 0169 items 2, 3
            // and 6).
            if self.draining() {
                // A reconnect of the order connection asked for before the call, and not made
                // since, ended its epoch in the turn that read the call: nothing more is read
                // or taken on it, its end is told before the drain begins, and the drain then
                // takes the other endpoints alone, nothing reconnecting (items 2 and 6).
                if let Some(reason) = self.reconnect_dropped() {
                    self.core.note_end(EndCause::Reconnect { reason });
                    ended_at_call = true;
                    break;
                }
                self.begin_drain().await;
                self.drain_open(&mut ws, key).await?;
                drained = true;
                break;
            }
            // Fair and deterministic: each turn polls the ways it can wake from the one after
            // the last turn's first, so frames that keep arriving starve no timer, result or
            // stop (DeepSeek DS-1), and the stop is checked after every wake below whichever
            // won. A rotation rather than tokio's random start, so two closed-loop replays of
            // one journal take what is ready on one tick in the same order (decision 0107 item
            // 6; Reviewer B's RB-066n-1 on PR #178).
            // A request's deadline, the epoch's resync deadline, its silence window and its
            // rotation wake the turn alike, so the ways it can wake, and the order it polls them
            // in, stay as they were (FBC-nwpr, decision 0160).
            // A dead-man refresh falling due and a market's protection ending wake it alike
            // (decision 0182 items 7 and 9).
            let rpc_due = earliest(
                earliest(self.rpcs.next_deadline(), self.resync_due(key)),
                earliest(
                    earliest(alive.silent_at, alive.rotate_at),
                    self.dead_man_due(key),
                ),
            );
            // The other endpoints wake the turn too, when there are any (decision 0115).
            let wakes = WAKES + u8::from(!self.legs.is_empty());
            let first = self.turn % wakes;
            self.turn = (first + 1) % wakes;
            // Once stopped, no other endpoint is read: what waits on it is stamped as the run
            // ends (decision 0115).
            let stopped = self.core.stop.clone();
            let wake = {
                let timer_at = self.core.next_deadline();
                let mut frame = pin!(next_frame(&mut ws));
                let mut timer = pin!(sleep_or_never(timer_at));
                let mut orders = pin!(self.orders.wake.notified());
                let mut rpc = pin!(sleep_or_never(rpc_due));
                let mut stop = pin!(self.core.stop.changed());
                // The drain asked wakes the turn through the stop's wake (decision 0169 item 2).
                let mut drain = pin!(asked(&mut self.core.drain));
                let mut legs = pin!(self.legs.next());
                let http = &mut self.core.http;
                // No result waits: none can be added while the turn waits.
                let mut no_http = false;
                poll_fn(|cx| {
                    for n in 0..wakes {
                        let wake = match (first + n) % wakes {
                            0 => frame.as_mut().poll(cx).map(Wake::Frame),
                            // No codec timer fires once the window has run out (decision
                            // 0160 item 3): it stays due, and fires into nothing once the
                            // epoch has ended (0056).
                            1 if alive.silent_by(Instant::now()) => Poll::Pending,
                            1 => timer.as_mut().poll(cx).map(|()| Wake::Timer),
                            2 if !no_http => match http.poll_next_unpin(cx) {
                                Poll::Ready(Some(done)) => Poll::Ready(Wake::Http(done)),
                                Poll::Ready(None) => {
                                    no_http = true;
                                    Poll::Pending
                                }
                                Poll::Pending => Poll::Pending,
                            },
                            3 => orders.as_mut().poll(cx).map(|()| Wake::Orders),
                            4 => rpc.as_mut().poll(cx).map(|()| Wake::Rpc),
                            5 => match stop.as_mut().poll(cx) {
                                Poll::Ready(_) => Poll::Ready(Wake::Stop),
                                Poll::Pending => drain.as_mut().poll(cx).map(|()| Wake::Stop),
                            },
                            6 if stopped.has_changed().is_err() => Poll::Pending,
                            6 => legs.as_mut().poll(cx).map(|(i, w)| Wake::Leg(i, w)),
                            _ => Poll::Pending,
                        };
                        if wake.is_ready() {
                            return wake;
                        }
                    }
                    Poll::Pending
                })
                .await
            };
            // The kernel receive time of the last packet read beneath the frame, if any.
            let rx = ws.as_ref().and_then(Wire::kernel_rx);
            open = match wake {
                // What woke as the control dropped is stamped, so it keeps its place in ingest
                // order, but reaches no codec; so does a frame waiting then. The epoch is
                // journaled closed first, so replay, which feeds a closed epoch nothing, feeds
                // them to no codec either, as on a market-data session (Codex P1 on PR #115).
                // That is noted before they are stamped, so a codec panicking as it redacts
                // them, or an error stamping them, leaves the epoch closed once (Codex P2
                // r4214243083 on PR #115).
                _ if self.stopped() => {
                    self.core.control(|| ControlEvent::Closed(key));
                    self.closed_early = Some(key);
                    self.take_stopped(&mut ws, key, rx, wake)?;
                    false
                }
                Wake::Frame(frame) => self.take_read(&mut ws, &mut alive, key, rx, frame).await?,
                // With the control standing, the drain asked: it begins at the top of the next
                // turn (decision 0169 item 2).
                Wake::Stop => true,
                // Once the drain is asked, no codec timer fires and no deadline is handed on:
                // each is dropped with the epoch (decision 0169 item 2; [`Self::time_out`]).
                Wake::Timer if self.draining() => true,
                Wake::Timer => self.fire(&mut ws).await?,
                Wake::Http(done) => self.answer(&mut ws, done).await?,
                Wake::Orders => true,
                Wake::Rpc => {
                    self.time_out(key);
                    true
                }
                Wake::Leg(i, wake) => self.take_leg(&mut ws, i, wake).await?,
            };
            // From the drain asked on, no silence is judged, no rotation taken, nothing armed,
            // resynced or sent but a command reported sent, and an arm failure or a resync
            // deadline ends no epoch (decision 0169 item 2).
            let draining = self.draining();
            // The window (decision 0160 item 3): once it has run out, a frame already waiting (a
            // write held the session) is heard; with none, the epoch ends as a drop before
            // anything more is written on it.
            if open && !self.stopped() && !draining && alive.silent_by(Instant::now()) {
                open = match next_frame(&mut ws).now_or_never() {
                    Some(read) => {
                        let rx = ws.as_ref().and_then(Wire::kernel_rx);
                        self.take_read(&mut ws, &mut alive, key, rx, read).await?
                    }
                    None => {
                        self.core.counters.silences += 1;
                        self.core.note_end(EndCause::Silence);
                        false
                    }
                };
            }
            // The rotation (item 6): from the turn that finds it due, the epoch arms, resyncs
            // and places nothing more, and ends once the commands waiting are taken.
            let rotating = open && !self.stopped() && !draining && alive.rotates_by(Instant::now());
            if rotating {
                self.orders.gate.borrow_mut().closing(key.epoch);
            }
            // An epoch just authenticated arms its protection and resyncs, before what waits.
            if open && !rotating {
                open = self.prepare(&mut ws, key).await?;
            }
            // Behind a dead-man timer, each market's refresh due goes out from the session's own
            // turn once the epoch's resync has ended, before what waits (decision 0182 items 4
            // and 7); none on an epoch the turn lets go.
            if open && !rotating {
                open = self.refresh(&mut ws, key).await?;
            }
            // An on-demand resync requested by now is asked at this turn's end, behind the
            // commands waiting now. One requested while they are taken (by a handler told of a
            // command's send, beside a cancel it submits then) is the next turn's, which its
            // request's wake brings, so that cancel goes out before its reads (decision 0171
            // item 3).
            let ask_due = open && self.on_demand_due(key.epoch);
            // What was submitted, by the handler as it took the input or meanwhile, goes out
            // before the next input.
            if open {
                open = self.send_queued(&mut ws, key).await?;
            }
            // The on-demand resync goes at the turn's end, once what waited is taken, while the
            // epoch places; never once rotating, stopped or draining (decision 0171 items 3 and
            // 7).
            if ask_due && open && !rotating && !self.stopped() && !self.draining() {
                open = self.on_demand(&mut ws, key).await?;
            }
            // An epoch whose arm failed ends as a drop, once what waited has gone out.
            let draining = self.draining();
            if open && !draining && self.orders.gate.borrow().failed(key.epoch) {
                self.arm_failures += 1;
                self.core.note_end(EndCause::ArmFailed);
                open = false;
            }
            // So does one on which a market's dead-man protection has ended, once the cancels
            // waiting have gone out; from the drain asked on, none (decision 0182 item 9).
            if open && !draining && self.lapsed(key) {
                self.dead_man_lapses += 1;
                self.core.note_end(EndCause::DeadManLapsed);
                open = false;
            }
            // So does one whose resync's deadline has passed with its `ResyncEnd` not handed to
            // the handler, once the input being handled and what waited are taken, a cancel
            // among them going out (FBC-nwpr).
            // An on-demand resync's deadline ends it alike, counted apart (decision 0171 item 6).
            if open && !draining && self.resync_due(key).is_some_and(|at| at <= Instant::now()) {
                let on_demand = self.orders.gate.borrow().on_demand_pending(key.epoch);
                if on_demand {
                    self.on_demand.timeouts += 1;
                } else {
                    self.resync_timeouts += 1;
                }
                self.core.note_end(EndCause::ResyncDeadline { on_demand });
                open = false;
            }
            // A rotation ends the epoch once what waited is taken (item 6), unless the arm failed
            // or the resync's deadline passed in the same turn, which end it as a drop, or the
            // drain was asked as what waited went out, after which no rotation is taken
            // (decision 0169 item 2).
            if open && rotating && !draining {
                rotated = true;
                self.core.note_end(EndCause::Rotation);
                open = false;
            }
        }
        // A stop during the drain ends it there: the epoch is journaled closed, then a frame
        // already waiting is stamped behind its close, reaching no codec (decision 0169 item 7).
        if drained && self.stopped() {
            self.core.control(|| ControlEvent::Closed(key));
            self.closed_early = Some(key);
            let rx = ws.as_ref().and_then(Wire::kernel_rx);
            self.take_stopped(&mut ws, key, rx, Wake::Stop)?;
        }
        // A stop or a drain closes the connection (decision 0169 item 6), as does a reconnect
        // asked for before the drain call and not made (item 2); a drop, a rotation (decision
        // 0160), a reconnect the codec asked for (which the core closed) or a failed write leaves
        // it to be dropped.
        if !self.stopped() && !drained && !ended_at_call {
            if rotated {
                self.core.counters.rotations += 1;
                return Ok(End::Rotated);
            }
            return Ok(End::Dropped);
        }
        if let Some(socket) = ws.as_mut() {
            close(socket, &self.core.rates, key);
        }
        Ok(End::Stop)
    }

    /// Takes one read off epoch `key`'s connection, which the kernel received at `rx`: a message
    /// heard, which starts the window again on a socket (decision 0160 items 2 and 9) and is
    /// decoded and its effects executed, or the connection's end. False when the epoch ended.
    async fn take_read(
        &mut self,
        ws: &mut Option<Link>,
        alive: &mut Alive,
        key: ConnKey,
        rx: Option<KernelRxNs>,
        read: Option<Result<Message, tokio_tungstenite::tungstenite::Error>>,
    ) -> Result<bool, ExecSessionError> {
        let message = match read {
            Some(Ok(message)) => message,
            end => {
                let why = read_end(end.and_then(Result::err).as_ref());
                self.core.note_end(EndCause::Lost(why));
                return Ok(false);
            }
        };
        alive.heard();
        let mut fx = Effects::new();
        let origin = self.decode(key, rx, &message, &mut fx);
        self.execute(ws, fx, false, origin).await
    }

    /// Calls the codec's `on_open` for the session's stream with exactly the nonces it asks
    /// for; its effects.
    fn open(&mut self) -> Result<Effects, ExecSessionError> {
        let call = CtxCall::Open(self.stream);
        let (rec, clock) = (&self.rec, &self.clock);
        let ctx = context(&*self.codec, &mut *self.nonces, rec, clock, call, None)?;
        let mut fx = Effects::new();
        self.codec.on_open(self.stream, &ctx, &mut fx);
        Ok(fx)
    }

    /// Stamps one message of epoch `key` and decodes it inside the venue's decode scope; the
    /// codec's effects go in `fx`. The stamp of a data frame, which the effects are attributed
    /// to.
    fn decode(
        &mut self,
        key: ConnKey,
        rx: Option<KernelRxNs>,
        message: &Message,
        fx: &mut Effects,
    ) -> Option<Stamp> {
        let codec = &self.codec;
        let redact = |input: Inbound<'_>| codec.redact_inbound(input);
        let (stamp, raw) = self.core.take_in(&redact, key, rx, message)?;
        let mut sink = Sink {
            handler: &mut self.handler,
            epochs: &mut self.core.epochs,
            stop: &self.core.stop,
            stamp,
            rpcs: &mut self.rpcs,
            orders: &self.orders,
            own: self.stream,
            conn: self.conn,
        };
        let decoding = Decoding {
            caps: &self.caps,
            ns: self.ns,
            specs: &self.specs,
        };
        let decoded = decoding.frame(&mut *self.codec, self.stream, raw, &mut sink, fx);
        if decoded.is_err() {
            self.decode_errors += 1;
            self.handler.on_decode_error(stamp.conn);
        }
        Some(stamp)
    }

    /// Executes what `on_open` or the codec's resync asked for on the order connection's current
    /// epoch, its own frames and HTTP requests charged together ([`together`]), then what it
    /// asked for on another endpoint's stream there ([`Self::route`]). False when the epoch
    /// ended.
    async fn execute_together(
        &mut self,
        ws: &mut Option<Link>,
        fx: Effects,
        never: ExecSessionError,
    ) -> Result<bool, ExecSessionError> {
        let open = together(&mut self.core, &mut feed!(self), ws, fx, never).await?;
        self.route(ws, open).await
    }

    /// Executes `fx` in order ([`Core::execute`]), as one batch, attributed to the input
    /// stamped `origin`, its frames already charged when `charged` says so. A stop, from the
    /// handler or from another thread, ends the epoch before the next effect (Codex
    /// r4188802881), so a timer or request behind a reconnect or a failed write, which ends the
    /// epoch first, is never reached (Codex r4188639448). A timer firing or an HTTP result the
    /// core takes while a write waits reaches the codec through [`Feed`], and what it asks for
    /// goes behind the rest of `fx`, so a reconnect still in `fx` ends the epoch before it is
    /// reached (Reviewer B, B1); one whose nonces the source mis-reserved halts the batch and
    /// ends the session. False when the epoch ended.
    async fn execute(
        &mut self,
        ws: &mut Option<Link>,
        fx: Effects,
        charged: bool,
        origin: Option<Stamp>,
    ) -> Result<bool, ExecSessionError> {
        let open = self
            .core
            .execute(ws, &mut feed!(self), fx, charged, origin)
            .await?;
        self.faulted()?;
        self.route(ws, open).await
    }

    /// Executes an encode's effects `fx`, every frame and HTTP request in them, with the
    /// connection each request opens, charged already ([`Self::encode`]), attributed to the
    /// input stamped `origin`: the one being handled on the shard when the command was
    /// submitted, if one was (decision 0100). `reported` when the handler was told the command
    /// was sent, whose effects a drain asked since still executes (decision 0169 item 2). `last`
    /// is the last check of the HTTP request that carries it, if one does (decision 0181 item 2).
    /// False when the epoch ended.
    async fn execute_charged(
        &mut self,
        ws: &mut Option<Link>,
        charged: Charged,
        origin: Option<Stamp>,
        reported: bool,
        last: Option<LastCheck>,
    ) -> Result<bool, ExecSessionError> {
        let open = self
            .core
            .execute_all_charged(ws, &mut feed!(self), charged, origin, reported, last)
            .await?;
        self.faulted()?;
        self.route(ws, open).await
    }

    /// Takes what woke the other endpoint `i` while the order connection's epoch is open on `ws`
    /// ([`legs::take`]); whether that epoch is still open.
    async fn take_leg(
        &mut self,
        ws: &mut Option<Link>,
        i: usize,
        wake: LegWake,
    ) -> Result<bool, ExecSessionError> {
        let primary = Primary {
            core: &mut self.core,
            ws,
            open: true,
        };
        legs::take(&mut feed!(self), Some(primary), &mut self.legs, i, wake).await
    }

    /// Executes what the order connection's core handed back for another endpoint's stream on
    /// that endpoint ([`legs::route`]), once its own effects ran (decision 0115); whether the
    /// order connection's epoch is still open, `open` as it was.
    async fn route(&mut self, ws: &mut Option<Link>, open: bool) -> Result<bool, ExecSessionError> {
        let primary = Primary {
            core: &mut self.core,
            ws,
            open,
        };
        legs::route(&mut feed!(self), Some(primary), &mut self.legs).await
    }

    /// Fires the earliest timer, which is due: an ended epoch's into nothing (dropped and
    /// counted), the current epoch's into the codec's `on_timer`, and its effects executed.
    /// False when the epoch ended.
    async fn fire(&mut self, ws: &mut Option<Link>) -> Result<bool, ExecSessionError> {
        let Some((stamp, tag)) = self.core.take_timer()? else {
            return Ok(true);
        };
        let mut fx = Effects::new();
        feed!(self).ring(&mut self.core.epochs, stamp, tag, &mut fx);
        self.faulted()?;
        self.execute(ws, fx, false, Some(stamp)).await
    }

    /// Takes an HTTP result as it comes back ([`Self::take_http`]) and executes its effects.
    /// False when the epoch ended.
    async fn answer(
        &mut self,
        ws: &mut Option<Link>,
        done: Answered,
    ) -> Result<bool, ExecSessionError> {
        let Some((stamp, fx)) = self.take_http(done)? else {
            return Ok(true);
        };
        self.execute(ws, fx, false, Some(stamp)).await
    }

    /// Takes an HTTP result as it comes back: stamped, handed to the codec's `on_http` when the
    /// epoch that asked is current, its stamp and the effects it asks for returned, and dropped
    /// and counted when that epoch ended. A turn executes the effects; a drain does not
    /// (decision 0169 item 3).
    fn take_http(&mut self, done: Answered) -> Result<Option<(Stamp, Effects)>, ExecSessionError> {
        let codec = &self.codec;
        let redact = |input: Inbound<'_>| codec.redact_inbound(input);
        let stamped = self.core.stamp_http(Some(&redact), done);
        let Some((stamp, done)) = self.core.admit_http(stamped)? else {
            return Ok(None);
        };
        let mut fx = Effects::new();
        feed!(self).answer(&mut self.core.epochs, stamp, done, &mut fx);
        Ok(Some((stamp, fx)))
    }

    /// Stamps what woke the epoch `key` as the control dropped, and a frame waiting then, so
    /// each keeps its place in ingest order; none reaches the codec.
    fn take_stopped(
        &mut self,
        ws: &mut Option<Link>,
        key: ConnKey,
        rx: Option<KernelRxNs>,
        wake: Wake,
    ) -> Result<(), ExecSessionError> {
        let codec = &self.codec;
        let redact = |input: Inbound<'_>| codec.redact_inbound(input);
        let waiting = match wake {
            Wake::Frame(frame) => Some(frame),
            Wake::Timer => {
                let _ = self.core.take_timer()?;
                next_frame(ws).now_or_never()
            }
            Wake::Http(done) => {
                let _ = self.core.stamp_http(Some(&redact), done);
                next_frame(ws).now_or_never()
            }
            // Another endpoint is not read once stopped; one that woke as the control dropped
            // from another thread is not stamped, and the run's end stamps what waits on it
            // (decision 0115).
            Wake::Orders | Wake::Rpc | Wake::Stop | Wake::Leg(..) => next_frame(ws).now_or_never(),
        };
        if let Some(Some(Ok(message))) = waiting {
            let _ = self.core.take_in(&redact, key, rx, &message);
        }
        Ok(())
    }

    /// The session's error when a timer firing the core took ended it.
    fn faulted(&mut self) -> Result<(), ExecSessionError> {
        self.fault.take().map_or(Ok(()), Err)
    }

    /// Takes the commands waiting as the turn began, in submission order, on epoch `key`
    /// ([`Self::send`]), until the epoch ends or the session stops; what still waits then,
    /// including what the handler submitted meanwhile, is the next turn's, and the session
    /// yields first, so a handler that submits again from `on_submitted` cannot hold it (PR #87
    /// Reviewer B B5). False when the epoch ended.
    async fn send_queued(
        &mut self,
        ws: &mut Option<Link>,
        key: ConnKey,
    ) -> Result<bool, ExecSessionError> {
        let mut open = true;
        let mut turn = self.orders.waiting_now();
        // Held until the turn's last command is written, so the shard host submits its next
        // ladder command only once this one is out (decision 0100).
        self.orders.set_sending(true);
        let mut sent = Ok(true);
        // From the drain asked on, nothing more is sent: the drain's beginning reports what
        // waits (decision 0169 items 2 and 5).
        while open
            && !self.stopped()
            && !self.draining()
            && let Some(queued) = turn.next().and_then(|()| self.orders.pop())
        {
            sent = self.send(ws, key, queued).await;
            open = *sent.as_ref().unwrap_or(&false);
        }
        self.orders.set_sending(false);
        sent?;
        if open && self.orders.waiting() {
            tokio::task::yield_now().await;
        }
        Ok(open)
    }

    /// Encodes and writes one submitted command on epoch `key`, telling the handler what became
    /// of it (the module docs say how). False when the epoch ended.
    async fn send(
        &mut self,
        ws: &mut Option<Link>,
        key: ConnKey,
        queued: Queued,
    ) -> Result<bool, ExecSessionError> {
        let Queued {
            rpc,
            item,
            epoch,
            origin,
        } = queued;
        let not_sent = |reason| SubmitHandle {
            rpc,
            receipt: Err(reason),
        };
        // Taken over before anything checks, encodes or reports it: from here on the handler is
        // told what became of it, so its drop releases nothing (decision 0152). It is dropped
        // only once this returns, or with the HTTP request that carries it, after
        // `on_submitted` either way, so its handles pin the orders it names until the handler
        // has recorded the report (decision 0157 item 3d).
        let item = item.take();
        let cmd = item.command();
        // Only the session refreshes a dead-man timer, and a dead-man timer takes no arm: the
        // consumer's refresh, on any venue, and its arm on such a venue are not sent, nothing
        // reserved or written (decision 0182 items 2 and 7).
        let unsupported = match cmd {
            VenueCommand::RefreshDeadMan { .. } => true,
            VenueCommand::ArmCancelOnDisconnect(_) => self.dead_man.is_some(),
            _ => false,
        };
        if unsupported {
            self.handler
                .on_submitted(not_sent(NotSentReason::Unsupported));
            return Ok(true);
        }
        let current = self.orders.ready() == Some(key.epoch) && epoch == Some(key.epoch);
        // No place or amend before the epoch's arm is accepted and its resync has ended
        // (decision 0058), nor on a market an order of ours rests unprotected on from an
        // earlier epoch (FBC-nvxn, decision 0080), nor, behind a dead-man timer, before every
        // market's first refresh is accepted, from a market's margin on, or on any market once
        // one's protection has ended (decision 0182 items 4, 5 and 9): counted, no nonce
        // reserved, nothing written. One on a market the consumer's dead-man authority does not
        // name is `NotSent(Unencodable)` (item 12). Behind such a timer `encode` asks again once
        // the command is encoded, since the nonce source and the codec may take their time.
        let refused = if current {
            self.hold(cmd, key.epoch).map(|hold| self.count_held(hold))
        } else {
            Some(NotSentReason::Disconnected)
        };
        if let Some(reason) = refused {
            self.handler.on_submitted(not_sent(reason));
            return Ok(true);
        }
        // fbc-oms's re-check of an authorization (decision 0060), here at encode, before any
        // nonce is reserved, not where `ExecOrders::submit` queued it: the kill switch, a
        // disarm or another change of the market's state may have come since (decisions 0057,
        // 0062; PR #87 Reviewer B B7). A refusal is `NotSent(StaleAuthorization)`, nothing
        // reserved or written. An HTTP request that carries it asks again (decision 0181).
        if let Taken::Handed(auth) = &item
            && auth.check_at_submit().is_err()
        {
            self.handler
                .on_submitted(not_sent(NotSentReason::StaleAuthorization));
            return Ok(true);
        }
        // A place in the consumer's table of requests in flight, before any nonce is reserved:
        // Normal traffic stops at its Normal bound, a cancel or a reducing order at the whole
        // (decision 0105). A refusal is `NotSent(RateBudget)`, nothing reserved or written.
        let class = item.class();
        if !self.rpcs.admit(rpc, class) {
            self.in_flight_refusals += 1;
            self.handler
                .on_submitted(not_sent(NotSentReason::RateBudget));
            return Ok(true);
        }
        // Behind a dead-man timer a place, a batch or an amend whose own request deadline, with
        // the venue's hold after it, may outlast the margin is not sent (decisions 0182 item 5
        // and 0190).
        let bounds = Bounds {
            at: None,
            longest: self
                .dead_man
                .as_ref()
                .filter(|_| places(cmd))
                .map(|plan| plan.margin.saturating_sub(bumped(cmd, &self.caps))),
        };
        let http = over_http(cmd, covers_any_connection(&self.caps));
        let encoded = self.encode(cmd, class, http, rpc, key, bounds);
        let encoded = match encoded {
            Ok(encoded) => encoded,
            // The session ends with nothing of it encoded or reported (0057): its authorization
            // given back unspent, the shard host takes back its own ladder command (decision
            // 0100; Codex P1 r4309350872 on PR #164), and any other is dropped and released
            // (decision 0152).
            Err(e) => {
                self.rpcs.unsent(rpc);
                let queued = Queued {
                    rpc,
                    item: item.unencoded(),
                    epoch,
                    origin,
                };
                self.orders.unsent(queued);
                return Err(e);
            }
        };
        match encoded {
            Ok((receipt, fx)) => {
                let receipt = Ok(receipt);
                self.handler.on_submitted(SubmitHandle { rpc, receipt });
                // Carried by an HTTP request, its authorization goes with the request, asked
                // again right before the first byte and dropped once that is written or the
                // request is over (decisions 0181 item 2, 0157 item 3d); otherwise it is dropped
                // as this returns.
                let (last, _sent) = match item {
                    Taken::Handed(auth) if fx.has_http() => {
                        let on = self.asked_on(key.epoch);
                        (Some(LastCheck::order(auth, on)), None)
                    }
                    item => (None, Some(item)),
                };
                let open = self.execute_charged(ws, fx, origin, true, last).await;
                // A request the epoch ended before writing gives its place back.
                self.rpcs.unsent(rpc);
                open
            }
            Err(unsent) => {
                self.rpcs.unsent(rpc);
                self.handler.on_submitted(not_sent(unsent.reason()));
                Ok(true)
            }
        }
    }

    /// What the last check of a request asked on `epoch` reads of it.
    fn asked_on(&self, epoch: u32) -> AskedOn {
        AskedOn {
            stop: self.stop.clone(),
            drain: self.drain.clone(),
            rotate_at: self.rotate_at,
            orders: Rc::clone(&self.orders),
            epoch,
        }
    }

    /// Why the gate holds `cmd` on `epoch` now, if it does (`Gate::admits`): the session's clocks
    /// are read for it only behind a dead-man timer, and only for a place, a batch or an amend.
    fn hold(&self, cmd: &VenueCommand, epoch: u32) -> Option<Hold> {
        let gate = self.orders.gate.borrow();
        gate.admits(cmd, epoch, || self.clock.now()).err()
    }

    /// Counts a command `hold` keeps from being sent: the reason its submitter is told.
    fn count_held(&mut self, hold: Hold) -> NotSentReason {
        match hold {
            Hold::Unready => self.unready_refusals += 1,
            Hold::Unprotected => self.unprotected_refusals += 1,
            Hold::Margin => self.margin_refusals += 1,
            Hold::Unnamed => return NotSentReason::Unencodable,
        }
        NotSentReason::Disconnected
    }

    /// Encodes `cmd` as request `rpc` for epoch `key`, with an [`EncodeCtx`] holding exactly
    /// its items' nonces, carried as one HTTP request only when `http` allows it ([`over_http`],
    /// decisions 0081 and 0181), and charges its frames, or its HTTP request with the connection
    /// it opens, together as `class` (decisions 0073, 0081): its receipt and effects, ready to
    /// execute, every frame and request in them charged, or why it is not sent, nothing written or
    /// requested (the module docs say which). The session's error when the nonce source reserved
    /// another count.
    ///
    /// `bounds` holds it, behind a dead-man timer, to the instant its context is to hold, where
    /// the session decided it then, and to the longest its own request deadline may be, which
    /// one longer passes (`Unsent::Outlasts`, `NotSent(Unencodable)`, decision 0182 items 5 and
    /// 7). A place, a batch or an amend there is judged by the gate again once encoded, on the
    /// session's clocks read then: one whose nonces or encode took until the margin is held and
    /// counted as at its turn (`Unsent::Held`, item 5), its nonces left reserved.
    fn encode(
        &mut self,
        cmd: &VenueCommand,
        class: TrafficClass,
        http: bool,
        rpc: RpcId,
        key: ConnKey,
        bounds: Bounds,
    ) -> Result<Result<(EncodeReceipt, Charged), Unsent>, ExecSessionError> {
        // Its context is journaled under the command's own class, so a cancel's and a reducing
        // order's is Safety; its nonces under Safety (decision 0078).
        let journaled = cmd.traffic_class();
        // A batch longer than u16::MAX items, which no venue takes, has no nonce block. Its time
        // is read once its nonces are reserved, so a source that takes its time leaves the
        // encode no stale time (Codex P2 on PR #115).
        let (rec, clock) = (&self.rec, &self.core.clock);
        let now = || bounds.at.unwrap_or_else(|| clock.now());
        let items = cmd.items().map(|n| reserve(&mut *self.nonces, n, rec, now));
        let mut fx = Effects::new();
        let encoded = items
            .transpose()?
            .ok_or(NotSentReason::Unencodable)
            .and_then(|(nonces, (mono, wall))| {
                let ctx = EncodeCtx { wall, mono, nonces };
                self.rec.ctx(journaled, wall, Some(rpc), &ctx);
                let mut t = PathStamps::off();
                self.codec
                    .encode(cmd, rpc, &self.specs, &ctx, &mut t, &mut fx)
            });
        let carried = |fx: &Effects| {
            let now = Instant::now();
            carries(fx, rpc, cmd.traffic_class(), self.stream, http, now)
        };
        let receipt = match encoded {
            Ok(_) if outlasts(&fx, rpc, bounds.longest) => return Ok(Err(Unsent::Outlasts)),
            Ok(receipt) if carried(&fx) => receipt,
            Ok(_) => return Ok(Err(Unsent::Codec(NotSentReason::Unencodable))),
            Err(reason) => return Ok(Err(Unsent::Codec(reason))),
        };
        // The nonce source and the codec, which may take their time, have returned: nothing is
        // charged, reported sent or written of a command held now (Codex P1 on PR #368).
        if self.dead_man.is_some()
            && let Some(hold) = self.hold(cmd, key.epoch)
        {
            return Ok(Err(Unsent::Held(self.count_held(hold))));
        }
        // Its frames, or its HTTP request with the connection it opens, go together or not at
        // all, so the codec's request is either sent whole or reported not sent, charged as
        // `class` (decision 0081).
        let charged = self.core.charge_all(fx.take(), Some(class));
        Ok(charged.map(|c| (receipt, c)).map_err(Unsent::Budget))
    }

    /// Arms the venue's cancel-on-disconnect on just authenticated epoch `key`, then asks the
    /// codec's resync, as each is due (decision 0058). False when the epoch ended.
    async fn prepare(
        &mut self,
        ws: &mut Option<Link>,
        key: ConnKey,
    ) -> Result<bool, ExecSessionError> {
        let epoch = key.epoch;
        // From the drain asked on, no arm and no resync is sent (decision 0169 item 2).
        if self.stopped() || self.draining() || self.orders.ready() != Some(epoch) {
            return Ok(true);
        }
        let mut open = true;
        if self.orders.gate.borrow().arm_due(epoch) {
            open = self.arm(ws, key).await?;
        }
        let resync = {
            let gate = self.orders.gate.borrow();
            gate.resync_due(epoch) && !gate.failed(epoch) && !self.draining()
        };
        if open && resync {
            open = self.resync(ws, key).await?;
        }
        Ok(open)
    }

    /// Sends `ArmCancelOnDisconnect(true)` on epoch `key` as a request of the session's own; one
    /// not sent fails the epoch. Buckets that refuse it for now hold the next attempt until they
    /// would admit it, as for `on_open` and the resync; frames that can never fit end the
    /// session with [`ExecSessionError::ArmNeverFits`] (PR #90 Reviewer B B3). False when the
    /// epoch ended.
    async fn arm(&mut self, ws: &mut Option<Link>, key: ConnKey) -> Result<bool, ExecSessionError> {
        let rpc = self.orders.next_rpc();
        let cmd = VenueCommand::ArmCancelOnDisconnect(true);
        // The session's own arm, one per epoch, may use the safety reserve (decision 0073).
        let bounds = Bounds::default();
        match self.encode(&cmd, cmd.traffic_class(), false, rpc, key, bounds)? {
            Ok((_, fx)) => {
                self.orders.gate.borrow_mut().arm_sent(key.epoch, rpc);
                self.execute_charged(ws, fx, None, false, None).await
            }
            Err(Unsent::Budget(Refused { ready_at: None })) => Err(ExecSessionError::ArmNeverFits),
            Err(unsent) => {
                if let Unsent::Budget(Refused { ready_at: Some(at) }) = unsent {
                    self.core.pacer.hold_until(at);
                }
                self.orders.gate.borrow_mut().arm_not_sent(key.epoch);
                Ok(true)
            }
        }
    }

    /// Refreshes, on epoch `key`, each of the venue's dead-man timers whose refresh is
    /// due, in the plan's order, as a request of the session's own (decision 0182 items 4 and
    /// 7): none on a venue with no such timer, once the session has stopped or its drain was
    /// asked, or on an epoch not authenticated or whose resync has not ended. False when the
    /// epoch ended.
    async fn refresh(
        &mut self,
        ws: &mut Option<Link>,
        key: ConnKey,
    ) -> Result<bool, ExecSessionError> {
        let Some(plan) = &self.dead_man else {
            return Ok(true);
        };
        let (length, interval) = (plan.length, plan.interval);
        let mut open = true;
        while open && !self.stopped() && !self.draining() && self.orders.ready() == Some(key.epoch)
        {
            let now = self.clock.now();
            let due = self.orders.gate.borrow().refresh_due(key.epoch, now);
            let Some(timer) = due else {
                break;
            };
            let refresh = Refresh {
                timer,
                length,
                interval,
                now,
            };
            open = self.refresh_one(ws, key, refresh).await?;
        }
        Ok(open)
    }

    /// Sends `refresh` of its dead-man timer on epoch `key`, its context at the
    /// instant the session found it due, which its interval and, once accepted, its protection
    /// run from; it may use the safety reserve (decision 0073), and go as one HTTP request, whose
    /// last check keeps it from being written once the epoch ended or its stream is no longer
    /// reported authenticated, its deadline passed, or a stop or a drain was asked (decision 0181
    /// items 1 and 2). One not sent leaves the earlier
    /// end standing, and fails the epoch when it was the timer's first on it (decision 0182
    /// items 4 and 7). Buckets that refuse a first one for now hold the next connection attempt
    /// until they would admit it, as for the arm, since the epoch ends; those that refuse a
    /// later one hold nothing back, and the timer's next refresh is tried once the interval has
    /// passed. Frames that can never fit end the session with
    /// [`ExecSessionError::RefreshNeverFits`], and a request deadline that may outlast the
    /// interval with [`ExecSessionError::RefreshOutlastsInterval`]. False when the epoch ended.
    async fn refresh_one(
        &mut self,
        ws: &mut Option<Link>,
        key: ConnKey,
        refresh: Refresh,
    ) -> Result<bool, ExecSessionError> {
        let Refresh {
            timer,
            length,
            interval,
            now,
        } = refresh;
        let rpc = self.orders.next_rpc();
        let cmd = VenueCommand::RefreshDeadMan { timer, ttl: length };
        self.orders
            .gate
            .borrow_mut()
            .refresh_tried(key.epoch, timer, now);
        let bounds = Bounds {
            at: Some(now),
            longest: Some(interval),
        };
        match self.encode(&cmd, cmd.traffic_class(), true, rpc, key, bounds)? {
            Ok((_, fx)) => {
                self.orders
                    .gate
                    .borrow_mut()
                    .refresh_sent(key.epoch, timer, rpc, now);
                // Carried by an HTTP request, it is asked again right before its first byte
                // (decision 0181 item 2).
                let last = LastCheck::refresh(self.asked_on(key.epoch));
                self.execute_charged(ws, fx, None, false, Some(last)).await
            }
            Err(Unsent::Outlasts) => Err(ExecSessionError::RefreshOutlastsInterval),
            Err(Unsent::Budget(Refused { ready_at: None })) => {
                Err(ExecSessionError::RefreshNeverFits)
            }
            Err(unsent) => {
                let first = self
                    .orders
                    .gate
                    .borrow_mut()
                    .refresh_not_sent(key.epoch, timer);
                if let Unsent::Budget(Refused { ready_at: Some(at) }) = unsent
                    && first
                {
                    self.core.pacer.hold_until(at);
                }
                Ok(true)
            }
        }
    }

    /// When epoch `key`'s dead-man timers next call for a turn: a refresh falling due while the
    /// codec holds the stream authenticated, as [`Self::refresh`] writes none otherwise, or a
    /// market's protection ending (decision 0182 items 7 and 9); `None` on a venue with no such
    /// timer.
    fn dead_man_due(&self, key: ConnKey) -> Option<Instant> {
        self.dead_man.as_ref()?;
        let ready = self.orders.ready() == Some(key.epoch);
        let due = self.orders.gate.borrow().dead_man_due(key.epoch, ready)?;
        // Past the end of the clock it never falls due.
        self.clock.instant(due)
    }

    /// Whether a market's dead-man protection on epoch `key` has ended, now on either clock
    /// (decision 0182 items 5 and 9); never on a venue with no such timer, whose clock is not
    /// read for it.
    fn lapsed(&self, key: ConnKey) -> bool {
        self.dead_man.is_some() && {
            let now = self.clock.now();
            self.orders.gate.borrow().lapsed(key.epoch, now)
        }
    }

    /// Asks the codec's resync on epoch `key`, with exactly the nonces it asks for, its frames
    /// charged together. False when the epoch ended.
    async fn resync(
        &mut self,
        ws: &mut Option<Link>,
        key: ConnKey,
    ) -> Result<bool, ExecSessionError> {
        let (call, rec, clock) = (CtxCall::Resync, &self.rec, &self.clock);
        let ctx = context(&*self.codec, &mut *self.nonces, rec, clock, call, None)?;
        // Its deadline runs from the time its context holds, which the journal keeps (FBC-nwpr).
        let started = self.clock.instant(ctx.mono);
        let due = started.and_then(|at| at.checked_add(self.resync_deadline));
        self.resync_by = due.map(|at| (key.epoch, at));
        let mut fx = Effects::new();
        self.codec.resync(&ctx, &mut fx);
        self.orders.gate.borrow_mut().resync_asked(key.epoch);
        let never = ExecSessionError::ResyncNeverFits;
        self.execute_together(ws, fx, never).await
    }

    /// When epoch `key`'s resync deadline falls due, while its resync is pending: asked for, its
    /// `ResyncEnd` not yet handed to the handler (FBC-nwpr), or, for an on-demand resync, neither
    /// its `ResyncEnd` nor its `ResyncFailed` (decision 0171 item 6).
    fn resync_due(&self, key: ConnKey) -> Option<Instant> {
        let (epoch, at) = self.resync_by?;
        let gate = self.orders.gate.borrow();
        let pending = gate.resync_pending(epoch) || gate.on_demand_pending(epoch);
        (epoch == key.epoch && pending).then_some(at)
    }

    /// Whether an on-demand resync requested on epoch `epoch` is to be asked: the epoch is the
    /// session's current one, it places (so, behind a dead-man timer, no market's protection on
    /// it has ended: the turn then ends it, decision 0182 item 9), and one is requested on it
    /// (decision 0171 item 3). It reads the request and takes nothing.
    fn on_demand_due(&self, epoch: u32) -> bool {
        let gate = self.orders.gate.borrow();
        self.orders.ready() == Some(epoch)
            && gate.take_requested(epoch)
            && gate.places(epoch, || self.clock.now())
    }

    /// Asks the codec's resync on epoch `key` for the on-demand resync the turn found requested
    /// before it took its commands, if it is still due (decision 0171 item 3): exactly the
    /// nonces it asks for, reserved and journaled with its context, and the codec called,
    /// counted asked; then, a stop read, nothing charged, written, counted unwritten or told;
    /// otherwise what it asks for charged together as Normal traffic. Refused, none of it runs,
    /// it is counted unwritten, the handler is told `Unwritten` unless the session has stopped,
    /// and [`ExecOrders::resync`] is held for the buckets. Admitted, its effects run whole whatever
    /// a drain asks meanwhile, and the handler is told `Asked` as its first read is journaled,
    /// before that read is written or started; with none journaled once they have run, it ends
    /// as refused reads do, holding no later request, counted and told `Unwritten` unless the
    /// session has stopped (decision 0171 item 7). False when the epoch ended.
    async fn on_demand(
        &mut self,
        ws: &mut Option<Link>,
        key: ConnKey,
    ) -> Result<bool, ExecSessionError> {
        let epoch = key.epoch;
        if !self.on_demand_due(epoch) {
            return Ok(true);
        }
        let (call, rec, clock) = (CtxCall::Resync, &self.rec, &self.clock);
        let ctx = context(&*self.codec, &mut *self.nonces, rec, clock, call, None)?;
        let mut fx = Effects::new();
        self.codec.resync(&ctx, &mut fx);
        self.on_demand.asked += 1;
        self.orders.gate.borrow_mut().on_demand_asked(epoch);
        // A stop another thread brought while the nonce source and the codec ran is read here,
        // before anything is charged, as the epoch-open path's `together` charges nothing after
        // a stop: none of the ask is charged, written or counted unwritten, and the handler is
        // told nothing of it (decision 0171 items 3 and 7). The epoch ends with the session, so
        // the turn reads no deadline for it.
        if self.stopped() {
            return Ok(false);
        }
        let mut effects = fx.take();
        // Charged as a control command is, whatever their label, which the journal keeps
        // (decision 0171 item 3, 0073 item 1).
        cut_at_reconnect(self.stream, &mut effects);
        let normal = Some(TrafficClass::Normal);
        // Nothing but the nonce source and the codec ran since the turn read the drain. A drain
        // another thread brought meanwhile was not read before the resync was asked, so the ask
        // goes on as at any turn: admitted, its reads go out whole, as a command reported sent
        // does (0169 item 2), and the handler is told `Asked`; refused, none goes out and it is
        // told `Unwritten`; each as a replay of the journal tells it (0171 item 8). A stop
        // another thread brings from here on leaves the core executing nothing more of it, and
        // the handler is told nothing more of the ask, though one refused is still counted
        // unwritten (items 3 and 7).
        let charged = match self.core.charge_all(effects, normal) {
            Ok(charged) => charged,
            Err(Refused { ready_at }) => {
                let hold = ready_at.map_or(OnDemandHold::Never, OnDemandHold::Until);
                self.orders.hold_on_demand(hold);
                self.orders.gate.borrow_mut().on_demand_unwritten(epoch);
                self.on_demand.unwritten += 1;
                if !self.stopped() {
                    self.handler.on_resync(OnDemandResync::Unwritten);
                }
                return Ok(true);
            }
        };
        // Its deadline runs from the time its context holds, which the journal keeps.
        let started = self.clock.instant(ctx.mono);
        let due = started.and_then(|at| at.checked_add(self.resync_deadline));
        self.resync_by = due.map(|at| (epoch, at));
        // The handler is told `Asked` as its first read is journaled, before that read is
        // written or started (`Feed::journaled_read`). Set for these effects alone and cleared
        // before any other endpoint's work is routed, so no other read tells it (decision 0171
        // items 3 and 8).
        self.asking = Some((ctx.mono, ctx.wall));
        let run = self
            .core
            .execute_all_charged(ws, &mut feed!(self), charged, None, true, None)
            .await;
        let unread = self.asking.take().is_some();
        let open = run?;
        self.faulted()?;
        // No read of it was journaled (the codec asked none, or something ended its effects
        // first, a reconnect of the order connection's stream, say): it ends, unwritten,
        // counted, its deadline gone, holding no later request, and the handler is told so, as
        // decoder replay hands it, the record after its context no read (item 8); once the
        // session has stopped, it is neither counted nor told (item 7).
        if unread && !self.stopped() {
            self.orders.gate.borrow_mut().on_demand_unwritten(epoch);
            self.on_demand.unwritten += 1;
            self.resync_by = None;
            self.handler.on_resync(OnDemandResync::Unwritten);
        }
        self.route(ws, open).await
    }

    /// Hands each request whose deadline fell due unanswered to the codec's `on_rpc_timeout`,
    /// its events stamped under epoch `key` and the firing journaled at that stamp first
    /// (decision 0090); once the session has stopped, the sink drops them. Once the drain has
    /// been asked, as the handler took one of them, the rest are handed on to no codec and
    /// journaled nowhere (decision 0169 item 2).
    fn time_out(&mut self, key: ConnKey) {
        for rpc in self.rpcs.take_due(Instant::now()) {
            if self.draining() {
                break;
            }
            // An arm unanswered at its deadline fails its epoch, whatever the codec reports.
            self.orders.gate.borrow_mut().timed_out(rpc);
            let stamp = self.core.clock.stamp(key, None);
            self.rec.timed_out(stamp, rpc);
            let mut sink = Sink {
                handler: &mut self.handler,
                epochs: &mut self.core.epochs,
                stop: &self.core.stop,
                stamp,
                rpcs: &mut self.rpcs,
                orders: &self.orders,
                own: self.stream,
                conn: self.conn,
            };
            self.codec.on_rpc_timeout(rpc, &mut sink);
        }
    }
}

/// The earlier of two instants, either of which may be none.
fn earliest(a: Option<Instant>, b: Option<Instant>) -> Option<Instant> {
    match (a, b) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    }
}

/// A drain under way (decision 0169 items 3 and 4): when its bound passes, and what it took.
struct DrainRun {
    /// When the bound passes: `None` past the end of the clock, where it never does.
    until: Option<Instant>,
    /// The messages it read and the HTTP results it took, on every connection.
    taken: u64,
    /// Whether the bound passed before it had read and polled each connection to what would
    /// wait.
    cut: bool,
    /// Whether it has taken the other endpoints.
    legs_done: bool,
    /// The streams a drained input asked to reconnect, or, of another endpoint, an input taken
    /// before the session read the call did, its reconnect not executed since: nothing more is
    /// read on them, though nothing reconnects.
    ended: Vec<StreamId>,
}

impl DrainRun {
    /// Whether the bound has passed, checked before each read and each poll: then nothing more
    /// is read or taken, and the drain is cut.
    fn passed(&mut self) -> bool {
        let passed = self.until.is_some_and(|until| Instant::now() >= until);
        self.cut |= passed;
        passed
    }

    /// Notes each stream whose reconnect the effects `fx` of a drained input on stream `own` ask
    /// for, up to the first of `own`: that one would end the input's epoch before anything
    /// behind it is reached (decision 0169 item 3). The effects are executed no further.
    fn asked(&mut self, fx: &Effects, own: StreamId) {
        for effect in fx.as_slice() {
            if let Effect::Reconnect { stream, .. } = effect {
                self.end(*stream);
                if *stream == own {
                    break;
                }
            }
        }
    }

    /// Reads nothing more on `stream`.
    fn end(&mut self, stream: StreamId) {
        if !self.ended.contains(&stream) {
            self.ended.push(stream);
        }
    }
}

/// What a drain's read or poll gave.
enum Drained<T> {
    /// What it read or took.
    Took(T),
    /// Nothing more without waiting.
    Waits,
    /// Nothing: the bound had passed.
    Cut,
    /// Nothing: the control dropped as the drain yielded (decision 0169 item 7).
    Stopped,
}

/// A drain's yield to the runtime (decision 0169 item 3): until the runtime has polled its I/O
/// driver, whatever else wakes the task, so that a socket the kernel has delivered to is
/// readable and a request whose poll a spent budget cut short is ready to be polled again, both
/// of which the runtime tells only then; the next poll of the task has a fresh budget, and the
/// shard host's other members are polled between (0100). It waits for no event: a current-thread
/// runtime polls its drivers at the latest after `event_interval` polls of its tasks, and no
/// timer could end the wait sooner, since the runtime fires its timers there too. So the caller
/// reads the bound and a stop once it is over. Where no scheduler polls the task (a multi-thread
/// runtime's `block_on` and the others the `driver_turn` module names), it is one `yield_now`,
/// over at the task's next poll, the driver polled or not.
///
/// `waited` says whether the drain has so waited for the read or poll it is at, and is set. A
/// sibling branch may have spent the budget of the very poll the wait ended on. The drain then
/// yields again, but only to the task's next poll: another wait for the driver could end on such
/// a poll each time, and the drain pass over every poll between that has budget.
async fn drain_yield(waited: &mut bool) {
    if std::mem::replace(waited, true) || !driver_turn().await {
        tokio::task::yield_now().await;
    }
}

/// What a read of `ws` gives without waiting, within `run`'s bound (decision 0169 items 3 and
/// 4): a message, or the connection's end. The drain yields first whenever the task's
/// cooperative budget is spent, so the shard's other members are polled between (0100), and
/// reads again after a yield when a spent budget cut the read short. A yield lets the control
/// drop, so nothing more is read after one once `stop` shows it dropped (item 7).
async fn read_drained(
    ws: &mut Option<Link>,
    run: &mut DrainRun,
    stop: &watch::Receiver<()>,
) -> Drained<Option<Result<Message, WsError>>> {
    let mut waited = false;
    loop {
        if run.passed() {
            return Drained::Cut;
        }
        if !tokio::task::coop::has_budget_remaining() {
            drain_yield(&mut waited).await;
            if stop.has_changed().is_err() {
                return Drained::Stopped;
            }
            continue;
        }
        match next_frame(ws).now_or_never() {
            Some(read) => return Drained::Took(read),
            // A spent budget cut the read short: it reads again once the task has yielded.
            None if !tokio::task::coop::has_budget_remaining() => {}
            None => return Drained::Waits,
        }
    }
}

/// The next HTTP result of `set` that a poll ends without waiting, within `run`'s bound
/// (decision 0169 items 3 and 4). The set is polled again while a poll leaves one of its
/// requests ready to be polled again (one woke itself, as a kept-alive exchange does once it
/// has read its response) or a spent budget cut a poll short, yielding first whenever the budget
/// is spent; a request a poll leaves waiting on its socket or a timer has not come back. Nothing
/// more is taken after a yield once `stop` shows the control dropped (item 7).
async fn poll_drained(
    set: &mut FuturesUnordered<Pending>,
    run: &mut DrainRun,
    stop: &watch::Receiver<()>,
) -> Drained<Answered> {
    let mut waited = false;
    loop {
        if run.passed() {
            return Drained::Cut;
        }
        if !tokio::task::coop::has_budget_remaining() {
            drain_yield(&mut waited).await;
            if stop.has_changed().is_err() {
                return Drained::Stopped;
            }
            continue;
        }
        // A request this poll cuts short is woken only once the runtime next polls its driver,
        // so the yield after it waits for that again.
        waited = false;
        let woke = Arc::new(Woke::default());
        let waker = Waker::from(Arc::clone(&woke));
        match set.poll_next_unpin(&mut Context::from_waker(&waker)) {
            Poll::Ready(Some(done)) => return Drained::Took(done),
            Poll::Ready(None) => return Drained::Waits,
            Poll::Pending if woke.0.load(Ordering::Relaxed) => {}
            // The budget may have run out partway through a request, which woke nothing: the
            // scheduler wakes it as the drain yields, and the set then polls it again.
            Poll::Pending if !tokio::task::coop::has_budget_remaining() => {}
            Poll::Pending => return Drained::Waits,
        }
    }
}

/// Whether a poll of a drain's requests left one ready to be polled again ([`poll_drained`]).
#[derive(Default)]
struct Woke(AtomicBool);

impl std::task::Wake for Woke {
    fn wake(self: Arc<Self>) {
        self.0.store(true, Ordering::Relaxed);
    }
}

/// What a session is built from, whatever its handler: its order connection's core, its codec
/// and the venue's caps, the other endpoints' legs and its control. Built in one function for
/// every handler type, so its checks are one code path (decision 0115).
struct Parts {
    core: Core,
    codec: Box<dyn ExecCodec>,
    stream: StreamId,
    url: String,
    opening: Opening,
    in_process: Option<InProcessStream>,
    caps: VenueCaps,
    ns: Namespace,
    specs: SpecTable,
    nonces: Box<dyn NonceSource>,
    rec: Recorder,
    orders: Rc<Shared>,
    rpcs: Rpcs,
    clock: IngestClock,
    stop: watch::Receiver<()>,
    drain: watch::Receiver<Option<DrainBound>>,
    conn: u16,
    legs: Legs,
    resync_deadline: Duration,
    /// The consumer's silence window, on every connection (decision 0160).
    silence: Duration,
    /// How long after its open a socket session's connection rotates (decision 0160).
    rotate_after: Option<Duration>,
    /// The plan of the venue's dead-man timers, where its protection is one (decision 0182).
    dead_man: Option<DeadManPlan>,
    /// The lease on the account whose one dead-man timer the session refreshes (decision 0196).
    dead_man_lease: Option<AccountLease>,
    control: ExecControl,
}

/// The parts of a session for the account `config.creds` reach, over `entry`, or why there is
/// none ([`ExecSession::new`] and [`ExecSession::in_process`] say which).
fn parts(config: ExecSessionConfig, entry: Entry) -> Result<Parts, ExecSessionError> {
    let (venue, cfg) = (config.venue, &config.cfg);
    if venue
        .exec_account_key(cfg)
        .map_err(SessionError::Config)?
        .is_some_and(|bound| bound != config.acct)
    {
        return Err(ExecSessionError::AccountBinding);
    }
    let caps = venue.caps(cfg).map_err(SessionError::Config)?;
    let Some(exec) = &caps.exec else {
        return Err(ExecSessionError::NoOrderEntry);
    };
    let (rearm, covers_open, one_id) =
        gate_flags(&exec.order).map_err(ExecSessionError::CancelOnDisconnect)?;
    let account_wide = matches!(
        exec.order.cancel_on_disconnect,
        CancelOnDisconnect::AccountWide { .. }
    );
    if account_wide && config.account_wide_cod_authority.map(|a| a.account) != Some(config.acct) {
        return Err(ExecSessionError::AccountWideCodAuthority);
    }
    // A dead-man timer's settings, authority and lease, before anything is planned or opened
    // (decisions 0182 items 3 and 12, and 0196 items 4 and 5).
    let dead_man = dead_man::plan(
        venue.id(),
        exec.order.cancel_on_disconnect,
        exec.order.nonce_scope,
        config.dead_man,
        config.dead_man_authority.as_ref(),
        Some(dead_man::Live {
            acct: config.acct,
            lease: config.dead_man_lease.as_ref(),
        }),
        |inst| config.specs.get(inst).is_some(),
    )
    .map_err(ExecSessionError::DeadMan)?;
    config
        .limiter
        .check(caps.exec_limits.as_deref().unwrap_or(&caps.limits))?;
    // The consumer's liveness (decision 0160 items 1 and 9): a socket session refuses a margin
    // not below the venue's order-entry lifetime; an in-process one rotates nothing.
    let rotate_after = match &entry {
        Entry::Socket => config
            .liveness
            .rotate_after(exec.max_conn_lifetime)
            .map_err(SessionError::Liveness)?,
        Entry::InProcess(..) => None,
    };
    let silence = config.liveness.silence();
    let plan = venue.plan_exec(cfg).map_err(ExecSessionError::Venue)?;
    // The first endpoint carries the orders; an in-process stream stands in for exactly one
    // (decisions 0104, 0115).
    let one = matches!(entry, Entry::Socket) || plan.len() == 1;
    let Some(endpoint) = plan.first().cloned().filter(|_| one) else {
        return Err(ExecSessionError::Endpoints(plan.len()));
    };
    let streams: Vec<StreamId> = plan.iter().map(|ep| ep.stream).collect();
    if let Some(at) = (1..streams.len()).find(|&i| streams[..i].contains(&streams[i])) {
        return Err(ExecSessionError::SharedStream(streams[at]));
    }
    let siblings = |own: StreamId| streams.iter().copied().filter(|s| *s != own).collect();
    // Where each endpoint's credential headers come from, fixed ones read before the credentials go
    // to the codec (decisions 0116, 0195); an in-process stream opens no socket, so it has none
    // and logs in nowhere.
    let (codec, in_process, openings) = match entry {
        Entry::Socket => {
            let with = LoginWith {
                caps: caps.clone(),
                ns: config.ns,
                clock: config.clock.clone(),
                rates: config.limiter.clone(),
                max_body: config.http_max_body,
            };
            let mut openings = Vec::with_capacity(plan.len());
            for ep in &plan {
                ws::check_url(ep.url.as_str()).map_err(SessionError::Url)?;
                let proxy = config.connector.proxy();
                openings.push(Opening::for_endpoint(ep, &config.creds, proxy, &with)?);
            }
            let codec = venue.exec_codec(cfg, config.creds);
            let codec = codec.ok_or(ExecSessionError::NoOrderEntry)?;
            (codec.map_err(ExecSessionError::Venue)?, None, openings)
        }
        Entry::InProcess(codec, stream) => (codec, Some(stream), Vec::new()),
    };
    // Taken in plan order.
    let mut openings = openings.into_iter();
    let mut next_opening = || {
        let none = || Opening::Fixed(HandshakeHeaders::none());
        openings.next().unwrap_or_else(none)
    };
    let opening = next_opening();
    let (control, stop, drain) = ExecControl::pair();
    let clock = config.clock.clone();
    // Endpoint `i` is stamped connection `conn + i`, each with epochs, pacing, timers and
    // requests of its own (decision 0115).
    let core_of = |i: usize, own: StreamId| {
        let conn = u16::try_from(i)
            .ok()
            .and_then(|i| config.conn.checked_add(i));
        let mut core = Core::new(CoreConfig {
            own,
            connector: config.connector.clone(),
            clock: config.clock.clone(),
            pacing: config.pacing,
            write_stall: config.write_stall.window(),
            conn: conn.ok_or(SessionError::NoConnectionLeft)?,
            stop: stop.clone(),
            http_max_body: config.http_max_body,
            http_keep: config.http_keep,
            rates: config.limiter.clone(),
        });
        // What an order-entry stream brings carries acks and fills (decision 0078).
        core.inbound = TrafficClass::Safety;
        // A write waiting on any of the session's connections reads its drain (decision 0169).
        core.drain = Some(drain.clone());
        core.siblings = siblings(own);
        Ok::<_, ExecSessionError>(core)
    };
    let core = core_of(0, endpoint.stream)?;
    let mut legs = Vec::new();
    for (i, ep) in plan.iter().enumerate().skip(1) {
        let core = core_of(i, ep.stream)?;
        let url = ep.url.as_str().to_owned();
        legs.push(Leg::new(
            core,
            ep.stream,
            url,
            next_opening(),
            silence,
            rotate_after,
        ));
    }
    let rec = Recorder {
        journal: None,
        source: config.nonce_source,
    };
    let orders = Shared::new(
        config.acct,
        config.rpc_ids,
        rearm,
        covers_open,
        one_id,
        clock.clone(),
        config.outbound,
    );
    // Only a venue whose caps declare it takes an on-demand resync (decision 0171 item 2).
    if serves_on_demand(&caps) {
        orders.serve_on_demand();
    }
    if let Some(plan) = &dead_man {
        orders.set_dead_man(plan.clone());
    }
    Ok(Parts {
        core,
        codec,
        stream: endpoint.stream,
        url: endpoint.url.as_str().to_owned(),
        opening,
        in_process,
        caps,
        ns: config.ns,
        specs: config.specs,
        nonces: config.nonces,
        rec,
        orders,
        rpcs: Rpcs::new(config.in_flight),
        clock,
        stop,
        drain,
        conn: config.conn,
        legs: Legs::new(legs),
        resync_deadline: config.resync_deadline.after(),
        silence,
        rotate_after,
        dead_man,
        dead_man_lease: config.dead_man_lease,
        control,
    })
}

/// What an order-entry session's gate is built with, from the venue's order caps (decisions
/// 0058, 0080, 0121): whether its protection lapses with each connection, so every epoch arms it
/// (an account-wide one is armed on each); whether an accepted arm covers the orders already
/// open; and whether our client id names one venue order, its amends keeping the venue id (or
/// none taken). A dead-man timer is sent no arm, and an accepted refresh covers the orders already
/// open on its market, or on every one (decisions 0182 items 2 and 10, and 0196); the gate is
/// given its plan apart ([`Shared::set_dead_man`]), and checks for itself the orders on a market
/// the plan does not name. The protection itself when a session takes none of it: none. One
/// function for the live session and its decoder replay (FBC-tgt).
pub(crate) fn gate_flags(order: &OrderCaps) -> Result<(bool, bool, bool), CancelOnDisconnect> {
    let (rearm, covers_open) = match order.cancel_on_disconnect {
        CancelOnDisconnect::DeadMan { .. } => (false, true),
        // Whether the venue offers a disarm changes nothing here: the session sends none
        // (decision 0141).
        CancelOnDisconnect::PerConnection {
            rearm_on_reconnect,
            covers_open_orders,
            ..
        } => (rearm_on_reconnect, covers_open_orders),
        CancelOnDisconnect::AccountWide { .. } => (true, true),
        other => return Err(other),
    };
    // Our client id names one venue order where amends keep the venue id (decision 0080).
    let one_id = order.amend.is_none_or(|amend| amend.keeps_venue_id);
    Ok((rearm, covers_open, one_id))
}

/// Executes what `on_open` or the codec's resync asked for on the current epoch of the
/// connection `core` drives, on `ws`. Its frames on that connection and its HTTP requests, each request
/// with the connection it opens, are charged together first, so all of them go or none does
/// (Codex r4188802873; PR #90 Reviewer B B7): buckets that refuse them for now end the epoch as
/// a drop, which reconnects through the pacing, no sooner than the buckets would admit them,
/// and calls `on_open` (and the resync) again, rather than leave the codec believing it sent
/// what it never did, or waiting on a read that never went; what can never fit together ends
/// the session with `never`. A request that then does not start (its timeout past the end of
/// the clock, or one the runtime cannot make) stays charged. A frame or reconnect for another
/// planned endpoint's stream is handed back ([`Core::spilled`]), charged there as its turn
/// comes (decision 0115). False when the epoch ended.
async fn together(
    core: &mut Core,
    feed: &mut Feed<'_>,
    ws: &mut Option<Link>,
    mut fx: Effects,
    never: ExecSessionError,
) -> Result<bool, ExecSessionError> {
    let mut effects = fx.take();
    cut_at_reconnect(core.own, &mut effects);
    // A stop that came while `on_open` ran charges nothing (Codex r4189174483); nor does a
    // drain asked meanwhile, which executes none of it and keeps the epoch open for the session
    // to end, the reconnects among it noted (decision 0169 item 2).
    if core.draining() && core.stop.has_changed().is_ok() {
        core.not_executed(&effects);
        return Ok(true);
    }
    if core.stop.has_changed().is_err() {
        return Ok(false);
    }
    let charged = match core.charge_all(effects, None) {
        Ok(charged) => charged,
        // The next attempt waits for the buckets as well as the pacing, so a refused open does
        // not reconnect at every floor, sending nothing, until they have room (Reviewer B, B1).
        Err(Refused { ready_at: Some(at) }) => {
            core.pacer.hold_until(at);
            core.note_end(EndCause::RateBudget);
            return Ok(false);
        }
        Err(Refused { ready_at: None }) => return Err(never),
    };
    let open = core
        .execute_all_charged(ws, feed, charged, None, false, None)
        .await?;
    feed.fault.take().map_or(Ok(open), Err)
}

/// Cuts `effects` behind the first reconnect of `stream` in it: nothing there is ever reached, so
/// it is not charged either (Codex r4188995331).
fn cut_at_reconnect(stream: StreamId, effects: &mut Vec<Effect>) {
    let ends = |e: &Effect| matches!(e, Effect::Reconnect { stream: s, .. } if *s == stream);
    if let Some(at) = effects.iter().position(ends) {
        effects.truncate(at + 1);
    }
}

/// Tells `handler` connection epoch `key` ended, and why right before it (FBC-dmlw): the one
/// place that tells either, so no end is told without its cause and no cause twice.
fn tell_end(handler: &mut dyn ExecHandler, key: ConnKey, cause: &EndCause) {
    handler.on_epoch_cause(key, cause);
    handler.on_epoch_end(key);
}

/// Whether a venue of `caps` serves an on-demand resync (decision 0171 item 2).
fn serves_on_demand(caps: &VenueCaps) -> bool {
    let declared = caps.exec.as_ref().map(|exec| exec.order.resync_on_demand);
    declared == Some(Support::Native)
}

/// What an order-entry session counted of its on-demand resyncs (decision 0171).
#[derive(Copy, Clone, Default)]
struct OnDemandCounts {
    /// Asked of the codec.
    asked: u64,
    /// Their reads refused by the buckets, or admitted with none of them journaled and the
    /// session not stopped by then.
    unwritten: u64,
    /// Epochs ended at their deadline.
    timeouts: u64,
}

/// Where an order-entry session journals the nonces it reserves and the contexts it gives its
/// codec (FBC-2pr, decision 0078): nothing until the consumer sets a journal. The session's
/// nonce source is journaled by the number the consumer gives it.
struct Recorder {
    journal: Option<Journal>,
    source: NonceSourceId,
}

impl Recorder {
    /// One `Nonce` record per value of `block`, in the order reserved, under Safety whatever
    /// the call, so a restart reads every value spent, a Degraded span's included (decision
    /// 0078 item 1; Reviewer B RB-2pr-4 on PR #115).
    fn nonces(&self, wall: WallNs, block: &NonceBlock) {
        if let Some(journal) = &self.journal {
            for &value in block.as_slice() {
                let source = self.source;
                let class = TrafficClass::Safety;
                journal.record(class, wall, &Record::Nonce { source, value });
            }
        }
    }

    /// The firing of request `rpc`'s deadline, at the stamp the events `on_rpc_timeout` pushes
    /// for it carry, under Safety, since it settles an order-affecting request to `Unknown`
    /// (FBC-0hfl, decision 0090): no ingest sequence the session gives goes unjournaled.
    fn timed_out(&self, stamp: Stamp, rpc: RpcId) {
        if let Some(journal) = &self.journal {
            let record = Record::RpcTimeout { stamp, rpc };
            journal.record(TrafficClass::Safety, stamp.recv_wall, &record);
        }
    }

    /// The context `ctx` given to a call, under `class`, filed under `wall`; `rpc` names an
    /// encode's request.
    fn ctx(&self, class: TrafficClass, wall: WallNs, rpc: Option<RpcId>, ctx: &EncodeCtx) {
        if let Some(journal) = &self.journal {
            let ctx = ctx.clone();
            journal.record(class, wall, &Record::EncodeCtx { rpc, ctx });
        }
    }
}

/// Why a request was not sent, nothing of it written: the codec's reason, the buckets' refusal
/// of its frames, or a dead-man timer's hold on it.
enum Unsent {
    Codec(NotSentReason),
    Budget(Refused),
    /// The gate held it once it was encoded, counted, for this reason (decision 0182 item 5).
    Held(NotSentReason),
    /// Its own request deadline may be longer than its encode's bounds allow (decision 0182
    /// items 5 and 7).
    Outlasts,
}

impl Unsent {
    /// The reason the submitter is told.
    fn reason(&self) -> NotSentReason {
        match self {
            Unsent::Codec(reason) | Unsent::Held(reason) => *reason,
            Unsent::Budget(_) => NotSentReason::RateBudget,
            Unsent::Outlasts => NotSentReason::Unencodable,
        }
    }
}

/// What an encode is held to behind a venue's dead-man timer (decision 0182): the instant its
/// context holds, where the session decided it then (a refresh's start), and the longest its own
/// request deadline may be (a refresh's interval, a place's margin). Neither by default.
#[derive(Copy, Clone, Debug, Default)]
struct Bounds {
    at: Option<At>,
    longest: Option<Duration>,
}

/// A dead-man refresh the session sends ([`ExecSession::refresh_one`]): its timer, the length
/// it asks for, the interval its own deadline may not outlast, and its start.
#[derive(Copy, Clone, Debug)]
struct Refresh {
    timer: DeadManTimer,
    length: Duration,
    interval: Duration,
    now: At,
}

/// Whether `fx`, an encode's effects for request `rpc`, give it a deadline longer than
/// `longest`, on a frame or an HTTP request; never with no `longest`.
fn outlasts(fx: &Effects, rpc: RpcId, longest: Option<Duration>) -> bool {
    let Some(longest) = longest else {
        return false;
    };
    fx.as_slice().iter().any(|effect| match effect {
        Effect::Send {
            rpc: Some(call), ..
        } => call.id == rpc && call.timeout > longest,
        Effect::Http { timeout, .. } => *timeout > longest,
        _ => false,
    })
}

/// How long the venue may hold `cmd`, a place, a batch or an amend, before it can rest: its
/// declared speed bump, unless that holds takers alone and `cmd` can only rest. An order held is on
/// no book, so a cancel or a dead-man timer that acts meanwhile does not reach it, and it comes to
/// rest after them (decision 0190).
fn bumped(cmd: &VenueCommand, caps: &VenueCaps) -> Duration {
    let Some(bump) = caps.matching.speed_bump else {
        return Duration::ZERO;
    };
    let rests = match cmd {
        VenueCommand::Place(order) => order.post_only,
        VenueCommand::PlaceBatch(orders) => orders.iter().all(|order| order.post_only),
        // It does not say whether its order is post-only.
        _ => false,
    };
    if bump.applies_to == SpeedBumpScope::TakersOnly && rests {
        return Duration::ZERO;
    }
    bump.delay
}

/// Whether `cmd` may be carried as one HTTP request (decisions 0081 and 0181 item 1). A place, a
/// batch or an amend only where the venue's protection covers an order whatever connection
/// brought it, as `covered` says ([`covers_any_connection`]); a cancel, a cancel-many or a
/// cancel-all anywhere, since it needs none; the session's own dead-man refresh, an order query
/// and the fee query; never a cancel-on-disconnect arm, which would arm another connection than
/// the session's.
fn over_http(cmd: &VenueCommand, covered: bool) -> bool {
    match cmd {
        VenueCommand::Place(_) | VenueCommand::PlaceBatch(_) | VenueCommand::Amend(_) => covered,
        VenueCommand::Cancel(_)
        | VenueCommand::CancelMany(_)
        | VenueCommand::CancelAll(_)
        | VenueCommand::RefreshDeadMan { .. }
        | VenueCommand::Query(_)
        | VenueCommand::FeeQuery => true,
        VenueCommand::ArmCancelOnDisconnect(_) => false,
    }
}

/// Whether the venue's protection covers an order whatever connection brought it (decision 0181
/// item 1): a dead-man timer's alone. `PerConnection` covers the orders placed on the armed
/// connection, which an HTTP request's never is; `AccountWide` would leave one that arrives after
/// the drop resting until the next accepted arm, and no record admits it.
fn covers_any_connection(caps: &VenueCaps) -> bool {
    let cod = caps.exec.as_ref().map(|e| e.order.cancel_on_disconnect);
    match cod {
        Some(CancelOnDisconnect::DeadMan { .. }) => true,
        None
        | Some(
            CancelOnDisconnect::None
            | CancelOnDisconnect::PerConnection { .. }
            | CancelOnDisconnect::AccountWide { .. },
        ) => false,
    }
}

/// The context for the codec's `call`: exactly the nonces it asks for, reserved from `nonces`
/// (none when it asks for none), or why they could not be (0014 item 1), at `at`, a timer
/// firing's stamp, or else at `clock`'s time once the nonces are reserved, as an encode's is
/// (Reviewer B RB-2pr-3 on PR #115). The context is journaled through `rec` under Normal
/// (decision 0078), filed under `clock`'s time once the nonces are reserved (Codex P2
/// r4214053432 on PR #115).
fn context(
    codec: &dyn ExecCodec,
    nonces: &mut dyn NonceSource,
    rec: &Recorder,
    clock: &IngestClock,
    call: CtxCall,
    at: Option<(MonoNs, WallNs)>,
) -> Result<EncodeCtx, ExecSessionError> {
    let asked = codec.nonces_for(call);
    let (nonces, reserved) = reserve(nonces, asked, rec, || clock.now())?;
    let (mono, wall) = at.unwrap_or(reserved);
    let ctx = EncodeCtx { wall, mono, nonces };
    rec.ctx(TrafficClass::Normal, reserved.1, None, &ctx);
    Ok(ctx)
}

/// Exactly `asked` nonces from `nonces` (none reserved when `asked` is 0) with the time `now`
/// gives once they are reserved, or why not. What the source reserved is journaled through
/// `rec`, filed under that time, even when it is not what was asked for: those values are
/// spent all the same (0006). A source that refuses ([`NonceSource::try_reserve`]) reserved
/// none, so nothing is journaled for it (FBC-3bq4, decision 0114).
fn reserve(
    nonces: &mut dyn NonceSource,
    asked: u16,
    rec: &Recorder,
    now: impl FnOnce() -> (MonoNs, WallNs),
) -> Result<(NonceBlock, (MonoNs, WallNs)), ExecSessionError> {
    let block = match asked {
        0 => NonceBlock::EMPTY,
        n => nonces
            .try_reserve(n)
            .map_err(ExecSessionError::NonceRefused)?,
    };
    let at = now();
    rec.nonces(at.1, &block);
    if block.len() != usize::from(asked) {
        let reserved = block.len();
        return Err(ExecSessionError::Nonces { asked, reserved });
    }
    Ok((block, at))
}

/// Whether `fx`, an encode's effects for request `rpc` of traffic class `class`, may be executed:
/// they carry the request ([`Effects::carry_request`]), every frame goes to the session's own
/// stream `own`, and none asks to reconnect, which would leave a frame of the request unwritten
/// with its outcome unreported (0014 item 3). An HTTP request is admitted only when `http`
/// allows it ([`over_http`]), and then as the request's only effect that goes out: one HTTP
/// request and no frame, so the call to `on_http` for it, or its deadline once its epoch ended,
/// settles the whole request (decisions 0081 and 0181 item 1). Nor does a frame or the HTTP
/// request name a request whose deadline, its timeout from `now`, is past the end of the clock:
/// that request would never come back `Unknown` (PR #87 Reviewer B B9).
fn carries(
    fx: &Effects,
    rpc: RpcId,
    class: fbc_core::TrafficClass,
    own: StreamId,
    http: bool,
    now: Instant,
) -> bool {
    let unbounded = |timeout| now.checked_add(timeout).is_none();
    let refused = |effect: &Effect| match effect {
        Effect::Send { stream, rpc, .. } => {
            *stream != own || rpc.is_some_and(|call| unbounded(call.timeout))
        }
        Effect::Http { timeout, .. } => !http || unbounded(*timeout),
        Effect::Reconnect { .. } => true,
        Effect::Timer { .. } | Effect::RateLimited { .. } => false,
    };
    let effects = fx.as_slice();
    let asks = effects.iter().filter(|e| matches!(e, Effect::Http { .. }));
    let writes = effects.iter().any(|e| matches!(e, Effect::Send { .. }));
    let one_way = match asks.count() {
        0 => true,
        n => n == 1 && !writes,
    };
    one_way && !effects.iter().any(refused) && fx.carry_request(rpc, class)
}

/// Tells `handler` that `queued`, a command that waited and is never encoded, was not sent,
/// `NotSent(Disconnected)`. It is taken over before that, so its drop releases nothing and the
/// report alone settles its orders (decision 0152), and dropped after, so its handles pin the
/// orders it names until the handler has recorded the report (decision 0157 item 3d).
fn report_disconnected<H: ExecHandler>(handler: &mut H, queued: Queued) {
    let Queued { rpc, item, .. } = queued;
    let item = item.take();
    let receipt = Err(NotSentReason::Disconnected);
    handler.on_submitted(SubmitHandle { rpc, receipt });
    drop(item);
}

/// The order-entry session as the core waits to connect: the control's drop, and what still
/// reaches the handler meanwhile (FBC-0ga). A command submitted is taken over and reported
/// `NotSent(Disconnected)` ([`report_disconnected`]), and a request whose deadline falls due is
/// handed to the codec's `on_rpc_timeout`, its events stamped under `key`, the epoch the session
/// waits to open, and the firing journaled at that stamp first (decision 0090); once the control
/// has dropped, the handler is told neither.
/// The other endpoints keep going meanwhile (decision 0115): what wakes one is taken as on an
/// open order connection, what it asks for on the order connection's stream refused and
/// counted, and an error that ends the session left in `fault`, which stops the wait. The
/// consumer's call to drain stops the wait too, at once, abandoning an attempt under way; from
/// then on no deadline is handed on here, and no command reported but what is left of a turn
/// whose own report asked for the drain, since the drain's beginning reports what waits then
/// (decision 0169 items 2 and 5).
struct Between<'a, H> {
    stop: watch::Receiver<()>,
    drain: watch::Receiver<Option<DrainBound>>,
    orders: &'a Shared,
    rpcs: &'a mut Rpcs,
    codec: &'a mut dyn ExecCodec,
    handler: &'a mut H,
    clock: &'a IngestClock,
    rec: &'a Recorder,
    key: ConnKey,
    legs: &'a mut Legs,
    nonces: &'a mut dyn NonceSource,
    caps: &'a VenueCaps,
    ns: Namespace,
    specs: &'a SpecTable,
    decode_errors: &'a mut u64,
    fault: &'a mut Option<ExecSessionError>,
    own: StreamId,
    /// Where the order connection's credential headers come from.
    opening: &'a Opening,
    /// What woke a leg, waiting for `apply`.
    pending: Option<(usize, LegWake)>,
    /// Whether the last change was a leg's: the next wait yields before it polls the legs
    /// again, so the order connection's attempt, dial and deadline, which the core polls only
    /// once this wait is pending, are not starved by a leg's frames that keep arriving.
    after_leg: bool,
}

impl<H: ExecHandler> Between<'_, H> {
    fn stopped(&self) -> bool {
        self.stop.has_changed().is_err()
    }

    fn draining(&self) -> bool {
        self.drain.borrow().is_some()
    }

    /// Leg `woke.0` woke: kept for `apply`, the next wait yielding first.
    fn woke(&mut self, woke: (usize, LegWake)) -> bool {
        (self.pending, self.after_leg) = (Some(woke), true);
        true
    }

    /// Takes what woke a leg while the order connection waits to connect ([`legs::take`]);
    /// false when an error ended the session, left in `fault`.
    async fn take_leg(&mut self, (i, wake): (usize, LegWake)) -> bool {
        let mut feed = Feed {
            codec: &mut *self.codec,
            handler: &mut *self.handler,
            nonces: &mut *self.nonces,
            rec: self.rec,
            clock: self.clock,
            caps: self.caps,
            ns: self.ns,
            specs: self.specs,
            stop: &self.stop,
            drain: &self.drain,
            decode_errors: &mut *self.decode_errors,
            fault: &mut *self.fault,
            rpcs: &mut *self.rpcs,
            orders: self.orders,
            // No on-demand resync is asked while the order connection waits to connect.
            asking: &mut None,
            own: self.own,
            conn: self.key.conn,
        };
        let taken = legs::take(&mut feed, None, self.legs, i, wake).await;
        *self.fault = taken.err();
        self.fault.is_none()
    }
}

impl<H: ExecHandler> Control for Between<'_, H> {
    /// True when there is something to report (at once when it already waits), or a leg woke;
    /// false once the control dropped, the drain was asked or a leg's input ended the session.
    async fn changed(&mut self) -> bool {
        if self.fault.is_some() || self.draining() {
            return false;
        }
        let (due, waiting) = (self.rpcs.next_deadline(), self.orders.waiting());
        let legs = !self.legs.is_empty();
        // What waits is taken after a yield, so a handler that submits again from
        // `on_submitted` cannot hold the task (PR #87 Reviewer B B5).
        tokio::select! {
            biased;
            r = self.stop.changed() => r.is_ok(),
            _ = drain_asked(&mut self.drain) => false,
            () = tokio::task::yield_now(), if waiting => true,
            _ = self.orders.wake.notified(), if !waiting => true,
            _ = sleep_or_never(due) => true,
            woke = next_leg(self.legs, std::mem::take(&mut self.after_leg)), if legs => {
                self.woke(woke)
            }
        }
    }

    async fn apply(&mut self) {
        // A leg's error ends the session with nothing more reported.
        if let Some(woke) = self.pending.take()
            && !self.take_leg(woke).await
        {
            return;
        }
        // Once the drain is asked, its beginning reports what waits, and no deadline is handed
        // on (decision 0169 items 2 and 5).
        if self.draining() {
            return;
        }
        // Only what waited as the turn began: what the handler submits meanwhile is the next
        // turn's.
        let mut turn = self.orders.waiting_now();
        while !self.stopped()
            && let Some(queued) = turn.next().and_then(|()| self.orders.pop())
        {
            report_disconnected(self.handler, queued);
        }
        // Once the control has dropped, the sink hands the handler nothing; once the drain has
        // been asked, as the handler took one of them, the rest are handed on to no codec
        // (decision 0169 item 2).
        for rpc in self.rpcs.take_due(Instant::now()) {
            if self.draining() {
                break;
            }
            let stamp = self.clock.stamp(self.key, None);
            self.rec.timed_out(stamp, rpc);
            let mut sink = Late {
                handler: &mut *self.handler,
                stop: &self.stop,
                stamp,
                clock: self.clock,
            };
            self.codec.on_rpc_timeout(rpc, &mut sink);
        }
    }

    fn login(&self) -> Planned {
        self.opening.plan(&*self.codec)
    }

    /// Told, and one that can never fit then ends the session, as this wait finds next.
    fn login_failed(&mut self, failed: NotLoggedIn) {
        self.handler.on_login_failed(self.key, &failed.failure);
        if failed.never_fits {
            *self.fault = Some(ExecSessionError::LoginNeverFits);
        }
    }
}

/// Resolves once the drain `asked` has been asked, or the control holding it has dropped.
async fn drain_asked(asked: &mut watch::Receiver<Option<DrainBound>>) {
    let _ = asked.wait_for(Option::is_some).await;
}

/// What wakes a leg next ([`Legs::next`]), after a yield when `yield_first`.
async fn next_leg(legs: &mut Legs, yield_first: bool) -> (usize, LegWake) {
    if yield_first {
        tokio::task::yield_now().await;
    }
    legs.next().await
}

/// Hands the events of a deadline that fell due while the session waits to connect to the
/// handler, stamped `stamp`, until the control drops; and those of one a decoder replay finds
/// journaled there (FBC-tgt).
pub(crate) struct Late<'a, H> {
    pub(crate) handler: &'a mut H,
    pub(crate) stop: &'a watch::Receiver<()>,
    pub(crate) stamp: Stamp,
    /// Names the deadline's firing as the input being handled while the handler hears it.
    pub(crate) clock: &'a IngestClock,
}

impl<H: ExecHandler> ExecSink for Late<'_, H> {
    fn push(&mut self, meta: VenueMeta, ev: ExecEvent) {
        if self.stop.has_changed().is_ok() {
            let (stamp, handler) = (self.stamp, &mut *self.handler);
            let env = Envelope::new(stamp, meta, ev);
            self.clock.attributing(stamp, || handler.on_exec(env));
        }
    }
}

/// What an order-entry codec decodes its inputs with: the venue's own caps, which lend the
/// decode scope, the consumer's engine namespace and the spec table (decisions 0014, 0015). Its
/// calls are the one way a frame or an HTTP result reaches the codec, live and in decoder replay
/// (FBC-tgt).
#[derive(Copy, Clone)]
pub(crate) struct Decoding<'a> {
    pub(crate) caps: &'a VenueCaps,
    pub(crate) ns: Namespace,
    pub(crate) specs: &'a SpecTable,
}

impl Decoding<'_> {
    /// Hands `raw`, a frame that came on `stream`, to `codec`'s `on_frame` inside the venue's
    /// decode scope.
    pub(crate) fn frame(
        self,
        codec: &mut dyn ExecCodec,
        stream: StreamId,
        raw: RawFrame<'_>,
        sink: &mut dyn ExecSink,
        fx: &mut Effects,
    ) -> Result<(), DecodeError> {
        dispatch(self.caps, self.ns, |scope| {
            codec.on_frame(stream, raw, scope, self.specs, sink, fx)
        })
    }

    /// Hands `resp`, the result of the HTTP request tagged `tag`, to `codec`'s `on_http` inside
    /// the venue's decode scope.
    pub(crate) fn http(
        self,
        codec: &mut dyn ExecCodec,
        tag: HttpTag,
        resp: Result<HttpResponse<'_>, HttpFailure>,
        sink: &mut dyn ExecSink,
        fx: &mut Effects,
    ) -> Result<(), DecodeError> {
        dispatch(self.caps, self.ns, |scope| {
            codec.on_http(tag, resp, scope, self.specs, sink, fx)
        })
    }
}

/// What the core hands a current epoch's timer firings and HTTP results to: the session's one
/// codec, inside the venue's decode scope for a result, and its handler. Once a timer's nonces
/// were mis-reserved nothing reaches the codec, and the core takes no more inputs. The stop is
/// read where an input is taken, by the session's loop or as a write waits, not again here: an
/// input taken while the control stood is journaled in its open epoch, so it reaches the codec
/// even when the control drops before it is handed on, from another thread or as the codec
/// redacts it, and replay, which feeds an open epoch's inputs, feeds the codec what it was
/// handed live (Codex P1 r4215753453 on PR #115). Its effects are not executed after the stop,
/// nor its events handed on. A Safety write's tick-to-wire reaches the handler (FBC-qfm).
struct Feed<'a> {
    codec: &'a mut dyn ExecCodec,
    /// The consumer's handler, behind `dyn`, so the code that hands it inputs is one function
    /// whatever the handler's type.
    handler: &'a mut dyn ExecHandler,
    nonces: &'a mut dyn NonceSource,
    rec: &'a Recorder,
    clock: &'a IngestClock,
    caps: &'a VenueCaps,
    ns: Namespace,
    specs: &'a SpecTable,
    stop: &'a watch::Receiver<()>,
    /// The consumer's call to drain then stop (decision 0169).
    drain: &'a watch::Receiver<Option<DrainBound>>,
    decode_errors: &'a mut u64,
    fault: &'a mut Option<ExecSessionError>,
    rpcs: &'a mut Rpcs,
    orders: &'a Shared,
    /// The on-demand resync being asked, its context's `mono` and `wall`, until its first read
    /// is journaled (decision 0171 item 3): `None` outside its own effects.
    asking: &'a mut Option<(MonoNs, WallNs)>,
    /// The order connection's stream and connection number: only its events move the session's
    /// readiness (decision 0115).
    own: StreamId,
    conn: u16,
}

impl Feed<'_> {
    /// Whether an input may still reach the codec: no timer's nonces were mis-reserved.
    fn live(&self) -> bool {
        self.fault.is_none()
    }

    /// Whether the session's drain has been asked (decision 0169).
    fn draining(&self) -> bool {
        self.drain.borrow().is_some()
    }
}

impl EpochInputs for Feed<'_> {
    fn redact_inbound(&self, input: Inbound<'_>) -> InboundSpans {
        self.codec.redact_inbound(input)
    }

    /// Calls `on_timer` with exactly the nonces it asks for and the firing's time; a source
    /// that reserves another count calls nothing and ends the session.
    fn ring(&mut self, _: &mut Epochs, stamp: Stamp, tag: TimerTag, fx: &mut Effects) {
        if !self.live() {
            return;
        }
        let call = CtxCall::Timer(tag);
        let at = Some((stamp.recv_mono, stamp.recv_wall));
        let (rec, clock) = (self.rec, self.clock);
        match context(&*self.codec, &mut *self.nonces, rec, clock, call, at) {
            Ok(ctx) => self.codec.on_timer(tag, &ctx, fx),
            Err(e) => *self.fault = Some(e),
        }
    }

    /// Hands a current epoch's HTTP result to the codec's `on_http`, inside the venue's decode
    /// scope. A result of an order-entry request clears its deadline first, whatever the codec
    /// then pushes: `on_http` reports that request's outcome, `Unknown` included, which answers
    /// no request, so `on_rpc_timeout` must not report it again (Codex 4212123422 on PR #109,
    /// decisions 0081 and 0181 item 4). A dead-man refresh whose result the codec read no final
    /// answer in is settled after that call as at its deadline, which is gone: it would otherwise
    /// stay in flight for good, its market never refreshed again (decision 0182 item 7).
    fn answer(&mut self, epochs: &mut Epochs, stamp: Stamp, done: Answered, fx: &mut Effects) {
        if !self.live() {
            return;
        }
        if let Some(rpc) = done.rpc {
            self.rpcs.answered(rpc);
        }
        let mut sink = Sink {
            handler: &mut *self.handler,
            epochs,
            stop: self.stop,
            stamp,
            rpcs: &mut *self.rpcs,
            orders: self.orders,
            own: self.own,
            conn: self.conn,
        };
        let decoding = Decoding {
            caps: self.caps,
            ns: self.ns,
            specs: self.specs,
        };
        let codec = &mut *self.codec;
        let decoded = with_response(&done.result, |resp| {
            decoding.http(codec, done.tag, resp, &mut sink, fx)
        });
        if let Some(rpc) = done.rpc {
            self.orders.gate.borrow_mut().http_done(rpc);
        }
        if decoded.is_err() {
            *self.decode_errors += 1;
            self.handler.on_decode_error(stamp.conn);
        }
    }

    /// Handed to the handler as the write completes (FBC-qfm).
    fn on_tick_to_wire(&mut self, sample: TickToWire) {
        self.handler.on_tick_to_wire(sample);
    }

    fn sent_rpc(&mut self, call: RpcCall) {
        self.rpcs.sent(call, Instant::now());
    }

    fn asked_rpc(&mut self, call: RpcCall, key: ConnKey) {
        self.rpcs.asked(call, key, Instant::now());
    }

    /// A timer's mis-reserved nonces end the session before another effect is executed.
    fn halted(&self) -> bool {
        self.fault.is_some()
    }

    /// The on-demand resync being asked, if one is, is told asked as its first read is
    /// journaled, before that read is written or started, unless the session has stopped
    /// (decision 0171 items 3 and 7). The handler so hears it before any input the read's
    /// write lets in, as decoder replay hands it at the record after its context (item 8).
    /// Only that resync's own effects find it set.
    fn journaled_read(&mut self) {
        if let Some((at, wall)) = self.asking.take()
            && self.stop.has_changed().is_ok()
        {
            self.handler.on_resync(OnDemandResync::Asked { at, wall });
        }
    }
}

/// Stamps each pushed event with its input's stamp and hands it to the handler at once (0014
/// item 2); an event of an ended epoch, one pushed after the control dropped included, is
/// dropped and counted. An event that answers a request clears its deadline (FBC-0ga), and the
/// codec's report of the session's own stream says whether its epoch is authenticated. Only an
/// event of an input of the order connection, connection `conn`, authenticates its epoch; one
/// of another endpoint's input counts for the order connection's authenticated epoch, if one
/// is, as the answer to its arm, the end of its resync or what it shows of the orders held
/// unprotected (decisions 0058, 0080, 0115).
struct Sink<'a> {
    handler: &'a mut dyn ExecHandler,
    epochs: &'a mut Epochs,
    stop: &'a watch::Receiver<()>,
    stamp: Stamp,
    rpcs: &'a mut Rpcs,
    orders: &'a Shared,
    own: StreamId,
    conn: u16,
}

impl ExecSink for Sink<'_> {
    fn push(&mut self, meta: VenueMeta, ev: ExecEvent) {
        // A provisional acceptance of the arm answers nothing yet: the venue may still reject
        // it, so its deadline stands (PR #90 Reviewer A A2).
        if let Some(rpc) = ev.answers()
            && !self.orders.gate.borrow().provisional_arm(&ev)
        {
            self.rpcs.answered(rpc);
        }
        if self.stop.has_changed().is_err() {
            self.epochs.drop_ended(Input::Event);
        } else if let Ok(Admit::Current) = self.epochs.admit(Input::Event, self.stamp.conn) {
            let stop = self.stop;
            let order = OrderConn {
                stream: self.own,
                conn: self.conn,
            };
            let stopped = || stop.has_changed().is_err();
            hand_on(
                self.orders,
                &mut *self.handler,
                order,
                self.stamp,
                (meta, ev),
                &stopped,
            );
        }
    }
}

/// The order connection of a session: its stream and connection number, whose inputs' events
/// alone authenticate its epochs (decisions 0058, 0115).
#[derive(Copy, Clone)]
pub(crate) struct OrderConn {
    pub(crate) stream: StreamId,
    pub(crate) conn: u16,
}

/// Hands event `ev`, pushed for the input stamped `stamp` on the current epoch of its
/// connection, to `handler` as an order-entry session does, moving what the event moves in
/// `orders`: the order connection's own input's report of its stream says whether that epoch is
/// authenticated; the answer to its arm, the end of its resync and what the event shows of the
/// orders resting from an earlier epoch count for that epoch (another endpoint's event for the
/// order connection's authenticated epoch, if one is) as the handler is handed it; the handler
/// hears it with its input named as being handled (decision 0100); and an epoch it makes
/// placing with orders unprotected has them told, once, unless `stopped` says the control
/// dropped as the handler took it (decisions 0053, 0058, 0080, 0115). One function for the live
/// session and its decoder replay (FBC-tgt), so the replay's handler is handed events as the
/// live one was.
pub(crate) fn hand_on(
    orders: &Shared,
    handler: &mut dyn ExecHandler,
    order: OrderConn,
    stamp: Stamp,
    (meta, ev): (VenueMeta, ExecEvent),
    stopped: &dyn Fn() -> bool,
) {
    // The order connection's epoch the event counts for: its own input's, whose report of the
    // order stream says whether that epoch is authenticated; another endpoint's counts for the
    // order connection's authenticated epoch, if one is, and readies nothing itself (decision
    // 0115).
    let epoch = if stamp.conn.conn == order.conn {
        let epoch = stamp.conn.epoch;
        if let ExecEvent::Conn { stream, state } = &ev
            && *stream == order.stream
        {
            let authenticated = *state == ConnState::Authenticated;
            orders.set_ready(authenticated.then_some(epoch));
            if authenticated {
                orders.gate.borrow_mut().authenticated(epoch);
            }
        }
        Some(epoch)
    } else {
        orders.ready()
    };
    if let Some(epoch) = epoch {
        // The arm's answer and the resync's end count as the handler is handed the event, so
        // the handler hearing the one that opens the epoch sees places taken (PR #90 Reviewer B
        // B1). What it submits then still goes out only once it has returned, so after fbc-oms
        // has applied the ResyncEnd.
        let settled = orders.gate.borrow().settles(epoch, &ev);
        if let Some(settled) = settled {
            orders.gate.borrow_mut().settle(epoch, settled);
        }
        // What the event shows of the orders resting from an earlier epoch counts as it is
        // handed over too (FBC-nvxn).
        orders.gate.borrow_mut().observe(epoch, &ev);
    }
    // While the handler hears the event, what it submits is attributed to its input (decision
    // 0100).
    let clock = orders.clock();
    clock.attributing(stamp, || handler.on_exec(Envelope::new(stamp, meta, ev)));
    // The epoch just became placing with orders unprotected: the handler is told them once,
    // unless it stopped the session as it took the event.
    let notice = epoch.and_then(|epoch| orders.gate.borrow_mut().notice(epoch));
    if let Some(unprotected) = notice
        && !stopped()
    {
        clock.attributing(stamp, || handler.on_unprotected(&unprotected));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use fbc_core::{
        ConfigError, HttpMethod, HttpRequest, OpKind, RateCharge, RpcCall, WireSlice, WireUrl,
    };

    /// What a dead-man timer's bounds read (decision 0182 items 5 and 7): the deadline the
    /// effects give the request itself, on its frame or its HTTP request; one exactly the bound,
    /// another request's, an effect with none, or no bound is never too long.
    #[test]
    fn a_requests_own_deadline_is_held_to_its_bound_on_a_frame_or_an_http_request() {
        let (bound, over) = (Duration::from_secs(5), Duration::from_secs(6));
        let charge = RateCharge::one(OpKind::Place, None);
        let frame = |id: u64, timeout: Duration| Effect::Send {
            stream: StreamId(1),
            frame: WireSlice::plain(Vec::new()),
            rpc: Some(RpcCall {
                id: RpcId(id),
                timeout,
            }),
            class: TrafficClass::Normal,
            charge,
        };
        let http = |timeout: Duration| Effect::Http {
            tag: HttpTag(1),
            req: HttpRequest {
                method: HttpMethod::Get,
                url: WireUrl::plain("http://127.0.0.1:1/".to_owned()),
                headers: Vec::new(),
                body: WireSlice::plain(Vec::new()),
            },
            rpc: Some(RpcId(1)),
            timeout,
            class: TrafficClass::Normal,
            charge,
        };
        let timer = Effect::Timer {
            tag: TimerTag(1),
            after: over,
        };
        for (effect, longest, want) in [
            (frame(1, over), Some(bound), true),
            (frame(1, bound), Some(bound), false),
            (frame(2, over), Some(bound), false),
            (frame(1, over), None, false),
            (http(over), Some(bound), true),
            (http(bound), Some(bound), false),
            (timer, Some(bound), false),
        ] {
            let mut fx = Effects::new();
            let shown = format!("{effect:?} {longest:?}");
            fx.push(effect);
            assert_eq!(outlasts(&fx, RpcId(1), longest), want, "{shown}");
        }
    }

    #[test]
    fn an_exec_session_error_reads_as_its_cause() {
        let config = ConfigError::Missing("toy.url");
        let cases = [
            (
                ExecSessionError::from(SessionError::Config(config)),
                "venue configuration refused: missing configuration key toy.url",
            ),
            (
                ExecSessionError::Venue(VenueError::NoDiscovery),
                "the venue adapter discovers no instruments",
            ),
            (ExecSessionError::NoOrderEntry, "the venue takes no orders"),
            (
                ExecSessionError::CancelOnDisconnect(CancelOnDisconnect::None),
                "the venue declares cancel-on-disconnect None; a session places orders only \
                 behind supported protection",
            ),
            (
                ExecSessionError::CancelOnDisconnect(CancelOnDisconnect::PerConnection {
                    rearm_on_reconnect: false,
                    covers_open_orders: false,
                    offers_disarm: true,
                }),
                "the venue declares cancel-on-disconnect PerConnection; a session places orders \
                 only behind supported protection",
            ),
            (
                ExecSessionError::CancelOnDisconnect(CancelOnDisconnect::AccountWide {
                    offers_disarm: false,
                }),
                "the venue declares cancel-on-disconnect AccountWide; a session places orders \
                 only behind supported protection",
            ),
            (
                ExecSessionError::CancelOnDisconnect(CancelOnDisconnect::DeadMan {
                    scope: fbc_core::DeadManScope::Instrument,
                    min_ttl: std::time::Duration::from_secs(1),
                    max_ttl: std::time::Duration::from_secs(2),
                }),
                "the venue declares cancel-on-disconnect DeadMan; a session places orders only \
                 behind supported protection",
            ),
            (
                ExecSessionError::DeadMan(DeadManRefusal::NoAuthority),
                "a dead-man timer needs the consumer's explicit authority for its markets, or \
                 for the account",
            ),
            (
                ExecSessionError::RefreshOutlastsInterval,
                "a dead-man refresh's request deadline may be longer than the refresh interval",
            ),
            (
                ExecSessionError::RefreshNeverFits,
                "the frames a dead-man refresh asks for weigh more than the buckets ever admit",
            ),
            (
                ExecSessionError::AccountWideCodAuthority,
                "account-wide cancel-on-disconnect requires explicit authority for this account",
            ),
            (
                ExecSessionError::ResyncNeverFits,
                "the frames the resync asks for weigh more together than the buckets ever admit",
            ),
            (
                ExecSessionError::ArmNeverFits,
                "the frames the cancel-on-disconnect arm asks for weigh more than the buckets ever \
                 admit",
            ),
            (ExecSessionError::Ended, "the session has run; it runs once"),
            (
                ExecSessionError::OpenNeverFits,
                "the frames on_open asks for weigh more together than the buckets ever admit",
            ),
            (
                ExecSessionError::LoginNeverFits,
                "an opening and the login before it weigh more together than the buckets ever \
                 admit",
            ),
            (
                ExecSessionError::Endpoints(2),
                "the venue planned 2 order-entry connections; a session drives at least one, and \
                 exactly one over an in-process stream",
            ),
            (
                ExecSessionError::SharedStream(StreamId(2)),
                "the venue planned two order-entry connections on stream 2",
            ),
            (
                ExecSessionError::Nonces {
                    asked: 2,
                    reserved: 1,
                },
                "the nonce source reserved 1 nonces when 2 were asked for",
            ),
            (
                ExecSessionError::NonceRefused(NonceRefused::Exhausted),
                "the nonce source refused a reservation: no nonce is left below u64::MAX",
            ),
        ];
        for (err, text) in cases {
            assert_eq!(err.to_string(), text);
        }
        let epoch = ExecSessionError::from(EpochError::Exhausted { conn: 3 });
        assert_eq!(epoch.to_string(), "connection 3 has no epoch left to open");
    }

    /// Decision 0081: an encode may carry its request as exactly one HTTP request, with no frame
    /// beside it and a deadline the clock can hold, and only where the command allows it.
    #[test]
    fn an_encode_carries_its_request_as_one_http_request_only_where_allowed() {
        use fbc_core::{HttpMethod, HttpRequest, HttpTag, OpKind, RateCharge, WireSlice, WireUrl};
        use std::time::Duration;
        let (rpc, own, class) = (RpcId(7), StreamId(1), TrafficClass::Safety);
        let charge = RateCharge::one(OpKind::Query, None);
        let http = |timeout| Effect::Http {
            tag: HttpTag(7),
            req: HttpRequest {
                method: HttpMethod::Get,
                url: WireUrl::plain("http://127.0.0.1:9/orders"),
                headers: Vec::new(),
                body: WireSlice::plain(Vec::new()),
            },
            rpc: Some(rpc),
            timeout,
            class,
            charge,
        };
        let frame = Effect::Send {
            stream: own,
            frame: WireSlice::plain(b"query".to_vec()),
            rpc: Some(RpcCall {
                id: rpc,
                timeout: Duration::from_secs(5),
            }),
            class,
            charge,
        };
        let timer = Effect::Timer {
            tag: TimerTag(1),
            after: Duration::from_secs(1),
        };
        let fx = |effects: &[Effect]| {
            let mut fx = Effects::new();
            effects.iter().cloned().for_each(|e| fx.push(e));
            fx
        };
        let now = Instant::now();
        let carried =
            |effects: &[Effect], allowed| carries(&fx(effects), rpc, class, own, allowed, now);
        let five = Duration::from_secs(5);
        assert!(carried(&[http(five), timer.clone()], true));
        assert!(!carried(&[http(five)], false));
        assert!(!carried(&[http(five), http(five)], true));
        assert!(!carried(&[frame.clone(), http(five)], true));
        assert!(!carried(&[http(Duration::MAX)], true));
        assert!(carried(&[frame.clone(), timer], false));
        // A reconnect would leave the request's outcome unreported.
        let reconnect = Effect::Reconnect {
            stream: own,
            reason: "test",
        };
        assert!(!carried(&[frame, reconnect], false));
    }

    /// Where no scheduler polls the task, here outside tokio, a drain's yield is one `yield_now`,
    /// the first as any later one: it gives the thread up once, so a drain with its budget spent
    /// does not spin there, and is over at the task's next poll (FBC-0imh).
    #[test]
    fn a_drains_yield_gives_the_thread_up_once_where_no_driver_turn_can_be_waited_for() {
        let mut waited = false;
        for _ in 0..2 {
            let mut yielded = std::pin::pin!(drain_yield(&mut waited));
            assert_eq!(yielded.as_mut().now_or_never(), None);
            assert_eq!(yielded.now_or_never(), Some(()));
        }
        assert!(waited);
    }

    #[test]
    fn an_exec_handler_by_default_ignores_a_tick_to_wire() {
        let mut seen = Vec::new();
        let mut handler = |env: Envelope<ExecEvent>| seen.push(env.stamp.ingest_seq);
        let clock = IngestClock::new();
        let frame = clock.stamp(ConnKey { conn: 1, epoch: 0 }, Some(KernelRxNs(1_000)));
        handler.on_tick_to_wire(TickToWire {
            stream: StreamId(1),
            frame,
            nanos: 250,
        });
        assert!(seen.is_empty());
    }

    #[test]
    fn an_exec_handler_by_default_ignores_why_an_epoch_ended() {
        let mut seen = Vec::new();
        let mut handler = |env: Envelope<ExecEvent>| seen.push(env.stamp.ingest_seq);
        tell_end(
            &mut handler,
            ConnKey { conn: 1, epoch: 0 },
            &EndCause::Stopped,
        );
        assert!(seen.is_empty());
    }

    #[test]
    fn an_exec_handler_by_default_ignores_an_on_demand_resyncs_report() {
        let mut seen = Vec::new();
        let mut handler = |env: Envelope<ExecEvent>| seen.push(env.stamp.ingest_seq);
        handler.on_resync(OnDemandResync::Asked {
            at: MonoNs(1_000),
            wall: WallNs(2_000),
        });
        handler.on_resync(OnDemandResync::Unwritten);
        assert!(seen.is_empty());
    }
}
