//! The one generic runtime (decision 0002): the only code in this workspace that opens a
//! network connection, so the SOCKS5 proxy the consumer configures applies to all of them.
//!
//! So far it is the connector and the two protocols on it, plain (FBC-2ds) or TLS (FBC-27a):
//!
//! - [`ProxyConfig`], supplied by the consumer: [`ProxyConfig::Direct`] or
//!   [`ProxyConfig::Socks5`] with a host and port. There is no default and no proxy address in
//!   code.
//! - [`Connector`], which opens TCP directly or through a SOCKS5 CONNECT (RFC 1928, the
//!   no-authentication method only). The CONNECT names a target host by name (address type
//!   DOMAINNAME), so the proxy resolves it, as `socks5h` does, and the process never resolves a
//!   venue host itself; an IP literal goes as an IP address.
//! - TLS for `wss://` and `https://` over the stream that connector opened, so the proxy applies
//!   to encrypted traffic too: rustls with the aws-lc-rs provider, trusting webpki-roots plus any
//!   anchor the consumer adds ([`Connector::add_trust_anchor`]), with hostname verification
//!   always on and the target's host name as the server name (SNI); see [`Transport`].
//! - A WebSocket client for `ws://` and `wss://` URLs ([`Connector::websocket`], [`ws`]) and an
//!   HTTP/1.1 call for `http://` and `https://` URLs ([`Connector::http`], [`http`]), both over
//!   that connector; an HTTP call reads at most the response-body bytes its caller allows.
//!
//! Every failure is a [`NetError`] that names the [`Step`] that failed and never quotes a
//! URL, so a URL's user information or query cannot reach a log through it (0014 item 8).
//!
//! The logic of reconnects (FBC-5pt) has no socket, so every case of it is a
//! unit test:
//!
//! - [`Epochs`] numbers the lives of one stream's connection (a close or a reconnect opens
//!   the next epoch) and drops, counting per [`Input`], a frame, timer firing, HTTP result or
//!   event of an older epoch, so a dead connection's late arrivals never reach the current
//!   codec.
//! - [`Reconciler`] yields, for one stream, only the difference between the subscriptions
//!   wanted and those the current epoch has sent ([`SubscribeCall`]): an active subscription
//!   is never sent twice, a new epoch subscribes the desired set once, and one that could not
//!   be sent stays pending until it is.
//!
//! [`MdSession`] drives one market-data endpoint of a venue's plan over these (FBC-ku8): a fresh
//! codec per epoch, events stamped into envelopes and handed to the consumer's [`MdHandler`] in
//! ingest order, the codec's effects executed, and reconnects paced by the consumer's
//! [`ReconnectPacing`] (decision 0023). The HTTP requests a codec asks for run with their
//! timeouts and come back only to the epoch that asked, and a poll endpoint opens no connection
//! (FBC-klr, decision 0027). [`MdVenue`] runs a venue's endpoints as
//! [`VenueFactory::plan_md`](fbc_core::VenueFactory::plan_md) spreads the desired subscriptions
//! over them, opening, keeping and closing endpoints as the plan changes. With a [`Journal`]
//! set on either, every session records what crosses the shard boundary into the consumer's
//! [`fbc_journal::JournalSink`], each record under the traffic class of what it records, and
//! never waits on it (FBC-f3w, decision 0006). [`MdReplay`] feeds one session's journal back
//! to the venue's current decoders through the same calls, with the recorded stamps, so a
//! recorded day rebuilds the same envelopes (decoder replay, FBC-3kz, design §10.1); the caller
//! supplies the configuration and spec table the session ran with.
//!
//! [`MdBooks`] keeps one book per (instrument, book channel) from the events a session hands on,
//! routing each book event by its `BookId`, and exposes each instrument's configured trading
//! book ([`TradingBooks`]); [`BookKeeper`] is the [`MdHandler`] that feeds it and then the
//! consumer's [`BookHandler`] (FBC-nij).
//!
//! A [`RateLimiter`] keeps a bucket per declared rate limit and scope key, charged by each
//! frame's, HTTP request's and connection attempt's rate charge, with a [`SafetyReserve`] that
//! normal traffic stops at, and counts refusals and a venue's 429 and 418 by scope (FBC-bel,
//! decision 0030); every session charges it before it writes, asks or connects.
//!
//! Every connection reads through a [`Tcp`] stream that, on Linux, turns on `SO_TIMESTAMPNS` and
//! keeps the kernel receive time of what it reads, beneath TLS and WebSocket, so each frame's
//! stamp carries its `kernel_rx`; a session reports each Safety-class write attributed to a
//! frame with one as a [`TickToWire`], to its handler (FBC-2y3, decision 0031). An order-entry
//! session reports its own the same way, to [`ExecHandler::on_tick_to_wire`], a protective
//! cancel the market-data handler of the same shard submits while handling a frame measured
//! from that frame's `kernel_rx` (FBC-qfm, decision 0100). Elsewhere `kernel_rx` is `None` and
//! nothing is reported.
//!
//! A socket endpoint stays alive by itself (FBC-djl, decision 0033): its codec's keepalive goes
//! out at the declared interval, its connection rotates to the next epoch the consumer's
//! [`Liveness`] margin before the venue's `max_conn_lifetime`, and a stream that hears nothing
//! within the consumer's silence window is reported stale and reconnected under a new epoch.
//! Each connection of an order-entry session ends its epoch as a drop when it hears nothing
//! within the consumer's silence window, and rotates before a lifetime the venue declares for
//! order entry (`ExecCaps::max_conn_lifetime`), sending the cancels waiting first (FBC-ai32,
//! decision 0160).
//!
//! A session's socket write waits on a peer that stopped reading for at most the consumer's
//! [`WriteStall`] window, then ends the epoch as a drop and reconnects through the pacing; the
//! session's timers fire meanwhile (FBC-ha3, decision 0036).
//!
//! A session keeps the connections of its HTTP requests for the next ones, as many and as long as
//! the consumer's [`HttpKeep`] says (FBC-yfc7, decision 0191): a request takes an idle one, charged
//! for no new connection, or opens another, and goes to a second connection only when the kept one
//! had closed with no byte of it written.
//!
//! [`ExecSession`] drives one account's order-entry connection as
//! [`VenueFactory::plan_exec`](fbc_core::VenueFactory::plan_exec) plans it (FBC-oaz, decision
//! 0053): one [`ExecCodec`](fbc_core::ExecCodec) for the session's life, its `on_open` called on
//! each new epoch with exactly the nonces it asks for, frames decoded inside the venue's decode
//! scope, every event stamped and handed to the consumer's [`ExecHandler`] inline, and reconnects
//! paced by the consumer's [`ReconnectPacing`]. An endpoint whose handshake a login fills logs in
//! before each opening, within the attempt (decision 0195), and [`ExecHandler::on_login_failed`]
//! is told a [`LoginFailure`] when one fails. It takes a venue whose cancel-on-disconnect
//! is per connection (0058), or an account-wide venue only with explicit account-bound
//! authority (0121), and arms it and resyncs before it places or amends. Behind a venue's
//! dead-man timer, for each instrument (decision 0182) or for the account (0196), it takes the
//! consumer's [`DeadManSettings`] and [`DeadManAuthority`], sends no arm, refreshes each market it
//! names, or the account's one timer under the account's lease, from its own turn once the epoch's
//! resync has ended, places on none until every first refresh is accepted, holds a timer's market,
//! or every market where it is the account's, from the margin before its protection's end and ends
//! the epoch when one ends. Why each connection epoch ended is told right before its end
//! ([`ExecHandler::on_epoch_cause`], [`EndCause`]; FBC-dmlw), live only.
//! With a [`Journal`] set it records what crosses its boundary (FBC-2pr, decision 0078), and
//! [`ExecReplay`] feeds that journal back to one codec of its venue through the same calls, with
//! the recorded stamps and the contexts and nonces the journal holds, so a recorded session
//! rebuilds the same execution events (FBC-tgt); the caller supplies what the session ran with
//! and the commands the consumer submitted, and hands the replayed handler the replay's control
//! where the session's went. A journal it replays holds one order-entry session's records. Its
//! exact replay ([`ExecReplay::exact`], FBC-qwq, decisions 0006 and 0142), when its
//! configuration asks for it, compares every frame and HTTP request the codec asks for with
//! those the journal holds, outside their redaction spans, signatures included, and excludes
//! what a `Degraded` span may explain ([`ExactReport`]).
//!
//! [`ShardHost`] is the shard host (FBC-ct0, decisions 0002, 0100): one loop over a shard's
//! sessions, run as its [`Member`]s on one task of a current-thread runtime, that drains every
//! input they have ready, journals a `Cycle` record, runs the consumer's [`Decide`] pass and
//! submits the [`Ladder`] it decides one command at a time, polling every session between two, so
//! a command a handler submits meanwhile goes ahead of the ladder's remaining ones and waits for
//! at most the one in progress.
//!
//! [`ExecSession::in_process`] runs an order-entry session over an [`InProcessStream`] in place
//! of the venue's planned WebSocket (FBC-6mf, decision 0104): no socket opens, and the stream's
//! [`OrderEntryPeer`] (SimVenue's, in `fbc-sim`) receives the frames the codec writes and,
//! through a [`PeerFeed`] in front of the consumer's market-data handler, the shard's envelopes
//! in ingest order, and answers with frames the session reads at their due instants, stamped and
//! journaled like any other.
//!
//! [`ConsumerInputs`] carries the consumer's own inputs into the shard (FBC-hvqi, decision
//! 0103): a bounded ring its other threads push operator commands and reloads into, which
//! refuses and counts a push when full and never blocks, and the timers its handlers arm
//! ([`ConsumerTimers`]). Each input and each firing is stamped with the shard's next ingest
//! sequence, journaled as an input consumer record and then handed to the consumer's
//! [`InputHandler`]; decoder replay hands them back at the same ingest positions and arms no
//! live timer.
//!
//! Not here yet: client certificates and certificate pinning.
//! Apart from a codec's HTTP request (its own timeout) and a session's connection attempts and
//! socket writes (the consumer's attempt deadline and write-stall window), no call here has a
//! deadline of its own; the caller bounds one with its own timer.

mod auth;
mod books;
mod bounds;
mod connector;
mod dead_man;
mod drain_bound;
mod driver_turn;
mod end_cause;
mod epoch;
mod error;
mod exact;
mod exec_gate;
mod exec_orders;
mod exec_replay;
mod exec_session;
pub mod http;
mod http_keep;
mod in_process;
mod inputs;
mod journal;
mod last_check;
mod liveness;
mod md_venue;
mod nonce;
mod pacing;
mod random_nonce;
mod ratelimit;
mod reconcile;
mod replay;
mod resync_deadline;
mod session;
mod session_core;
mod shard;
mod socks5;
mod stall;
mod target;
mod tcp;
mod tls;
mod transport;
pub mod ws;

/// The conformance toy, whose decode scope builds the venue ids the unit tests need. Its path
/// goes through `tests/`, as the integration tests' include of it does, so the coverage report
/// leaves it out as it leaves theirs (the toy is measured in fbc-conformance).
#[cfg(test)]
#[path = "../tests/../../fbc-conformance/src/toy/mod.rs"]
#[allow(dead_code, unused_imports)]
mod toy;

// Decision 0079: a build that links this crate never has the log facade's TRACE level, since
// tungstenite writes each frame, the auth frame's session token included, at TRACE. This crate
// sets `max_level_debug`, but in a build without debug assertions `log` takes a consumer's
// `release_max_level_*` first, so `release_max_level_trace` anywhere in the build would bring
// TRACE back in release; that build fails here instead.
const _: () = assert!(
    (log::STATIC_MAX_LEVEL as usize) <= (log::LevelFilter::Debug as usize),
    "decision 0079: TRACE must stay compiled out of the log facade in every build that links \
     fbc-runtime (tungstenite logs each frame, the session token included, at TRACE); remove \
     log's release_max_level_trace feature from this build"
);

pub use auth::{LoginFailure, LoginStep};
pub use books::{BookHandler, BookKeeper, MdBooks, TradingBookConflict, TradingBooks};
pub use bounds::{BoundError, InFlight, ReservedBound};
pub use connector::{Connector, ProxyConfig};
pub use dead_man::{DeadManAuthority, DeadManRefusal, DeadManSettings};
pub use drain_bound::{DrainBound, DrainBoundError};
pub use end_cause::{EndCause, VenueClose};
pub use epoch::{Admit, EpochError, Epochs, Input};
pub use error::{Cause, NetError, Step};
pub use exact::{ExactReport, OutboundDiff};
pub use exec_orders::{ExecOrders, ResyncRefusal, RpcIds, SubmitRefusal};
pub use exec_replay::{ExecReplay, ExecReplayConfig, ExecReplayCounters};
pub use exec_session::{
    AccountWideCodAuthority, ExecControl, ExecCounters, ExecHandler, ExecSession,
    ExecSessionConfig, ExecSessionError, OnDemandResync,
};
pub use http_keep::{HttpKeep, HttpKeepError};
pub use in_process::{InProcessStream, OrderEntryPeer, PeerFeed};
pub use inputs::{
    ArmRefusal, ConsumerInput, ConsumerInputs, ConsumerInputsConfig, ConsumerTimers, InputCounters,
    InputHandler, InputRefusal, InputSender, InputsError, MAX_INPUT_CAPACITY,
};
pub use journal::Journal;
pub use liveness::{Liveness, LivenessError};
pub use md_venue::{MdVenue, MdVenueConfig, MdVenueControl, PlanError};
pub use nonce::{
    JournalGap, LeaseFile, LeaseStore, NonceLease, NonceStartError, SystemWallClock, WallClock,
    WallClockNonces, last_nonce,
};
pub use pacing::{PacingError, ReconnectPacing};
pub use random_nonce::{OsRandomness, RandomNonces, Randomness, RandomnessFailed};
pub use ratelimit::{
    BucketKey, Charged, RateCounts, RateError, RateLimiter, RateUserKey, Refused, Request,
    SafetyReserve, ScopeCounts,
};
pub use reconcile::{ReconcileError, Reconciler, SubscribeCall};
pub use replay::{
    ClosedLoop, MdReplay, MdReplayConfig, MdReplayCounters, ReplayError, ReplayFailure,
};
pub use resync_deadline::{ResyncDeadline, ResyncDeadlineError};
pub use session::{
    MdControl, MdCounters, MdHandler, MdSession, MdSessionConfig, Outbox, SessionError,
};
pub use session_core::{IngestClock, TickToWire};
pub use shard::{
    Changed, Decide, Ladder, LadderSubmission, LadderWithdrawal, Member, ShardError, ShardHost,
    Unsubmitted,
};
pub use stall::{WriteStall, WriteStallError};
pub use tcp::Tcp;
pub use transport::Transport;
