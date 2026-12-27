//! Decoder replay of an order-entry session (FBC-tgt; decisions 0006, 0014, 0053, 0056, 0057,
//! 0078, 0081, 0090): an [`ExecSession`](crate::ExecSession)'s journal fed back to a fresh codec
//! of its venue through the same calls the live session made, as [`MdReplay`](crate::MdReplay)'s
//! decoder replay does for market data (not closed-loop), so a recorded session rebuilds the
//! same execution events.
//!
//! An [`ExecReplay`] takes the records of one session in journal order, with no socket, no
//! clock and no nonce source: those of its order connection, connection number `conn`, and of
//! endpoint `i` of the venue's plan, `conn + i` (decision 0115). As live, one codec serves every
//! epoch, built once from the caller's credentials ([`VenueFactory::exec_codec`]), since it holds
//! the account's state across reconnects (0053):
//!
//! - an `Opened` control record begins an epoch of its endpoint, and the context the journal
//!   holds next is `on_open`'s: the codec's `on_open` is called with that endpoint's stream and
//!   the context as journaled, the nonces reserved for it and the time it was given (0014 item 1,
//!   0078); `Closed` ends the epoch, and the handler is told it ended
//!   ([`ExecHandler::on_epoch_end`]), as live, an epoch closed whose opening the journal lost
//!   included; an `Opened` while its endpoint's epoch is still open (its `Closed` was dropped)
//!   ends that one first;
//! - each inbound frame and HTTP result of an open epoch goes to the codec with its recorded
//!   stamp, inside the venue's decode scope with the consumer's engine namespace (0015); a codec
//!   timer's firing calls `on_timer` with the context the journal holds next, which carries the
//!   firing's stamp for its time (0056); one of an epoch that is not open (it ended, or the
//!   journal lost its opening) reaches no codec and is counted stale, as live a late arrival is,
//!   and so does an input the live session took as its control dropped, which it journaled after
//!   the epoch's `Closed` (0078 item 4). A ping, pong or close frame reached no codec live
//!   (0041), so its record reaches none here;
//! - a request deadline's firing (0090) calls `on_rpc_timeout` at its recorded stamp: on the
//!   order connection's open epoch as the connected session does, the request failing that
//!   epoch's arm when it is the arm, or the epoch when it is a timer's first dead-man refresh on
//!   it (decision 0182 item 8), and otherwise, the session waiting to reconnect then, as the
//!   waiting session does; an epoch the session ended at its resync deadline (FBC-nwpr) ends at
//!   its `Closed`, as every drop does, since that firing called no codec and took no stamp, so the
//!   journal holds no record of it and the replay is given no deadline;
//! - a context journaled with no request id that follows no opening and no timer firing is the
//!   resync's, asked on the order connection's open epoch (0058, 0138 item 3): an on-demand
//!   resync's when that epoch places then, as the gate the replay moves says (decision 0171 item
//!   8), and the epoch's own otherwise. For an on-demand one the handler is told
//!   [`OnDemandResync::Asked`](crate::OnDemandResync::Asked) with the context's `mono` and `wall`
//!   where the record straight after its context is a frame written or an HTTP request asked on
//!   that epoch with no request id: live, the session journals nothing between an ask's context and
//!   its first read, and tells the handler `Asked` as it journals that read. Any other record there
//!   (the next context, a `Closed`, another connection's record, a write carrying a request id or
//!   of another epoch, or a `Degraded` marker) hands
//!   [`OnDemandResync::Unwritten`](crate::OnDemandResync::Unwritten) and ends the request, as live
//!   where the buckets refused its reads or none was journaled. Across a gap the replay may hand
//!   otherwise than live: where the sink dropped the first read, live having told `Asked`, the
//!   record there is the gap's marker or a Safety record the sink kept from its reserve ahead of
//!   it, and the replay hands `Unwritten` unless that record is a later read of the ask, exact
//!   replay excluding or matching that read as the marker explains it (decision 0142 item 8); where
//!   the sink dropped the context, the replay asks no resync and hands neither; where it dropped a
//!   timer's firing or an endpoint's `Opened` and kept the context after it, on an epoch that
//!   places, the replay takes that context for an on-demand resync's and hands a report live never
//!   told; and where it kept such a firing or opening, dropped that call's context, and the next
//!   context it kept is an ask's, with no input, `Opened` or `Closed` of its own connections
//!   between, the replay makes that call with the ask's context, asks no resync and hands neither.
//!   Each is handed before that record is taken, and neither once the replay's control has dropped
//!   ([`ExecHandler::on_resync`]). Where a stop overtook the ask, live told nothing, and the replay
//!   hands what that record says. One with a request id an encode's (0057): the session's own
//!   cancel-on-disconnect arm where the session sends it, its epoch authenticated with the arm due,
//!   as the gate the live session runs says, built from the same caps; otherwise a command the
//!   consumer submitted, which the journal does not hold (it holds its context, nonces and outbound
//!   bytes), so the caller supplies it by request id ([`ExecReplay::set_commands`], decision 0138),
//!   and a context whose command it does not supply calls nothing and is counted
//!   ([`ExecReplayCounters::unsupplied`]): what answers that request may then decode otherwise than
//!   live. The arm counts as sent, so that its answer settles its epoch's arm as live, only where
//!   the record after its context is its frame written on that epoch: live, the session journals
//!   the frame as it writes it, straight after the context, and writes none of an arm whose effects
//!   do not carry it or the buckets refused, which fails the epoch's arm (0058, 0073, 0081); an arm
//!   the codec refused fails it at once, as live. Behind a venue's dead-man timer, which takes no
//!   arm, a context whose command the caller does not supply is the session's own refresh of the
//!   timer whose refresh is due at the context's instant, as the gate says, the live session
//!   giving a refresh's context the instant it found it due; it counts as sent, its start that
//!   instant, only where the record after its context is its frame written, or its HTTP request
//!   asked, on that epoch (decision 0181), and one not sent leaves the earlier end standing,
//!   failing the epoch when it was its timer's first (decision 0182 item 8); one asked over HTTP
//!   whose result, found by its request's tag, the codec read no final answer in is unanswered
//!   then, as live (decision 0181 item 4). The caller gives the dead-man settings and authority
//!   the session ran with ([`ExecReplayConfig::dead_man`]);
//! - every event the codec pushes is stamped with its input's stamp and handed to the consumer's
//!   [`ExecHandler`] through the function the live session hands it through: the order
//!   connection's authentication, the arm's answer, the resync's end and what the event shows of
//!   the orders resting from an earlier epoch count as live, and those orders are told once
//!   ([`ExecHandler::on_unprotected`]) where the live session told them; a frame or result the
//!   codec cannot decode is counted and the handler told ([`ExecHandler::on_decode_error`]);
//! - [`ExecReplay::new`] gives a control, as [`ExecSession::new`](crate::ExecSession::new) does,
//!   which the caller hands the replayed handler where the session's went: a handler that drops
//!   it, as it dropped its session's, part-way through an input included, is handed no event the
//!   codec pushes after (each counted, [`ExecReplayCounters::stopped`]) and not told the
//!   unprotected orders with the event it dropped it on, as live (0053). The replay still feeds
//!   the codec what the journal holds after, as live the inputs taken before the stop reached it.
//!   Its [`drain_then_stop`](crate::ExecControl::drain_then_stop) does nothing: a live drain's
//!   inputs are journaled before each epoch's `Closed`, and the replay feeds them as any
//!   (decision 0169 item 8).
//!
//! Effects the codec asks for are not executed, and the outbound frames, write results, HTTP
//! requests, nonce records and what became of each submission are outputs, not fed to anything
//! nor handed to the handler ([`ExecHandler::on_submitted`] and
//! [`ExecHandler::on_tick_to_wire`] are not called). Exact replay (FBC-qwq, decisions 0006 and
//! 0142), when the configuration asks for it ([`ExecReplayConfig::compare_outbound`]), compares
//! each frame and HTTP request the codec asks for with the outbound frames and HTTP requests the
//! journal holds of the session, outside their redaction spans, signatures included
//! ([`ExecReplay::exact`]; [`ExactReport`] says how). A consumer's own record
//! (decision 0101) is passed over. Records the sink dropped leave a `Degraded` marker, counted as
//! a gap: a replay across one is not exact, and a call whose context it dropped (an `on_open` or
//! `on_timer`, whose contexts go under Normal) is not made and is counted
//! ([`ExecReplayCounters::lost_contexts`]).
//!
//! What the journal does not say, the replay cannot reproduce:
//!
//! - No record says why an epoch ended, so the replay tells each end as live and its cause never
//!   ([`ExecHandler::on_epoch_cause`] is not called; FBC-a733). A handler that acts on a cause
//!   acts otherwise here.
//! - A context record names no connection, so a journal replayed must hold the records of one
//!   order-entry session only: the replay takes every context in the journal as its session's,
//!   and another session's would call its codec otherwise than live. A request another
//!   connection's records name (an outbound frame or an HTTP request with a request id, which
//!   only order entry sends) is counted ([`ExecReplayCounters::foreign_requests`]) as the sign of
//!   one. Market-data sessions journal no context.
//! - Where a stop the replayed handler does not make came is not journaled (FBC-s4bg): one from
//!   another thread, or from a handler the replay does not call there (another session's, or
//!   this one's `on_submitted`), part-way through an input, whose events pushed after it the
//!   live session handed nobody while the input, taken before, is journaled in the open epoch;
//!   and one that came while the session waiting to reconnect handed on what fell due, as it
//!   reported a command not sent included, before a request deadline it still took and
//!   journaled but whose events it handed nobody (0090 item 2). A replay whose control stands
//!   hands those events on.
//! - The order connection's epoch ends, live, as its connection does, a little before the
//!   session journals its `Closed`: an input another endpoint brings in between, while the
//!   session still executes what that endpoint asked for (0115), is handed on with no
//!   authenticated epoch to count for. The replay ends the epoch at its `Closed`, so it counts
//!   such an input's events for the epoch, as the arm's answer, the resync's end or what they
//!   show of the orders held unprotected.
//!
//! The caller supplies what the session ran with: the [`VenueConfig`], the credentials its codec
//! is built from, its engine namespace, the [`SpecTable`], its connection number and, behind a
//! venue's dead-man timer, its [`DeadManSettings`] and [`DeadManAuthority`]. A venue the live
//! session would refuse (no order entry, no endpoint, a cancel-on-disconnect protection it takes
//! none of), or dead-man settings or an authority it would (but for the authority's account, a
//! replay naming none), is refused here with the session's own error.

use std::rc::Rc;

use fbc_core::{
    ConnKey, DeadManTimer, Effects, EncodeCtx, ExecCodec, ExecEvent, ExecSink, HttpFailure,
    HttpTag, MonoNs, Namespace, PathStamps, RawFrame, RpcId, Secrets, SpecTable, Stamp, StreamId,
    TimerTag, VenueCaps, VenueCommand, VenueConfig, VenueFactory, VenueMeta, WallNs,
};
use fbc_journal::{ControlEvent, HttpResponseRec, JournalError, Marker, Opcode, Record};
use tokio::sync::watch;

use crate::dead_man::{self, DeadManAuthority, DeadManSettings};
use crate::exact::{Exact, ExactReport};
use crate::exec_gate::At;
use crate::exec_orders::Shared;
use crate::exec_session::{
    Decoding, ExecControl, ExecHandler, ExecSessionError, Late, OnDemandResync, OrderConn,
    gate_flags, hand_on,
};
use crate::replay::{ReplayError, with_response};
use crate::session::SessionError;
use crate::session_core::IngestClock;

/// What a replay needs, all from the consumer: what the session ran with.
pub struct ExecReplayConfig {
    pub venue: &'static dyn VenueFactory,
    pub cfg: VenueConfig,
    /// The credentials the codec is built from, as the session's was.
    pub creds: Secrets,
    /// The engine namespace the session decoded under (decision 0015).
    pub ns: Namespace,
    pub specs: SpecTable,
    /// The session's connection number, its order connection's: endpoint `i` of the venue's
    /// plan is `conn + i`, and records of every other connection are skipped.
    pub conn: u16,
    /// Whether the replay compares what the codec asks for with the outbound frames and HTTP
    /// requests the journal holds (exact replay, decisions 0006 and 0142, FBC-qwq;
    /// [`ExecReplay::exact`]). The comparison keeps each difference it finds, the journal's
    /// record and the replay's, to the end, but for those a `Degraded` marker excludes, and what
    /// the codec asked for until it is matched or settled, so a replay that only rebuilds the
    /// session's events, a decoder replay supplying no commands for one, leaves it off and keeps
    /// nothing of them.
    pub compare_outbound: bool,
    /// The dead-man settings the session ran with, where the venue's protection is a dead-man
    /// timer (decision 0182 item 3), and refused as the session refuses them.
    pub dead_man: Option<DeadManSettings>,
    /// The dead-man authority the session ran with: its markets, in its order, are the ones the
    /// replay refreshes (decision 0182 item 12), or, for the whole account, the ones it takes
    /// places on (decision 0196 item 6). Its account is not checked, a replay naming none, and a
    /// replay takes no lease.
    pub dead_man_authority: Option<DeadManAuthority>,
}

/// What a replay counted.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug, Default)]
pub struct ExecReplayCounters {
    /// Epochs opened, of every endpoint.
    pub epochs: u64,
    /// Inbound frames fed to the codec.
    pub frames: u64,
    /// HTTP results fed to the codec.
    pub http: u64,
    /// Codec timers fired into `on_timer`.
    pub timers: u64,
    /// Request deadlines fired into `on_rpc_timeout`.
    pub deadlines: u64,
    /// Resyncs asked of the codec, on-demand ones included.
    pub resyncs: u64,
    /// On-demand resyncs asked of the codec (decision 0171 item 8), those whose reads the live
    /// session left unwritten included.
    pub on_demand_resyncs: u64,
    /// Calls of the codec's `encode`, the session's own arms and dead-man refreshes included,
    /// whether the codec encoded the command or refused it.
    pub encodes: u64,
    /// Encode contexts of a request whose command the caller did not supply: no encode was made.
    pub unsupplied: u64,
    /// Calls the live session made whose context the journal does not hold (an `on_open` or an
    /// `on_timer`): not made.
    pub lost_contexts: u64,
    /// Contexts of a resync or an encode while the order connection had no open epoch, which
    /// no live session gives: no call was made.
    pub unplaced: u64,
    /// Inputs of an epoch that was not open, which reached no codec.
    pub stale: u64,
    /// Frames and results the codec could not decode.
    pub decode_errors: u64,
    /// Events the codec pushed once the replay's control had dropped: handed to no one, as live
    /// (decision 0053).
    pub stopped: u64,
    /// Outbound frames and HTTP requests naming a request id on a connection that is not this
    /// session's: another order-entry session's, whose contexts the journal does not tell from
    /// this one's, so the replay is not of one session.
    pub foreign_requests: u64,
    /// `Degraded` markers: places where the journal dropped records.
    pub gaps: u64,
}

/// The call the context the journal holds next was given to.
enum Call {
    /// `on_open` of endpoint `endpoint`'s epoch `key`.
    Open { endpoint: usize, key: ConnKey },
    /// `on_timer` of the timer tagged `tag`, of epoch `key`.
    Timer { key: ConnKey, tag: TimerTag },
}

/// A dead-man refresh the replay's codec encoded (decision 0182 item 8): its epoch, timer,
/// request and start, the instant its context holds.
#[derive(Copy, Clone, Debug)]
struct Refreshing {
    key: ConnKey,
    timer: DeadManTimer,
    rpc: RpcId,
    at: At,
}

/// Where a replay finds a consumer's command by its request id.
type Commands = Box<dyn FnMut(RpcId) -> Option<VenueCommand>>;

/// One order-entry session's journal, replayed through one codec of its venue into a handler.
pub struct ExecReplay<H> {
    codec: Box<dyn ExecCodec>,
    caps: VenueCaps,
    ns: Namespace,
    specs: SpecTable,
    /// The order connection's connection number.
    conn: u16,
    /// Each planned endpoint's stream, by its place in the plan.
    streams: Vec<StreamId>,
    /// Each endpoint's open epoch.
    open: Vec<Option<ConnKey>>,
    /// The call the context the journal holds next was given to, if it was one of the calls
    /// matched by their place: an `on_open` or an `on_timer`.
    next: Option<Call>,
    /// The session's own arm the codec just encoded, with the epoch it was encoded on, until the
    /// next record says whether the session wrote it.
    arm: Option<(ConnKey, RpcId)>,
    /// The session's own dead-man refresh the codec just encoded, with the epoch, the timer and
    /// the start it was encoded with, until the next record says whether the session wrote it
    /// (decision 0182 item 8).
    refresh: Option<Refreshing>,
    /// The dead-man refreshes the journal shows asked over HTTP on an open epoch, each with the
    /// tag its result names it by, until that result is fed (decision 0181 item 4).
    http_refreshes: Vec<(ConnKey, HttpTag, RpcId)>,
    /// The on-demand resync the codec was just asked, with the epoch it was asked on and its
    /// context's `mono` and `wall`, until the next record says whether the session journaled a
    /// read of it (decision 0171 item 8).
    on_demand: Option<(ConnKey, MonoNs, WallNs)>,
    /// The readiness and gate the events move, as the live session's do.
    orders: Rc<Shared>,
    /// The drop of the control [`ExecReplay::new`] gave.
    stop: watch::Receiver<()>,
    commands: Option<Commands>,
    counters: ExecReplayCounters,
    /// The comparison of what the codec asks for with what the journal holds, when the caller
    /// asked for it (FBC-qwq).
    exact: Option<Exact>,
    handler: H,
}

/// The sink the events of an input stamped `$stamp` go through ([`Deliver`]), `$connected`
/// when the order connection's epoch is open, built from the replay's fields other than its
/// codec, so the codec can be called beside it.
macro_rules! deliver {
    ($s:ident, $stamp:expr, $connected:expr) => {
        Deliver {
            orders: &$s.orders,
            handler: &mut $s.handler,
            order: OrderConn {
                stream: $s.streams[0],
                conn: $s.conn,
            },
            stamp: $stamp,
            connected: $connected,
            stop: &$s.stop,
            stopped: &mut $s.counters.stopped,
        }
    };
}

impl<H: ExecHandler> ExecReplay<H> {
    /// A replay of `config`'s session, handing events to `handler`, and its control: the
    /// handler is handed nothing more once it drops, as the session's handler once the session's
    /// dropped; its drain does nothing (decision 0169 item 8). Refused, with the session's own
    /// error, for a venue whose order entry the session would refuse.
    pub fn new(
        config: ExecReplayConfig,
        handler: H,
    ) -> Result<(ExecReplay<H>, ExecControl), ExecSessionError> {
        let ExecReplayConfig {
            venue,
            cfg,
            creds,
            ns,
            specs,
            conn,
            compare_outbound,
            dead_man,
            dead_man_authority,
        } = config;
        let caps = venue.caps(&cfg).map_err(SessionError::Config)?;
        let exec = caps.exec.as_ref().ok_or(ExecSessionError::NoOrderEntry)?;
        let (rearm, covers_open, one_id) =
            gate_flags(&exec.order).map_err(ExecSessionError::CancelOnDisconnect)?;
        let (authority, listed) = (dead_man_authority.as_ref(), |id| specs.get(id).is_some());
        let dead_man = dead_man::plan(
            venue.id(),
            exec.order.cancel_on_disconnect,
            exec.order.nonce_scope,
            dead_man,
            authority,
            None,
            listed,
        )
        .map_err(ExecSessionError::DeadMan)?;
        let plan = venue.plan_exec(&cfg).map_err(ExecSessionError::Venue)?;
        if plan.is_empty() {
            return Err(ExecSessionError::Endpoints(0));
        }
        let codec = venue.exec_codec(&cfg, creds);
        let codec = codec.ok_or(ExecSessionError::NoOrderEntry)?;
        let codec = codec.map_err(ExecSessionError::Venue)?;
        let streams: Vec<StreamId> = plan.iter().map(|ep| ep.stream).collect();
        // Its drain does nothing: the journal holds what the live session drained, before
        // each epoch's `Closed`, and decoder replay needs no call of its own (decision 0169
        // item 8).
        let (control, stop, _drain) = ExecControl::pair();
        let orders = Shared::replaying(rearm, covers_open, one_id, IngestClock::new());
        if let Some(plan) = dead_man {
            orders.set_dead_man(plan);
        }
        let replay = ExecReplay {
            codec,
            caps,
            ns,
            specs,
            conn,
            open: vec![None; streams.len()],
            streams,
            next: None,
            arm: None,
            refresh: None,
            http_refreshes: Vec::new(),
            on_demand: None,
            orders,
            stop,
            commands: None,
            counters: ExecReplayCounters::default(),
            exact: compare_outbound.then(Exact::default),
            handler,
        };
        Ok((replay, control))
    }

    /// Supplies each command the consumer submitted by the request id it was given: an encode
    /// context of a request that is not the session's own arm is encoded with the command
    /// `commands` returns for its id, and with none is counted and encodes nothing (decision
    /// 0138). Behind a venue's dead-man timer it is asked too for the request id of each refresh
    /// the session sent of its own, which the journal does not tell from a consumer's request, and
    /// must return `None` for it: the replay then encodes the refresh (decision 0182 item 8).
    pub fn set_commands(&mut self, commands: impl FnMut(RpcId) -> Option<VenueCommand> + 'static) {
        self.commands = Some(Box::new(commands));
    }

    pub fn counters(&self) -> ExecReplayCounters {
        self.counters
    }

    /// What exact replay found so far (decisions 0006 and 0142, FBC-qwq): each outbound frame and
    /// HTTP request the journal holds of the session compared with the ones the codec asked for,
    /// outside their redaction spans, what the codec asked for and the journal holds none of
    /// counted unwritten, and what a `Degraded` span may explain counted excluded. `None` unless
    /// the configuration asked for the comparison ([`ExecReplayConfig::compare_outbound`]).
    pub fn exact(&self) -> Option<ExactReport> {
        self.exact.as_ref().map(Exact::report)
    }

    /// Feeds every record of `records` in order ([`ExecReplay::feed`]): a whole journal, as
    /// [`JournalReader`](fbc_journal::JournalReader) reads it, stopping at the first record it
    /// could not read. Exact replay's count of records is the sink's only when they are one
    /// sink's from its first ([`ExactReport`]).
    pub fn run(
        &mut self,
        records: impl IntoIterator<Item = Result<Record, JournalError>>,
    ) -> Result<(), ReplayError> {
        for record in records {
            self.feed(&record.map_err(ReplayError::Journal)?)?;
        }
        Ok(())
    }

    /// Feeds one record; records of other connections and outputs are skipped. A text frame
    /// whose bytes are not UTF-8, which no session journals, is refused.
    pub fn feed(&mut self, record: &Record) -> Result<(), ReplayError> {
        if let Some(exact) = &mut self.exact {
            exact.read(record);
        }
        if let Some(arm) = self.arm.take() {
            self.written(arm, record);
        }
        if let Some(refresh) = self.refresh.take() {
            self.refresh_written(refresh, record);
        }
        if let Some(asked) = self.on_demand.take() {
            self.read_written(asked, record);
        }
        match record {
            Record::Marker(Marker::Degraded { .. }) => self.counters.gaps += 1,
            Record::Control { ev, .. } => self.control(ev),
            Record::EncodeCtx { rpc, ctx } => self.context(*rpc, ctx),
            Record::Inbound {
                stamp,
                opcode,
                bytes,
                ..
            } => {
                if let Some(endpoint) = self.endpoint(stamp.conn) {
                    let raw = match opcode {
                        Opcode::Text => {
                            RawFrame::Text(std::str::from_utf8(&bytes.0).map_err(|_| {
                                ReplayError::NotUtf8 {
                                    ingest_seq: stamp.ingest_seq,
                                }
                            })?)
                        }
                        Opcode::Binary => RawFrame::Binary(&bytes.0),
                    };
                    self.input();
                    self.frame(endpoint, *stamp, raw);
                }
            }
            Record::HttpResult { stamp, tag, result } => {
                if let Some(endpoint) = self.endpoint(stamp.conn) {
                    self.input();
                    self.http(endpoint, *stamp, *tag, result);
                }
            }
            Record::Timer { stamp, tag } => {
                if let Some(endpoint) = self.endpoint(stamp.conn) {
                    self.input();
                    if self.current(endpoint, stamp.conn) {
                        let (key, tag) = (stamp.conn, *tag);
                        self.next = Some(Call::Timer { key, tag });
                    } else {
                        self.counters.stale += 1;
                    }
                }
            }
            // A deadline is the order connection's: the session stamps it under the epoch it is
            // in or waits to open (0090).
            Record::RpcTimeout { stamp, rpc } if stamp.conn.conn == self.conn => {
                self.input();
                self.deadline(*stamp, *rpc);
            }
            // A ping, pong or close reached no codec live (0041).
            Record::InboundControl { stamp, .. } if self.endpoint(stamp.conn).is_some() => {
                self.input();
            }
            // What the session wrote and asked for, compared with what the codec asked for.
            Record::Outbound {
                conn,
                rpc,
                opcode,
                frame,
                ..
            } if self.endpoint(*conn).is_some() => {
                if let Some(exact) = &mut self.exact {
                    let (at, conn, rpc, opcode) = (MonoNs(0), *conn, *rpc, *opcode);
                    let frame = frame.clone();
                    let wire = Record::Outbound {
                        at,
                        conn,
                        rpc,
                        opcode,
                        frame,
                    };
                    exact.journaled(conn, wire, record);
                }
            }
            Record::HttpRequest {
                conn,
                tag,
                rpc,
                req,
                ..
            } if self.endpoint(*conn).is_some() => {
                if let Some(exact) = &mut self.exact {
                    let (at, conn, tag, rpc, req) = (MonoNs(0), *conn, *tag, *rpc, req.clone());
                    let wire = Record::HttpRequest {
                        at,
                        conn,
                        tag,
                        rpc,
                        req,
                    };
                    exact.journaled(conn, wire, record);
                }
            }
            // Only order entry names a request (0057, 0081): another connection's is another
            // order-entry session's.
            Record::Outbound {
                conn, rpc: Some(_), ..
            }
            | Record::HttpRequest {
                conn, rpc: Some(_), ..
            } if self.endpoint(*conn).is_none() => self.counters.foreign_requests += 1,
            _ => {}
        }
        Ok(())
    }

    /// The place in the plan of the endpoint whose connection `key` names, if it is one of
    /// this session's.
    fn endpoint(&self, key: ConnKey) -> Option<usize> {
        let at = usize::from(key.conn.checked_sub(self.conn)?);
        (at < self.streams.len()).then_some(at)
    }

    /// Whether `key` is the open epoch of endpoint `endpoint`.
    fn current(&self, endpoint: usize, key: ConnKey) -> bool {
        self.open[endpoint] == Some(key)
    }

    /// An input of this session's comes: a call that waited for its context never got it, the
    /// journal having dropped it.
    fn input(&mut self) {
        if self.next.take().is_some() {
            self.counters.lost_contexts += 1;
        }
    }

    /// The arm request `rpc`, encoded on epoch `key`, was sent where `record`, the one after
    /// its context, is its frame written on that epoch; otherwise the session wrote nothing of
    /// it, and its epoch's arm failed (decisions 0058, 0073).
    fn written(&mut self, (key, rpc): (ConnKey, RpcId), record: &Record) {
        let written = matches!(
            record,
            Record::Outbound { conn, rpc: Some(id), .. } if *conn == key && *id == rpc
        );
        let mut gate = self.orders.gate.borrow_mut();
        if written {
            gate.arm_sent(key.epoch, rpc);
        } else {
            gate.arm_not_sent(key.epoch);
        }
    }

    /// The dead-man refresh `refresh` was sent where `record`, the one after its context, is its
    /// frame written, or its HTTP request asked (decision 0181), on its epoch; otherwise the
    /// session wrote nothing of it, which leaves the earlier end standing and fails the epoch
    /// when it was its timer's first (decision 0182 items 4 and 7). A request its last check
    /// then kept from being written was sent as far as this says: its result, journaled, is what
    /// the codec answers it from, as live.
    fn refresh_written(&mut self, refresh: Refreshing, record: &Record) {
        let Refreshing {
            key,
            timer,
            rpc,
            at,
        } = refresh;
        let written = matches!(
            record,
            Record::Outbound { conn, rpc: Some(id), .. }
            | Record::HttpRequest { conn, rpc: Some(id), .. }
                if *conn == key && *id == rpc
        );
        if let Record::HttpRequest { tag, .. } = record
            && written
        {
            self.http_refreshes.push((key, *tag, rpc));
        }
        let mut gate = self.orders.gate.borrow_mut();
        if written {
            gate.refresh_sent(key.epoch, timer, rpc, at);
        } else {
            gate.refresh_not_sent(key.epoch, timer);
        }
    }

    /// The on-demand resync asked on epoch `key` with a context of `at` and `wall` had a read
    /// journaled where `record`, the one straight after its context, is a frame written or an HTTP
    /// request asked on that epoch with no request id: its first, live telling the handler `Asked`
    /// as it journaled it unless a stop came as it did, when live told nothing; or, across a gap
    /// that dropped the first, a later one the sink kept from its reserve, live having told
    /// `Asked`. Otherwise no read of it lies there: the buckets refused its reads, the codec asked
    /// none or a reconnect came first, and live ended it, telling `Unwritten`; a stop or the
    /// session's failure overtook it, live telling nothing; or the sink dropped its first read,
    /// live having told `Asked` and gone on, and the gap's `Degraded` marker or another Safety
    /// record the sink kept from its reserve lies there, so the replay alone ends it. Across a gap
    /// that dropped a timer's firing (a Normal record) or an endpoint's `Opened` (a Safety one),
    /// the context may instead be that call's, live having asked no resync and told nothing, and
    /// either report is one live never told. The handler is told `Asked` or `Unwritten` as `record`
    /// says, unless the replay's control has dropped (decision 0171 item 8).
    fn read_written(&mut self, (key, at, wall): (ConnKey, MonoNs, WallNs), record: &Record) {
        let written = matches!(
            record,
            Record::Outbound { conn, rpc: None, .. } | Record::HttpRequest { conn, rpc: None, .. }
                if *conn == key
        );
        let report = if written {
            OnDemandResync::Asked { at, wall }
        } else {
            self.orders.gate.borrow_mut().on_demand_unwritten(key.epoch);
            OnDemandResync::Unwritten
        };
        if self.stop.has_changed().is_ok() {
            self.handler.on_resync(report);
        }
    }

    fn control(&mut self, ev: &ControlEvent) {
        match ev {
            ControlEvent::Opened(key) => {
                if let Some(endpoint) = self.endpoint(*key) {
                    self.input();
                    // An opening with no close before it (the close was dropped) ends the open
                    // epoch first.
                    if let Some(open) = self.open[endpoint] {
                        self.end(endpoint, open);
                    }
                    self.open[endpoint] = Some(*key);
                    self.next = Some(Call::Open {
                        endpoint,
                        key: *key,
                    });
                    self.counters.epochs += 1;
                }
            }
            ControlEvent::Closed(key) => {
                if let Some(endpoint) = self.endpoint(*key) {
                    // A call that waited for its context then was never made live: the session
                    // stopped or failed first.
                    self.next = None;
                    self.end(endpoint, *key);
                }
            }
            ControlEvent::Subscribe { .. } => {}
        }
    }

    /// Ends epoch `key` of endpoint `endpoint`, the open one or not, and tells the handler, as
    /// live: the order connection's ends its readiness.
    fn end(&mut self, endpoint: usize, key: ConnKey) {
        self.http_refreshes.retain(|(asked, ..)| *asked != key);
        if self.current(endpoint, key) {
            self.open[endpoint] = None;
            if endpoint == 0 {
                self.orders.set_ready(None);
            }
        }
        if let Some(exact) = &mut self.exact {
            exact.ended(key);
        }
        self.handler.on_epoch_end(key);
    }

    /// The context `ctx` the session gave a call: an encode's with its request id `rpc`, the
    /// call that waited for it, or a resync's: an on-demand one's when the order connection's
    /// open epoch places, and the epoch's own otherwise (decision 0171 item 8).
    fn context(&mut self, rpc: Option<RpcId>, ctx: &EncodeCtx) {
        let mut fx = Effects::new();
        match (rpc, self.next.take()) {
            (None, Some(Call::Open { endpoint, key })) => {
                self.codec.on_open(self.streams[endpoint], ctx, &mut fx);
                self.asked(&mut fx, key);
            }
            (None, Some(Call::Timer { key, tag })) => {
                self.codec.on_timer(tag, ctx, &mut fx);
                self.asked(&mut fx, key);
                self.counters.timers += 1;
            }
            (None, None) => match self.open[0] {
                Some(key) if self.places(key) => self.on_demand(ctx, key),
                _ => self.resync(ctx),
            },
            (Some(rpc), waited) => {
                self.counters.lost_contexts += u64::from(waited.is_some());
                self.encode(rpc, ctx);
            }
        }
    }

    /// The codec's resync, asked with `ctx` on the order connection's open epoch.
    fn resync(&mut self, ctx: &EncodeCtx) {
        let Some(key) = self.open[0] else {
            self.counters.unplaced += 1;
            return;
        };
        let mut fx = Effects::new();
        self.codec.resync(ctx, &mut fx);
        self.asked(&mut fx, key);
        self.orders.gate.borrow_mut().resync_asked(key.epoch);
        self.counters.resyncs += 1;
    }

    /// Whether the order connection's epoch `key` places: authenticated, its arm accepted and
    /// its own resync ended, as the gate the replay moves says.
    fn places(&self, key: ConnKey) -> bool {
        self.orders.ready() == Some(key.epoch) && self.orders.gate.borrow().placing(key.epoch)
    }

    /// The codec's resync, asked with `ctx` on the order connection's epoch `key`, which
    /// places: an on-demand one, whose write the next record says (decision 0171 item 8).
    fn on_demand(&mut self, ctx: &EncodeCtx, key: ConnKey) {
        let mut fx = Effects::new();
        self.codec.resync(ctx, &mut fx);
        self.asked(&mut fx, key);
        self.orders.gate.borrow_mut().on_demand_asked(key.epoch);
        self.counters.resyncs += 1;
        self.counters.on_demand_resyncs += 1;
        self.on_demand = Some((key, ctx.mono, ctx.wall));
    }

    /// Encodes request `rpc` with `ctx` on the order connection's open epoch: the session's own
    /// arm where it sends one, as its gate says, or the consumer's command the caller supplies,
    /// or else, behind a dead-man timer, the session's own refresh of the timer whose refresh
    /// is due at the context's instant, as its gate says: the live session gives a refresh's
    /// context the instant it found it due (decision 0182 item 8).
    fn encode(&mut self, rpc: RpcId, ctx: &EncodeCtx) {
        let Some(key) = self.open[0] else {
            self.counters.unplaced += 1;
            return;
        };
        let epoch = key.epoch;
        let ready = self.orders.ready() == Some(epoch);
        let arm = ready && self.orders.gate.borrow().arm_due(epoch);
        let mut refresh = None;
        let cmd = if arm {
            Some(VenueCommand::ArmCancelOnDisconnect(true))
        } else {
            let supplied = self.commands.as_mut().and_then(|commands| commands(rpc));
            supplied.or_else(|| {
                let at = (ctx.mono, ctx.wall);
                let gate = self.orders.gate.borrow();
                let timer = gate.refresh_due(epoch, at).filter(|_| ready)?;
                let ttl = gate.refresh_length()?;
                refresh = Some(Refreshing {
                    key,
                    timer,
                    rpc,
                    at,
                });
                Some(VenueCommand::RefreshDeadMan { timer, ttl })
            })
        };
        let Some(cmd) = cmd else {
            self.counters.unsupplied += 1;
            return;
        };
        if let Some(r) = &refresh {
            self.orders
                .gate
                .borrow_mut()
                .refresh_tried(epoch, r.timer, r.at);
        }
        let mut t = PathStamps::off();
        let mut fx = Effects::new();
        let encoded = self
            .codec
            .encode(&cmd, rpc, &self.specs, ctx, &mut t, &mut fx);
        self.asked(&mut fx, key);
        self.counters.encodes += 1;
        if arm {
            // Whether the session wrote an arm the codec encoded, the next record says.
            match encoded {
                Ok(_) => self.arm = Some((key, rpc)),
                Err(_) => self.orders.gate.borrow_mut().arm_not_sent(epoch),
            }
        } else if let Some(r) = refresh {
            // So for a refresh (decision 0182 item 8).
            match encoded {
                Ok(_) => self.refresh = Some(r),
                Err(_) => {
                    let mut gate = self.orders.gate.borrow_mut();
                    gate.refresh_not_sent(epoch, r.timer);
                }
            }
        }
    }

    /// Hands `raw`, a frame of endpoint `endpoint` stamped `stamp`, to the codec when its epoch
    /// is open.
    fn frame(&mut self, endpoint: usize, stamp: Stamp, raw: RawFrame<'_>) {
        if !self.current(endpoint, stamp.conn) {
            self.counters.stale += 1;
            return;
        }
        let decoding = Decoding {
            caps: &self.caps,
            ns: self.ns,
            specs: &self.specs,
        };
        let stream = self.streams[endpoint];
        let mut sink = deliver!(self, stamp, true);
        let mut fx = Effects::new();
        let fed = decoding.frame(&mut *self.codec, stream, raw, &mut sink, &mut fx);
        self.asked(&mut fx, stamp.conn);
        self.counters.frames += 1;
        self.decoded(stamp, fed.is_ok());
    }

    /// Hands the result of the HTTP request tagged `tag`, of endpoint `endpoint` and stamped
    /// `stamp`, to the codec when its epoch is open.
    fn http(
        &mut self,
        endpoint: usize,
        stamp: Stamp,
        tag: HttpTag,
        result: &Result<HttpResponseRec, HttpFailure>,
    ) {
        if !self.current(endpoint, stamp.conn) {
            self.counters.stale += 1;
            return;
        }
        let decoding = Decoding {
            caps: &self.caps,
            ns: self.ns,
            specs: &self.specs,
        };
        let mut sink = deliver!(self, stamp, true);
        let codec = &mut *self.codec;
        let mut fx = Effects::new();
        let fed = match result {
            Ok(rec) => with_response(rec, |resp| {
                decoding.http(codec, tag, Ok(resp), &mut sink, &mut fx)
            }),
            Err(e) => decoding.http(codec, tag, Err(*e), &mut sink, &mut fx),
        };
        // A refresh the codec read no final answer of is settled as live settles it.
        let asked = |(key, t, _): &(ConnKey, HttpTag, RpcId)| (*key, *t) == (stamp.conn, tag);
        if let Some(at) = self.http_refreshes.iter().position(asked) {
            let (_, _, rpc) = self.http_refreshes.remove(at);
            self.orders.gate.borrow_mut().http_done(rpc);
        }
        self.asked(&mut fx, stamp.conn);
        self.counters.http += 1;
        self.decoded(stamp, fed.is_ok());
    }

    /// What a call on epoch `origin` asked for, `fx`, to compare with what the journal holds.
    fn asked(&mut self, fx: &mut Effects, origin: ConnKey) {
        if let Some(exact) = &mut self.exact {
            exact.asked(fx, origin, &self.streams, &self.open);
        }
    }

    /// Counts a frame or result the codec could not decode and tells the handler, as live.
    fn decoded(&mut self, stamp: Stamp, ok: bool) {
        if !ok {
            self.counters.decode_errors += 1;
            self.handler.on_decode_error(stamp.conn);
        }
    }

    /// Hands request `rpc`, whose deadline fired at `stamp`, to the codec's `on_rpc_timeout`:
    /// on the order connection's open epoch as the connected session does, failing that epoch's
    /// arm when it is the arm; otherwise as the session waiting to reconnect does.
    fn deadline(&mut self, stamp: Stamp, rpc: RpcId) {
        self.counters.deadlines += 1;
        let connected = self.current(0, stamp.conn);
        if connected {
            self.orders.gate.borrow_mut().timed_out(rpc);
        }
        let mut sink = deliver!(self, stamp, connected);
        self.codec.on_rpc_timeout(rpc, &mut sink);
    }
}

/// Hands each event the codec pushes for an input stamped `stamp` to the handler as the live
/// session does: on the order connection's open epoch through [`hand_on`], and otherwise, the
/// session waiting to reconnect, as the waiting session does ([`Late`]). Once the replay's
/// control has dropped, each is dropped and counted instead, as live (decision 0053).
struct Deliver<'a, H> {
    orders: &'a Shared,
    handler: &'a mut H,
    order: OrderConn,
    stamp: Stamp,
    connected: bool,
    stop: &'a watch::Receiver<()>,
    stopped: &'a mut u64,
}

impl<H: ExecHandler> ExecSink for Deliver<'_, H> {
    fn push(&mut self, meta: VenueMeta, ev: ExecEvent) {
        let stop = self.stop;
        let dropped = || stop.has_changed().is_err();
        if dropped() {
            *self.stopped += 1;
        } else if self.connected {
            let (order, stamp) = (self.order, self.stamp);
            let handler = &mut *self.handler;
            hand_on(self.orders, handler, order, stamp, (meta, ev), &dropped);
        } else {
            let mut late = Late {
                handler: &mut *self.handler,
                stop,
                stamp: self.stamp,
                clock: self.orders.clock(),
            };
            late.push(meta, ev);
        }
    }
}
