//! What the order-entry checks share: fbc-runtime's order-entry session for the venue, run
//! against the stub server answering as the setup's [`OrderEntryStub`] says, on a paused clock
//! the check moves itself, with every order command built and authorized by an fbc-oms
//! registry armed on the setup's first instrument, as a live consumer's is (FBC-ob2).
//!
//! The clock is tokio's, paused, and a blocked thread keeps it from moving on its own while the
//! sockets are idle: a request's deadline passes only when a check moves the clock past it,
//! never while the stub's answer is still on its way.
//!
//! A check waits for the stub and the session by events, never by a count of scheduler turns
//! (FBC-pn85: on a loaded host the frames of an answer reached the session after the turns had
//! run): the stub's script position, each reply ending in a barrier whose pong says the session
//! has read every frame of it, the session's report of a request sent, and its epoch taking
//! places. Each wait is bounded by a wall-clock watchdog ([`WATCHDOG`], or the one
//! [`with_watchdog`] sets for a test).
//!
//! A venue whose setup answers its requests over HTTP ([`Replier::over_http`]) is answered as
//! `carried.rs` says, by events too: each command taken by the stub before the next is sent,
//! and its response read, a withheld one at once (decision 0188). There each step of the clock
//! waits until every HTTP exchange the stub accepted is over, its request read and its response
//! read by the session, a withheld one excepted, and until the session's table of requests in
//! flight holds none of the current epoch's but those the stub withholds in that epoch, so a
//! dead-man refresh the session sends on its own timer is read before its deadline however late
//! the host delivers its request or its answer. A venue whose session refreshes in frames
//! ([`Replier::in_frames`]) is served by `carried.rs` too, each step of the clock
//! waiting until the stub has answered, and the session read, every frame it answers (decision
//! 0199). Any other venue answered in frames steps at once, as before. A venue whose protection
//! is a dead-man timer (decision 0182) runs with the setup's
//! settings ([`Replier::dead_man`]) and the consumer's authority for the setup's first
//! instrument, or for the account, its session trading that instrument, where the venue's one
//! timer covers it (decision 0196), under an account lease in a directory of the suite's own. An
//! epoch the session ends [`EndCause::ArmFailed`] (its first refresh refused, unanswered or not
//! sent) or [`EndCause::DeadManLapsed`] fails the check, on any connection epoch; a later refresh
//! refused or unanswered fails nothing while one accepted after it keeps the protection from
//! running out. A first refresh the stub withheld before the epoch took places fails the check
//! too, at once rather than at its deadline.

use std::cell::{Cell, RefCell};
use std::fs;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;
use std::time::Instant;

use fbc_core::{
    AccountKey, AccountLease, CancelOnDisconnect, ClientOrderId, ConnKey, DeadManScope, Envelope,
    ExecEvent, ItemRef, LimitScope, Lots, MarketLease, MonoNs, NewOrder, NonceBlock, NonceSource,
    OpKind, OrderCaps, OrderKind, OrderKindTag, RateLimit, RpcId, Side, SignedLots, SnapshotSource,
    SubmitHandle, SubmitOutcome, Ticks, TrafficClass, VenueCaps, VenueFactory, VenueOrderId,
    WallNs, encode_cid,
};
use fbc_journal::{JournalSink, Record, Recorded};
use fbc_oms::{
    Authorization, LadderConfig, LeaseKeys, Leases, MarketCapsConfig, OrderKey, OrderOp,
    PreTradeCaps, Registry, ResyncSnapshot,
};
use fbc_runtime::{
    AccountWideCodAuthority, BucketKey, Connector, DeadManAuthority, EndCause, ExecHandler,
    ExecOrders, ExecSession, ExecSessionConfig, InFlight, IngestClock, Journal, ProxyConfig,
    RateError, RateLimiter, RateUserKey, ReconnectPacing, ReservedBound, RpcIds, SafetyReserve,
    WriteStall,
};
use futures_util::FutureExt;

use super::carried::{self, Carrier};
use super::harness::{Harness, NAMESPACE, Shape};
use super::stub::{Answer, OrderEntryStub, Replier};
use super::{Breach, Failure, Subject, Verdict};
use crate::script::{Frame, Responder, Step, WsScript};
use crate::server::StubServer;

/// The account the session trades and fbc-oms authorizes for.
const ACCT: AccountKey = AccountKey::new(1);
/// How far the clock moves at a time while a check waits for a deadline, for its first
/// [`FINE`]; [`COARSE`] after that, where a deadline that has not passed is long and only its
/// passing is waited for.
pub(crate) const STEP: Duration = Duration::from_millis(100);
const FINE: Duration = Duration::from_secs(30);
const COARSE: Duration = Duration::from_secs(1);
/// The longest a check waits for a deadline to pass: longer than any venue's request deadline.
pub(crate) const WAIT: Duration = Duration::from_secs(600);
/// How long, by the wall clock, a check waits for an event the stub or the session should
/// bring (the opening taking places, a request reported sent, an answer read) before it fails:
/// far longer than a loaded host takes, so only an adapter that never brings it fails.
pub const WATCHDOG: Duration = Duration::from_secs(60);

thread_local! {
    /// The watchdog [`with_watchdog`] set on this thread, if any.
    static WATCHDOG_SET: Cell<Option<Duration>> = const { Cell::new(None) };
}

/// Runs `f` with every order-entry check it runs on this thread waiting `watchdog` instead of
/// [`WATCHDOG`] before it fails: a test of the suite expecting a check to fail at its watchdog
/// keeps it short. Each check runs its session on the thread that calls it.
pub fn with_watchdog<T>(watchdog: Duration, f: impl FnOnce() -> T) -> T {
    // Put back however `f` ends, a panic included.
    struct Restore(Option<Duration>);
    impl Drop for Restore {
        fn drop(&mut self) {
            WATCHDOG_SET.set(self.0);
        }
    }
    let _restore = Restore(WATCHDOG_SET.replace(Some(watchdog)));
    f()
}
/// The most connection epochs a check's session opens: its first and the reconnects a codec
/// asks for.
const EPOCHS: u32 = 64;
/// How many times a check lets every task run after the clock moved, for the timers it fired to
/// run.
const CHURN: usize = 200;
/// The orders a check's registry places at most, unless the check asks for more
/// ([`Live::orders`]): its client ids, and its inventory and resting caps on the instrument in
/// orders of the harness's size, room for every order a check places, whatever the
/// instrument's minimum size (Codex r4222138063).
const ORDERS: usize = 8;

/// The venue's order entry under the assumed setup, ready for a run of its session.
pub(crate) struct Live<'s> {
    pub h: Harness<'s>,
    venue: &'static dyn VenueFactory,
    subject: &'s Subject<'static>,
    pub order: OrderCaps,
    /// The orders the check's registry places at most.
    orders: usize,
    /// How long, by the wall clock, the check waits for an event before it fails.
    watchdog: Duration,
}

impl<'s> Live<'s> {
    /// The venue's order entry: [`Verdict::Skipped`] when it declares none, a failure when it
    /// declares one and the setup states no [`OrderEntryStub`], when the setup's [`Replier`]
    /// states two ways the session carries its requests, or when the venue's protection is a
    /// dead-man timer and it states no settings for it, or no way the session refreshes it.
    pub fn new(
        check: &'static str,
        subject: &'s Subject<'static>,
    ) -> Result<Result<Live<'s>, Verdict>, Failure> {
        // The caps first: a venue taking no orders is skipped whatever instrument its setup
        // lists, none included (Codex r4224199070).
        let caps = Harness::caps(check, subject)?;
        let Some(exec) = caps.exec else {
            let why = "VenueCaps.exec is None: the venue takes no orders";
            return Ok(Err(Verdict::Skipped { check, why }));
        };
        let order = exec.order;
        let h = Harness::new(check, subject)?;
        h.sized()?;
        let Some(stub) = subject.setup().order_entry else {
            let what = "the venue declares order entry, yet the setup states no OrderEntryStub \
                        for the stub server to answer it with";
            return Err(h.fail("Setup.order_entry", what));
        };
        if stub.reply.http().is_some() && stub.reply.tells_frames() {
            let what = "the setup's Replier states two ways the session carries its requests, over \
                        HTTP (Replier::over_http) and in frames it tells (Replier::in_frames), \
                        where the stub answers one (decision 0199)";
            return Err(h.fail("OrderEntryStub.reply", what));
        }
        if let CancelOnDisconnect::DeadMan { .. } = order.cancel_on_disconnect {
            dead_man_stated(&h, &stub.reply)?;
        }
        Ok(Ok(Live {
            venue: subject.factory(),
            subject,
            h,
            order,
            orders: ORDERS,
            watchdog: WATCHDOG_SET.get().unwrap_or(WATCHDOG),
        }))
    }

    /// The venue's order entry, its registry placing up to `n` orders (at least [`ORDERS`]):
    /// a check placing more than eight asks for room for them.
    pub fn orders(self, n: usize) -> Live<'s> {
        let orders = n.max(ORDERS);
        Live { orders, ..self }
    }

    /// Runs the venue's order-entry session against the stub: the stub answers the frames the
    /// session writes as its epoch opens with the setup's opening responders, then each request
    /// in turn with the setup's reply, its items answered as the matching entry of `requests`
    /// says. `scenario` drives the session meanwhile; what it saw, or its failure, comes back
    /// with what fails the check whatever it saw added to its breaches: the session's error, an
    /// epoch ended by a failed first dead-man refresh or a lapsed protection, and the stub
    /// stopping.
    pub fn run<T: Seen>(
        &self,
        requests: Vec<Vec<Answer>>,
        scenario: impl AsyncFnOnce(&mut Ctx<'_>) -> Result<T, Failure>,
    ) -> Result<T, Failure> {
        self.run_epochs(vec![requests], scenario)
    }

    /// Runs the venue's order-entry session against the stub as [`Live::run`] does, over one
    /// connection per entry of `epochs`, each answered as `run` answers its one: the opening,
    /// then each request in turn, then a barrier, after which the stub closes the connection
    /// when another epoch follows, so the session reconnects (decision 0085). On a reconnect's
    /// connection a barrier also comes before the opening's last answer, so that answer is
    /// given only once the session has handled every frame before it, and an event heard after
    /// it was given ([`Ctx::opened`]) came of it or of what followed (Codex r4226277849). A
    /// setup answering its requests over HTTP, or telling refreshes among the session's frames,
    /// has them answered so, in the same order (`carried.rs`).
    pub fn run_epochs<T: Seen>(
        &self,
        epochs: Vec<Vec<Vec<Answer>>>,
        scenario: impl AsyncFnOnce(&mut Ctx<'_>) -> Result<T, Failure>,
    ) -> Result<T, Failure> {
        let setup = self.subject.setup();
        let stub = setup.order_entry.expect("Live::new saw an OrderEntryStub");
        let opening = stub.opening.len();
        let (point, dead_man) = (stub.point, stub.reply.dead_man_settings());
        // How many of the opening's answers the stub has given, over every connection.
        let given = Arc::new(AtomicUsize::new(0));
        let routed = stub.http.routed();
        let served = stub.reply.http().is_some() || stub.reply.tells_frames();
        let (script, router, answering, venue) = match served {
            false => {
                let (steps, replied) = steps(epochs, &stub, &given);
                let script = WsScript::new(steps);
                (script, stub.http, Answering::Script(replied), None)
            }
            true => {
                let (opening, router) = (stub.opening, stub.http);
                let given = given.clone();
                let carried = carried::carried(epochs, opening, stub.reply, router, given);
                let (script, router, carrier, venue) = carried;
                (script, router, Answering::Served(carrier), Some(venue))
            }
        };
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .start_paused(true)
            .build()
            .expect("a current-thread runtime builds outside any other");
        let mut cfg = setup.cfg;
        let creds = setup.creds;
        let rates = self.limiter()?;
        rt.block_on(async move {
            // A blocked thread keeps the paused clock from moving on its own.
            let (thaw, frozen) = std::sync::mpsc::channel::<()>();
            tokio::task::spawn_blocking(move || frozen.recv());
            let server = StubServer::start(script, router).await;
            let server = server.expect("the stub binds two loopback ports");
            if let Some(venue) = venue {
                tokio::spawn(venue.play());
            }
            point(&mut cfg, &server);
            // The session's table of requests in flight, read as each epoch ends and before each
            // step of the clock over HTTP (decision 0188).
            let in_flight = InFlight::new(ReservedBound::new(64, 64).unwrap());
            let stub = match &answering {
                Answering::Script(_) => None,
                Answering::Served(carrier) => Some(carrier.ends()),
            };
            let places = Places::new(in_flight.clone(), stub);
            let heard = Heard::new(given.clone(), places.clone());
            // Declared before the session, so its lease is given up before the directory goes.
            let dir = LeaseDir::new("session");
            let (venue, trades) = (self.venue.id(), [self.h.inst]);
            let whole = matches!(
                self.order.cancel_on_disconnect,
                CancelOnDisconnect::DeadMan {
                    scope: DeadManScope::Account,
                    ..
                }
            );
            let lease = whole.then(|| dir.account(venue));
            let config = ExecSessionConfig {
                venue: self.venue,
                cfg,
                creds,
                acct: ACCT,
                account_wide_cod_authority: matches!(
                    self.order.cancel_on_disconnect,
                    CancelOnDisconnect::AccountWide { .. }
                )
                .then(|| AccountWideCodAuthority::new(ACCT)),
                // The setup's settings, behind a dead-man timer, and the authority for the
                // market the checks trade (decision 0182 items 3 and 12), or for the account,
                // with its lease (decision 0196 items 4 and 5).
                dead_man,
                dead_man_authority: dead_man.map(|_| match lease {
                    Some(_) => DeadManAuthority::for_account(ACCT, venue, &dir.name, trades),
                    None => DeadManAuthority::new(ACCT, trades),
                }),
                dead_man_lease: lease,
                rpc_ids: RpcIds::default(),
                ns: NAMESPACE,
                specs: self.h.specs().clone(),
                connector: Connector::new(ProxyConfig::Direct),
                pacing: pacing(),
                clock: IngestClock::new(),
                nonces: Box::new(Counting(1)),
                nonce_source: fbc_journal::NonceSourceId(0),
                conn: 0,
                limiter: rates.clone(),
                write_stall: WriteStall::new(Duration::from_secs(3_600)).expect("a window"),
                resync_deadline: fbc_runtime::ResyncDeadline::new(Duration::from_secs(3_600))
                    .expect("an hour"),
                // A window that never runs out, so the checks end no epoch as silent (0160).
                liveness: fbc_runtime::Liveness::new(Duration::MAX, Duration::from_millis(1))
                    .expect("a window"),
                http_max_body: 1 << 20,
                http_keep: fbc_runtime::HttpKeep::none(),
                outbound: ReservedBound::new(64, 64).unwrap(),
                in_flight,
            };
            let built = ExecSession::new(config, heard.clone());
            let (mut session, control) = built.map_err(|e| {
                self.h
                    .fail("ExecSession::new", format!("refused the venue: {e:?}"))
            })?;
            let written = Rc::new(Cell::new(0));
            if answering.in_frames() {
                let sink = Rc::new(RefCell::new(Written(written.clone())));
                session.set_journal(Journal::new(sink));
            }
            let mut ctx = Ctx {
                h: &self.h,
                orders: session.orders(),
                heard: heard.clone(),
                oms: Oms::new(&self.h, self.venue.id(), &self.order, self.orders)?,
                server: &server,
                opening,
                answering,
                routed,
                dead_man: dead_man.is_some(),
                sent: Cell::new(0),
                rates,
                watchdog: self.watchdog,
                settled: Cell::default(),
                written,
                stalled: RefCell::new(None),
                places,
            };
            let script = async {
                let out = scenario(&mut ctx).await;
                drop(control);
                out
            };
            let (ran, mut out) = tokio::join!(session.run(), script);
            drop(thaw);
            // What fails the check whatever the scenario saw, added to what it saw: the session
            // ending with an error (Codex r4222138070), an epoch ended by a failed or lapsed
            // dead-man refresh, and the stub stopping. Over HTTP the stub may stop once the plan
            // has played, a refresh's answer failing; a step script stops only before it has
            // played, which a scenario that returns reports itself, so there it is read only
            // when the check fails already.
            let session_failed = ran.is_err();
            let mut after: Vec<Breach> = ran
                .err()
                .map(|e| {
                    let what = format!("the session ended with {e:?}");
                    Breach::new("ExecSession::run", what)
                })
                .into_iter()
                .collect();
            let failed = ctx.dead_man_failed();
            if failed.is_empty() {
                after.extend(ctx.refresh_withheld());
            }
            after.extend(failed);
            after.extend(ctx.stalled.take());
            let read =
                matches!(ctx.answering, Answering::Served(_)) || out.is_err() || session_failed;
            if let Some(stopped) = ctx.stopped().filter(|_| read) {
                let what = format!("the stub's script stopped: {stopped}");
                after.push(Breach::new("OrderEntryStub", what));
            }
            let breaches = match &mut out {
                Ok(seen) => seen.breaches(),
                Err(failure) => &mut failure.breaches,
            };
            for breach in after {
                if !breaches.contains(&breach) {
                    breaches.push(breach);
                }
            }
            out
        })
    }

    /// The venue's declared order-entry limits as the session's buckets, none of each kept for
    /// safety.
    fn limiter(&self) -> Result<RateLimiter, Failure> {
        let reserve = SafetyReserve::percent(0).expect("0% is a reserve");
        harness_limiter(exec_limits(&self.h.caps), reserve).map_err(|e| {
            self.h
                .fail(exec_limits_field(&self.h.caps), format!("refused: {e:?}"))
        })
    }
}

/// Whether a setup's [`Replier`] states what the order-entry checks need of a venue whose
/// protection is a dead-man timer: the consumer's settings for it, and a way the session sends
/// the refreshes of its own timer, which no step of a frame's timeline expects: over HTTP
/// (decision 0188) or in frames it tells (decision 0199). A failure naming what it lacks
/// otherwise.
fn dead_man_stated(h: &Harness<'_>, reply: &Replier) -> Result<(), Failure> {
    if reply.dead_man_settings().is_none() {
        let what = "the venue's protection is a dead-man timer (OrderCaps.cancel_on_disconnect), \
                    yet the setup's Replier states no dead-man settings, the timer's length, \
                    refresh interval and margin the session refreshes it by (Replier::dead_man; \
                    decision 0182 item 3)";
        return Err(h.fail("OrderEntryStub.reply", what));
    }
    if reply.http().is_some() || reply.tells_frames() {
        return Ok(());
    }
    let what = "the venue's protection is a dead-man timer, yet the setup's Replier states no way \
                the session refreshes it: neither over HTTP (Replier::over_http; decision 0188) \
                nor in frames on its order-entry connection (Replier::in_frames; decision 0199)";
    Err(h.fail("OrderEntryStub.reply", what))
}

/// The capability a breach of a failed or lapsed dead-man refresh names: the command whose
/// sending or answer failed, whatever failed it.
const REFRESH: &str = "VenueCommand::RefreshDeadMan";

/// The breach of connection epoch `key` ended by `cause`, where that is a failed first dead-man
/// refresh ([`EndCause::ArmFailed`], behind a dead-man timer) or a lapsed protection
/// ([`EndCause::DeadManLapsed`]): what the session reported and what may have caused it, the
/// setup's reply being one cause among others (decision 0188).
fn dead_man_breach(key: ConnKey, cause: &EndCause) -> Option<Breach> {
    let (named, why) = match cause {
        EndCause::ArmFailed => (
            "EndCause::ArmFailed",
            "its first dead-man refresh on that epoch was refused, went unanswered by its \
             deadline, or was not sent, the codec refusing to encode it or the rate limits \
             holding it",
        ),
        EndCause::DeadManLapsed => (
            "EndCause::DeadManLapsed",
            "no dead-man refresh was accepted before the protection the last accepted one gave \
             ran out, as a refresh refused, unanswered or not sent leaves it",
        ),
        _ => return None,
    };
    let (conn, epoch) = (key.conn, key.epoch);
    let what = format!(
        "the session reported that connection {conn}'s epoch {epoch} ended with {named}: {why}. \
         The stub answers each refresh as the setup's Replier does, asked to accept it, so a \
         reply that refuses or withholds one is one possible cause"
    );
    Some(Breach::new(REFRESH, what))
}

/// The stub's step script answering `epochs` in frames, as [`Live::run_epochs`] says, and how
/// many of its steps have played once the session has read each reply, in request order. Each
/// opening answer counts in `given` once computed.
fn steps(
    epochs: Vec<Vec<Vec<Answer>>>,
    stub: &OrderEntryStub,
    given: &Arc<AtomicUsize>,
) -> (Vec<Step>, Vec<usize>) {
    let opening = stub.opening.len();
    let counted = |with: &Responder| {
        let (with, given) = (with.clone(), given.clone());
        Responder::new(move |frame| {
            let answer = with.respond(frame);
            given.fetch_add(1, Ordering::SeqCst);
            answer
        })
    };
    let mut steps = Vec::new();
    // How many steps have played once the session has read each reply, in request order.
    let mut replied = Vec::new();
    for (conn, requests) in epochs.into_iter().enumerate() {
        if let Some(before) = conn.checked_sub(1) {
            steps.push(Step::Close { conn: before });
        }
        steps.push(Step::Accept);
        let respond = |with| Step::Respond { conn, with };
        for (i, with) in stub.opening.iter().enumerate() {
            if conn > 0 && i + 1 == opening {
                steps.push(Step::Barrier { conn });
            }
            steps.push(respond(counted(with)));
        }
        // Each reply ends in a barrier: the step after it is played only once the session has
        // read every frame of the reply, so a check waiting on the stub's position
        // ([`Ctx::replied`]) reads what the reply brought, however late the host delivered its
        // frames (FBC-pn85). The epoch's last barrier, after its last reply or, with none, its
        // opening, ends its script once the session has read every frame the stub sent on it
        // (FBC-3il).
        for answers in requests {
            steps.push(respond(stub.reply.responder(answers)));
            steps.push(Step::Barrier { conn });
            replied.push(steps.len());
        }
        if steps.last() != Some(&Step::Barrier { conn }) {
            steps.push(Step::Barrier { conn });
        }
    }
    (steps, replied)
}

/// How the stub answers the checks' requests.
enum Answering {
    /// In frames, by its step script: how many of the script's steps have played once the
    /// session has read each reply, in request order.
    Script(Vec<usize>),
    /// By its serving script, over HTTP or in frames told from refreshes (`carried.rs`).
    Served(Carrier),
}

impl Answering {
    /// Whether the stub tells what the session's frames carry.
    fn in_frames(&self) -> bool {
        matches!(self, Answering::Served(carrier) if carrier.in_frames())
    }
}

/// The limits an order-entry session is charged under, as `ExecSession` checks its limiter
/// against them (0128): the venue's separate order-entry limits where it declares them, its
/// one list otherwise.
fn exec_limits(caps: &VenueCaps) -> &[RateLimit] {
    caps.exec_limits.as_deref().unwrap_or(&caps.limits)
}

/// The caps field [`exec_limits`] read, for a breach to name.
fn exec_limits_field(caps: &VenueCaps) -> &'static str {
    match caps.exec_limits {
        Some(_) => "VenueCaps.exec_limits",
        None => "VenueCaps.limits",
    }
}

/// Each independent conformance run receives its own synthetic user; no provider identity or
/// credential enters this harness. User-scoped venues use the same keyed construction their
/// consumers must use, while other venues keep the ordinary constructor.
fn harness_limiter(limits: &[RateLimit], reserve: SafetyReserve) -> Result<RateLimiter, RateError> {
    if limits.iter().any(|limit| limit.scope == LimitScope::User) {
        static NEXT_USER: AtomicU64 = AtomicU64::new(1);
        let id = NEXT_USER.fetch_add(1, Ordering::Relaxed);
        RateLimiter::for_user(
            RateUserKey::new(0xc0f0_0000_0000_0000 | id),
            limits,
            reserve,
        )
    } else {
        RateLimiter::new(limits, reserve)
    }
}

#[cfg(test)]
mod user_rate_tests {
    use super::*;
    use fbc_core::TagSet;

    #[test]
    fn live_harness_constructs_a_keyed_user_limiter() {
        let reserve = SafetyReserve::percent(0).unwrap();
        let user = RateLimit {
            scope: LimitScope::User,
            ops: TagSet::of(&[OpKind::Place]),
            per: Duration::from_secs(60),
            units: 2,
        };
        assert!(harness_limiter(&[user], reserve).unwrap().serves(&[user]));
        let account = RateLimit {
            scope: LimitScope::Account,
            ..user
        };
        assert_eq!(
            harness_limiter(&[user, account], reserve).unwrap_err(),
            RateError::MixedUserScopes
        );
    }
}

#[cfg(test)]
mod written_tests {
    use super::*;
    use fbc_journal::Marker;

    /// What the settle reads of the journal is each frame written, and nothing of any other
    /// record or of one the journal leaves out, which it never keeps.
    #[test]
    fn only_the_frames_written_are_counted() {
        let written = Rc::default();
        let mut sink = Written(Rc::clone(&written));
        let marker = Record::Marker(Marker::Recovered);
        let class = TrafficClass::Safety;
        assert_eq!(sink.record(class, WallNs(1), &marker), Recorded::Ok);
        assert_eq!(sink.omit(class, WallNs(2)), Recorded::DroppedCounted);
        assert_eq!(written.get(), 0);
    }
}

/// Reconnects paced as a consumer's: 10 ms to 100 ms apart, at most 100 attempts.
fn pacing() -> ReconnectPacing {
    let ms = Duration::from_millis;
    let pacing = ReconnectPacing::new(
        ms(10),
        ms(100),
        100,
        Duration::from_secs(60),
        Duration::from_secs(5),
    );
    pacing.expect("a valid pacing")
}

/// Nonces counted up from the one given.
struct Counting(u64);

impl NonceSource for Counting {
    fn reserve(&mut self, len: u16) -> NonceBlock {
        let block = NonceBlock::consecutive(self.0, len).expect("nonces far from the end");
        self.0 += u64::from(len);
        block
    }
}

/// What a check's scenario returns, holding the breaches it found, to which [`Live::run`] adds
/// what fails the check whatever the scenario saw.
pub(crate) trait Seen {
    /// The breaches the scenario found.
    fn breaches(&mut self) -> &mut Vec<Breach>;
}

impl Seen for Vec<Breach> {
    fn breaches(&mut self) -> &mut Vec<Breach> {
        self
    }
}

impl<P> Seen for (Vec<Breach>, P) {
    fn breaches(&mut self) -> &mut Vec<Breach> {
        &mut self.0
    }
}

/// What the session told its handler: every event, the connection epoch each came on, how many
/// of the opening's answers the stub had given when each was heard, every submission's handle,
/// and why each epoch ended, with the epoch; and, as each epoch ended, the places its table of
/// requests in flight held.
#[derive(Clone)]
pub(crate) struct Heard {
    events: Rc<RefCell<Vec<ExecEvent>>>,
    epochs: Rc<RefCell<Vec<u32>>>,
    opened: Rc<RefCell<Vec<usize>>>,
    /// How many of the opening's answers the stub has given, over every connection.
    given: Arc<AtomicUsize>,
    handles: Rc<RefCell<Vec<SubmitHandle>>>,
    causes: Rc<RefCell<Vec<(ConnKey, EndCause)>>>,
    places: Places,
}

impl Heard {
    /// Nothing heard yet, `given` counting the opening's answers and `places` the session's
    /// requests in flight.
    fn new(given: Arc<AtomicUsize>, places: Places) -> Heard {
        Heard {
            events: Rc::default(),
            epochs: Rc::default(),
            opened: Rc::default(),
            given,
            handles: Rc::default(),
            causes: Rc::default(),
            places,
        }
    }
}

/// The places the session's requests hold in its table of requests in flight (fbc-runtime's
/// [`InFlight`]), as the check reads them before each step of the clock over HTTP (decision
/// 0188). The session takes a place for each command it sends and each request of its own (a
/// dead-man refresh), and gives it back in the poll that hands on its answer or its timeout, the
/// poll that closes its connection; but the result of a request whose epoch has ended goes to no
/// codec and gives nothing back, so such a request holds its place until its deadline, which
/// only the clock brings. Those are counted apart: every place held as an epoch ends is one, and
/// the count goes down only as the table does, so it never falls below how many of them are
/// still held. It can stay above it: one of them given back in the turn the session takes
/// another place for the new epoch's request leaves that request uncounted until the table
/// next goes down, since the table does not say which epoch holds a place.
///
/// The count assumes the session drives one order-entry connection, as the stub serves one at a
/// time: an epoch's end on another connection would count the first connection's live places as
/// an ended epoch's. Either way the count of the current epoch's places is never above what they
/// hold, so the check may wait too little, never too long.
#[derive(Clone)]
struct Places {
    table: InFlight,
    /// At least how many places requests of an ended epoch still hold.
    ended: Rc<Cell<u32>>,
    /// Over HTTP, what tells the stub each epoch's end, so that an answer it withholds from then
    /// on counts under the next epoch (`carried.rs`).
    stub: Option<carried::Ends>,
}

impl Places {
    fn new(table: InFlight, stub: Option<carried::Ends>) -> Places {
        Places {
            table,
            ended: Rc::default(),
            stub,
        }
    }

    /// An epoch has just ended: every place held now is a request of an ended epoch, and the stub
    /// is told.
    fn epoch_ended(&self) {
        self.ended.set(self.table.held());
        if let Some(stub) = &self.stub {
            stub.epoch_ended();
        }
    }

    /// At most how many places requests of the current epoch hold: those held less those of an
    /// ended epoch, which count no more than the table holds now.
    fn current(&self) -> u32 {
        let held = self.table.held();
        let ended = self.ended.get().min(held);
        self.ended.set(ended);
        held - ended
    }
}

impl ExecHandler for Heard {
    fn on_exec(&mut self, env: Envelope<ExecEvent>) {
        let given = self.given.load(Ordering::SeqCst);
        self.opened.borrow_mut().push(given);
        self.epochs.borrow_mut().push(env.stamp.conn.epoch);
        self.events.borrow_mut().push(env.body);
    }

    fn on_submitted(&mut self, handle: SubmitHandle) {
        self.handles.borrow_mut().push(handle);
    }

    fn on_epoch_cause(&mut self, key: ConnKey, cause: &EndCause) {
        self.causes.borrow_mut().push((key, cause.clone()));
    }

    /// Called once the session has made the deadlines of the epoch's requests stand, before it
    /// takes any place for the next. Whatever connection's epoch it is, as [`Places`] assumes one.
    fn on_epoch_end(&mut self, _key: ConnKey) {
        self.places.epoch_ended();
    }
}

/// What changes as the session writes a frame or its requests in flight do, beside what the stub
/// has read ([`carried::settle`]).
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
struct Look {
    /// The places the session's requests hold in flight.
    held: u32,
    /// The frames the session journaled as it wrote them.
    written: usize,
}

/// The journal of a session answered by a stub that tells what its frames carry: how many frames
/// it wrote, each counted right before its write, and nothing else kept. A frame that takes no
/// place in flight, a read of the codec's own, is seen by it alone until the stub reads it.
struct Written(Rc<Cell<usize>>);

impl JournalSink for Written {
    fn record(&mut self, _: TrafficClass, _: WallNs, record: &Record) -> Recorded {
        if let Record::Outbound { .. } = record {
            self.0.set(self.0.get() + 1);
        }
        Recorded::Ok
    }

    fn omit(&mut self, _: TrafficClass, _: WallNs) -> Recorded {
        Recorded::DroppedCounted
    }
}

/// What a scenario drives the session with.
pub(crate) struct Ctx<'a> {
    pub h: &'a Harness<'a>,
    orders: ExecOrders,
    heard: Heard,
    pub oms: Oms,
    server: &'a StubServer,
    /// How many frames the stub answers as the epoch opens, before the first request.
    opening: usize,
    /// How the stub answers the requests.
    answering: Answering,
    /// How many HTTP requests the setup's router answered, a login's rule aside.
    routed: Arc<AtomicUsize>,
    /// Whether the session runs behind a dead-man timer.
    dead_man: bool,
    /// How many requests the check has sent.
    sent: Cell<usize>,
    /// The session's buckets, shared with it: what each limit has counted.
    rates: RateLimiter,
    /// How long, by the wall clock, a wait lasts before the check fails.
    watchdog: Duration,
    /// Of a stub that serves, the breach of what was still on its way when a clock step had
    /// waited the watchdog for it ([`Ctx::settled`]); the clock steps without waiting from then on.
    stalled: RefCell<Option<Breach>>,
    /// In frames, how things stood when a barrier last found nothing on its way.
    settled: Cell<Option<(usize, usize, Look)>>,
    /// In frames, how many the session wrote ([`Written`]).
    written: Rc<Cell<usize>>,
    /// The places the session's requests hold in flight.
    places: Places,
}

impl Ctx<'_> {
    /// Lets the session and the stub run, without moving the clock, until `done` holds, or the
    /// watchdog's wall-clock time has passed: false then.
    async fn until(&self, done: impl Fn(&Ctx<'_>) -> bool) -> bool {
        let give_up = Instant::now() + self.watchdog;
        loop {
            if done(self) {
                return true;
            }
            if Instant::now() >= give_up {
                return false;
            }
            tokio::task::yield_now().await;
        }
    }

    /// How the stub's script ended, `None` while it plays: played to its end, or stopped and why.
    /// Over HTTP, the venue's end, or the serving script's failure first.
    fn end(&self) -> Option<Result<(), String>> {
        let script = self.server.finished().now_or_never();
        let script = script.map(|end| end.map_err(|e| e.to_string()));
        match &self.answering {
            Answering::Script(_) => script,
            Answering::Served(carrier) => script.filter(Result::is_err).or_else(|| carrier.end()),
        }
    }

    /// Whether the stub's script has ended: played to its end, or stopped.
    fn ended(&self) -> bool {
        self.end().is_some()
    }

    /// Why the stub's script stopped, if it did.
    fn stopped(&self) -> Option<String> {
        self.end().and_then(Result::err)
    }

    /// How the stub's script ended so far, as a failure shows it.
    fn finished(&self) -> String {
        match &self.answering {
            Answering::Script(_) => format!("{:?}", self.server.finished().now_or_never()),
            Answering::Served(_) => format!("{:?}", self.end()),
        }
    }

    /// Behind a dead-man timer, a breach for each connection epoch the session reported ended by
    /// a failed first refresh or a lapsed protection, in the order reported; none on a venue
    /// with no timer.
    fn dead_man_failed(&self) -> Vec<Breach> {
        if !self.dead_man {
            return Vec::new();
        }
        let causes = self.heard.causes.borrow();
        let failed = causes
            .iter()
            .filter_map(|(key, cause)| dead_man_breach(*key, cause));
        failed.collect()
    }

    /// A failure of the check with `breaches`, of which there is at least one.
    fn failure(&self, breaches: Vec<Breach>) -> Failure {
        let mut breaches = breaches.into_iter();
        let first = breaches.next().expect("a failure has a breach");
        let mut failure = self.h.fail(&first.capability, first.what);
        failure.breaches.extend(breaches);
        failure
    }

    /// The breach of a connection whose first dead-man refresh the stub withheld the answer to,
    /// the last such one: its epoch waits for that answer before it takes places, so it never
    /// does. Only where the stub tells refreshes, over HTTP or in frames.
    fn refresh_withheld(&self) -> Option<Breach> {
        let Answering::Served(carrier) = &self.answering else {
            return None;
        };
        let conn = carrier.withheld()?;
        let what = format!(
            "the setup's Replier withheld its answer to a dead-man refresh the session sent on \
             connection {conn} before its epoch took places (an HttpAnswer with no reply, or an \
             answer of no frame): the session places nothing until the epoch's first refresh is \
             accepted, and ends the epoch at that refresh's deadline (EndCause::ArmFailed); the \
             stub asks the Replier to accept each refresh, so it must answer one"
        );
        Some(Breach::new("OrderEntryStub.reply", what))
    }

    /// Waits until the session's epoch takes places, as it does once the stub has answered
    /// the opening (and, behind a dead-man timer, accepted the epoch's first refresh); a failure
    /// when the stub's script ends first (a reply refused what it read), when an epoch ends by a
    /// failed or lapsed refresh, when the stub withholds the refresh the epoch waits for, which
    /// fails at once and not at the refresh's deadline, or when the watchdog passes.
    pub async fn ready(&self) -> Result<(), Failure> {
        let done = |c: &Ctx<'_>| {
            c.orders.may_place()
                || c.ended()
                || !c.dead_man_failed().is_empty()
                || c.refresh_withheld().is_some()
        };
        if self.until(done).await && self.orders.may_place() {
            return Ok(());
        }
        let failed = self.dead_man_failed();
        if !failed.is_empty() {
            return Err(self.failure(failed));
        }
        if let Some(withheld) = self.refresh_withheld() {
            return Err(self.failure(vec![withheld]));
        }
        let what = if self.dead_man {
            "the session's epoch never took places: the opening the stub answered with did not \
             authenticate it and end its resync, or its first dead-man refresh was never answered"
        } else {
            "the session's epoch never took places: the opening the stub answered with did not \
             authenticate it, accept its cancel-on-disconnect arm and end its resync"
        };
        Err(self.h.fail("OrderEntryStub.opening", what))
    }

    /// Submits `auth`, a request of `op`, to the session and waits until it reports the
    /// request sent: its request id, or a failure when the session refuses it, reports it not
    /// sent, or never reports it. Over HTTP it waits, too, until the stub has taken the request,
    /// so the stub takes the check's requests in the order sent, which nothing else holds
    /// between two requests (decision 0181 item 7; decision 0188): a failure when the session
    /// reports it not sent after all, or the stub never takes it; the stub stopping ends the
    /// wait, for the next to report. First, where a limit counting `op` has already counted as
    /// many units as it allows in its bucket for this request, the clock moves on by that
    /// limit's window, so its bucket has room again (Codex r4222138060); and only then, so a
    /// keepalive the codec sends meanwhile is not read in a request's place (Codex
    /// r4222379993). A bucket's count is the session's own, so a frame no limit counting `op`
    /// charged (the opening's authentication, arm and resync) fills none (Codex r4223629855).
    pub async fn send(&self, auth: Authorization, op: OpKind) -> Result<RpcId, Failure> {
        let full = |(i, l): &(usize, &RateLimit)| {
            l.ops.contains(op) && u64::from(l.units) <= self.used(*i, l.scope)
        };
        let limits = exec_limits(&self.h.caps).iter().enumerate();
        let window = limits.filter(full).map(|(_, l)| l.per).max();
        self.advance(window.unwrap_or_default()).await;
        let sent = self.sent.get() + 1;
        self.sent.set(sent);
        let rpc = self.orders.submit(auth);
        let handle = |c: &Ctx<'_>| {
            let rpc = rpc.as_ref().ok()?;
            let handles = c.heard.handles.borrow();
            handles.iter().find(|h| h.rpc == *rpc).cloned()
        };
        // Reported not sent after it was reported sent: its last check refused it, or its
        // connection failed as it opened (decision 0181 items 2 and 5).
        let unsent = |c: &Ctx<'_>| {
            let rpc = rpc.as_ref().ok()?;
            let outcomes = c.outcomes(*rpc);
            let not_sent =
                |(_, o): &&(Option<ItemRef>, SubmitOutcome)| matches!(o, SubmitOutcome::NotSent(_));
            outcomes.iter().find(not_sent).map(|(_, o)| o.clone())
        };
        let taken = |c: &Ctx<'_>| match &c.answering {
            Answering::Script(_) => true,
            Answering::Served(carrier) => carrier.in_frames() || carrier.taken() >= sent,
        };
        let done = |c: &Ctx<'_>| match handle(c).map(|h| h.receipt) {
            Some(Ok(_)) => taken(c) || unsent(c).is_some() || c.ended(),
            Some(Err(_)) => true,
            None => rpc.is_err(),
        };
        self.until(done).await;
        let rpc = match (handle(self).map(|h| h.receipt), &rpc) {
            (Some(Ok(_)), Ok(rpc)) => *rpc,
            // Refused by the session, not sent for the reason given, or never reported.
            (receipt, rpc) => {
                let what = format!("request {rpc:?} was not sent: {receipt:?}");
                return Err(self.h.fail("ExecCodec::encode", what));
            }
        };
        if taken(self) || self.ended() {
            return Ok(rpc);
        }
        if let Some(outcome) = unsent(self) {
            let what = format!("request {rpc:?} was reported sent, then {outcome:?}");
            return Err(self.h.fail("ExecCodec::encode", what));
        }
        let finished = self.finished();
        let what = format!(
            "the session reported request {rpc:?} sent, yet the stub never took it over HTTP as \
             the setup's Replier::over_http reads a command: a request it does not read as one, \
             or a command written in a frame, which the stub records and never answers: \
             {finished}"
        );
        Err(self.h.fail("OrderEntryStub", what))
    }

    /// The units the `i`th declared limit, of `scope`, has counted in the bucket a request of
    /// the harness's instrument falls in: the account's or IP's one, the instrument's, or the
    /// open connection's. Only the open connection keeps a bucket of a per-connection limit
    /// (the limiter drops a closed one's), so the most any of the session's epochs counts is
    /// its.
    fn used(&self, i: usize, scope: LimitScope) -> u64 {
        let now = tokio::time::Instant::now();
        let used = |key| self.rates.used(now, i, key);
        match scope {
            LimitScope::Pair => used(BucketKey::Pair(self.h.inst)),
            LimitScope::Connection => (0..=EPOCHS)
                .map(|epoch| used(BucketKey::Connection(ConnKey { conn: 0, epoch })))
                .max()
                .unwrap_or_default(),
            LimitScope::Account
            | LimitScope::User
            | LimitScope::Ip
            | LimitScope::AddressVolume { .. } => used(BucketKey::Shared),
        }
    }

    /// Waits until the stub has read the last request the check sent and the session has read
    /// every frame of the stub's answer to it (its handler heard what they bring), by events:
    /// the stub's script position past the barrier ending that reply, whose pong the session
    /// sends only once it has read every frame before the barrier's ping (FBC-pn85). A failure
    /// when the script stops first (a reply refused what it read), or the watchdog passes (it
    /// waits for a request the session never wrote).
    ///
    /// Over HTTP, the stub has answered the request once the session has read every frame the
    /// answer pushed and the client has closed the connection after reading the response, as it
    /// does when its session takes it; a withheld answer at once (`carried.rs`).
    pub async fn replied(&self) -> Result<(), Failure> {
        let sent = self.sent.get();
        let reached = |c: &Ctx<'_>| match &c.answering {
            Answering::Script(replied) => {
                let at = sent.checked_sub(1).and_then(|i| replied.get(i)).copied();
                let at = at.expect(
                    "a check waits for the reply to a request it sent and the stub answers",
                );
                c.server.played() >= at
            }
            Answering::Served(carrier) => carrier.answered() >= sent,
        };
        if self.until(|c| reached(c) || c.ended()).await && reached(self) {
            return Ok(());
        }
        let finished = self.finished();
        let what = format!("the stub never answered request {sent} and saw it read: {finished}");
        Err(self.h.fail("OrderEntryStub", what))
    }

    /// Waits until the stub has played its script to its end: every request it answers read
    /// and answered, and the barrier after them passed, so the session has handled every frame
    /// of the answers (its handler heard what they bring) by an event, the pong to the
    /// barrier's ping, never by a count of turns (FBC-3il, FBC-pn85: on a loaded host the
    /// answers reached the session after the turns had run), or the watchdog passes.
    pub async fn answered(&self) -> Result<(), Failure> {
        self.until(|c| c.ended()).await;
        match self.end() {
            Some(Ok(())) => Ok(()),
            // The script stopped (a reply refused what it read), or (`None`) still waits for a
            // request the session never wrote.
            _ => {
                let what = format!(
                    "the stub's script did not play to its end: {}",
                    self.finished()
                );
                Err(self.h.fail("OrderEntryStub", what))
            }
        }
    }

    /// Moves the clock on, as [`Ctx::advance_until`] does, until the stub has played its script
    /// to its end, as [`Ctx::answered`] waits for it without moving the clock: a script that
    /// closes a connection waits for the session to reconnect, which its pacing delays. Its
    /// last step, a barrier, says the session has read every frame the stub sent. How far the
    /// clock moved.
    pub async fn played(&self) -> Result<Duration, Failure> {
        let moved = self.advance_until(|c| c.ended()).await;
        match (moved, self.end()) {
            (Some(moved), Some(Ok(()))) => Ok(moved),
            // The script stopped (a reply refused what it read), or still waits for a
            // connection or a frame the session never opened or wrote.
            _ => {
                let what = format!(
                    "the stub's script did not play to its end: {}",
                    self.finished()
                );
                Err(self.h.fail("OrderEntryStub", what))
            }
        }
    }

    /// Moves the clock on, in [`STEP`]s and after [`FINE`] in [`COARSE`] ones, letting the
    /// session run after each, until `done` holds or [`WAIT`] has passed: how far it moved, or
    /// `None` when `done` never held. Before each step, and before `done` is read, it waits
    /// until nothing is on its way ([`Ctx::settled`]).
    pub async fn advance_until(&self, done: impl Fn(&Ctx<'_>) -> bool) -> Option<Duration> {
        let mut moved = Duration::ZERO;
        while moved < WAIT {
            self.settled().await;
            if done(self) {
                return Some(moved);
            }
            let step = if moved < FINE { STEP } else { COARSE };
            tokio::time::advance(step).await;
            moved += step;
            for _ in 0..CHURN {
                tokio::task::yield_now().await;
            }
        }
        done(self).then_some(moved)
    }

    /// Moves the clock on by `by`, in [`STEP`]s and after [`FINE`] in [`COARSE`] ones, letting
    /// the session run after each, and waiting before each until nothing is on its way
    /// ([`Ctx::settled`]).
    pub async fn advance(&self, by: Duration) {
        let mut moved = Duration::ZERO;
        while moved < by {
            // No further than `by` (Codex r4223839090): a timer due just past it stays unfired.
            let step = if moved < FINE { STEP } else { COARSE };
            let step = step.min(by - moved);
            self.settled().await;
            tokio::time::advance(step).await;
            moved += step;
            for _ in 0..CHURN {
                tokio::task::yield_now().await;
            }
        }
    }

    /// Waits without moving the clock until nothing is on its way between the session and a stub
    /// that serves it ([`Ctx::settled_over_http`], [`Ctx::settled_in_frames`]). Past the
    /// watchdog, what was still on its way is a breach of the check, and every step from then on
    /// moves at once, so the check never hangs. A venue answered by the step script does not
    /// wait.
    async fn settled(&self) {
        let Answering::Served(carrier) = &self.answering else {
            return;
        };
        if self.stalled.borrow().is_some() {
            return;
        }
        let late = match carrier.in_frames() {
            true => self.settled_in_frames(carrier).await,
            false => self.settled_over_http(carrier).await,
        };
        if let Some(what) = late {
            let breach = Breach::new("OrderEntryStub", what);
            self.stalled.replace(Some(breach));
        }
    }

    /// Waits until the stub has answered every frame it has read that it answers, a dead-man
    /// refresh or a read of the codec's own above all, and the session has read those answers,
    /// however late the host or a proxy delivers either (decision 0199); what was still on its
    /// way once the watchdog passed, if it did. By events, on the session's open connection: the
    /// stub's answers counted, then a barrier, whose pong the stub reads only once the session
    /// has read every answer before the ping, and once the stub has read every frame the session
    /// wrote before the pong. A frame written meanwhile, or a place in flight taken for one not
    /// written yet, starts the wait again, so it holds the clock too. A withheld answer is on no
    /// way, and an ended connection's frames wait for nothing. The setup's routes' exchanges are
    /// waited for as over HTTP.
    ///
    /// The session's pong is charged to its own limits (decision 0030), so a barrier comes only
    /// where something may be on its way ([`carried::settle`]).
    async fn settled_in_frames(&self, carrier: &Carrier) -> Option<String> {
        tokio::select! {
            () = carried::settle(self.server, carrier, &self.settled, || self.look()) => {
                return None;
            }
            _ = self.until(|_| false) => {}
        }
        let (held, watchdog) = (self.look().held, self.watchdog);
        let received = self.server.received().1;
        let (played, owed) = (self.server.played(), carrier.owed());
        let open = carrier.on_their_way().join("; ");
        Some(format!(
            "before moving the clock on, the check waited the watchdog's {watchdog:?} by the wall \
             clock for the session to have read the stub's answer to every frame, a dead-man \
             refresh's among them, and it had not: the session held {held} request(s) in flight, \
             the stub had taken up {played} of the {received} frame(s) it read, owed {owed} an \
             answer, and had these HTTP exchanges on their way: [{open}]. With none of those \
             outstanding, a frame, a socket's upgrade or the stub's close was still on its way \
             between the two (decision 0199); from here on it moved the clock without waiting"
        ))
    }

    /// What the session holds in flight and has written, as they are now.
    fn look(&self) -> Look {
        Look {
            held: self.places.table.held(),
            written: self.written.get(),
        }
    }

    /// Waits until no HTTP exchange the stub accepted is on its way (a request it has not read
    /// whole, or an answer to come or not yet read by the session, but for one it withholds:
    /// `carried.rs`), and the session holds no request of its current epoch in flight but those
    /// whose answer the stub withholds in that epoch, those of an ended epoch counted apart
    /// ([`Places`]): a request still on its way to the stub holds the clock too. A deadline then
    /// passes only when the check moves the clock past it, never while an answer is on its way,
    /// however late the host or a proxy delivers it (decision 0188). A request the setup's
    /// routes answer (a resync over REST) takes no place in flight, so only its exchange is
    /// waited for. What the session still held and the stub had on its way once the watchdog
    /// passed, if it did.
    async fn settled_over_http(&self, carrier: &Carrier) -> Option<String> {
        // What the session held and the stub withheld and had on its way when last looked at,
        // for the breach.
        let counts = Cell::new((0, 0));
        let seen = RefCell::new(Vec::new());
        let over = |c: &Ctx<'_>| {
            let (held, withheld) = (c.places.current(), carrier.withheld_open());
            let open = carrier.on_their_way();
            let over = open.is_empty() && u64::from(held) <= withheld as u64;
            counts.set((held, withheld));
            seen.replace(open);
            over
        };
        if self.until(over).await {
            return None;
        }
        let ((held, withheld), watchdog) = (counts.get(), self.watchdog);
        let open = seen.take();
        let open = if open.is_empty() {
            "nothing".to_owned()
        } else {
            open.join("; ")
        };
        Some(format!(
            "before moving the clock on, the check waited the watchdog's {watchdog:?} by the wall \
             clock for every request the session held in flight to be answered, and the session \
             still held {held} beside any of an ended connection epoch, the stub withholding its \
             answer to {withheld} of this epoch and having this on its way: {open}. A request the \
             session holds that the stub neither has on its way nor withholds is still on its way \
             to the stub, or was written in a frame after the opening, which the stub \
             records and never answers. The check moves the clock only once every HTTP exchange \
             the stub accepted \
             is over, its request read and its response read by the session, and the session \
             holds no request of its current epoch in flight but those whose answer the stub \
             withholds in that epoch, so that no deadline passes while an answer is on its way \
             (decision 0188); from here on it moved the clock without waiting"
        ))
    }

    /// Every outcome the session reported for request `rpc`, in order.
    pub fn outcomes(&self, rpc: RpcId) -> Vec<(Option<ItemRef>, SubmitOutcome)> {
        let events = self.heard.events.borrow();
        let of = |e: &ExecEvent| match e {
            ExecEvent::Outcome {
                rpc: r,
                item,
                outcome,
            } if *r == rpc => Some((item.clone(), outcome.clone())),
            _ => None,
        };
        events.iter().filter_map(of).collect()
    }

    /// Every event the session reported, in order.
    pub fn events(&self) -> Vec<ExecEvent> {
        self.heard.events.borrow().clone()
    }

    /// The connection epoch each event of [`Ctx::events`] came on, in the same order: the
    /// runtime stamps it, so a later epoch's events are a reconnect's (Codex r4225971621).
    pub fn epochs(&self) -> Vec<u32> {
        self.heard.epochs.borrow().clone()
    }

    /// How many of the opening's answers the stub had given, over every connection, when each
    /// event of [`Ctx::events`] was heard, in the same order: an event heard once a
    /// connection's every answer was given came of its last answer or of what followed, since
    /// on a reconnect that answer is given only once the session has handled every frame
    /// before it (`Live::run_epochs`; Codex r4226277849).
    pub fn opened(&self) -> Vec<usize> {
        self.heard.opened.borrow().clone()
    }

    /// How many frames the stub answers as each connection opens.
    pub fn opening(&self) -> usize {
        self.opening
    }

    /// Whether the session made an HTTP request of the stub that the setup's router answered, in
    /// no order with what the stub sends on the session's socket: a venue doing so may resync
    /// over REST. Not a command or a refresh the setup's replier answers over HTTP, whose answers
    /// the stub orders with its frames (decision 0188, reading such a request as 0085 does), nor
    /// a login (decision 0195), which comes before the opening it is for.
    pub fn over_http(&self) -> bool {
        self.routed.load(Ordering::SeqCst) > 0
    }

    /// How many requests the stub received that carry `cid` as the venue's wire spells it
    /// (Codex r4222138042: a request rebuilt and signed again is another frame carrying the same
    /// order): every frame on every connection of the session, whatever the setup tells it to
    /// carry, and over HTTP each command's body too; where none does, the venue does not send
    /// our id as text, and the requests equal to the first the check sent (the first frame after
    /// the opening, or over HTTP the first command, the one request a check sends that carries
    /// `cid`) are counted instead.
    pub fn written(&self, cid: ClientOrderId) -> usize {
        let mut all = self.frames();
        if let Answering::Served(carrier) = &self.answering {
            all.extend(carrier.commands().into_iter().map(Frame::Binary));
        }
        let wire = encode_cid(&self.oms.order.client_id, cid).ok();
        let carries = |f: &Frame| {
            let bytes = match f {
                Frame::Text(t) => t.as_bytes(),
                Frame::Binary(b) => b,
            };
            let wire = wire.as_ref().map_or(&[][..], |w| w.as_bytes());
            !wire.is_empty() && bytes.windows(wire.len()).any(|w| w == wire)
        };
        match all.iter().filter(|f| carries(f)).count() {
            0 => {
                let (frames, first) = self.requests();
                let request = frames.get(first);
                frames.iter().filter(|f| Some(*f) == request).count()
            }
            times => times,
        }
    }

    /// How many requests the stub received beyond the opening's frames and one for each request
    /// the check sent: frames, and commands over HTTP, the session wrote that no step of the
    /// check asked for, which a check that never moves the clock after its last request expects
    /// none of (Codex r4224021315). A frame the setup tells to be the session's own is none.
    pub fn unasked(&self) -> usize {
        let asked = self.opening + self.sent.get();
        self.requests().0.len().saturating_sub(asked)
    }

    /// Every frame the stub received but those it tells to be the session's own (a dead-man
    /// refresh, a read of the codec's), then over HTTP each command's body as a binary frame, and
    /// where the first request the check sent is among them.
    fn requests(&self) -> (Vec<Frame>, usize) {
        let mut frames = self.frames();
        let first = match &self.answering {
            Answering::Script(_) => self.opening,
            Answering::Served(carrier) if carrier.in_frames() => {
                let conns = self.server.connections().into_iter();
                let asked = conns.map(|c| carrier.asked_in_frames(c.received, self.opening));
                frames = asked.flatten().collect();
                self.opening
            }
            Answering::Served(carrier) => {
                let first = frames.len();
                frames.extend(carrier.commands().into_iter().map(Frame::Binary));
                first
            }
        };
        (frames, first)
    }

    /// Every frame the stub received, on every connection the session opened, in accept order
    /// (Codex r4222379985: a request written again after a reconnect counts too).
    pub fn frames(&self) -> Vec<Frame> {
        let conns = self.server.connections();
        conns.into_iter().flat_map(|c| c.received).collect()
    }
}

/// An fbc-oms registry armed on the setup's first instrument after a resync that showed the
/// account flat with nothing resting, with the owner's Start, its leases taken in a directory
/// of its own: every order command a check sends is one it built and authorized, through its
/// public path (`Registry::authorize`), as a live consumer's are.
pub(crate) struct Oms {
    reg: Registry,
    order: OrderCaps,
    shape: Shape,
    cids: Vec<ClientOrderId>,
    /// Declared last, so the registry's leases are given up before their directory goes.
    _dir: LeaseDir,
}

/// A directory of the suite's own for leases, removed when dropped.
struct LeaseDir {
    path: PathBuf,
    /// Its name, no other's, which names the account its leases are on.
    name: String,
}

impl LeaseDir {
    fn new(what: &str) -> LeaseDir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let k = NEXT.fetch_add(1, Ordering::Relaxed);
        let name = format!("fbc-conformance-{what}-{}-{k}", std::process::id());
        let path = std::env::temp_dir().join(&name);
        fs::create_dir_all(&path).expect("a directory of the suite's own");
        LeaseDir { path, name }
    }

    /// The lease on its account on `venue`.
    fn account(&self, venue: &str) -> AccountLease {
        let lease = AccountLease::acquire(&self.path, venue, &self.name);
        lease.expect("an account lease in a directory of the suite's own")
    }
}

impl Drop for LeaseDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

impl Oms {
    /// The registry for `venue`'s account, armed on the harness's instrument, with room for
    /// `orders` orders.
    fn new(h: &Harness<'_>, venue: &str, order: &OrderCaps, orders: usize) -> Result<Oms, Failure> {
        let dir = LeaseDir::new("oms");
        let Some(shape) = Shape::plain(order) else {
            let what = "declares no order of a kind, time in force and channel it allows";
            return Err(h.fail("OrderCaps", what));
        };
        let spec = h.specs().get(h.inst).expect("the harness's instrument");
        let symbol = spec.venue_symbol.clone();
        let keys = LeaseKeys::new(venue, &dir.name, order).with_market(h.inst, symbol.clone());
        let room = i64::try_from(orders).expect("a count of orders");
        let cap = h.qty.get().saturating_mul(room);
        let cap = Some(Lots::new(cap).expect("a count"));
        let limits = MarketCapsConfig {
            inventory: cap,
            resting: cap,
        };
        let pre_trade = PreTradeCaps::new().with_market(h.inst, limits);
        let pre_trade = pre_trade.expect("positive caps");
        let mut reg = Registry::with_caps(pre_trade).with_lease_keys(keys);
        // Bound to the session's account before anything is built, as a live consumer binds
        // its registry (decision 0082): every authorization is for that account alone.
        reg.bind_account(ACCT)
            .expect("a fresh registry binds to any account");
        let snap = ResyncSnapshot {
            watermark: WallNs(1_000),
            requested_at: MonoNs(1_000),
            orders: Vec::new(),
            positions: vec![(h.inst, SignedLots(0))],
        };
        let second = Duration::from_secs(1);
        let ladder = LadderConfig::new(second, Duration::ZERO, 10 * second, 1);
        let ladder = ladder.expect("a valid ladder");
        let key = OrderKey {
            venue: None,
            ingest: 1,
        };
        // A snapshot of the suite's own making: flat, nothing resting, one position. The suite
        // made it and the stub answers flat by construction, so it is taken as trustworthy
        // whatever the venue declares of its own snapshots (decision 0087): under a venue's
        // `Untrustworthy` or `None` the resync would seed no position and the owner's Start
        // would refuse `PositionUnknown` before any check exercised the venue. The venue's own
        // caps still build and authorize every command.
        let ours = OrderCaps {
            snapshot_source: SnapshotSource::Trustworthy,
            ..order.clone()
        };
        let resynced = reg.resync(&ladder, &ours, &snap, key);
        resynced.expect("a flat resync is taken");
        let market = MarketLease::acquire(&dir.path, venue, &dir.name, &symbol);
        let market = market.expect("a market lease in a directory of the suite's own");
        let leases = Leases::market(market).with_account(dir.account(venue));
        let started = reg.start(h.inst, leases);
        let refused = |e| h.fail("fbc-oms", format!("refused the owner's Start: {e:?}"));
        started.map_err(refused)?;
        let cids = h
            .cids(orders)
            .expect("ids minted under the suite's own lease");
        Ok(Oms {
            reg,
            order: order.clone(),
            shape,
            cids,
            _dir: dir,
        })
    }

    /// The next of our client ids.
    fn cid(&mut self) -> ClientOrderId {
        // No check places more orders than it asked room for (`Live::orders`).
        self.cids.remove(0)
    }

    /// A buy of the plainest shape the caps allow, at the harness's price and size.
    fn new_order(&mut self, h: &Harness<'_>) -> NewOrder {
        let kind = match self.shape.kind {
            OrderKindTag::Limit => OrderKind::Limit { px: h.px },
            OrderKindTag::Market => OrderKind::Market,
        };
        NewOrder {
            cid: self.cid(),
            inst: h.inst,
            side: Side::Buy,
            kind,
            qty: h.qty,
            tif: self.shape.tif,
            channel: self.shape.channel,
            post_only: self.shape.post_only,
            reduce_only: self.shape.reduce_only,
            reducing: false,
        }
    }

    /// A placement, built and authorized: its client id and authorization.
    pub fn place(&mut self, h: &Harness<'_>) -> Result<(ClientOrderId, Authorization), Failure> {
        let order = self.new_order(h);
        let cid = order.cid;
        let cmd = self.reg.place(order);
        let cmd = cmd.map_err(|e| h.fail("fbc-oms", format!("refused a placement: {e:?}")))?;
        Ok((cid, self.authorize(h, cmd)?))
    }

    /// A batch of `n` placements, built and authorized: their client ids and its authorization.
    pub fn batch(
        &mut self,
        h: &Harness<'_>,
        n: usize,
    ) -> Result<(Vec<ClientOrderId>, Authorization), Failure> {
        let orders: Vec<_> = (0..n).map(|_| self.new_order(h)).collect();
        let cids = orders.iter().map(|o| o.cid).collect();
        let plan = self.reg.place_batch(orders).expect("a batch of one market");
        let cmd = plan.command.filter(|_| plan.refused.is_empty());
        let refused = || h.fail("fbc-oms", format!("refused items: {:?}", plan.refused));
        Ok((cids, self.authorize(h, cmd.ok_or_else(refused)?)?))
    }

    /// The session's `events` applied in the order reported, as a live consumer applies them:
    /// each outcome of request `rpc`, order `cid`'s placement, and each order update
    /// (Codex r4222779025). An outcome for the whole request is its one item's (Codex
    /// r4222379990).
    pub fn replay(
        &mut self,
        h: &Harness<'_>,
        cid: ClientOrderId,
        rpc: RpcId,
        events: &[ExecEvent],
    ) -> Result<(), Failure> {
        let whole = ItemRef {
            idx: 0,
            cid: None,
            vid: None,
        };
        for (ingest, event) in (0..).zip(events) {
            match event {
                ExecEvent::Outcome {
                    rpc: r,
                    item,
                    outcome,
                } if *r == rpc => {
                    let item = item.as_ref().unwrap_or(&whole);
                    let now = MonoNs(2_000);
                    let applied = self.reg.on_outcome(cid, OrderOp::Place, item, outcome, now);
                    let refused =
                        |e| h.fail("fbc-oms", format!("refused the placement's outcome: {e:?}"));
                    applied.map_err(refused)?;
                }
                ExecEvent::Order(u) => {
                    let key = OrderKey {
                        venue: None,
                        ingest,
                    };
                    self.reg.apply_update(u, key);
                }
                _ => {}
            }
        }
        Ok(())
    }

    /// The post-only and reduce-only flags of every order it builds.
    pub fn flags(&self) -> (bool, bool) {
        (self.shape.post_only, self.shape.reduce_only)
    }

    /// The venue id fbc-oms knows order `cid` by, if any.
    pub fn vid(&self, cid: ClientOrderId) -> Option<VenueOrderId> {
        self.reg.get(cid).and_then(|o| o.vid().cloned())
    }

    /// An amend of resting order `cid` to `px` and `qty`, built and authorized.
    pub fn amend(
        &mut self,
        h: &Harness<'_>,
        cid: ClientOrderId,
        px: Ticks,
        qty: Lots,
    ) -> Result<Authorization, Failure> {
        let live = self.reg.live(cid);
        let live = live.map_err(|e| h.fail("fbc-oms", format!("no live order: {e:?}")))?;
        let cmd = live.amend(&self.order, px, qty, false);
        let cmd = cmd.map_err(|e| h.fail("fbc-oms", format!("refused the amend: {e:?}")))?;
        self.authorize(h, cmd)
    }

    fn authorize(
        &mut self,
        h: &Harness<'_>,
        cmd: fbc_oms::PermittedCommand,
    ) -> Result<Authorization, Failure> {
        let auth = self.reg.authorize(ACCT, cmd);
        auth.map_err(|e| h.fail("fbc-oms", format!("refused to authorize: {e:?}")))
    }
}
