//! FBC-ry5q: GRVT's order entry whole, as a consumer runs it. fbc-runtime's order-entry session on the
//! GRVT factory, fbc-live's link and fbc-oms's registry, against a model of the account on the conformance
//! stub (`tests/stub/mod.rs`), on a clock that moves only when the test moves it:
//!
//! - it logs in, places, fills, loses its connection, logs in again, resyncs, cancels and refreshes the
//!   account's timer, each trade counted once; and its journal, replayed, gives the same events and the
//!   same frames byte for byte;
//! - a place never answered ends `Unknown` and is not sent again: it is found resting, or, once nothing can
//!   still come of it, ended as never received (decision 0198);
//! - a reconnect places nothing, and what the account's timer cancelled meanwhile is found ended;
//! - a place answered `PENDING` is accepted for good, or refused, by what the stream says after it;
//! - a position the account already holds is the market's from the first resync, with no hand seed
//!   (decision 0201 item 2);
//! - each refusal of `fixtures/grvt/conformance/reject_coverage/table.txt` reaches the consumer.
//!
//! The others but the first go past the suite's `unknown_on_timeout`, `resync_after_reconnect`, `two_phase_ack` and
//! `reject_coverage` (`tests/conformance.rs`): here a registry and a link hear what the session tells.

mod common;
mod orders;
#[path = "conformance/setup.rs"]
#[allow(dead_code)]
mod setup;
mod signing_vectors;
mod stub;
mod wire;

use std::cell::RefCell;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use fbc_conformance::suite::Answer;
use fbc_conformance::{Frame, Pusher, Responder, StubServer, WsScript};
use fbc_core::{
    AccountKey, AccountLease, AckLevel, CidMint, ClientOrderId, ConnKey, Envelope, ExecEvent, Lots,
    MarketLease, NamespaceLease, NewOrder, RejectKind, RpcId, SubmitHandle, SubmitOutcome,
    VenueCommand, VenueConfig, VenueOrderSnapshot, WallNs,
};
use fbc_journal::{JournalReader, JournalWriter, RedactionKey, SinkConfig, journal_queue};
use fbc_live::link::{Link, LinkHandler, Note, OnDemand};
use fbc_oms::{
    CancelChoice, FillLedger, LadderConfig, LeaseKeys, Leases, LedgerConfig, MarketCapsConfig,
    OrdState, PreTradeCaps, Registry, TerminalKind,
};
use fbc_runtime::{
    Connector, DeadManAuthority, EndCause, ExecHandler, ExecOrders, ExecReplay, ExecReplayConfig,
    ExecSession, ExecSessionConfig, InFlight, IngestClock, Journal, LoginFailure, OnDemandResync,
    ProxyConfig, RandomNonces, Randomness, RandomnessFailed, RateLimiter, ReconnectPacing,
    ReservedBound, ResyncDeadline, ResyncRefusal, RpcIds, SafetyReserve, WallClock, WriteStall,
};
use fbc_venue_grvt::Grvt as Factory;
use fbc_venue_grvt::exec::{self, KEY_ORDER_EXPIRY, Meaning, REFUSALS, Request};
use serde_json::Value;

use common::{BTC, btc_qty};
use orders::{OWN, START};
use setup::DEAD_MAN;
use stub::{Grvt, Place};

static GRVT: Factory = Factory;

const ACCT: AccountKey = AccountKey::new(3);
/// The name the account's leases are taken under.
const DESK: &str = "desk";
const SHARD: u16 = 1;
/// How long, by the wall clock, a wait lasts before the test fails.
const WATCHDOG: Duration = Duration::from_secs(10);

/// A directory of the test's own, removed when dropped.
struct Dir(PathBuf);

impl Dir {
    fn new() -> Dir {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("fbc-grvt-session-{}-{n}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        Dir(dir)
    }
}

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// This machine's wall clock, moved by the test.
struct Clock(Arc<AtomicI64>);

impl WallClock for Clock {
    fn now(&self) -> WallNs {
        WallNs(self.0.load(Ordering::Relaxed))
    }
}

/// Draws that are not random, and never the same twice.
struct Draws(u32);

impl Randomness for Draws {
    fn draw(&mut self) -> Result<u32, RandomnessFailed> {
        self.0 = self.0.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        Ok(self.0)
    }
}

/// The link, and every event as the session handed it on.
struct Tap {
    inner: LinkHandler,
    heard: Rc<RefCell<Vec<String>>>,
}

impl ExecHandler for Tap {
    fn on_exec(&mut self, env: Envelope<ExecEvent>) {
        self.heard.borrow_mut().push(format!("{env:?}"));
        self.inner.on_exec(env);
    }

    fn on_epoch_end(&mut self, key: ConnKey) {
        self.heard.borrow_mut().push(format!("{key:?} ended"));
        self.inner.on_epoch_end(key);
    }

    fn on_epoch_cause(&mut self, key: ConnKey, cause: &EndCause) {
        self.inner.on_epoch_cause(key, cause);
    }

    fn on_submitted(&mut self, handle: SubmitHandle) {
        self.inner.on_submitted(handle);
    }

    fn on_unprotected(&mut self, orders: &[VenueOrderSnapshot]) {
        self.inner.on_unprotected(orders);
    }

    fn on_decode_error(&mut self, key: ConnKey) {
        self.heard.borrow_mut().push(format!("{key:?} unread"));
        self.inner.on_decode_error(key);
    }

    fn on_login_failed(&mut self, key: ConnKey, failure: &LoginFailure) {
        self.inner.on_login_failed(key, failure);
    }

    fn on_resync(&mut self, report: OnDemandResync) {
        self.inner.on_resync(report);
    }
}

fn tap(link: &Rc<RefCell<Link>>) -> (Tap, Rc<RefCell<Vec<String>>>) {
    let heard = Rc::new(RefCell::new(Vec::new()));
    let inner = LinkHandler {
        link: Rc::clone(link),
        wake: Box::new(|| {}),
    };
    let tap = Tap {
        inner,
        heard: Rc::clone(&heard),
    };
    (tap, heard)
}

/// The account's link: one market, whose position the first resync gives (decisions 0055 and 0201 item 2).
fn link() -> Link {
    let caps = exec::caps().order;
    let symbol = common::specs().get(BTC).unwrap().venue_symbol.clone();
    let keys = LeaseKeys::new("GRVT", DESK, &caps).with_market(BTC, symbol);
    let cap = Some(btc_qty("50"));
    let limits = MarketCapsConfig {
        inventory: cap,
        resting: cap,
    };
    let pre = PreTradeCaps::new().with_market(BTC, limits).unwrap();
    let mut reg = Registry::with_caps(pre).with_lease_keys(keys);
    reg.bind_account(ACCT).unwrap();
    let ledger = LedgerConfig {
        max_age: Duration::from_secs(86_400),
        max_entries: 10_000,
    };
    let secs = Duration::from_secs;
    let ladder = LadderConfig::new(secs(5), secs(1), secs(3_600), 2).unwrap();
    Link::new(
        reg,
        FillLedger::new(ledger, WallNs(START)).unwrap(),
        caps,
        ladder,
    )
}

fn authority() -> DeadManAuthority {
    DeadManAuthority::for_account(ACCT, "GRVT", DESK, [BTC])
}

/// What a scenario drives.
struct Run {
    link: Rc<RefCell<Link>>,
    orders: ExecOrders,
    grvt: Arc<Mutex<Grvt>>,
    pusher: Pusher,
    server: StubServer,
    wall: Arc<AtomicI64>,
    mint: CidMint,
    /// Each command sent, by its request.
    sent: Rc<RefCell<HashMap<RpcId, VenueCommand>>>,
    dir: Dir,
}

impl Run {
    fn grvt(&self) -> MutexGuard<'_, Grvt> {
        self.grvt.lock().unwrap()
    }

    /// Lets the session and the stub run, the clock still, until `done` holds.
    async fn until(&self, what: &str, done: impl Fn(&Run) -> bool) {
        let give_up = std::time::Instant::now() + WATCHDOG;
        while !done(self) {
            let failed = self.server.failures();
            assert!(failed.is_empty(), "{failed:?}");
            if std::time::Instant::now() >= give_up {
                let logins = self.link.borrow_mut().take_login_failures();
                let link = self.link.borrow();
                let notes = link.notes();
                panic!(
                    "never {what}: {logins:?} {notes:?} {:?} {:?}",
                    self.server.http_requests(),
                    self.server.connections()
                );
            }
            tokio::task::yield_now().await;
        }
    }

    /// The connection the session is on, by the order the stub accepted it.
    fn conn(&self) -> Option<usize> {
        let conns = self.server.connections();
        let last = conns.len().checked_sub(1)?;
        (conns[last].open && conns[last].upgraded).then_some(last)
    }

    /// Lets every frame already on its way be read, and what each brings.
    async fn settle(&self) {
        let written = |r: &Run| {
            let conns = r.server.connections();
            conns.iter().map(|conn| conn.received.len()).sum::<usize>()
        };
        loop {
            let before = written(self);
            for _ in 0..200 {
                tokio::task::yield_now().await;
            }
            if let Some(conn) = self.conn() {
                self.pusher.barrier(conn).await;
                self.pusher.barrier(conn).await;
            }
            if written(self) == before {
                return;
            }
        }
    }

    /// Moves every clock on by `secs`, a second at a time.
    async fn advance(&self, secs: u64) {
        for _ in 0..secs {
            self.wall.fetch_add(1_000_000_000, Ordering::Relaxed);
            tokio::time::advance(Duration::from_secs(1)).await;
            self.settle().await;
        }
    }

    /// Up, resynced and behind the account's timer, then the owner's Start.
    async fn start(&self) {
        self.until("ready", |r| r.orders.may_place()).await;
        let symbol = common::specs().get(BTC).unwrap().venue_symbol.clone();
        let market = MarketLease::acquire(&self.dir.0, "GRVT", DESK, &symbol).unwrap();
        let mut link = self.link.borrow_mut();
        link.reg().start(BTC, Leases::market(market)).unwrap();
    }

    fn submit(&self, auth: fbc_oms::Authorization) -> RpcId {
        let command = auth.command().clone();
        let rpc = self.link.borrow_mut().submit(&self.orders, auth).unwrap();
        self.sent.borrow_mut().insert(rpc, command);
        rpc
    }

    /// [`orders::order`] placed under the next client id.
    fn place(&mut self) -> (ClientOrderId, RpcId) {
        let cid = self.mint.mint().unwrap();
        let order = NewOrder {
            cid,
            ..orders::order()
        };
        let auth = {
            let mut link = self.link.borrow_mut();
            let cmd = link.reg().place(order).unwrap();
            link.reg().authorize(ACCT, cmd).unwrap()
        };
        (cid, self.submit(auth))
    }

    fn cancel(&self, cid: ClientOrderId) -> RpcId {
        let auth = {
            let mut link = self.link.borrow_mut();
            let permit = link.reg().cancellable(cid).unwrap();
            let CancelChoice::Send(cmd) = permit.cancel(&exec::caps().order) else {
                panic!("it has an id to be cancelled by")
            };
            link.reg().authorize(ACCT, cmd).unwrap()
        };
        self.submit(auth)
    }

    /// The outcomes heard of request `rpc`, in order.
    fn outcomes(&self, rpc: RpcId) -> Vec<SubmitOutcome> {
        let link = self.link.borrow();
        let of = link.notes().iter().filter_map(|note| match note {
            Note::Outcome {
                rpc: of, outcome, ..
            } if *of == rpc => Some(outcome.clone()),
            _ => None,
        });
        of.collect()
    }

    fn state(&self, cid: ClientOrderId) -> OrdState {
        self.link.borrow().registry().get(cid).unwrap().state()
    }

    fn position(&self) -> i64 {
        self.link.borrow().registry().position(BTC).unwrap().0
    }

    /// How many resyncs were applied.
    fn resyncs(&self) -> usize {
        let link = self.link.borrow();
        let applied = |note: &&Note| matches!(note, Note::Resynced { .. });
        link.notes().iter().filter(applied).count()
    }

    async fn push(&self, frames: impl IntoIterator<Item = Value>) {
        let conn = self.conn().expect("connected");
        for frame in frames {
            let frame = Frame::Text(frame.to_string());
            self.pusher.push(conn, frame).await.unwrap();
        }
        self.settle().await;
    }

    /// GRVT closes the connection, and the next one comes up after its pacing.
    async fn drop_connection(&self) {
        let conn = self.conn().expect("connected");
        let resyncs = self.resyncs();
        self.pusher.close(conn).await.unwrap();
        self.until("closed", |r| !r.server.connections()[conn].open)
            .await;
        self.until("noticed", |r| !r.orders.may_place()).await;
        self.advance(1).await;
        self.until("up again", |r| {
            r.resyncs() > resyncs && r.orders.may_place()
        })
        .await;
    }

    /// The places GRVT was sent.
    fn creates(&self) -> usize {
        let grvt = self.grvt();
        let create = |c: &&Value| c["method"] == "v1/create_order";
        grvt.commands.iter().filter(create).count()
    }

    fn problems(&self) -> Vec<String> {
        let link = self.link.borrow();
        let told = link.notes().iter().filter_map(|note| match note {
            Note::Problem(what) => Some(what.clone()),
            _ => None,
        });
        told.collect()
    }
}

/// What a scenario leaves: the session's configuration, what it handed on and the commands it sent.
struct Played {
    cfg: VenueConfig,
    heard: Vec<String>,
    sent: HashMap<RpcId, VenueCommand>,
}

/// Runs `scenario` on a session whose orders expire `expiry` after they are sent, journaled under
/// `journal` when given.
fn play(expiry: &str, journal: Option<&Path>, scenario: impl AsyncFnOnce(&mut Run)) -> Played {
    play_on(Grvt::default(), expiry, journal, scenario)
}

/// [`play`] on an account that is already so.
fn play_on(
    grvt: Grvt,
    expiry: &str,
    journal: Option<&Path>,
    scenario: impl AsyncFnOnce(&mut Run),
) -> Played {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .start_paused(true)
        .build()
        .unwrap();
    rt.block_on(async {
        // A blocked thread keeps the paused clock from moving by itself.
        let (thaw, frozen) = std::sync::mpsc::channel::<()>();
        tokio::task::spawn_blocking(move || frozen.recv());
        let grvt = Arc::new(Mutex::new(grvt));
        let wall = Arc::clone(&grvt.lock().unwrap().wall);
        let served = Arc::clone(&grvt);
        let (script, pusher) = WsScript::serving(move |_| {
            let grvt = Arc::clone(&served);
            Responder::new(move |frame| {
                let answers = grvt.lock().unwrap().take(&stub::read(frame)?)?;
                let text = |answer: Value| Frame::Text(answer.to_string());
                Ok(answers.into_iter().map(text).collect())
            })
        });
        let server = StubServer::start(script, stub::router()).await.unwrap();
        let mut cfg = wire::config();
        cfg.insert(KEY_ORDER_EXPIRY, expiry);
        setup::point(&mut cfg, &server);

        let dir = Dir::new();
        let link = Rc::new(RefCell::new(link()));
        let (handler, heard) = tap(&link);
        let ms = Duration::from_millis;
        let bound = ReservedBound::new(256, 64).unwrap();
        let reserve = SafetyReserve::percent(10).unwrap();
        let config = ExecSessionConfig {
            venue: &GRVT,
            cfg: cfg.clone(),
            creds: wire::secrets(),
            acct: ACCT,
            account_wide_cod_authority: None,
            dead_man: Some(DEAD_MAN),
            dead_man_authority: Some(authority()),
            dead_man_lease: Some(AccountLease::acquire(&dir.0, "GRVT", DESK).unwrap()),
            rpc_ids: RpcIds::default(),
            ns: OWN,
            specs: common::specs(),
            connector: Connector::new(ProxyConfig::Direct),
            pacing: ReconnectPacing::new(ms(10), ms(100), 5, ms(60_000), ms(10_000)).unwrap(),
            clock: IngestClock::with_wall(Clock(Arc::clone(&wall))),
            nonces: Box::new(RandomNonces::new(Draws(1))),
            nonce_source: fbc_journal::NonceSourceId(1),
            conn: 0,
            limiter: RateLimiter::new(&exec::limits(), reserve).unwrap(),
            write_stall: WriteStall::new(ms(10_000)).unwrap(),
            resync_deadline: ResyncDeadline::new(ms(60_000)).unwrap(),
            liveness: fbc_runtime::Liveness::new(Duration::MAX, ms(1)).unwrap(),
            http_max_body: 1 << 20,
            http_keep: fbc_runtime::HttpKeep::none(),
            outbound: bound,
            in_flight: InFlight::new(bound),
        };
        let (mut session, control) = ExecSession::new(config, handler).unwrap();
        let writer = journal.map(|root| {
            let key = Arc::new(RedactionKey::new(&[7; 32]).unwrap());
            let sink = SinkConfig {
                budget_bytes: 4 << 20,
                soft_limit_pct: 85,
            };
            let (queue, drain) = journal_queue(sink, Arc::clone(&key)).unwrap();
            session.set_journal(Journal::new(Rc::new(RefCell::new(queue))));
            drain
                .spawn(JournalWriter::create(root, SHARD, key).unwrap())
                .unwrap()
        });
        link.borrow_mut().attach(session.orders(), ACCT);
        let lease = NamespaceLease::acquire(&dir.0, ACCT, OWN).unwrap();
        let sent = Rc::new(RefCell::new(HashMap::new()));
        let mut run = Run {
            link,
            orders: session.orders(),
            grvt,
            pusher,
            server,
            wall,
            mint: CidMint::new(lease, exec::caps().order.client_id, 0, 0, WallNs(START)),
            sent: Rc::clone(&sent),
            dir,
        };
        let driven = async {
            run.start().await;
            scenario(&mut run).await;
            assert_eq!(run.problems(), Vec::<String>::new());
            assert!(run.server.failures().is_empty());
            drop(control);
        };
        let (ran, ()) = tokio::join!(session.run(), driven);
        drop(thaw);
        ran.unwrap();
        drop(session);
        if let Some(writer) = writer {
            writer.close().unwrap();
        }
        let heard = heard.borrow().clone();
        let sent = sent.borrow().clone();
        Played { cfg, heard, sent }
    })
}

const HOUR: &str = "3600000ms";

fn accepted(level: AckLevel, outcome: &SubmitOutcome) -> bool {
    matches!(outcome, SubmitOutcome::Accepted { ack: of, .. } if *of == level)
}

#[test]
fn an_order_fills_across_a_reconnect_each_trade_counted_once_and_its_journal_replays_the_same() {
    let root = Dir::new();
    let journal = root.0.join("journal");
    let played = play(HOUR, Some(&journal), async |run| {
        // The timer was set before anything could be placed.
        assert_eq!(run.grvt().refreshes.len(), 1);
        let (cid, rpc) = run.place();
        run.until("accepted", |r| !r.outcomes(rpc).is_empty()).await;
        assert!(accepted(AckLevel::Final, &run.outcomes(rpc)[0]));
        run.settle().await;
        assert_eq!(run.state(cid), OrdState::Open);

        // One trade heard live, and one while the connection is down.
        let frames = run.grvt().trades(1, "0.1", "0.1");
        run.push(frames).await;
        assert_eq!(run.position(), btc_qty("0.1").get());
        run.advance(1).await;
        let conn = run.conn().unwrap();
        run.pusher.close(conn).await.unwrap();
        run.until("noticed", |r| !r.orders.may_place()).await;
        let _missed = run.grvt().trades(1, "0.05", "0.15");
        run.advance(1).await;
        run.until("up again", |r| r.orders.may_place()).await;
        run.settle().await;
        assert_eq!(run.position(), btc_qty("0.15").get());
        assert_eq!(run.resyncs(), 2);
        assert_eq!(run.creates(), 1);

        // Both trades are in the history its later looks read, and neither counts again.
        run.advance(45).await;
        assert_eq!(run.position(), btc_qty("0.15").get());
        assert_eq!(run.state(cid), OrdState::PartiallyFilled);
        // Two connections' first refreshes, and two each 20 s of the second.
        assert_eq!(run.grvt().refreshes.len(), 4);

        // The cancel's answer ends nothing: the order's own event does.
        let rpc = run.cancel(cid);
        run.until("cancelled", |r| {
            matches!(r.state(cid), OrdState::Terminal(_))
        })
        .await;
        assert_eq!(
            run.state(cid),
            OrdState::Terminal(TerminalKind::Canceled(fbc_core::CancelReason::Requested))
        );
        assert!(accepted(AckLevel::Provisional, &run.outcomes(rpc)[0]));
        assert_eq!(run.position(), btc_qty("0.15").get());
        let link = run.link.borrow();
        let order = link.registry().get(cid).unwrap();
        assert_eq!(order.cum_fills(), btc_qty("0.15"));
        assert_eq!(order.cum_venue(), btc_qty("0.15"));
    });

    let replayed = Rc::new(RefCell::new(link()));
    let (handler, heard) = tap(&replayed);
    let config = ExecReplayConfig {
        venue: &GRVT,
        cfg: played.cfg,
        creds: wire::secrets(),
        ns: OWN,
        specs: common::specs(),
        conn: 0,
        compare_outbound: true,
        dead_man: Some(DEAD_MAN),
        dead_man_authority: Some(authority()),
    };
    let (mut replay, _control) = ExecReplay::new(config, handler).unwrap();
    let sent = played.sent;
    replay.set_commands(move |rpc| sent.get(&rpc).cloned());
    replay
        .run(JournalReader::open(&journal, SHARD).unwrap())
        .unwrap();
    assert_eq!(replay.counters().epochs, 2);
    assert_eq!(replay.counters().decode_errors, 0);
    let exact = replay.exact().unwrap();
    assert!(exact.is_exact(), "{exact:?}");
    // The last epoch's end is the consumer's stop, which a replay does not reach.
    let heard = heard.borrow();
    assert!(played.heard.len() > 20);
    assert_eq!(*heard, played.heard[..heard.len()]);
    assert!(played.heard.len() - heard.len() <= 1);
}

#[test]
fn a_place_never_answered_is_unknown_and_never_sent_again() {
    play("30000ms", None, async |run| {
        // One rests and its answer is lost; the other never reached GRVT.
        let places = [Place::RestsUnanswered, Place::As(Answer::Silent)];
        run.grvt().places.extend(places);
        let (rests, first) = run.place();
        let (lost, second) = run.place();
        run.settle().await;
        assert_eq!(run.outcomes(first), []);
        run.advance(5).await;
        assert_eq!(run.outcomes(first), [SubmitOutcome::Unknown]);
        assert_eq!(run.outcomes(second), [SubmitOutcome::Unknown]);

        // The ladder's query finds the first resting; nothing is found of the second.
        run.advance(1).await;
        {
            let mut link = run.link.borrow_mut();
            let (now, _) = link.now().unwrap();
            let pass = link.ladder(&run.orders, now);
            assert_eq!(pass.queries.len(), 2, "{pass:?}");
        }
        run.settle().await;
        run.advance(9).await;
        assert_eq!(run.state(rests), OrdState::Open);
        assert_eq!(run.state(lost), OrdState::Unknown);
        // It expired 30 s after it was sent, and 10 s later nothing can still come of it (0198).
        run.advance(24).await;
        assert_eq!(run.state(lost), OrdState::Unknown);
        run.advance(16).await;
        assert!(matches!(run.state(lost), OrdState::Terminal(_)));
        assert_eq!(run.state(rests), OrdState::Open);
        assert_eq!(run.creates(), 2);
    });
}

#[test]
fn a_reconnect_places_nothing_and_finds_what_the_timer_cancelled() {
    play(HOUR, None, async |run| {
        let (first, rpc) = run.place();
        let (second, _) = run.place();
        run.until("accepted", |r| !r.outcomes(rpc).is_empty()).await;
        run.settle().await;
        run.drop_connection().await;
        run.settle().await;
        assert_eq!(run.creates(), 2);
        assert_eq!(run.state(first), OrdState::Open);
        assert_eq!(run.state(second), OrdState::Open);
        // Each connection asked all of its own: three subscriptions and the resync's four reads.
        let reads = run.grvt().reads.clone();
        let subscribed = reads.iter().filter(|r| r["method"] == "subscribe").count();
        assert_eq!(subscribed, 6);

        // The timer runs out at GRVT with nobody told.
        let conn = run.conn().unwrap();
        run.pusher.close(conn).await.unwrap();
        run.until("noticed", |r| !r.orders.may_place()).await;
        run.grvt().armed = Some(0);
        run.advance(1).await;
        run.until("up again", |r| r.orders.may_place()).await;
        run.settle().await;
        let ended = OrdState::Terminal(TerminalKind::Canceled(fbc_core::CancelReason::Disconnect));
        assert_eq!(run.state(first), ended);
        assert_eq!(run.state(second), ended);
        assert_eq!(run.creates(), 2);
    });
}

#[test]
fn a_pending_place_is_accepted_for_good_or_refused_by_what_the_stream_says_after_it() {
    play(HOUR, None, async |run| {
        run.grvt().places.extend([Place::Pending, Place::Pending]);
        let (taken, first) = run.place();
        let (refused, second) = run.place();
        run.until("answered", |r| !r.outcomes(second).is_empty())
            .await;
        for rpc in [first, second] {
            let heard = run.outcomes(rpc);
            assert_eq!(heard.len(), 1);
            assert!(accepted(AckLevel::Provisional, &heard[0]), "{heard:?}");
        }
        let opened = run.grvt().opens(1);
        let ended = run.grvt().refuses(2, "BELOW_MARGIN");
        run.push([opened, ended]).await;
        assert_eq!(run.state(taken), OrdState::Open);
        assert!(accepted(
            AckLevel::Final,
            run.outcomes(first).last().unwrap()
        ));
        assert!(matches!(run.state(refused), OrdState::Terminal(_)));
        let link = run.link.borrow();
        let refusals = link.notes().iter().filter_map(|note| match note {
            Note::AsyncReject { reject, .. } => Some(reject.kind),
            _ => None,
        });
        assert_eq!(refusals.collect::<Vec<_>>(), [RejectKind::Margin]);
    });
}

#[test]
fn each_documented_refusal_reaches_the_consumer() {
    let path = Path::new(setup::FIXTURES).join("reject_coverage/table.txt");
    let text = std::fs::read_to_string(path).unwrap();
    let rows = text.lines().filter(|line| !line.starts_with('#'));
    let table: Vec<_> = rows.map(|line| line.split_once("  ").unwrap()).collect();
    // The table is whole: it lists each code that refuses a place, but the one that ends the connection.
    let listed: Vec<_> = table
        .iter()
        .map(|(code, _)| code.parse::<u16>().unwrap())
        .collect();
    let refuses = |row: &&exec::Refusal| {
        row.of.contains(&Request::Create)
            && matches!(row.means, Meaning::Refused(_))
            && row.code != 1000
    };
    let documented: Vec<u16> = REFUSALS.iter().filter(refuses).map(|r| r.code).collect();
    assert_eq!(listed, documented);

    play(HOUR, None, async |run| {
        for (code, kind) in &table {
            let place = Place::As(Answer::RejectCode((*code).to_owned()));
            run.grvt().places.push_back(place);
            let (cid, rpc) = run.place();
            run.until("refused", |r| !r.outcomes(rpc).is_empty()).await;
            let heard = run.outcomes(rpc);
            let [SubmitOutcome::Rejected(reject)] = heard.as_slice() else {
                panic!("{code}: {heard:?}")
            };
            assert_eq!(reject.venue_code.as_deref(), Some(*code));
            assert_eq!(format!("{:?}", reject.kind), *kind, "{code}");
            assert!(matches!(run.state(cid), OrdState::Terminal(_)), "{code}");
        }
        assert_eq!(run.creates(), table.len());
        assert_eq!(run.position(), 0);
        let resting = run
            .link
            .borrow()
            .registry()
            .resting_on(BTC, fbc_core::Side::Buy);
        assert_eq!(resting, Lots::new(0));
    });
}

/// A list of an on-demand resync refused, for its rate or not, ends that resync and nothing else: the
/// consumer is told, the connection and its orders stay, nothing is asked again, and the next one is
/// applied (decision 0171 item 6).
#[test]
fn an_on_demand_resync_refused_fails_alone() {
    play(HOUR, None, async |run| {
        let (cid, rpc) = run.place();
        run.until("accepted", |r| !r.outcomes(rpc).is_empty()).await;
        run.settle().await;
        // Past the looks that settle what a new connection may have missed.
        run.advance(15).await;
        let asked = |run: &Run| {
            let mut link = run.link.borrow_mut();
            link.resync(&run.orders)
        };
        for code in ["1002", "1006"] {
            let reads = run.grvt().reads.len();
            run.grvt().refusals.push_back(code);
            asked(run).unwrap();
            run.settle().await;
            let state = run.link.borrow().on_demand();
            assert!(
                matches!(state, Some(OnDemand::Failed { .. })),
                "{code}: {state:?}"
            );
            assert_eq!(run.grvt().reads.len(), reads + 2, "{code}");
            assert_eq!(run.resyncs(), 1, "{code}");
            assert!(run.orders.may_place(), "{code}");
        }
        // The budget it was refused for is held a while, and then the next is as any other.
        let reads = run.grvt().reads.len();
        asked(run).unwrap();
        run.settle().await;
        let state = run.link.borrow().on_demand();
        assert!(matches!(state, Some(OnDemand::Unwritten)), "{state:?}");
        assert_eq!(asked(run), Err(ResyncRefusal::RateBudget));
        assert_eq!(run.grvt().reads.len(), reads);
        run.advance(15).await;
        asked(run).unwrap();
        run.settle().await;
        let state = run.link.borrow().on_demand();
        assert!(
            matches!(state, Some(OnDemand::Answered { .. })),
            "{state:?}"
        );
        assert_eq!(run.resyncs(), 2);
        assert_eq!(run.state(cid), OrdState::Open);
        assert_eq!(run.server.connections().len(), 1);
    });
}

/// Decision 0201 item 2: the market starts from the position GRVT's own list states, never from a hand
/// seed, and a trade moves it from there.
#[test]
fn a_position_held_from_before_is_the_markets_from_the_first_resync() {
    let mut grvt = Grvt::default();
    grvt.account.positions = vec![wire::position("BTC_USDT_Perp", "0.2")];
    play_on(grvt, HOUR, None, async |run| {
        assert_eq!(run.position(), btc_qty("0.2").get());
        let (_, rpc) = run.place();
        run.until("accepted", |r| !r.outcomes(rpc).is_empty()).await;
        run.settle().await;
        let frames = run.grvt().trades(1, "0.1", "0.1");
        run.push(frames).await;
        assert_eq!(run.position(), btc_qty("0.3").get());
    });
}
