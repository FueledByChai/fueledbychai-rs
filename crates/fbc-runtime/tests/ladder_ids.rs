//! FBC-tpyv's done line (decisions 0057, 0100, 0101, 0138, 0167): a shard host's decide pass
//! pushes a place, a place for a session that has ended, another place, an amend and a cancel
//! onto the ladder. The host hands the consumer each command it submits with its account and
//! request id (`Decide::submitted`) before the session reports it (`on_submitted`), and the
//! consumer journals each, keyed by both, as one of 0101's annotations into the sink the session
//! journals into, under the command's own class. Each annotation comes before every record the
//! session journals of its request, the encode's nonces included. A decoder replay of that
//! journal, supplied with commands from those annotations alone, each read as the replay reaches
//! it, counts none unsupplied and hands its handler exactly what the live handler heard, stamps
//! and venue meta included. The place for the ended session is never submitted: it is handed
//! back with no request id (`Decide::unsubmitted`).
//!
//! "What the live handler heard" is what a decoder replay hands a handler: the session's events,
//! epoch ends, unprotected orders and decode errors. A decoder replay makes no `on_submitted`
//! call (0138 item 1), so the live session's reports are checked against what `submitted` handed
//! over instead: each comes after its hand-over, under the same request id.
//!
//! The library defines no encoding for the annotations and reads none of them (0101 item 2, 0138
//! item 4): the test writes its own, client ids in the toy's client-id format and venue ids read
//! back through the toy's decode scope.

mod armed_oms;
mod common;
#[path = "../../fbc-conformance/src/toy/mod.rs"]
#[allow(dead_code, unused_imports)]
mod exec_toy;

use std::cell::RefCell;
use std::collections::HashMap;
use std::fmt::Debug;
use std::fs;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::str::FromStr;
use std::sync::Arc;

use armed_oms::{ACCT, Oms, Reserved, churn, order_caps, session_config, settle, watermark};
use common::ScriptedWs;
use exec_toy::OWN_NS;
use fbc_core::{
    AccountKey, AmendOrder, CancelOrder, CidMatch, ClientOrderId, ConnKey, Envelope, ExecEvent,
    InstrumentId, Lots, NewOrder, NotSentReason, OrderKind, OrderRef, RpcId, Secrets, SubmitHandle,
    SubmitOutcome, Ticks, VenueCommand, VenueConfig, VenueOrderId, VenueOrderSnapshot,
    VenueOrderState, decode_cid, encode_cid,
};
use fbc_journal::{
    JournalReader, JournalSink, JournalWriter, Opaque, QueueSink, Record, Recorded, RedactionKey,
    SinkConfig, journal_queue,
};
use fbc_runtime::{
    Decide, ExecControl, ExecHandler, ExecOrders, ExecReplay, ExecReplayConfig, ExecReplayCounters,
    ExecSession, IngestClock, Journal, Ladder, LadderSubmission, LadderWithdrawal, Member,
    ShardHost, Unsubmitted,
};

/// The shard the journal is written for.
const SHARD: u16 = 4;
/// The live session's connection number (`armed_oms::session_config`'s).
const CONN: u16 = 6;
/// The consumer's record kind for a ladder command it keyed (decision 0101 item 1).
const LADDER: u16 = 1;

/// An empty directory for `name`'s journal, of this process alone: two runs of the test in one
/// target, side by side, never write into or remove each other's.
fn fresh_dir(name: &str) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(format!("{name}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    dir
}

// ---------------------------------------------------------------------------------------------
// What a handler heard, live or replayed, and what reached the consumer of each submission.
// ---------------------------------------------------------------------------------------------

/// One thing a handler was told that a decoder replay tells it too, in order.
#[derive(Clone, Debug, PartialEq)]
enum Heard {
    Event(Box<Envelope<ExecEvent>>),
    Ended(ConnKey),
    Unprotected(Vec<VenueOrderSnapshot>),
    DecodeError(ConnKey),
}

/// A handler keeping what it is told.
#[derive(Clone, Default)]
struct Log(Rc<RefCell<Vec<Heard>>>);

impl Log {
    fn heard(&self) -> Vec<Heard> {
        self.0.borrow().clone()
    }

    fn any(&self, pick: impl Fn(&Heard) -> bool) -> bool {
        self.0.borrow().iter().any(pick)
    }
}

impl ExecHandler for Log {
    fn on_exec(&mut self, env: Envelope<ExecEvent>) {
        self.0.borrow_mut().push(Heard::Event(Box::new(env)));
    }

    fn on_epoch_end(&mut self, key: ConnKey) {
        self.0.borrow_mut().push(Heard::Ended(key));
    }

    fn on_unprotected(&mut self, orders: &[VenueOrderSnapshot]) {
        self.0
            .borrow_mut()
            .push(Heard::Unprotected(orders.to_vec()));
    }

    fn on_decode_error(&mut self, key: ConnKey) {
        self.0.borrow_mut().push(Heard::DecodeError(key));
    }
}

/// Whether `heard` is an order event showing the order cancelled.
fn cancelled(heard: &Heard) -> bool {
    let Heard::Event(env) = heard else {
        return false;
    };
    let ExecEvent::Order(order) = &env.body else {
        return false;
    };
    matches!(order.state, VenueOrderState::Canceled(_))
}

/// Whether `heard` is request `rpc`'s outcome, accepted.
fn accepted(heard: &Heard, rpc: RpcId) -> bool {
    let Heard::Event(env) = heard else {
        return false;
    };
    let ExecEvent::Outcome {
        rpc: of, outcome, ..
    } = &env.body
    else {
        return false;
    };
    *of == rpc && matches!(outcome, SubmitOutcome::Accepted { .. })
}

/// What reached the consumer of a ladder command, in one order.
#[derive(Clone, Debug, PartialEq)]
enum Step {
    /// `Decide::submitted`: the account, request id and command it handed over.
    Keyed(AccountKey, RpcId, VenueCommand),
    /// `ExecHandler::on_submitted`: the request it reported, and whether it was sent.
    Reported(RpcId, Result<(), NotSentReason>),
}

type Steps = Rc<RefCell<Vec<Step>>>;

/// The live session's handler: what a replay reproduces into its log, and each report of a
/// submission into the steps.
struct Live {
    log: Log,
    steps: Steps,
}

impl ExecHandler for Live {
    fn on_exec(&mut self, env: Envelope<ExecEvent>) {
        self.log.on_exec(env);
    }

    fn on_epoch_end(&mut self, key: ConnKey) {
        self.log.on_epoch_end(key);
    }

    fn on_unprotected(&mut self, orders: &[VenueOrderSnapshot]) {
        self.log.on_unprotected(orders);
    }

    fn on_decode_error(&mut self, key: ConnKey) {
        self.log.on_decode_error(key);
    }

    fn on_submitted(&mut self, handle: SubmitHandle) {
        let receipt = handle.receipt.map(|_| ());
        self.steps
            .borrow_mut()
            .push(Step::Reported(handle.rpc, receipt));
    }
}

// ---------------------------------------------------------------------------------------------
// The test's own encoding of a keyed ladder command: `acct|rpc|kind|fields...` as text.
// ---------------------------------------------------------------------------------------------

/// `cid` as the toy writes a client id.
fn wire(cid: ClientOrderId) -> String {
    encode_cid(&order_caps().client_id, cid)
        .unwrap()
        .to_string()
}

/// Our client id the toy writes as `wire`.
fn cid_of(wire: &str) -> ClientOrderId {
    match decode_cid(&order_caps().client_id, OWN_NS, wire) {
        CidMatch::Ours(cid) => cid,
        other => panic!("{wire} is not ours: {other:?}"),
    }
}

/// The venue id `wire`, read through the toy's decode scope (decision 0004).
fn vid_of(wire: &str) -> VenueOrderId {
    exec_toy::with_scope(|scope| scope.venue_order_id(wire)).unwrap()
}

fn target(target: &OrderRef) -> String {
    match target {
        OrderRef::Client(cid) => format!("c:{}", wire(*cid)),
        OrderRef::Venue(vid) => format!("v:{}", vid.as_str()),
        OrderRef::Both(cid, vid) => format!("b:{},{}", wire(*cid), vid.as_str()),
    }
}

fn target_of(field: &str) -> OrderRef {
    match field.split_once(':').unwrap() {
        ("c", cid) => OrderRef::Client(cid_of(cid)),
        ("v", vid) => OrderRef::Venue(vid_of(vid)),
        ("b", both) => {
            let (cid, vid) = both.split_once(',').unwrap();
            OrderRef::Both(cid_of(cid), vid_of(vid))
        }
        other => panic!("no reference {other:?}"),
    }
}

/// An enum by its `Debug` name, read back by [`named`].
fn name(value: impl Debug) -> String {
    format!("{value:?}")
}

/// The one of `values` named `field`.
fn named<T: Debug + Copy>(field: &str, values: &[T]) -> T {
    let found = values.iter().find(|value| name(value) == field);
    *found.unwrap_or_else(|| panic!("no {field}"))
}

fn num<T: FromStr>(field: &str) -> T
where
    T::Err: Debug,
{
    field.parse().unwrap()
}

fn lots(field: &str) -> Lots {
    Lots::new(num(field)).unwrap()
}

/// The annotation keying ladder command `cmd`, request `rpc` of account `acct`: a place, an
/// amend or a cancel, the only kinds the test pushes.
fn encode(acct: AccountKey, rpc: RpcId, cmd: &VenueCommand) -> Vec<u8> {
    let flag = |on: bool| u8::from(on);
    let fields = match cmd {
        VenueCommand::Place(o) => {
            let OrderKind::Limit { px } = o.kind else {
                panic!("the test places limit orders only");
            };
            let (cid, inst, side, qty) = (wire(o.cid), o.inst.get(), name(o.side), o.qty.get());
            let (tif, channel) = (name(o.tif), name(o.channel));
            let flags = (flag(o.post_only), flag(o.reduce_only), flag(o.reducing));
            format!(
                "place|{cid}|{inst}|{side}|{qty}|{}|{tif}|{channel}|{}|{}|{}",
                px.0, flags.0, flags.1, flags.2
            )
        }
        VenueCommand::Amend(a) => {
            let (target, inst, side) = (target(&a.target), a.inst.get(), name(a.side));
            let (tif, channel) = (name(a.tif), name(a.channel));
            let flags = (flag(a.post_only), flag(a.reduce_only), flag(a.reducing));
            let (px, qty, cum) = (a.px.0, a.qty.get(), a.cum_filled.get());
            format!(
                "amend|{target}|{inst}|{side}|{tif}|{channel}|{}|{}|{}|{px}|{qty}|{cum}",
                flags.0, flags.1, flags.2
            )
        }
        VenueCommand::Cancel(c) => {
            let (target, inst, side) = (target(&c.target), c.inst.get(), name(c.side));
            let nonce = c
                .placement_nonce
                .map_or_else(|| "-".to_owned(), |n| n.to_string());
            format!("cancel|{target}|{inst}|{side}|{nonce}")
        }
        other => panic!("the test keys no {other:?}"),
    };
    format!("{}|{}|{fields}", acct.get(), rpc.0).into_bytes()
}

/// The account, request id and command an annotation [`encode`] wrote keys.
fn decode(bytes: &[u8]) -> (AccountKey, RpcId, VenueCommand) {
    use fbc_core::{Channel, Side, Tif};
    let sides = [Side::Buy, Side::Sell];
    let tifs = [Tif::Gtc, Tif::Ioc, Tif::Fok];
    let channels = [Channel::Public, Channel::Rpi];
    let text = std::str::from_utf8(bytes).unwrap();
    let mut fields = text.split('|');
    let mut next = || fields.next().unwrap();
    let flag = |field: &str| match field {
        "0" => false,
        "1" => true,
        other => panic!("no flag {other}"),
    };
    let acct = AccountKey::new(num(next()));
    let rpc = RpcId(num(next()));
    // Each struct's fields are read in the order they are written in.
    let cmd = match next() {
        "place" => VenueCommand::Place(NewOrder {
            cid: cid_of(next()),
            inst: InstrumentId::new(num(next())),
            side: named(next(), &sides),
            qty: lots(next()),
            kind: OrderKind::Limit {
                px: Ticks(num(next())),
            },
            tif: named(next(), &tifs),
            channel: named(next(), &channels),
            post_only: flag(next()),
            reduce_only: flag(next()),
            reducing: flag(next()),
        }),
        "amend" => VenueCommand::Amend(AmendOrder {
            target: target_of(next()),
            inst: InstrumentId::new(num(next())),
            side: named(next(), &sides),
            tif: named(next(), &tifs),
            channel: named(next(), &channels),
            post_only: flag(next()),
            reduce_only: flag(next()),
            reducing: flag(next()),
            px: Ticks(num(next())),
            qty: lots(next()),
            cum_filled: lots(next()),
        }),
        "cancel" => VenueCommand::Cancel(CancelOrder {
            target: target_of(next()),
            inst: InstrumentId::new(num(next())),
            side: named(next(), &sides),
            placement_nonce: match next() {
                "-" => None,
                nonce => Some(num(nonce)),
            },
        }),
        other => panic!("no kind {other}"),
    };
    assert_eq!(fields.next(), None, "{text}");
    (acct, rpc, cmd)
}

// ---------------------------------------------------------------------------------------------
// The consumer's decide pass.
// ---------------------------------------------------------------------------------------------

/// A decide pass that, once the live session takes places, pushes a place, a place for the
/// ended session, a place, an amend of `V-2` and a cancel of `V-1`, and journals each command
/// the host hands over as an annotation keyed by its account and request id.
struct Keyed {
    live: ExecOrders,
    ended: ExecOrders,
    oms: Oms,
    sink: Rc<RefCell<QueueSink>>,
    steps: Steps,
    /// The commands pushed for the live session, in order.
    pushed: Vec<VenueCommand>,
    /// The command of the place pushed for the ended session.
    lost: Option<VenueCommand>,
    /// The commands handed back never submitted.
    unsubmitted: Vec<VenueCommand>,
    /// The account and request id of each command handed back withdrawn.
    withdrawn: Vec<(AccountKey, RpcId)>,
    laddered: bool,
}

impl Decide for Keyed {
    fn decide(&mut self, _: &[InstrumentId], ladder: &mut Ladder) {
        if self.laddered || !self.live.may_place() {
            return;
        }
        self.laddered = true;
        let first = self.oms.place();
        self.pushed.push(first.command().clone());
        ladder.push(&self.live, first).unwrap();
        let lost = self.oms.place();
        self.lost = Some(lost.command().clone());
        ladder.push(&self.ended, lost).unwrap();
        for auth in [self.oms.place(), self.oms.amend(), self.oms.cancel()] {
            self.pushed.push(auth.command().clone());
            ladder.push(&self.live, auth).unwrap();
        }
        assert_eq!(ladder.len(), 5);
    }

    fn submitted(&mut self, submission: LadderSubmission<'_>) {
        let (account, rpc, command) =
            (submission.account(), submission.rpc(), submission.command());
        // The handle is the live session's, the one the command went through: the ended
        // session, of the same account, stamps on a clock of its own (decision 0167 item 1).
        assert!(submission.orders().shares_clock(&self.live));
        assert!(!submission.orders().shares_clock(&self.ended));
        // Into the sink the command's session journals into, at its shard clock's time, under
        // the command's own class (decision 0167 item 7).
        let (at, wall) = submission.orders().now();
        let record = Record::Consumer {
            at,
            kind: LADDER,
            input: false,
            ingest_seq: None,
            bytes: Opaque(encode(account, rpc, command)),
        };
        let class = command.traffic_class();
        let kept = self.sink.borrow_mut().record(class, wall, &record);
        assert_eq!(kept, Recorded::Ok);
        let step = Step::Keyed(account, rpc, command.clone());
        self.steps.borrow_mut().push(step);
    }

    fn withdrawn(&mut self, withdrawal: LadderWithdrawal) {
        self.withdrawn
            .push((withdrawal.account(), withdrawal.rpc()));
        if let Unsubmitted::Authorized(auth) = withdrawal.into_command() {
            self.oms.reg.withdraw(auth);
        }
    }

    fn unsubmitted(&mut self, command: Unsubmitted) {
        match command {
            Unsubmitted::Authorized(auth) => {
                self.unsubmitted.push(auth.command().clone());
                assert!(self.oms.reg.withdraw(auth));
            }
            Unsubmitted::Control(cmd) => self.unsubmitted.push(cmd.into_command()),
        }
    }
}

// ---------------------------------------------------------------------------------------------
// The live run and its replays.
// ---------------------------------------------------------------------------------------------

/// What the live run showed.
struct Shown {
    /// What the live handler heard of what a replay reproduces.
    heard: Vec<Heard>,
    /// Every hand-over and report, in order.
    steps: Vec<Step>,
    /// The decide pass, after the run.
    decide: Keyed,
    /// The ladder commands the host counted handed back.
    handed_back: u64,
    /// The session's configuration, which a replay is given.
    cfg: VenueConfig,
}

/// Runs the shard: the conformance toy's order entry, journaled at `root`, on one host with the
/// decide pass [`Keyed`], journaling into the same sink; a session of the account that has run
/// and ended, journaling nothing, is no member. The venue acknowledges the login, accepts the
/// arm and answers the resync; then it accepts each ladder command it reads, the places with a
/// venue id, and shows the cancelled order ended; and the consumer stops the session.
async fn live(root: &Path) -> Shown {
    let key = Arc::new(RedactionKey::new(&[7; 32]).unwrap());
    let config = SinkConfig {
        budget_bytes: 1 << 20,
        soft_limit_pct: 85,
    };
    let (queue, drain) = journal_queue(config, Arc::clone(&key)).unwrap();
    let writer = drain
        .spawn(JournalWriter::create(root, SHARD, key).unwrap())
        .unwrap();
    let sink = Rc::new(RefCell::new(queue));

    // A session of the account that has run and ended, on a server of its own, so no connection
    // of it reaches the live session's server: it takes no more commands.
    let reserved = Reserved::default();
    let elsewhere = ScriptedWs::start().await;
    let ended_config = session_config(&elsewhere.url(), &reserved);
    let (mut ended, ended_control) = ExecSession::new(ended_config, |_| {}).unwrap();
    drop(ended_control);
    ended.run().await.unwrap();

    // A blocked thread keeps the paused clock from auto-advancing while the sockets are idle.
    let (thaw, frozen) = std::sync::mpsc::channel::<()>();
    tokio::task::spawn_blocking(move || frozen.recv());
    let clock = IngestClock::new();
    let mut host = ShardHost::new(clock.clone());
    host.set_journal(Journal::new(Rc::clone(&sink)));
    let mut server = ScriptedWs::start().await;
    let mut config = session_config(&server.url(), &reserved);
    config.clock = clock.clone();
    let cfg = config.cfg.clone();
    let (log, steps) = (Log::default(), Steps::default());
    let handler = Live {
        log: log.clone(),
        steps: Rc::clone(&steps),
    };
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    session.set_journal(Journal::new(Rc::clone(&sink)));
    let mut decide = Keyed {
        live: session.orders(),
        ended: ended.orders(),
        oms: Oms::armed(),
        sink,
        steps: Rc::clone(&steps),
        pushed: Vec::new(),
        lost: None,
        unsubmitted: Vec::new(),
        withdrawn: Vec::new(),
        laddered: false,
    };
    let resting = wire(decide.oms.resting);
    let watch = log.clone();
    let script = async move {
        let mut peer = server.accept().await;
        assert!(peer.recv().await.starts_with("auth|ts="));
        peer.send("auth|ok=1|token=toy-session-token");
        assert_eq!(peer.recv().await, "cod|rpc=1|on=1");
        let wm = watermark(&peer.recv().await);
        peer.send("item|rpc=1|i=0|res=ok");
        peer.send(&format!("rsbegin|wm={wm}"));
        peer.send("rsend");
        // The ladder's commands for the live session, each answered as it is read.
        let answers = [
            ("place|rpc=2|", "item|rpc=2|i=0|res=ok|vid=V-3"),
            ("place|rpc=3|", "item|rpc=3|i=0|res=ok|vid=V-4"),
            ("amend|rpc=4|", "item|rpc=4|i=0|res=ok"),
            ("cancel|rpc=5|", "item|rpc=5|i=0|res=ok"),
        ];
        for (sent, answer) in answers {
            let frame = peer.recv().await;
            assert!(frame.starts_with(sent), "{frame}");
            peer.send(answer);
        }
        peer.send(&format!(
            "order|cid={resting}|vid=V-1|sym=TOYA-PERP|side=B|st=canceled|why=requested|cum=0\
             |qty=10|po=1|ro=0|seq=1"
        ));
        settle(|| watch.any(cancelled)).await;
        churn().await;
        assert!(peer.quiet());
        drop(control);
        while peer.next().await.is_some() {}
    };
    let members = vec![Member::exec(&mut session)];
    let (ran, ()) = tokio::join!(host.run(members, &mut decide), script);
    drop(thaw);
    ran.unwrap();
    drop(session);
    writer.close().unwrap();
    let steps = steps.borrow().clone();
    Shown {
        heard: log.heard(),
        steps,
        decide,
        handed_back: host.unsubmitted(),
        cfg,
    }
}

/// A decoder replay of the toy's session, configured as the live session ran, handing its events
/// to `log`, and its control.
fn decoder_replay(cfg: VenueConfig, log: &Log) -> (ExecReplay<Log>, ExecControl) {
    let config = ExecReplayConfig {
        venue: &armed_oms::HELD,
        cfg,
        creds: Secrets::new(),
        ns: OWN_NS,
        specs: exec_toy::specs(),
        conn: CONN,
        compare_outbound: false,
        dead_man: None,
        dead_man_authority: None,
    };
    ExecReplay::new(config, log.clone()).unwrap()
}

/// The done line.
#[tokio::test(start_paused = true)]
async fn each_ladder_command_is_keyed_by_account_and_request_id_and_its_journal_replays_from_those_keys_alone()
 {
    let root = fresh_dir("ladder_ids");
    let shown = live(&root).await;
    let decide = &shown.decide;

    // Each command submitted was handed over, with the live session's account, the request id
    // the session then reported it under and the command pushed, before the report; the arm,
    // the session's own, is neither; the place for the ended session is neither.
    let rpcs = [RpcId(2), RpcId(3), RpcId(4), RpcId(5)];
    assert_eq!(decide.pushed.len(), rpcs.len());
    let mut want = Vec::new();
    for (rpc, command) in rpcs.into_iter().zip(&decide.pushed) {
        want.push(Step::Keyed(ACCT, rpc, command.clone()));
        want.push(Step::Reported(rpc, Ok(())));
    }
    assert_eq!(shown.steps, want);
    // Never submitted: handed back with no request id, and nothing withdrawn.
    let lost = decide.lost.clone().unwrap();
    assert_eq!(decide.unsubmitted, [lost]);
    assert_eq!(decide.withdrawn, []);
    assert_eq!(shown.handed_back, 1);
    // The venue accepted each, and the cancelled order ended: the replay has something to match.
    for rpc in rpcs {
        assert!(shown.heard.iter().any(|h| accepted(h, rpc)), "{rpc:?}");
    }

    // The journal: each annotation reads back as the command handed over, keyed as it was, and
    // comes before every record of its request, the nonces its encode reserved included.
    let records: Vec<Record> = JournalReader::open(&root, SHARD)
        .unwrap()
        .map(Result::unwrap)
        .collect();
    let annotations: Vec<(usize, (AccountKey, RpcId, VenueCommand))> = records
        .iter()
        .enumerate()
        .filter_map(|(at, record)| match record {
            Record::Consumer {
                kind: LADDER,
                input: false,
                ingest_seq: None,
                bytes,
                ..
            } => Some((at, decode(&bytes.0))),
            _ => None,
        })
        .collect();
    let keyed: Vec<_> = shown
        .steps
        .iter()
        .filter_map(|step| match step {
            Step::Keyed(acct, rpc, command) => Some((*acct, *rpc, command.clone())),
            Step::Reported(..) => None,
        })
        .collect();
    let read: Vec<_> = annotations.iter().map(|(_, key)| key.clone()).collect();
    assert_eq!(read, keyed);
    for (at, (_, rpc, _)) in &annotations {
        let names = |record: &Record| match record {
            Record::EncodeCtx { rpc: Some(r), .. } => Some(("ctx", *r)),
            Record::Outbound { rpc: Some(r), .. } => Some(("frame", *r)),
            Record::WriteResult { rpc: Some(r), .. } => Some(("written", *r)),
            _ => None,
        };
        let of: Vec<(usize, &str)> = records
            .iter()
            .enumerate()
            .filter_map(|(i, record)| names(record).filter(|(_, r)| r == rpc).map(|(k, _)| (i, k)))
            .collect();
        let kinds: Vec<&str> = of.iter().map(|(_, kind)| *kind).collect();
        assert_eq!(kinds, ["ctx", "frame", "written"], "{rpc:?}");
        assert!(of.iter().all(|(i, _)| i > at), "{rpc:?}: {of:?} after {at}");
        let ctx = of[0].0;
        let nonces = (0..ctx)
            .rev()
            .take_while(|&i| matches!(records[i], Record::Nonce { .. }));
        let first = nonces.last().expect("an encode reserves a nonce per item");
        assert!(
            first > *at,
            "{rpc:?}: its nonces from {first}, its annotation at {at}"
        );
    }

    // The replay, supplied from the annotations alone as it reads them: no context unsupplied,
    // and what the live handler heard, stamps and venue meta included.
    let replayed = Log::default();
    // The control stands throughout: the live session's was dropped between inputs.
    let (mut replay, _control) = decoder_replay(shown.cfg.clone(), &replayed);
    let supplied: Rc<RefCell<HashMap<RpcId, VenueCommand>>> = Rc::default();
    let table = Rc::clone(&supplied);
    replay.set_commands(move |rpc| table.borrow().get(&rpc).cloned());
    for record in &records {
        if let Record::Consumer {
            kind: LADDER,
            bytes,
            ..
        } = record
        {
            let (acct, rpc, command) = decode(&bytes.0);
            assert_eq!(acct, ACCT);
            supplied.borrow_mut().insert(rpc, command);
        }
        replay.feed(record).unwrap();
    }
    let counters = ExecReplayCounters {
        epochs: 1,
        frames: 9,
        resyncs: 1,
        encodes: 5,
        ..ExecReplayCounters::default()
    };
    assert_eq!(replay.counters(), counters);
    assert_eq!(replayed.heard(), shown.heard);

    // Not vacuous: supplied with no command, the replay counts each ladder command's context
    // unsupplied, and the toy, holding no request the answers name, hears otherwise.
    let bare = Log::default();
    let (mut unsupplied, _bare_control) = decoder_replay(shown.cfg.clone(), &bare);
    unsupplied.run(records.iter().cloned().map(Ok)).unwrap();
    assert_eq!(unsupplied.counters().unsupplied, 4);
    assert_eq!(unsupplied.counters().encodes, 1);
    assert_ne!(bare.heard(), shown.heard);
    fs::remove_dir_all(&root).unwrap();
}
