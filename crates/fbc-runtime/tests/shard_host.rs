//! FBC-ct0's done line (decisions 0002, 0023, 0057, 0060, 0100): one shard runs the toy
//! market-data venue and the conformance toy's order entry on the shard host. One decide pass
//! submits a ladder of fbc-oms authorizations; reference frames that arrive while it goes out
//! are handed to the market-data handler between two of its commands' encodes; a cancel the
//! handler then submits is written before the ladder's remaining commands; a kill switch the
//! handler turns on there instead leaves every remaining place and amend unwritten
//! (`NotSent(StaleAuthorization)`) while the ladder's cancels still go out, and so does a fill
//! the handler applies there that moves the market's position (decision 0153); and one `Cycle`
//! record is journaled per decide pass, after every input stamped before it reached the
//! handlers. And wherever on a current-thread runtime the host runs, the answer to each ladder
//! command that is in the kernel before the next one's turn is handled before the next one is
//! submitted, and a frame in the kernel as the shard drains before the pass is decided
//! (FBC-y0cj); and so is, before its session ends, a frame in the kernel as a member's own
//! drain begins (decision 0169, FBC-0imh).
//!
//! The reference frames are written from the shard's own thread during the decide pass, on a
//! socket the test holds, after the pass drained every input; a byte then sent through a second
//! loopback connection and read back tells the test they have reached the market-data session's
//! socket (loopback delivers in order), so the host's first poll between two commands reads
//! them. The assertions hold wherever between two commands they are read.

mod armed_oms;
mod common;
#[path = "../../fbc-conformance/src/toy/mod.rs"]
#[allow(dead_code, unused_imports)]
mod exec_toy;
mod places;

use std::cell::{Cell, RefCell};
use std::io::{Read, Write};
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use armed_oms::{Oms, Reserved, churn, session_config, settle, watermark};
use common::toy::{self, ToyVenue};
use common::{Peer, ScriptedWs};
use exec_toy::INST_A;
use fbc_core::{
    AccountKey, AssetSym, CidMatch, ClientOrderId, DeadManTimer, EndpointPlan, Envelope, ExecEvent,
    FillEvent, FillIdent, FillOrigin, InstrumentId, Liquidity3, Lots, MdEvent, MdTransport, MonoNs,
    NotSentReason, RpcId, Side, SubmitHandle, Ticks, TrafficClass, VenueCommand, VenueConfig,
    WallNs, WireUrl,
};
use fbc_journal::{JournalSink, Record, Recorded};
use fbc_oms::{Admission, ControlCommand, FillLedger, FillRouted, LedgerConfig};
use fbc_runtime::{
    Changed, Connector, Decide, DrainBound, ExecControl, ExecHandler, ExecOrders, ExecSession,
    ExecSessionError, IngestClock, Journal, Ladder, LadderSubmission, LadderWithdrawal, Liveness,
    MdSession, MdSessionConfig, MdVenue, MdVenueConfig, Member, ProxyConfig, ReconnectPacing,
    ShardError, ShardHost, Unsubmitted, WriteStall,
};
use places::{PLACES, Place, Sibling, run_at};

/// The price of the toy's trade the market-data server sends with its upgrade answer.
const FIRST_PX: i64 = 100;
/// The prices of the reference trades written during the ladder's decide pass; the handler acts
/// on the first.
const REFERENCE_PX: [i64; 2] = [101, 102];

/// What the handler does on the first reference trade.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
enum OnReference {
    /// Submits a cancel of the resting `V-1` through the session's `ExecOrders`.
    Cancel,
    /// Turns the kill switch on for the toy's market.
    Kill,
    /// Applies to the registry a fill that moves the toy's market's position (decision 0153).
    Fill,
}

/// A command of the ladder, by kind.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
enum Kind {
    Place,
    Amend,
    Cancel,
}

/// What reached the consumer, in order.
#[derive(Clone, Eq, PartialEq, Debug)]
enum Step {
    /// A trade handed to the market-data handler.
    Trade { seq: u64, px: i64 },
    /// An order-entry event handed to its handler.
    Exec { seq: u64 },
    /// A decide pass, with the instruments it was given.
    Decided { instruments: Vec<InstrumentId> },
    /// What became of a submitted command.
    Submitted {
        rpc: RpcId,
        receipt: Result<(), NotSentReason>,
    },
}

/// The consumer's state, shared by its handlers and its decide pass.
struct World {
    steps: Vec<Step>,
    events: Vec<ExecEvent>,
    oms: Oms,
    orders: ExecOrders,
    changed: Changed,
    on_reference: OnReference,
    /// The request id of the cancel the handler submitted, once it has.
    handler_cancel: Option<RpcId>,
    /// Whether the ladder was decided.
    laddered: bool,
}

type Shared = Rc<RefCell<World>>;

/// The order-entry handler: every event and every submission's fate, in order.
struct ExecLog(Shared);

impl ExecHandler for ExecLog {
    fn on_exec(&mut self, env: Envelope<ExecEvent>) {
        let mut world = self.0.borrow_mut();
        world.steps.push(Step::Exec {
            seq: env.stamp.ingest_seq,
        });
        world.events.push(env.body);
    }

    fn on_submitted(&mut self, handle: SubmitHandle) {
        let receipt = handle.receipt.map(|_| ());
        let rpc = handle.rpc;
        let step = Step::Submitted { rpc, receipt };
        self.0.borrow_mut().steps.push(step);
    }
}

/// A journal sink that keeps the `Cycle` records it is offered, with their class.
#[derive(Default)]
struct Cycles(Vec<(TrafficClass, u64, Vec<InstrumentId>)>);

impl JournalSink for Cycles {
    fn record(&mut self, class: TrafficClass, _: WallNs, record: &Record) -> Recorded {
        if let Record::Cycle {
            last_ingest_seq,
            instruments,
        } = record
        {
            self.0.push((class, *last_ingest_seq, instruments.clone()));
        }
        Recorded::Ok
    }

    fn omit(&mut self, _: TrafficClass, _: WallNs) -> Recorded {
        Recorded::Ok
    }
}

/// An unmasked text frame, as a server sends one.
fn text_frame(text: &str) -> Vec<u8> {
    let len = u8::try_from(text.len()).unwrap();
    assert!(len < 126);
    let mut frame = vec![0x81, len];
    frame.extend_from_slice(text.as_bytes());
    frame
}

/// The toy's trade of instrument `A` at `px`.
fn trade(px: i64, seq: i64) -> String {
    format!("trade|sym=A|px={px}|qty=1|seq={seq}")
}

/// The server's end of a connection, once its upgrade is answered: a blocking stream, so the
/// test reads and writes it from the shard's own thread.
type ServerEnd = Arc<Mutex<Option<std::net::TcpStream>>>;

/// A market-data server ([`ws_server`]) that sends the trade at [`FIRST_PX`] with its upgrade
/// answer.
async fn md_server() -> (String, ServerEnd) {
    ws_server(text_frame(&trade(FIRST_PX, 1))).await
}

/// A WebSocket server for one connection on a 127.0.0.1 ephemeral port: it answers the upgrade
/// by hand, with `first` in the same write, then leaves its end of the connection in the returned
/// slot. Its URL and the slot.
async fn ws_server(first: Vec<u8>) -> (String, ServerEnd) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio_tungstenite::tungstenite::handshake::derive_accept_key;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}/ws", listener.local_addr().unwrap());
    let slot = Arc::new(Mutex::new(None));
    let filled = Arc::clone(&slot);
    tokio::spawn(async move {
        let (mut tcp, _) = listener.accept().await.unwrap();
        tcp.set_nodelay(true).unwrap();
        let mut head = Vec::new();
        while !head.ends_with(b"\r\n\r\n") {
            let mut byte = [0u8; 1];
            tcp.read_exact(&mut byte).await.unwrap();
            head.push(byte[0]);
        }
        let head = String::from_utf8(head).unwrap();
        let key = head.lines().find_map(|line| {
            let (name, value) = line.split_once(':')?;
            name.eq_ignore_ascii_case("sec-websocket-key")
                .then(|| value.trim().to_owned())
        });
        let accept = derive_accept_key(key.unwrap().as_bytes());
        let mut reply = format!(
            "HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\n\
             Upgrade: websocket\r\nSec-WebSocket-Accept: {accept}\r\n\r\n"
        )
        .into_bytes();
        reply.extend(first);
        tcp.write_all(&reply).await.unwrap();
        let std = tcp.into_std().unwrap();
        std.set_nonblocking(false).unwrap();
        *filled.lock().unwrap() = Some(std);
    });
    (url, slot)
}

/// The two ends of a loopback connection: a byte written on one and read back on the other
/// tells the writer that what it wrote before on another loopback socket has been delivered
/// too, since loopback delivers in order.
struct Delivered {
    tx: std::net::TcpStream,
    rx: std::net::TcpStream,
}

impl Delivered {
    fn new() -> Delivered {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let tx = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        tx.set_nodelay(true).unwrap();
        let (rx, _) = listener.accept().unwrap();
        Delivered { tx, rx }
    }

    /// Returns once what was written on loopback before it has been delivered.
    fn pass(&mut self) {
        self.tx.write_all(&[1]).unwrap();
        let mut byte = [0u8; 1];
        self.rx.read_exact(&mut byte).unwrap();
    }
}

/// The market-data session of the toy at `url`, wanting trades on `A`, stamping from `clock`.
fn md_config(url: &str, clock: &IngestClock) -> MdSessionConfig {
    let venue = ToyVenue::leak();
    MdSessionConfig {
        venue,
        cfg: VenueConfig::new(),
        plan: EndpointPlan {
            stream: toy::STREAM,
            transport: MdTransport::Socket {
                url: WireUrl::plain(url),
            },
            subs: vec![toy::sub(1)],
        },
        specs: toy::specs(),
        connector: Connector::new(ProxyConfig::Direct),
        pacing: ReconnectPacing::new(
            Duration::from_millis(10),
            Duration::from_millis(100),
            100,
            Duration::from_secs(60),
            Duration::from_secs(5),
        )
        .unwrap(),
        clock: clock.clone(),
        http_max_body: 1024,
        http_keep: fbc_runtime::HttpKeep::none(),
        conn: 3,
        limiter: venue.limiter(0),
        liveness: Liveness::new(Duration::from_secs(3_600), Duration::from_millis(1)).unwrap(),
        write_stall: WriteStall::new(Duration::from_secs(3_600)).unwrap(),
    }
}

/// Answers the session's login, its cancel-on-disconnect arm (request 1) and its resync on
/// `peer`, then waits until the epoch takes places.
async fn armed_and_resynced(peer: &mut Peer, world: &Shared) {
    assert!(peer.recv().await.starts_with("auth|ts="));
    peer.send("auth|ok=1|token=toy-session-token");
    assert_eq!(peer.recv().await, "cod|rpc=1|on=1");
    let wm = watermark(&peer.recv().await);
    peer.send("item|rpc=1|i=0|res=ok");
    peer.send(&format!("rsbegin|wm={wm}"));
    peer.send("rsend");
    settle(|| world.borrow().events.contains(&ExecEvent::ResyncEnd)).await;
}

/// The request id a frame the order-entry peer heard names (`<kind>|rpc=<n>|...`).
fn rpc_of(frame: &str) -> RpcId {
    let first = frame.lines().next().unwrap();
    let field = first.split('|').find_map(|f| f.strip_prefix("rpc="));
    RpcId(field.unwrap().parse().unwrap())
}

/// What one shard run showed: every step in order, the `Cycle` records journaled, the frames
/// the order-entry peer heard after the epoch took places, the passes the host counted and the
/// cancel the handler submitted.
struct Shown {
    steps: Vec<Step>,
    cycles: Vec<(TrafficClass, u64, Vec<InstrumentId>)>,
    heard: Vec<String>,
    passes: u64,
    handler_cancel: Option<RpcId>,
}

/// Runs the shard: the toy's market data and the conformance toy's order entry on one host.
/// The first pass that sees the epoch take places and the first trade decides `plan`, built
/// and authorized by fbc-oms, and writes the reference trades; the market-data handler does
/// `on_reference` on the first of them.
async fn shard(plan: &[Kind], on_reference: OnReference) -> Shown {
    // A blocked thread keeps the paused clock from auto-advancing while the sockets are idle.
    let (thaw, frozen) = std::sync::mpsc::channel::<()>();
    tokio::task::spawn_blocking(move || frozen.recv());
    let clock = IngestClock::new();
    let mut host = ShardHost::new(clock.clone());
    let cycles = Rc::new(RefCell::new(Cycles::default()));
    host.set_journal(Journal::new(Rc::clone(&cycles)));

    let mut server = ScriptedWs::start().await;
    let reserved = Reserved::default();
    let mut exec_config = session_config(&server.url(), &reserved);
    exec_config.clock = clock.clone();
    // The session is built with a handler that needs the world, which needs its orders: the
    // world is filled in once the session exists.
    let slot: Rc<RefCell<Option<Shared>>> = Rc::default();
    let (md_url, md_socket) = md_server().await;

    struct Late(Rc<RefCell<Option<Shared>>>);
    impl ExecHandler for Late {
        fn on_exec(&mut self, env: Envelope<ExecEvent>) {
            let world = self.0.borrow().clone().unwrap();
            ExecLog(world).on_exec(env);
        }
        fn on_submitted(&mut self, handle: SubmitHandle) {
            let world = self.0.borrow().clone().unwrap();
            ExecLog(world).on_submitted(handle);
        }
    }
    let (mut exec, exec_control) = ExecSession::new(exec_config, Late(Rc::clone(&slot))).unwrap();
    let world: Shared = Rc::new(RefCell::new(World {
        steps: Vec::new(),
        events: Vec::new(),
        oms: Oms::armed(),
        orders: exec.orders(),
        changed: host.changed(),
        on_reference,
        handler_cancel: None,
        laddered: false,
    }));
    *slot.borrow_mut() = Some(Rc::clone(&world));

    let md_world = Rc::clone(&world);
    let md_handler = move |env: Envelope<MdEvent>| {
        let MdEvent::Trade { inst, px, .. } = env.body else {
            return;
        };
        let mut world = md_world.borrow_mut();
        world.changed.mark(inst);
        let seq = env.stamp.ingest_seq;
        world.steps.push(Step::Trade { seq, px: px.0 });
        if px.0 == REFERENCE_PX[0] {
            match world.on_reference {
                OnReference::Cancel => {
                    let cancel = world.oms.cancel();
                    let rpc = world.orders.submit(cancel).unwrap();
                    world.handler_cancel = Some(rpc);
                }
                OnReference::Kill => {
                    world.oms.reg.kill(INST_A);
                }
                OnReference::Fill => {
                    let amendable = world.oms.amendable;
                    let routed = fill_of(&mut world.oms, amendable);
                    assert!(
                        matches!(routed, FillRouted::Ours(c, _) if c == amendable),
                        "{routed:?}"
                    );
                }
            }
        }
    };
    let (mut md, md_control) = MdSession::new(md_config(&md_url, &clock), md_handler).unwrap();

    let mut delivered = Delivered::new();
    let decide_world = Rc::clone(&world);
    // The commands reported in all: the ladder's, and the handler's cancel when it submits one.
    let expected = plan.len() + usize::from(on_reference == OnReference::Cancel);
    let plan = plan.to_vec();
    let mut decide = move |instruments: &[InstrumentId], ladder: &mut Ladder| {
        let mut world = decide_world.borrow_mut();
        let instruments = instruments.to_vec();
        world.steps.push(Step::Decided { instruments });
        let traded = world
            .steps
            .iter()
            .any(|s| matches!(s, Step::Trade { px, .. } if *px == FIRST_PX));
        if world.laddered || !traded || !world.orders.may_place() {
            return;
        }
        world.laddered = true;
        for kind in &plan {
            let auth = match kind {
                Kind::Place => world.oms.place(),
                Kind::Amend => world.oms.amend(),
                Kind::Cancel => world.oms.cancel(),
            };
            let orders = world.orders.clone();
            ladder.push(&orders, auth).unwrap();
        }
        assert_eq!(ladder.len(), plan.len());
        // The reference trades arrive now, after this pass drained every input.
        let mut socket = md_socket.lock().unwrap();
        let socket = socket.as_mut().unwrap();
        let mut frames = text_frame(&trade(REFERENCE_PX[0], 2));
        frames.extend(text_frame(&trade(REFERENCE_PX[1], 3)));
        socket.write_all(&frames).unwrap();
        delivered.pass();
    };

    let watch = Rc::clone(&world);
    let script = async move {
        let mut peer = server.accept().await;
        armed_and_resynced(&mut peer, &watch).await;
        // Every command reported, then what was written read off the socket.
        let reported = || {
            let world = watch.borrow();
            let submitted = |s: &&Step| matches!(s, Step::Submitted { .. });
            world.laddered && world.steps.iter().filter(submitted).count() == expected
        };
        settle(reported).await;
        let sent = watch
            .borrow()
            .steps
            .iter()
            .filter(|s| {
                matches!(
                    s,
                    Step::Submitted {
                        receipt: Ok(()),
                        ..
                    }
                )
            })
            .count();
        let mut heard = Vec::new();
        for _ in 0..sent {
            heard.push(peer.recv().await);
        }
        churn().await;
        assert!(peer.quiet());
        drop((md_control, exec_control));
        heard
    };
    let members = vec![Member::md(&mut md), Member::exec(&mut exec)];
    let (ran, heard) = tokio::join!(host.run(members, &mut decide), script);
    ran.unwrap();
    drop(thaw);
    let world = world.borrow();
    Shown {
        steps: world.steps.clone(),
        cycles: cycles.borrow().0.clone(),
        heard,
        passes: host.passes(),
        handler_cancel: world.handler_cancel,
    }
}

/// Each decide pass has its `Cycle` record, under Normal, with the instruments it was given;
/// every input stamped before a pass reached the handlers before it, and none after it was.
fn one_cycle_per_pass(shown: &Shown) {
    let passes: Vec<_> = shown
        .steps
        .iter()
        .filter_map(|s| match s {
            Step::Decided { instruments } => Some(instruments.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(passes.len(), shown.cycles.len());
    assert_eq!(u64::try_from(passes.len()).unwrap(), shown.passes);
    for ((class, _, instruments), decided) in shown.cycles.iter().zip(&passes) {
        assert_eq!(*class, TrafficClass::Normal);
        assert_eq!(instruments, decided);
    }
    // The pass the ladder came from was given the first trade's instrument.
    assert!(passes.iter().any(|p| p == &[InstrumentId::new(1)]));
    let mut pass = 0;
    for step in &shown.steps {
        let seq = match step {
            Step::Decided { .. } => {
                pass += 1;
                continue;
            }
            Step::Trade { seq, .. } | Step::Exec { seq } => *seq,
            Step::Submitted { .. } => continue,
        };
        // Every input before pass `pass` is covered by its Cycle; none after an earlier one is.
        if let Some((_, last, _)) = shown.cycles.get(pass) {
            assert!(
                seq <= *last,
                "input {seq} after the pass covering up to {last}"
            );
        }
        if pass > 0 {
            let (_, last, _) = &shown.cycles[pass - 1];
            assert!(seq > *last, "input {seq} handed after the pass covering it");
        }
    }
}

/// A command's request id and what became of it.
type Reported = (RpcId, Result<(), NotSentReason>);

/// The request ids the ladder's commands were reported under, in order (the handler's cancel
/// left out), and how many of them were reported before the first reference trade reached the
/// handler.
fn ladder_around_reference(shown: &Shown) -> (Vec<Reported>, usize) {
    let mut ladder = Vec::new();
    let mut before = None;
    for step in &shown.steps {
        match step {
            Step::Submitted { rpc, receipt } if Some(*rpc) != shown.handler_cancel => {
                ladder.push((*rpc, *receipt));
            }
            Step::Trade { px, .. } if *px == REFERENCE_PX[0] => before = Some(ladder.len()),
            _ => {}
        }
    }
    (
        ladder,
        before.expect("the reference trade reached the handler"),
    )
}

/// Both reference trades reached the handler between the ladder's `k`th command and its next.
fn references_between(shown: &Shown, k: usize) {
    let mut ladder = 0;
    for step in &shown.steps {
        match step {
            Step::Submitted { rpc, .. } if Some(*rpc) != shown.handler_cancel => ladder += 1,
            Step::Trade { px, .. } if REFERENCE_PX.contains(px) => assert_eq!(ladder, k),
            _ => {}
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_cancel_the_handler_submits_on_reference_frames_read_between_two_ladder_commands_is_written_before_the_rest_of_the_ladder()
 {
    let plan = [Kind::Place, Kind::Amend, Kind::Place, Kind::Place];
    let shown = shard(&plan, OnReference::Cancel).await;
    one_cycle_per_pass(&shown);
    let (ladder, k) = ladder_around_reference(&shown);
    assert_eq!(ladder.len(), plan.len());
    // Read between two of the ladder's encodes: after its first at the earliest, before its
    // last.
    assert!(k >= 1 && k < plan.len(), "{k}");
    references_between(&shown, k);
    let cancel = shown.handler_cancel.unwrap();
    // The handler's cancel is the next command encoded, ahead of the ladder's next.
    let after: Vec<RpcId> = shown
        .steps
        .iter()
        .skip_while(|s| !matches!(s, Step::Trade { px, .. } if *px == REFERENCE_PX[0]))
        .filter_map(|s| match s {
            Step::Submitted { rpc, .. } => Some(*rpc),
            _ => None,
        })
        .collect();
    assert_eq!(after[..2], [cancel, ladder[k].0]);
    // Everything was sent, and written in that order.
    assert!(ladder.iter().all(|(_, receipt)| receipt.is_ok()));
    let mut order: Vec<RpcId> = ladder[..k].iter().map(|(rpc, _)| *rpc).collect();
    order.push(cancel);
    order.extend(ladder[k..].iter().map(|(rpc, _)| *rpc));
    let heard: Vec<RpcId> = shown.heard.iter().map(|f| rpc_of(f)).collect();
    assert_eq!(heard, order);
    assert!(shown.heard[k].starts_with("cancel|"), "{}", shown.heard[k]);
}

#[tokio::test(start_paused = true)]
async fn a_kill_switch_the_handler_turns_on_between_two_ladder_commands_leaves_every_remaining_place_and_amend_unwritten_while_the_cancels_go_out()
 {
    let plan = [
        Kind::Place,
        Kind::Amend,
        Kind::Place,
        Kind::Cancel,
        Kind::Place,
    ];
    let shown = shard(&plan, OnReference::Kill).await;
    one_cycle_per_pass(&shown);
    let (ladder, k) = ladder_around_reference(&shown);
    assert_eq!(ladder.len(), plan.len());
    // Read between two of the ladder's encodes, with its cancel still to come.
    assert!((1..=3).contains(&k), "{k}");
    references_between(&shown, k);
    for (j, ((_, receipt), kind)) in ladder.iter().zip(&plan).enumerate() {
        let want = match (j < k, kind) {
            (true, _) | (false, Kind::Cancel) => Ok(()),
            (false, Kind::Place | Kind::Amend) => Err(NotSentReason::StaleAuthorization),
        };
        assert_eq!(*receipt, want, "command {j}, a {kind:?}");
    }
    // Written: the commands before the kill switch, then only the ladder's cancel.
    let mut written: Vec<RpcId> = ladder[..k].iter().map(|(rpc, _)| *rpc).collect();
    written.push(ladder[3].0);
    let heard: Vec<RpcId> = shown.heard.iter().map(|f| rpc_of(f)).collect();
    assert_eq!(heard, written);
    assert!(shown.heard.last().unwrap().starts_with("cancel|"));
}

/// Applies to `oms`'s registry a fill of 3 lots of our resting buy `cid` (`V-2`, placed after the
/// seed), arriving after the seeding resync's request (`armed_oms`'s, at 1 000), through a fill
/// ledger of its own: the market's position moves.
fn fill_of(oms: &mut Oms, cid: ClientOrderId) -> FillRouted {
    let fill = exec_toy::with_scope(|scope| FillEvent {
        ident: FillIdent::Venue {
            fill: scope.fill_id("F-shard").unwrap(),
            vid: None,
            cum_after: None,
        },
        origin: FillOrigin::Order {
            cid: Some(CidMatch::Ours(cid)),
            px: Ticks(130_865),
        },
        inst: INST_A,
        side: Side::Buy,
        qty: Lots::new(3).unwrap(),
        liquidity: Liquidity3::Maker,
        fee: scope.fee(0, AssetSym::new("USDC").unwrap()).unwrap(),
        realized_pnl: None,
        realized_funding: None,
        replay: false,
    });
    let config = LedgerConfig {
        max_age: Duration::from_secs(3_600),
        max_entries: 10,
    };
    let mut ledger = FillLedger::new(config, WallNs(0)).unwrap();
    match ledger.admit(&fill, None, MonoNs(2_000)) {
        Admission::Apply(accepted) => oms.reg.apply_fill(accepted).unwrap(),
        other => panic!("expected the fill accepted, got {other:?}"),
    }
}

/// The cost decision 0153 accepts: a fill a handler applies between two of a decide pass's
/// commands moves the market's position, so every remaining place and amend of the pass is
/// `NotSent(StaleAuthorization)`, nothing written, while its cancel still goes out.
#[tokio::test(start_paused = true)]
async fn a_fill_the_handler_applies_between_two_ladder_commands_leaves_every_remaining_place_and_amend_unwritten_while_the_cancels_go_out()
 {
    let plan = [
        Kind::Place,
        Kind::Amend,
        Kind::Place,
        Kind::Cancel,
        Kind::Place,
    ];
    let shown = shard(&plan, OnReference::Fill).await;
    one_cycle_per_pass(&shown);
    let (ladder, k) = ladder_around_reference(&shown);
    assert_eq!(ladder.len(), plan.len());
    // Read between two of the ladder's encodes, with its cancel still to come.
    assert!((1..=3).contains(&k), "{k}");
    references_between(&shown, k);
    for (j, ((_, receipt), kind)) in ladder.iter().zip(&plan).enumerate() {
        let want = match (j < k, kind) {
            (true, _) | (false, Kind::Cancel) => Ok(()),
            (false, Kind::Place | Kind::Amend) => Err(NotSentReason::StaleAuthorization),
        };
        assert_eq!(*receipt, want, "command {j}, a {kind:?}");
    }
    // Written: the commands before the fill, then only the ladder's cancel.
    let mut written: Vec<RpcId> = ladder[..k].iter().map(|(rpc, _)| *rpc).collect();
    written.push(ladder[3].0);
    let heard: Vec<RpcId> = shown.heard.iter().map(|f| rpc_of(f)).collect();
    assert_eq!(heard, written);
    assert!(shown.heard.last().unwrap().starts_with("cancel|"));
}

/// A member's error ends the run at once, the other members' runs dropped; a run with no
/// member, or whose members all ended, returns at once.
#[tokio::test]
async fn a_members_error_ends_the_run_at_once_and_a_run_ends_once_every_member_has() {
    let clock = IngestClock::new();
    let mut host = ShardHost::new(clock.clone());
    let mut decide = |_: &[InstrumentId], _: &mut Ladder| panic!("no pass");
    host.run(Vec::new(), &mut decide).await.unwrap();

    // An order-entry session that has run once refuses to run again: an error.
    let server = ScriptedWs::start().await;
    let reserved = Reserved::default();
    let (mut exec, control) =
        ExecSession::new(session_config(&server.url(), &reserved), |_| {}).unwrap();
    drop(control);
    exec.run().await.unwrap();
    // A market-data session that would otherwise run until its control drops.
    let md_server = ScriptedWs::start().await;
    let (mut md, _md_control) =
        MdSession::new(md_config(&md_server.url(), &clock), |_| {}).unwrap();
    let members = vec![Member::md(&mut md), Member::exec(&mut exec)];
    let ran = host.run(members, &mut decide).await;
    assert_eq!(ran, Err(ShardError::Exec(ExecSessionError::Ended)));
    assert_eq!(host.passes(), 0);
}

/// What reached a decide pass of the hand-back tests from the host, in order (decision 0167).
#[derive(Clone, Debug, PartialEq)]
enum Handed {
    /// `Decide::unsubmitted`, with the control command it carried (`None` for an authorization).
    Unsubmitted(Option<ControlCommand>),
    /// `Decide::submitted`: the account, request id and command it named.
    Submitted(AccountKey, RpcId, VenueCommand),
    /// `Decide::withdrawn`: the account and request id it named, and the control command it
    /// carried (`None` for an authorization).
    Withdrawn(AccountKey, RpcId, Option<ControlCommand>),
}

/// The control command `command` carries, if it carries one.
fn control_of(command: &Unsubmitted) -> Option<ControlCommand> {
    match command {
        Unsubmitted::Control(cmd) => Some(cmd.clone()),
        Unsubmitted::Authorized(_) => None,
    }
}

/// What a decide pass of the hand-back test decided, was handed over and was handed back.
struct HandBack {
    passes: Rc<RefCell<Vec<Vec<InstrumentId>>>>,
    unsubmitted: Rc<RefCell<Vec<Unsubmitted>>>,
    oms: Oms,
    /// The orders of a session that has run and ended.
    ended: ExecOrders,
    /// The orders of a session that never runs: what is submitted to it stays there.
    unrun: ExecOrders,
    /// Every call the host made of it, in order.
    handed: Vec<Handed>,
    /// The commands handed back withdrawn.
    withdrawn: Vec<Unsubmitted>,
    /// The command of the place it planned for the session that never runs.
    placed: Option<VenueCommand>,
}

impl Decide for HandBack {
    fn decide(&mut self, instruments: &[InstrumentId], ladder: &mut Ladder) {
        self.passes.borrow_mut().push(instruments.to_vec());
        if instruments.is_empty() {
            return;
        }
        ladder.push_control(&self.ended, ControlCommand::FeeQuery);
        let place = self.oms.place();
        self.placed = Some(place.command().clone());
        ladder.push(&self.unrun, place).unwrap();
        ladder.push_control(
            &self.unrun,
            ControlCommand::RefreshDeadMan {
                timer: DeadManTimer::Instrument(fbc_core::InstrumentId::new(1)),
                ttl: std::time::Duration::from_secs(30),
            },
        );
        assert_eq!(ladder.len(), 3);
    }

    fn unsubmitted(&mut self, command: Unsubmitted) {
        self.handed.push(Handed::Unsubmitted(control_of(&command)));
        self.unsubmitted.borrow_mut().push(command);
    }

    fn submitted(&mut self, submission: LadderSubmission<'_>) {
        let (account, rpc) = (submission.account(), submission.rpc());
        let command = submission.command().clone();
        self.handed.push(Handed::Submitted(account, rpc, command));
    }

    fn withdrawn(&mut self, withdrawal: LadderWithdrawal) {
        let control = control_of(withdrawal.command());
        let (account, rpc) = (withdrawal.account(), withdrawal.rpc());
        self.handed.push(Handed::Withdrawn(account, rpc, control));
        self.withdrawn.push(withdrawal.into_command());
    }
}

/// A ladder command whose session has ended when its turn comes, and every command the run's
/// end leaves, are handed back unsubmitted, an authorization unspent, and counted, with no
/// request id; the one the run's end leaves submitted and not taken is handed over at its
/// submission and handed back withdrawn, under the account and request id it was handed over
/// with (decision 0167 items 4 to 6); an authorization for another account than the session's is
/// never planned.
#[tokio::test]
async fn a_ladder_command_whose_session_ended_or_that_the_runs_end_left_is_handed_back_and_another_accounts_is_never_planned()
 {
    let clock = IngestClock::new();
    let mut host = ShardHost::new(clock.clone());
    let changed = host.changed();

    // An order-entry session that has run and ended: it takes no more commands.
    let server = ScriptedWs::start().await;
    let reserved = Reserved::default();
    let mut config = session_config(&server.url(), &reserved);
    config.acct = AccountKey::new(9);
    let (mut ended, control) = ExecSession::new(config, |_| {}).unwrap();
    drop(control);
    ended.run().await.unwrap();
    // One that is never run, for the account the registry authorizes for.
    let (unrun, _unrun_control) =
        ExecSession::new(session_config(&server.url(), &reserved), |_| {}).unwrap();

    // Another account's authorization is handed back, nothing planned.
    let mut oms = Oms::armed();
    let mut ladder = Ladder::default();
    let refused = ladder.push(&ended.orders(), oms.place());
    assert!(refused.is_err_and(|auth| auth.account() == armed_oms::ACCT));
    assert!(ladder.is_empty());

    // A venue's market data, whose trades call for passes.
    let mut md_server = ScriptedWs::start().await;
    let mut cfg = VenueConfig::new();
    cfg.insert("toy.url.0", &md_server.url());
    let venue = ToyVenue::leak();
    let venue_config = MdVenueConfig {
        venue,
        cfg,
        specs: toy::specs(),
        connector: Connector::new(ProxyConfig::Direct),
        pacing: ReconnectPacing::new(
            Duration::from_millis(10),
            Duration::from_millis(100),
            100,
            Duration::from_secs(60),
            Duration::from_secs(5),
        )
        .unwrap(),
        clock: clock.clone(),
        http_max_body: 1024,
        http_keep: fbc_runtime::HttpKeep::none(),
        conns: 10..20,
        limiter: venue.limiter(0),
        liveness: Liveness::new(Duration::from_secs(3_600), Duration::from_millis(1)).unwrap(),
        write_stall: WriteStall::new(Duration::from_secs(3_600)).unwrap(),
    };
    let marks = changed.clone();
    let handler = move |env: Envelope<MdEvent>| {
        if let MdEvent::Trade { inst, .. } = env.body {
            marks.mark(inst);
        }
    };
    let (mut md, md_control) = MdVenue::new(venue_config, handler).unwrap();
    md_control.set_desired(vec![toy::sub(1)]).unwrap();

    let mut decide = HandBack {
        passes: Rc::default(),
        unsubmitted: Rc::default(),
        oms,
        ended: ended.orders(),
        unrun: unrun.orders(),
        handed: Vec::new(),
        withdrawn: Vec::new(),
        placed: None,
    };
    let (watch, back) = (Rc::clone(&decide.passes), Rc::clone(&decide.unsubmitted));
    let script = async move {
        let mut peer = md_server.accept().await;
        assert!(peer.recv().await.starts_with("hello|"));
        peer.send(&trade(FIRST_PX, 1));
        // The pass decides, the ended session's command is handed back at once and the next is
        // submitted to the session that never runs, which keeps it: the run waits on it.
        let decided = || !back.borrow().is_empty();
        for _ in 0..10_000 {
            if decided() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert!(decided());
        assert!(watch.borrow().contains(&vec![InstrumentId::new(1)]));
        assert_eq!(back.borrow().len(), 1);
        // Every member ends: the rest of the ladder goes back, and so does the command the
        // session never took, withdrawn from it (Codex P1 r4309119897 on PR #164).
        drop(md_control);
        peer
    };
    let members = vec![Member::md_venue(&mut md)];
    let (ran, _peer) = tokio::join!(host.run(members, &mut decide), script);
    ran.unwrap();
    // The ended session's command, never submitted; the place, handed over and then withdrawn
    // under the same account and request id, the first the session that never runs gives; and
    // the command the run's end left, never submitted.
    let place = decide.placed.clone().unwrap();
    let want = [
        Handed::Unsubmitted(Some(ControlCommand::FeeQuery)),
        Handed::Submitted(armed_oms::ACCT, RpcId(1), place),
        Handed::Withdrawn(armed_oms::ACCT, RpcId(1), None),
        Handed::Unsubmitted(Some(ControlCommand::RefreshDeadMan {
            timer: DeadManTimer::Instrument(fbc_core::InstrumentId::new(1)),
            ttl: std::time::Duration::from_secs(30),
        })),
    ];
    assert_eq!(decide.handed, want);
    let back = decide.unsubmitted.borrow();
    assert!(
        matches!(
            back[..],
            [
                Unsubmitted::Control(ControlCommand::FeeQuery),
                Unsubmitted::Control(ControlCommand::RefreshDeadMan { .. })
            ]
        ),
        "{back:?}"
    );
    let withdrawn = &decide.withdrawn;
    assert!(
        matches!(withdrawn[..], [Unsubmitted::Authorized(_)]),
        "{withdrawn:?}"
    );
    assert_eq!(host.unsubmitted(), 3);
    assert_eq!(
        u64::try_from(decide.passes.borrow().len()).unwrap(),
        host.passes()
    );
}

/// Codex P1 r4309119903 on PR #164: the host's drain and its poll between two commands yield to
/// the runtime so that its I/O driver is polled before the host resumes. tokio is pinned exactly
/// (decision 0019), and its `yield_now` hands the task's waker to the scheduler, which wakes it
/// only once it has run out of ready tasks and polled the driver; this pins that, so a tokio
/// that stops doing it fails here rather than leaving a delivered frame unread between commands.
/// In `block_on`'s own future, as here, the yield lasts until that wake; elsewhere any wake of the
/// task ends it, so the host waits for the scheduler's own (FBC-y0cj, the tests of where it runs).
#[tokio::test]
async fn one_yield_to_the_runtime_polls_the_io_driver_before_the_task_resumes() {
    use std::io::ErrorKind::WouldBlock;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut peer = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
    peer.set_nodelay(true).unwrap();
    let (stream, _) = listener.accept().await.unwrap();
    let mut buf = [0u8; 8];
    // Nothing to read: tokio holds the stream not readable.
    assert_eq!(stream.try_read(&mut buf).unwrap_err().kind(), WouldBlock);
    let mut delivered = Delivered::new();
    peer.write_all(b"frame").unwrap();
    delivered.pass();
    // Delivered to the socket, but unseen until the driver is polled.
    assert_eq!(stream.try_read(&mut buf).unwrap_err().kind(), WouldBlock);
    tokio::task::yield_now().await;
    assert_eq!(stream.try_read(&mut buf).unwrap(), 5);
}

/// A nonce source that reserves none once `short` is set, and counts up from 0 until then.
struct ShortOnce {
    next: u64,
    short: Arc<std::sync::atomic::AtomicBool>,
}

impl fbc_core::NonceSource for ShortOnce {
    fn reserve(&mut self, len: u16) -> fbc_core::NonceBlock {
        if self.short.load(std::sync::atomic::Ordering::Relaxed) {
            return fbc_core::NonceBlock::EMPTY;
        }
        let block = fbc_core::NonceBlock::consecutive(self.next, len).unwrap();
        self.next += u64::from(len);
        block
    }
}

/// A decide pass that, once its session takes places, plans one place and makes the session's
/// nonce source short, keeping what it is handed over and back.
struct ShortPlace {
    orders: ExecOrders,
    oms: Oms,
    short: Arc<std::sync::atomic::AtomicBool>,
    planned: bool,
    unsubmitted: Vec<Unsubmitted>,
    /// Every call the host made of it, in order.
    handed: Vec<Handed>,
    /// The commands handed back withdrawn.
    withdrawn: Vec<Unsubmitted>,
    /// The command of the place it planned.
    placed: Option<VenueCommand>,
}

impl Decide for ShortPlace {
    fn decide(&mut self, _: &[InstrumentId], ladder: &mut Ladder) {
        if self.planned || !self.orders.may_place() {
            return;
        }
        self.planned = true;
        self.short.store(true, std::sync::atomic::Ordering::Relaxed);
        let place = self.oms.place();
        self.placed = Some(place.command().clone());
        ladder.push(&self.orders, place).unwrap();
    }

    fn unsubmitted(&mut self, command: Unsubmitted) {
        self.handed.push(Handed::Unsubmitted(control_of(&command)));
        self.unsubmitted.push(command);
    }

    fn submitted(&mut self, submission: LadderSubmission<'_>) {
        let (account, rpc) = (submission.account(), submission.rpc());
        let command = submission.command().clone();
        self.handed.push(Handed::Submitted(account, rpc, command));
    }

    fn withdrawn(&mut self, withdrawal: LadderWithdrawal) {
        let control = control_of(withdrawal.command());
        let (account, rpc) = (withdrawal.account(), withdrawal.rpc());
        self.handed.push(Handed::Withdrawn(account, rpc, control));
        self.withdrawn.push(withdrawal.into_command());
    }
}

/// A journal sink that keeps the request id each encode context it is offered names.
#[derive(Default)]
struct Contexts(Vec<Option<RpcId>>);

impl JournalSink for Contexts {
    fn record(&mut self, _: TrafficClass, _: WallNs, record: &Record) -> Recorded {
        if let Record::EncodeCtx { rpc, .. } = record {
            self.0.push(*rpc);
        }
        Recorded::Ok
    }

    fn omit(&mut self, _: TrafficClass, _: WallNs) -> Recorded {
        Recorded::Ok
    }
}

/// Codex P1 r4309350872 on PR #164: a ladder command its session took and then failed to
/// encode, its nonce source reserving another count, which ends the session with nothing
/// reported (0057), is handed back to the consumer: it reaches the consumer once, handed over
/// at its submission and then withdrawn under the same account and request id, which no
/// context the session journaled names (decision 0167 items 5 and 6).
#[tokio::test(start_paused = true)]
async fn a_ladder_command_whose_session_fails_before_reporting_it_is_handed_back() {
    let (thaw, frozen) = std::sync::mpsc::channel::<()>();
    tokio::task::spawn_blocking(move || frozen.recv());
    let clock = IngestClock::new();
    let mut host = ShardHost::new(clock.clone());
    let mut server = ScriptedWs::start().await;
    let reserved = Reserved::default();
    let mut config = session_config(&server.url(), &reserved);
    config.clock = clock.clone();
    let short = Arc::new(std::sync::atomic::AtomicBool::new(false));
    config.nonces = Box::new(ShortOnce {
        next: 0,
        short: Arc::clone(&short),
    });
    let log: Rc<RefCell<(Vec<ExecEvent>, Vec<SubmitHandle>)>> = Rc::default();
    struct Log(Rc<RefCell<(Vec<ExecEvent>, Vec<SubmitHandle>)>>);
    impl ExecHandler for Log {
        fn on_exec(&mut self, env: Envelope<ExecEvent>) {
            self.0.borrow_mut().0.push(env.body);
        }
        fn on_submitted(&mut self, handle: SubmitHandle) {
            self.0.borrow_mut().1.push(handle);
        }
    }
    let (mut exec, _control) = ExecSession::new(config, Log(Rc::clone(&log))).unwrap();
    let contexts = Rc::new(RefCell::new(Contexts::default()));
    exec.set_journal(Journal::new(Rc::clone(&contexts)));
    let mut decide = ShortPlace {
        orders: exec.orders(),
        oms: Oms::armed(),
        short,
        planned: false,
        unsubmitted: Vec::new(),
        handed: Vec::new(),
        withdrawn: Vec::new(),
        placed: None,
    };
    let watch = Rc::clone(&log);
    let script = async move {
        let mut peer = server.accept().await;
        assert!(peer.recv().await.starts_with("auth|ts="));
        peer.send("auth|ok=1|token=toy-session-token");
        assert_eq!(peer.recv().await, "cod|rpc=1|on=1");
        let wm = watermark(&peer.recv().await);
        peer.send("item|rpc=1|i=0|res=ok");
        peer.send(&format!("rsbegin|wm={wm}"));
        peer.send("rsend");
        settle(|| watch.borrow().0.contains(&ExecEvent::ResyncEnd)).await;
        // The session ends, having written nothing more.
        assert_eq!(peer.next().await, None);
    };
    let members = vec![Member::exec(&mut exec)];
    let (ran, ()) = tokio::join!(host.run(members, &mut decide), script);
    drop(thaw);
    assert!(
        matches!(
            ran,
            Err(ShardError::Exec(ExecSessionError::Nonces {
                reserved: 0,
                ..
            }))
        ),
        "{ran:?}"
    );
    assert!(log.borrow().1.is_empty(), "{:?}", log.borrow().1);
    // Handed over with the request id after the session's arm's, then withdrawn under it.
    let (place, rpc) = (decide.placed.clone().unwrap(), RpcId(2));
    let want = [
        Handed::Submitted(armed_oms::ACCT, rpc, place),
        Handed::Withdrawn(armed_oms::ACCT, rpc, None),
    ];
    assert_eq!(decide.handed, want);
    assert!(decide.unsubmitted.is_empty(), "{:?}", decide.unsubmitted);
    assert!(
        matches!(decide.withdrawn[..], [Unsubmitted::Authorized(_)]),
        "{:?}",
        decide.withdrawn
    );
    assert_eq!(host.unsubmitted(), 1);
    // The arm's context names its request; none names the withdrawn one.
    let named = &contexts.borrow().0;
    assert!(named.contains(&Some(RpcId(1))), "{named:?}");
    assert!(!named.contains(&Some(rpc)), "{named:?}");
    // Given back unspent, though the session took it over before failing: withdrawn, it
    // releases its place (decision 0152).
    let Some(Unsubmitted::Authorized(auth)) = decide.withdrawn.pop() else {
        unreachable!("matched above");
    };
    assert!(decide.oms.reg.withdraw(auth));
}

/// A decide pass that, on its first pass with an instrument, plans a fee query for its session
/// and asks the session to drain, in that pass (`in_pass`) or as the host hands the command
/// over; it keeps every call the host made of it.
struct DrainsInPass {
    orders: ExecOrders,
    control: ExecControl,
    in_pass: bool,
    planned: bool,
    handed: Vec<Handed>,
}

impl DrainsInPass {
    fn drain(&self) {
        let bound = DrainBound::new(Duration::from_secs(1)).unwrap();
        self.control.drain_then_stop(bound);
    }
}

impl Decide for DrainsInPass {
    fn decide(&mut self, instruments: &[InstrumentId], ladder: &mut Ladder) {
        if self.planned || instruments.is_empty() {
            return;
        }
        self.planned = true;
        ladder.push_control(&self.orders, ControlCommand::FeeQuery);
        if self.in_pass {
            self.drain();
        }
    }

    fn unsubmitted(&mut self, command: Unsubmitted) {
        self.handed.push(Handed::Unsubmitted(control_of(&command)));
    }

    fn submitted(&mut self, submission: LadderSubmission<'_>) {
        let (account, rpc) = (submission.account(), submission.rpc());
        let command = submission.command().clone();
        self.handed.push(Handed::Submitted(account, rpc, command));
        if !self.in_pass {
            self.drain();
        }
    }

    fn withdrawn(&mut self, withdrawal: LadderWithdrawal) {
        let control = control_of(withdrawal.command());
        let (account, rpc) = (withdrawal.account(), withdrawal.rpc());
        self.handed.push(Handed::Withdrawn(account, rpc, control));
    }
}

/// An order-entry handler that marks an instrument changed on its first event, so the host
/// runs a pass, and keeps every report of a command.
struct MarksOnce {
    changed: Changed,
    marked: bool,
    reports: Rc<RefCell<Vec<SubmitHandle>>>,
}

impl ExecHandler for MarksOnce {
    fn on_exec(&mut self, _: Envelope<ExecEvent>) {
        if !std::mem::replace(&mut self.marked, true) {
            self.changed.mark(InstrumentId::new(1));
        }
    }

    fn on_submitted(&mut self, handle: SubmitHandle) {
        self.reports.borrow_mut().push(handle);
    }
}

/// One session whose first event calls for a pass whose decide asks its drain, in the pass or
/// as the host hands its fee query over: what the host handed back, what the session
/// reported, and every text frame the venue heard.
async fn drained_in_a_pass(in_pass: bool) -> (Vec<Handed>, Vec<SubmitHandle>, Vec<String>, u64) {
    let clock = IngestClock::new();
    let mut host = ShardHost::new(clock.clone());
    let mut server = ScriptedWs::start().await;
    let reserved = Reserved::default();
    let mut config = session_config(&server.url(), &reserved);
    config.clock = clock.clone();
    let reports = Rc::default();
    let handler = MarksOnce {
        changed: host.changed(),
        marked: false,
        reports: Rc::clone(&reports),
    };
    let (mut exec, control) = ExecSession::new(config, handler).unwrap();
    let mut decide = DrainsInPass {
        orders: exec.orders(),
        control,
        in_pass,
        planned: false,
        handed: Vec::new(),
    };
    let script = async move {
        let mut peer = server.accept().await;
        let mut heard = vec![peer.recv().await];
        peer.send("auth|ok=1|token=toy-session-token");
        while let Some(text) = peer.next().await {
            heard.push(text);
        }
        (heard, peer)
    };
    let members = vec![Member::exec(&mut exec)];
    let (ran, (heard, peer)) = tokio::join!(host.run(members, &mut decide), script);
    ran.unwrap();
    assert!(peer.client_closed());
    let reports = reports.borrow().clone();
    (decide.handed, reports, heard, host.unsubmitted())
}

/// A ladder command for a session the pass asked to drain is handed back, never submitted or
/// written: the session's drain began as the host polled it before the command's turn, and
/// the host finds it taking no more (decision 0169 item 5, 0100 item 7).
#[tokio::test]
async fn a_ladder_command_for_a_session_asked_to_drain_in_the_pass_is_handed_back_never_written() {
    let (handed, reports, heard, unsubmitted) = drained_in_a_pass(true).await;
    let want = [Handed::Unsubmitted(Some(ControlCommand::FeeQuery))];
    assert_eq!(handed, want);
    assert_eq!(unsubmitted, 1);
    assert!(reports.is_empty(), "{reports:?}");
    assert!(
        !heard.iter().any(|text| text.starts_with("fees|")),
        "{heard:?}"
    );
}

/// A ladder command submitted as its session is asked to drain, before the session took it, is
/// withdrawn and handed back under the account and request id it was handed over with, never
/// reported by the session or written: the drain's beginning leaves the host's kept command for
/// it (decision 0169 item 5, 0167).
#[tokio::test]
async fn a_ladder_command_submitted_as_the_session_is_asked_to_drain_is_withdrawn_unreported() {
    let (handed, reports, heard, unsubmitted) = drained_in_a_pass(false).await;
    let [Handed::Submitted(account, rpc, ref command), ref withdrawn] = handed[..] else {
        panic!("{handed:?}");
    };
    assert_eq!(command, &VenueCommand::FeeQuery);
    let back = Handed::Withdrawn(account, rpc, Some(ControlCommand::FeeQuery));
    assert_eq!((account, withdrawn), (armed_oms::ACCT, &back));
    assert_eq!(unsubmitted, 1);
    assert!(reports.is_empty(), "{reports:?}");
    assert!(
        !heard.iter().any(|text| text.starts_with("fees|")),
        "{heard:?}"
    );
}

// ---------------------------------------------------------------------------------------------
// Where the host runs (FBC-y0cj): the read before a pass and between two commands, wherever the
// host is polled.
// ---------------------------------------------------------------------------------------------

/// Reads one masked text frame, as a client sends one, from `socket`.
fn client_text(socket: &mut std::net::TcpStream) -> String {
    let mut head = [0u8; 2];
    socket.read_exact(&mut head).unwrap();
    assert_eq!(
        (head[0], head[1] & 0x80),
        (0x81, 0x80),
        "a masked text frame"
    );
    let len = match head[1] & 0x7f {
        126 => {
            let mut len = [0u8; 2];
            socket.read_exact(&mut len).unwrap();
            usize::from(u16::from_be_bytes(len))
        }
        len => usize::from(len),
    };
    let mut mask = [0u8; 4];
    socket.read_exact(&mut mask).unwrap();
    let mut text = vec![0u8; len];
    socket.read_exact(&mut text).unwrap();
    let keys = mask.iter().cycle();
    text.iter_mut()
        .zip(keys)
        .for_each(|(byte, key)| *byte ^= key);
    String::from_utf8(text).unwrap()
}

/// The venue's end of an order-entry connection, played on the shard's own thread from the
/// session's journal. Told that the session wrote a frame, it reads it and writes its answer,
/// and returns once that answer is in the kernel: so a command's answer is there, unread, as the
/// host moves on from the command, with no timer and no other thread in it.
struct AtOnce {
    socket: ServerEnd,
    delivered: Delivered,
}

impl JournalSink for AtOnce {
    fn record(&mut self, _: TrafficClass, _: WallNs, record: &Record) -> Recorded {
        let written = fbc_journal::WriteRes::Written;
        if matches!(record, Record::WriteResult { result, .. } if *result == written) {
            let mut socket = self.socket.lock().unwrap();
            let socket = socket.as_mut().unwrap();
            let asked = client_text(socket);
            let answer = if asked.starts_with("auth|") {
                text_frame("auth|ok=1|token=toy-session-token")
            } else if asked.starts_with("resync|") {
                let begin = format!("rsbegin|wm={}", watermark(&asked));
                [text_frame(&begin), text_frame("rsend")].concat()
            } else {
                text_frame(&format!("item|rpc={}|i=0|res=ok", rpc_of(&asked).0))
            };
            socket.write_all(&answer).unwrap();
            self.delivered.pass();
        }
        Recorded::Ok
    }

    fn omit(&mut self, _: TrafficClass, _: WallNs) -> Recorded {
        Recorded::Ok
    }
}

/// A step of a ladder whose every command the venue answers at once.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
enum Rung {
    /// The host submitted this command.
    Submitted(RpcId),
    /// The venue's answer to it reached the order-entry handler.
    Answered(RpcId),
}

/// How many places [`answered_ladder`] plans.
const RUNGS: usize = 4;

/// The consumer of [`answered_ladder`]: it plans [`RUNGS`] places on the first pass that finds
/// its session taking them, and drops the session's control once each was answered.
struct Climber {
    rungs: Vec<Rung>,
    oms: Oms,
    orders: ExecOrders,
    control: Option<ExecControl>,
    planned: bool,
}

/// [`Climber`]'s decide pass.
struct Climbs(Rc<RefCell<Climber>>);

impl Decide for Climbs {
    fn decide(&mut self, _: &[InstrumentId], ladder: &mut Ladder) {
        let climber = &mut *self.0.borrow_mut();
        if climber.planned || !climber.orders.may_place() {
            return;
        }
        climber.planned = true;
        for _ in 0..RUNGS {
            ladder.push(&climber.orders, climber.oms.place()).unwrap();
        }
    }

    fn submitted(&mut self, submission: LadderSubmission<'_>) {
        let rung = Rung::Submitted(submission.rpc());
        self.0.borrow_mut().rungs.push(rung);
    }
}

/// [`Climber`]'s order-entry handler, filled in once its session exists.
#[derive(Clone, Default)]
struct Answers(Rc<RefCell<Option<Rc<RefCell<Climber>>>>>);

impl ExecHandler for Answers {
    fn on_exec(&mut self, env: Envelope<ExecEvent>) {
        let climber = self.0.borrow().clone().unwrap();
        let climber = &mut *climber.borrow_mut();
        let ExecEvent::Outcome { rpc, .. } = env.body else {
            return;
        };
        // The session's own arm is answered before any command is planned.
        if climber.planned {
            climber.rungs.push(Rung::Answered(rpc));
            let answered = |r: &&Rung| matches!(r, Rung::Answered(_));
            if climber.rungs.iter().filter(answered).count() == RUNGS {
                climber.control = None;
            }
        }
    }
}

/// Runs a shard of one order-entry session whose venue answers every frame at once
/// ([`AtOnce`]), and which plans one ladder of [`RUNGS`] places: each submission of the ladder
/// and each answer, in the order the consumer saw them.
async fn answered_ladder() -> Vec<Rung> {
    let (url, socket) = ws_server(Vec::new()).await;
    let clock = IngestClock::new();
    let mut config = session_config(&url, &Reserved::default());
    config.clock = clock.clone();
    let answers = Answers::default();
    let (mut exec, control) = ExecSession::new(config, answers.clone()).unwrap();
    let delivered = Delivered::new();
    let venue = AtOnce { socket, delivered };
    exec.set_journal(Journal::new(Rc::new(RefCell::new(venue))));
    let climber = Rc::new(RefCell::new(Climber {
        rungs: Vec::new(),
        oms: Oms::armed(),
        orders: exec.orders(),
        control: Some(control),
        planned: false,
    }));
    *answers.0.borrow_mut() = Some(Rc::clone(&climber));
    let mut host = ShardHost::new(clock);
    let mut decide = Climbs(Rc::clone(&climber));
    host.run(vec![Member::exec(&mut exec)], &mut decide)
        .await
        .unwrap();
    std::mem::take(&mut climber.borrow_mut().rungs)
}

/// The answer to each of the ladder's commands, in the kernel before the host moves on from the
/// command, was handled before the next command was submitted.
#[track_caller]
fn each_answer_before_the_next_command(place: Place, sibling: Sibling) {
    let rungs = run_at(place, sibling, answered_ladder());
    let submitted: Vec<RpcId> = rungs
        .iter()
        .filter_map(|rung| match rung {
            Rung::Submitted(rpc) => Some(*rpc),
            Rung::Answered(_) => None,
        })
        .collect();
    assert_eq!(submitted.len(), RUNGS);
    let want: Vec<Rung> = submitted
        .iter()
        .flat_map(|rpc| [Rung::Submitted(*rpc), Rung::Answered(*rpc)])
        .collect();
    assert_eq!(rungs, want, "{place:?} beside {sibling:?}");
}

/// Decision 0100 items 2 and 4, on `block_on`.
#[test]
fn on_block_on_the_answer_to_a_ladder_command_is_handled_before_the_next_is_submitted() {
    each_answer_before_the_next_command(Place::BlockOn, Sibling::None);
}

/// Decision 0100 items 2 and 4, in a spawned task (FBC-y0cj): the submission of a command wakes
/// the host's own task as it is polled, and tokio may poll a task already awake again before its
/// drivers.
#[test]
fn in_a_spawned_task_the_answer_to_a_ladder_command_is_handled_before_the_next_is_submitted() {
    each_answer_before_the_next_command(Place::Spawn, Sibling::None);
}

/// As in a spawned task, in one a `LocalSet` polls.
#[test]
fn in_a_local_sets_task_the_answer_to_a_ladder_command_is_handled_before_the_next_is_submitted() {
    each_answer_before_the_next_command(Place::LocalSet, Sibling::None);
}

/// As in a spawned task, in one `spawn_local` puts in a `LocalRuntime`'s own queue.
#[test]
fn in_a_local_runtimes_task_the_answer_to_a_ladder_command_is_handled_before_the_next_is_submitted()
{
    each_answer_before_the_next_command(Place::LocalRuntime, Sibling::None);
}

/// However often the host's task is woken meanwhile: a fixed number of yields ends early once
/// for each wake, so none is enough.
#[test]
fn a_task_woken_at_every_poll_still_handles_each_answer_before_the_next_command() {
    for place in PLACES {
        each_answer_before_the_next_command(place, Sibling::Wakes);
    }
}

/// Where the task's coop budget was spent before the host was polled, its sockets report nothing
/// ready, so the round that finds it so has read nothing and is run again (decision 0100 item 2).
#[test]
fn beside_a_branch_that_spends_the_budget_each_answer_is_handled_before_the_next_command() {
    for place in PLACES {
        each_answer_before_the_next_command(place, Sibling::Spends);
    }
}

/// Runs a shard of one market-data session whose venue delivers a second trade while the handler
/// has the first: how many trades had been handled as each decide pass ran.
async fn trades_at_each_pass() -> Vec<usize> {
    let (url, socket) = md_server().await;
    let clock = IngestClock::new();
    let trades = Rc::new(Cell::new(0));
    let handled = Rc::clone(&trades);
    let mut delivered = Delivered::new();
    let handler = move |env: Envelope<MdEvent>| {
        if !matches!(env.body, MdEvent::Trade { .. }) {
            return;
        }
        handled.set(handled.get() + 1);
        if handled.get() == 1 {
            let mut socket = socket.lock().unwrap();
            let second = text_frame(&trade(REFERENCE_PX[0], 2));
            socket.as_mut().unwrap().write_all(&second).unwrap();
            delivered.pass();
        }
    };
    let (mut md, control) = MdSession::new(md_config(&url, &clock), handler).unwrap();
    let mut control = Some(control);
    let mut passes = Vec::new();
    let mut decide = |_: &[InstrumentId], _: &mut Ladder| {
        passes.push(trades.get());
        if trades.get() == 2 {
            control = None;
        }
    };
    let mut host = ShardHost::new(clock);
    host.run(vec![Member::md(&mut md)], &mut decide)
        .await
        .unwrap();
    passes
}

/// Decision 0100 item 2, wherever the host runs: a pass decides only once what the kernel held
/// was read, whatever wakes the host's task or spends its budget meanwhile.
#[test]
fn a_trade_in_the_kernel_as_the_shard_drains_is_handled_before_the_pass_wherever_the_host_runs() {
    for place in PLACES {
        for sibling in [Sibling::Wakes, Sibling::Spends] {
            let passes = run_at(place, sibling, trades_at_each_pass());
            assert_eq!(passes, [2], "{place:?} beside {sibling:?}");
        }
    }
}

/// A decide pass that, on the first pass that finds its session taking places, pushes `planned`
/// fee queries, writes a venue mode to the session from the shard's own thread, sees it
/// delivered and asks the session to drain, all in one poll of the host, so the runtime has not
/// polled its I/O driver since.
struct DrainsWithAFrameIn {
    orders: ExecOrders,
    control: ExecControl,
    socket: ServerEnd,
    planned: usize,
    asked: bool,
}

impl Decide for DrainsWithAFrameIn {
    fn decide(&mut self, _: &[InstrumentId], ladder: &mut Ladder) {
        if !self.orders.may_place() || std::mem::replace(&mut self.asked, true) {
            return;
        }
        for _ in 0..self.planned {
            ladder.push_control(&self.orders, ControlCommand::FeeQuery);
        }
        let mut socket = self.socket.lock().unwrap();
        let mode = text_frame("mode|m=halted");
        socket.as_mut().unwrap().write_all(&mode).unwrap();
        Delivered::new().pass();
        let bound = DrainBound::new(Duration::from_secs(3_600)).unwrap();
        self.control.drain_then_stop(bound);
    }
}

/// An order-entry handler that counts the venue modes it is handed.
struct Modes(Rc<Cell<usize>>);

impl ExecHandler for Modes {
    fn on_exec(&mut self, env: Envelope<ExecEvent>) {
        if let ExecEvent::Mode { .. } = env.body {
            self.0.set(self.0.get() + 1);
        }
    }
}

/// Runs a shard of one order-entry session that [`DrainsWithAFrameIn`] drains with `planned`
/// commands on the ladder: how many modes the handler was handed, what the session's drain took
/// and whether it was cut, and the commands handed back.
async fn drained_with_a_frame_in(planned: usize) -> (usize, (u64, u64), u64) {
    let (url, socket) = ws_server(Vec::new()).await;
    let clock = IngestClock::new();
    let mut config = session_config(&url, &Reserved::default());
    config.clock = clock.clone();
    let modes = Rc::new(Cell::new(0));
    let (mut exec, control) = ExecSession::new(config, Modes(Rc::clone(&modes))).unwrap();
    let venue = AtOnce {
        socket: Arc::clone(&socket),
        delivered: Delivered::new(),
    };
    exec.set_journal(Journal::new(Rc::new(RefCell::new(venue))));
    let mut decide = DrainsWithAFrameIn {
        orders: exec.orders(),
        control,
        socket,
        planned,
        asked: false,
    };
    let mut host = ShardHost::new(clock);
    host.run(vec![Member::exec(&mut exec)], &mut decide)
        .await
        .unwrap();
    let counters = exec.counters();
    let took = (counters.drained, counters.drains_cut);
    (modes.get(), took, host.unsubmitted())
}

/// A member's drain hands on what the kernel held as it began (decision 0169 item 3, FBC-0imh),
/// wherever the host runs, whatever wakes its task or spends its budget meanwhile, and with
/// commands left on the ladder, which the host hands back. With one `yield_now` in place of the
/// drain's wait for a driver poll, the frame was left in every case but `block_on`'s with no
/// command on the ladder: asking the drain wakes the host's task, and with a command to hand
/// back the host polls its members again in the same poll of it.
#[test]
fn a_members_drain_hands_on_a_frame_in_the_kernel_as_it_begins() {
    let mut left = Vec::new();
    for place in PLACES {
        for sibling in [Sibling::None, Sibling::Wakes, Sibling::Spends] {
            for planned in [0, 1, 2] {
                let ran = run_at(place, sibling, drained_with_a_frame_in(planned));
                if ran != (1, (1, 0), planned as u64) {
                    left.push(format!("{place:?} {sibling:?} {planned}: {ran:?}"));
                }
            }
        }
    }
    assert!(left.is_empty(), "{left:#?}");
}
