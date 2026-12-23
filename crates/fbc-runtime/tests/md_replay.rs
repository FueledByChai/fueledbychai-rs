//! FBC-3kz's done line: decoder replay feeds a journal the runtime wrote to the decoders through
//! the same calls the live session made (0006, design §10.1), so a toy-venue session spanning two
//! epochs and an HTTP response replays to the same envelopes (stamps, venue meta and bodies), on
//! every replay. The caller supplies the venue configuration and spec table the session ran with.
//! The rest are its error paths, on hand-built records.

mod common;

use std::cell::RefCell;
use std::fs;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use common::toy::{self, ToyVenue};
use common::{ScriptedHttp, ScriptedWs};
use fbc_core::{
    BookId, ConnKey, EndpointPlan, Envelope, FeedHealth, HttpFailure, HttpTag, MdEvent,
    MdTransport, MonoNs, Stamp, Subscription, TimerTag, TrafficClass, VenueConfig, WallNs,
    WireSlice, WireUrl,
};
use fbc_journal::{
    ControlEvent, HeaderRec, HttpResponseRec, JournalError, JournalReader, JournalSink,
    JournalWriter, Marker, Opaque, Opcode, Record, Recorded, RedactionKey, SinkConfig, WriteRes,
    journal_queue,
};
use fbc_runtime::{
    Connector, IngestClock, Journal, Liveness, MdReplay, MdReplayConfig, MdReplayCounters,
    MdSession, MdSessionConfig, ProxyConfig, ReconnectPacing, ReplayError, WriteStall,
};

type Seen = Rc<RefCell<Vec<Envelope<MdEvent>>>>;

fn keep(seen: &Seen) -> impl FnMut(Envelope<MdEvent>) + use<> {
    let seen = seen.clone();
    move |env| seen.borrow_mut().push(env)
}

const CONN: u16 = 5;
const SHARD: u16 = 3;

fn ms(n: u64) -> Duration {
    Duration::from_millis(n)
}

fn key() -> Arc<RedactionKey> {
    Arc::new(RedactionKey::new(&[4; 32]).unwrap())
}

fn fresh_dir(name: &str) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR")).join(name);
    let _ = fs::remove_dir_all(&dir);
    dir
}

/// The endpoint the session ran: trades on instrument 1 at `url`.
fn plan(url: &str) -> EndpointPlan {
    EndpointPlan {
        stream: toy::STREAM,
        transport: MdTransport::Socket {
            url: WireUrl::plain(url.to_owned()),
        },
        subs: vec![toy::sub(1)],
    }
}

fn session(venue: &'static ToyVenue, url: &str) -> MdSessionConfig {
    MdSessionConfig {
        venue,
        cfg: VenueConfig::new(),
        plan: plan(url),
        specs: toy::specs(),
        connector: Connector::new(ProxyConfig::Direct),
        pacing: ReconnectPacing::new(ms(10), ms(100), 100, ms(60_000), ms(5_000)).unwrap(),
        clock: IngestClock::new(),
        http_max_body: 64 * 1024,
        http_keep: fbc_runtime::HttpKeep::none(),
        conn: CONN,
        limiter: venue.limiter(0),
        liveness: Liveness::new(Duration::from_secs(3_600), ms(1)).unwrap(),
        write_stall: WriteStall::new(Duration::from_secs(3_600)).unwrap(),
    }
}

/// What a replay of the session needs from the caller: what the session ran with.
fn replay_config(venue: &'static ToyVenue) -> MdReplayConfig {
    MdReplayConfig {
        venue,
        cfg: VenueConfig::new(),
        plan: plan("ws://127.0.0.1:1/replayed"),
        specs: toy::specs(),
        conn: CONN,
    }
}

async fn until(done: impl Fn() -> bool) {
    while !done() {
        tokio::time::sleep(ms(2)).await;
    }
}

/// Replays the journal at `root` into a fresh toy venue: the envelopes, the counts, and the
/// venue (its codecs' plans and `on_http` calls).
fn replay(root: &Path) -> (Vec<Envelope<MdEvent>>, MdReplayCounters, &'static ToyVenue) {
    let venue = ToyVenue::leak();
    let seen = Seen::default();
    let mut replay = MdReplay::new(replay_config(venue), keep(&seen)).unwrap();
    replay
        .run(JournalReader::open(root, SHARD).unwrap())
        .unwrap();
    let counters = replay.counters();
    drop(replay);
    (seen.take(), counters, venue)
}

#[tokio::test]
async fn a_journaled_session_replays_to_the_same_envelopes_every_time() {
    let root = fresh_dir("md_replay_session");
    let config = SinkConfig {
        budget_bytes: 1 << 20,
        soft_limit_pct: 85,
    };
    let (sink, drain) = journal_queue(config, key()).unwrap();
    let writer = drain
        .spawn(JournalWriter::create(&root, SHARD, key()).unwrap())
        .unwrap();
    let sink = Rc::new(RefCell::new(sink));
    let (mut ws, mut http) = (ScriptedWs::start().await, ScriptedHttp::start().await);
    let seen = Seen::default();
    let venue = ToyVenue::leak();
    let (mut session, control) = MdSession::new(session(venue, &ws.url()), keep(&seen)).unwrap();
    session.set_journal(Journal::new(sink.clone()));
    let (snap, late) = (http.url("/snap"), http.url("/late"));
    let watch = seen.clone();
    let script = async move {
        let mut first = ws.accept().await;
        assert_eq!(first.recv().await, "hello|codec=0|plan=1");
        assert_eq!(first.recv().await, "sub|add=A");
        first.send("trade|sym=A|px=100|qty=1|seq=1");
        first.send("arm|sym=A|ms=20");
        until(|| watch.borrow().len() == 2).await;
        // An HTTP response whose body the codec reads as two records.
        first.send(&format!("get|tag=1|ms=5000|url={snap}"));
        let body = "trade|sym=A|px=102|qty=2|seq=2\ntrade|sym=A|px=103|qty=1|seq=3";
        let head = "HTTP/1.1 200 OK\r\nX-Toy: yes\r\nSet-Cookie: s=secret";
        http.request().await.answer(head, body).await;
        until(|| watch.borrow().len() == 4).await;
        // A request answered after its stream reconnected: dropped live, so not replayed.
        first.send(&format!("get|tag=2|ms=5000|url={late}|bye=1"));
        let held = http.request().await;
        assert_eq!(first.next().await, None);
        let mut second = ws.accept().await;
        assert_eq!(second.recv().await, "hello|codec=1|plan=1");
        assert_eq!(second.recv().await, "sub|add=A");
        held.answer("HTTP/1.1 200 OK", "trade|sym=A|px=1|qty=1|seq=99")
            .await;
        second.send("begin|sym=A|book=0|epoch=1|seq=10");
        second.send("lvl|sym=A|book=0|side=bid|px=99|qty=4|seq=11");
        second.send("end|sym=A|book=0|seq=12");
        second.send("trade|sym=A|px=104|qty=3|seq=4");
        until(|| watch.borrow().len() == 8).await;
        drop(control);
        assert_eq!(second.next().await, None);
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    writer.close().unwrap();
    let live = seen.take();
    assert_eq!(live.len(), 8);
    assert_eq!(
        live[7].stamp.conn,
        ConnKey {
            conn: CONN,
            epoch: 1
        }
    );

    let (first, counters, replayed) = replay(&root);
    assert_eq!(first, live);
    let (second, again, twice) = replay(&root);
    assert_eq!(second, live);
    assert_eq!(again, counters);
    // Each epoch's codec was built for the plan the live one was, and was handed the HTTP
    // results the live one was, with their headers.
    assert_eq!(replayed.plans(), venue.plans());
    assert_eq!(replayed.plans(), [vec![1], vec![1]]);
    assert_eq!(replayed.http_log(), venue.http_log());
    assert_eq!(twice.http_log(), ["0/1:200:yes"]);
    assert_eq!(
        counters,
        MdReplayCounters {
            epochs: 2,
            frames: 8,
            http: 1,
            timers: 1,
            stale: 1,
            ..MdReplayCounters::default()
        }
    );
    fs::remove_dir_all(&root).unwrap();
}

/// Now on the wall clock, as the session files its records.
fn wall_now() -> WallNs {
    let since = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap();
    WallNs(i64::try_from(since.as_nanos()).unwrap())
}

fn consumer(at: u64, kind: u16, input: bool, bytes: &[u8]) -> Record {
    Record::Consumer {
        at: MonoNs(at),
        kind,
        input,
        ingest_seq: None,
        bytes: Opaque(bytes.to_vec()),
    }
}

/// FBC-hxkm's done line, the replay's part (decision 0101): the consumer journals its own
/// records through the shard's sink between a live toy session's steps, in the shard's total
/// order; each reads back between the session's records it was written between, and decoder
/// replay of that journal passes over every one whose input flag is false (and every input the
/// consumer journaled itself, which no shard stamped: FBC-hvqi hands back only those it did), so
/// it replays to the live envelopes with the counts a journal without them replays to.
#[tokio::test]
async fn consumer_records_journaled_between_a_sessions_records_are_passed_over_by_replay() {
    let root = fresh_dir("md_replay_consumer");
    let config = SinkConfig {
        budget_bytes: 1 << 20,
        soft_limit_pct: 85,
    };
    let (sink, drain) = journal_queue(config, key()).unwrap();
    let writer = drain
        .spawn(JournalWriter::create(&root, SHARD, key()).unwrap())
        .unwrap();
    let sink = Rc::new(RefCell::new(sink));
    let (mut ws, mut http) = (ScriptedWs::start().await, ScriptedHttp::start().await);
    let seen = Seen::default();
    let venue = ToyVenue::leak();
    let (mut session, control) = MdSession::new(session(venue, &ws.url()), keep(&seen)).unwrap();
    session.set_journal(Journal::new(sink.clone()));
    let snap = http.url("/snap");
    let watch = seen.clone();
    let consumer_sink = sink.clone();
    // The consumer's own records, offered under the class it picks, between the session's
    // steps on the shard's thread.
    let offer = move |class, record: &Record| {
        let recorded = consumer_sink.borrow_mut().record(class, wall_now(), record);
        assert_eq!(recorded, Recorded::Ok);
    };
    let summary = consumer(1, 7, false, b"decide summary");
    let start = consumer(2, 1, true, b"Start");
    let hash = consumer(3, 3, false, &[0xff, 0x00, 0xc3]);
    let offered = [summary.clone(), start.clone(), hash.clone()];
    let script = async move {
        let mut first = ws.accept().await;
        assert_eq!(first.recv().await, "hello|codec=0|plan=1");
        assert_eq!(first.recv().await, "sub|add=A");
        first.send("trade|sym=A|px=100|qty=1|seq=1");
        first.send("arm|sym=A|ms=20");
        until(|| watch.borrow().len() == 2).await;
        offer(TrafficClass::Normal, &summary);
        first.send(&format!("get|tag=1|ms=5000|url={snap}"));
        let body = "trade|sym=A|px=102|qty=2|seq=2\ntrade|sym=A|px=103|qty=1|seq=3";
        http.request().await.answer("HTTP/1.1 200 OK", body).await;
        until(|| watch.borrow().len() == 4).await;
        offer(TrafficClass::Safety, &start);
        first.send("bye");
        assert_eq!(first.next().await, None);
        let mut second = ws.accept().await;
        assert_eq!(second.recv().await, "hello|codec=1|plan=1");
        assert_eq!(second.recv().await, "sub|add=A");
        second.send("trade|sym=A|px=104|qty=3|seq=4");
        until(|| watch.borrow().len() == 5).await;
        offer(TrafficClass::Normal, &hash);
        drop(control);
        assert_eq!(second.next().await, None);
    };
    let (run, ()) = tokio::join!(session.run(), script);
    run.unwrap();
    writer.close().unwrap();
    let live = seen.take();
    assert_eq!(live.len(), 5);

    // Each consumer record lies between the session's records it was offered between.
    let read: Vec<Record> = JournalReader::open(&root, SHARD)
        .unwrap()
        .collect::<Result<_, _>>()
        .unwrap();
    let at = |want: &dyn Fn(&Record) -> bool| {
        let found: Vec<usize> = (0..read.len()).filter(|&i| want(&read[i])).collect();
        let [i] = found[..] else {
            panic!("one such record: {found:?} in {read:#?}");
        };
        i
    };
    let inbound = |text: &'static str| move |r: &Record| matches!(r, Record::Inbound { bytes, .. } if bytes.0.starts_with(text.as_bytes()));
    let consumer_at = |c: &Record| at(&|r: &Record| r == c);
    let timer = at(&|r: &Record| matches!(r, Record::Timer { .. }));
    let get = at(&inbound("get|tag=1"));
    let answered = at(&|r: &Record| {
        matches!(
            r,
            Record::HttpResult {
                tag: HttpTag(1),
                ..
            }
        )
    });
    let bye = at(&inbound("bye"));
    let last = at(&inbound("trade|sym=A|px=104"));
    let closed = at(
        &|r: &Record| matches!(r, Record::Control { ev: ControlEvent::Closed(k), .. } if *k == conn(1)),
    );
    let [summary, start, hash] = offered;
    assert!(
        timer < consumer_at(&summary) && consumer_at(&summary) < get,
        "{read:#?}"
    );
    assert!(
        answered < consumer_at(&start) && consumer_at(&start) < bye,
        "{read:#?}"
    );
    assert!(
        last < consumer_at(&hash) && consumer_at(&hash) < closed,
        "{read:#?}"
    );

    // Replay passes over them: the live envelopes, every time, and the counts of the same
    // journal with no consumer record in it.
    let (replayed, counters, _) = replay(&root);
    assert_eq!(replayed, live);
    let without: Vec<Record> = read
        .iter()
        .filter(|r| !matches!(r, Record::Consumer { .. }))
        .cloned()
        .collect();
    assert_eq!(without.len(), read.len() - 3);
    let (bare, bare_counters, _) = replay_records(without);
    assert_eq!(bare, live);
    assert_eq!(counters, bare_counters);
    assert_eq!(
        counters,
        MdReplayCounters {
            epochs: 2,
            frames: 5,
            http: 1,
            timers: 1,
            ..MdReplayCounters::default()
        }
    );
    fs::remove_dir_all(&root).unwrap();
}

/// Consumer records anywhere in an epoch, before its opening subscription or between a held
/// result and it, change nothing a replay does: the codec is built for the opening call's
/// subscriptions and answers what came before it, as without them.
#[test]
fn consumer_records_change_nothing_about_where_an_epochs_codec_is_built() {
    let records = |with: bool| {
        let c = |input| with.then(|| consumer(9, 4, input, b"x"));
        [
            c(true),
            Some(opened(0)),
            c(false),
            Some(result(1, 0, 7, &trade(1))),
            c(true),
            Some(subscribe(0, &[1, 2], &[])),
            c(false),
            Some(frame(2, 0, &trade(2))),
            c(true),
            Some(closed(0)),
            c(false),
        ]
        .into_iter()
        .flatten()
        .collect::<Vec<Record>>()
    };
    assert_eq!(records(true).len(), 11);
    let (seen, counters, venue) = replay_records(records(true));
    let (bare, bare_counters, bare_venue) = replay_records(records(false));
    assert_eq!(seqs(&seen), [Some(1), Some(2)]);
    assert_eq!(seen, bare);
    assert_eq!(counters, bare_counters);
    assert_eq!(venue.plans(), [vec![1, 2]]);
    assert_eq!(venue.plans(), bare_venue.plans());
    assert_eq!(venue.http_log(), bare_venue.http_log());
}

/// FBC-hvqi: a replay hands each consumer input the shard stamped back to the input handler at
/// its place among the session's events, with its recorded sequence, time, kind and bytes; it
/// passes over annotations and the inputs the consumer journaled itself, and with no input
/// handler set it passes over every input, the events unchanged.
#[test]
fn a_replay_hands_back_only_stamped_inputs_and_only_to_an_input_handler() {
    let stamped = |seq: u64, kind: u16| Record::Consumer {
        at: MonoNs(seq * 10),
        kind,
        input: true,
        ingest_seq: Some(seq),
        bytes: Opaque(vec![kind as u8; 3]),
    };
    let records = vec![
        opened(0),
        stamped(1, 1),
        frame(2, 0, &trade(2)),
        consumer(25, 2, true, b"journaled by the consumer"),
        consumer(26, 3, false, b"annotation"),
        stamped(3, 4),
        frame(4, 0, &trade(4)),
        closed(0),
        stamped(5, 5),
    ];
    // What reached the consumer, in order: an event's ingest sequence, or an input's.
    let told: Rc<RefCell<Vec<(bool, u64)>>> = Rc::default();
    let venue = ToyVenue::leak();
    let md = told.clone();
    let mut replay = MdReplay::new(replay_config(venue), move |env: Envelope<MdEvent>| {
        md.borrow_mut().push((false, env.stamp.ingest_seq));
    })
    .unwrap();
    let (inputs, handed) = (told.clone(), Rc::new(RefCell::new(Vec::new())));
    let kept = handed.clone();
    replay.set_inputs(move |input: fbc_runtime::ConsumerInput| {
        inputs.borrow_mut().push((true, input.ingest_seq));
        kept.borrow_mut().push(input);
    });
    replay.run(records.clone().into_iter().map(Ok)).unwrap();
    assert_eq!(
        *told.borrow(),
        [(true, 1), (false, 2), (true, 3), (false, 4), (true, 5)]
    );
    assert_eq!(replay.counters().inputs, 3);
    let last = handed.borrow()[2].clone();
    assert_eq!(
        (last.ingest_seq, last.at, last.kind, last.bytes),
        (5, MonoNs(50), 5, vec![5; 3])
    );

    let (bare, counters, _) = replay_records(records);
    assert_eq!(seqs(&bare).len(), 2);
    assert_eq!(counters.inputs, 0);
    assert_eq!(
        counters,
        MdReplayCounters {
            inputs: 0,
            ..replay.counters()
        }
    );
}

fn conn(epoch: u32) -> ConnKey {
    ConnKey { conn: CONN, epoch }
}

fn stamp(ingest_seq: u64, epoch: u32) -> Stamp {
    Stamp {
        ingest_seq,
        kernel_rx: None,
        recv_mono: MonoNs(ingest_seq * 10),
        recv_wall: WallNs(1_000 + ingest_seq as i64),
        conn: conn(epoch),
    }
}

fn opened(epoch: u32) -> Record {
    Record::Control {
        at: MonoNs(0),
        ev: ControlEvent::Opened(conn(epoch)),
    }
}

fn closed(epoch: u32) -> Record {
    Record::Control {
        at: MonoNs(0),
        ev: ControlEvent::Closed(conn(epoch)),
    }
}

fn subscribe(epoch: u32, add: &[u32], remove: &[u32]) -> Record {
    let subs = |ids: &[u32]| {
        ids.iter()
            .copied()
            .map(toy::sub)
            .collect::<Vec<Subscription>>()
    };
    Record::Control {
        at: MonoNs(0),
        ev: ControlEvent::Subscribe {
            conn: conn(epoch),
            add: subs(add),
            remove: subs(remove),
        },
    }
}

fn frame(seq: u64, epoch: u32, text: &str) -> Record {
    Record::Inbound {
        stamp: stamp(seq, epoch),
        opcode: Opcode::Text,
        bytes: Opaque(text.as_bytes().to_vec()),
        redact: Vec::new(),
    }
}

fn result(seq: u64, epoch: u32, tag: u64, body: &str) -> Record {
    Record::HttpResult {
        stamp: stamp(seq, epoch),
        tag: HttpTag(tag),
        result: Ok(HttpResponseRec {
            status: 200,
            headers: vec![HeaderRec {
                name: "x-toy".into(),
                value: format!("r{seq}"),
                redact: false,
                redact_name: false,
            }],
            body: Opaque(body.as_bytes().to_vec()),
            body_redact: Vec::new(),
        }),
    }
}

fn trade(seq: u64) -> String {
    format!("trade|sym=A|px=100|qty=1|seq={seq}")
}

/// Replays `records` into a fresh toy venue.
fn replay_records(
    records: Vec<Record>,
) -> (Vec<Envelope<MdEvent>>, MdReplayCounters, &'static ToyVenue) {
    let venue = ToyVenue::leak();
    let seen = Seen::default();
    let mut replay = MdReplay::new(replay_config(venue), keep(&seen)).unwrap();
    replay.run(records.into_iter().map(Ok)).unwrap();
    let counters = replay.counters();
    drop(replay);
    (seen.take(), counters, venue)
}

/// The venue sequence numbers of `seen`, in order.
fn seqs(seen: &[Envelope<MdEvent>]) -> Vec<Option<u64>> {
    seen.iter().map(|e| e.venue_seq).collect()
}

#[test]
fn an_epochs_codec_is_built_for_its_opening_subscription_and_answers_what_came_before_it() {
    // A result that came back while the codec's opening writes waited is answered by the codec
    // built for the opening call's subscriptions, before that call.
    let (seen, counters, venue) = replay_records(vec![
        opened(0),
        Record::Outbound {
            at: MonoNs(1),
            conn: conn(0),
            rpc: None,
            opcode: Opcode::Text,
            frame: WireSlice::plain(b"hello".to_vec()),
        },
        result(1, 0, 7, &trade(1)),
        Record::WriteResult {
            at: MonoNs(2),
            conn: conn(0),
            rpc: None,
            result: WriteRes::Written,
        },
        subscribe(0, &[1, 2], &[]),
        frame(2, 0, &trade(2)),
        subscribe(0, &[3], &[2]),
        closed(0),
    ]);
    assert_eq!(seqs(&seen), [Some(1), Some(2)]);
    assert_eq!(seen[0].stamp, stamp(1, 0));
    assert_eq!(venue.plans(), [vec![1, 2]]);
    assert_eq!(venue.http_log(), ["0/7:200:r1"]);
    assert_eq!(counters.epochs, 1);
    assert_eq!(counters.refused_subscribes, 0);
}

#[test]
fn an_epoch_whose_first_input_comes_before_any_subscription_is_built_for_none() {
    let (seen, _, venue) = replay_records(vec![
        opened(0),
        frame(1, 0, &trade(1)),
        subscribe(0, &[1], &[]),
        closed(0),
        // A journal that ends while an epoch's codec waits for its opening call: the results it
        // held are still answered, a failure included.
        opened(1),
        Record::HttpResult {
            stamp: stamp(2, 1),
            tag: HttpTag(3),
            result: Err(HttpFailure::TimedOut),
        },
        result(3, 1, 4, &trade(3)),
    ]);
    assert_eq!(seqs(&seen), [Some(1), Some(3)]);
    assert_eq!(venue.plans(), [vec![], vec![]]);
    assert_eq!(venue.http_log(), ["1/3:TimedOut", "1/4:200:r3"]);
}

#[test]
fn an_ended_epochs_inputs_and_other_connections_records_reach_no_codec() {
    let other = ConnKey {
        conn: CONN + 1,
        epoch: 0,
    };
    let (seen, counters, venue) = replay_records(vec![
        // Before any epoch opened.
        frame(1, 0, &trade(1)),
        subscribe(0, &[1], &[]),
        opened(0),
        subscribe(0, &[1], &[]),
        Record::Timer {
            stamp: stamp(2, 0),
            tag: TimerTag(1),
        },
        // Another connection's records are another session's.
        Record::Control {
            at: MonoNs(0),
            ev: ControlEvent::Opened(other),
        },
        Record::Inbound {
            stamp: Stamp {
                conn: other,
                ..stamp(3, 0)
            },
            opcode: Opcode::Text,
            bytes: Opaque(trade(3).into_bytes()),
            redact: Vec::new(),
        },
        Record::Marker(Marker::Degraded {
            from_seq: 4,
            dropped: 2,
        }),
        Record::Marker(Marker::Recovered),
        Record::Nonce {
            source: fbc_journal::NonceSourceId(0),
            value: 1,
        },
        // A close of an epoch that is not the open one changes nothing.
        closed(7),
        frame(4, 0, &trade(4)),
        // A control frame the session received reached no codec live, nor does it here
        // (FBC-drf).
        Record::InboundControl {
            stamp: stamp(5, 0),
            frame: fbc_journal::WsControl::Close(Some(fbc_journal::CloseRec {
                code: 1001,
                reason: "bye".into(),
            })),
        },
        // An opening with no close before it ends the open epoch.
        opened(1),
        result(5, 0, 1, &trade(5)),
        Record::Timer {
            stamp: stamp(6, 0),
            tag: TimerTag(1),
        },
        frame(7, 1, &trade(7)),
        closed(1),
        frame(8, 1, &trade(8)),
        subscribe(1, &[2], &[]),
        result(9, 1, 2, &trade(9)),
    ]);
    assert_eq!(seqs(&seen), [None, Some(4), Some(7)]);
    assert_eq!(
        seen[0].body,
        MdEvent::Health {
            inst: fbc_core::InstrumentId::new(1),
            feed: fbc_core::Feed::Trades,
            h: FeedHealth::Stale,
        }
    );
    assert_eq!(venue.plans(), [vec![1], vec![]]);
    assert!(venue.http_log().is_empty());
    assert_eq!(
        counters,
        MdReplayCounters {
            epochs: 2,
            frames: 2,
            http: 0,
            timers: 1,
            stale: 7,
            decode_errors: 0,
            refused_subscribes: 0,
            gaps: 1,
            inputs: 0,
        }
    );
}

/// What a replay hands its handler, in order: each event's venue sequence, or an epoch's end.
type Told = Rc<RefCell<Vec<Result<ConnKey, Option<u64>>>>>;

struct Ends(Told);

impl fbc_runtime::MdHandler for Ends {
    fn on_md(&mut self, env: Envelope<MdEvent>) {
        self.0.borrow_mut().push(Err(env.venue_seq));
    }

    fn on_epoch_end(&mut self, key: ConnKey) {
        self.0.borrow_mut().push(Ok(key));
    }
}

#[test]
fn a_replay_tells_the_handler_each_epoch_end_where_the_live_session_did() {
    let records = vec![
        opened(0),
        subscribe(0, &[1], &[]),
        frame(1, 0, &trade(1)),
        closed(0),
        opened(1),
        // A result held for the opening call is answered before the epoch ends.
        result(2, 1, 1, &trade(2)),
        // An opening with no close before it ends the open epoch.
        opened(2),
        frame(3, 2, &trade(3)),
        // A close of an epoch whose opening was dropped ends it too; another connection's close
        // is another session's.
        closed(5),
        Record::Control {
            at: MonoNs(0),
            ev: ControlEvent::Closed(ConnKey {
                conn: CONN + 1,
                epoch: 0,
            }),
        },
        closed(2),
        frame(4, 2, &trade(4)),
    ];
    let told = Told::default();
    let mut replay = MdReplay::new(replay_config(ToyVenue::leak()), Ends(told.clone())).unwrap();
    replay.run(records.into_iter().map(Ok)).unwrap();
    assert_eq!(
        *told.borrow(),
        [
            Err(Some(1)),
            Ok(conn(0)),
            Err(Some(2)),
            Ok(conn(1)),
            Err(Some(3)),
            Ok(conn(5)),
            Ok(conn(2)),
        ]
    );
    assert_eq!(replay.counters().stale, 1);
}

#[test]
fn what_the_codec_refuses_is_counted_as_it_was_live() {
    let (seen, counters, _) = replay_records(vec![
        opened(0),
        // Instrument 9 is not in the spec table: the toy refuses the call.
        subscribe(0, &[9], &[]),
        frame(1, 0, "nonsense"),
        Record::Inbound {
            stamp: stamp(2, 0),
            opcode: Opcode::Binary,
            bytes: Opaque(vec![0xFF]),
            redact: Vec::new(),
        },
        result(3, 0, 1, "nonsense"),
        frame(4, 0, "begin|sym=A|book=0|epoch=1|seq=1"),
        closed(0),
    ]);
    assert_eq!(seen.len(), 1);
    assert!(matches!(
        seen[0].body,
        MdEvent::BookSnapshotBegin {
            book: BookId(0),
            ..
        }
    ));
    assert_eq!(counters.refused_subscribes, 1);
    assert_eq!(counters.decode_errors, 3);
    assert_eq!((counters.frames, counters.http), (3, 1));
}

#[test]
fn a_replay_stops_at_a_journal_error_or_a_text_frame_that_is_not_utf8() {
    let venue = ToyVenue::leak();
    let mut replay = MdReplay::new(replay_config(venue), |_: Envelope<MdEvent>| {}).unwrap();
    let records = vec![Ok(opened(0)), Err(JournalError::TooLarge), Ok(closed(0))];
    let err = replay.run(records).unwrap_err();
    assert!(matches!(err, ReplayError::Journal(JournalError::TooLarge)));
    assert_eq!(
        err.to_string(),
        "the journal cannot be read: a journal record is too large for its format"
    );
    assert!(std::error::Error::source(&err).is_some());

    let bad = Record::Inbound {
        stamp: stamp(9, 0),
        opcode: Opcode::Text,
        bytes: Opaque(vec![b'a', 0xFF]),
        redact: Vec::new(),
    };
    let err = replay.feed(&bad).unwrap_err();
    assert!(matches!(err, ReplayError::NotUtf8 { ingest_seq: 9 }));
    assert_eq!(
        err.to_string(),
        "the text frame of ingest sequence 9 is not UTF-8"
    );
    assert!(std::error::Error::source(&err).is_none());
}

#[test]
fn a_replay_refuses_a_configuration_the_venue_refuses() {
    let mut config = replay_config(ToyVenue::leak());
    config.cfg.insert(toy::REFUSE, "1");
    let Err(err) = MdReplay::new(config, |_: Envelope<MdEvent>| {}) else {
        panic!("the configuration was taken");
    };
    assert!(matches!(err, ReplayError::Config(_)));
    assert!(err.to_string().starts_with("venue configuration refused: "));
    assert!(std::error::Error::source(&err).is_some());
}

/// A sink that keeps every record it is offered, in memory.
#[derive(Default)]
struct Kept(Vec<Record>);

impl fbc_journal::JournalSink for Kept {
    fn record(&mut self, _: TrafficClass, _: WallNs, record: &Record) -> fbc_journal::Recorded {
        self.0.push(record.clone());
        fbc_journal::Recorded::Ok
    }
    fn omit(&mut self, _: TrafficClass, _: WallNs) -> fbc_journal::Recorded {
        fbc_journal::Recorded::DroppedCounted
    }
}

/// Codex r4179805832: an HTTP result, a frame or a timer the session takes as its control
/// drops is journaled but reaches no codec, so replay must not feed it either: it is journaled
/// after the epoch's close. The session's select takes any ready branch at random, so the race
/// is run many times; in every run the replay equals the live session, and some runs take an
/// input with the drop.
#[tokio::test]
async fn an_input_taken_as_the_control_drops_is_replayed_into_no_codec() {
    const RUNS: usize = 48;
    let (mut ws, mut http) = (ScriptedWs::start().await, ScriptedHttp::start().await);
    let mut raced = 0;
    for _ in 0..RUNS {
        let (venue, seen) = (ToyVenue::leak(), Seen::default());
        let (mut session, control) =
            MdSession::new(session(venue, &ws.url()), keep(&seen)).unwrap();
        let kept = Rc::new(RefCell::new(Kept::default()));
        session.set_journal(Journal::new(kept.clone()));
        let mut run = Box::pin(session.run());
        let watch = seen.clone();
        let script = async {
            let mut peer = ws.accept().await;
            assert_eq!(peer.recv().await, "hello|codec=0|plan=1");
            assert_eq!(peer.recv().await, "sub|add=A");
            peer.send("trade|sym=A|px=1|qty=1|seq=1");
            until(|| watch.borrow().len() == 1).await;
            peer.send("arm|sym=A|ms=10");
            peer.send(&format!("get|tag=4|ms=5000|url={}", http.url("/ready")));
            (peer, http.request().await)
        };
        let (peer, exchange) = tokio::select! {
            _ = &mut run => panic!("the session stopped"),
            got = script => got,
        };
        // The answer, a frame and the timer are all in before the session runs again, and the
        // control drops with them.
        tokio::spawn(exchange.answer("HTTP/1.1 200 OK", "trade|sym=A|px=2|qty=1|seq=2"));
        peer.send("trade|sym=A|px=3|qty=1|seq=3");
        tokio::time::sleep(ms(30)).await;
        drop(control);
        run.await.unwrap();
        drop(peer);
        let live = seen.take();
        let records = kept.borrow().0.clone();
        // What was taken with the drop is journaled after the epoch's close.
        let close = records.iter().position(|r| {
            matches!(
                r,
                Record::Control {
                    ev: ControlEvent::Closed(_),
                    ..
                }
            )
        });
        let after = records[close.unwrap() + 1..].iter().any(|r| {
            matches!(
                r,
                Record::Inbound { .. } | Record::Timer { .. } | Record::HttpResult { .. }
            )
        });
        raced += usize::from(after);
        let (replayed, _, _) = replay_records(records);
        assert_eq!(replayed, live);
    }
    assert!(raced > 0, "no run took an input as the control dropped");
}
