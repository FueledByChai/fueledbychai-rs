//! FBC-sal's done line: the conformance toy answers order queries by venue id and by placement
//! nonce with a `QueryResult` carrying the query's rpc (r4172456271, r4172835741); a batch whose
//! items are answered in two frames is pushed in one call, and `on_rpc_timeout` reports the held
//! outcomes and `Unknown` only for the items still unanswered (record 0014 item 3); a resync
//! answered in frames is decoded into begin, orders, positions and end and pushed whole at its
//! end, with nothing pushed from one cut short (0014 item 2); and `Authenticated` is reported
//! only on the authentication acknowledgement, whose toy token `redact_inbound` names (0028).
//! Every refusal pushes nothing.

use std::sync::OnceLock;

use fbc_conformance::toy::{
    self, EXEC_STREAM, INST_A, INST_B, OWN_NS, TOY_TOKEN, ToyExec, ToySigner,
};
use fbc_core::{
    AccountKey, AckLevel, CancelOrder, CancelReason, Channel, CidMatch, CidMint, ClientOrderId,
    ConnState, DeadManTimer, DecodeError, Effect, Effects, EncodeCtx, ExchNs, ExchTsKind,
    ExecCodec, ExecEvent, ExecSink, HttpFailure, HttpResponse, HttpTag, IdError, Inbound,
    InboundSpans, ItemRef, Lots, MonoNs, NamespaceLease, NewOrder, NonceBlock, NotSentReason,
    OpKind, OrderKind, OrderRef, PathStamps, PxExact, QueryOrder, RateCharge, RawFrame, Reject,
    RejectKind, RpcCall, RpcId, Side, SignedLots, SubmitOutcome, Ticks, TifTag, TrafficClass,
    VenueCommand, VenueMeta, VenueOrderId, VenueOrderSnapshot, VenueOrderState, WallNs, WireUrl,
    encode_cid,
};

// ---------------------------------------------------------------------------------------------
// Harness.
// ---------------------------------------------------------------------------------------------

const WALL: i64 = 1_759_363_200_000_000_000;

fn ctx_at(wall: i64) -> EncodeCtx {
    let nonces = NonceBlock::new(vec![100, 101, 102, 103]);
    EncodeCtx {
        wall: WallNs(wall),
        mono: MonoNs(77),
        nonces,
    }
}

fn ctx() -> EncodeCtx {
    ctx_at(WALL)
}

/// Our `n`th client id, minted once per test binary under a lease in a fresh directory.
fn cid(n: usize) -> ClientOrderId {
    static CIDS: OnceLock<Vec<ClientOrderId>> = OnceLock::new();
    let cids = CIDS.get_or_init(|| {
        let name = format!("fbc-conformance-toy-answers-{}", std::process::id());
        let dir = std::env::temp_dir().join(name);
        std::fs::create_dir_all(&dir).unwrap();
        let lease = NamespaceLease::acquire(&dir, AccountKey::new(1), OWN_NS).unwrap();
        let mut mint = CidMint::new(
            lease,
            toy::caps().exec.unwrap().order.client_id,
            0,
            0,
            WallNs(WALL),
        );
        let cids = (0..8).map(|_| mint.mint().unwrap()).collect();
        drop(mint);
        let _ = std::fs::remove_dir_all(&dir);
        cids
    });
    cids[n]
}

/// `cid` as the toy's wire spells it.
fn wire_cid(cid: ClientOrderId) -> String {
    let caps = toy::caps().exec.unwrap().order;
    encode_cid(&caps.client_id, cid).unwrap().to_string()
}

fn vid(wire: &str) -> VenueOrderId {
    toy::with_scope(|scope| scope.venue_order_id(wire)).unwrap()
}

fn lots(n: i64) -> Lots {
    Lots::new(n).unwrap()
}

fn order(n: usize, inst: fbc_core::InstrumentId) -> NewOrder {
    NewOrder {
        cid: cid(n),
        inst,
        side: Side::Buy,
        qty: lots(25),
        kind: OrderKind::Limit { px: Ticks(130_865) },
        tif: TifTag::Gtc,
        channel: Channel::Public,
        post_only: true,
        reduce_only: false,
        reducing: false,
    }
}

/// A sink that keeps what it is given, and counts the calls that gave it something.
#[derive(Default)]
struct Collect(Vec<(VenueMeta, ExecEvent)>);

impl ExecSink for Collect {
    fn push(&mut self, meta: VenueMeta, ev: ExecEvent) {
        self.0.push((meta, ev));
    }
}

/// One codec over the toy's signer, fed frames and commands in turn.
struct Session {
    codec: ToyExec,
}

impl Session {
    fn new() -> Session {
        Session {
            codec: ToyExec::new(Box::new(ToySigner)),
        }
    }

    /// Encodes `cmd` as request `rpc`, which must be sent.
    fn send(&mut self, cmd: VenueCommand, rpc: u64) {
        let mut fx = Effects::new();
        let mut t = PathStamps::off();
        let sent = self
            .codec
            .encode(&cmd, RpcId(rpc), &toy::specs(), &ctx(), &mut t, &mut fx);
        assert!(sent.is_ok(), "{cmd:?} not sent: {sent:?}");
        assert!(fx.carry_request(RpcId(rpc), cmd.traffic_class()));
    }

    /// Decodes `text`; its result and what this one call pushed.
    fn feed(&mut self, text: &str) -> (Result<(), DecodeError>, Vec<(VenueMeta, ExecEvent)>) {
        let (mut fx, mut sink, specs) = (Effects::new(), Collect::default(), toy::specs());
        let frame = RawFrame::Text(text);
        let result = toy::with_scope(|scope| {
            self.codec
                .on_frame(EXEC_STREAM, frame, scope, &specs, &mut sink, &mut fx)
        });
        assert!(fx.is_empty(), "a decode asks for no effect");
        (result, sink.0)
    }

    /// `text` decodes, and this call pushes `want`.
    fn pushes(&mut self, text: &str, want: Vec<(VenueMeta, ExecEvent)>) {
        let (result, pushed) = self.feed(text);
        assert_eq!(result, Ok(()), "{text}");
        assert_eq!(pushed, want, "{text}");
    }

    /// `text` decodes and this call pushes nothing.
    fn holds(&mut self, text: &str) {
        self.pushes(text, Vec::new());
    }

    /// `text` is refused as `Malformed(what)` and nothing is pushed.
    fn refuses(&mut self, text: &str, what: &'static str) {
        let (result, pushed) = self.feed(text);
        assert_eq!(result, Err(DecodeError::Malformed(what)), "{text}");
        assert!(pushed.is_empty(), "{text} pushed {pushed:?}");
    }

    /// A codec in the toy's HTTP form (decision 0181).
    fn over_http() -> Session {
        let base = WireUrl::plain("https://toy.invalid/v1");
        Session {
            codec: ToyExec::new(Box::new(ToySigner)).orders_over_http(base),
        }
    }

    /// Hands the codec what became of the request it posted for `rpc`: what it pushed. It asks
    /// for nothing, and never fails (`on_http`'s contract for a request with an `rpc`).
    fn answer(
        &mut self,
        rpc: u64,
        resp: Result<HttpResponse<'_>, HttpFailure>,
    ) -> Vec<(VenueMeta, ExecEvent)> {
        let (mut fx, mut sink, specs) = (Effects::new(), Collect::default(), toy::specs());
        let tag = toy::order_tag(RpcId(rpc));
        let result = toy::with_scope(|scope| {
            self.codec
                .on_http(tag, resp, scope, &specs, &mut sink, &mut fx)
        });
        assert_eq!(result, Ok(()));
        assert!(fx.is_empty(), "an answer asks for no effect");
        sink.0
    }

    /// `body` answers `rpc`'s request with `status`: what the codec pushed.
    fn body(&mut self, rpc: u64, status: u16, body: &[u8]) -> Vec<(VenueMeta, ExecEvent)> {
        let headers = &[];
        let resp = HttpResponse {
            status,
            headers,
            body,
        };
        self.answer(rpc, Ok(resp))
    }

    fn timeout(&mut self, rpc: u64) -> Vec<(VenueMeta, ExecEvent)> {
        let mut sink = Collect::default();
        self.codec.on_rpc_timeout(RpcId(rpc), &mut sink);
        sink.0
    }

    fn open(&mut self) -> Vec<Effect> {
        let mut fx = Effects::new();
        self.codec.on_open(EXEC_STREAM, &ctx(), &mut fx);
        fx.take()
    }

    fn resync(&mut self, wall: i64) -> Vec<Effect> {
        let mut fx = Effects::new();
        self.codec.resync(&ctx_at(wall), &mut fx);
        fx.take()
    }
}

fn outcome(rpc: u64, item: Option<ItemRef>, outcome: SubmitOutcome) -> ExecEvent {
    ExecEvent::Outcome {
        rpc: RpcId(rpc),
        item,
        outcome,
    }
}

fn item(idx: u16, cid: Option<ClientOrderId>, vid: Option<VenueOrderId>) -> Option<ItemRef> {
    Some(ItemRef { idx, cid, vid })
}

fn accepted() -> SubmitOutcome {
    SubmitOutcome::Accepted {
        ack: AckLevel::Final,
    }
}

fn rejected(code: &str, kind: RejectKind, raw: &str) -> SubmitOutcome {
    SubmitOutcome::Rejected(Reject {
        kind,
        venue_code: Some(code.into()),
        raw: raw.into(),
    })
}

fn seq(ts: i64, seq: u64) -> VenueMeta {
    VenueMeta {
        exch_ts: Some(ExchNs(ts)),
        exch_ts_kind: ExchTsKind::MatchingEngine,
        venue_seq: Some(seq),
    }
}

fn none(ev: ExecEvent) -> (VenueMeta, ExecEvent) {
    (VenueMeta::NONE, ev)
}

/// Our open buy `n` on TOYA-PERP as the toy's wire reports it in a query answer or a resync.
fn snapshot_fields(n: usize, wire_vid: &str) -> String {
    format!(
        "cid={}|vid={wire_vid}|sym=TOYA-PERP|side=B|st=open|px=130865|qty=25|cum=4|po=1|ro=0",
        wire_cid(cid(n))
    )
}

fn snapshot(n: usize, wire_vid: &str) -> VenueOrderSnapshot {
    VenueOrderSnapshot {
        cid: Some(CidMatch::Ours(cid(n))),
        vid: vid(wire_vid),
        inst: INST_A,
        side: Side::Buy,
        state: VenueOrderState::Open,
        px: Some(Ticks(130_865)),
        qty: lots(25),
        cum_filled: lots(4),
        post_only: Some(true),
        reduce_only: Some(false),
    }
}

fn query(target: OrderRef, placement_nonce: Option<u64>) -> VenueCommand {
    VenueCommand::Query(QueryOrder {
        target,
        inst: INST_A,
        placement_nonce,
    })
}

fn the_answer(pushed: &[(VenueMeta, ExecEvent)]) -> &fbc_core::QueryAnswer {
    match pushed {
        [(_, ExecEvent::QueryResult(answer))] => answer,
        other => panic!("expected one query answer, got {other:?}"),
    }
}

// ---------------------------------------------------------------------------------------------
// Queries.
// ---------------------------------------------------------------------------------------------

#[test]
fn queries_by_venue_id_and_by_placement_nonce_are_answered_carrying_the_querys_rpc() {
    let mut s = Session::new();
    // By venue id, found.
    let by_vid = OrderRef::Venue(vid("V-1"));
    s.send(query(by_vid.clone(), None), 21);
    let found = format!(
        "qres|rpc=21|found=1|{}|ts=5|seq=9",
        snapshot_fields(0, "V-1")
    );
    let (result, pushed) = s.feed(&found);
    assert_eq!(result, Ok(()));
    let answer = the_answer(&pushed);
    assert_eq!(pushed[0].0, seq(5, 9));
    assert_eq!(answer.rpc(), RpcId(21));
    assert_eq!(pushed[0].1.answers(), Some(RpcId(21)));
    assert_eq!(answer.target(), &by_vid);
    assert_eq!(answer.found(), Some(&snapshot(0, "V-1")));

    // By placement nonce, for an order in Unknown with no venue id: found, then (another query)
    // absent.
    let by_nonce = OrderRef::Client(cid(1));
    s.send(query(by_nonce.clone(), Some(100)), 22);
    s.send(query(OrderRef::Client(cid(2)), Some(101)), 23);
    let (result, pushed) = s.feed(&format!(
        "qres|rpc=22|found=1|{}",
        snapshot_fields(1, "V-2")
    ));
    assert_eq!(result, Ok(()));
    let answer = the_answer(&pushed);
    assert_eq!((answer.rpc(), answer.target()), (RpcId(22), &by_nonce));
    assert_eq!(answer.found(), Some(&snapshot(1, "V-2")));
    assert_eq!(pushed[0].0, VenueMeta::NONE);
    let (result, pushed) = s.feed("qres|rpc=23|found=0");
    assert_eq!(result, Ok(()));
    let answer = the_answer(&pushed);
    assert_eq!(answer.rpc(), RpcId(23));
    assert_eq!(answer.target(), &OrderRef::Client(cid(2)));
    assert_eq!(answer.found(), None);
    // Each query is answered once: an answer to one already answered names no query.
    s.refuses("qres|rpc=23|found=0", "rpc");
}

#[test]
fn a_query_answer_naming_another_order_or_no_query_is_refused_and_the_query_still_waits() {
    let mut s = Session::new();
    s.send(query(OrderRef::Venue(vid("V-1")), None), 21);
    s.send(query(OrderRef::Client(cid(1)), Some(100)), 22);
    // Another order's snapshot never answers a query (QueryAnswer::new, 0014 item 6).
    let other_vid = format!("qres|rpc=21|found=1|{}", snapshot_fields(0, "V-9"));
    s.refuses(&other_vid, "another order");
    let other_cid = format!("qres|rpc=22|found=1|{}", snapshot_fields(3, "V-2"));
    s.refuses(&other_cid, "another order");
    // A frame that names no query, or a request that is not one.
    s.refuses("qres|rpc=99|found=0", "rpc");
    s.send(VenueCommand::Place(order(4, INST_A)), 30);
    s.refuses("qres|rpc=30|found=0", "rpc");
    s.refuses("qres|found=0", "rpc");
    s.refuses("qres|rpc=21|found=2", "found");
    s.refuses("qres|rpc=21", "found");
    // A found order must carry every field the caps promise, its total covering its filled part.
    for (field, what) in [
        ("cid", "cid"),
        ("vid", "vid"),
        ("sym", "sym"),
        ("side", "side"),
        ("st", "st"),
        ("qty", "qty"),
        ("cum", "cum"),
        ("po", "po"),
        ("ro", "ro"),
    ] {
        let fields = snapshot_fields(0, "V-1");
        let kept = fields
            .split('|')
            .filter(|f| !f.starts_with(&format!("{field}=")));
        let text = format!("qres|rpc=21|found=1|{}", kept.collect::<Vec<_>>().join("|"));
        s.refuses(&text, what);
    }
    let overfilled = snapshot_fields(0, "V-1").replace("cum=4", "cum=26");
    s.refuses(&format!("qres|rpc=21|found=1|{overfilled}"), "cum");
    let negative = snapshot_fields(0, "V-1").replace("qty=25", "qty=-1");
    s.refuses(&format!("qres|rpc=21|found=1|{negative}"), "qty");
    let bad_px = snapshot_fields(0, "V-1").replace("px=130865", "px=x");
    s.refuses(&format!("qres|rpc=21|found=1|{bad_px}"), "px");
    let unknown = snapshot_fields(0, "V-1").replace("TOYA-PERP", "NOPE-PERP");
    let (result, pushed) = s.feed(&format!("qres|rpc=21|found=1|{unknown}"));
    assert_eq!(result, Err(DecodeError::UnknownInstrument));
    assert!(pushed.is_empty());
    // Both queries still wait for their answers, and a market order's snapshot has no price.
    let no_px = snapshot_fields(0, "V-1").replace("|px=130865", "");
    let (result, pushed) = s.feed(&format!("qres|rpc=21|found=1|{no_px}"));
    assert_eq!(result, Ok(()));
    let want = VenueOrderSnapshot {
        px: None,
        ..snapshot(0, "V-1")
    };
    assert_eq!(the_answer(&pushed).found(), Some(&want));
    let (result, pushed) = s.feed("qres|rpc=22|found=0");
    assert_eq!(result, Ok(()));
    assert_eq!(the_answer(&pushed).rpc(), RpcId(22));
}

#[test]
fn a_query_timed_out_is_unknown_as_a_whole_and_its_late_answer_names_no_query() {
    let mut s = Session::new();
    s.send(query(OrderRef::Venue(vid("V-1")), None), 21);
    assert_eq!(
        s.timeout(21),
        [none(outcome(21, None, SubmitOutcome::Unknown))]
    );
    s.refuses("qres|rpc=21|found=0", "rpc");
}

// ---------------------------------------------------------------------------------------------
// Request outcomes answered item by item.
// ---------------------------------------------------------------------------------------------

#[test]
fn a_batch_answered_in_two_frames_is_pushed_in_one_call() {
    let mut s = Session::new();
    s.send(
        VenueCommand::PlaceBatch(vec![order(0, INST_A), order(1, INST_B)]),
        31,
    );
    // The first item's answer is held: pushing it would clear the whole batch's deadline.
    s.holds("item|rpc=31|i=1|res=rej|code=1001|msg=would cross|ts=7|seq=3");
    // The second completes the batch: both outcomes, in item order, in this one call.
    s.pushes(
        "item|rpc=31|i=0|res=ok|vid=V-7",
        vec![
            none(outcome(
                31,
                item(0, Some(cid(0)), Some(vid("V-7"))),
                accepted(),
            )),
            (
                seq(7, 3),
                outcome(
                    31,
                    item(1, Some(cid(1)), None),
                    rejected("1001", RejectKind::PostOnlyWouldCross, "would cross"),
                ),
            ),
        ],
    );
    // Answered, the batch is gone: a late or repeated item names no request.
    s.refuses("item|rpc=31|i=0|res=ok|vid=V-7", "rpc");

    // A batch cancel's items name the orders by our id where the command carries one.
    let cancel = |target: OrderRef| CancelOrder {
        target,
        inst: INST_A,
        side: Side::Buy,
        placement_nonce: Some(100),
    };
    s.send(
        VenueCommand::CancelMany(vec![
            cancel(OrderRef::Both(cid(2), vid("V-2"))),
            cancel(OrderRef::Venue(vid("V-3"))),
        ]),
        32,
    );
    s.holds("item|rpc=32|i=0|res=ok");
    s.pushes(
        "item|rpc=32|i=1|res=rej|code=2001",
        vec![
            none(outcome(32, item(0, Some(cid(2)), None), accepted())),
            none(outcome(
                32,
                item(1, None, None),
                rejected("2001", RejectKind::NotFound, ""),
            )),
        ],
    );
}

#[test]
fn a_single_request_is_answered_by_its_one_item_at_once() {
    let mut s = Session::new();
    s.send(VenueCommand::Place(order(0, INST_A)), 41);
    s.pushes(
        "item|rpc=41|i=0|res=ok|vid=V-1",
        vec![none(outcome(
            41,
            item(0, Some(cid(0)), Some(vid("V-1"))),
            accepted(),
        ))],
    );
    s.send(VenueCommand::ArmCancelOnDisconnect(true), 42);
    s.pushes(
        "item|rpc=42|i=0|res=ok",
        vec![none(outcome(42, item(0, None, None), accepted()))],
    );
}

/// The dead-man form answers each refresh as any request: one item accepted or refused, each
/// at once, and one left unanswered `Unknown` at its deadline (decision 0182 item 4).
#[test]
fn a_dead_man_refresh_is_answered_by_its_one_item_or_is_unknown_at_its_deadline() {
    let mut s = Session {
        codec: ToyExec::dead_man(Box::new(ToySigner)),
    };
    let ttl = toy::DEAD_MAN_MIN_TTL;
    s.send(
        VenueCommand::RefreshDeadMan {
            timer: DeadManTimer::Instrument(INST_A),
            ttl,
        },
        43,
    );
    s.pushes(
        "item|rpc=43|i=0|res=ok",
        vec![none(outcome(43, item(0, None, None), accepted()))],
    );
    s.send(
        VenueCommand::RefreshDeadMan {
            timer: DeadManTimer::Instrument(INST_B),
            ttl,
        },
        44,
    );
    s.pushes(
        "item|rpc=44|i=0|res=rej|code=1005",
        vec![none(outcome(
            44,
            item(0, None, None),
            rejected("1005", RejectKind::Margin, ""),
        ))],
    );
    s.send(
        VenueCommand::RefreshDeadMan {
            timer: DeadManTimer::Instrument(INST_A),
            ttl,
        },
        45,
    );
    let unknown = [none(outcome(45, None, SubmitOutcome::Unknown))];
    assert_eq!(s.timeout(45), unknown);
    s.refuses("item|rpc=45|i=0|res=ok", "rpc");
}

#[test]
fn on_rpc_timeout_reports_unknown_only_for_the_items_still_unanswered() {
    let mut s = Session::new();
    s.send(
        VenueCommand::PlaceBatch(vec![order(0, INST_A), order(1, INST_A), order(2, INST_B)]),
        51,
    );
    s.holds("item|rpc=51|i=1|res=ok|vid=V-8|ts=4|seq=2");
    // The deadline passes: the acknowledged item keeps its venue id, and only the two others
    // are Unknown, by index.
    assert_eq!(
        s.timeout(51),
        [
            none(outcome(
                51,
                item(0, Some(cid(0)), None),
                SubmitOutcome::Unknown
            )),
            (
                seq(4, 2),
                outcome(51, item(1, Some(cid(1)), Some(vid("V-8"))), accepted()),
            ),
            none(outcome(
                51,
                item(2, Some(cid(2)), None),
                SubmitOutcome::Unknown
            )),
        ]
    );
    // An item answered after the deadline names no request.
    s.refuses("item|rpc=51|i=0|res=ok|vid=V-9", "rpc");

    // A request with no item answered is Unknown as a whole, once.
    s.send(
        VenueCommand::PlaceBatch(vec![order(3, INST_A), order(4, INST_A)]),
        52,
    );
    let whole = [none(outcome(52, None, SubmitOutcome::Unknown))];
    assert_eq!(s.timeout(52), whole);
    assert_eq!(s.timeout(52), whole);
}

#[test]
fn an_item_answer_that_cannot_be_held_is_refused_and_the_batch_still_waits() {
    let mut s = Session::new();
    s.send(
        VenueCommand::PlaceBatch(vec![order(0, INST_A), order(1, INST_A)]),
        61,
    );
    s.refuses("item|rpc=99|i=0|res=ok", "rpc");
    s.refuses("item|i=0|res=ok", "rpc");
    s.refuses("item|rpc=61|i=2|res=ok", "i");
    s.refuses("item|rpc=61|res=ok", "i");
    s.refuses("item|rpc=61|i=0|res=maybe", "res");
    s.refuses("item|rpc=61|i=0", "res");
    s.refuses("item|rpc=61|i=0|res=rej", "code");
    let (result, pushed) = s.feed("item|rpc=61|i=0|res=ok|vid=");
    assert_eq!(result, Err(DecodeError::IdRefused(IdError::Empty)));
    assert!(pushed.is_empty());
    s.refuses("item|rpc=61|i=0|res=ok|ts=x", "ts");
    // A query is answered by its result, not an item.
    s.send(query(OrderRef::Venue(vid("V-1")), None), 62);
    s.refuses("item|rpc=62|i=0|res=ok", "rpc");
    // An item is answered once.
    s.holds("item|rpc=61|i=0|res=ok|vid=V-1");
    s.refuses("item|rpc=61|i=0|res=ok|vid=V-1", "i");
    s.pushes(
        "item|rpc=61|i=1|res=ok|vid=V-2",
        vec![
            none(outcome(
                61,
                item(0, Some(cid(0)), Some(vid("V-1"))),
                accepted(),
            )),
            none(outcome(
                61,
                item(1, Some(cid(1)), Some(vid("V-2"))),
                accepted(),
            )),
        ],
    );
}

#[test]
fn a_refusal_of_the_whole_request_answers_every_item_and_ends_it() {
    let mut s = Session::new();
    s.send(
        VenueCommand::PlaceBatch(vec![order(0, INST_A), order(1, INST_A)]),
        71,
    );
    s.holds("item|rpc=71|i=0|res=ok|vid=V-1");
    s.pushes(
        "reject|rpc=71|code=1006",
        vec![none(outcome(
            71,
            None,
            rejected("1006", RejectKind::RateLimited { retry_after: None }, ""),
        ))],
    );
    s.refuses("item|rpc=71|i=1|res=ok|vid=V-2", "rpc");
}

// ---------------------------------------------------------------------------------------------
// Resync.
// ---------------------------------------------------------------------------------------------

const WM: i64 = WALL + 5_000;

fn resync_frames() -> Vec<String> {
    resync_frames_at(WM)
}

/// The resync asked for at `wm`, answered in frames.
fn resync_frames_at(wm: i64) -> Vec<String> {
    vec![
        format!("rsbegin|wm={wm}"),
        format!("rsorder|{}", snapshot_fields(0, "V-1")),
        format!("rsorder|{}", snapshot_fields(1, "V-2")),
        "rspos|sym=TOYA-PERP|qty=-12|avg=65432.5".into(),
        "rspos|sym=TOYB-PERP|qty=0".into(),
        "rsend".into(),
    ]
}

#[test]
fn a_resync_asks_once_and_is_decoded_into_begin_orders_positions_and_end_pushed_at_its_end() {
    let mut s = Session::new();
    let asked = s.resync(WM);
    let charge = RateCharge::one(OpKind::Query, None);
    assert_eq!(
        asked,
        [Effect::Send {
            stream: EXEC_STREAM,
            frame: fbc_core::WireSlice::plain(format!("resync|ts={WM}").into_bytes()),
            rpc: None,
            class: TrafficClass::Safety,
            charge,
        }]
    );
    let frames = resync_frames();
    let (last, body) = frames.split_last().unwrap();
    for frame in body {
        s.holds(frame);
    }
    s.pushes(
        last,
        vec![
            none(ExecEvent::ResyncBegin {
                watermark: WallNs(WM),
            }),
            none(ExecEvent::ResyncOrder(snapshot(0, "V-1"))),
            none(ExecEvent::ResyncOrder(snapshot(1, "V-2"))),
            none(ExecEvent::ResyncPosition {
                inst: INST_A,
                qty: SignedLots(-12),
                avg_entry: Some(PxExact::new(654_325, -1)),
            }),
            none(ExecEvent::ResyncPosition {
                inst: INST_B,
                qty: SignedLots(0),
                avg_entry: None,
            }),
            none(ExecEvent::ResyncEnd),
        ],
    );
    // Delivered, the resync is over: its frames again are refused.
    s.refuses(&frames[0], "no resync asked for");
    s.refuses("rsend", "no resync begun");
}

/// What a whole resync asked for at `wm` pushes at its `rsend`.
fn resynced_at(wm: i64) -> Vec<(VenueMeta, ExecEvent)> {
    vec![
        none(ExecEvent::ResyncBegin {
            watermark: WallNs(wm),
        }),
        none(ExecEvent::ResyncOrder(snapshot(0, "V-1"))),
        none(ExecEvent::ResyncOrder(snapshot(1, "V-2"))),
        none(ExecEvent::ResyncPosition {
            inst: INST_A,
            qty: SignedLots(-12),
            avg_entry: Some(PxExact::new(654_325, -1)),
        }),
        none(ExecEvent::ResyncPosition {
            inst: INST_B,
            qty: SignedLots(0),
            avg_entry: None,
        }),
        none(ExecEvent::ResyncEnd),
    ]
}

/// Feeds the resync asked for at `wm` in frames: held until its `rsend`, then pushed whole.
fn answer_resync(s: &mut Session, wm: i64) {
    let frames = resync_frames_at(wm);
    let (last, body) = frames.split_last().unwrap();
    for frame in body {
        s.holds(frame);
    }
    s.pushes(last, resynced_at(wm));
}

/// Decision 0171 item 2 (a) and (c): a resync asked again after the epoch's own ended asks once,
/// for its own instant, and its answer is pushed whole at its `rsend` under that watermark.
#[test]
fn a_resync_asked_after_the_first_ended_is_asked_and_pushed_whole_under_its_own_watermark() {
    let mut s = Session::new();
    s.resync(WM);
    answer_resync(&mut s, WM);
    let w2 = WM + 1_000;
    let asked = s.resync(w2);
    let [Effect::Send { stream, frame, .. }] = asked.as_slice() else {
        panic!("{asked:?}");
    };
    assert_eq!(*stream, EXEC_STREAM);
    assert_eq!(frame.bytes(), format!("resync|ts={w2}").as_bytes());
    answer_resync(&mut s, w2);
}

/// Decision 0171 item 2 (a): two resyncs asked with no answer between, the second replacing
/// the first, which no frame answered: only the second's answer, under its watermark, is pushed.
#[test]
fn a_resync_asked_again_unanswered_replaces_the_first_and_only_its_answer_is_pushed() {
    let mut s = Session::new();
    s.resync(WM);
    answer_resync(&mut s, WM);
    let (w2, w3) = (WM + 1_000, WM + 2_000);
    s.resync(w2);
    let asked = s.resync(w3);
    let [Effect::Send { frame, .. }] = asked.as_slice() else {
        panic!("{asked:?}");
    };
    assert_eq!(frame.bytes(), format!("resync|ts={w3}").as_bytes());
    answer_resync(&mut s, w3);
}

/// Decision 0171 item 2 (a) and (c): the answer to an on-demand resync a later one replaced,
/// arriving late, is taken for nothing and leaves the later one waiting: whole when no frame of
/// it had come, or the rest of it when it had begun. Each later answer is then pushed whole
/// under its own watermark; a new connection forgets the resyncs replaced.
#[test]
fn a_late_answer_to_a_replaced_on_demand_resync_is_skipped_and_the_later_one_still_answered() {
    let mut s = Session::new();
    s.resync(WM);
    answer_resync(&mut s, WM);
    // Replaced before any frame of its answer came: its whole answer is skipped.
    let (w2, w3) = (WM + 1_000, WM + 2_000);
    s.resync(w2);
    s.resync(w3);
    for frame in resync_frames_at(w2) {
        s.holds(&frame);
    }
    answer_resync(&mut s, w3);
    // Replaced once its answer had begun: the rest of it is skipped.
    let (w4, w5) = (WM + 3_000, WM + 4_000);
    s.resync(w4);
    let begun = resync_frames_at(w4);
    s.holds(&begun[0]);
    s.holds(&begun[1]);
    s.resync(w5);
    for frame in &begun[2..] {
        s.holds(frame);
    }
    answer_resync(&mut s, w5);
    // A resync replaced on a connection that then ended is forgotten with it: its answer on the
    // next connection is refused, as any answer to nothing asked.
    let (w6, w7) = (WM + 5_000, WM + 6_000);
    s.resync(w6);
    s.resync(w7);
    s.open();
    s.refuses(&format!("rsbegin|wm={w6}"), "no resync asked for");
}

#[test]
fn a_resync_cut_short_pushes_nothing() {
    let mut s = Session::new();
    let frames = resync_frames();
    // Cut short by the connection: a reopened stream drops what was held.
    s.resync(WM);
    s.holds(&frames[0]);
    s.holds(&frames[1]);
    s.open();
    s.refuses("rsend", "no resync begun");
    s.refuses(&frames[0], "no resync asked for");

    // Cut short by a frame that cannot be read: the whole resync is dropped, not the frame.
    s.resync(WM);
    s.holds(&frames[0]);
    s.holds(&frames[1]);
    s.refuses("rsorder|vid=V-3", "qty");
    s.refuses(&frames[2], "no resync begun");
    s.refuses("rsend", "no resync begun");

    // Cut short by a new resync: the older one's frames are held no longer, and the new one
    // waits for a begin that echoes its own instant.
    s.resync(WM);
    s.holds(&frames[0]);
    s.holds(&frames[1]);
    s.resync(WM + 1);
    s.refuses("rsend", "no resync begun");
    s.resync(WM + 2);
    s.refuses(&frames[0], "resync for another request");
    // That refusal ended the resync asked for too.
    s.refuses(&format!("rsbegin|wm={}", WM + 2), "no resync asked for");

    // Every other way a resync frame can be wrong drops it, nothing pushed.
    for (bad, what) in [
        ("rsbegin", "wm"),
        ("rsbegin|wm=x", "wm"),
        ("rspos|sym=TOYA-PERP|qty=x", "qty"),
        ("rspos|sym=TOYA-PERP|qty=1|avg=1e3", "avg"),
        ("rspos|qty=1", "sym"),
        ("rsorder|vid=V-3", "qty"),
    ] {
        s.resync(WM);
        if bad.starts_with("rsbegin") {
            s.refuses(bad, what);
        } else {
            s.holds(&frames[0]);
            s.refuses(bad, what);
        }
        s.refuses("rsend", "no resync begun");
    }
    s.resync(WM);
    s.holds(&frames[0]);
    s.refuses(&frames[0], "resync begun twice");
    s.refuses("rsend", "no resync begun");
    // An order or position outside a begun resync.
    s.resync(WM);
    s.refuses(&frames[1], "no resync begun");
    s.resync(WM);
    s.refuses(&frames[3], "no resync begun");
}

// ---------------------------------------------------------------------------------------------
// Authentication.
// ---------------------------------------------------------------------------------------------

/// The one span of a toy token starting at byte `at`.
fn token_at(at: u32) -> Vec<std::ops::Range<u32>> {
    let span = at..at + TOY_TOKEN.len() as u32;
    vec![span]
}

fn spans_of(codec: &ToyExec, text: &str) -> InboundSpans {
    codec.redact_inbound(Inbound::Frame(RawFrame::Text(text)))
}

#[test]
fn on_open_authenticates_with_the_toy_token_in_a_redaction_span() {
    let mut s = Session::new();
    let sent = s.open();
    let [
        Effect::Send {
            stream,
            frame,
            rpc,
            class,
            charge,
        },
    ] = sent.as_slice()
    else {
        panic!("expected one frame, got {sent:?}");
    };
    let head = format!("auth|ts={WALL}|token=");
    let text = format!("{head}{TOY_TOKEN}");
    assert_eq!(frame.bytes(), text.as_bytes());
    let span = head.len() as u32..text.len() as u32;
    assert_eq!(frame.redactions(), [span]);
    assert_eq!(*stream, EXEC_STREAM);
    assert_eq!(*rpc, None::<RpcCall>);
    assert_eq!(*class, TrafficClass::Safety);
    assert_eq!(*charge, RateCharge::one(OpKind::Control, None));
    // Its Debug shows no token.
    assert!(!format!("{frame:?}").contains(TOY_TOKEN));
}

#[test]
fn authenticated_is_reported_only_on_the_authentication_acknowledgement() {
    let mut s = Session::new();
    let ack = format!("auth|ok=1|token={TOY_TOKEN}");
    // Before the stream asked, an acknowledgement is not believed.
    s.refuses(&ack, "no authentication asked");
    s.open();
    // Nothing else the venue sends reports the stream authenticated.
    s.send(VenueCommand::Place(order(0, INST_A)), 81);
    let (_, pushed) = s.feed("item|rpc=81|i=0|res=ok|vid=V-1");
    assert!(
        !pushed
            .iter()
            .any(|(_, ev)| matches!(ev, ExecEvent::Conn { .. }))
    );
    s.refuses("auth|ok=1", "token");
    s.refuses("auth|ok=1|token=", "token");
    s.refuses(&format!("auth|ok=1|token={TOY_TOKEN}|ts=x"), "ts");
    s.refuses("auth|ok=2", "ok");
    s.refuses("auth", "ok");
    let authenticated = ExecEvent::Conn {
        stream: EXEC_STREAM,
        state: ConnState::Authenticated,
    };
    s.pushes(&ack, vec![none(authenticated.clone())]);
    // Once.
    s.refuses(&ack, "no authentication asked");

    // Replay hands the codec the acknowledgement with its token blanked (0028 item 5): it
    // decodes the same.
    s.open();
    let spans = spans_of(&s.codec, &ack);
    let mut blanked = ack.clone().into_bytes();
    for span in spans.body() {
        blanked[span.start as usize..span.end as usize].fill(b'2');
    }
    let blanked = String::from_utf8(blanked).unwrap();
    assert_ne!(blanked, ack);
    s.pushes(&blanked, vec![none(authenticated)]);
}

#[test]
fn a_refused_authentication_reports_the_refusal_and_never_authenticated() {
    let mut s = Session::new();
    s.open();
    s.pushes(
        "auth|ok=0|code=3002|msg=bad token",
        vec![none(ExecEvent::UncorrelatedError(Reject {
            kind: RejectKind::Unsupported,
            venue_code: Some("3002".into()),
            raw: "bad token".into(),
        }))],
    );
    s.refuses(
        &format!("auth|ok=1|token={TOY_TOKEN}"),
        "no authentication asked",
    );
    s.open();
    s.refuses("auth|ok=0", "code");
    // The refused frame left the stream waiting for its acknowledgement.
    s.pushes(
        &format!("auth|ok=1|token={TOY_TOKEN}"),
        vec![none(ExecEvent::Conn {
            stream: EXEC_STREAM,
            state: ConnState::Authenticated,
        })],
    );
}

#[test]
fn redact_inbound_names_the_toy_tokens_span_and_nothing_else() {
    let codec = ToyExec::new(Box::new(ToySigner));
    let ack = format!("auth|ok=1|token={TOY_TOKEN}|ts=3");
    let at = ack.find(TOY_TOKEN).unwrap() as u32;
    let spans = spans_of(&codec, &ack);
    assert_eq!(spans, InboundSpans::frame(token_at(at)));
    assert_eq!(spans.check(Inbound::Frame(RawFrame::Text(&ack))), Ok(()));
    // A token at the end of a record, and in a later line of a frame, is named too; an empty
    // one names nothing.
    let two = format!("order|x=1\nauth|token={TOY_TOKEN}");
    let at = two.find(TOY_TOKEN).unwrap() as u32;
    assert_eq!(spans_of(&codec, &two), InboundSpans::frame(token_at(at)));
    for none in ["auth|ok=1|token=", "order|cid=x|tokens=1", "", "x=token=1"] {
        assert_eq!(spans_of(&codec, none), InboundSpans::NONE, "{none}");
    }
    // A binary frame and an HTTP response carry no token of the toy's.
    let binary = Inbound::Frame(RawFrame::Binary(b"auth|token=abc"));
    assert_eq!(codec.redact_inbound(binary), InboundSpans::NONE);
    let resp = HttpResponse {
        status: 200,
        headers: &[],
        body: b"auth|token=abc",
    };
    let http = Inbound::Http(HttpTag(1), resp);
    assert_eq!(codec.redact_inbound(http), InboundSpans::NONE);
}

/// FBC-tnsf: a session over two planned endpoints opens each on the one codec, so each stream
/// authenticates on its own, and only a reopened order stream, where the resync is read, cuts a
/// resync short.
#[test]
fn each_stream_authenticates_on_its_own_and_only_the_order_streams_reopen_cuts_a_resync_short() {
    let account = fbc_core::StreamId(2);
    let ack = format!("auth|ok=1|token={TOY_TOKEN}");
    let authenticated = |stream| ExecEvent::Conn {
        stream,
        state: ConnState::Authenticated,
    };
    let mut s = Session::new();
    let on_account = |s: &mut Session, text: &str| {
        let (mut fx, mut sink, specs) = (Effects::new(), Collect::default(), toy::specs());
        let frame = RawFrame::Text(text);
        let result = toy::with_scope(|scope| {
            s.codec
                .on_frame(account, frame, scope, &specs, &mut sink, &mut fx)
        });
        (result, sink.0)
    };
    // The account stream asked nothing yet.
    let refused = Err(DecodeError::Malformed("no authentication asked"));
    assert_eq!(on_account(&mut s, &ack), (refused, Vec::new()));
    s.open();
    let mut fx = Effects::new();
    s.codec.on_open(account, &ctx(), &mut fx);
    let asked = fx.take();
    let [Effect::Send { stream, .. }] = asked.as_slice() else {
        panic!("one authentication: {asked:?}");
    };
    assert_eq!(*stream, account);
    // Each acknowledgement answers its own stream's, once.
    let want = vec![none(authenticated(account))];
    assert_eq!(on_account(&mut s, &ack), (Ok(()), want));
    assert_eq!(on_account(&mut s, &ack), (refused, Vec::new()));
    s.pushes(&ack, vec![none(authenticated(EXEC_STREAM))]);
    s.refuses(&ack, "no authentication asked");
    // The account stream reopening leaves a resync being read whole.
    s.resync(WM);
    let frames = resync_frames();
    s.holds(&frames[0]);
    s.codec.on_open(account, &ctx(), &mut Effects::new());
    for frame in &frames[1..frames.len() - 1] {
        s.holds(frame);
    }
    let (result, pushed) = s.feed(frames.last().unwrap());
    assert_eq!((result, pushed.len()), (Ok(()), frames.len()));
    // The order stream reopening cuts one short.
    s.resync(WM);
    s.holds(&frames[0]);
    s.open();
    s.refuses(&frames[1], "no resync begun");
}

// ---------------------------------------------------------------------------------------------
// The HTTP form's answers (decision 0181).
// ---------------------------------------------------------------------------------------------

/// One response answers every item of its request: each as its record says, with the venue's
/// time and number, an item the body leaves out `Unknown`, since nothing more will answer it;
/// and one `reject` alone refuses the request as a whole.
#[test]
fn a_posted_request_is_answered_by_its_responses_records() {
    let mut s = Session::over_http();
    s.send(VenueCommand::Place(order(0, INST_A)), 41);
    let place = item(0, Some(cid(0)), Some(vid("V-1")));
    assert_eq!(
        s.body(41, 200, b"item|rpc=41|i=0|res=ok|vid=V-1|ts=7|seq=3"),
        [(seq(7, 3), outcome(41, place, accepted()))]
    );
    // Answered, it waits for nothing: a second answer, like its deadline's, adds no item.
    assert!(
        s.body(41, 200, b"item|rpc=41|i=0|res=ok|vid=V-1")
            .is_empty()
    );
    assert!(s.answer(41, Err(HttpFailure::Lost)).is_empty());

    let batch = || VenueCommand::PlaceBatch(vec![order(0, INST_A), order(1, INST_B)]);
    s.send(batch(), 42);
    let second = outcome(
        42,
        item(1, Some(cid(1)), None),
        rejected("1001", RejectKind::PostOnlyWouldCross, "would cross"),
    );
    assert_eq!(
        s.body(
            42,
            200,
            b"item|rpc=42|i=1|res=rej|code=1001|msg=would cross\nitem|rpc=42|i=0|res=ok|vid=V-2",
        ),
        [
            none(outcome(
                42,
                item(0, Some(cid(0)), Some(vid("V-2"))),
                accepted()
            )),
            none(second),
        ]
    );
    s.send(batch(), 43);
    assert_eq!(
        s.body(43, 200, b"item|rpc=43|i=1|res=ok|vid=V-3"),
        [
            none(outcome(
                43,
                item(0, Some(cid(0)), None),
                SubmitOutcome::Unknown
            )),
            none(outcome(
                43,
                item(1, Some(cid(1)), Some(vid("V-3"))),
                accepted()
            )),
        ]
    );
    s.send(batch(), 44);
    assert_eq!(
        s.body(44, 200, b"reject|rpc=44|code=1005|ts=7|seq=4"),
        [(
            seq(7, 4),
            outcome(44, None, rejected("1005", RejectKind::Margin, ""))
        )]
    );
    assert!(s.answer(44, Err(HttpFailure::TimedOut)).is_empty());
}

/// Another status, a body that says nothing of the request, and one the codec cannot read whole
/// each leave the whole request `Unknown`, once: the venue may have acted on it.
#[test]
fn an_error_status_or_an_unreadable_answer_leaves_the_whole_request_unknown() {
    let item = "item|rpc=51|i=0|res=ok|vid=V-1";
    let cases: [(u16, Vec<u8>); 13] = [
        (500, item.into()),
        (404, b"".to_vec()),
        (302, item.into()),
        (200, b"".to_vec()),
        (200, vec![0xff, 0xfe]),
        (200, b"<html>".to_vec()),
        (200, b"item|rpc=52|i=0|res=ok".to_vec()),
        (200, b"item|i=0|res=ok".to_vec()),
        (200, b"item|rpc=51|i=9|res=ok".to_vec()),
        (200, b"item|rpc=51|i=0|res=maybe".to_vec()),
        (200, format!("{item}\n{item}").into()),
        (200, format!("{item}\nreject|rpc=51|code=1005").into()),
        (200, b"reject|rpc=51".to_vec()),
    ];
    for (status, body) in cases {
        let mut s = Session::over_http();
        s.send(
            VenueCommand::PlaceBatch(vec![order(0, INST_A), order(1, INST_B)]),
            51,
        );
        let unknown = [none(outcome(51, None, SubmitOutcome::Unknown))];
        let text = String::from_utf8_lossy(&body).into_owned();
        assert_eq!(s.body(51, status, &body), unknown, "{status} {text}");
        assert!(s.body(51, 200, item.as_bytes()).is_empty(), "{text}");
    }
}

/// A request with no response reports what its failure says became of it
/// ([`HttpFailure::outcome`]), for a place, a cancel and a refresh alike.
#[test]
fn a_posted_request_that_failed_reports_what_its_failure_says() {
    use NotSentReason::{Disconnected, StaleAuthorization};
    let cancel = VenueCommand::Cancel(CancelOrder {
        target: OrderRef::Client(cid(0)),
        inst: INST_A,
        side: Side::Buy,
        placement_nonce: None,
    });
    let ttl = toy::DEAD_MAN_MIN_TTL;
    let refresh = VenueCommand::RefreshDeadMan {
        timer: DeadManTimer::Instrument(INST_A),
        ttl,
    };
    for (failure, want) in [
        (HttpFailure::NotSent, SubmitOutcome::NotSent(Disconnected)),
        (
            HttpFailure::Stale,
            SubmitOutcome::NotSent(StaleAuthorization),
        ),
        (HttpFailure::TimedOut, SubmitOutcome::Unknown),
        (HttpFailure::Lost, SubmitOutcome::Unknown),
    ] {
        let base = WireUrl::plain("https://toy.invalid/v1");
        let mut s = Session {
            codec: ToyExec::dead_man(Box::new(ToySigner)).orders_over_http(base),
        };
        for (rpc, cmd) in (61..).zip([
            VenueCommand::Place(order(0, INST_A)),
            cancel.clone(),
            refresh.clone(),
        ]) {
            s.send(cmd, rpc);
            let want = [none(outcome(rpc, None, want.clone()))];
            assert_eq!(s.answer(rpc, Err(failure)), want, "{failure:?}");
        }
    }
}

/// Nothing orders a response with the stream's frames (decision 0181): an order's event before
/// the answer to its place, and that answer after the order has ended, are each decoded as they
/// are; and a deadline passed first leaves the response nothing to answer.
#[test]
fn an_orders_events_and_its_places_answer_are_read_in_either_order() {
    let event = |st: &str, seq: u64| {
        let cid = wire_cid(cid(0));
        format!(
            "order|cid={cid}|vid=V-1|sym=TOYA-PERP|side=B|{st}|cum=0|px=130865|qty=25|po=1|ro=0\
             |ts=5|seq={seq}"
        )
    };
    let mut s = Session::over_http();
    s.send(VenueCommand::Place(order(0, INST_A)), 71);
    for (st, seq, state) in [
        ("st=open", 1, VenueOrderState::Open),
        (
            "st=canceled|why=venue",
            2,
            VenueOrderState::Canceled(CancelReason::Venue),
        ),
    ] {
        let (result, pushed) = s.feed(&event(st, seq));
        assert_eq!(result, Ok(()));
        let [(_, ExecEvent::Order(update))] = pushed.as_slice() else {
            panic!("{pushed:?}");
        };
        assert_eq!(update.state, state);
    }
    let place = item(0, Some(cid(0)), Some(vid("V-1")));
    let want = [none(outcome(71, place, accepted()))];
    assert_eq!(s.body(71, 200, b"item|rpc=71|i=0|res=ok|vid=V-1"), want);

    s.send(VenueCommand::Place(order(1, INST_A)), 72);
    let unknown = [none(outcome(72, None, SubmitOutcome::Unknown))];
    assert_eq!(s.timeout(72), unknown);
    assert!(
        s.body(72, 200, b"item|rpc=72|i=0|res=ok|vid=V-2")
            .is_empty()
    );
}

/// The HTTP form asks for no other request: a tag of no order's is refused as the toy refuses
/// one without it, and beside a resync over REST each answer goes to the request it answers.
#[test]
fn the_http_form_combines_with_a_resync_over_rest() {
    let resp = || HttpResponse {
        status: 200,
        headers: &[],
        body: b"item|rpc=81|i=0|res=ok",
    };
    let on_http = |codec: &mut ToyExec, tag| {
        let (mut fx, mut sink, specs) = (Effects::new(), Collect::default(), toy::specs());
        let result = toy::with_scope(|scope| {
            codec.on_http(tag, Ok(resp()), scope, &specs, &mut sink, &mut fx)
        });
        (result, sink.0.len())
    };
    let mut alone = Session::over_http().codec;
    let none_asked = DecodeError::Malformed("the toy asks for no HTTP");
    assert_eq!(on_http(&mut alone, HttpTag(1)), (Err(none_asked), 0));

    let mut s = Session {
        codec: Session::over_http()
            .codec
            .rest_resync(WireUrl::plain("https://toy.invalid/v1")),
    };
    s.send(VenueCommand::Place(order(0, INST_A)), 81);
    let asked = s.resync(WALL);
    let [Effect::Http { tag, rpc: None, .. }] = asked.as_slice() else {
        panic!("{asked:?}");
    };
    // The place's records are no resync, and its request still waits for its own answer.
    let (refused, pushed) = on_http(&mut s.codec, *tag);
    assert!(refused.is_err() && pushed == 0);
    assert_eq!(s.body(81, 200, b"item|rpc=81|i=0|res=ok").len(), 1);
}
