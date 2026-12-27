//! FBC-evge, decision 0164: with no probe mode (`QfexExec::unprobed`), the resync reads missed
//! fills one held order at a time by its venue id, ends its epoch on any sign that the filter or
//! the paging was not honoured, and forgets an order once a finished resync has read it.
//!
//! - **The read.** Once the `get_user_orders` pages end, each order the codec holds with a venue
//!   id, placed on an earlier opening, is read in the order sent, once per venue id, one page in
//!   flight at a time: `{"type":"get_user_trades","params":{"limit":L,"offset":O,"order_id":"V"}}`
//!   with no `start_ts`, Safety traffic charged 0.5 under `Query` (items 4 and 5). Every fill the
//!   history lists of each such order is replayed, keyed by its `trade_id`, with our side and no
//!   time, so fbc-oms's ledger reads a fill heard live as a duplicate and a missed one as untimed;
//!   none of another order is (items 1 and 6). A latest fill time starts no read, and an order
//!   with no venue id is counted, not read (item 4).
//! - **The fences** (items 6 and 7), each ending the epoch, counted, with no bracket: a row of
//!   another order or none, whatever else it holds; a row of the order on another symbol, held or
//!   not; rows past the order's quantity; a full page adding no new `trade_id`; a page past the
//!   order's last, `floor(q / L) + 1`; and a trade heard live on an earlier opening that the read
//!   leaves out. A row of the order not as documented still refuses the page, and an err answering
//!   a page settles nothing, so the resync's own deadline ends the epoch.
//! - **Owing** (item 3, FBC-tfxk's race): an order whose `FILLED` came before its `fill_response`,
//!   the connection dropping between them, is held and read by the next resync; only a
//!   `fill_response` making up the shortfall releases it to 0147 item 3's rule. The
//!   `preprod_probe` codec holds it too, and reads it from its send time (decision 0173).
//! - **Forgetting** (item 8): at `ResyncEnd` every order but one the orders' pages listed open and
//!   an owing order whose read began before it became owing is forgotten; an unfinished resync
//!   forgets nothing.
//! - **Against a stub** answering `get_user_trades` as QFEX production did, an `ExecSession` runs
//!   the codec through the test's factory (decision 0163 item 4): the resync reads trades only by
//!   `order_id` for the orders it holds, ends within its deadline, replays every fill of each and
//!   none of another order; a stub ignoring `order_id` or the offset ends the epoch with no place
//!   written; and the same stub under `preprod_probe` shows today's read passing its deadline.
//! - **The history read** (FBC-dyo3, decision 0174), with both history keys set: the epoch's own
//!   `ResyncEnd` watches the orders it held unseen and reads `GET /user/historic-orders` at once,
//!   then `history_reread` after its reads end; an order exactly one row names `CANCELLED` by
//!   its client id as written has its trades read again and is ended `Canceled(Venue)`, no fill
//!   pushed and no cancel sent. Each answer that ends nothing, the bound, the tags and nonces, a
//!   new opening and decoder replay are held at the codec; against the stub, a session dropped
//!   with two orders resting ends both after its reconnect, its journal replaying exactly, and a
//!   drain or a stop at that `ResyncEnd` writes no history read.
//!
//! Every key, account, id and frame here is synthetic, built from the shapes QFEX's pages show
//! and the members the place stages' trades rows carried on production
//! (`fixtures/qfex/exec-recorded/drop-production/README.md`): no `timestamp` and no
//! `client_order_id`.

#[allow(dead_code)]
mod probe_harness;

#[path = "conformance/setup.rs"]
mod setup;

#[allow(dead_code)]
mod unprobed_venue;

#[allow(dead_code)]
#[path = "clustered_move/glue.rs"]
mod glue;

use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fbc_conformance::{
    Frame, HttpReply, HttpRouter, PathPattern, Pusher, Responder, StubServer, WsScript,
};
use fbc_core::{
    CancelReason, CidMatch, CidMint, ConnKey, CtxCall, Effect, Effects, EncodeCtx, Envelope,
    ExecCodec, ExecEvent, FillEvent, FillIdent, FillOrigin, HttpFailure, HttpMethod, HttpRequest,
    HttpTag, Inbound, Lots, MonoNs, NamespaceLease, NewOrder, NonceBlock, OpKind, OrderUpdate,
    RateCharge, RawFrame, RpcId, Side, SpecTable, SubmitHandle, Ticks, Tif, TimerTag, TrafficClass,
    VenueCommand, VenueConfig, VenueFactory, VenueOrderState, WireSlice, WireUrl, encode_cid,
};
use fbc_journal::{JournalReader, JournalWriter, RedactionKey, SinkConfig, journal_queue};
use fbc_runtime::http::Method;
use fbc_runtime::{
    DrainBound, ExecControl, ExecHandler, ExecReplay, ExecReplayConfig, ExecReplayCounters,
    ExecSession, Journal,
};
use fbc_venue_qfex::Qfex;
use fbc_venue_qfex::account_reads::{self, PageAsk};
use fbc_venue_qfex::auth::TradeAuth;
use fbc_venue_qfex::exec::{ARM, QfexExec, TRADE, TRADES_WEIGHT};
use fbc_venue_qfex::probe::{
    KEY_HISTORY_REREAD, KEY_HISTORY_WAIT, KEY_PAGE_SIZE, KEY_RESYNC_TIMEOUT,
};
use serde_json::Value;

use glue::{Glue, GlueHandler};

use probe_harness::{
    AAPL, NS, Out, RESYNC_TIMEOUT, Step, accepted, ack, answer_frame, authenticate, caps, cids,
    ctx, epoch, fill_frame, gtc, http_on, loopback, nested, order_frame, probe_on, quoted, resync,
    run_twice_on, secrets, spec_for, specs, text, timer, venue_id, wire_cid, with,
};
use unprobed_venue::{
    Dir, UnprobedVenue, registry, session_config, setup_cfg, unprobed, unprobed_codec,
};

// ----- Configurations, ids and frames -----

/// The configuration with no probe mode on loopback origins, its page size `size`.
fn cfg(size: u16) -> VenueConfig {
    with(unprobed("primary"), KEY_PAGE_SIZE, &size.to_string())
}

/// The `preprod_probe` codec's configuration on the same origins, its page size `size`.
fn probe_cfg(size: u16) -> VenueConfig {
    with(loopback("primary"), KEY_PAGE_SIZE, &size.to_string())
}

/// The `n`th made-up venue order UUID.
fn oid(n: u32) -> String {
    format!("{n:08x}-0000-4000-8000-{n:012x}")
}

/// The `n`th made-up trade UUID.
fn tid(n: u32) -> String {
    format!("{n:08x}-1111-4111-8111-{n:012x}")
}

/// The venue ids of our orders A, B and C.
fn a() -> String {
    oid(0xa)
}

fn b() -> String {
    oid(0xb)
}

fn c() -> String {
    oid(0xc)
}

/// `GET /user/positions`: the account flat.
const FLAT: &str = r#"{"balance":{},"positions":[]}"#;
/// An empty `get_user_orders` page.
const EMPTY_PAGE: &str = r#"{"all_orders_response":{"orders":[],"twaps":[]}}"#;

/// Our `n`th place: a buy of `qty` lots at 200.50 on `AAPL-USD`, in force `tif`.
fn place(n: usize, qty: i64, tif: Tif) -> VenueCommand {
    VenueCommand::Place(NewOrder {
        cid: cids()[n],
        qty: Lots::new(qty).unwrap(),
        tif,
        ..gtc()
    })
}

/// A limit GTC of a hundred lots, our `n`th.
fn gtc_of(n: usize) -> VenueCommand {
    place(n, 100, Tif::Gtc)
}

/// An `order_response` of our `n`th order under the venue id `vid`, with `changes`: its `ACK`
/// when there are none, which binds the venue id.
fn ours(n: usize, vid: &str, changes: &[(&str, Option<&str>)]) -> Step {
    let (cid, vid) = (quoted(&wire_cid(n)), quoted(vid));
    let mut all = vec![
        ("client_order_id", Some(cid.as_str())),
        ("order_id", Some(vid.as_str())),
        ("price", Some("200.5")),
    ];
    all.extend_from_slice(changes);
    Step::Frame(order_frame(&all))
}

/// Our `n`th order's `ACK` under `vid`.
fn acked(n: usize, vid: &str) -> Step {
    ours(n, vid, &[])
}

/// Our `n`th order under `vid` ended `status`, `remaining` left of its 1.0.
fn ended(n: usize, vid: &str, status: &str, remaining: &str) -> Step {
    let status = quoted(status);
    ours(
        n,
        vid,
        &[
            ("status", Some(&status)),
            ("quantity_remaining", Some(remaining)),
        ],
    )
}

/// A live `fill_response` of trade `t` of our `n`th order under the venue id `vid`, `qty` of it.
fn live(n: usize, vid: &str, t: u32, qty: &str) -> Step {
    Step::Frame(fill_frame(&[
        ("order_id", Some(&quoted(vid))),
        ("client_order_id", Some(&quoted(&wire_cid(n)))),
        ("trade_id", Some(&quoted(&tid(t)))),
        ("quantity", Some(qty)),
    ]))
}

/// A trades row with exactly the members the place stages' rows carried on QFEX production, in
/// their README's order: trade `t` of the order `vid`, a buy of `qty` at 200.50 on `symbol`, its
/// fee 0.002, with no `timestamp` and no `client_order_id`.
fn row_on(vid: &str, t: u32, qty: &str, symbol: &str) -> String {
    format!(
        r#"{{"aggressor_side":"BUY","fee":0.002,"order_id":"{vid}","order_type":"LIMIT","price":200.5,"quantity":{qty},"side":"BUY","symbol":"{symbol}","tif":"GTC","trade_id":"{}"}}"#,
        tid(t)
    )
}

/// [`row_on`] on `AAPL-USD`.
fn row(vid: &str, t: u32, qty: &str) -> String {
    row_on(vid, t, qty, "AAPL-USD")
}

/// The AsyncAPI's trades page, as QFEX production answered.
fn page(rows: &[String]) -> Step {
    Step::Frame(format!(
        r#"{{"user_trades_response":[{}]}}"#,
        rows.join(",")
    ))
}

/// The documented trades page, beside its count.
fn counted(rows: &[String]) -> Step {
    Step::Frame(format!(
        r#"{{"user_trades":[{}],"count":{}}}"#,
        rows.join(","),
        rows.len()
    ))
}

/// The frame asking the page at `offset` of `limit` trades of the order `vid`, exactly as
/// decision 0164 item 5 writes it: Safety traffic, the rate page's 0.5 under `Query`.
fn asked(vid: &str, limit: u16, offset: u32) -> Effect {
    trades_read(format!(
        r#"{{"type":"get_user_trades","params":{{"limit":{limit},"offset":{offset},"order_id":"{vid}"}}}}"#
    ))
}

/// The frame the probe asks its first page of 1000 trades with, from `start`, as decision 0132
/// item 5 writes it.
fn from_start(start: u64) -> Effect {
    trades_read(format!(
        r#"{{"type":"get_user_trades","params":{{"start_ts":{start},"limit":1000,"offset":0}}}}"#
    ))
}

/// A trades read asking `body`: Safety traffic, the rate page's 0.5 under `Query`.
fn trades_read(body: String) -> Effect {
    Effect::Send {
        stream: TRADE,
        frame: WireSlice::plain(body.into_bytes()),
        rpc: None,
        class: TrafficClass::Safety,
        charge: RateCharge {
            op: OpKind::Query,
            inst: None,
            weight: TRADES_WEIGHT,
        },
    }
}

/// Epoch `n` opened and authenticated, its resync asked with `ctx(at)`, the positions read (the
/// `http`th request) answered flat and the orders' page empty.
fn resynced(n: u64, at: u64, http: usize) -> Vec<Step> {
    let mut steps = epoch(n);
    steps.extend([
        Step::Resync(at),
        Step::Http {
            nth: http,
            status: 200,
            body: FLAT.to_owned(),
        },
        Step::frame(EMPTY_PAGE),
    ]);
    steps
}

/// The timer the resync of epoch `n` asked for, each epoch before it having asked its
/// authentication deadline and one resync's.
fn resync_timer(n: usize) -> usize {
    2 * (n - 1) + 1
}

/// A script of steps, which says where each step it is asked about lands.
#[derive(Default)]
struct Script(Vec<Step>);

impl Script {
    /// Adds `steps`, giving the index of the last.
    fn add(&mut self, steps: impl IntoIterator<Item = Step>) -> usize {
        self.0.extend(steps);
        self.0.len() - 1
    }
}

/// Each step's events, with no venue time.
fn events(out: &Out) -> Vec<ExecEvent> {
    out.events
        .iter()
        .map(|(meta, event)| {
            assert_eq!(*meta, fbc_core::VenueMeta::NONE);
            event.clone()
        })
        .collect()
}

/// The replayed fills `out` pushed.
fn replays(out: &Out) -> Vec<FillEvent> {
    events(out)
        .into_iter()
        .filter_map(|e| match e {
            ExecEvent::Fill(fill) => Some(fill),
            _ => None,
        })
        .collect()
}

/// Whether `out` is a whole bracket: `ResyncBegin` first and `ResyncEnd` last, and nothing sent.
fn bracket(out: &Out) -> bool {
    let events = events(out);
    matches!(events.first(), Some(ExecEvent::ResyncBegin { .. }))
        && events.last() == Some(&ExecEvent::ResyncEnd)
        && out.effects.is_empty()
}

/// Whether `out` ended the epoch with `reason` and nothing else.
fn ends(out: &Out, reason: &str) -> bool {
    out.events.is_empty()
        && matches!(
            out.effects.as_slice(),
            [Effect::Reconnect { stream: TRADE, reason: why }] if *why == reason
        )
}

fn fill_id(id: &str) -> fbc_core::FillId {
    fbc_core::dispatch_market_data(&caps(), |scope| scope.fill_id(id)).unwrap()
}

/// Trade `t` of the order `vid`, `lots` of it, as the resync replays it: keyed by its
/// `trade_id`, naming no client id, our side from the order, the fee 0.002 and no time.
fn replayed(vid: &str, t: u32, lots: i64) -> FillEvent {
    let usd = fbc_core::AssetSym::new("USD").unwrap();
    let fee = fbc_core::dispatch(&caps(), NS, |scope| scope.fee(2_000_000, usd)).unwrap();
    FillEvent {
        ident: FillIdent::Venue {
            fill: fill_id(&tid(t)),
            vid: Some(venue_id(vid)),
            cum_after: None,
        },
        origin: FillOrigin::Order {
            cid: None,
            px: Ticks(20_050),
        },
        inst: AAPL,
        side: Side::Buy,
        qty: Lots::new(lots).unwrap(),
        liquidity: fbc_core::Liquidity3::Unknown,
        fee,
        realized_pnl: None,
        realized_funding: None,
        replay: true,
    }
}

/// A fill ledger as a consumer keeps one, from the second epoch's watermark.
fn ledger() -> fbc_oms::FillLedger {
    let config = fbc_oms::LedgerConfig {
        max_age: Duration::from_secs(3_600),
        max_entries: 100,
    };
    fbc_oms::FillLedger::new(config, probe_harness::ctx(10).wall).unwrap()
}

/// What `ledger` makes of `fill`, applied through `registry` when it is applied.
fn admit(
    ledger: &mut fbc_oms::FillLedger,
    registry: &mut fbc_oms::Registry,
    fill: &FillEvent,
    at: u64,
) -> &'static str {
    match ledger.admit(fill, None, MonoNs(at)) {
        fbc_oms::Admission::Apply(accepted) => {
            registry.apply_fill(accepted).unwrap();
            "applied"
        }
        fbc_oms::Admission::Duplicate => "duplicate",
        fbc_oms::Admission::Untimed => "untimed",
        other => panic!("{other:?}"),
    }
}

/// Epoch 1, resynced with nothing held; then our places A and B, each acknowledged, and a fill
/// of A heard live, 40 lots of it; then epoch 2, whose resync's orders' page is empty. The
/// indexes of the fill heard live and of epoch 2's orders' page.
fn two_held(script: &mut Script) -> (usize, usize) {
    script.add(resynced(1, 2, 0));
    let heard = script.add([
        Step::Encode(gtc_of(0), 3),
        acked(0, &a()),
        Step::Encode(gtc_of(1), 4),
        acked(1, &b()),
        live(0, &a(), 1, "0.4"),
    ]);
    (heard, script.add(resynced(2, 10, 1)))
}

/// Every frame `outs` sent, as text.
fn sent(outs: &[Out]) -> Vec<String> {
    outs.iter()
        .flat_map(|out| &out.effects)
        .filter_map(|e| match e {
            Effect::Send { frame, .. } => Some(String::from_utf8(frame.bytes().to_vec()).unwrap()),
            _ => None,
        })
        .collect()
}

// ----- The read, the filter honoured -----

/// Items 4 to 8, at page sizes 1 and 1000, with the rows newest first and oldest first: epoch
/// 2's resync asks A's trades, then B's, by venue id, with no start time; replays every fill each
/// lists, a fill heard live a duplicate in the consumer's ledger and a missed one untimed, and
/// pushes its bracket before its deadline; and forgets both, so epoch 3's resync reads nothing.
#[test]
fn a_resync_reads_each_held_orders_trades_by_venue_id_and_replays_every_fill_it_lists() {
    for size in [1, 1000] {
        for newest_first in [false, true] {
            let mut script = Script::default();
            let (heard_at, page_two) = two_held(&mut script);
            let mut a_rows = vec![row(&a(), 1, "0.4"), row(&a(), 2, "0.6")];
            if newest_first {
                a_rows.reverse();
            }
            let b_rows = vec![row(&b(), 3, "1.0")];
            // A's pages, then B's: one page at size 1000, one row a page and an empty last at 1.
            let mut asks = Vec::new();
            for (vid, rows) in [(a(), &a_rows), (b(), &b_rows)] {
                let pages: Vec<Vec<String>> = match size {
                    1 => rows
                        .iter()
                        .map(|r| vec![r.clone()])
                        .chain([vec![]])
                        .collect(),
                    _ => vec![rows.clone()],
                };
                for (k, rows) in pages.iter().enumerate() {
                    let offset = u32::try_from(k).unwrap() * u32::from(size);
                    asks.push((vid.clone(), offset, script.0.len() - 1));
                    script.add([page(rows)]);
                }
            }
            let last = script.0.len() - 1;
            let epoch_three = script.add(resynced(3, 20, 2));
            let (codec, outs, _) = run_twice_on(&specs(), || unprobed_codec(&cfg(size)), &script.0);

            // Each page asked by the step before it, A's then B's, exactly as item 5 writes it.
            assert_eq!(outs[page_two].events, Vec::new(), "size {size}");
            for (vid, offset, at) in &asks {
                assert_eq!(
                    outs[*at].effects,
                    vec![asked(vid, size, *offset)],
                    "size {size}: step {at}"
                );
            }
            assert!(bracket(&outs[last]), "size {size}: {:?}", outs[last]);
            let mut want = vec![
                replayed(&a(), 1, 40),
                replayed(&a(), 2, 60),
                replayed(&b(), 3, 100),
            ];
            if newest_first {
                want.swap(0, 1);
            }
            assert_eq!(replays(&outs[last]), want, "size {size}");
            assert!(sent(&outs).iter().all(|f| !f.contains("start_ts")));

            // Fbc-oms's ledger: the fill heard live a duplicate, each missed one untimed.
            let mut ledger = ledger();
            let mut registry = fbc_oms::Registry::new();
            let Some((_, ExecEvent::Fill(heard))) = outs[heard_at].events.first().cloned() else {
                panic!("{:?}", outs[heard_at]);
            };
            assert_eq!(admit(&mut ledger, &mut registry, &heard, 1), "applied");
            let verdicts: Vec<(String, &str)> = replays(&outs[last])
                .iter()
                .map(|fill| {
                    let FillIdent::Venue { fill: id, .. } = &fill.ident else {
                        panic!("{fill:?}");
                    };
                    let verdict = admit(&mut ledger, &mut registry, fill, 2);
                    (id.as_str().to_owned(), verdict)
                })
                .collect();
            for (id, verdict) in verdicts {
                let want = if id == tid(1) { "duplicate" } else { "untimed" };
                assert_eq!(verdict, want, "size {size}: {id}");
            }

            // No start time, nothing of another order; both forgotten at ResyncEnd.
            let evidence = codec.last_resync().unwrap();
            assert!(evidence.finished);
            assert_eq!(evidence.start_ts, None);
            assert!(evidence.unplaced_trades.is_empty());
            let counts = codec.counts();
            assert_eq!(counts.unplaced_trades, 0);
            assert_eq!(counts.orders_forgotten, 2);
            assert_eq!(counts.resyncs, 3);
            assert!(bracket(&outs[epoch_three]), "{:?}", outs[epoch_three]);
            assert_eq!(replays(&outs[epoch_three]), Vec::new());
        }
    }
}

/// Item 5's body comes from one public function, which the codec's frame equals byte for byte,
/// and the documented page with its count is read as the AsyncAPI's is.
#[test]
fn the_public_body_is_the_codecs_frame_and_either_envelope_is_read() {
    let mut script = Script::default();
    script.add(resynced(1, 2, 0));
    script.add([Step::Encode(gtc_of(0), 3), acked(0, &a())]);
    let first = script.add(resynced(2, 10, 1));
    let last = script.add([counted(&[row(&a(), 1, "1.0")])]);
    let (_, outs, _) = run_twice_on(&specs(), || unprobed_codec(&cfg(1000)), &script.0);
    let body =
        account_reads::user_trades_by_order_body(&venue_id(&a()), PageAsk::new(1000, 0).unwrap());
    assert_eq!(
        body,
        format!(
            r#"{{"type":"get_user_trades","params":{{"limit":1000,"offset":0,"order_id":"{}"}}}}"#,
            a()
        )
    );
    let [Effect::Send { frame, .. }] = outs[first].effects.as_slice() else {
        panic!("{:?}", outs[first]);
    };
    assert_eq!(frame.bytes(), body.as_bytes());
    assert_eq!(outs[first].effects, vec![asked(&a(), 1000, 0)]);
    assert_eq!(replays(&outs[last]), vec![replayed(&a(), 1, 100)]);
}

/// Item 4: a fill of an order the codec does not hold starts no read, as the latest fill time
/// does under `preprod_probe`; the bracket comes on the orders' page.
#[test]
fn a_fill_of_another_order_alone_reads_no_trades() {
    let mut script = Script::default();
    script.add(resynced(1, 2, 0));
    script.add([Step::Frame(fill_frame(&[]))]);
    let page_two = script.add(resynced(2, 10, 1));
    let (codec, outs, _) = run_twice_on(&specs(), || unprobed_codec(&cfg(1000)), &script.0);
    assert!(bracket(&outs[page_two]), "{:?}", outs[page_two]);
    assert_eq!(codec.last_resync().unwrap().start_ts, None);
    // The contrast: the probe reads the trades from the latest fill time.
    let (_, probe_outs, _) = run_twice_on(&specs(), || probe_on(&probe_cfg(1000)), &script.0);
    let frames = sent(&probe_outs[page_two..=page_two]);
    let [frame] = frames.as_slice() else {
        panic!("{:?}", probe_outs[page_two]);
    };
    assert!(frame.contains(r#""start_ts":1760000003"#), "{frame}");
}

/// Decision 0185: with no probe mode, as `production_reconnecting` runs, an empty account
/// answered as QFEX production has answered `get_user_orders` since 2026-12-20, a `timestamp`
/// beside the page's arrays, finishes the resync as the unstamped page does.
#[test]
fn an_orders_page_stamped_with_a_timestamp_finishes_the_resync() {
    const STAMPED: &str =
        r#"{"all_orders_response":{"orders":[],"twaps":[],"timestamp":1797790412.715}}"#;
    let mut plain = Script::default();
    let plain_end = plain.add(resynced(1, 2, 0));
    let mut steps = resynced(1, 2, 0);
    *steps.last_mut().unwrap() = Step::frame(STAMPED);
    let mut stamped = Script::default();
    let stamped_end = stamped.add(steps);
    let (codec, outs, _) = run_twice_on(&specs(), || unprobed_codec(&cfg(1000)), &stamped.0);
    let (_, plain_outs, _) = run_twice_on(&specs(), || unprobed_codec(&cfg(1000)), &plain.0);
    assert!(bracket(&outs[stamped_end]), "{:?}", outs[stamped_end]);
    assert_eq!(outs, plain_outs);
    assert_eq!(stamped_end, plain_end);
    assert!(codec.last_resync().unwrap().finished);
}

/// Decision 0186, with no probe mode as `production_reconnecting` runs: members QFEX adds to the
/// positions answer and the orders' page are passed over, the resync finishing as it does
/// without them; a frame of a kind the codec does not read that says nothing of an order, a
/// fill or a position is passed over and counted with the epoch open; one that may still ends it.
#[test]
fn members_and_frames_qfex_adds_are_passed_over_unless_they_may_name_orders() {
    let mut steps = epoch(1);
    steps.extend([
        Step::Resync(2),
        Step::Http {
            nth: 0,
            status: 200,
            body: r#"{"balance":{},"positions":[],"as_of":1797790412.715,"stop_positions":[]}"#
                .to_owned(),
        },
        Step::frame(
            r#"{"all_orders_response":{"orders":[],"twaps":[],"stop_orders":[],"timestamp":1.5},"server_time":2}"#,
        ),
    ]);
    let resync_end = steps.len() - 1;
    steps.push(Step::frame(r#"{"heartbeat":{"seq":7}}"#));
    let quiet = steps.len() - 1;
    let (codec, outs, _) = run_twice_on(&specs(), || unprobed_codec(&cfg(1000)), &steps);
    assert!(bracket(&outs[resync_end]), "{:?}", outs[resync_end]);
    assert!(codec.last_resync().unwrap().finished);
    assert!(
        outs[quiet].result.is_ok() && outs[quiet].events.is_empty(),
        "{:?}",
        outs[quiet]
    );
    assert!(outs[quiet].effects.is_empty(), "{:?}", outs[quiet]);
    assert_eq!(codec.counts().unknown_frames, 1);
    // A frame of a new kind naming an order, a fill, a position or an error still ends the epoch.
    for frame in [
        r#"{"order_notice":{"order_id":"x"}}"#,
        r#"{"notice":[{"trade_id":"x"}]}"#,
        r#"{"type":"error","error_code":"x"}"#,
        r#"{"warning":{"status":"x"}}"#,
    ] {
        let mut steps = resynced(1, 2, 0);
        steps.push(Step::frame(frame));
        let last = steps.len() - 1;
        let (codec, outs, _) = run_twice_on(&specs(), || unprobed_codec(&cfg(1000)), &steps);
        assert!(outs[last].result.is_err(), "{frame}: {:?}", outs[last]);
        assert!(
            matches!(outs[last].effects.as_slice(), [Effect::Reconnect { .. }]),
            "{frame}: {:?}",
            outs[last]
        );
        assert_eq!(codec.counts().unknown_frames, 0, "{frame}");
    }
    // A member beside the positions or the page that lists an item still refuses the resync.
    for (positions, page) in [
        (
            r#"{"balance":{},"positions":[],"stop_positions":[{}]}"#,
            EMPTY_PAGE,
        ),
        (
            FLAT,
            r#"{"all_orders_response":{"orders":[],"twaps":[],"stop_orders":[{}]}}"#,
        ),
    ] {
        let mut steps = epoch(1);
        steps.extend([
            Step::Resync(2),
            Step::Http {
                nth: 0,
                status: 200,
                body: positions.to_owned(),
            },
            Step::frame(page),
        ]);
        let (codec, _, _) = run_twice_on(&specs(), || unprobed_codec(&cfg(1000)), &steps);
        assert!(
            codec.last_resync().is_none_or(|resync| !resync.finished),
            "{positions} {page}"
        );
    }
}

// ----- The fences -----

/// One fence: what epoch 2's first page of A answers with, the reason the epoch ends for, and
/// which count counts it.
type Fence = (&'static str, Vec<Step>, &'static str, fn(&QfexExec) -> u64);

const OTHER_ORDER: &str = "QFEX get_user_trades listed a row of another order";
const OTHER_SYMBOL: &str = "QFEX get_user_trades listed a row of the order on another symbol";
const OVERFILLED: &str = "QFEX get_user_trades listed more than the order's quantity";
const UNLISTED: &str = "QFEX get_user_trades left out a trade heard live on an earlier connection";
const REPEATED: &str = "a full QFEX get_user_trades page added no new trade_id";
const PAST: &str = "QFEX get_user_trades paged past the order's last page";

/// Items 6 and 7: each sign that the filter or the paging was not honoured ends the epoch with
/// its reason and its count, and pushes no bracket; a row of another order does whatever else it
/// holds, since nothing of it but its `order_id` is decoded.
#[test]
fn each_sign_the_filter_or_the_paging_was_not_honoured_ends_the_epoch_counted() {
    let other_order = |c: &QfexExec| c.counts().trades_other_order;
    let other_symbol = |c: &QfexExec| c.counts().trades_other_symbol;
    let no_trade_id = format!(r#"{{"order_id":"{}","symbol":"AAPL-USD"}}"#, b());
    let off_grid = row(&b(), 5, "1.0").replace("200.5", "200.505");
    let no_order_id = row(&a(), 5, "1.0").replace(&format!(r#""order_id":"{}","#, a()), "");
    let fences: Vec<Fence> = vec![
        (
            "a row of another order",
            vec![page(&[row(&a(), 1, "0.4"), row(&b(), 5, "0.1")])],
            OTHER_ORDER,
            other_order,
        ),
        (
            "a row of another order with no trade_id",
            vec![page(&[no_trade_id])],
            OTHER_ORDER,
            other_order,
        ),
        (
            "a row of another order off the grid",
            vec![page(&[off_grid])],
            OTHER_ORDER,
            other_order,
        ),
        (
            "a row naming no order",
            vec![page(&[no_order_id])],
            OTHER_ORDER,
            other_order,
        ),
        (
            "a row naming no order, not an object",
            vec![page(&["1".to_owned()])],
            OTHER_ORDER,
            other_order,
        ),
        (
            "a row of the order on another held symbol",
            vec![page(&[row_on(&a(), 1, "0.4", "XMPL-USD")])],
            OTHER_SYMBOL,
            other_symbol,
        ),
        (
            "a row of the order on a symbol not held",
            vec![page(&[row_on(&a(), 1, "0.4", "ZZZZ-USD")])],
            OTHER_SYMBOL,
            other_symbol,
        ),
        (
            "rows past the order's quantity",
            vec![page(&[
                row(&a(), 1, "0.4"),
                row(&a(), 2, "0.6"),
                row(&a(), 3, "0.01"),
            ])],
            OVERFILLED,
            |c| c.counts().trades_overfilled,
        ),
        (
            "a trade heard live on an earlier connection left out",
            vec![page(&[row(&a(), 2, "0.6")])],
            UNLISTED,
            |c| c.counts().trades_heard_unlisted,
        ),
    ];
    for (case, answers, reason, count) in fences {
        let mut script = Script::default();
        two_held(&mut script);
        let last = script.add(answers);
        let specs = two_symbols();
        let (codec, outs, _) = run_twice_on(&specs, || unprobed_codec(&cfg(1000)), &script.0);
        assert_eq!(outs[last].result, Ok(()), "{case}");
        assert!(ends(&outs[last], reason), "{case}: {:?}", outs[last]);
        assert_eq!(count(&codec), 1, "{case}");
        assert!(!codec.last_resync().unwrap().finished, "{case}");
        assert_eq!(codec.counts().resyncs_unfinished, 1, "{case}");
    }
}

/// The script's spec table: `AAPL-USD`, and `XMPL-USD`, so a row naming it is of a held symbol.
fn two_symbols() -> SpecTable {
    let mut specs = specs();
    specs.insert(spec_for("XMPL-USD", fbc_core::InstrumentId::new(8)));
    specs
}

/// Item 7's paging fences: at a page size of 1 a full page repeating the last ends the epoch;
/// at 2, pages each adding one new id end it once the next would pass `floor(q / L) + 1` pages
/// of an order of four lots.
#[test]
fn a_page_adding_no_new_trade_or_past_the_orders_last_ends_the_epoch() {
    // Size 1: A's one row, twice.
    let mut script = Script::default();
    script.add(resynced(1, 2, 0));
    script.add([Step::Encode(gtc_of(0), 3), acked(0, &a())]);
    script.add(resynced(2, 10, 1));
    let again = script.add([page(&[row(&a(), 1, "0.4")])]);
    let last = script.add([page(&[row(&a(), 1, "0.4")])]);
    let (codec, outs, _) = run_twice_on(&specs(), || unprobed_codec(&cfg(1)), &script.0);
    assert_eq!(outs[again].effects, vec![asked(&a(), 1, 1)]);
    assert!(ends(&outs[last], REPEATED), "{:?}", outs[last]);
    let counts = codec.counts();
    assert_eq!((counts.trades_repeated, counts.duplicate_rows), (1, 1));

    // Size 2, an order of four lots: three pages, offsets 0, 2 and 4, each adding one new id,
    // then a fourth would pass floor(4 / 2) + 1 = 3 pages.
    let mut script = Script::default();
    script.add(resynced(1, 2, 0));
    script.add([Step::Encode(place(0, 4, Tif::Gtc), 3), acked(0, &a())]);
    script.add(resynced(2, 10, 1));
    let lot = |t| row(&a(), t, "0.01");
    let mut at = Vec::new();
    for rows in [[lot(1), lot(2)], [lot(2), lot(3)]] {
        at.push(script.add([page(&rows)]));
    }
    let last = script.add([page(&[lot(3), lot(4)])]);
    let (codec, outs, _) = run_twice_on(&specs(), || unprobed_codec(&cfg(2)), &script.0);
    assert_eq!(outs[at[0]].effects, vec![asked(&a(), 2, 2)]);
    assert_eq!(outs[at[1]].effects, vec![asked(&a(), 2, 4)]);
    assert!(ends(&outs[last], PAST), "{:?}", outs[last]);
    let counts = codec.counts();
    assert_eq!((counts.trades_past_bound, counts.duplicate_rows), (1, 2));
}

/// Item 7's lower fence reads only trade ids heard on an earlier opening: a fill of A heard on
/// the current one, before the read list was fixed or during A's read, that the read does not
/// list ends nothing.
#[test]
fn a_fill_heard_on_the_current_opening_and_not_listed_ends_nothing() {
    for during in [false, true] {
        let mut script = Script::default();
        script.add(resynced(1, 2, 0));
        script.add([Step::Encode(gtc_of(0), 3), acked(0, &a())]);
        script.add(epoch(2));
        let fill = live(0, &a(), 7, "0.1");
        if during {
            script.add([
                Step::Resync(10),
                Step::Http {
                    nth: 1,
                    status: 200,
                    body: FLAT.to_owned(),
                },
                Step::frame(EMPTY_PAGE),
                fill,
            ]);
        } else {
            script.add([
                Step::Resync(10),
                fill,
                Step::Http {
                    nth: 1,
                    status: 200,
                    body: FLAT.to_owned(),
                },
                Step::frame(EMPTY_PAGE),
            ]);
        }
        let last = script.add([page(&[row(&a(), 1, "0.4")])]);
        let (codec, outs, _) = run_twice_on(&specs(), || unprobed_codec(&cfg(1000)), &script.0);
        assert!(bracket(&outs[last]), "during {during}: {:?}", outs[last]);
        assert_eq!(replays(&outs[last]), vec![replayed(&a(), 1, 40)]);
        assert_eq!(codec.counts().trades_heard_unlisted, 0);
    }
}

/// Item 6: a row of the order asked for not as documented, with no `trade_id` or off the size
/// step, refuses the page, as today, and ends the epoch.
#[test]
fn a_row_of_the_order_not_as_documented_refuses_the_page() {
    let no_trade_id = format!(
        r#"{{"order_id":"{}","symbol":"AAPL-USD","price":200.5,"quantity":1.0,"fee":0.002}}"#,
        a()
    );
    for bad in [no_trade_id, row(&a(), 1, "0.005")] {
        let mut script = Script::default();
        two_held(&mut script);
        let last = script.add([page(std::slice::from_ref(&bad))]);
        let (codec, outs, _) = run_twice_on(&specs(), || unprobed_codec(&cfg(1000)), &script.0);
        assert!(outs[last].result.is_err(), "{bad}: {:?}", outs[last]);
        assert!(ends(&outs[last], "an invalid QFEX resync page"), "{bad}");
        assert!(!codec.last_resync().unwrap().finished);
    }
}

/// Decision 0134 item 5, as item 7 reads it: an err answering a page settles nothing, and the
/// resync's own deadline ends the epoch with no bracket.
#[test]
fn an_err_answering_a_page_settles_nothing_and_the_deadline_ends_the_epoch() {
    let mut script = Script::default();
    two_held(&mut script);
    let echo = format!(
        r#"{{"type":"get_user_trades","params":{{"limit":1000,"offset":0,"order_id":"{}"}}}}"#,
        a()
    );
    let err = script.add([Step::Frame(nested("InvalidParameter", "\"bad\"", &echo))]);
    let deadline = script.add([Step::Timer {
        nth: resync_timer(2),
        at: 40,
    }]);
    let (codec, outs, _) = run_twice_on(&specs(), || unprobed_codec(&cfg(1000)), &script.0);
    assert_eq!(outs[err], Out::quiet(), "{:?}", outs[err]);
    assert!(
        ends(
            &outs[deadline],
            "QFEX resync not ended within qfex.exec.resync_timeout"
        ),
        "{:?}",
        outs[deadline]
    );
    assert!(!codec.last_resync().unwrap().finished);
}

// ----- Owing: FBC-tfxk's race -----

/// Item 3: an IOC whose `FILLED` came before its `fill_response`, the connection dropping
/// between them, is held, and epoch 2's resync reads it by venue id and replays its fill, which
/// the consumer's ledger refuses as untimed, the alarm; the next resync reads nothing. Under
/// `preprod_probe` decision 0173 holds it owing too: epoch 2's resync reads trades from its send
/// time, replays the same fill, and then forgets it, so epoch 3's reads nothing.
#[test]
fn an_order_filled_before_its_fill_response_and_dropped_between_has_its_fill_replayed() {
    let mut script = Script::default();
    script.add(resynced(1, 2, 0));
    script.add([
        Step::Encode(place(2, 100, Tif::Ioc), 3),
        acked(2, &c()),
        ended(2, &c(), "FILLED", "0"),
    ]);
    let page_two = script.add(resynced(2, 10, 1));
    let last = script.add([page(&[row(&c(), 1, "1.0")])]);
    let epoch_three = script.add(resynced(3, 20, 2));
    let (codec, outs, _) = run_twice_on(&specs(), || unprobed_codec(&cfg(1000)), &script.0);
    assert_eq!(outs[page_two].effects, vec![asked(&c(), 1000, 0)]);
    assert!(bracket(&outs[last]));
    let fills = replays(&outs[last]);
    assert_eq!(fills, vec![replayed(&c(), 1, 100)]);
    let mut ledger = ledger();
    let mut registry = fbc_oms::Registry::new();
    assert_eq!(admit(&mut ledger, &mut registry, &fills[0], 1), "untimed");
    assert!(bracket(&outs[epoch_three]), "{:?}", outs[epoch_three]);
    let counts = codec.counts();
    assert_eq!((counts.orders_owing, counts.orders_forgotten), (1, 1));

    // Under the probe, held owing as well (decision 0173): read from its send time, at 3 s.
    let (probe, probe_outs, _) = run_twice_on(&specs(), || probe_on(&probe_cfg(1000)), &script.0);
    assert_eq!(
        probe_outs[page_two].effects,
        vec![from_start(1_760_000_003)]
    );
    assert!(bracket(&probe_outs[last]), "{:?}", probe_outs[last]);
    assert_eq!(replays(&probe_outs[last]), vec![replayed(&c(), 1, 100)]);
    assert!(
        bracket(&probe_outs[epoch_three]),
        "{:?}",
        probe_outs[epoch_three]
    );
    assert_eq!(probe.counts().orders_owing, 1);
}

/// Item 3's other cases: a `fill_response` before the drop makes up the shortfall and the order
/// is forgotten at once; a `CANCELLED` or `IOC_CANCELLED`, nothing filled or a part filled by its
/// `quantity_remaining`, with no fill heard, never makes an order owing, since item 2 reads
/// neither for the filled part; a partial `FILLED`, then `IOC_CANCELLED`, with no fill heard,
/// does.
#[test]
fn a_fill_response_releases_an_owing_order_and_a_cancel_never_makes_one() {
    let cases: [(&str, Vec<Step>, bool); 5] = [
        (
            "filled, then its fill_response",
            vec![ended(2, &c(), "FILLED", "0"), live(2, &c(), 1, "1.0")],
            false,
        ),
        (
            "cancelled, nothing filled",
            vec![ended(2, &c(), "CANCELLED", "1.0")],
            false,
        ),
        (
            "cancelled, a part filled",
            vec![ended(2, &c(), "CANCELLED", "0.4")],
            false,
        ),
        (
            "IOC_CANCELLED, a part filled",
            vec![ended(2, &c(), "IOC_CANCELLED", "0.4")],
            false,
        ),
        (
            "a partial FILLED, then IOC_CANCELLED",
            vec![
                ended(2, &c(), "FILLED", "0.4"),
                ended(2, &c(), "IOC_CANCELLED", "0.4"),
            ],
            true,
        ),
    ];
    for (case, ends, read) in cases {
        let mut script = Script::default();
        script.add(resynced(1, 2, 0));
        script.add([Step::Encode(place(2, 100, Tif::Ioc), 3), acked(2, &c())]);
        script.add(ends);
        let page_two = script.add(resynced(2, 10, 1));
        let (codec, outs, _) = run_twice_on(&specs(), || unprobed_codec(&cfg(1000)), &script.0);
        let counts = codec.counts();
        if read {
            assert_eq!(outs[page_two].effects, vec![asked(&c(), 1000, 0)], "{case}");
            assert_eq!(counts.orders_owing, 1, "{case}");
        } else {
            assert!(bracket(&outs[page_two]), "{case}: {:?}", outs[page_two]);
            if !case.starts_with("filled") {
                assert_eq!(counts.orders_owing, 0, "{case}");
            }
        }
    }
    // Released by its fill_response, it had been owing.
    let mut script = Script::default();
    script.add(resynced(1, 2, 0));
    script.add([
        Step::Encode(place(2, 100, Tif::Ioc), 3),
        acked(2, &c()),
        ended(2, &c(), "FILLED", "0"),
        live(2, &c(), 1, "1.0"),
    ]);
    let (codec, _, _) = run_twice_on(&specs(), || unprobed_codec(&cfg(1000)), &script.0);
    assert_eq!(codec.counts().orders_owing, 1);
}

/// Item 3: only a `fill_response` that makes up an owing order's stated part releases it. An IOC
/// `FILLED` whole, then a `fill_response` of half of it or one of another order, the connection
/// dropping: still owing, it is read by epoch 2's resync, and the rows listed replayed.
#[test]
fn a_fill_response_short_of_the_part_or_of_another_order_releases_no_owing_order() {
    let another = Step::Frame(fill_frame(&[
        ("order_id", Some(&quoted(&oid(0x77)))),
        ("trade_id", Some(&quoted(&tid(3)))),
    ]));
    let cases = [
        (
            "half of ours",
            live(2, &c(), 2, "0.5"),
            vec![row(&c(), 1, "0.5"), row(&c(), 2, "0.5")],
            vec![replayed(&c(), 1, 50), replayed(&c(), 2, 50)],
        ),
        (
            "another order's",
            another,
            vec![row(&c(), 1, "1.0")],
            vec![replayed(&c(), 1, 100)],
        ),
    ];
    for (case, fill, rows, fills) in cases {
        let mut script = Script::default();
        script.add(resynced(1, 2, 0));
        script.add([
            Step::Encode(place(2, 100, Tif::Ioc), 3),
            acked(2, &c()),
            ended(2, &c(), "FILLED", "0"),
            fill,
        ]);
        let page_two = script.add(resynced(2, 10, 1));
        let last = script.add([page(&rows)]);
        let (codec, outs, _) = run_twice_on(&specs(), || unprobed_codec(&cfg(1000)), &script.0);
        assert_eq!(outs[page_two].effects, vec![asked(&c(), 1000, 0)], "{case}");
        assert!(bracket(&outs[last]), "{case}: {:?}", outs[last]);
        assert_eq!(replays(&outs[last]), fills, "{case}");
        assert_eq!(codec.counts().orders_owing, 1, "{case}");
    }
}

/// Item 2 with item 3 (FBC-qudu): an order's lots heard live are credited once per trade id, so
/// the same `fill_response` heard twice adds its lots once. Half the order's 1.0 heard twice and
/// then a `FILLED` stating the whole of it filled leave the order short, so it is owing at the
/// drop, and the next resync asks its trades by `order_id` and replays the fill it missed.
#[test]
fn a_fill_response_heard_twice_is_credited_once_so_a_short_filled_order_goes_owing() {
    let mut script = Script::default();
    script.add(resynced(1, 2, 0));
    script.add([
        Step::Encode(place(2, 100, Tif::Ioc), 3),
        acked(2, &c()),
        live(2, &c(), 1, "0.5"),
        live(2, &c(), 1, "0.5"),
        ended(2, &c(), "FILLED", "0"),
    ]);
    let page_two = script.add(resynced(2, 10, 1));
    let last = script.add([page(&[row(&c(), 1, "0.5"), row(&c(), 2, "0.5")])]);
    let (codec, outs, _) = run_twice_on(&specs(), || unprobed_codec(&cfg(1000)), &script.0);
    assert_eq!(outs[page_two].effects, vec![asked(&c(), 1000, 0)]);
    assert!(bracket(&outs[last]), "{:?}", outs[last]);
    assert!(
        replays(&outs[last]).contains(&replayed(&c(), 2, 50)),
        "{:?}",
        outs[last]
    );
    assert_eq!(codec.counts().orders_owing, 1);
}

/// Item 3 read with 0147 item 3: an owing order made up by a `fill_response` on an epoch whose
/// resync has not ended, placed on an earlier opening, is kept for that resync's read.
#[test]
fn an_owing_order_released_before_its_epochs_resync_ends_is_still_read() {
    let mut script = Script::default();
    script.add(resynced(1, 2, 0));
    script.add([
        Step::Encode(place(2, 100, Tif::Ioc), 3),
        acked(2, &c()),
        ended(2, &c(), "FILLED", "0"),
    ]);
    script.add(epoch(2));
    script.add([Step::Resync(10), live(2, &c(), 1, "1.0")]);
    let page_two = script.add([
        Step::Http {
            nth: 1,
            status: 200,
            body: FLAT.to_owned(),
        },
        Step::frame(EMPTY_PAGE),
    ]);
    let last = script.add([page(&[row(&c(), 1, "1.0")])]);
    let epoch_three = script.add(resynced(3, 20, 2));
    let (_, outs, _) = run_twice_on(&specs(), || unprobed_codec(&cfg(1000)), &script.0);
    assert_eq!(outs[page_two].effects, vec![asked(&c(), 1000, 0)]);
    assert_eq!(replays(&outs[last]), vec![replayed(&c(), 1, 100)]);
    assert!(bracket(&outs[epoch_three]));
}

/// Items 3 and 8: an order that becomes owing during its own read is kept past that resync's
/// `ResyncEnd`, and the next resync reads it again, then forgets it.
#[test]
fn an_order_that_becomes_owing_during_its_read_is_read_again() {
    let mut script = Script::default();
    script.add(resynced(1, 2, 0));
    script.add([Step::Encode(gtc_of(2), 3), acked(2, &c())]);
    let page_two = script.add(resynced(2, 10, 1));
    script.add([ended(2, &c(), "FILLED", "0")]);
    let last = script.add([page(&[])]);
    let page_three = script.add(resynced(3, 20, 2));
    let again = script.add([page(&[row(&c(), 1, "1.0")])]);
    let epoch_four = script.add(resynced(4, 30, 3));
    let (codec, outs, _) = run_twice_on(&specs(), || unprobed_codec(&cfg(1000)), &script.0);
    assert_eq!(outs[page_two].effects, vec![asked(&c(), 1000, 0)]);
    assert!(bracket(&outs[last]));
    assert_eq!(outs[page_three].effects, vec![asked(&c(), 1000, 0)]);
    assert_eq!(replays(&outs[again]), vec![replayed(&c(), 1, 100)]);
    assert!(bracket(&outs[epoch_four]));
    assert_eq!(codec.counts().orders_forgotten, 1);
}

/// Items 2 and 3: an order already held ended, kept for its epoch's resync by decision 0147 item
/// 3, that a later `FILLED` shows short of its fills heard live becomes owing; its read began
/// before then, so that resync keeps it, and the next reads it again, replays its fill and then
/// forgets it.
#[test]
fn an_order_held_ended_that_a_later_filled_shows_short_becomes_owing() {
    let mut script = Script::default();
    script.add(resynced(1, 2, 0));
    script.add([Step::Encode(gtc_of(2), 3), acked(2, &c())]);
    script.add(epoch(2));
    script.add([
        Step::Resync(10),
        ended(2, &c(), "CANCELLED", "1.0"),
        Step::Http {
            nth: 1,
            status: 200,
            body: FLAT.to_owned(),
        },
    ]);
    let page_two = script.add([Step::frame(EMPTY_PAGE)]);
    script.add([ended(2, &c(), "FILLED", "0")]);
    let last = script.add([page(&[])]);
    let page_three = script.add(resynced(3, 20, 2));
    let again = script.add([page(&[row(&c(), 1, "1.0")])]);
    let epoch_four = script.add(resynced(4, 30, 3));
    let (codec, outs, _) = run_twice_on(&specs(), || unprobed_codec(&cfg(1000)), &script.0);
    assert_eq!(outs[page_two].effects, vec![asked(&c(), 1000, 0)]);
    assert!(bracket(&outs[last]), "{:?}", outs[last]);
    assert_eq!(outs[page_three].effects, vec![asked(&c(), 1000, 0)]);
    assert_eq!(replays(&outs[again]), vec![replayed(&c(), 1, 100)]);
    assert!(bracket(&outs[epoch_four]), "{:?}", outs[epoch_four]);
    let counts = codec.counts();
    assert_eq!((counts.orders_owing, counts.orders_forgotten), (1, 1));
}

// ----- Forgetting -----

/// An `orders` row naming the order `vid` open, with no client id.
fn listed(vid: &str) -> String {
    let id = quoted(vid);
    probe_harness::row(
        probe_harness::ORDER_ROW,
        &[
            ("order_id", Some(id.as_str())),
            ("client_order_id", Some("\"\"")),
        ],
    )
}

/// Item 8: an order the orders' pages listed open is kept and read again at the next resync; an
/// order they did not list is forgotten once that resync ends; an order ended live between A's
/// and B's pages is still read.
#[test]
fn a_listed_order_is_kept_and_read_again_and_an_unlisted_one_is_forgotten() {
    let mut script = Script::default();
    script.add(resynced(1, 2, 0));
    script.add([
        Step::Encode(gtc_of(0), 3),
        acked(0, &a()),
        Step::Encode(gtc_of(1), 4),
        acked(1, &b()),
    ]);
    script.add(epoch(2));
    let page_two = script.add([
        Step::Resync(10),
        Step::Http {
            nth: 1,
            status: 200,
            body: FLAT.to_owned(),
        },
        Step::Frame(format!(
            r#"{{"all_orders_response":{{"orders":[{}],"twaps":[]}}}}"#,
            listed(&a())
        )),
    ]);
    script.add([ended(1, &b(), "CANCELLED", "1.0")]);
    let b_asked = script.add([page(&[])]);
    let last = script.add([page(&[])]);
    let page_three = script.add(resynced(3, 20, 2));
    let a_again = script.add([page(&[])]);
    let (codec, outs, _) = run_twice_on(&specs(), || unprobed_codec(&cfg(1000)), &script.0);
    assert_eq!(outs[page_two].effects, vec![asked(&a(), 1000, 0)]);
    assert_eq!(outs[b_asked].effects, vec![asked(&b(), 1000, 0)]);
    assert!(bracket(&outs[last]));
    assert!(
        events(&outs[last])
            .iter()
            .any(|e| matches!(e, ExecEvent::ResyncOrder(o) if o.vid == venue_id(&a())))
    );
    // Epoch 3 reads A alone: B was forgotten at epoch 2's ResyncEnd, and A, not listed then,
    // at epoch 3's.
    assert_eq!(outs[page_three].effects, vec![asked(&a(), 1000, 0)]);
    assert!(bracket(&outs[a_again]));
    assert_eq!(codec.counts().orders_forgotten, 2);
}

/// Item 8: a resync that does not finish forgets nothing, so the next reads both orders again.
#[test]
fn an_unfinished_resync_forgets_nothing() {
    let mut script = Script::default();
    two_held(&mut script);
    script.add([page(&[row(&a(), 1, "0.4")])]);
    let page_three = script.add(resynced(3, 20, 2));
    let b_asked = script.add([page(&[row(&a(), 1, "0.4")])]);
    let last = script.add([page(&[])]);
    let (codec, outs, _) = run_twice_on(&specs(), || unprobed_codec(&cfg(1000)), &script.0);
    assert_eq!(outs[page_three].effects, vec![asked(&a(), 1000, 0)]);
    assert_eq!(outs[b_asked].effects, vec![asked(&b(), 1000, 0)]);
    assert!(bracket(&outs[last]));
    let counts = codec.counts();
    assert_eq!((counts.resyncs_unfinished, counts.orders_forgotten), (1, 2));
}

/// Item 8: the trade ids heard live are cleared at each `ResyncEnd`, so a fill of A heard before
/// a finished resync read it is not asked of a later read of A, which the pages kept: epoch 3's
/// read of A, its page empty, pushes its bracket.
#[test]
fn the_trade_ids_heard_are_cleared_at_each_resync_end() {
    let mut script = Script::default();
    script.add(resynced(1, 2, 0));
    script.add([
        Step::Encode(gtc_of(0), 3),
        acked(0, &a()),
        live(0, &a(), 1, "0.4"),
    ]);
    script.add(epoch(2));
    let page_two = script.add([
        Step::Resync(10),
        Step::Http {
            nth: 1,
            status: 200,
            body: FLAT.to_owned(),
        },
        Step::Frame(format!(
            r#"{{"all_orders_response":{{"orders":[{}],"twaps":[]}}}}"#,
            listed(&a())
        )),
    ]);
    let last_two = script.add([page(&[row(&a(), 1, "0.4")])]);
    let page_three = script.add(resynced(3, 20, 2));
    let last = script.add([page(&[])]);
    let (codec, outs, _) = run_twice_on(&specs(), || unprobed_codec(&cfg(1000)), &script.0);
    assert_eq!(outs[page_two].effects, vec![asked(&a(), 1000, 0)]);
    assert!(bracket(&outs[last_two]), "{:?}", outs[last_two]);
    assert_eq!(outs[page_three].effects, vec![asked(&a(), 1000, 0)]);
    assert!(bracket(&outs[last]), "{:?}", outs[last]);
    assert_eq!(codec.counts().trades_heard_unlisted, 0);
}

/// Item 4: the read list runs in the order sent across the codec's two lists, an order kept
/// ended (decision 0147 item 3) read before one sent after it and still open.
#[test]
fn the_read_list_runs_in_the_order_sent_across_the_held_lists() {
    let mut script = Script::default();
    script.add(resynced(1, 2, 0));
    script.add([
        Step::Encode(gtc_of(0), 3),
        acked(0, &a()),
        Step::Encode(gtc_of(1), 4),
        acked(1, &b()),
    ]);
    script.add(epoch(2));
    script.add([
        Step::Resync(10),
        ended(0, &a(), "CANCELLED", "1.0"),
        Step::Http {
            nth: 1,
            status: 200,
            body: FLAT.to_owned(),
        },
    ]);
    let page_two = script.add([Step::frame(EMPTY_PAGE)]);
    let b_asked = script.add([page(&[])]);
    let last = script.add([page(&[])]);
    let (_, outs, _) = run_twice_on(&specs(), || unprobed_codec(&cfg(1000)), &script.0);
    assert_eq!(outs[page_two].effects, vec![asked(&a(), 1000, 0)]);
    assert_eq!(outs[b_asked].effects, vec![asked(&b(), 1000, 0)]);
    assert!(bracket(&outs[last]), "{:?}", outs[last]);
}

/// Item 6: a trade the rows of two held orders both list is pushed once in the bracket, as the
/// probe modes' read pushes a trade once whichever page lists it.
#[test]
fn a_trade_two_orders_rows_list_is_replayed_once() {
    let mut script = Script::default();
    two_held(&mut script);
    script.add([page(&[row(&a(), 1, "0.4")])]);
    let last = script.add([page(&[row(&b(), 1, "0.4")])]);
    let (_, outs, _) = run_twice_on(&specs(), || unprobed_codec(&cfg(1000)), &script.0);
    assert!(bracket(&outs[last]), "{:?}", outs[last]);
    assert_eq!(replays(&outs[last]), vec![replayed(&a(), 1, 40)]);
}

/// Item 4: a place no reply bound to a venue id is counted and not read, and forgotten once the
/// resync ends; and two orders bound to one venue id are read once.
#[test]
fn an_order_with_no_venue_id_is_counted_not_read_and_one_venue_id_is_read_once() {
    let mut script = Script::default();
    script.add(resynced(1, 2, 0));
    script.add([
        Step::Encode(gtc_of(0), 3),
        Step::Encode(gtc_of(1), 4),
        acked(1, &b()),
        Step::Encode(gtc_of(3), 5),
        acked(3, &b()),
    ]);
    let page_two = script.add(resynced(2, 10, 1));
    let last = script.add([page(&[])]);
    let page_three = script.add(resynced(3, 20, 2));
    let (codec, outs, _) = run_twice_on(&specs(), || unprobed_codec(&cfg(1000)), &script.0);
    assert_eq!(outs[page_two].effects, vec![asked(&b(), 1000, 0)]);
    assert!(bracket(&outs[last]));
    assert!(bracket(&outs[page_three]));
    let counts = codec.counts();
    assert_eq!((counts.orders_unbound, counts.orders_forgotten), (1, 3));
}

/// Item 4: no order placed on the current opening is read; in a session none can be, since
/// decision 0058 holds places until `ResyncEnd`, but the codec takes one sent before its orders'
/// page answers. Item 8, read as written, then forgets it at that `ResyncEnd`, since its pages
/// did not list it and it is not owing.
#[test]
fn an_order_placed_on_the_current_opening_is_not_read() {
    let mut script = Script::default();
    script.add(resynced(1, 2, 0));
    script.add([Step::Encode(gtc_of(0), 3), acked(0, &a())]);
    script.add(epoch(2));
    script.add([
        Step::Resync(10),
        Step::Http {
            nth: 1,
            status: 200,
            body: FLAT.to_owned(),
        },
        Step::Encode(gtc_of(1), 11),
        acked(1, &b()),
    ]);
    let page_two = script.add([Step::frame(EMPTY_PAGE)]);
    let last = script.add([page(&[])]);
    let (codec, outs, _) = run_twice_on(&specs(), || unprobed_codec(&cfg(1000)), &script.0);
    assert_eq!(outs[page_two].effects, vec![asked(&a(), 1000, 0)]);
    assert!(bracket(&outs[last]), "{:?}", outs[last]);
    let counts = codec.counts();
    assert_eq!((counts.orders_unbound, counts.orders_forgotten), (0, 2));
}

// ----- Decision 0174: the history read after ResyncEnd -----

/// [`cfg`] with both of decision 0174's keys: a read every 500 ms, each order watched at most
/// 2 s past its first read (item 2).
fn keyed(size: u16) -> VenueConfig {
    let cfg = with(cfg(size), KEY_HISTORY_REREAD, "500ms");
    with(cfg, KEY_HISTORY_WAIT, "2s")
}

/// The history timer's tag on opening `n` (item 9).
fn history_timer(n: u64) -> TimerTag {
    TimerTag((4 << 32) | n)
}

/// The history timer of opening `n` armed at once, as a `ResyncEnd` arms it (item 4).
fn at_once(n: u64) -> Effect {
    Effect::Timer {
        tag: history_timer(n),
        after: Duration::ZERO,
    }
}

/// The history timer of opening `n` armed again, `qfex.exec.history_reread` after an answer.
fn again(n: u64) -> Effect {
    Effect::Timer {
        tag: history_timer(n),
        after: Duration::from_millis(500),
    }
}

/// The history read's tag on opening `n` (item 9).
fn history_tag(n: u64) -> HttpTag {
    HttpTag((5 << 32) | n)
}

/// `T` for A, sent at `ctx(3)`: 1 760 000 003 less 600 s, its colons written `%3A`.
const START_A: &str = "2025-10-09T08%3A43%3A23Z";
/// `T` for B, sent at `ctx(4)`.
const START_B: &str = "2025-10-09T08%3A43%3A24Z";

/// Item 4's read on opening `n` of `cfg`'s codec, fired with `ctx(at)`, from `start`: signed by
/// the codec's credentials from that context, Normal traffic, awaited for the resync timeout.
fn historic_request(cfg: &VenueConfig, n: u64, at: u64, start: &str) -> Effect {
    let headers = TradeAuth::new(cfg, secrets())
        .unwrap()
        .rest_headers(&ctx(at))
        .unwrap();
    Effect::Http {
        tag: history_tag(n),
        req: HttpRequest {
            method: HttpMethod::Get,
            url: WireUrl::plain(format!(
                "http://127.0.0.1:9002/user/historic-orders?limit=1000&offset=0&start={start}"
            )),
            headers,
            body: WireSlice::plain(Vec::new()),
        },
        rpc: None,
        timeout: RESYNC_TIMEOUT,
        class: TrafficClass::Normal,
        charge: RateCharge::one(OpKind::Rest, None),
    }
}

/// Item 5's page of the trades of the order `vid`: decision 0164 item 5's frame and charge, as
/// Normal traffic.
fn history_asked(vid: &str, limit: u16, offset: u32) -> Effect {
    let Effect::Send {
        stream,
        frame,
        rpc,
        charge,
        ..
    } = asked(vid, limit, offset)
    else {
        panic!("a trades page is a frame");
    };
    Effect::Send {
        stream,
        frame,
        rpc,
        class: TrafficClass::Normal,
        charge,
    }
}

/// The deadline of the `seq`th trades page the history asked on opening `n`.
fn deadline_tag(seq: u64, n: u64) -> TimerTag {
    TimerTag((6 << 32) | (seq << 40) | n)
}

/// That deadline, armed for the resync timeout as the page is asked.
fn page_deadline(seq: u64, n: u64) -> Effect {
    Effect::Timer {
        tag: deadline_tag(seq, n),
        after: RESYNC_TIMEOUT,
    }
}

/// A history row naming the client id written `cid` (JSON string text) ended `status`.
fn history_row(cid: &str, status: &str) -> String {
    format!(r#"{{"client_order_id":"{cid}","terminal_status":"{status}"}}"#)
}

/// A row naming our `n`th order `CANCELLED`, its client id as `add_order` wrote it.
fn cancelled(n: usize) -> String {
    history_row(&wire_cid(n), "CANCELLED")
}

/// `GET /user/historic-orders`'s answer listing `rows`.
fn history_page(rows: &[String]) -> String {
    format!(r#"{{"count":{},"data":[{}]}}"#, rows.len(), rows.join(","))
}

/// The answer to the `nth` HTTP request, listing `rows`.
fn history_answer(nth: usize, rows: &[String]) -> Step {
    Step::Http {
        nth,
        status: 200,
        body: history_page(rows),
    }
}

/// `n` made-up rows of orders no run placed, each `FILLED`.
fn others(n: u32) -> Vec<String> {
    (0..n)
        .map(|k| history_row(&format!("{k:08x}-2222-4222-8222-{k:012x}"), "FILLED"))
        .collect()
}

/// Item 5's end of our `n`th order under `vid`: ours, its venue id, instrument and side,
/// `Canceled(Venue)`, `cum` lots filled of its `qty`, no price and no flags.
fn canceled(n: usize, vid: &str, cum: i64, qty: i64) -> ExecEvent {
    ExecEvent::Order(OrderUpdate {
        cid: Some(CidMatch::Ours(cids()[n])),
        vid: Some(venue_id(vid)),
        inst: AAPL,
        side: Side::Buy,
        state: VenueOrderState::Canceled(CancelReason::Venue),
        cum_filled: Lots::new(cum).unwrap(),
        px: None,
        qty: Some(Lots::new(qty).unwrap()),
        post_only: None,
        reduce_only: None,
    })
}

/// `rows`, the trades of one order, as the pages a read at page size `size` gets: a row a page
/// and an empty last at 1, one page at a size above their count.
fn paged(rows: &[String], size: u16) -> Vec<Step> {
    if size == 1 {
        let one = |r: &String| page(std::slice::from_ref(r));
        rows.iter().map(one).chain([page(&[])]).collect()
    } else {
        vec![page(rows)]
    }
}

/// [`two_held`], then epoch 2's resync reading A's trades, `a_rows`, and B's, none: the index of
/// the step that pushes its `ResyncEnd`, which, keyed, arms the history timer, the script's
/// [`BASE_TIMER`]th; its first read is the [`BASE_HTTP`]th request.
fn history_base(script: &mut Script, size: u16, a_rows: &[String]) -> usize {
    two_held(script);
    script.add(paged(a_rows, size));
    script.add(paged(&[], size))
}

/// The base's timers before its history timer: each of epochs 1 and 2's authentication
/// deadline and resync deadline.
const BASE_TIMER: usize = 4;
/// The base's HTTP requests before its first history read: each epoch's positions read.
const BASE_HTTP: usize = 2;

/// The nine counts of decision 0174 item 7, in its order.
fn history_counts(codec: &QfexExec) -> [u64; 9] {
    let c = codec.counts();
    [
        c.history_reads,
        c.history_failed,
        c.history_full,
        c.history_unasked,
        c.history_other_status,
        c.history_repeated,
        c.history_trades_failed,
        c.history_ended,
        c.history_expired,
    ]
}

/// Decision 0164's fence counts, which no read of decision 0174's moves.
fn fence_counts(codec: &QfexExec) -> [u64; 6] {
    let c = codec.counts();
    [
        c.trades_other_order,
        c.trades_other_symbol,
        c.trades_overfilled,
        c.trades_heard_unlisted,
        c.trades_repeated,
        c.trades_past_bound,
    ]
}

/// The text a frame step carries.
fn frame_of(step: Step) -> String {
    let Step::Frame(text) = step else {
        panic!("not a frame");
    };
    text
}

/// A 200 answer of `body`.
fn ok(body: &str) -> Result<fbc_core::HttpResponse<'_>, HttpFailure> {
    Ok(fbc_core::HttpResponse {
        status: 200,
        headers: &[],
        body: body.as_bytes(),
    })
}

/// Items 3, 4, 8 and 9: at epoch 2's `ResyncEnd` the keyed codec pushes exactly the bracket the
/// codec with neither key pushes and arms one timer, at once, which alone asks two nonces; it
/// watches A and B, which the pages did not list; its firing writes one signed read from A's send
/// time less 600 s, and the timer then asks no nonce. With neither key nothing of it happens.
#[test]
fn with_both_keys_resync_end_watches_the_unlisted_orders_and_reads_history_at_once() {
    for size in [1, 1000] {
        let mut script = Script::default();
        let end = history_base(&mut script, size, &[row(&a(), 1, "0.4")]);
        let keyed_run = || unprobed_codec(&keyed(size));
        let (codec, outs, _) = run_twice_on(&specs(), keyed_run, &script.0);
        let (plain, plain_outs, _) =
            run_twice_on(&specs(), || unprobed_codec(&cfg(size)), &script.0);
        assert_eq!(outs[..end], plain_outs[..end], "size {size}");
        assert!(bracket(&plain_outs[end]), "size {size}");
        assert_eq!(outs[end].events, plain_outs[end].events, "size {size}");
        assert_eq!(outs[end].effects, vec![at_once(2)], "size {size}");
        assert_eq!(codec.nonces_for(CtxCall::Timer(history_timer(2))), 2);
        assert_eq!(codec.watched(), 2);
        // Item 1: with neither key the codec acts as it does today.
        assert_eq!(plain.watched(), 0);
        assert_eq!(history_counts(&plain), [0; 9]);
        assert_eq!(plain.nonces_for(CtxCall::Timer(history_timer(2))), 0);

        let fire = script.add([Step::Timer {
            nth: BASE_TIMER,
            at: 1_000,
        }]);
        let (codec, outs, _) = run_twice_on(&specs(), keyed_run, &script.0);
        let want = historic_request(&keyed(size), 2, 1_000, START_A);
        assert_eq!(outs[fire], Out::effects(vec![want]), "size {size}");
        assert_eq!(history_counts(&codec), [1, 0, 0, 0, 0, 0, 0, 0, 0]);
        assert_eq!(codec.nonces_for(CtxCall::Timer(history_timer(2))), 0);
        assert_eq!(codec.watched(), 2);
    }
}

/// Items 5 and 8, the record's second proof: a whole read listing A `CANCELLED` and B nothing
/// reads A's trades again, Normal traffic, each page with a deadline of its own, and ends A with
/// one update whose filled part is the larger of the watch's and the re-read's, whichever is
/// larger, with no fill; the timer is armed again only once those reads end, and the next read
/// starts from B's send, the one order still watched, under the same tag.
#[test]
fn a_whole_read_listing_an_order_cancelled_reads_its_trades_again_and_ends_it_with_the_larger_fill()
{
    let (t1, t2) = (row(&a(), 1, "0.4"), row(&a(), 2, "0.6"));
    // The re-read lists more than the watch; the resync's read listed more than the re-read.
    let cases = [
        (
            "more re-read",
            vec![t1.clone()],
            vec![t1.clone(), t2.clone()],
        ),
        (
            "more in the resync",
            vec![t1.clone(), t2.clone()],
            vec![t1.clone()],
        ),
    ];
    for size in [1, 1000] {
        for (case, resync_rows, reread) in &cases {
            let mut script = Script::default();
            history_base(&mut script, size, resync_rows);
            script.add([Step::Timer {
                nth: BASE_TIMER,
                at: 1_000,
            }]);
            let answer = script.add([history_answer(BASE_HTTP, &[cancelled(0)])]);
            let mut pages = paged(reread, size);
            let last_page = pages.pop().unwrap();
            let mut full = Vec::new();
            for step in pages {
                full.push(script.add([step]));
            }
            // At a row a page, the deadline of the page before the last, already answered.
            let k = reread.len();
            let stale = (size == 1).then(|| {
                script.add([Step::Timer {
                    nth: 4 + k,
                    at: 1_100,
                }])
            });
            let last = script.add([last_page]);
            let rearm = if size == 1 { 6 + k } else { 6 };
            let next = script.add([Step::Timer {
                nth: rearm,
                at: 2_000,
            }]);
            let keyed_run = || unprobed_codec(&keyed(size));
            let (codec, outs, _) = run_twice_on(&specs(), keyed_run, &script.0);
            let id = format!("size {size}, {case}");
            assert_eq!(
                outs[answer],
                Out::effects(vec![history_asked(&a(), size, 0), page_deadline(1, 2)]),
                "{id}"
            );
            for (j, at) in full.iter().enumerate() {
                let (offset, seq) = (u32::try_from(j + 1).unwrap(), j as u64 + 2);
                let want = vec![history_asked(&a(), 1, offset), page_deadline(seq, 2)];
                assert_eq!(outs[*at], Out::effects(want), "{id}: page {j}");
            }
            if let Some(stale) = stale {
                assert_eq!(outs[stale], Out::quiet(), "{id}");
            }
            assert_eq!(
                outs[last],
                Out {
                    events: vec![(fbc_core::VenueMeta::NONE, canceled(0, &a(), 100, 100))],
                    effects: vec![again(2)],
                    ..Out::quiet()
                },
                "{id}"
            );
            assert_eq!(history_counts(&codec), [2, 0, 0, 0, 0, 0, 0, 1, 0], "{id}");
            assert_eq!(codec.watched(), 1, "{id}");
            let want = historic_request(&keyed(size), 2, 2_000, START_B);
            assert_eq!(outs[next], Out::effects(vec![want]), "{id}");
            assert_eq!(codec.counts().duplicate_rows, 0, "{id}");
        }
    }
}

/// Item 4, live: `T` takes the oldest watched send time in whole seconds, floored, less 600 s.
#[test]
fn the_read_starts_at_the_oldest_watched_send_time_floored_to_whole_seconds_less_600() {
    let cfg = keyed(1000);
    let mut codec = unprobed_codec(&cfg);
    authenticate(&mut codec, 1);
    resync(&mut codec, 2);
    http_on(&mut codec, HttpTag((3 << 32) | 1), ok(FLAT), &specs());
    text(&mut codec, EMPTY_PAGE);
    // A, sent 999 999 999 ns into the second after 1 760 000 003.
    let mut sent_at = ctx(3);
    sent_at.wall = fbc_core::WallNs(sent_at.wall.0 + 999_999_999);
    let mut fx = Effects::new();
    let mut stamps = fbc_core::PathStamps::off();
    let place = codec.encode(
        &gtc_of(0),
        RpcId(3),
        &specs(),
        &sent_at,
        &mut stamps,
        &mut fx,
    );
    assert!(place.is_ok());
    text(&mut codec, &frame_of(acked(0, &a())));
    authenticate(&mut codec, 2);
    resync(&mut codec, 10);
    http_on(&mut codec, HttpTag((3 << 32) | 2), ok(FLAT), &specs());
    assert_eq!(
        text(&mut codec, EMPTY_PAGE).effects,
        vec![asked(&a(), 1000, 0)]
    );
    assert_eq!(
        text(&mut codec, &frame_of(page(&[]))).effects,
        vec![at_once(2)]
    );
    assert_eq!(
        timer(&mut codec, history_timer(2), 1_000),
        Out::effects(vec![historic_request(&cfg, 2, 1_000, START_A)])
    );
}

/// Items 5 and 6: a row names a watched order when its `client_order_id` reads as the order's
/// client id, and lists it only when that row writes it as `add_order` did, byte for byte, and
/// says `CANCELLED`. A row writing it with an escape names it but lists nothing, and is counted
/// only under another status; an upper-cased one names no watched order; and an escaped row
/// beside the plain one makes two rows naming it, which lists nothing and is counted.
#[test]
fn rows_match_by_client_id_byte_for_byte() {
    let wire = wire_cid(0);
    let escaped = format!("\\u{:04x}{}", wire.as_bytes()[0], &wire[1..]);
    let upper = wire.to_uppercase();
    assert_ne!(upper, wire);
    // Each case: its rows, whether they list A, and the count they raise among
    // [`history_counts`].
    let cases = [
        ("the plain row", vec![cancelled(0)], true, None),
        (
            "escaped",
            vec![history_row(&escaped, "CANCELLED")],
            false,
            None,
        ),
        (
            "escaped, FILLED",
            vec![history_row(&escaped, "FILLED")],
            false,
            Some(4),
        ),
        (
            "upper-cased",
            vec![history_row(&upper, "CANCELLED")],
            false,
            None,
        ),
        (
            "the plain row beside an escaped one",
            vec![history_row(&escaped, "CANCELLED"), cancelled(0)],
            false,
            Some(5),
        ),
    ];
    for (case, rows, listed, count) in cases {
        let mut script = Script::default();
        history_base(&mut script, 1000, &[row(&a(), 1, "0.4")]);
        script.add([Step::Timer {
            nth: BASE_TIMER,
            at: 1_000,
        }]);
        let answer = script.add([history_answer(BASE_HTTP, &rows)]);
        let (codec, outs, _) = run_twice_on(&specs(), || unprobed_codec(&keyed(1000)), &script.0);
        let want = if listed {
            vec![history_asked(&a(), 1000, 0), page_deadline(1, 2)]
        } else {
            vec![again(2)]
        };
        assert_eq!(outs[answer], Out::effects(want), "{case}");
        let mut counts = [1, 0, 0, 0, 0, 0, 0, 0, 0];
        if let Some(at) = count {
            counts[at] += 1;
        }
        assert_eq!(history_counts(&codec), counts, "{case}");
    }
}

/// A case of [`each_answer_that_ends_nothing_is_counted_once_and_returns_ok`]: its name, the
/// answers after the read is asked, the index among [`history_counts`] of the count they raise
/// (`None` for none) and the effects the last of them asks for.
type AnswerCase<'n> = (&'n str, Vec<Step>, Option<usize>, Vec<Effect>);

/// Items 6 and 7: each answer that ends nothing is counted once under its own count, returns
/// `Ok(())`, pushes nothing, asks no reconnect, and arms the timer again but when it was refused
/// as unasked; a status outside 2xx ends nothing though its body lists A; a page of 999 rows is
/// whole and lists A; a row naming no watched order is not counted.
#[test]
fn each_answer_that_ends_nothing_is_counted_once_and_returns_ok() {
    let failed = |failure| {
        vec![Step::HttpFailed {
            nth: BASE_HTTP,
            failure,
        }]
    };
    let body = |status: u16, body: &str| {
        vec![Step::Http {
            nth: BASE_HTTP,
            status,
            body: body.to_owned(),
        }]
    };
    let with_others = |n: u32| {
        let mut rows = vec![cancelled(0)];
        rows.extend(others(n - 1));
        vec![history_answer(BASE_HTTP, &rows)]
    };
    let rearmed = vec![again(2)];
    let read_a = vec![history_asked(&a(), 1000, 0), page_deadline(1, 2)];
    let null_cid = r#"{"count":1,"data":[{"client_order_id":null,"terminal_status":"CANCELLED"}]}"#;
    let listing_a = history_page(&[cancelled(0)]);
    let rows: Vec<AnswerCase<'_>> = vec![
        (
            "not sent",
            failed(HttpFailure::NotSent),
            Some(1),
            rearmed.clone(),
        ),
        (
            "timed out",
            failed(HttpFailure::TimedOut),
            Some(1),
            rearmed.clone(),
        ),
        ("lost", failed(HttpFailure::Lost), Some(1), rearmed.clone()),
        // A status outside 2xx ends nothing, whatever its body lists.
        (
            "a 500 listing A",
            body(500, &listing_a),
            Some(1),
            rearmed.clone(),
        ),
        (
            "a 401 listing A",
            body(401, &listing_a),
            Some(1),
            rearmed.clone(),
        ),
        (
            "a null client id",
            body(200, null_cid),
            Some(1),
            rearmed.clone(),
        ),
        (
            "no data",
            body(200, r#"{"count":0}"#),
            Some(1),
            rearmed.clone(),
        ),
        ("1000 rows", with_others(1000), Some(2), rearmed.clone()),
        ("999 rows", with_others(999), None, read_a),
        (
            "an answer with no read in flight",
            vec![
                history_answer(BASE_HTTP, &[]),
                history_answer(BASE_HTTP, &[cancelled(0)]),
            ],
            Some(3),
            vec![],
        ),
        (
            "A FILLED",
            vec![history_answer(
                BASE_HTTP,
                &[history_row(&wire_cid(0), "FILLED")],
            )],
            Some(4),
            rearmed.clone(),
        ),
        (
            "two rows naming A",
            vec![history_answer(BASE_HTTP, &[cancelled(0), cancelled(0)])],
            Some(5),
            rearmed.clone(),
        ),
        (
            "a row naming no watched order",
            vec![history_answer(BASE_HTTP, &[cancelled(4)])],
            None,
            rearmed.clone(),
        ),
    ];
    for (case, answers, count, effects) in rows {
        let mut script = Script::default();
        history_base(&mut script, 1000, &[row(&a(), 1, "0.4")]);
        script.add([Step::Timer {
            nth: BASE_TIMER,
            at: 1_000,
        }]);
        let last = script.add(answers);
        let (codec, outs, _) = run_twice_on(&specs(), || unprobed_codec(&keyed(1000)), &script.0);
        assert_eq!(outs[last], Out::effects(effects), "{case}");
        let mut want = [1, 0, 0, 0, 0, 0, 0, 0, 0];
        if let Some(at) = count {
            want[at] += 1;
        }
        assert_eq!(history_counts(&codec), want, "{case}");
        assert_eq!(fence_counts(&codec), [0; 6], "{case}");
        assert_eq!(codec.watched(), 2, "{case}");
    }

    // With neither key such an answer is refused as today, and so is a positions answer.
    let mut script = Script::default();
    history_base(&mut script, 1000, &[row(&a(), 1, "0.4")]);
    let unexpected = Err(format!(
        "{:?}",
        fbc_core::DecodeError::Malformed("unexpected QFEX private HTTP response")
    ));
    let page = history_page(&[cancelled(0)]);
    let (mut plain, _, _) = run_twice_on(&specs(), || unprobed_codec(&cfg(1000)), &script.0);
    let out = http_on(&mut plain, history_tag(2), ok(&page), &specs());
    assert_eq!(out.result, unexpected);
    let (mut codec, _, _) = run_twice_on(&specs(), || unprobed_codec(&keyed(1000)), &script.0);
    let out = http_on(&mut codec, HttpTag((3 << 32) | 2), ok(FLAT), &specs());
    assert_eq!(out.result, unexpected);
}

/// Item 5, the record's third proof: with A and B listed, a page of A's that 0164 items 6 and 7
/// would refuse ends nothing: counted, A still watched, B's page asked next, the timer armed
/// again once B's read ends, and the next whole read listing A reads A's trades again and ends
/// it. No fence of the resync's is counted.
#[test]
fn a_trades_reread_that_fails_ends_nothing_and_the_next_whole_read_reads_it_again() {
    let lot = |t| row(&a(), t, "0.01");
    let past_bound: Vec<Step> = (0..51)
        .map(|k| page(&[lot(100 + k), lot(101 + k)]))
        .collect();
    let cases: Vec<(&str, u16, Vec<Step>)> = vec![
        (
            "a row of another order",
            1000,
            vec![page(&[row(&c(), 9, "0.1")])],
        ),
        (
            "a row on another symbol",
            1000,
            vec![page(&[row_on(&a(), 9, "0.1", "XMPL-USD")])],
        ),
        (
            "rows past the quantity",
            1000,
            vec![page(&[row(&a(), 1, "0.4"), row(&a(), 2, "0.7")])],
        ),
        (
            "a full page adding no new trade",
            1,
            vec![page(&[row(&a(), 1, "0.4")]), page(&[row(&a(), 1, "0.4")])],
        ),
        ("a page past the order's last", 2, past_bound),
        (
            "a trade heard live on an earlier opening left out",
            1000,
            vec![page(&[row(&a(), 2, "0.6")])],
        ),
        (
            "a row not as documented",
            1000,
            vec![page(&[row(&a(), 1, "0.005")])],
        ),
    ];
    for (case, size, a_pages) in cases {
        let mut script = Script::default();
        history_base(&mut script, size, &[row(&a(), 1, "0.4")]);
        script.add([Step::Timer {
            nth: BASE_TIMER,
            at: 1_000,
        }]);
        script.add([history_answer(BASE_HTTP, &[cancelled(0), cancelled(1)])]);
        let n_a = a_pages.len();
        let failed = script.add(a_pages);
        let b_ended = script.add([page(&[])]);
        let next = script.add([Step::Timer {
            nth: 6 + n_a,
            at: 2_000,
        }]);
        script.add([history_answer(BASE_HTTP + 1, &[cancelled(0)])]);
        let a_ended = script.add(paged(&[row(&a(), 1, "0.4")], size));
        let specs = two_symbols();
        let (codec, outs, _) = run_twice_on(&specs, || unprobed_codec(&keyed(size)), &script.0);
        let seq = n_a as u64 + 1;
        assert_eq!(
            outs[failed],
            Out::effects(vec![history_asked(&b(), size, 0), page_deadline(seq, 2)]),
            "{case}"
        );
        assert_eq!(
            outs[b_ended],
            Out {
                events: vec![(fbc_core::VenueMeta::NONE, canceled(1, &b(), 0, 100))],
                effects: vec![again(2)],
                ..Out::quiet()
            },
            "{case}"
        );
        let want = historic_request(&keyed(size), 2, 2_000, START_A);
        assert_eq!(outs[next], Out::effects(vec![want]), "{case}");
        assert_eq!(
            outs[a_ended],
            Out::events(vec![canceled(0, &a(), 40, 100)]),
            "{case}"
        );
        assert_eq!(
            history_counts(&codec),
            [2, 0, 0, 0, 0, 0, 1, 2, 0],
            "{case}"
        );
        assert_eq!(fence_counts(&codec), [0; 6], "{case}");
        assert_eq!(codec.counts().duplicate_rows, 0, "{case}");
        assert_eq!(codec.watched(), 0, "{case}");
    }

    // Decision 0134 item 5: an err echoing A's page settles nothing; one that does not end the
    // session moves only the errs' counts, and a RateLimited one holds the query bucket alone.
    // A's deadline then ends its read, counted.
    let echo = format!(
        r#"{{"type":"get_user_trades","params":{{"limit":1000,"offset":0,"order_id":"{}"}}}}"#,
        a()
    );
    let limited = Out::effects(vec![Effect::RateLimited {
        stream: TRADE,
        charge: Some(RateCharge::one(OpKind::Query, None)),
        retry_after: Some(Duration::from_secs(3)),
    }]);
    let errs = [
        (nested("InvalidParameter", "\"bad\"", &echo), Out::quiet()),
        (
            nested(
                "RateLimited",
                r#""Rate limit exceeded, retry after 3 seconds""#,
                &echo,
            ),
            limited,
        ),
    ];
    for (err, want) in errs {
        let mut script = Script::default();
        history_base(&mut script, 1000, &[row(&a(), 1, "0.4")]);
        script.add([Step::Timer {
            nth: BASE_TIMER,
            at: 1_000,
        }]);
        script.add([history_answer(BASE_HTTP, &[cancelled(0), cancelled(1)])]);
        let answered = script.add([Step::Frame(err.clone())]);
        let held = script.add([Step::Timer { nth: 5, at: 1_200 }]);
        let (codec, outs, _) = run_twice_on(&specs(), || unprobed_codec(&keyed(1000)), &script.0);
        assert_eq!(outs[answered], want, "{err}");
        assert_eq!(outs[held], Out::quiet(), "{err}");
        assert_eq!(history_counts(&codec), [1, 0, 0, 0, 0, 0, 1, 0, 0], "{err}");
        assert_eq!(codec.watched(), 2, "{err}");
        assert_eq!(codec.nonces_for(CtxCall::Timer(history_timer(2))), 0);
    }
}

/// Item 4, the skeptics' first finding: a trades page that passes its deadline is counted, and
/// stays in flight, since a page names no request: nothing more is read or armed on its opening
/// until it comes. When it comes it is read for no order, and the timer is armed again; the next
/// read lists A and B and ends both. If it never comes, the next opening's `ResyncEnd` arms the
/// read again.
#[test]
fn a_trades_page_past_its_deadline_holds_every_read_of_its_opening_until_it_comes() {
    let mut script = Script::default();
    history_base(&mut script, 1000, &[row(&a(), 1, "0.4")]);
    script.add([Step::Timer {
        nth: BASE_TIMER,
        at: 1_000,
    }]);
    script.add([history_answer(BASE_HTTP, &[cancelled(0), cancelled(1)])]);
    let held = script.add([Step::Timer { nth: 5, at: 1_200 }]);
    let prefix = script.0.clone();
    let late = script.add([page(&[])]);
    let next = script.add([Step::Timer { nth: 6, at: 2_000 }]);
    script.add([history_answer(BASE_HTTP + 1, &[cancelled(0), cancelled(1)])]);
    let a_ended = script.add([page(&[row(&a(), 1, "0.4")])]);
    let b_ended = script.add([page(&[])]);
    let (codec, outs, _) = run_twice_on(&specs(), || unprobed_codec(&keyed(1000)), &script.0);
    assert_eq!(outs[held], Out::quiet());
    assert_eq!(outs[late], Out::effects(vec![again(2)]));
    let want = historic_request(&keyed(1000), 2, 2_000, START_A);
    assert_eq!(outs[next], Out::effects(vec![want]));
    assert_eq!(
        outs[a_ended],
        Out {
            events: vec![(fbc_core::VenueMeta::NONE, canceled(0, &a(), 40, 100))],
            effects: vec![history_asked(&b(), 1000, 0), page_deadline(3, 2)],
            ..Out::quiet()
        }
    );
    assert_eq!(outs[b_ended], Out::events(vec![canceled(1, &b(), 0, 100)]));
    assert_eq!(history_counts(&codec), [2, 0, 0, 0, 0, 0, 1, 2, 0]);
    assert_eq!(codec.counts().pages_unasked, 1);

    // Held: A and B still watched, nothing armed, no nonce asked.
    let (codec, _, _) = run_twice_on(&specs(), || unprobed_codec(&keyed(1000)), &prefix);
    assert_eq!(codec.watched(), 2);
    assert_eq!(codec.nonces_for(CtxCall::Timer(history_timer(2))), 0);
    assert_eq!(history_counts(&codec), [1, 0, 0, 0, 0, 0, 1, 0, 0]);

    // The page never comes: the next opening's ResyncEnd arms the read again.
    let mut script = Script(prefix);
    let end = script.add(resynced(3, 20, 3));
    let (codec, outs, _) = run_twice_on(&specs(), || unprobed_codec(&keyed(1000)), &script.0);
    assert_eq!(outs[end].effects, vec![at_once(3)]);
    assert_eq!(codec.watched(), 2);
    assert_eq!(codec.nonces_for(CtxCall::Timer(history_timer(3))), 2);
}

/// FBC-1ef2: a `get_order_response`, what QFEX's pages give as the answer to a query and no
/// capture shows, is no page of the resync's trades read nor of the history's: one that comes
/// while either page is asked pushes nothing, and each read goes on as it would have.
#[test]
fn an_answer_to_a_query_is_no_page_of_the_resyncs_or_the_historys_reads() {
    let answer = || {
        Step::Frame(answer_frame(&[
            ("client_order_id", Some(&quoted(&wire_cid(0)))),
            ("order_id", Some(&quoted(&a()))),
            ("quantity_remaining", Some("0.6")),
        ]))
    };
    let run = |answered: bool| {
        let mut script = Script::default();
        let mut at = Vec::new();
        let mut hear = |script: &mut Script| {
            if answered {
                at.push(script.add([answer()]));
            }
        };
        two_held(&mut script);
        // A's trades page is asked, then, once the history's read lists A cancelled, again.
        hear(&mut script);
        script.add(paged(&[row(&a(), 1, "0.4")], 1000));
        script.add(paged(&[], 1000));
        script.add([Step::Timer {
            nth: BASE_TIMER,
            at: 1_000,
        }]);
        hear(&mut script);
        script.add([history_answer(BASE_HTTP, &[cancelled(0)])]);
        hear(&mut script);
        script.add([page(&[row(&a(), 1, "0.4")])]);
        let (codec, mut outs, _) =
            run_twice_on(&specs(), || unprobed_codec(&keyed(1000)), &script.0);
        for at in at.iter().rev() {
            assert_eq!(outs.remove(*at), Out::quiet());
        }
        assert_eq!(codec.counts().order_answers, at.len() as u64);
        assert_eq!(codec.counts().pages_unasked, 0);
        assert_eq!(history_counts(&codec), [1, 0, 0, 0, 0, 0, 0, 1, 0]);
        outs
    };
    let outs = run(true);
    assert_eq!(outs, run(false));
    let end = vec![(fbc_core::VenueMeta::NONE, canceled(0, &a(), 40, 100))];
    assert_eq!(outs.last().unwrap().events, end);
}

/// Item 7, the record's first proof: the bound is checked at each firing, per order, against the
/// firing's monotonic time: a firing 1 ns before the wait past the first read still reads, and
/// the one at it reads nothing and drops both orders; orders first read at different firings
/// leave at their own bounds, and the read's `T` is taken from the orders still watched.
#[test]
fn the_bound_is_checked_at_each_firing_per_order() {
    const WAIT: u64 = 2_000_000_000;
    let filled = |nth| history_answer(nth, &[history_row(&wire_cid(0), "FILLED")]);
    let mut script = Script::default();
    history_base(&mut script, 1000, &[row(&a(), 1, "0.4")]);
    script.add([Step::Timer {
        nth: BASE_TIMER,
        at: 1_000,
    }]);
    script.add([filled(BASE_HTTP)]);
    let before = script.add([Step::Timer {
        nth: 5,
        at: 1_000 + WAIT - 1,
    }]);
    script.add([filled(BASE_HTTP + 1)]);
    let at_bound = script.add([Step::Timer {
        nth: 6,
        at: 1_000 + WAIT,
    }]);
    let (codec, outs, _) = run_twice_on(&specs(), || unprobed_codec(&keyed(1000)), &script.0);
    let want = historic_request(&keyed(1000), 2, 1_000 + WAIT - 1, START_A);
    assert_eq!(outs[before], Out::effects(vec![want]));
    assert_eq!(outs[at_bound], Out::quiet());
    assert_eq!(history_counts(&codec), [2, 0, 0, 0, 2, 0, 0, 0, 2]);
    assert_eq!(codec.watched(), 0);

    // Staggered: B ends on epoch 2; C, placed after its ResyncEnd, is watched at epoch 3's
    // beside A, first read on epoch 2's firing. The firing at A's bound drops A alone and reads
    // from C's send, C's first read.
    let mut script = Script::default();
    history_base(&mut script, 1000, &[row(&a(), 1, "0.4")]);
    script.add([Step::Timer {
        nth: BASE_TIMER,
        at: 1_000,
    }]);
    script.add([history_answer(
        BASE_HTTP,
        &[history_row(&wire_cid(0), "FILLED"), cancelled(1)],
    )]);
    let b_ended = script.add([page(&[])]);
    script.add([Step::Encode(gtc_of(2), 30), acked(2, &c())]);
    script.add(resynced(3, 40, 3));
    let end = script.add([page(&[])]);
    let a_bound = script.add([Step::Timer {
        nth: 9,
        at: 1_000 + WAIT,
    }]);
    script.add([history_answer(BASE_HTTP + 2, &[])]);
    let c_before = script.add([Step::Timer {
        nth: 10,
        at: 1_000 + 2 * WAIT - 1,
    }]);
    script.add([history_answer(BASE_HTTP + 3, &[])]);
    let c_bound = script.add([Step::Timer {
        nth: 11,
        at: 1_000 + 2 * WAIT,
    }]);
    let (codec, outs, _) = run_twice_on(&specs(), || unprobed_codec(&keyed(1000)), &script.0);
    assert_eq!(
        outs[b_ended],
        Out {
            events: vec![(fbc_core::VenueMeta::NONE, canceled(1, &b(), 0, 100))],
            effects: vec![again(2)],
            ..Out::quiet()
        }
    );
    assert_eq!(outs[end].effects, vec![at_once(3)]);
    let start_c = "2025-10-09T08%3A43%3A50Z";
    let want = historic_request(&keyed(1000), 3, 1_000 + WAIT, start_c);
    assert_eq!(outs[a_bound], Out::effects(vec![want]));
    let want = historic_request(&keyed(1000), 3, 1_000 + 2 * WAIT - 1, start_c);
    assert_eq!(outs[c_before], Out::effects(vec![want]));
    assert_eq!(outs[c_bound], Out::quiet());
    assert_eq!(history_counts(&codec), [3, 0, 0, 0, 1, 0, 0, 1, 2]);
    assert_eq!(codec.watched(), 0);
}

/// Items 4 and 9: the history timer of the current opening asks two nonces while it is pending,
/// and no other tag, nor that one once it has fired, asks any; with neither key it asks none.
/// A firing that comes when none is pending writes nothing: a second firing while the read is in
/// flight, and the previous opening's; neither can come live, but decoder replay can deliver one.
#[test]
fn the_history_tags_and_nonces() {
    let nonces = |codec: &QfexExec, tag: u64| codec.nonces_for(CtxCall::Timer(TimerTag(tag)));
    let others = [
        (4 << 32) | 1,
        (1 << 32) | 2,
        (2 << 32) | 2,
        (6 << 32) | (1 << 40) | 2,
        12_345,
    ];
    let mut script = Script::default();
    history_base(&mut script, 1000, &[row(&a(), 1, "0.4")]);
    let (codec, _, _) = run_twice_on(&specs(), || unprobed_codec(&keyed(1000)), &script.0);
    assert_eq!(nonces(&codec, (4 << 32) | 2), 2, "armed");
    for tag in others {
        assert_eq!(nonces(&codec, tag), 0, "{tag:#x}");
    }
    let (plain, _, _) = run_twice_on(&specs(), || unprobed_codec(&cfg(1000)), &script.0);
    assert_eq!(nonces(&plain, (4 << 32) | 2), 0, "unkeyed");

    // Asked, then reading A's trades, then holding a page past its deadline, then idle with the
    // watch empty: never a nonce.
    script.add([Step::Timer {
        nth: BASE_TIMER,
        at: 1_000,
    }]);
    let (mut asked_codec, _, _) =
        run_twice_on(&specs(), || unprobed_codec(&keyed(1000)), &script.0);
    assert_eq!(nonces(&asked_codec, (4 << 32) | 2), 0, "asked");
    // A second firing while the read is in flight, and the previous opening's: nothing written.
    assert_eq!(
        timer(&mut asked_codec, history_timer(2), 2_000),
        Out::quiet()
    );
    assert_eq!(
        timer(&mut asked_codec, history_timer(1), 2_000),
        Out::quiet()
    );
    assert_eq!(history_counts(&asked_codec), [1, 0, 0, 0, 0, 0, 0, 0, 0]);
    script.add([history_answer(BASE_HTTP, &[cancelled(0), cancelled(1)])]);
    let (codec, _, _) = run_twice_on(&specs(), || unprobed_codec(&keyed(1000)), &script.0);
    assert_eq!(nonces(&codec, (4 << 32) | 2), 0, "trades");
    script.add([Step::Timer { nth: 5, at: 1_200 }]);
    let (codec, _, _) = run_twice_on(&specs(), || unprobed_codec(&keyed(1000)), &script.0);
    assert_eq!(nonces(&codec, (4 << 32) | 2), 0, "late");
    script.add([page(&[])]);
    let (codec, _, _) = run_twice_on(&specs(), || unprobed_codec(&keyed(1000)), &script.0);
    assert_eq!(nonces(&codec, (4 << 32) | 2), 2, "armed again");
    script.add([Step::Timer { nth: 6, at: 2_000 }]);
    script.add([history_answer(BASE_HTTP + 1, &[cancelled(0), cancelled(1)])]);
    script.add([page(&[row(&a(), 1, "0.4")]), page(&[])]);
    let (codec, _, _) = run_twice_on(&specs(), || unprobed_codec(&keyed(1000)), &script.0);
    assert_eq!(codec.watched(), 0);
    assert_eq!(nonces(&codec, (4 << 32) | 2), 0, "idle");
}

/// Item 3: the watch's filled part is the larger of the lots its fills heard live carried and
/// the lots the resync's trades read listed. A fill of A heard on epoch 2, before its read, that
/// the read does not list, is in the end's `cum_filled` when the re-read lists nothing.
#[test]
fn a_fill_heard_live_that_no_trades_read_lists_is_in_the_ends_filled_part() {
    let mut script = Script::default();
    script.add(resynced(1, 2, 0));
    script.add([Step::Encode(gtc_of(0), 3), acked(0, &a())]);
    script.add(epoch(2));
    script.add([
        Step::Resync(10),
        live(0, &a(), 7, "0.1"),
        Step::Http {
            nth: 1,
            status: 200,
            body: FLAT.to_owned(),
        },
        Step::frame(EMPTY_PAGE),
    ]);
    let end = script.add([page(&[])]);
    // Epoch 2's history timer is the fifth timer; its read the third request.
    script.add([Step::Timer { nth: 4, at: 1_000 }]);
    script.add([history_answer(2, &[cancelled(0)])]);
    let ended = script.add([page(&[])]);
    let (codec, outs, _) = run_twice_on(&specs(), || unprobed_codec(&keyed(1000)), &script.0);
    // The bracket, replaying nothing, and the history timer armed at once.
    let bracketed = Out {
        effects: Vec::new(),
        ..outs[end].clone()
    };
    assert!(bracket(&bracketed), "{:?}", outs[end]);
    assert_eq!(replays(&outs[end]), Vec::new());
    assert_eq!(outs[end].effects, vec![at_once(2)]);
    assert_eq!(outs[ended], Out::events(vec![canceled(0, &a(), 10, 100)]));
    assert_eq!(history_counts(&codec), [1, 0, 0, 0, 0, 0, 0, 1, 0]);
    assert_eq!(codec.watched(), 0);
}

/// Item 5: the listed orders' trades are read in the order sent, whatever order the watch took
/// them on. A, listed open by epoch 2's resync while B was watched, is watched after B at epoch
/// 3's, and a read listing both, B's row first, asks A's trades first.
#[test]
fn the_listed_orders_trades_are_read_in_the_order_sent() {
    let mut script = Script::default();
    script.add(resynced(1, 2, 0));
    script.add([
        Step::Encode(gtc_of(0), 3),
        acked(0, &a()),
        Step::Encode(gtc_of(1), 4),
        acked(1, &b()),
    ]);
    script.add(epoch(2));
    script.add([
        Step::Resync(10),
        Step::Http {
            nth: 1,
            status: 200,
            body: FLAT.to_owned(),
        },
        Step::Frame(format!(
            r#"{{"all_orders_response":{{"orders":[{}],"twaps":[]}}}}"#,
            listed(&a())
        )),
        page(&[]),
    ]);
    let end_two = script.add([page(&[])]);
    // Epoch 3 holds A alone, listed at epoch 2, and reads its trades; B was forgotten.
    script.add(resynced(3, 20, 2));
    let end_three = script.add([page(&[])]);
    // Epoch 2's history timer, never fired, was the fifth timer; epoch 3's is the eighth.
    script.add([Step::Timer { nth: 7, at: 1_000 }]);
    let answer = script.add([history_answer(3, &[cancelled(1), cancelled(0)])]);
    let (codec, outs, _) = run_twice_on(&specs(), || unprobed_codec(&keyed(1000)), &script.0);
    assert_eq!(outs[end_two].effects, vec![at_once(2)]);
    assert_eq!(outs[end_three].effects, vec![at_once(3)]);
    assert_eq!(
        outs[answer],
        Out::effects(vec![history_asked(&a(), 1000, 0), page_deadline(1, 3)])
    );
    assert_eq!(codec.watched(), 2);
}

/// An `orders` row naming the order `vid` open under the client id written `cid`.
fn listed_as(vid: &str, cid: &str) -> String {
    let (id, cid) = (quoted(vid), quoted(cid));
    probe_harness::row(
        probe_harness::ORDER_ROW,
        &[
            ("order_id", Some(id.as_str())),
            ("client_order_id", Some(cid.as_str())),
        ],
    )
}

/// Item 3: a later resync whose pages list A open, by its venue id or by its client id, takes A
/// off the watch, so the reads name B alone; a place never acknowledged is never watched, nor is
/// an order seen to end, filled with every fill heard or owing.
#[test]
fn which_orders_the_watch_takes_and_lets_go() {
    for row_of_a in [listed(&a()), listed_as(&c(), &wire_cid(0))] {
        let mut script = Script::default();
        history_base(&mut script, 1000, &[row(&a(), 1, "0.4")]);
        script.add(epoch(3));
        let end = script.add([
            Step::Resync(20),
            Step::Http {
                nth: BASE_HTTP,
                status: 200,
                body: FLAT.to_owned(),
            },
            Step::Frame(format!(
                r#"{{"all_orders_response":{{"orders":[{row_of_a}],"twaps":[]}}}}"#
            )),
        ]);
        script.add([Step::Timer { nth: 7, at: 1_000 }]);
        let answer = script.add([history_answer(BASE_HTTP + 1, &[cancelled(0), cancelled(1)])]);
        let (codec, outs, _) = run_twice_on(&specs(), || unprobed_codec(&keyed(1000)), &script.0);
        assert_eq!(outs[end].effects, vec![at_once(3)], "{row_of_a}");
        assert_eq!(
            outs[answer],
            Out::effects(vec![history_asked(&b(), 1000, 0), page_deadline(1, 3)]),
            "{row_of_a}"
        );
        assert_eq!(codec.watched(), 1);
    }

    // B never acknowledged: A alone is watched.
    let mut script = Script::default();
    script.add(resynced(1, 2, 0));
    script.add([
        Step::Encode(gtc_of(0), 3),
        acked(0, &a()),
        Step::Encode(gtc_of(1), 4),
    ]);
    script.add(resynced(2, 10, 1));
    let end = script.add([page(&[])]);
    let (codec, outs, _) = run_twice_on(&specs(), || unprobed_codec(&keyed(1000)), &script.0);
    assert_eq!(outs[end].effects, vec![at_once(2)]);
    assert_eq!(codec.watched(), 1);

    // B seen to end: filled with its fill heard, and owing, its fill unheard.
    for heard in [true, false] {
        let mut script = Script::default();
        script.add(resynced(1, 2, 0));
        script.add([
            Step::Encode(gtc_of(0), 3),
            acked(0, &a()),
            Step::Encode(gtc_of(1), 4),
            acked(1, &b()),
        ]);
        if heard {
            script.add([live(1, &b(), 3, "1.0")]);
        }
        script.add([ended(1, &b(), "FILLED", "0")]);
        script.add(resynced(2, 10, 1));
        let mut end = script.add([page(&[])]);
        if !heard {
            end = script.add([page(&[row(&b(), 3, "1.0")])]);
        }
        let (codec, outs, _) = run_twice_on(&specs(), || unprobed_codec(&keyed(1000)), &script.0);
        assert_eq!(outs[end].effects, vec![at_once(2)], "heard {heard}");
        assert_eq!(codec.watched(), 1, "heard {heard}");
        assert_eq!(codec.counts().orders_owing, u64::from(!heard));
    }
}

/// Item 9: the next opening clears the read in flight, so its answer is refused as unasked and
/// reads no trades, and the old timer asks no nonce; the watch carries over with its first
/// reads, so the next `ResyncEnd` arms the read again and the bound counts from epoch 2's firing.
#[test]
fn on_open_clears_the_epochs_reads_and_keeps_the_watch() {
    let mut script = Script::default();
    history_base(&mut script, 1000, &[row(&a(), 1, "0.4")]);
    script.add([Step::Timer {
        nth: BASE_TIMER,
        at: 1_000,
    }]);
    let mut epoch_three = resynced(3, 20, BASE_HTTP + 1);
    epoch_three.insert(1, history_answer(BASE_HTTP, &[cancelled(0)]));
    let old = script.0.len() + 1;
    let end = script.add(epoch_three);
    let bound = script.add([Step::Timer {
        nth: 7,
        at: 1_000 + 2_000_000_000,
    }]);
    let (codec, outs, _) = run_twice_on(&specs(), || unprobed_codec(&keyed(1000)), &script.0);
    assert_eq!(outs[old], Out::quiet());
    assert_eq!(outs[end].effects, vec![at_once(3)]);
    assert_eq!(outs[bound], Out::quiet());
    assert_eq!(history_counts(&codec), [1, 0, 0, 1, 0, 0, 0, 0, 2]);
    assert_eq!(codec.nonces_for(CtxCall::Timer(history_timer(2))), 0);
}

/// Item 6: an answer is judged by its tag as well as by the codec's state. With epoch 3's own
/// read in flight, an answer tagged for epoch 2's opening is refused as unasked and reads no
/// trades, and epoch 3's own answer is still read.
#[test]
fn an_answer_tagged_for_another_opening_is_refused_while_a_read_is_in_flight() {
    let mut script = Script::default();
    history_base(&mut script, 1000, &[row(&a(), 1, "0.4")]);
    let end = script.add(resynced(3, 20, BASE_HTTP));
    // Epoch 2's history timer, never fired, was the fifth timer; epoch 3's is the eighth.
    let fire = script.add([Step::Timer { nth: 7, at: 1_000 }]);
    let (mut codec, outs, _) = run_twice_on(&specs(), || unprobed_codec(&keyed(1000)), &script.0);
    assert_eq!(outs[end].effects, vec![at_once(3)]);
    let want = historic_request(&keyed(1000), 3, 1_000, START_A);
    assert_eq!(outs[fire], Out::effects(vec![want]));
    let listing = history_page(&[cancelled(0)]);
    assert_eq!(
        http_on(&mut codec, history_tag(2), ok(&listing), &specs()),
        Out::quiet()
    );
    assert_eq!(history_counts(&codec), [1, 0, 0, 1, 0, 0, 0, 0, 0]);
    assert_eq!(
        http_on(&mut codec, history_tag(3), ok(&listing), &specs()),
        Out::effects(vec![history_asked(&a(), 1000, 0), page_deadline(1, 3)])
    );
}

/// Item 9, apart from the tag: the next opening clears the trades read in flight. On epoch 3,
/// before its own resync, a trades page no read asked for is read for no order and ends nothing,
/// the arm's echo window is open again (decision 0132 item 3), and the history timer asks no
/// nonce; epoch 3's read then numbers its first trades page as its first.
#[test]
fn a_new_opening_clears_the_trades_read_in_flight() {
    let escaped = nested("InvalidOrder", r#""a \"quoted\" reason""#, "{}");
    let spans = |codec: &QfexExec| {
        codec
            .redact_inbound(Inbound::Frame(RawFrame::Text(&escaped)))
            .body()
            .to_vec()
    };
    let whole: Vec<_> = std::iter::once(0..u32::try_from(escaped.len()).unwrap()).collect();
    let mut script = Script::default();
    history_base(&mut script, 1000, &[row(&a(), 1, "0.4")]);
    script.add([Step::Timer {
        nth: BASE_TIMER,
        at: 1_000,
    }]);
    let asked_a = script.add([history_answer(BASE_HTTP, &[cancelled(0)])]);
    script.add(probe_harness::armed(3, 20));
    let stray = script.add([page(&[])]);
    let (codec, outs, _) = run_twice_on(&specs(), || unprobed_codec(&keyed(1000)), &script.0);
    assert_eq!(
        outs[asked_a],
        Out::effects(vec![history_asked(&a(), 1000, 0), page_deadline(1, 2)])
    );
    assert_eq!(outs[stray], Out::quiet());
    assert_eq!(codec.counts().pages_unasked, 1);
    assert_eq!(history_counts(&codec), [1, 0, 0, 0, 0, 0, 0, 0, 0]);
    assert_eq!(codec.watched(), 2);
    assert_ne!(spans(&codec), whole, "the arm alone in flight");
    assert_eq!(codec.nonces_for(CtxCall::Timer(history_timer(3))), 0);

    // Epoch 3's timers follow A's page deadline, the sixth: its authentication deadline, its
    // resync's, then its history timer, the ninth.
    let end = script.add([
        Step::Resync(30),
        Step::Http {
            nth: BASE_HTTP + 1,
            status: 200,
            body: FLAT.to_owned(),
        },
        Step::frame(EMPTY_PAGE),
    ]);
    script.add([Step::Timer { nth: 8, at: 2_000 }]);
    let answer = script.add([history_answer(BASE_HTTP + 2, &[cancelled(0)])]);
    let (_, outs, _) = run_twice_on(&specs(), || unprobed_codec(&keyed(1000)), &script.0);
    assert_eq!(outs[end].effects, vec![at_once(3)]);
    assert_eq!(
        outs[answer],
        Out::effects(vec![history_asked(&a(), 1000, 0), page_deadline(1, 3)])
    );
}

/// Item 4, live: a firing whose context holds no nonce cannot sign its read, and writes nothing,
/// counts nothing and sets no first read; the next opening's `ResyncEnd` arms the read again.
#[test]
fn a_firing_that_cannot_build_its_read_writes_nothing() {
    let mut script = Script::default();
    history_base(&mut script, 1000, &[row(&a(), 1, "0.4")]);
    let (mut codec, _, _) = run_twice_on(&specs(), || unprobed_codec(&keyed(1000)), &script.0);
    let bare = EncodeCtx {
        nonces: NonceBlock::new(Vec::new()),
        ..ctx(1_000)
    };
    let mut fx = Effects::new();
    codec.on_timer(history_timer(2), &bare, &mut fx);
    assert_eq!(fx.take(), Vec::new());
    assert_eq!(history_counts(&codec), [0; 9]);
    assert_eq!(codec.nonces_for(CtxCall::Timer(history_timer(2))), 0);
    authenticate(&mut codec, 3);
    resync(&mut codec, 20);
    http_on(&mut codec, HttpTag((3 << 32) | 3), ok(FLAT), &specs());
    assert_eq!(text(&mut codec, EMPTY_PAGE).effects, vec![at_once(3)]);
    // No first read was set at the failed firing, so 2 s past it the read is still made.
    let at = 1_000 + 2_000_000_000;
    assert_eq!(
        timer(&mut codec, history_timer(3), at),
        Out::effects(vec![historic_request(&keyed(1000), 3, at, START_A)])
    );
}

/// Item 9: where decoder replay lost the timer call, its codec has no read in flight and refuses
/// the journaled answer as unasked, ending nothing.
#[test]
fn replay_with_the_timer_call_lost_refuses_the_journaled_answer() {
    let mut script = Script::default();
    history_base(&mut script, 1000, &[row(&a(), 1, "0.4")]);
    let (mut codec, _, _) = run_twice_on(&specs(), || unprobed_codec(&keyed(1000)), &script.0);
    let page = history_page(&[cancelled(0)]);
    assert_eq!(
        http_on(&mut codec, history_tag(2), ok(&page), &specs()),
        Out::quiet()
    );
    assert_eq!(history_counts(&codec), [0, 0, 0, 1, 0, 0, 0, 0, 0]);
    assert_eq!(codec.watched(), 2);
}

/// Decision 0132 item 3: while a trades page of the history's is asked, and while one is held
/// past its deadline, the arm is not the only request in flight, so its echo window is closed:
/// an escaped err is kept whole, and the arm's own ack still answers it. With only the history's
/// HTTP read in flight the window stays open, as with the positions read.
#[test]
fn a_history_trades_page_closes_the_arms_echo_window() {
    let escaped = nested("InvalidOrder", r#""a \"quoted\" reason""#, "{}");
    let spans = |codec: &QfexExec, frame: &str| {
        codec
            .redact_inbound(Inbound::Frame(RawFrame::Text(frame)))
            .body()
            .to_vec()
    };
    let whole: Vec<_> = std::iter::once(0..u32::try_from(escaped.len()).unwrap()).collect();
    let mut script = Script::default();
    script.add(resynced(1, 2, 0));
    script.add([
        Step::Encode(gtc_of(0), 3),
        acked(0, &a()),
        Step::Encode(gtc_of(1), 4),
        acked(1, &b()),
    ]);
    script.add(probe_harness::armed(2, 9));
    script.add([
        Step::Resync(10),
        Step::Http {
            nth: 1,
            status: 200,
            body: FLAT.to_owned(),
        },
        Step::frame(EMPTY_PAGE),
        page(&[]),
        page(&[]),
        Step::Timer {
            nth: BASE_TIMER,
            at: 1_000,
        },
    ]);
    let (codec, _, _) = run_twice_on(&specs(), || unprobed_codec(&keyed(1000)), &script.0);
    assert_ne!(
        spans(&codec, &escaped),
        whole,
        "the history read alone in flight"
    );
    script.add([history_answer(BASE_HTTP, &[cancelled(0)])]);
    let (mut codec, _, _) = run_twice_on(&specs(), || unprobed_codec(&keyed(1000)), &script.0);
    assert_eq!(spans(&codec, &escaped), whole, "a trades page asked");
    assert!(spans(&codec, &ack(ARM)).is_empty());
    assert_eq!(
        timer(&mut codec, deadline_tag(1, 2), 1_200),
        Out::quiet(),
        "held past its deadline"
    );
    assert_eq!(spans(&codec, &escaped), whole, "a trades page held");
    assert_eq!(text(&mut codec, &ack(ARM)), Out::events(vec![accepted(9)]));
}

// ----- Against a QFEX model on the conformance stub -----

/// What a QFEX-shaped model of one account answers `get_user_trades` with (the module
/// documentation): its trades as QFEX production listed them, with no `timestamp` and no
/// `client_order_id`; an ask naming an order its trades, sliced by `offset` and `limit` as
/// QFEX's get_user_trades page documents `order_id`, `limit` and `offset` (an assumption: no
/// capture has asked by `order_id`, decision 0164 item 11); an ask naming none the account's
/// earlier trades, whatever its `start_ts` says, as FBC-qc6y saw production answer, here without
/// end, pages of trades of orders no run placed made from the ask's own offset and limit (as
/// FBC-8o7a's `endless` makes them).
#[derive(Default)]
struct Model {
    /// Each order the model accepted, by its venue id, in the order placed.
    orders: Vec<String>,
    /// Each trade of an order of ours: its order's venue id and its row.
    trades: Vec<(String, String)>,
    /// A model ignoring `order_id` answers an ask naming one as it answers one naming none.
    ignores_order_id: bool,
    /// A model ignoring `offset` answers every page of an order from its first trade.
    ignores_offset: bool,
    /// Each `add_order`'s `client_order_id`, as written.
    cids: Vec<String>,
    /// Each `GET /user/historic-orders` read's query, in the order read ([`routes`]).
    history_queries: Vec<String>,
    /// How many history reads list no order before each one lists every order placed.
    history_lag: usize,
}

impl Model {
    /// The `get_user_trades` page `p`, the ask's parameters, asks for.
    fn trades_page(&self, p: &Value) -> String {
        let number = |key: &str| usize::try_from(p[key].as_u64().unwrap()).unwrap();
        let (limit, offset) = (number("limit"), number("offset"));
        let rows: Vec<String> = match p["order_id"].as_str() {
            Some(vid) if !self.ignores_order_id => {
                let from = if self.ignores_offset { 0 } else { offset };
                let rows = self.trades.iter().filter(|(of, _)| of == vid);
                rows.skip(from)
                    .take(limit)
                    .map(|(_, r)| r.clone())
                    .collect()
            }
            _ => (offset..offset + limit).map(earlier).collect(),
        };
        format!(r#"{{"user_trades_response":[{}]}}"#, rows.join(","))
    }
}

/// The `k`th of the account's earlier trades, of an order no run placed.
fn earlier(k: usize) -> String {
    let k = u32::try_from(k).unwrap();
    traded(&oid(0x4000_0000 + k), 0x4000_0000 + k, "0.01")
}

/// Trade `t` of the order `vid` on `XMPL-USD`, `qty` of it, as QFEX production lists a trade.
fn traded(vid: &str, t: u32, qty: &str) -> String {
    row_on(vid, t, qty, setup::SYMBOL)
}

/// QFEX's answer to a frame of the session, from the model: the authentication, a
/// subscription's confirmation, the arm's ack echoing it, an empty `get_user_orders` page (the
/// account-wide arm cancels every order at a connection's end), a trades page, and an
/// `add_order`'s `ACK`, then the position of its symbol, which gives the place its final phase
/// (decision 0162).
fn venue(model: Arc<Mutex<Model>>) -> impl Fn(usize) -> Responder + Send + Sync + 'static {
    move |_| {
        let model = model.clone();
        Responder::new(move |frame| {
            let Frame::Text(text) = frame else {
                return Err("a binary frame".to_owned());
            };
            let req: Value = serde_json::from_str(text).map_err(|e| e.to_string())?;
            let p = &req["params"];
            let mut model = model.lock().unwrap();
            let answer = match req["type"].as_str().unwrap_or("") {
                "auth" => r#"{"authenticated":true}"#.to_owned(),
                "subscribe" => format!(r#"{{"subscribed":{}}}"#, p["channels"][0]),
                "cancel_on_disconnect" => format!(r#"{{"ack":{{"incoming_message":{text}}}}}"#),
                "get_user_orders" => EMPTY_PAGE.to_owned(),
                "get_user_trades" => model.trades_page(p),
                "add_order" => {
                    let n = u32::try_from(model.orders.len()).unwrap();
                    let vid = oid(0x100 + n);
                    model.orders.push(vid.clone());
                    let cid = p["client_order_id"].as_str().unwrap().to_owned();
                    model.cids.push(cid);
                    let position = format!(
                        r#"{{"position_response":{{"symbol":{},"position":0,"average_price":0}}}}"#,
                        p["symbol"]
                    );
                    let ack = format!(
                        r#"{{"order_response":{{"order_id":"{vid}","symbol":{},"status":"ACK","quantity":{},"price":{},"side":{},"type":{},"time_in_force":{},"client_order_id":{},"quantity_remaining":{},"trade_id":null,"reduce_only":false}}}}"#,
                        p["symbol"],
                        p["quantity"],
                        p["price"],
                        p["side"],
                        p["order_type"],
                        p["order_time_in_force"],
                        p["client_order_id"],
                        p["quantity"],
                    );
                    return Ok(vec![Frame::text(ack), Frame::text(position)]);
                }
                other => return Err(format!("not a frame the model answers: {other}")),
            };
            Ok(vec![Frame::text(answer)])
        })
    }
}

/// The stub's positions route: the account flat.
fn positions_route() -> HttpRouter {
    HttpRouter::new().route_fn(Method::GET, PathPattern::exact("/user/positions"), |_| {
        HttpReply {
            status: 200,
            body: FLAT.as_bytes().to_vec(),
        }
    })
}

/// The stub's routes: [`positions_route`]'s, and `GET /user/historic-orders` answered from the
/// model, each read's query recorded: its first `history_lag` reads list no order, and each one
/// after them lists every order the model accepted `CANCELLED`, by its client id as `add_order`
/// wrote it.
fn routes(model: Arc<Mutex<Model>>) -> HttpRouter {
    let history = PathPattern::exact("/user/historic-orders");
    positions_route().route_fn(Method::GET, history, move |req| {
        let mut model = model.lock().unwrap();
        model
            .history_queries
            .push(req.query.clone().unwrap_or_default());
        let rows: Vec<String> = if model.history_queries.len() <= model.history_lag {
            Vec::new()
        } else {
            (model.cids.iter())
                .map(|cid| history_row(cid, "CANCELLED"))
                .collect()
        };
        HttpReply {
            status: 200,
            body: history_page(&rows).into_bytes(),
        }
    })
}

/// What a session's handler was handed: every event, the fills a consumer's ledger judged, and
/// the epochs that ended.
#[derive(Default)]
struct Heard {
    events: Vec<ExecEvent>,
    /// Each fill and what the consumer's ledger made of it.
    judged: Vec<(FillEvent, &'static str)>,
    ended: usize,
    /// At each `Canceled(Venue)` update, how many history reads the model had answered.
    queries_at_end: Vec<usize>,
}

/// What the handler does as the reconnect's resync pushes its `ResyncEnd`, the session's second.
#[derive(Copy, Clone, Debug)]
enum Act {
    /// Asks a drain, bounded at 1 s, keeping the control.
    Drain,
    /// Drops the control: the session stops.
    Stop,
}

/// The session's handler: each fill judged by a consumer's ledger of the test's own (the glue
/// reads no fill), every other event routed into the registry by the glue.
struct Handler {
    heard: Rc<RefCell<Heard>>,
    glue: GlueHandler,
    ledger: fbc_oms::FillLedger,
    applied: fbc_oms::Registry,
    model: Arc<Mutex<Model>>,
    /// The session's control, which the script drops when it ends, and `act` at the second
    /// `ResyncEnd`.
    control: Rc<RefCell<Option<ExecControl>>>,
    act: Option<Act>,
    /// The control a drain keeps, so that the script's end does not stop it.
    kept: Option<ExecControl>,
}

impl Handler {
    /// What the handler does inline with `event`, once it is recorded.
    fn act_on(&mut self, event: &ExecEvent) {
        let ended = VenueOrderState::Canceled(CancelReason::Venue);
        if matches!(event, ExecEvent::Order(u) if u.state == ended) {
            let read = self.model.lock().unwrap().history_queries.len();
            self.heard.borrow_mut().queries_at_end.push(read);
        }
        if *event != ExecEvent::ResyncEnd || resync_ends(&self.heard) != 2 {
            return;
        }
        let control = self.control.borrow_mut().take();
        match self.act {
            Some(Act::Drain) => {
                let control = control.unwrap();
                control.drain_then_stop(DrainBound::new(Duration::from_secs(1)).unwrap());
                self.kept = Some(control);
            }
            Some(Act::Stop) => drop(control),
            None => *self.control.borrow_mut() = control,
        }
    }
}

impl ExecHandler for Handler {
    fn on_exec(&mut self, env: Envelope<ExecEvent>) {
        self.heard.borrow_mut().events.push(env.body.clone());
        self.act_on(&env.body);
        let mut heard = self.heard.borrow_mut();
        if let ExecEvent::Fill(fill) = &env.body {
            let at = u64::try_from(heard.events.len()).unwrap();
            let verdict = admit(&mut self.ledger, &mut self.applied, fill, at);
            heard.judged.push((fill.clone(), verdict));
            return;
        }
        drop(heard);
        self.glue.on_exec(env);
    }

    fn on_epoch_end(&mut self, _key: ConnKey) {
        self.heard.borrow_mut().ended += 1;
    }

    fn on_submitted(&mut self, handle: SubmitHandle) {
        self.glue.submitted(handle);
    }
}

/// Lets the session run until `done`, failing after 30 s with what it heard.
async fn until(what: &str, heard: &Rc<RefCell<Heard>>, done: impl Fn() -> bool) {
    let end = tokio::time::Instant::now() + Duration::from_secs(30);
    while !done() {
        if tokio::time::Instant::now() >= end {
            panic!(
                "{what}: not within 30 s\nheard: {:#?}",
                heard.borrow().events
            );
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// How many `ResyncEnd`s the handler heard.
fn resync_ends(heard: &Rc<RefCell<Heard>>) -> usize {
    let heard = heard.borrow();
    heard
        .events
        .iter()
        .filter(|e| **e == ExecEvent::ResyncEnd)
        .count()
}

/// The frames the stub received on each connection, as JSON.
fn received(server: &StubServer) -> Vec<Vec<Value>> {
    let frames = |conn: &fbc_conformance::ConnRecord| -> Vec<Value> {
        (conn.received.iter())
            .map(|f| match f {
                Frame::Text(t) => serde_json::from_str(t).unwrap(),
                Frame::Binary(_) => panic!("a binary frame"),
            })
            .collect()
    };
    server.connections().iter().map(frames).collect()
}

/// The frames of `kind` in `frames`.
fn of_kind<'f>(frames: &'f [Value], kind: &str) -> Vec<&'f Value> {
    frames.iter().filter(|f| f["type"] == kind).collect()
}

/// How a session against the model ends: once its reconnect's resync pushed its `ResyncEnd`;
/// once `n` epochs ended; once, after that `ResyncEnd`, two orders were heard `Canceled(Venue)`;
/// or as that `ResyncEnd` is pushed, where the handler's [`Act`] ends it.
#[derive(Copy, Clone, Debug)]
enum Until {
    Resynced,
    Ended(usize),
    HistoryEnded,
    Acted,
}

/// What a session against the model left.
struct Ran {
    heard: Rc<RefCell<Heard>>,
    counters: fbc_runtime::ExecCounters,
    /// The venue ids the model gave our two places.
    vids: Vec<String>,
    /// Whether a place submitted once the connection dropped was written: it never may be.
    late: Option<RpcId>,
    /// Each command the script submitted, by the request id it was given.
    sent: Vec<(RpcId, VenueCommand)>,
    /// The client ids of our two places.
    cids: Vec<fbc_core::ClientOrderId>,
    glue: Rc<RefCell<Glue>>,
}

/// What a session against the model may add: a journal's directory, and what its handler does
/// at the reconnect's `ResyncEnd`.
#[derive(Default)]
struct Opts<'d> {
    journal: Option<&'d std::path::Path>,
    act: Option<Act>,
}

/// Runs one session of `venue` under `cfg` against `server` and `model`: once its first resync
/// ended, two places authorized by fbc-oms, A and B, three lots each, settled; a fill of A, one
/// lot, heard live; then, while the connection is down, a second fill of A and two lots of B
/// filled (the model's history, which the pusher's close starts); the session reconnects, arms
/// and resyncs, its handler judging every fill through a consumer's ledger. Stopped where
/// `until` says; a place submitted after the drop, when `until` waits for epochs to end.
async fn session(
    venue: &'static dyn VenueFactory,
    cfg: &VenueConfig,
    server: &StubServer,
    model: &Arc<Mutex<Model>>,
    pusher: &Pusher,
    deadline: Duration,
    stop: Until,
) -> Ran {
    let opts = Opts::default();
    session_on(venue, cfg, server, model, pusher, deadline, stop, opts).await
}

/// [`session`], journaled where `opts` says and its handler acting as `opts` says.
#[allow(clippy::too_many_arguments)]
async fn session_on(
    venue: &'static dyn VenueFactory,
    cfg: &VenueConfig,
    server: &StubServer,
    model: &Arc<Mutex<Model>>,
    pusher: &Pusher,
    deadline: Duration,
    stop: Until,
    opts: Opts<'_>,
) -> Ran {
    let dir = Dir(std::env::temp_dir().join(format!(
        "fbc-qfex-evge-{}-{}",
        std::process::id(),
        server.ws_url("").rsplit(':').next().unwrap()
    )));
    let _ = std::fs::remove_dir_all(&dir.0);
    std::fs::create_dir_all(&dir.0).unwrap();
    let mut config = session_config(venue, cfg);
    let ms = Duration::from_millis(10);
    let day = Duration::from_secs(86_400);
    config.pacing =
        fbc_runtime::ReconnectPacing::new(ms, ms, 4, day, Duration::from_secs(10)).unwrap();
    config.resync_deadline = fbc_runtime::ResyncDeadline::new(deadline).unwrap();
    let acct = config.acct;
    let order = venue.caps(cfg).unwrap().exec.unwrap().order;
    let glue = Rc::new(RefCell::new(Glue::new(
        registry(&order, acct, &dir.0),
        order.clone(),
        unprobed_venue::ladder(),
    )));
    let ns = NamespaceLease::acquire(&dir.0, acct, NS).unwrap();
    let mut mint = CidMint::new(
        ns,
        fbc_venue_qfex::exec::CLIENT_ID_FORMAT,
        0,
        0,
        fbc_core::WallNs(1_760_000_000_000_000_000),
    );
    let heard = Rc::new(RefCell::new(Heard::default()));
    let control = Rc::new(RefCell::new(None));
    let handler = Handler {
        heard: Rc::clone(&heard),
        glue: GlueHandler(Rc::clone(&glue)),
        ledger: ledger(),
        applied: fbc_oms::Registry::new(),
        model: Arc::clone(model),
        control: Rc::clone(&control),
        act: opts.act,
        kept: None,
    };
    let (mut session, made) = ExecSession::new(config, handler).unwrap();
    *control.borrow_mut() = Some(made);
    let writer = opts.journal.map(|dir| {
        let sink = SinkConfig {
            budget_bytes: 16 << 20,
            soft_limit_pct: 90,
        };
        let (queue, drain) = journal_queue(sink, redaction_key()).unwrap();
        let writer = JournalWriter::create(dir, SHARD, redaction_key()).unwrap();
        session.set_journal(Journal::new(Rc::new(RefCell::new(queue))));
        drain.spawn(writer).unwrap()
    });
    let orders = session.orders();
    let mut vids = Vec::new();
    let mut late = None;
    let mut sent = Vec::new();
    let mut cids = Vec::new();
    let script = async {
        until("the first resync", &heard, || orders.may_place()).await;
        for _ in 0..2 {
            let cid = mint.mint().unwrap();
            let new = NewOrder {
                cid,
                inst: setup::XMPL,
                qty: Lots::new(3).unwrap(),
                ..gtc()
            };
            let auth = {
                let mut g = glue.borrow_mut();
                let cmd = g.reg.place(new).unwrap();
                g.reg.authorize(acct, cmd).unwrap()
            };
            let cmd = auth.command().clone();
            sent.push((glue.borrow_mut().submit(&orders, auth), cmd));
            cids.push(cid);
        }
        until("both places acknowledged", &heard, || {
            model.lock().unwrap().orders.len() == 2
                && (heard.borrow().events.iter())
                    .filter(|e| matches!(e, ExecEvent::Order(_)))
                    .count()
                    == 2
        })
        .await;
        vids = model.lock().unwrap().orders.clone();
        let (a, b) = (vids[0].clone(), vids[1].clone());
        // A fill of A heard live, listed in the account's trades.
        model
            .lock()
            .unwrap()
            .trades
            .push((a.clone(), traded(&a, 1, "0.01")));
        let wire = encode_cid(&fbc_venue_qfex::exec::CLIENT_ID_FORMAT, cids[0]).unwrap();
        let fill = fill_frame(&[
            ("symbol", Some(&quoted(setup::SYMBOL))),
            ("order_id", Some(&quoted(&a))),
            ("client_order_id", Some(&quoted(wire.as_str()))),
            ("trade_id", Some(&quoted(&tid(1)))),
            ("quantity", Some("0.01")),
            ("price", Some("200.5")),
        ]);
        pusher.push(0, Frame::text(fill)).await.unwrap();
        until("the fill heard live", &heard, || {
            !heard.borrow().judged.is_empty()
        })
        .await;
        // While the connection is down, A fills again and B fills two lots.
        {
            let mut model = model.lock().unwrap();
            model.trades.push((a.clone(), traded(&a, 2, "0.01")));
            model.trades.push((b.clone(), traded(&b, 3, "0.02")));
        }
        pusher.close(0).await.unwrap();
        match stop {
            Until::Resynced => {
                until("the reconnect's ResyncEnd", &heard, || {
                    resync_ends(&heard) == 2 && orders.may_place()
                })
                .await;
            }
            Until::HistoryEnded => {
                until("the reconnect's ResyncEnd", &heard, || {
                    resync_ends(&heard) == 2 && orders.may_place()
                })
                .await;
                until("both orders ended", &heard, || {
                    heard.borrow().queries_at_end.len() == 2
                })
                .await;
            }
            Until::Acted => {
                until("the reconnect's ResyncEnd", &heard, || {
                    resync_ends(&heard) == 2
                })
                .await;
            }
            Until::Ended(n) => {
                until("the epochs' ends", &heard, || heard.borrow().ended >= 1).await;
                // A place submitted once the connection dropped: the session's gate holds it.
                let new = NewOrder {
                    cid: mint.mint().unwrap(),
                    inst: setup::XMPL,
                    qty: Lots::new(3).unwrap(),
                    ..gtc()
                };
                let auth = {
                    let mut g = glue.borrow_mut();
                    let cmd = g.reg.place(new).unwrap();
                    g.reg.authorize(acct, cmd).unwrap()
                };
                late = Some(glue.borrow_mut().submit(&orders, auth));
                until("the epochs' ends", &heard, || {
                    assert!(!orders.may_place(), "a place may go out after the drop");
                    heard.borrow().ended >= n
                })
                .await;
            }
        }
        drop(control.borrow_mut().take());
    };
    let (ran, ()) = tokio::join!(session.run(), script);
    ran.unwrap();
    let counters = session.counters();
    drop(session);
    if let Some(writer) = writer {
        writer.close().unwrap();
    }
    Ran {
        heard,
        counters,
        vids,
        late,
        sent,
        cids,
        glue,
    }
}

/// The done line's session: an `ExecSession` runs the codec with no probe mode through the
/// test's factory against the model, honouring `order_id` and the offset, at the setup's page
/// size of 1000 and again at 1. After the reconnect its resync asks A's trades, then B's, by
/// venue id with no start time, every page of each from offset 0 by the page size until a short
/// one, and pushes its `ResyncEnd` within its deadline; the consumer's ledger reads the fill
/// heard live as a duplicate and each missed fill as untimed; no fill names an order the session
/// did not place; and the session may place again.
#[tokio::test]
async fn a_session_reads_its_held_orders_trades_by_venue_id_and_resyncs_within_its_deadline() {
    // Each page size, and the offsets of A's pages and of B's: A lists two trades of one lot,
    // B one of two lots, so at one row a page A's third page and B's second are its short last.
    for (size, a_pages, b_pages) in [(1000, vec![0], vec![0]), (1, vec![0, 1, 2], vec![0, 1])] {
        let model = Arc::new(Mutex::new(Model::default()));
        let (script, pusher) = WsScript::serving(venue(model.clone()));
        let server = StubServer::start(script, positions_route()).await.unwrap();
        let ws = server.ws_url("");
        let cfg = with(
            setup_cfg(&ws, &server.http_url(""), &ws),
            KEY_PAGE_SIZE,
            &size.to_string(),
        );
        let deadline = Duration::from_secs(10);
        let ran = session(
            &UnprobedVenue,
            &cfg,
            &server,
            &model,
            &pusher,
            deadline,
            Until::Resynced,
        )
        .await;
        assert!(
            server.failures().is_empty(),
            "size {size}: {:?}",
            server.failures()
        );
        let (a, b) = (&ran.vids[0], &ran.vids[1]);
        assert_eq!(ran.counters.resync_timeouts, 0, "size {size}");
        assert_eq!(resync_ends(&ran.heard), 2, "size {size}");

        // The reconnect asked A's trades, then B's, by venue id, from offset 0 by the page size,
        // with no start time.
        let frames = received(&server);
        assert_eq!(frames.len(), 2, "size {size}: one reconnect");
        let asked: Vec<String> = of_kind(&frames[1], "get_user_trades")
            .iter()
            .map(|f| f.to_string())
            .collect();
        let by_order = |vid: &str, offset: u32| {
            format!(
                r#"{{"params":{{"limit":{size},"offset":{offset},"order_id":"{vid}"}},"type":"get_user_trades"}}"#
            )
        };
        let want: Vec<String> = (a_pages.iter().map(|o| by_order(a, *o)))
            .chain(b_pages.iter().map(|o| by_order(b, *o)))
            .collect();
        assert_eq!(asked, want, "size {size}");
        assert!(of_kind(&frames[0], "get_user_trades").is_empty());

        // The ledger: the fill heard live applied, its replay a duplicate, each missed one
        // untimed; every replay of A or B.
        let heard = ran.heard.borrow();
        let judged: Vec<(String, bool, &str)> = (heard.judged.iter())
            .map(|(fill, verdict)| {
                let FillIdent::Venue { fill: id, vid, .. } = &fill.ident else {
                    panic!("{fill:?}");
                };
                let vid = vid.as_ref().unwrap().as_str();
                assert!(vid == a || vid == b, "{fill:?}");
                (id.as_str().to_owned(), fill.replay, *verdict)
            })
            .collect();
        assert_eq!(
            judged,
            vec![
                (tid(1), false, "applied"),
                (tid(1), true, "duplicate"),
                (tid(2), true, "untimed"),
                (tid(3), true, "untimed"),
            ],
            "size {size}"
        );
    }
}

/// The variants: a model that ignores `order_id` answers A's first page with the account's
/// earlier trades of other orders, and one that ignores the offset, at a page size of 1, repeats
/// A's first trade on its second page. Each reconnect's resync ends its epoch at its fence, so no
/// `ResyncEnd` comes after the drop, the session never may place, and the place submitted after
/// the drop is never written: the model sees no `add_order` after the first connection.
#[tokio::test]
async fn a_session_whose_venue_ignores_the_filter_or_the_offset_places_nothing_after_the_drop() {
    for (ignores_order_id, size, pages) in [(true, "1000", 1), (false, "1", 2)] {
        let model = Arc::new(Mutex::new(Model {
            ignores_order_id,
            ignores_offset: !ignores_order_id,
            ..Model::default()
        }));
        let (script, pusher) = WsScript::serving(venue(model.clone()));
        let server = StubServer::start(script, positions_route()).await.unwrap();
        let ws = server.ws_url("");
        let cfg = with(
            setup_cfg(&ws, &server.http_url(""), &ws),
            KEY_PAGE_SIZE,
            size,
        );
        let deadline = Duration::from_secs(10);
        let ran = session(
            &UnprobedVenue,
            &cfg,
            &server,
            &model,
            &pusher,
            deadline,
            Until::Ended(3),
        )
        .await;
        let case = if ignores_order_id {
            "order_id"
        } else {
            "offset"
        };
        assert!(
            server.failures().is_empty(),
            "{case}: {:?}",
            server.failures()
        );
        assert_eq!(resync_ends(&ran.heard), 1, "{case}");
        assert_eq!(ran.counters.resync_timeouts, 0, "{case}");
        let frames = received(&server);
        assert!(frames.len() >= 3, "{case}: {} connections", frames.len());
        for (n, conn) in frames.iter().enumerate().skip(1) {
            assert!(of_kind(conn, "add_order").is_empty(), "{case}: {n}");
            // Each reconnect that ended asked A's trades alone, its pages to the fence; one
            // still open when the control dropped may not have asked yet.
            let asked = of_kind(conn, "get_user_trades");
            if n <= 2 || !asked.is_empty() {
                assert_eq!(asked.len(), pages, "{case}: {n}");
                let a = ran.vids[0].as_str();
                assert!(asked.iter().all(|f| f["params"]["order_id"] == a), "{case}");
            }
        }
        assert_eq!(of_kind(&frames[0], "add_order").len(), 2, "{case}");
        let late = ran.late.unwrap();
        let heard = ran.heard.borrow();
        assert!(
            !heard.events.iter().any(|e| matches!(
                e,
                ExecEvent::Outcome { rpc, .. } if *rpc == late
            )),
            "{case}"
        );
    }
}

/// The hazard decision 0164 answers: the same model under `preprod_probe`, through QFEX's own
/// factory on loopback origins, reads the trades from its start time with no filter, and the
/// account's earlier trades never end, so its reconnect's resync passes the session's deadline,
/// set below `qfex.exec.resync_timeout`, with no `ResyncEnd`.
#[tokio::test]
async fn under_preprod_probe_the_same_model_passes_the_resyncs_deadline() {
    static QFEX: Qfex = Qfex;
    let model = Arc::new(Mutex::new(Model::default()));
    let (script, pusher) = WsScript::serving(venue(model.clone()));
    let server = StubServer::start(script, positions_route()).await.unwrap();
    let mut cfg = with(setup::cfg(), KEY_PAGE_SIZE, "100");
    setup::point(&mut cfg, &server);
    assert_eq!(cfg.get(KEY_RESYNC_TIMEOUT), Some("30s"));
    let deadline = Duration::from_millis(500);
    let ran = session(
        &QFEX,
        &cfg,
        &server,
        &model,
        &pusher,
        deadline,
        Until::Ended(2),
    )
    .await;
    assert!(ran.counters.resync_timeouts >= 1);
    assert_eq!(resync_ends(&ran.heard), 1);
    // It paged the account's history from its start time, many pages and never A's alone.
    let frames = received(&server);
    let asked = of_kind(&frames[1], "get_user_trades");
    assert!(asked.len() > 1, "{} pages", asked.len());
    assert!(asked.iter().all(|f| f["params"]["start_ts"].is_u64()));
    assert!(asked.iter().all(|f| f["params"].get("order_id").is_none()));
}

// ----- Decision 0174 against the model: the done line -----

/// A journal's shard.
const SHARD: u16 = 0;

/// A key for the journal's keyed hashes.
fn redaction_key() -> Arc<RedactionKey> {
    Arc::new(RedactionKey::new(&[17; 32]).unwrap())
}

/// A replay's handler: every event it is handed.
#[derive(Clone, Default)]
struct Recorder(Rc<RefCell<Vec<ExecEvent>>>);

impl ExecHandler for Recorder {
    fn on_exec(&mut self, env: Envelope<ExecEvent>) {
        self.0.borrow_mut().push(env.body);
    }
}

/// Decoder replay of the journal in `journal` under `cfg`, comparing what the codec asks for with
/// what the journal holds, each command `ran`'s script submitted supplied by its request id: what
/// its handler heard, whether nothing differed and nothing was left unwritten, and its counts.
fn replay_of(
    cfg: &VenueConfig,
    ran: &Ran,
    journal: &std::path::Path,
) -> (Vec<ExecEvent>, bool, ExecReplayCounters) {
    let config = ExecReplayConfig {
        venue: &UnprobedVenue,
        cfg: cfg.clone(),
        creds: setup::secrets(),
        ns: NS,
        specs: setup::specs(),
        conn: 0,
        compare_outbound: true,
        dead_man: None,
        dead_man_authority: None,
    };
    let heard = Recorder::default();
    let (mut replay, control) = ExecReplay::new(config, heard.clone()).unwrap();
    let commands: HashMap<RpcId, VenueCommand> = ran.sent.iter().cloned().collect();
    replay.set_commands(move |rpc| commands.get(&rpc).cloned());
    replay
        .run(JournalReader::open(journal, SHARD).unwrap())
        .unwrap();
    let exact = replay.exact().unwrap().is_exact();
    let counts = replay.counters();
    drop(replay);
    drop(control);
    let events = heard.0.borrow().clone();
    (events, exact, counts)
}

/// The order update ending our `n`th place, `vid` its venue id, as item 5 builds it: ours, with
/// the place's instrument, side and quantity, `Canceled(Venue)`, 2 lots filled, no price and no
/// flags.
fn ended_of(ran: &Ran, n: usize, vid: &str) -> ExecEvent {
    let VenueCommand::Place(order) = &ran.sent[n].1 else {
        panic!("{:?}", ran.sent[n]);
    };
    ExecEvent::Order(OrderUpdate {
        cid: Some(CidMatch::Ours(ran.cids[n])),
        vid: Some(venue_id(vid)),
        inst: order.inst,
        side: order.side,
        state: VenueOrderState::Canceled(CancelReason::Venue),
        cum_filled: Lots::new(2).unwrap(),
        px: None,
        qty: Some(order.qty),
        post_only: None,
        reduce_only: None,
    })
}

/// `cfg` with both history keys set: a re-read every 50 ms, an order kept 10 s past its first
/// read.
fn history_keys(cfg: VenueConfig) -> VenueConfig {
    with(
        with(cfg, KEY_HISTORY_REREAD, "50ms"),
        KEY_HISTORY_WAIT,
        "10s",
    )
}

/// The done line (decision 0174 items 3 to 6 and 9): with both history keys set, a session
/// dropped with A and B resting, each partly filled, reconnects; its resync reads their trades by
/// venue id and pushes its `ResyncEnd`, and the history timer, armed at once, reads
/// `GET /user/historic-orders` from the oldest send time less 600 s. The first read lists
/// neither; the next, `history_reread` later and alike, lists both `CANCELLED`, and once each
/// one's trades are read again, A's then B's, it is ended `Canceled(Venue)` with the 2 lots its
/// trades show, whole, no fill pushed and no cancel sent for either. The session may place and
/// passes no deadline; fbc-oms holds both ended with 2 lots filled; and decoder replay of the
/// session's journal hears the same events, asking for exactly what the journal holds. At page
/// sizes of 1000 and 1.
#[tokio::test]
async fn a_dropped_session_ends_both_resting_orders_by_the_history_read_with_no_cancel_sent() {
    for (size, a_pages, b_pages) in [(1000, vec![0], vec![0]), (1, vec![0, 1, 2], vec![0, 1])] {
        let model = Arc::new(Mutex::new(Model {
            history_lag: 1,
            ..Model::default()
        }));
        let (script, pusher) = WsScript::serving(venue(model.clone()));
        let server = StubServer::start(script, routes(model.clone()))
            .await
            .unwrap();
        let ws = server.ws_url("");
        let cfg = with(
            setup_cfg(&ws, &server.http_url(""), &ws),
            KEY_PAGE_SIZE,
            &size.to_string(),
        );
        let cfg = history_keys(cfg);
        let journal =
            Dir(std::env::temp_dir().join(format!("fbc-qfex-dyo3-{}-{size}", std::process::id())));
        let _ = std::fs::remove_dir_all(&journal.0);
        let opts = Opts {
            journal: Some(&journal.0),
            act: None,
        };
        let deadline = Duration::from_secs(10);
        let ran = session_on(
            &UnprobedVenue,
            &cfg,
            &server,
            &model,
            &pusher,
            deadline,
            Until::HistoryEnded,
            opts,
        )
        .await;
        assert!(
            server.failures().is_empty(),
            "size {size}: {:?}",
            server.failures()
        );
        let (a, b) = (&ran.vids[0], &ran.vids[1]);

        // No cancel was sent for either.
        let frames = received(&server);
        assert_eq!(frames.len(), 2, "size {size}: one reconnect");
        for conn in &frames {
            assert!(of_kind(conn, "cancel_order").is_empty(), "size {size}");
        }

        // After the reconnect's ResyncEnd, A ended, then B, and nothing else: no fill.
        let heard = ran.heard.borrow();
        let mut ends = (heard.events.iter().enumerate())
            .filter(|(_, e)| **e == ExecEvent::ResyncEnd)
            .map(|(at, _)| at);
        let second = ends.nth(1).unwrap();
        let after = &heard.events[second + 1..];
        assert_eq!(
            after,
            [ended_of(&ran, 0, a), ended_of(&ran, 1, b)],
            "size {size}"
        );

        // Each was ended once the second history read answered; the first listed none, and the
        // two asked alike, from a start written in RFC 3339 UTC with its colons escaped.
        assert_eq!(heard.queries_at_end, [2, 2], "size {size}");
        let queries = model.lock().unwrap().history_queries.clone();
        assert_eq!(queries.len(), 2, "size {size}");
        assert_eq!(queries[0], queries[1], "size {size}");
        let start = queries[0].strip_prefix("limit=1000&offset=0&start=");
        let start = start.unwrap_or_else(|| panic!("size {size}: {}", queries[0]));
        assert!(start.ends_with('Z'), "{start}");
        assert!(start.contains("%3A") && !start.contains(':'), "{start}");

        // The reconnect read A's trades, then B's, by venue id: the resync's reads, then the
        // history's, each from offset 0 by the page size until a short page.
        let asked: Vec<Value> = (of_kind(&frames[1], "get_user_trades").into_iter())
            .cloned()
            .collect();
        let by_order = |vid: &str, offset: &u32| {
            let params = serde_json::json!({"limit": size, "offset": offset, "order_id": vid});
            serde_json::json!({"type": "get_user_trades", "params": params})
        };
        let read: Vec<Value> = (a_pages.iter().map(|o| by_order(a, o)))
            .chain(b_pages.iter().map(|o| by_order(b, o)))
            .collect();
        assert_eq!(asked, [read.clone(), read].concat(), "size {size}");

        // No gate held, no deadline passed, and fbc-oms holds both ended, 2 lots filled.
        assert_eq!(ran.counters.resync_timeouts, 0, "size {size}");
        let glue = ran.glue.borrow();
        assert!(glue.problems.is_empty(), "size {size}: {:?}", glue.problems);
        for cid in &ran.cids {
            let order = glue.reg.get(*cid).unwrap();
            let venue = fbc_oms::TerminalKind::Canceled(CancelReason::Venue);
            assert_eq!(
                order.state(),
                fbc_oms::OrdState::Terminal(venue),
                "size {size}"
            );
            assert_eq!(order.filled(), Lots::new(2).unwrap(), "size {size}");
        }

        // Decoder replay of the session's journal hears the same and asks for what it holds.
        let (replayed, exact, counts) = replay_of(&cfg, &ran, &journal.0);
        assert_eq!(replayed, heard.events, "size {size}");
        assert!(exact, "size {size}");
        assert_eq!(
            (counts.decode_errors, counts.unsupplied),
            (0, 0),
            "size {size}"
        );
    }
}

/// A guard beside the done line (decision 0169 item 2, for this read): a drain asked, or a stop,
/// as the reconnect's resync pushes its `ResyncEnd` leaves the history timer that resync armed
/// unfired, so no history read is written and no order is ended, and the session ends `Ok`.
#[tokio::test]
async fn a_drain_or_a_stop_at_the_reconnects_resync_end_writes_no_history_read() {
    for act in [Act::Drain, Act::Stop] {
        let model = Arc::new(Mutex::new(Model::default()));
        let (script, pusher) = WsScript::serving(venue(model.clone()));
        let server = StubServer::start(script, routes(model.clone()))
            .await
            .unwrap();
        let ws = server.ws_url("");
        let cfg = history_keys(setup_cfg(&ws, &server.http_url(""), &ws));
        let opts = Opts {
            journal: None,
            act: Some(act),
        };
        let deadline = Duration::from_secs(10);
        let ran = session_on(
            &UnprobedVenue,
            &cfg,
            &server,
            &model,
            &pusher,
            deadline,
            Until::Acted,
            opts,
        )
        .await;
        assert!(
            server.failures().is_empty(),
            "{act:?}: {:?}",
            server.failures()
        );
        assert_eq!(resync_ends(&ran.heard), 2, "{act:?}");
        assert!(model.lock().unwrap().history_queries.is_empty(), "{act:?}");
        let heard = ran.heard.borrow();
        assert!(heard.queries_at_end.is_empty(), "{act:?}");
        let ended = VenueOrderState::Canceled(CancelReason::Venue);
        let canceled = |e: &ExecEvent| matches!(e, ExecEvent::Order(u) if u.state == ended);
        assert!(!heard.events.iter().any(canceled), "{act:?}");
    }
}
