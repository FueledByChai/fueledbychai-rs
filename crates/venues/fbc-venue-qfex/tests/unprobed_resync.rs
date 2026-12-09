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
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fbc_conformance::{
    Frame, HttpReply, HttpRouter, PathPattern, Pusher, Responder, StubServer, WsScript,
};
use fbc_core::{
    CidMint, ConnKey, Effect, Envelope, ExecEvent, FillEvent, FillIdent, FillOrigin, Lots, MonoNs,
    NamespaceLease, NewOrder, OpKind, RateCharge, RpcId, Side, SpecTable, SubmitHandle, Ticks, Tif,
    TrafficClass, VenueCommand, VenueConfig, VenueFactory, WireSlice, encode_cid,
};
use fbc_runtime::http::Method;
use fbc_runtime::{ExecControl, ExecHandler, ExecSession};
use fbc_venue_qfex::Qfex;
use fbc_venue_qfex::account_reads::{self, PageAsk};
use fbc_venue_qfex::exec::{QfexExec, TRADE, TRADES_WEIGHT};
use fbc_venue_qfex::probe::{KEY_PAGE_SIZE, KEY_RESYNC_TIMEOUT};
use serde_json::Value;

use glue::{Glue, GlueHandler};

use probe_harness::{
    AAPL, NS, Out, Step, caps, cids, epoch, fill_frame, gtc, loopback, nested, order_frame,
    probe_on, quoted, run_twice_on, spec_for, specs, venue_id, wire_cid, with,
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

/// What a session's handler was handed: every event, the fills a consumer's ledger judged, and
/// the epochs that ended.
#[derive(Default)]
struct Heard {
    events: Vec<ExecEvent>,
    /// Each fill and what the consumer's ledger made of it.
    judged: Vec<(FillEvent, &'static str)>,
    ended: usize,
}

/// The session's handler: each fill judged by a consumer's ledger of the test's own (the glue
/// reads no fill), every other event routed into the registry by the glue.
struct Handler {
    heard: Rc<RefCell<Heard>>,
    glue: GlueHandler,
    ledger: fbc_oms::FillLedger,
    applied: fbc_oms::Registry,
}

impl ExecHandler for Handler {
    fn on_exec(&mut self, env: Envelope<ExecEvent>) {
        let mut heard = self.heard.borrow_mut();
        heard.events.push(env.body.clone());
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

/// How a session against the model ends: once its reconnect's resync pushed its `ResyncEnd`, or
/// once `n` epochs ended.
#[derive(Copy, Clone, Debug)]
enum Until {
    Resynced,
    Ended(usize),
}

/// What a session against the model left.
struct Ran {
    heard: Rc<RefCell<Heard>>,
    counters: fbc_runtime::ExecCounters,
    /// The venue ids the model gave our two places.
    vids: Vec<String>,
    /// Whether a place submitted once the connection dropped was written: it never may be.
    late: Option<RpcId>,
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
    let mut mint = CidMint::new(ns, 0, 0, fbc_core::WallNs(1_760_000_000_000_000_000));
    let heard = Rc::new(RefCell::new(Heard::default()));
    let handler = Handler {
        heard: Rc::clone(&heard),
        glue: GlueHandler(Rc::clone(&glue)),
        ledger: ledger(),
        applied: fbc_oms::Registry::new(),
    };
    let (mut session, control) = ExecSession::new(config, handler).unwrap();
    let orders = session.orders();
    let mut control: Option<ExecControl> = Some(control);
    let mut vids = Vec::new();
    let mut late = None;
    let script = async {
        until("the first resync", &heard, || orders.may_place()).await;
        let mut cids = Vec::new();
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
            glue.borrow_mut().submit(&orders, auth);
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
        drop(control.take());
    };
    let (ran, ()) = tokio::join!(session.run(), script);
    ran.unwrap();
    let counters = session.counters();
    drop(session);
    Ran {
        heard,
        counters,
        vids,
        late,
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
