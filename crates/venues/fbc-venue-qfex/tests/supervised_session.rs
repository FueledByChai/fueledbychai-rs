//! FBC-cnyh: decision 0166's three fences on the codec `production_supervised` builds, and a
//! rehearsal of the mode on QFEX's factory against the conformance stub; FBC-e0mj: a quote
//! QFEX refuses; FBC-valg: a refusal that answers no place, told to the consumer; FBC-1ef2:
//! the Unknown ladder's query, answered; and FBC-zvaz: a crossing quote, a cancel of QFEX's own
//! and two cancels of one order, as the consumer hears them.
//!
//! - **Fence (a): one connection epoch per codec.** A second or later `on_open` asks for no
//!   nonce, writes nothing, the authentication included, ends its epoch and is counted, so the
//!   codec never authenticates, arms, resyncs or places again; under `preprod_probe` and with no
//!   probe mode the same opening authenticates again (0163 item 2). On the wire, a session whose
//!   first connection the stub closes opens a second one that carries no frame.
//! - **Fence (b): an empty and flat start.** The resync ends its epoch before `ResyncEnd`,
//!   counted, when its `get_user_orders` page lists any row (an order of ours or not, a TWAP, a
//!   stop-kind row, a row on a symbol not held), or a row of its `GET /user/positions`, on any
//!   symbol, counts an open order or states a non-zero position, long or short, whichever answer
//!   comes first; an empty page beside flat rows, an unheld flat one included, pushes the bracket
//!   with no position. With no probe mode the same inputs still end in `ResyncEnd`. On the wire
//!   the session never may place and its registry, seeded by nothing, refuses Start.
//! - **Fence (c): no filled part from a cancel.** The order update of a `CANCELLED` or an
//!   `IOC_CANCELLED` carries `cum_filled` 0, after 0162 item 2 has read the frame: a post-only's
//!   `CANCELLED` under its `ACK`'s `request_id`, stating a part filled before any `fill_response`,
//!   still accepts the place at Final. A `FILLED` or `IOC_PARTIALLY_FILLED` stating a part still carries it. With no probe
//!   mode the very same frames carry `quantity` less `quantity_remaining` on the cancels too, and
//!   nothing else differs, the counts included.
//! - **A partial fill** (decision 0176), in every mode that decodes and places. Its update states
//!   the quantity placed and the part of it filled, which, and no trade's size, makes an order
//!   that ended before a `fill_response` owing (0164 item 3, 0173 item 3). Against the stub under
//!   each production mode, fbc-oms keeps the order's total and what rests of it.
//! - **`production_reconnecting`** (decision 0175): fence (a) and fence (b)'s flatness lifted.
//!   Every opening authenticates, arms and resyncs, a start holding a position, long or short,
//!   pushes it, and a page listing a row or a positions row counting an open order still ends the
//!   epoch; fence (c) stands. Against the stub, a session dropped with a quote resting places
//!   again two connections later, on a registry started over and seeded with the position stated.
//! - **The session's refusals** (0121, 0122): an `ExecSession` under the mode is refused without
//!   the account-wide authority and for another account than the configuration binds.
//! - **The rehearsal.** On a registry declared neither a testnet run nor a probe's (no hand
//!   seed), Start is refused before the resync and arms after it, the session's flat start
//!   seeding the market flat; a post-only buy fills whole as a maker; a post-only sell the venue
//!   cancels with `quantity_remaining` 0 reaches the handler as `Canceled(Venue)` with no
//!   outcome and leaves the order owing nothing (fbc-live's `fills_behind`, `cum_venue` above
//!   `cum_fills`, false); the owner's Flatten takes the market to Exit, which admits a reducing
//!   post-only sell of the whole position; and Kill's cancel by venue id ends it. The same flat
//!   snapshot under the probe's caps leaves Start refused (0055, 0067).
//! - **A refused quote** (0132 item 8, FBC-e0mj). Under the mode and in every other that decodes,
//!   each status FBC-e0mj added to the codec's reject list rejects the place it echoes with its
//!   kind, and refuses it after its `ACK`, with no decode error and the epoch kept open; one the
//!   codec still does not map is a decode error that settles nothing. Against the stub, a quote
//!   refused for the price band ends in the registry with nothing of it resting, and the next
//!   one goes out on the same epoch.
//! - **A refusal that answers no place** (0132 item 8, 0162 item 3, FBC-valg). Under the mode and
//!   in every other that decodes, a reject status naming a place it has refused already, or
//!   echoing another client id, another held symbol or neither, is counted and pushed as one
//!   `UncorrelatedError` with its kind and the status as its code, settling nothing, with no
//!   decode error and the epoch kept open; one on a symbol the spec table does not hold is
//!   counted alone (0147 item 2); and one before the stream is authenticated is pushed right
//!   after the authentication. One naming a place its instrument's position has made final
//!   refuses it still (0177 item 3). Against the stub, through fbc-live's link, that refusal is
//!   noted as an asynchronous reject and each that answers nothing as a problem naming the
//!   status, never as a refused login, while the order they name goes on counting as resting in
//!   fbc-oms until a cancel ends it.
//! - **A crossing quote, QFEX's own cancel, two cancels of one order** (0177, FBC-zvaz). Against
//!   the stub under `production_reconnecting`, through fbc-live's link: a post-only refused with
//!   another order's position between its `ACK` and its `CANCELLED` reaches the consumer as an
//!   asynchronous reject; one QFEX cancels by itself right after its `ACK` as the venue's cancel
//!   alone; and two cancels of one order in flight both end accepted, neither `Unknown`. The
//!   session's journal, replayed, gives the same events. The codec's side, in every mode that
//!   decodes, is `tests/cancelled.rs`.
//! - **The balance** (decision 0179, FBC-b4l1). Against the stub under `production_reconnecting`,
//!   through fbc-live's link: a venue that refuses the `balances` subscription, at once, after
//!   confirming it or after a balance, or answers it with a `balance_response` the codec cannot
//!   read, costs the session nothing, its first connection arming, resyncing, placing and filling
//!   with no problem noted; and one that closes the connection at that subscription, saying
//!   nothing, refusing it or confirming it first, costs two connections, the third asking for no
//!   balance and placing. No capture shows how QFEX refuses one. The codec's side is
//!   `tests/balance.rs`.
//! - **The Unknown ladder's query** (decision 0156's Consequences, FBC-1ef2). Under the mode, an
//!   order whose cancel goes unanswered is queried through fbc-live's `Link::ladder`, and the stub
//!   answers the `get_order` with a `get_order_response` as QFEX's pages give it, which no
//!   capture shows. The epoch stays open, so another order of ours is cancelled on the same
//!   connection; the answer moves neither order, the query ends `Unknown` at its deadline, and
//!   the queried order counts as resting whole until a later cancel ends it. The codec's side, in
//!   every mode that decodes, is `tests/order_answer.rs`.
//!
//! The rules the record leaves to the consumer and the owner (its items 9 and 10: one account,
//! no reconnect, the empty start checked in QFEX's app, the proxy, the span, the two shapes) are
//! not the library's and are not claimed here. Every key, account, id and frame here is
//! synthetic, built from the shapes QFEX's pages show and the conformance stub's model.

#[allow(dead_code)]
mod probe_harness;

#[path = "conformance/setup.rs"]
mod setup;

#[allow(dead_code)]
#[path = "clustered_move/glue.rs"]
mod glue;

#[allow(dead_code)]
mod unprobed_venue;

use std::cell::RefCell;
use std::collections::HashMap;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use fbc_conformance::{
    Frame, HttpReply, HttpRouter, PathPattern, Responded, Responder, StubServer, WsScript,
};
use fbc_core::{
    AccountKey, AckLevel, CancelReason, Channel, CidMatch, CidMint, ClientOrderId, ConnKey,
    ConnState, CtxCall, DecodeError, Effect, Envelope, ExecCodec, ExecEvent, InstrumentId,
    InstrumentSpec, ItemRef, Lots, MarketLease, MonoNs, NamespaceLease, NewOrder, NotSentReason,
    OpKind, OrderCaps, OrderKind, OrderRef, Reject, RejectKind, RpcId, Side, SignedLots,
    SnapshotSource, SpecTable, SubmitHandle, SubmitOutcome, Ticks, Tif, VenueCommand, VenueConfig,
    VenueFactory, VenueOrderSnapshot, VenueOrderState, WallNs,
};
use fbc_journal::{JournalReader, JournalWriter, RedactionKey, SinkConfig, journal_queue};
use fbc_live::link::{
    LadderNote, LadderPass, Link, LinkHandler, Note, Queried, QueryRead, described,
};
use fbc_oms::{
    Admission, ArmRefusal, CancelChoice, EntryState, ExitKind, FillLedger, LeaseKeys, Leases,
    LedgerConfig, MarketCapsConfig, OrdState, OrderKey, PreTradeCaps, Registry, ResyncSnapshot,
    TerminalKind,
};
use fbc_runtime::http::Method;
use fbc_runtime::{
    AccountWideCodAuthority, ExecControl, ExecHandler, ExecOrders, ExecReplay, ExecReplayConfig,
    ExecSession, ExecSessionError, Journal, ReconnectPacing, ResyncRefusal,
};
use fbc_venue_qfex::Qfex;
use fbc_venue_qfex::auth::TradeAuth;
use fbc_venue_qfex::exec::{
    ARM, CHANNELS, QfexExec, REJECTS, TRADE, probe_exec_caps, supervised_exec_caps,
};
use fbc_venue_qfex::probe::{
    KEY_EXEC_MODE, KEY_PRODUCTION_PLACES, PREPROD_PROBE, PROBE_PLACE_STAGES,
    PRODUCTION_RECONNECTING, PRODUCTION_SUPERVISED,
};
use serde_json::Value;

use glue::{Glue, GlueHandler};
use probe_harness::{
    ARM_ON, AUTHENTICATED, NS, ORDER_ROW, Out, SUB, Step, ack, authenticated, cancel, cids,
    confirm, epoch, fill_frame, gtc, held, order_frame, position_frame, quoted, refused, row,
    run_twice_on, secrets, spec_for, unknown, venue_id, wire_cid, with,
};
use unprobed_venue::{Dir, ladder, session_config, setup_cfg};

// ----- The codec under the mode, input by input -----

/// The conformance setup's made-up instrument, as a frame names it.
const XMPL: &str = r#""XMPL-USD""#;
/// A symbol no spec table here holds.
const UNHELD: &str = r#""ZZZZ-USD""#;
/// `GET /user/positions`: the account flat.
const FLAT: &str = r#"{"balance":{},"positions":[]}"#;
/// An empty `get_user_orders` page.
const EMPTY_PAGE: &str = r#"{"all_orders_response":{"orders":[],"twaps":[]}}"#;
/// The venue order ids of the places below.
const ORDERS: [&str; 5] = [
    "2f05173c-992a-426b-bcaf-6b341644bb62",
    "3a16284d-0a3b-437c-8d0b-7c452755cc73",
    "4b27395e-1b4c-448d-9e1c-8d563866dd84",
    "5c384a6f-2c5d-459e-af3d-9e674977ee95",
    "6d495b70-3d6e-46af-b04e-af7858880fa6",
];

/// The mode on the probe harness's loopback origins, for the subaccount.
fn supervised_cfg() -> VenueConfig {
    with(
        probe_harness::loopback(SUB),
        KEY_EXEC_MODE,
        PRODUCTION_SUPERVISED,
    )
}

/// The codec the mode builds, directly.
fn supervised() -> QfexExec {
    let cfg = supervised_cfg();
    QfexExec::supervised(TradeAuth::new(&cfg, secrets()).unwrap(), &cfg).unwrap()
}

/// Takes the balances channel's subscription from `outs`' step `confirmed`, the last of the three
/// confirmations: the one thing `production_reconnecting` does that no other mode does there
/// (decision 0179 item 1).
fn take_balances(outs: &mut [Out], confirmed: usize) {
    let taken = outs[confirmed].effects.pop();
    assert!(
        matches!(&taken, Some(Effect::Send { frame, .. })
            if frame.bytes() == br#"{"type":"subscribe","params":{"channels":["balances"]}}"#),
        "{taken:?}"
    );
}

/// The codec `production_reconnecting` builds on the same origins (decision 0175).
fn reconnecting() -> QfexExec {
    let cfg = with(supervised_cfg(), KEY_EXEC_MODE, PRODUCTION_RECONNECTING);
    QfexExec::supervised(TradeAuth::new(&cfg, secrets()).unwrap(), &cfg).unwrap()
}

/// The `preprod_probe` codec on the same loopback origins.
fn preprod() -> QfexExec {
    probe_harness::probe_on(&probe_harness::loopback(SUB))
}

/// The codec with no probe mode on the same loopback origins (FBC-aecm).
fn unprobed() -> QfexExec {
    unprobed_venue::unprobed_codec(&unprobed_venue::unprobed(SUB))
}

/// The `production_probe` codec on the same loopback origins, under the place stages' key, which
/// alone lets that mode place (decision 0148 item 4).
fn place_stages() -> QfexExec {
    let cfg = probe_harness::production_loopback(SUB);
    probe_harness::probe_on(&with(cfg, KEY_PRODUCTION_PLACES, PROBE_PLACE_STAGES))
}

/// The `production_probe` codec on the same loopback origins with no place stages' key: it decodes
/// as under that key and refuses every place unsent (decision 0145).
fn unplaced() -> QfexExec {
    probe_harness::probe_on(&probe_harness::production_loopback(SUB))
}

/// The spec table the codec tests read against: the conformance setup's `XMPL-USD`, under the
/// instrument id the probe harness's commands name.
fn table() -> SpecTable {
    setup::specs()
}

/// Our `n`th place of 1.00 at 200.50, of the shape `post_only` and `tif` give.
fn place(n: usize, post_only: bool, tif: Tif) -> VenueCommand {
    VenueCommand::Place(NewOrder {
        cid: cids()[n],
        post_only,
        tif,
        ..gtc()
    })
}

/// An `order_response` of our `n`th order under the venue id `vid`, at 200.50 on `XMPL-USD`,
/// with `changes`.
fn ours(n: usize, vid: &str, changes: &[(&str, Option<&str>)]) -> Step {
    let (cid, vid) = (quoted(&wire_cid(n)), quoted(vid));
    let mut all = vec![
        ("client_order_id", Some(cid.as_str())),
        ("order_id", Some(vid.as_str())),
        ("price", Some("200.5")),
        ("symbol", Some(XMPL)),
    ];
    all.extend_from_slice(changes);
    Step::Frame(order_frame(&all))
}

/// Epoch 1 authenticated, armed, its arm answered, and its resync's flat positions and empty
/// page: `ResyncEnd` at its last step, [`STARTED`] steps in all.
fn started() -> Vec<Step> {
    let mut steps = epoch(1);
    steps.extend([
        Step::Encode(ARM_ON, 1),
        Step::frame(&ack(ARM)),
        Step::Resync(2),
        Step::Http {
            nth: 0,
            status: 200,
            body: FLAT.to_owned(),
        },
        Step::frame(EMPTY_PAGE),
    ]);
    steps
}

const STARTED: usize = 10;

/// Whether `out` holds an event `pick` takes.
fn has(out: &Out, pick: impl Fn(&ExecEvent) -> bool) -> bool {
    out.events.iter().any(|(_, e)| pick(e))
}

/// Whether any of `outs` holds an event `pick` takes.
fn any(outs: &[Out], pick: impl Fn(&ExecEvent) -> bool + Copy) -> bool {
    outs.iter().any(|out| has(out, pick))
}

fn accepted(ack: AckLevel) -> SubmitOutcome {
    SubmitOutcome::Accepted { ack }
}

/// Whether `out` answers request `rpc` with `want`, and nothing else answers it there.
fn answers(out: &Out, rpc: u64, want: SubmitOutcome) -> bool {
    let of: Vec<&SubmitOutcome> = (out.events.iter())
        .filter_map(|(_, e)| match e {
            ExecEvent::Outcome {
                rpc: r, outcome, ..
            } if *r == RpcId(rpc) => Some(outcome),
            _ => None,
        })
        .collect();
    of == [&want]
}

/// The one order update `out` pushed.
fn update(out: &Out) -> &fbc_core::OrderUpdate {
    let updates: Vec<_> = (out.events.iter())
        .filter_map(|(_, e)| match e {
            ExecEvent::Order(u) => Some(u),
            _ => None,
        })
        .collect();
    let [only] = updates.as_slice() else {
        panic!("{out:?}");
    };
    only
}

/// Fence (a): under the mode a second opening writes nothing, neither the authentication nor
/// its deadline's timer, ends its epoch and is counted, and so does every later one; on the
/// closed epoch an auth reply is no reply, the arm and a place are refused `Disconnected` and a
/// resync ends the epoch. The same steps under `preprod_probe` and with no probe mode send the
/// authentication again and read the reply. Each run is journaled and replayed.
#[test]
fn fence_a_a_second_opening_writes_nothing_ends_its_epoch_and_is_counted() {
    let mut steps = started();
    steps.extend([
        Step::Open(2),
        Step::frame(AUTHENTICATED),
        Step::Encode(ARM_ON, 3),
        Step::Encode(place(0, true, Tif::Gtc), 4),
        Step::Resync(5),
        Step::Open(3),
    ]);
    let at = STARTED;
    let (codec, outs, _) = run_twice_on(&table(), supervised, &steps);
    assert!(has(&outs[at - 1], |e| *e == ExecEvent::ResyncEnd));
    for open in [at, at + 5] {
        assert!(outs[open].events.is_empty(), "{:?}", outs[open]);
        assert!(
            matches!(
                outs[open].effects.as_slice(),
                [Effect::Reconnect { stream: TRADE, .. }]
            ),
            "{:?}",
            outs[open]
        );
    }
    assert!(outs[at + 1].reconnects(), "{:?}", outs[at + 1]);
    assert!(
        (outs[at + 1].effects.iter()).all(|e| matches!(e, Effect::Reconnect { .. })),
        "no subscription sent"
    );
    assert_eq!(outs[at + 2], refused(NotSentReason::Disconnected));
    assert_eq!(outs[at + 3], refused(NotSentReason::Disconnected));
    assert!(outs[at + 4].reconnects(), "{:?}", outs[at + 4]);
    let counts = codec.counts();
    assert_eq!(counts.openings_refused, 2);
    assert_eq!((counts.resyncs, counts.resyncs_unfinished), (1, 0));
    assert_eq!(counts.places_accepted, 0);
    // The first opening asks for the authentication's nonces; once it has opened, a later one
    // asks for none, so a refused opening reserves nothing and no nonce source can end the
    // session before the fence does.
    assert_eq!(
        supervised().nonces_for(CtxCall::Open(TRADE)),
        TradeAuth::NONCES
    );
    assert_eq!(codec.nonces_for(CtxCall::Open(TRADE)), 0);

    // Under preprod_probe and with no probe mode the second opening authenticates again, and
    // the reply sends the three subscriptions (0163 item 2).
    for make in [preprod as fn() -> QfexExec, unprobed] {
        let (codec, outs, _) = run_twice_on(&table(), make, &steps);
        assert_eq!(codec.nonces_for(CtxCall::Open(TRADE)), TradeAuth::NONCES);
        let opening = &outs[at].effects;
        assert!(
            matches!(
                opening.as_slice(),
                [
                    Effect::Send {
                        stream: TRADE,
                        rpc: None,
                        ..
                    },
                    Effect::Timer { .. }
                ]
            ),
            "{opening:?}"
        );
        let sends = (outs[at + 1].effects.iter())
            .filter(|e| matches!(e, Effect::Send { .. }))
            .count();
        assert_eq!(sends, 3);
        assert_eq!(codec.counts().openings_refused, 0);
    }
}

/// A `get_user_orders` page listing `orders` and `twaps`.
fn page(orders: &[String], twaps: &[&str]) -> String {
    format!(
        r#"{{"all_orders_response":{{"orders":[{}],"twaps":[{}]}}}}"#,
        orders.join(","),
        twaps.join(",")
    )
}

/// A row of a page: [`ORDER_ROW`] on `XMPL-USD`, with `changes`.
fn order_row(changes: &[(&str, Option<&str>)]) -> String {
    let mut all = vec![("symbol", Some(XMPL))];
    all.extend_from_slice(changes);
    row(ORDER_ROW, &all)
}

/// `GET /user/positions` answering `rows`.
fn positions(rows: &[&str]) -> String {
    format!(r#"{{"balance":{{}},"positions":[{}]}}"#, rows.join(","))
}

/// The pages fence (b) refuses: each lists one row.
fn listing_pages() -> Vec<(&'static str, String)> {
    let cid = quoted(&wire_cid(0));
    vec![
        (
            "an order of ours",
            page(&[order_row(&[("client_order_id", Some(&cid))])], &[]),
        ),
        ("an order not ours", page(&[order_row(&[])], &[])),
        (
            "a TWAP",
            page(
                &[],
                &[r#"{"twap_id":"00000000-0000-4000-8000-0000000000aa"}"#],
            ),
        ),
        (
            "a stop-kind row",
            page(&[order_row(&[("type", Some(r#""TAKE_PROFIT""#))])], &[]),
        ),
        (
            "a row on a symbol not held",
            page(&[order_row(&[("symbol", Some(UNHELD))])], &[]),
        ),
    ]
}

/// The positions answers fence (b) refuses: each counts an open order or states a position.
fn unflat_positions() -> Vec<(&'static str, String)> {
    vec![
        (
            "a held row counting an open order",
            positions(&[r#"{"symbol":"XMPL-USD","position":0,"open_orders":1}"#]),
        ),
        (
            "an unheld row counting open orders",
            positions(&[r#"{"symbol":"ZZZZ-USD","position":0,"open_orders":2}"#]),
        ),
        (
            "a non-zero position on a symbol not held",
            positions(&[r#"{"symbol":"ZZZZ-USD","position":1.5,"open_orders":0}"#]),
        ),
        (
            "a non-zero position on a held symbol",
            positions(&[r#"{"symbol":"XMPL-USD","position":0.01,"open_orders":0}"#]),
        ),
        (
            "a short position on a symbol not held",
            positions(&[r#"{"symbol":"ZZZZ-USD","position":-1.5,"open_orders":0}"#]),
        ),
        (
            "a short position on a held symbol",
            positions(&[r#"{"symbol":"XMPL-USD","position":-0.01,"open_orders":0}"#]),
        ),
    ]
}

/// Epoch 1 authenticated and armed, then its resync's answers: `body` to the positions read and
/// `page` as its page, the positions first when `positions_first`.
fn resync_with(page: &str, body: &str, positions_first: bool) -> Vec<Step> {
    let mut steps = epoch(1);
    steps.extend([
        Step::Encode(ARM_ON, 1),
        Step::frame(&ack(ARM)),
        Step::Resync(2),
    ]);
    let http = Step::Http {
        nth: 0,
        status: 200,
        body: body.to_owned(),
    };
    match positions_first {
        true => steps.extend([http, Step::frame(page)]),
        false => steps.extend([Step::frame(page), http]),
    }
    steps
}

/// Fence (b): under the mode each listing page and each positions answer that counts an open
/// order or states a position, long or short, ends the epoch before `ResyncBegin`, counted, with
/// the positions answer before or after the page, and nothing seeds; an empty page beside flat
/// positions, an unheld flat row among them, pushes the bracket with no position. With no probe
/// mode the very same inputs end in `ResyncEnd`, which shows the fence is the mode's. Each run is
/// journaled and replayed.
#[test]
fn fence_b_a_resync_listing_any_row_or_counting_an_order_or_a_position_ends_before_resync_end() {
    let resync_end = |e: &ExecEvent| *e == ExecEvent::ResyncEnd;
    let begin = |e: &ExecEvent| matches!(e, ExecEvent::ResyncBegin { .. });
    let mut cases = Vec::new();
    for (what, listing) in listing_pages() {
        cases.push((what, listing, FLAT.to_owned(), true));
    }
    for (what, body) in unflat_positions() {
        cases.push((what, EMPTY_PAGE.to_owned(), body, false));
    }
    for (what, page, body, listed) in &cases {
        for positions_first in [true, false] {
            let steps = resync_with(page, body, positions_first);
            let (codec, outs, _) = run_twice_on(&table(), supervised, &steps);
            let say = format!("{what}, positions first: {positions_first}");
            assert!(!any(&outs, resync_end), "{say}: {outs:#?}");
            assert!(!any(&outs, begin), "{say}");
            assert!(outs.iter().any(Out::asks_to_reconnect), "{say}");
            let counts = codec.counts();
            let (listing, unflat) = if *listed { (1, 0) } else { (0, 1) };
            assert_eq!(counts.start_listed, listing, "{say}");
            assert_eq!(counts.start_not_flat, unflat, "{say}");
            assert_eq!((counts.resyncs, counts.resyncs_unfinished), (0, 1), "{say}");
            let evidence = codec.last_resync().unwrap();
            assert!(!evidence.finished, "{say}");
            if !*listed {
                assert_eq!(evidence.positions.len(), 1, "{say}");
            }
            // With no probe mode the same answers push the bracket.
            let (_, outs, _) = run_twice_on(&table(), unprobed, &steps);
            assert!(any(&outs, resync_end), "{say}: with no probe mode");
        }
    }

    // An empty page beside flat positions, an unheld flat row among them, starts.
    let flat_unheld = positions(&[r#"{"symbol":"ZZZZ-USD","position":0,"open_orders":0}"#]);
    for (body, unheld) in [(FLAT.to_owned(), 0), (flat_unheld, 1)] {
        for positions_first in [true, false] {
            let steps = resync_with(EMPTY_PAGE, &body, positions_first);
            let (codec, outs, _) = run_twice_on(&table(), supervised, &steps);
            let last = outs.last().unwrap();
            let kinds: Vec<&ExecEvent> = last.events.iter().map(|(_, e)| e).collect();
            assert!(
                matches!(
                    kinds.as_slice(),
                    [ExecEvent::ResyncBegin { .. }, ExecEvent::ResyncEnd]
                ),
                "{kinds:?}"
            );
            let counts = codec.counts();
            assert_eq!((counts.start_listed, counts.start_not_flat), (0, 0));
            assert_eq!((counts.resyncs, counts.unheld_rows), (1, unheld));
            assert!(codec.last_resync().unwrap().finished);
        }
    }
}

/// Decision 0175 items 2 and 3: under `production_reconnecting` a drop with an order of ours
/// resting is followed by a whole start: the second opening authenticates and arms, and its
/// resync, an empty page beside a position, long or short, pushes that position and ends, reading
/// no trades for the order the first epoch placed. A page still listing a row, or a positions
/// answer counting an open order or stating a position on a symbol not held, ends that epoch
/// before `ResyncBegin`, and the third opening starts. The order a `FILLED` ended before the drop
/// with no `fill_response`, owing its fill (decision 0164 item 3), is forgotten too: no opening
/// after the first asks for trades. Each run is journaled and replayed.
#[test]
fn a_reconnecting_codec_starts_every_epoch_afresh_with_its_position_and_no_order_open() {
    let http = |nth: usize, body: &str| Step::Http {
        nth,
        status: 200,
        body: body.to_owned(),
    };
    let opening = |n: u64, rpc: u64, body: &str, page: &str| {
        let mut steps = epoch(n);
        steps.extend([
            Step::Encode(ARM_ON, rpc),
            Step::frame(&ack(ARM)),
            Step::Resync(rpc + 1),
            http(usize::try_from(n - 1).unwrap(), body),
            Step::frame(page),
        ]);
        steps
    };
    let cid = quoted(&wire_cid(0));
    let ours_open = page(&[order_row(&[("client_order_id", Some(&cid))])], &[]);
    let counted = positions(&[r#"{"symbol":"XMPL-USD","position":0,"open_orders":1}"#]);
    let elsewhere = positions(&[r#"{"symbol":"ZZZZ-USD","position":1.5,"open_orders":0}"#]);
    let filled = quoted("FILLED");
    for (stated, lots) in [("0.02", 2), ("-0.02", -2)] {
        let row = format!(r#"{{"symbol":"XMPL-USD","position":{stated},"open_orders":0}}"#);
        let held = positions(&[&row]);
        let refused = [
            (&held, &ours_open, 1),
            (&counted, &EMPTY_PAGE.into(), 0),
            (&elsewhere, &EMPTY_PAGE.into(), 0),
        ];
        for (body, listing, listed) in refused {
            let mut steps = started();
            steps.extend([
                Step::Encode(place(0, true, Tif::Gtc), 3),
                ours(0, ORDERS[0], &[("type", Some(r#""ALO""#))]),
                Step::Encode(place(1, true, Tif::Gtc), 8),
                ours(1, ORDERS[1], &[("type", Some(r#""ALO""#))]),
                ours(
                    1,
                    ORDERS[1],
                    &[
                        ("type", Some(r#""ALO""#)),
                        ("status", Some(&filled)),
                        ("quantity_remaining", Some("0")),
                    ],
                ),
            ]);
            let second = steps.len();
            steps.extend(opening(2, 4, body, listing));
            let third = steps.len();
            steps.extend(opening(3, 6, &held, EMPTY_PAGE));
            let (codec, outs, _) = run_twice_on(&table(), reconnecting, &steps);
            let say = format!("{stated}, listed {listed}");
            let begin = |e: &ExecEvent| matches!(e, ExecEvent::ResyncBegin { .. });
            assert!(!any(&outs[second..third], begin), "{say}");
            assert!(
                outs[second..third].iter().any(Out::asks_to_reconnect),
                "{say}"
            );

            let last: Vec<&ExecEvent> = (outs.last().unwrap().events.iter())
                .map(|(_, e)| e)
                .collect();
            assert!(
                matches!(
                    last.as_slice(),
                    [
                        ExecEvent::ResyncBegin { .. },
                        ExecEvent::ResyncPosition { inst: setup::XMPL, qty, .. },
                        ExecEvent::ResyncEnd,
                    ] if *qty == SignedLots(lots)
                ),
                "{say}: {last:?}"
            );
            let counts = codec.counts();
            assert_eq!(counts.orders_owing, 1, "{say}");
            let sent = format!("{:?}", &outs[second..]);
            assert!(!sent.contains("get_user_trades"), "{say}: {sent}");
            assert_eq!(
                (counts.start_listed, counts.start_not_flat),
                (listed, 1 - listed)
            );
            assert_eq!(counts.openings_refused, 0, "{say}");
            assert_eq!((counts.resyncs, counts.resyncs_unfinished), (2, 1), "{say}");
        }
    }
}

/// Fence (c): under the mode a `CANCELLED` no cancel of ours named, its place final, pushes
/// `Canceled(Venue)` with `cum_filled` 0 and no outcome; a post-only's `CANCELLED` stating a part
/// filled and a part left, before any `fill_response`, accepts the place at Final, as 0162 item 2
/// reads the frame, though it carries the `request_id` of the place's `ACK`, so that only the part
/// stated keeps it from refusing the place (decision 0177 item 1), and its update carries
/// `cum_filled` 0; and an `IOC_CANCELLED` stating a part
/// filled accepts its place at Final with `cum_filled` 0. The fence stops at those two statuses:
/// a `FILLED` and an `IOC_PARTIALLY_FILLED` stating a part, before any `fill_response`, carry the
/// quantity placed less `quantity_remaining` (decision 0176) under the mode too, which fbc-oms keeps against the
/// `CANCELLED` or `IOC_CANCELLED` ending the remainder, and each such order, its fills unheard,
/// goes owing (decision 0164 item 3, the codec with no probe mode's). With no probe mode the
/// same frames carry `quantity` less `quantity_remaining` on the cancels too, and every other
/// result, event, effect and count is the same: the fence is the only change.
#[test]
fn fence_c_a_cancels_update_carries_no_filled_part_and_0162_item_2_still_reads_it() {
    let (alo, ioc) = (Some(r#""ALO""#), Some(r#""IOC""#));
    let status = |s: &str| quoted(s);
    let (cancelled, ioc_cancelled) = (status("CANCELLED"), status("IOC_CANCELLED"));
    let request = |n: u64| quoted(&format!("0000ffff-0000-4000-8000-{n:012x}"));
    let (first, theirs, second) = (request(1), request(2), request(3));
    let mut steps = started();
    steps.extend([
        // A post-only GTC: its ACK, its instrument's position, then a CANCELLED stating
        // nothing left, which no cancel of ours named, under a request_id of its own.
        Step::Encode(place(0, true, Tif::Gtc), 3),
        ours(0, ORDERS[0], &[("type", alo), ("request_id", Some(&first))]),
        Step::Frame(position_frame(&[
            ("symbol", Some(XMPL)),
            ("position", Some("0")),
        ])),
        ours(
            0,
            ORDERS[0],
            &[
                ("type", alo),
                ("status", Some(&cancelled)),
                ("quantity_remaining", Some("0")),
                ("request_id", Some(&theirs)),
            ],
        ),
        // A post-only GTC: its ACK, then, with no position after it, a CANCELLED stating 0.6
        // filled and 0.4 left, before any fill_response, under the ACK's request_id.
        Step::Encode(place(1, true, Tif::Gtc), 4),
        ours(
            1,
            ORDERS[1],
            &[("type", alo), ("request_id", Some(&second))],
        ),
        ours(
            1,
            ORDERS[1],
            &[
                ("type", alo),
                ("status", Some(&cancelled)),
                ("quantity_remaining", Some("0.4")),
                ("request_id", Some(&second)),
            ],
        ),
        // A limit IOC ended with half of it filled.
        Step::Encode(place(2, false, Tif::Ioc), 5),
        ours(
            2,
            ORDERS[2],
            &[
                ("status", Some(&ioc_cancelled)),
                ("quantity_remaining", Some("0.5")),
                ("time_in_force", Some(r#""IOC""#)),
            ],
        ),
        // A limit IOC whose FILLED states 0.7 filled and 0.3 left, before any fill_response,
        // then a CANCELLED ending the remainder (QFEX's documented IOC remainder, decision 0164
        // item 2).
        Step::Encode(place(3, false, Tif::Ioc), 6),
        ours(
            3,
            ORDERS[3],
            &[
                ("status", Some(&status("FILLED"))),
                ("quantity_remaining", Some("0.3")),
                ("time_in_force", ioc),
            ],
        ),
        ours(
            3,
            ORDERS[3],
            &[
                ("status", Some(&cancelled)),
                ("quantity_remaining", Some("0.3")),
                ("time_in_force", ioc),
            ],
        ),
        // A limit IOC whose IOC_PARTIALLY_FILLED states 0.6 filled and 0.4 left, before any
        // fill_response, then an IOC_CANCELLED ending the remainder.
        Step::Encode(place(4, false, Tif::Ioc), 7),
        ours(
            4,
            ORDERS[4],
            &[
                ("status", Some(&status("IOC_PARTIALLY_FILLED"))),
                ("quantity_remaining", Some("0.4")),
                ("time_in_force", ioc),
            ],
        ),
        ours(
            4,
            ORDERS[4],
            &[
                ("status", Some(&ioc_cancelled)),
                ("quantity_remaining", Some("0.4")),
                ("time_in_force", ioc),
            ],
        ),
    ]);
    let at = STARTED;
    let (codec, outs, _) = run_twice_on(&table(), supervised, &steps);
    // The first place: Provisional, Final on its position, then the venue's cancel alone.
    assert!(answers(&outs[at + 1], 3, accepted(AckLevel::Provisional)));
    assert!(answers(&outs[at + 2], 3, accepted(AckLevel::Final)));
    let gone = update(&outs[at + 3]);
    assert_eq!(
        outs[at + 3].events.len(),
        1,
        "no outcome: {:?}",
        outs[at + 3]
    );
    assert_eq!(gone.state, VenueOrderState::Canceled(CancelReason::Venue));
    assert_eq!(gone.cid, Some(CidMatch::Ours(cids()[0])));
    assert_eq!(gone.cum_filled, Lots::ZERO);
    // The second: Provisional, then Final on the CANCELLED stating a part filled (0162 item 2),
    // its update filled nothing.
    assert!(answers(&outs[at + 5], 4, accepted(AckLevel::Provisional)));
    assert!(answers(&outs[at + 6], 4, accepted(AckLevel::Final)));
    let part = update(&outs[at + 6]);
    assert_eq!(part.state, VenueOrderState::Canceled(CancelReason::Venue));
    assert_eq!(part.cum_filled, Lots::ZERO);
    // The IOC: Final, its update filled nothing.
    assert!(answers(&outs[at + 8], 5, accepted(AckLevel::Final)));
    let ioc = update(&outs[at + 8]);
    assert_eq!(ioc.state, VenueOrderState::Canceled(CancelReason::Unfilled));
    assert_eq!(ioc.cum_filled, Lots::ZERO);
    // The fence stops at the cancels: a FILLED and an IOC_PARTIALLY_FILLED stating a part, each
    // its place's Final, carry quantity less quantity_remaining (0.70 and 0.60 in lots of
    // 0.01), and the CANCELLED and IOC_CANCELLED ending each remainder carry 0, which fbc-oms's
    // larger part leaves at the stated one.
    let lots = |n| Lots::new(n).unwrap();
    for (step, rpc, filled) in [(at + 10, 6, lots(70)), (at + 13, 7, lots(60))] {
        assert!(
            answers(&outs[step], rpc, accepted(AckLevel::Final)),
            "step {step}"
        );
        let stated = update(&outs[step]);
        assert_eq!(stated.state, VenueOrderState::Open, "step {step}");
        assert_eq!(stated.cum_filled, filled, "step {step}");
    }
    for (step, reason) in [
        (at + 11, CancelReason::Venue),
        (at + 14, CancelReason::Unfilled),
    ] {
        let ended = update(&outs[step]);
        assert_eq!(outs[step].events.len(), 1, "no outcome: {:?}", outs[step]);
        assert_eq!(
            ended.state,
            VenueOrderState::Canceled(reason),
            "step {step}"
        );
        assert_eq!(ended.cum_filled, Lots::ZERO, "step {step}");
    }
    let counts = codec.counts();
    assert_eq!(counts.places_refused, 0);
    // Both ended with the part stated and no fill heard: owing (decision 0164 item 3).
    assert_eq!(counts.orders_owing, 2);

    // With no probe mode the same frames state quantity less quantity_remaining: 1.00, 0.60,
    // 0.50, 0.70 and 0.60 in lots of 0.01; and nothing else differs, the counts included.
    // `production_reconnecting` keeps the fence (decision 0175 item 5), and all else of it.
    let (_, mut again, _) = run_twice_on(&table(), reconnecting, &steps);
    take_balances(&mut again, 4);
    assert_eq!(again, outs);
    let (plain_codec, plain, _) = run_twice_on(&table(), unprobed, &steps);
    for (step, filled) in [
        (at + 3, lots(100)),
        (at + 6, lots(60)),
        (at + 8, lots(50)),
        (at + 11, lots(70)),
        (at + 14, lots(60)),
    ] {
        assert_eq!(update(&plain[step]).cum_filled, filled, "step {step}");
    }
    assert_eq!(plain_codec.counts(), counts);
    let fenced: Vec<Out> = plain
        .into_iter()
        .map(|mut out| {
            for (_, e) in out.events.iter_mut() {
                if let ExecEvent::Order(u) = e
                    && matches!(u.state, VenueOrderState::Canceled(_))
                {
                    u.cum_filled = Lots::ZERO;
                }
            }
            out
        })
        .collect();
    assert_eq!(fenced, outs);
}

// ----- A refused quote (FBC-e0mj) -----

/// Builds one mode's codec.
type Make = fn() -> QfexExec;

/// The codec of each mode that decodes QFEX's order responses and places, by its name.
const DECODING: [(&str, Make); 5] = [
    ("production_supervised", supervised),
    ("production_reconnecting", reconnecting),
    ("no probe mode", unprobed),
    ("preprod_probe", preprod),
    ("production_probe's place stages", place_stages),
];

/// The one mode that decodes QFEX's order responses and places nothing, by its name.
const UNPLACED: (&str, Make) = ("production_probe with no place key", unplaced);

/// The statuses FBC-e0mj maps, in the enums page's order, each with its kind: the refusals of a
/// new order that page describes since FBC-jdj7 read it.
const NEWLY_MAPPED: [(&str, RejectKind); 16] = [
    ("PRICE_LESS_THAN_MIN_PRICE", RejectKind::InvalidPrice),
    ("PRICE_GREATER_THAN_MAX_PRICE", RejectKind::InvalidPrice),
    (
        "INVALID_TICK_SIZE_PRECISION_PRICE",
        RejectKind::InvalidPrice,
    ),
    (
        "INVALID_TICK_SIZE_PRECISION_QUANTITY",
        RejectKind::InvalidQty,
    ),
    ("QUANTITY_LESS_THAN_MIN_QUANTITY", RejectKind::InvalidQty),
    ("QUANTITY_GREATER_THAN_MAX_QUANTITY", RejectKind::InvalidQty),
    (
        "REJECTED_GREATER_THAN_MAX_PRICE_BAND",
        RejectKind::InvalidPrice,
    ),
    (
        "REJECTED_LESS_THAN_MIN_PRICE_BAND",
        RejectKind::InvalidPrice,
    ),
    ("REJECTED_WOULD_BREACH_MAX_POSITION", RejectKind::Other),
    ("REJECTED_WOULD_BREACH_MAX_NOTIONAL", RejectKind::Other),
    ("USER_IN_LIQUIDATION", RejectKind::Other),
    ("INVALID_TAKE_PROFIT_PRICE", RejectKind::Other),
    ("INVALID_STOP_LOSS_PRICE", RejectKind::Other),
    ("REJECTED_TOO_MANY_OPEN_ORDERS", RejectKind::Other),
    ("REJECTED_OPEN_INTEREST_LIMIT", RejectKind::Other),
    ("REJECTED_TOTAL_OPEN_INTEREST_LIMIT", RejectKind::Other),
];

/// Statuses QFEX's pages list that the codec maps to nothing (decision 0132 item 8): one that
/// answers a request naming an order, one that ends an order, `MODIFIED`, which QFEX also sends
/// unasked for a resting order it makes reduce-only, two that refuse a modify, and one the enums
/// page does not describe.
const STILL_UNMAPPED: [&str; 6] = [
    "NOT_FOUND",
    "CANCELLED_STP",
    "MODIFIED",
    "CANNOT_MODIFY_ALO_WOULD_CROSS",
    "REJECTED_MUST_CHANGE_VALUE_MODIFY",
    "EXPIRED",
];

/// The instrument's smallest order as a frame states its size: what every mode here places.
const LEAST: &str = "0.01";

/// [`table`] with [`place`]'s 1.00 as the smallest order, the one size the place stages take.
fn whole() -> SpecTable {
    let mut specs = SpecTable::new();
    specs.insert(InstrumentSpec {
        min_size: Lots::new(100).unwrap(),
        ..setup::spec()
    });
    specs
}

/// A `FILLED` of our `n`th post-only order: `traded` of it in this trade, `left` of it resting.
fn filled(n: usize, traded: &str, left: &str) -> Step {
    ours(
        n,
        ORDERS[n],
        &[
            ("type", Some(r#""ALO""#)),
            ("status", Some(r#""FILLED""#)),
            ("quantity", Some(traded)),
            ("quantity_remaining", Some(left)),
            (
                "trade_id",
                Some(r#""77777777-7777-4777-8777-777777777777""#),
            ),
        ],
    )
}

/// Decision 0176: on a fill QFEX's `quantity` is the trade's and its `quantity_remaining` the
/// order's, as production sent each partial fill of a resting order in the owner's journals. The
/// update of an order we placed states our quantity and the part of it filled so far, whatever
/// the trade's size beside what is left, to the fill that ends it or the `CANCELLED` that does,
/// in every mode that decodes and places. One leaving more than we placed is a decode error, the
/// epoch open.
#[test]
fn a_partial_fill_states_the_orders_quantity_and_the_part_of_it_filled_so_far() {
    let alo = Some(r#""ALO""#);
    let status = |s: &str| quoted(s);
    let mut steps = started();
    steps.extend([
        // 1.00 placed: 0.20 trades, less than is left of it, then 0.50, then the last 0.30.
        Step::Encode(place(0, true, Tif::Gtc), 3),
        ours(0, ORDERS[0], &[("type", alo)]),
        filled(0, "0.2", "0.8"),
        filled(0, "0.5", "0.3"),
        filled(0, "0.3", "0"),
        // 1.00 placed: 0.60 trades, more than is left; one frame leaves more than was placed;
        // then the rest is cancelled, which names the order's quantity again.
        Step::Encode(place(1, true, Tif::Gtc), 4),
        ours(1, ORDERS[1], &[("type", alo)]),
        filled(1, "0.6", "0.4"),
        filled(1, "0.2", "1.2"),
        ours(
            1,
            ORDERS[1],
            &[
                ("type", alo),
                ("status", Some(&status("CANCELLED"))),
                ("quantity_remaining", Some("0.4")),
            ],
        ),
        // An IOC_PARTIALLY_FILLED of 0.20 stating nothing left: never more than its trade.
        Step::Encode(place(2, false, Tif::Ioc), 5),
        ours(
            2,
            ORDERS[2],
            &[
                ("status", Some(&status("IOC_PARTIALLY_FILLED"))),
                ("quantity", Some("0.2")),
                ("quantity_remaining", Some("0")),
            ],
        ),
    ]);
    let lots = |n| Lots::new(n).unwrap();
    let (open, full) = (VenueOrderState::Open, VenueOrderState::Filled);
    for (mode, make) in DECODING {
        let (_, outs, _) = run_twice_on(&whole(), make, &steps);
        let at = STARTED;
        for (step, state, cum) in [
            (at + 2, &open, 20),
            (at + 3, &open, 70),
            (at + 4, &full, 100),
            (at + 7, &open, 60),
            (at + 11, &full, 20),
        ] {
            let stated = update(&outs[step]);
            assert_eq!(&stated.state, state, "{mode}, step {step}");
            assert_eq!(stated.cum_filled, lots(cum), "{mode}, step {step}");
            assert_eq!(stated.qty, Some(lots(100)), "{mode}, step {step}");
        }
        assert!(outs[at + 8].result.is_err(), "{mode}: {:?}", outs[at + 8]);
        assert!(outs[at + 8].events.is_empty() && outs[at + 8].effects.is_empty());
        let gone = update(&outs[at + 9]);
        assert_eq!(gone.state, VenueOrderState::Canceled(CancelReason::Venue));
        assert_eq!(gone.qty, Some(lots(100)), "{mode}");
    }
}

/// Decisions 0164 item 3, 0173 item 3 and 0176: an order is owing by the part of it filled, not
/// by a trade's size. Of 1.00 placed, 0.30 trades and then 0.20, the second `fill_response`
/// unheard as the rest is `CANCELLED`: 0.50 filled and 0.30 heard, so it goes owing, though no
/// trade was larger than what was heard. While it is owing a `FILLED` naming it is still read off
/// it, held as ended; the missing `fill_response` releases it, and the same frame then states
/// only its trade. In every mode that decodes and places, within the one epoch.
#[test]
fn an_order_is_owing_by_the_part_of_it_filled_until_its_missing_fill_comes() {
    let heard = |trade: u8, quantity: &str| {
        Step::Frame(fill_frame(&[
            ("symbol", Some(XMPL)),
            ("order_id", Some(&quoted(ORDERS[0]))),
            ("client_order_id", Some(&quoted(&wire_cid(0)))),
            ("side", Some(r#""BUY""#)),
            ("price", Some("200.5")),
            ("quantity", Some(quantity)),
            (
                "trade_id",
                Some(&quoted(&format!(
                    "77777777-7777-4777-8777-7777777777{trade:02x}"
                ))),
            ),
        ]))
    };
    let mut steps = started();
    steps.extend([
        Step::Encode(place(0, true, Tif::Gtc), 3),
        ours(0, ORDERS[0], &[("type", Some(r#""ALO""#))]),
        filled(0, "0.3", "0.7"),
        heard(1, "0.3"),
        filled(0, "0.2", "0.5"),
        ours(
            0,
            ORDERS[0],
            &[
                ("type", Some(r#""ALO""#)),
                ("status", Some(r#""CANCELLED""#)),
                ("quantity_remaining", Some("0.5")),
            ],
        ),
        filled(0, "0.2", "0.5"),
        heard(2, "0.2"),
        filled(0, "0.2", "0.5"),
    ]);
    let lots = |n| Lots::new(n).unwrap();
    for (mode, make) in DECODING {
        let (codec, outs, _) = run_twice_on(&whole(), make, &steps);
        let outs = &outs[STARTED..];
        let gone = &update(&outs[5]).state;
        assert_eq!(*gone, VenueOrderState::Canceled(CancelReason::Venue));
        assert_eq!(codec.counts().orders_owing, 1, "{mode}");
        let held = update(&outs[6]);
        assert_eq!(
            (held.qty, held.cum_filled),
            (Some(lots(100)), lots(50)),
            "{mode}"
        );
        let released = update(&outs[8]);
        assert_eq!(
            (released.qty, released.cum_filled),
            (None, lots(20)),
            "{mode}"
        );
    }
}

/// Our `n`th post-only GTC, of the instrument's minimum size.
fn quote(n: usize) -> VenueCommand {
    let VenueCommand::Place(order) = place(n, true, Tif::Gtc) else {
        panic!("a place");
    };
    VenueCommand::Place(NewOrder {
        qty: setup::spec().min_size,
        ..order
    })
}

/// [`ours`] for [`quote`], under `status` with nothing of it filled.
fn quote_response(n: usize, status: &str) -> Step {
    ours(
        n,
        ORDERS[n],
        &[
            ("type", Some(r#""ALO""#)),
            ("status", Some(&quoted(status))),
            ("quantity", Some(LEAST)),
            ("quantity_remaining", Some(LEAST)),
        ],
    )
}

/// `status` as fbc-core carries a refusal of `kind`.
fn reject(status: &str, kind: RejectKind) -> Reject {
    Reject {
        kind,
        venue_code: Some(status.into()),
        raw: status.into(),
    }
}

/// Whether `out` encoded one frame and nothing else: a command sent, so the epoch is open.
fn sent_one(out: &Out) -> bool {
    out.result.is_ok() && matches!(out.effects.as_slice(), [Effect::Send { stream: TRADE, .. }])
}

/// Decision 0132 item 8, in every mode that decodes: each status of [`NEWLY_MAPPED`] rejects the
/// place in flight it echoes with its kind and the status as its code, and, after a place's
/// `ACK`, refuses the place with the same two; neither is a decode error or asks to reconnect,
/// and the next place is sent. Each run is journaled and replayed.
#[test]
fn each_newly_mapped_refusal_rejects_its_place_before_and_after_an_ack_in_every_mode() {
    for (mode, make) in DECODING {
        for (status, kind) in NEWLY_MAPPED {
            let say = format!("{status} under {mode}");
            let mut steps = started();
            steps.extend([
                Step::Encode(quote(0), 3),
                quote_response(0, status),
                Step::Encode(quote(1), 4),
                quote_response(1, "ACK"),
                quote_response(1, status),
                Step::Encode(quote(2), 5),
            ]);
            let (codec, outs, _) = run_twice_on(&table(), make, &steps);
            let outs = &outs[STARTED..];
            assert!(sent_one(&outs[0]), "{say}: {:?}", outs[0]);
            let rejected = ExecEvent::Outcome {
                rpc: RpcId(3),
                item: Some(ItemRef {
                    idx: 0,
                    cid: Some(cids()[0]),
                    vid: None,
                }),
                outcome: SubmitOutcome::Rejected(reject(status, kind)),
            };
            assert_eq!(outs[1], Out::events(vec![rejected]), "{say}");
            assert!(sent_one(&outs[2]), "{say}: {:?}", outs[2]);
            assert!(
                answers(&outs[3], 4, accepted(AckLevel::Provisional)),
                "{say}: {:?}",
                outs[3]
            );
            let refusal = ExecEvent::AsyncReject {
                target: OrderRef::Both(cids()[1], venue_id(ORDERS[1])),
                op: OpKind::Place,
                reject: reject(status, kind),
            };
            assert_eq!(outs[4], Out::events(vec![refusal]), "{say}");
            assert!(sent_one(&outs[5]), "{say}: {:?}", outs[5]);
            let counts = codec.counts();
            assert_eq!(
                (
                    counts.unmapped_statuses,
                    counts.places_rejected,
                    counts.places_refused,
                    counts.rejects_unmatched,
                ),
                (0, 1, 1, 0),
                "{say}"
            );
        }
    }
}

/// Decision 0132 item 8, in every mode that decodes: each status of [`STILL_UNMAPPED`] echoing a
/// place is a decode error, counted, that pushes nothing and keeps the epoch open, before the
/// place's `ACK`, when the place ends `Unknown` at its deadline, and after it.
#[test]
fn a_status_still_unmapped_settles_no_place_in_any_mode() {
    let undecoded = Out {
        result: Err(format!(
            "{:?}",
            DecodeError::Malformed("unmapped QFEX order status")
        )),
        ..Out::quiet()
    };
    for (mode, make) in DECODING {
        for status in STILL_UNMAPPED {
            let say = format!("{status} under {mode}");
            let mut steps = started();
            steps.extend([
                Step::Encode(quote(0), 3),
                quote_response(0, status),
                Step::Deadline(3),
                Step::Encode(quote(1), 4),
                quote_response(1, "ACK"),
                quote_response(1, status),
                Step::Encode(quote(2), 5),
            ]);
            let (codec, outs, _) = run_twice_on(&table(), make, &steps);
            let outs = &outs[STARTED..];
            assert_eq!(outs[1], undecoded, "{say}");
            assert_eq!(outs[2], Out::events(vec![unknown(3)]), "{say}");
            assert!(
                answers(&outs[4], 4, accepted(AckLevel::Provisional)),
                "{say}: {:?}",
                outs[4]
            );
            assert_eq!(outs[5], undecoded, "{say}");
            assert!(sent_one(&outs[6]), "{say}: {:?}", outs[6]);
            let counts = codec.counts();
            assert_eq!(
                (
                    counts.unmapped_statuses,
                    counts.places_rejected,
                    counts.places_refused
                ),
                (2, 0, 0),
                "{say}"
            );
        }
    }
}

// ----- A refusal that answers no place (FBC-valg) -----

/// A second symbol [`two_held`] holds, made up.
const OTHER: &str = "QMPL-USD";

/// [`table`] with [`OTHER`] beside `XMPL-USD`.
fn two_held() -> SpecTable {
    let mut specs = table();
    specs.insert(spec_for(OTHER, InstrumentId::new(8)));
    specs
}

/// An `order_response` of `status` with `names`, the JSON of the members naming its order, and
/// nothing else: what the codec reads of a refusal.
fn refusal_of(status: &str, names: &str) -> Step {
    Step::Frame(format!(
        r#"{{"order_response":{{{names}"status":"{status}"}}}}"#
    ))
}

/// What the consumer hears of a refusal that answers no place: `status` as an error no request
/// carries, and nothing else.
fn told(status: &str, kind: RejectKind) -> ExecEvent {
    ExecEvent::UncorrelatedError(reject(status, kind))
}

/// Decisions 0132 item 8 and 0162 item 3, in every mode that decodes and places: each status the
/// codec maps as a refusal, naming a place it has refused already, or echoing another client id of
/// ours, another symbol the table holds, or no order at all, is pushed as one `UncorrelatedError`
/// with its kind and the status as its code, and counted. It is no outcome, no asynchronous
/// reject, no order update, no decode error and no end of the epoch, on which the next place is
/// sent. On a symbol the spec table does not hold it is counted and pushes nothing (decision 0147
/// item 2). `RATE_LIMITED` is a hold alone (0126). The place itself is refused by the first that
/// names it exactly, though its instrument's position made it final (decision 0177 item 3). Each
/// run is journaled and replayed.
#[test]
fn a_refusal_that_answers_no_place_is_told_as_an_uncorrelated_error_in_every_mode() {
    let cid = |n: usize| quoted(&wire_cid(n));
    for (mode, make) in DECODING {
        for (status, kind) in REJECTS {
            let say = format!("{status} under {mode}");
            let mut steps = started();
            steps.extend([
                Step::Encode(quote(0), 3),
                quote_response(0, "ACK"),
                // Not this place's, awaiting its second phase: another client id, another
                // symbol, none.
                refusal_of(
                    status,
                    &format!(r#""client_order_id":{},"symbol":{XMPL},"#, cid(1)),
                ),
                refusal_of(
                    status,
                    &format!(r#""client_order_id":{},"symbol":"{OTHER}","#, cid(0)),
                ),
                refusal_of(status, ""),
                // On a symbol the table does not hold.
                refusal_of(
                    status,
                    &format!(r#""client_order_id":{},"symbol":{UNHELD},"#, cid(0)),
                ),
                Step::Frame(position_frame(&[
                    ("symbol", Some(XMPL)),
                    ("position", Some("0")),
                ])),
                // This place's exactly, once its position made it final, then again.
                quote_response(0, status),
                quote_response(0, status),
                quote_response(0, "RATE_LIMITED"),
                Step::Encode(quote(1), 4),
            ]);
            let (codec, outs, _) = run_twice_on(&two_held(), make, &steps);
            let outs = &outs[STARTED..];
            assert!(sent_one(&outs[0]), "{say}: {:?}", outs[0]);
            assert!(
                answers(&outs[1], 3, accepted(AckLevel::Provisional)),
                "{say}: {:?}",
                outs[1]
            );
            for (at, names) in [
                (2, "another client id"),
                (3, "another held symbol"),
                (4, "no order"),
                (8, "a place refused already"),
            ] {
                let want = Out::events(vec![told(status, kind)]);
                assert_eq!(outs[at], want, "{say}, naming {names}");
            }
            assert_eq!(outs[5], Out::quiet(), "{say}, on a symbol not held");
            assert!(
                answers(&outs[6], 3, accepted(AckLevel::Final)),
                "{say}: {:?}",
                outs[6]
            );
            let refusal = ExecEvent::AsyncReject {
                target: OrderRef::Both(cids()[0], venue_id(ORDERS[0])),
                op: OpKind::Place,
                reject: reject(status, kind),
            };
            assert_eq!(outs[7], Out::events(vec![refusal]), "{say}, made final");
            assert_eq!(outs[9], held(None), "{say}");
            assert!(sent_one(&outs[10]), "{say}: {:?}", outs[10]);
            let counts = codec.counts();
            assert_eq!(
                (
                    counts.rejects_unmatched,
                    counts.places_rejected,
                    counts.places_refused,
                    counts.places_final,
                    counts.unmapped_statuses,
                    counts.unheld,
                ),
                (5, 0, 1, 1, 0, 0),
                "{say}"
            );
        }
    }
}

/// The same under [`UNPLACED`], with no place of ours to answer: each status naming a client id of
/// ours, another symbol the table holds or no order is told and counted, and one on a symbol it
/// does not hold is counted alone, with no decode error and the epoch open for a cancel. Each run
/// is journaled and replayed.
#[test]
fn a_refusal_is_told_too_in_the_mode_that_decodes_and_places_nothing() {
    let (mode, make) = UNPLACED;
    let cid = quoted(&wire_cid(0));
    let on = |symbol: &str| format!(r#""client_order_id":{cid},"symbol":{symbol},"#);
    for (status, kind) in REJECTS {
        let say = format!("{status} under {mode}");
        let mut steps = started();
        steps.extend([
            Step::Encode(quote(0), 3),
            refusal_of(status, &on(XMPL)),
            refusal_of(status, &on(&quoted(OTHER))),
            refusal_of(status, ""),
            refusal_of(status, &on(UNHELD)),
            Step::Encode(cancel(ORDERS[0]), 4),
        ]);
        let (codec, outs, _) = run_twice_on(&two_held(), make, &steps);
        let outs = &outs[STARTED..];
        assert_eq!(outs[0], refused(NotSentReason::Unsupported), "{say}");
        let want = Out::events(vec![told(status, kind)]);
        assert_eq!(outs[1..4], [want.clone(), want.clone(), want], "{say}");
        assert_eq!(outs[4], Out::quiet(), "{say}, on a symbol not held");
        assert!(sent_one(&outs[5]), "{say}: {:?}", outs[5]);
        let counts = codec.counts();
        assert_eq!(
            (counts.rejects_unmatched, counts.unmapped_statuses),
            (4, 0),
            "{say}"
        );
    }
}

/// A refusal read before QFEX has confirmed the last private channel, in every mode that
/// decodes: counted as it comes, and pushed once the stream is authenticated, right after the
/// event that says so and in the order heard, since a consumer reads an error before that event
/// as a refused login (fbc-live's link does). An epoch that ends before it is authenticated takes
/// what it held with it, counted alone. Each run is journaled and replayed.
#[test]
fn a_refusal_before_the_stream_is_authenticated_is_told_right_after_it_is() {
    let refusal = |status| refusal_of(status, &format!(r#""symbol":{XMPL},"#));
    let confirmed = |at: usize| Step::Frame(confirm(CHANNELS[at]));
    let opening = |n| {
        [
            Step::Open(n),
            Step::frame(AUTHENTICATED),
            confirmed(0),
            refusal("REJECTED"),
        ]
    };
    for (mode, make) in DECODING.into_iter().chain([UNPLACED]) {
        let mut steps = opening(1).to_vec();
        steps.extend([
            confirmed(1),
            refusal("FAILED_MARGIN_CHECK"),
            confirmed(2),
            refusal("INVALID_PRICE"),
            confirmed(2),
        ]);
        let (codec, mut outs, _) = run_twice_on(&table(), make, &steps);
        if mode == "production_reconnecting" {
            take_balances(&mut outs, 6);
        }
        let held_back = [Out::quiet(), Out::quiet(), Out::quiet()];
        assert_eq!(
            outs[3..6],
            held_back,
            "{mode}: nothing until it is authenticated"
        );
        let after = Out::events(vec![
            authenticated(),
            told("REJECTED", RejectKind::Other),
            told("FAILED_MARGIN_CHECK", RejectKind::Margin),
        ]);
        assert_eq!(outs[6], after, "{mode}");
        let at_once = Out::events(vec![told("INVALID_PRICE", RejectKind::InvalidPrice)]);
        assert_eq!(outs[7], at_once, "{mode}");
        assert_eq!(outs[8], Out::quiet(), "{mode}: told once");
        assert_eq!(codec.counts().rejects_unmatched, 3, "{mode}");

        // The epoch ends first. production_supervised serves one epoch (decision 0166 item 4
        // (a)), so nothing tells it there; in the other modes the next one tells its own alone.
        let mut steps = opening(1).to_vec();
        steps.extend(epoch(2));
        let (codec, outs, _) = run_twice_on(&table(), make, &steps);
        let events: Vec<&ExecEvent> = outs
            .iter()
            .flat_map(|o| &o.events)
            .map(|(_, e)| e)
            .collect();
        match mode {
            PRODUCTION_SUPERVISED => assert!(events.is_empty(), "{mode}: {events:?}"),
            _ => assert_eq!(events, [&authenticated()], "{mode}"),
        }
        assert_eq!(codec.counts().rejects_unmatched, 1, "{mode}");
    }
}

// ----- Against the conformance stub -----

/// What the stub's venue remembers: each order it accepted, by its venue id, and how many
/// places, cancels and requests it heard, one of its own making counted among the requests, since
/// QFEX gives each a `request_id` of its own (decision 0177); and the status it refuses its first
/// place with, if any, or names that place with, twice, once it has acknowledged it and sent its
/// position (`refuses_late`), or sends before the last private channel is confirmed, naming no
/// order (`refuses_early`); for a venue that rests every place, leaves its first cancel
/// unanswered and answers a `get_order`, what that answer says is left of the order (`queried`);
/// and whether it ends orders as decision 0177 says QFEX does (`ends`), or fills a part of each
/// place in two trades, as decision 0176 says QFEX states them (`parts`).
#[derive(Default)]
struct Book {
    /// What it answers the `balances` subscription with, in place of what QFEX's pages say: the
    /// confirmation and a balance at once, all zeros while none is cached
    /// ([`NO_BALANCE_CACHED`]).
    balance: Option<Vec<String>>,
    orders: HashMap<String, Value>,
    adds: u64,
    cancels: u64,
    requests: u64,
    queried: Option<&'static str>,
    refuses: Option<&'static str>,
    refuses_late: Option<&'static str>,
    refuses_early: Option<&'static str>,
    ends: bool,
    parts: bool,
}

/// The "default zero-valued object" QFEX's trade AsyncAPI says the first `balance_response` is
/// when no balance is cached.
const NO_BALANCE_CACHED: &str = r#"{"balance_response":{"id":"","user_id":"","deposit":0,"realised_pnl":0,"order_margin":0,"position_margin":0,"unrealised_pnl":0,"net_funding":0,"available_balance":0,"referral_rewards":0,"builder_rewards":0,"fees":0}}"#;

/// An `order_response` of `params`, an `add_order`'s, under `vid` and `status`, with
/// `remaining` left, answering the venue's `request`th request, in the members the place stages
/// captured (`setup::order_response`'s).
fn order_response(
    params: &Value,
    vid: &str,
    status: &str,
    remaining: &str,
    request: u64,
) -> String {
    format!(
        concat!(
            r#"{{"order_response":{{"request_id":"0000ffff-0000-4000-8000-{request:012x}","#,
            r#""order_margin":0,"account_order_margin":0,"order_id":"{vid}","symbol":{symbol},"#,
            r#""status":"{status}","quantity":{quantity},"price":{price},"take_profit":0,"#,
            r#""stop_loss":0,"side":{side},"type":{kind},"time_in_force":{tif},"#,
            r#""user_id":"0000ffff-0000-4000-8000-00000000a11c","client_order_id":{cid},"#,
            r#""quantity_remaining":{remaining},"update_time":1760000000.5,"trade_id":null,"#,
            r#""reduce_only":false,"order_origin":"PORT"}}}}"#,
        ),
        request = request,
        vid = vid,
        symbol = params["symbol"],
        status = status,
        quantity = params["quantity"],
        price = params["price"],
        side = params["side"],
        kind = params["order_type"],
        tif = params["order_time_in_force"],
        cid = params["client_order_id"],
        remaining = remaining,
    )
}

/// A `position_response` of `symbol` at `position` with `open` orders open.
fn position_response(symbol: &Value, position: &str, open: u32) -> String {
    format!(
        concat!(
            r#"{{"position_response":{{"id":"0000ffff-0000-4000-8000-0000000000d1","#,
            r#""symbol":{symbol},"position":{position},"margin_alloc":0,"realised_pnl":0,"#,
            r#""unrealised_pnl":0,"net_funding":0,"open_orders":{open},"open_quantity":0,"#,
            r#""leverage":0,"margin":0,"maintenance_margin":0,"average_price":0,"#,
            r#""margin_mode":"cross"}}}}"#,
        ),
        symbol = symbol,
        position = position,
        open = open,
    )
}

/// The `fill_response` of `params`'s whole quantity, under `vid`, as a maker's.
fn fill_response(params: &Value, vid: &str) -> String {
    format!(
        concat!(
            r#"{{"fill_response":{{"trade_id":"77777777-7777-4777-8777-777777777777","#,
            r#""user_id":"0000ffff-0000-4000-8000-00000000a11c","symbol":{symbol},"#,
            r#""price":{price},"quantity":{quantity},"side":{side},"aggressor_side":"SELL","#,
            r#""order_id":"{vid}","fee":0,"order_type":{kind},"tif":{tif},"#,
            r#""order_price":{price},"client_order_id":{cid},"remaining_quantity":0,"#,
            r#""take_profit":0,"stop_loss":0,"execution_type":"NEW","#,
            r#""timestamp":1760000001.5,"realised_pnl":0}}}}"#,
        ),
        symbol = params["symbol"],
        price = params["price"],
        quantity = params["quantity"],
        side = params["side"],
        vid = vid,
        kind = params["order_type"],
        tif = params["order_time_in_force"],
        cid = params["client_order_id"],
    )
}

impl Book {
    /// The next request's id.
    fn request(&mut self) -> u64 {
        self.requests += 1;
        self.requests
    }

    /// An `add_order`: the first filled whole as a maker; the second cancelled by the venue
    /// with nothing left stated; any later one acknowledged and resting. Each with the
    /// position frames QFEX sent after each order's changes in the place stages' captures. A
    /// venue that refuses answers its first place with that status alone, since no capture
    /// shows what follows a refusal, and rests every later one on a flat account. One that
    /// `ends` orders rests the first, refuses the second as a crossing post-only, another
    /// order's position between, and cancels the third by itself right after its `ACK`. One that
    /// fills in `parts` trades 0.30 and then 0.20 of each place, of 1.00, and rests the 0.50 left.
    fn add(&mut self, params: &Value) -> Responded {
        self.adds += 1;
        let (id, own) = (self.request(), self.request());
        let vid = format!("{:08x}-5eed-4000-8000-{:012x}", self.adds, self.adds);
        let (symbol, qty) = (&params["symbol"], params["quantity"].to_string());
        if let (Some(status), 1) = (self.refuses, self.adds) {
            return Ok(vec![Frame::text(order_response(
                params, &vid, status, &qty, id,
            ))]);
        }
        self.orders.insert(vid.clone(), params.clone());
        let ack = order_response(params, &vid, "ACK", &qty, id);
        let cancelled = |left: &str, by| order_response(params, &vid, "CANCELLED", left, by);
        let part = |traded: f64, left: &str, by| {
            let mut trade = params.clone();
            trade["quantity"] = traded.into();
            order_response(&trade, &vid, "FILLED", left, by)
        };
        let frames = match (self.refuses_late, self.adds) {
            _ if self.parts => vec![ack, part(0.3, "0.7", own), part(0.2, "0.5", own)],
            (Some(status), _) => vec![
                ack,
                position_response(symbol, "0", 1),
                order_response(params, &vid, status, &qty, id),
                order_response(params, &vid, status, &qty, id),
            ],
            (_, 2) if self.ends => vec![
                ack,
                position_response(symbol, "0", 1),
                cancelled(&qty, id),
                position_response(symbol, "0", 1),
            ],
            (_, 3) if self.ends => {
                vec![ack, cancelled(&qty, own), position_response(symbol, "0", 1)]
            }
            _ if self.refuses.is_some() || self.queried.is_some() || self.ends => {
                vec![ack, position_response(symbol, "0", 1)]
            }
            (_, 1) => vec![
                ack,
                position_response(symbol, "0", 1),
                fill_response(params, &vid),
                order_response(params, &vid, "FILLED", "0", own),
                position_response(symbol, &qty, 0),
            ],
            (_, 2) => vec![
                ack,
                position_response(symbol, "0.02", 1),
                cancelled("0", own),
                position_response(symbol, "0.02", 0),
            ],
            _ => vec![ack, position_response(symbol, "0.02", 1)],
        };
        Ok(frames.into_iter().map(Frame::text).collect())
    }

    /// A `get_order` by venue id: the order as QFEX's get_order page and trade AsyncAPI give the
    /// answer, an `order_response`'s members in an envelope of its own. No capture shows one.
    fn get(&self, params: &Value) -> Responded {
        let left = self
            .queried
            .ok_or("a get_order this venue does not answer")?;
        let vid = params["order_id"].as_str().ok_or("no order_id")?;
        let order = self.orders.get(vid).ok_or(format!("no order {vid}"))?;
        let answer = order_response(order, vid, "ACK", left, 0);
        Ok(vec![Frame::text(answer.replacen(
            "order_response",
            "get_order_response",
            1,
        ))])
    }

    /// A `cancel_order` by venue id: the order cancelled with all of it left, on a flat account
    /// where no place filled; nothing for the first one a venue that is queried hears. One that
    /// `ends` orders answers its first two together, as QFEX answers a pair naming one order: one
    /// `CANCELLED`, then one `NO_SUCH_ORDER`.
    fn cancel(&mut self, params: &Value) -> Responded {
        self.cancels += 1;
        let id = self.request();
        let vid = params["order_id"].as_str().ok_or("no order_id")?;
        let order = self.orders.get(vid).ok_or(format!("no order {vid}"))?;
        if (self.queried.is_some() || self.ends) && self.cancels == 1 {
            return Ok(Vec::new());
        }
        let qty = order["quantity"].to_string();
        let held = if self.refuses_late.is_some() || self.queried.is_some() || self.ends {
            "0"
        } else {
            "0.02"
        };
        let mut frames = vec![
            Frame::text(order_response(order, vid, "CANCELLED", &qty, id)),
            Frame::text(position_response(&order["symbol"], held, 0)),
        ];
        if self.ends {
            let id = self.request();
            frames.push(Frame::text(format!(
                r#"{{"order_response":{{"request_id":"0000ffff-0000-4000-8000-{id:012x}","order_id":"{vid}","status":"NO_SUCH_ORDER"}}}}"#
            )));
        }
        Ok(frames)
    }
}

/// One connection's answers, by each frame's `type`: the authentication, each subscription's
/// confirmation, the arm's ack echoing it, `page` for every `get_user_orders`, and each place
/// and cancel as the [`Book`] answers it.
fn responder(page: String, book: Arc<Mutex<Book>>) -> Responder {
    Responder::new(move |frame| {
        let Frame::Text(text) = frame else {
            return Err("a binary frame from the client".into());
        };
        let req: Value = serde_json::from_str(text).map_err(|e| e.to_string())?;
        let mut book = book.lock().unwrap_or_else(|e| e.into_inner());
        match req["type"].as_str().unwrap_or("") {
            "auth" => Ok(vec![Frame::text(AUTHENTICATED)]),
            "subscribe" => {
                let channel = req["params"]["channels"][0].as_str().ok_or("no channel")?;
                if channel == "balances" {
                    let documented = || vec![confirm(channel), NO_BALANCE_CACHED.to_owned()];
                    let answer = book.balance.clone().unwrap_or_else(documented);
                    return Ok(answer.into_iter().map(Frame::text).collect());
                }
                let mut frames = vec![Frame::text(confirm(channel))];
                if let (Some(status), "order_responses") = (book.refuses_early, channel) {
                    let refusal =
                        format!(r#"{{"order_response":{{"symbol":{XMPL},"status":"{status}"}}}}"#);
                    frames.push(Frame::text(refusal));
                }
                Ok(frames)
            }
            "cancel_on_disconnect" => Ok(vec![Frame::text(format!(
                r#"{{"ack":{{"incoming_message":{text}}}}}"#
            ))]),
            "get_user_orders" => Ok(vec![Frame::text(page.clone())]),
            "add_order" => book.add(&req["params"]),
            "cancel_order" => book.cancel(&req["params"]),
            "get_order" => book.get(&req["params"]),
            other => Err(format!("not a request the stub answers: {other}")),
        }
    })
}

/// The stub: every connection answered by [`responder`] with `page`, and `GET /user/positions`
/// answered with `positions`.
async fn stub(page: &str, positions: &str) -> (StubServer, fbc_conformance::Pusher) {
    stub_of(page, positions, Book::default()).await
}

/// [`stub`] whose venue remembers `book`.
async fn stub_of(page: &str, positions: &str, book: Book) -> (StubServer, fbc_conformance::Pusher) {
    stub_by_connection(vec![page.to_owned()], vec![positions.to_owned()], book).await
}

/// [`stub_of`] whose `n`th connection answers with the `n`th of `pages`, and whose `n`th
/// positions read answers with the `n`th of `positions`, the last of each repeated.
async fn stub_by_connection(
    pages: Vec<String>,
    positions: Vec<String>,
    book: Book,
) -> (StubServer, fbc_conformance::Pusher) {
    let book = Arc::new(Mutex::new(book));
    let opened = Mutex::new(0);
    let (script, pusher) = WsScript::serving(move |_conn| {
        let nth = next(&opened).min(pages.len() - 1);
        responder(pages[nth].clone(), Arc::clone(&book))
    });
    let read = Mutex::new(0);
    let router = HttpRouter::new().route_fn(
        Method::GET,
        PathPattern::exact("/user/positions"),
        move |_| HttpReply {
            status: 200,
            body: positions[next(&read).min(positions.len() - 1)]
                .as_bytes()
                .to_vec(),
        },
    );
    (StubServer::start(script, router).await.unwrap(), pusher)
}

/// Counts one more on `seen`: how many came before it.
fn next(seen: &Mutex<usize>) -> usize {
    let mut seen = seen.lock().unwrap_or_else(|e| e.into_inner());
    *seen += 1;
    *seen - 1
}

/// The conformance setup's account under `mode`, every origin at the stub.
fn session_cfg(server: &StubServer, mode: &str) -> VenueConfig {
    let ws = server.ws_url("");
    let mut cfg = setup_cfg(&ws, &server.http_url(""), &ws);
    cfg.insert(KEY_EXEC_MODE, mode);
    cfg
}

/// The lease label this file's registries name.
const LABEL: &str = "cnyh";

/// The account's registry for `XMPL-USD`, bound to `acct`, as a consumer under the mode builds
/// one: its caps, its lease names, no resync of its own, no testnet or probe declaration.
fn fresh_registry(order: &OrderCaps, acct: AccountKey) -> Registry {
    let symbol = setup::spec().venue_symbol;
    let keys = LeaseKeys::new(Qfex.id(), LABEL, order).with_market(setup::XMPL, symbol);
    let cap = Some(Lots::new(1_000).unwrap());
    let limits = MarketCapsConfig {
        inventory: cap,
        resting: cap,
    };
    let pre = PreTradeCaps::new()
        .with_market(setup::XMPL, limits)
        .unwrap();
    let mut reg = Registry::with_caps(pre).with_lease_keys(keys);
    reg.bind_account(acct).unwrap();
    reg
}

/// A directory of the test's own named `name`, emptied, removed when dropped.
fn dir(name: &str) -> Dir {
    let dir =
        Dir(std::env::temp_dir().join(format!("fbc-qfex-cnyh-{name}-{}", std::process::id())));
    let _ = std::fs::remove_dir_all(&dir.0);
    std::fs::create_dir_all(&dir.0).unwrap();
    dir
}

/// What the session's handler heard, in order.
#[derive(Clone, Default)]
struct Heard(Rc<RefCell<Vec<ExecEvent>>>);

impl Heard {
    fn events(&self) -> Vec<ExecEvent> {
        self.0.borrow().clone()
    }

    fn any(&self, pick: impl Fn(&ExecEvent) -> bool) -> bool {
        self.0.borrow().iter().any(pick)
    }
}

/// The session's handler: what it heard, each fill through the account's fill ledger into the
/// registry, as a consumer routes one, and every other event through the glue.
struct Handler {
    heard: Heard,
    glue: GlueHandler,
    ledger: Rc<RefCell<FillLedger>>,
    ended: Rc<RefCell<Vec<ConnKey>>>,
}

impl ExecHandler for Handler {
    fn on_exec(&mut self, env: Envelope<ExecEvent>) {
        self.heard.0.borrow_mut().push(env.body.clone());
        let ExecEvent::Fill(fill) = &env.body else {
            return self.glue.on_exec(env);
        };
        let mut ledger = self.ledger.borrow_mut();
        let mut glue = self.glue.0.borrow_mut();
        let routed = match ledger.admit(fill, None, env.stamp.recv_mono) {
            Admission::Apply(fill) => glue.reg.apply_fill(fill).map(|_| ()),
            other => {
                let why = format!("a fill not admitted: {other:?}");
                return glue.problems.push(why);
            }
        };
        if let Err(e) = routed {
            glue.problems.push(format!("a fill refused: {e:?}"));
        }
    }

    fn on_epoch_end(&mut self, key: ConnKey) {
        self.ended.borrow_mut().push(key);
    }

    fn on_submitted(&mut self, handle: SubmitHandle) {
        self.glue.submitted(handle);
    }
}

/// A session against the stub and what it shows.
struct Run {
    heard: Heard,
    glue: Rc<RefCell<Glue>>,
    ended: Rc<RefCell<Vec<ConnKey>>>,
    ledger: Rc<RefCell<FillLedger>>,
}

impl Run {
    /// What went wrong so far in a rehearsal: a problem the glue met, an epoch that ended, or
    /// an answer refusing a request or leaving it unknown.
    fn trouble(&self) -> Option<String> {
        let problems = self.glue.borrow().problems.clone();
        if !problems.is_empty() {
            return Some(format!("the glue's problems: {problems:?}"));
        }
        let ended = self.ended.borrow().clone();
        if !ended.is_empty() {
            return Some(format!("epochs ended: {ended:?}"));
        }
        self.heard.0.borrow().iter().find_map(|e| match e {
            ExecEvent::Outcome {
                outcome: SubmitOutcome::Accepted { .. },
                ..
            } => None,
            ExecEvent::Outcome { .. } | ExecEvent::AsyncReject { .. } => Some(format!("{e:?}")),
            _ => None,
        })
    }

    /// Lets the session run until `done`, failing after 30 s, and at once on
    /// [`Run::trouble`] when `strict`, each time with everything the handler heard.
    async fn until(&self, what: &str, strict: bool, done: impl Fn() -> bool) {
        let end = tokio::time::Instant::now() + Duration::from_secs(30);
        while !done() {
            let late = tokio::time::Instant::now() >= end;
            let trouble = strict.then(|| self.trouble()).flatten();
            let why = trouble.or_else(|| late.then(|| "not within 30 s".to_owned()));
            if let Some(why) = why {
                panic!("{what}: {why}\nheard: {:#?}", self.heard.events());
            }
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
}

/// An account's fill ledger holding nothing.
fn fresh_ledger() -> FillLedger {
    let ledger = LedgerConfig {
        max_age: Duration::from_secs(3_600),
        max_entries: 1_000,
    };
    FillLedger::new(ledger, glue::wall_now()).unwrap()
}

/// A session of QFEX's factory under `cfg`'s mode against the stub, with `pacing` when given,
/// its registry fresh: the session, its control, its order handle and what it shows.
fn open_session(
    cfg: &VenueConfig,
    pacing: Option<ReconnectPacing>,
) -> (
    ExecSession<Handler>,
    ExecControl,
    ExecOrders,
    Run,
    AccountKey,
) {
    let mut config = session_config(&Qfex, cfg);
    if let Some(pacing) = pacing {
        config.pacing = pacing;
    }
    let acct = config.acct;
    let order = Qfex.caps(cfg).unwrap().exec.unwrap().order;
    let glue = Rc::new(RefCell::new(Glue::new(
        fresh_registry(&order, acct),
        order,
        ladder(),
    )));
    let ledger = Rc::new(RefCell::new(fresh_ledger()));
    let run = Run {
        heard: Heard::default(),
        glue: Rc::clone(&glue),
        ended: Rc::new(RefCell::new(Vec::new())),
        ledger: Rc::clone(&ledger),
    };
    let handler = Handler {
        heard: run.heard.clone(),
        glue: GlueHandler(glue),
        ledger,
        ended: Rc::clone(&run.ended),
    };
    let (session, control) = ExecSession::new(config, handler).unwrap();
    let orders = session.orders();
    (session, control, orders, run, acct)
}

/// The `type` of each frame `conn` of the stub received.
fn kinds(server: &StubServer, conn: usize) -> Vec<String> {
    (server.connections()[conn].received.iter())
        .map(|f| match f {
            Frame::Text(t) => {
                let v: Value = serde_json::from_str(t).unwrap();
                v["type"].as_str().unwrap().to_owned()
            }
            Frame::Binary(_) => panic!("a binary frame"),
        })
        .collect()
}

/// The opening's six frames, sorted: the authentication, the three subscriptions, the arm and
/// the resync's page.
const OPENING: [&str; 6] = [
    "auth",
    "cancel_on_disconnect",
    "get_user_orders",
    "subscribe",
    "subscribe",
    "subscribe",
];

/// The opening's seven frames under `production_reconnecting`, sorted: [`OPENING`]'s and the
/// balances channel's subscription (decision 0179 item 1).
const RECONNECTING_OPENING: [&str; 7] = [
    "auth",
    "cancel_on_disconnect",
    "get_user_orders",
    "subscribe",
    "subscribe",
    "subscribe",
    "subscribe",
];

/// Fence (a) on the wire: under the mode, once the stub closes the session's first connection,
/// the session opens a second as its pacing allows, on which the codec writes nothing, not even
/// the authentication: the epoch ends at once and no arm, resync or place is sent again. Under
/// `preprod_probe` the same script's second connection opens with the authentication.
#[tokio::test]
async fn fence_a_on_the_wire_the_second_connection_carries_no_frame() {
    let day = Duration::from_secs(86_400);
    let ms = Duration::from_millis(1);
    let pacing = ReconnectPacing::new(ms, ms, 2, day, Duration::from_secs(10)).unwrap();
    for mode in [PRODUCTION_SUPERVISED, PREPROD_PROBE] {
        let (server, pusher) = stub(EMPTY_PAGE, FLAT).await;
        let cfg = session_cfg(&server, mode);
        let (mut session, control, orders, run, _) = open_session(&cfg, Some(pacing));
        let mut control = Some(control);
        let script = async {
            run.until("the session may place", true, || orders.may_place())
                .await;
            // QFEX declares no resync mid-epoch in any mode: refused at once, nothing written
            // (decision 0171 item 2; the first connection's frames are asserted below).
            assert_eq!(orders.resync(), Err(ResyncRefusal::Unsupported), "{mode}");
            pusher.close(0).await.unwrap();
            match mode {
                PRODUCTION_SUPERVISED => {
                    run.until("two epochs' ends", false, || run.ended.borrow().len() >= 2)
                        .await;
                    assert!(!orders.may_place());
                }
                _ => {
                    run.until("the second connection's first frame", false, || {
                        let conns = server.connections();
                        conns.len() >= 2 && !conns[1].received.is_empty()
                    })
                    .await;
                }
            }
            drop(control.take());
        };
        let (ran, ()) = tokio::join!(session.run(), script);
        ran.unwrap();
        drop(session);

        let mut opening = kinds(&server, 0);
        opening.sort_unstable();
        assert_eq!(opening, OPENING, "{mode}");
        let conns = server.connections();
        assert_eq!(conns.len(), 2, "{mode}");
        if mode == PREPROD_PROBE {
            assert_eq!(kinds(&server, 1)[0], "auth");
            continue;
        }
        assert!(conns[1].received.is_empty(), "{:?}", conns[1].received);
        assert_eq!(run.ended.borrow().len(), 2);
        let ends = run.heard.events();
        let resyncs = ends.iter().filter(|e| **e == ExecEvent::ResyncEnd).count();
        assert_eq!(resyncs, 1);
        let outcomes = ends
            .iter()
            .filter(|e| matches!(e, ExecEvent::Outcome { .. }))
            .count();
        assert_eq!(outcomes, 1, "the arm's alone: {ends:#?}");
        assert!(run.glue.borrow().problems.is_empty());
    }
}

/// Decision 0175 on the wire: under `production_reconnecting` a session whose connection drops
/// with a quote resting opens a second, whose page still lists a row, so it may not place; then a
/// third, which starts holding the position the venue states. A registry and a fill ledger started
/// over at each epoch's end (item 6): the registry is seeded with it, Starts with no hand seed, and places again, on one session.
#[tokio::test]
async fn a_reconnecting_session_places_again_after_a_drop_holding_the_position_stated() {
    let dir = dir("reconnecting");
    let symbol = setup::spec().venue_symbol;
    let held = positions(&[r#"{"symbol":"XMPL-USD","position":0.02,"open_orders":0}"#]);
    let (server, pusher) = stub_by_connection(
        vec![
            EMPTY_PAGE.into(),
            page(&[order_row(&[])], &[]),
            EMPTY_PAGE.into(),
        ],
        vec![FLAT.into(), held],
        Book::default(),
    )
    .await;
    let cfg = session_cfg(&server, PRODUCTION_RECONNECTING);
    let wait = Duration::from_millis(200);
    let day = Duration::from_secs(86_400);
    let pacing = ReconnectPacing::new(wait, wait, 5, day, Duration::from_secs(10)).unwrap();
    let (mut session, control, orders, run, acct) = open_session(&cfg, Some(pacing));
    let ns = NamespaceLease::acquire(&dir.0, acct, NS).unwrap();
    let mut mint = CidMint::new(
        ns,
        fbc_venue_qfex::exec::CLIENT_ID_FORMAT,
        0,
        0,
        WallNs(1_760_000_000_000_000_000),
    );
    let order = Qfex.caps(&cfg).unwrap().exec.unwrap().order;
    let glue = Rc::clone(&run.glue);
    let quote = |cid: ClientOrderId| {
        let lease = MarketLease::acquire(&dir.0, Qfex.id(), LABEL, &symbol).unwrap();
        let started = glue
            .borrow_mut()
            .reg
            .start(setup::XMPL, Leases::market(lease));
        started.unwrap();
        submit(
            &glue,
            &orders,
            acct,
            post_only(cid, Side::Buy, 2, 20_050, false),
        )
    };
    let start_over = || {
        *glue.borrow_mut() = Glue::new(fresh_registry(&order, acct), order.clone(), ladder());
        *run.ledger.borrow_mut() = fresh_ledger();
    };
    let placed = |rpc: RpcId| {
        run.heard.any(|e| {
            matches!(e, ExecEvent::Outcome { rpc: r, outcome, .. }
            if *r == rpc && *outcome == accepted(AckLevel::Final))
        })
    };
    let (first, second) = (mint.mint().unwrap(), mint.mint().unwrap());
    let mut control = Some(control);
    let script = async {
        run.until("the first start", true, || orders.may_place())
            .await;
        let rpc = quote(first);
        run.until("the first quote rests", false, || placed(rpc))
            .await;
        pusher.close(0).await.unwrap();
        for ended in [1, 2] {
            run.until("an epoch's end", false, || {
                run.ended.borrow().len() == ended
            })
            .await;
            assert!(!orders.may_place());
            start_over();
        }
        run.until("the start after the drop", false, || orders.may_place())
            .await;
        assert_eq!(glue.borrow().resyncs, 1);
        assert_eq!(glue.borrow().reg.position(setup::XMPL), Some(SignedLots(2)));
        let rpc = quote(second);
        run.until("the second quote rests", false, || placed(rpc))
            .await;
        drop(control.take());
    };
    let (ran, ()) = tokio::join!(session.run(), script);
    ran.unwrap();
    drop(session);
    assert!(
        glue.borrow().problems.is_empty(),
        "{:?}",
        glue.borrow().problems
    );
    assert_eq!(server.connections().len(), 3);
    // Each connection asked for the balance and brought one, here all zeros (decision 0179).
    let zero = fbc_core::Money::new(0, fbc_core::AssetSym::new("USD").unwrap());
    let balances = (run.heard.events().iter())
        .filter(|e| matches!(e, ExecEvent::Balance { equity, available } if (*equity, *available) == (zero, zero)))
        .count();
    assert_eq!(balances, 3);
    for (conn, places) in [(0, 1), (1, 0), (2, 1)] {
        let mut sent = kinds(&server, conn);
        assert_eq!(sent.split_off(7), vec!["add_order"; places], "{conn}");
        sent.sort_unstable();
        assert_eq!(sent, RECONNECTING_OPENING, "{conn}");
    }
}

/// Decision 0179 on the wire, under `production_reconnecting` and through fbc-live's link: for
/// each answer QFEX might give the `balances` subscription in place of a balance, the session
/// arms, resyncs and places on its first connection, the place fills, and the link notes no
/// problem, no refused login and no epoch's end. The answers: a refusal echoing the subscription,
/// one whose message holds an escape, one echoing nothing with a code QFEX does not document, one
/// in plain text and one in a shape QFEX documents nowhere, each at once, after a confirmation, and
/// after a confirmation and a balance; and a `balance_response` stating no balance, and one that
/// repeats a member.
#[tokio::test]
async fn a_balance_refused_or_unreadable_costs_a_session_nothing() {
    let dir = dir("no-balance");
    let asked = r#"{"type":"subscribe","params":{"channels":["balances"]}}"#;
    let refused = |message: &str| {
        format!(
            r#"{{"err":{{"error_code":"PermissionDenied","message":{message},"incoming_message":{asked}}}}}"#
        )
    };
    let refusals = [
        refused(r#""no""#),
        refused(r#""needs \"view_balance\"""#),
        r#"{"err":{"error_code":"NotListed"}}"#.to_owned(),
        "permission denied".to_owned(),
        r#"{"type":"error","error_code":"PermissionDenied"}"#.to_owned(),
    ];
    let unread = [
        r#"{"balance_response":{"available_balance":null}}"#,
        r#"{"balance_response":{"available_balance":1,"order_margin":0,"position_margin":0,"fees":0,"fees":0}}"#,
    ];
    let confirmed = |answer: &String| vec![confirm("balances"), answer.clone()];
    let served = |answer: &String| {
        let first = [confirm("balances"), NO_BALANCE_CACHED.to_owned()];
        first.into_iter().chain([answer.clone()]).collect()
    };
    let answers = (refusals.iter().map(|answer| vec![answer.clone()]))
        .chain(refusals.iter().map(confirmed))
        .chain(refusals.iter().map(served))
        .chain(unread.map(|answer| confirmed(&answer.to_owned())));
    for frames in answers {
        let answer = frames.join(" ");
        let book = Book {
            balance: Some(frames),
            ..Book::default()
        };
        let (server, _pusher) = stub_of(EMPTY_PAGE, FLAT, book).await;
        let cfg = session_cfg(&server, PRODUCTION_RECONNECTING);
        let (mut session, control, orders, link, acct) = linked(&cfg);
        let ns = NamespaceLease::acquire(&dir.0, acct, NS).unwrap();
        let mut mint = CidMint::new(
            ns,
            fbc_venue_qfex::exec::CLIENT_ID_FORMAT,
            0,
            0,
            WallNs(1_760_000_000_000_000_000),
        );
        let cid = mint.mint().unwrap();
        let mut control = Some(control);
        let script = async {
            until("the session may place", &link, |_| orders.may_place()).await;
            place_through(&link, &orders, acct, cid, &dir);
            until("the fill", &link, |link| {
                link.registry().position(setup::XMPL) == Some(SignedLots(2))
            })
            .await;
            let link = link.borrow();
            assert_eq!(problems(&link), Vec::<String>::new(), "{answer}");
            assert!(
                !(link.notes().iter())
                    .any(|note| matches!(note, Note::LoginRefused(_) | Note::EpochEnd { .. })),
                "{answer}: {:#?}",
                link.notes()
            );
            drop(control.take());
        };
        let (ran, ()) = tokio::join!(session.run(), script);
        ran.unwrap();
        let counters = session.counters();
        let seen = (counters.attempts, counters.decode_errors);
        assert_eq!(seen, (1, 0), "{answer}");
        drop(session);
        assert_eq!(kinds(&server, 0)[7..], ["add_order"], "{answer}");
    }
}

/// Decision 0179 item 3 on the wire: a venue that closes the connection at the `balances`
/// subscription, saying nothing, refusing it or confirming it first, costs the session two
/// connections. The third asks for no balance, and places and fills.
#[tokio::test]
async fn a_venue_that_closes_at_the_balances_subscription_costs_two_connections() {
    let refusal =
        r#"{"err":{"error_code":"PermissionDenied","incoming_message":{"type":"subscribe"}}}"#;
    for answer in [
        Vec::new(),
        vec![refusal.to_owned()],
        vec![confirm("balances")],
    ] {
        a_venue_that_closes_after(answer).await;
    }
}

async fn a_venue_that_closes_after(answer: Vec<String>) {
    let dir = dir("balance-closes");
    let book = Book {
        balance: Some(answer),
        ..Book::default()
    };
    let (server, pusher) = stub_of(EMPTY_PAGE, FLAT, book).await;
    let cfg = session_cfg(&server, PRODUCTION_RECONNECTING);
    let wait = Duration::from_millis(50);
    let day = Duration::from_secs(86_400);
    let pacing = ReconnectPacing::new(wait, wait, 5, day, Duration::from_secs(10)).unwrap();
    let (mut session, control, orders, link, acct) = linked_paced(&cfg, Some(pacing), |link| link);
    let ns = NamespaceLease::acquire(&dir.0, acct, NS).unwrap();
    let mut mint = CidMint::new(
        ns,
        fbc_venue_qfex::exec::CLIENT_ID_FORMAT,
        0,
        0,
        WallNs(1_760_000_000_000_000_000),
    );
    let cid = mint.mint().unwrap();
    let mut control = Some(control);
    let asked = |conn: usize| {
        (server.connections().get(conn)).is_some_and(|c| {
            (c.received.iter()).any(|f| matches!(f, Frame::Text(text) if text.contains("balances")))
        })
    };
    let script = async {
        for conn in [0, 1] {
            until("the subscription", &link, |_| asked(conn)).await;
            pusher.close(conn).await.unwrap();
        }
        until("the third connection may place", &link, |_| {
            server.connections().len() == 3 && orders.may_place()
        })
        .await;
        place_through(&link, &orders, acct, cid, &dir);
        until("the fill", &link, |link| {
            link.registry().position(setup::XMPL) == Some(SignedLots(2))
        })
        .await;
        drop(control.take());
    };
    let (ran, ()) = tokio::join!(session.run(), script);
    ran.unwrap();
    drop(session);
    assert_eq!(server.connections().len(), 3);
    assert!(asked(0) && asked(1) && !asked(2));
    let mut sent = kinds(&server, 2);
    assert_eq!(sent.split_off(6), ["add_order"]);
    sent.sort_unstable();
    assert_eq!(sent, OPENING);
}

/// Starts the market under its lease and places one post-only buy of 2 lots through `link`.
fn place_through(
    link: &Rc<RefCell<Link>>,
    orders: &ExecOrders,
    acct: AccountKey,
    cid: ClientOrderId,
    dir: &Dir,
) {
    let symbol = setup::spec().venue_symbol;
    let lease = MarketLease::acquire(&dir.0, Qfex.id(), LABEL, &symbol).unwrap();
    let mut link = link.borrow_mut();
    let reg = link.reg();
    reg.start(setup::XMPL, Leases::market(lease)).unwrap();
    let cmd = reg.place(post_only(cid, Side::Buy, 2, 20_050, false));
    let auth = link.reg().authorize(acct, cmd.unwrap()).unwrap();
    link.submit(orders, auth).unwrap();
}

/// Fence (b) on the wire: under the mode, for each listing page and each positions answer
/// counting an open order or stating a position, long or short, the session's first epoch ends
/// with no `ResyncEnd`, on its one connection: the session never may place (decision 0058), and
/// its registry, seeded by nothing, refuses Start for the position unknown (0055), so no order
/// can be built, and the stub hears no `add_order`. An empty page beside flat positions lets the
/// session place and the registry Start, seeded flat.
#[tokio::test]
async fn fence_b_on_the_wire_a_session_starting_unflat_never_may_place() {
    let dir = dir("fence-b");
    let symbol = setup::spec().venue_symbol;
    let mut cases = Vec::new();
    for (what, listing) in listing_pages() {
        cases.push((what, listing, FLAT.to_owned()));
    }
    for (what, body) in unflat_positions() {
        cases.push((what, EMPTY_PAGE.to_owned(), body));
    }
    cases.push(("empty and flat", EMPTY_PAGE.to_owned(), FLAT.to_owned()));
    for (what, page, body) in &cases {
        let passes = *what == "empty and flat";
        let (server, _pusher) = stub(page, body).await;
        let cfg = session_cfg(&server, PRODUCTION_SUPERVISED);
        let (mut session, control, orders, run, _) = open_session(&cfg, None);
        let mut control = Some(control);
        let mut may_place = None;
        let mut start_refused = None;
        let script = async {
            match passes {
                true => run.until(what, true, || orders.may_place()).await,
                false => {
                    run.until(what, false, || !run.ended.borrow().is_empty())
                        .await
                }
            }
            // Whether the session may place, and whether the registry Starts, while the session
            // still runs.
            may_place = Some(orders.may_place());
            let lease = MarketLease::acquire(&dir.0, Qfex.id(), LABEL, &symbol).unwrap();
            let mut g = run.glue.borrow_mut();
            start_refused = Some(g.reg.start(setup::XMPL, Leases::market(lease)).err());
            drop(g);
            drop(control.take());
        };
        let (ran, ()) = tokio::join!(session.run(), script);
        ran.unwrap();
        drop(session);

        let resync_end = run.heard.any(|e| *e == ExecEvent::ResyncEnd);
        assert_eq!(resync_end, passes, "{what}");
        assert_eq!(may_place, Some(passes), "{what}");
        let unknown = Some(ArmRefusal::PositionUnknown(setup::XMPL));
        let refusal = if passes { None } else { unknown };
        assert_eq!(start_refused, Some(refusal), "{what}");
        let conns = server.connections();
        assert_eq!(conns.len(), 1, "{what}");
        let sent = kinds(&server, 0);
        assert!(!sent.iter().any(|k| k == "add_order"), "{what}: {sent:?}");
        assert!(run.glue.borrow().problems.is_empty(), "{what}");
        if passes {
            assert_eq!(run.glue.borrow().resyncs, 1);
        } else {
            assert_eq!(run.glue.borrow().resyncs, 0, "{what}");
        }
    }
}

/// A handler hearing nothing: [`ExecSession::new`] refuses before it is used.
struct Quiet;

impl ExecHandler for Quiet {
    fn on_exec(&mut self, _env: Envelope<ExecEvent>) {}
}

/// Decisions 0121 and 0122 under the mode: an `ExecSession` on QFEX's factory is refused without
/// the account-wide authority, with one for another account, and for another account than the
/// configuration binds; with both it is built. With no mode the factory takes no orders.
#[tokio::test]
async fn a_session_under_the_mode_needs_the_account_wide_authority_and_the_bound_account() {
    let cfg = setup_cfg(
        "ws://127.0.0.1:9001",
        "http://127.0.0.1:9002",
        "ws://127.0.0.1:9003",
    );
    let bare = cfg.clone();
    let cfg = with(cfg, KEY_EXEC_MODE, PRODUCTION_SUPERVISED);
    let other = AccountKey::new(2);

    let mut config = session_config(&Qfex, &cfg);
    config.account_wide_cod_authority = None;
    let refused = ExecSession::new(config, Quiet);
    assert!(matches!(
        refused,
        Err(ExecSessionError::AccountWideCodAuthority)
    ));
    let mut config = session_config(&Qfex, &cfg);
    config.account_wide_cod_authority = Some(AccountWideCodAuthority::new(other));
    let refused = ExecSession::new(config, Quiet);
    assert!(matches!(
        refused,
        Err(ExecSessionError::AccountWideCodAuthority)
    ));
    let mut config = session_config(&Qfex, &cfg);
    config.acct = other;
    config.account_wide_cod_authority = Some(AccountWideCodAuthority::new(other));
    let refused = ExecSession::new(config, Quiet);
    assert!(matches!(refused, Err(ExecSessionError::AccountBinding)));
    assert!(ExecSession::new(session_config(&Qfex, &cfg), Quiet).is_ok());

    let mut config = session_config(&Qfex, &cfg);
    config.cfg = bare;
    let refused = ExecSession::new(config, Quiet);
    assert!(matches!(refused, Err(ExecSessionError::NoOrderEntry)));
}

/// Our post-only GTC of `lots` at `px` ticks on `XMPL-USD`.
fn post_only(cid: ClientOrderId, side: Side, lots: i64, px: i64, reducing: bool) -> NewOrder {
    NewOrder {
        cid,
        inst: setup::XMPL,
        side,
        qty: Lots::new(lots).unwrap(),
        kind: OrderKind::Limit { px: Ticks(px) },
        tif: Tif::Gtc,
        channel: Channel::Public,
        post_only: true,
        reduce_only: false,
        reducing,
    }
}

/// Builds `new` through the registry's one pre-trade path, authorizes it and submits it.
fn submit(glue: &Rc<RefCell<Glue>>, orders: &ExecOrders, acct: AccountKey, new: NewOrder) -> RpcId {
    let auth = {
        let mut g = glue.borrow_mut();
        let cmd = g.reg.place(new).unwrap();
        g.reg.authorize(acct, cmd).unwrap()
    };
    glue.borrow_mut().submit(orders, auth)
}

/// The rehearsal (the module documentation): a registry with no run declaration, seeded flat by
/// the session's start, Starts, trades, Flattens and Kills with no hand seed.
#[tokio::test]
async fn a_rehearsal_seeds_flat_starts_flattens_and_kills_with_no_hand_seed() {
    let (server, _pusher) = stub(EMPTY_PAGE, FLAT).await;
    let cfg = session_cfg(&server, PRODUCTION_SUPERVISED);
    let dir = dir("rehearsal");
    let order = Qfex.caps(&cfg).unwrap().exec.unwrap().order;
    assert_eq!(order.snapshot_source, SnapshotSource::Trustworthy);
    let (mut session, control, orders, run, acct) = open_session(&cfg, None);
    let symbol = setup::spec().venue_symbol;
    let lease = || MarketLease::acquire(&dir.0, Qfex.id(), LABEL, &symbol).unwrap();
    let xmpl = setup::XMPL;
    // Before any resync the position is unknown: no Start.
    let before = run
        .glue
        .borrow_mut()
        .reg
        .start(xmpl, Leases::market(lease()));
    assert_eq!(before.err(), Some(ArmRefusal::PositionUnknown(xmpl)));

    let ns = NamespaceLease::acquire(&dir.0, acct, NS).unwrap();
    let mut mint = CidMint::new(
        ns,
        fbc_venue_qfex::exec::CLIENT_ID_FORMAT,
        0,
        0,
        WallNs(1_760_000_000_000_000_000),
    );
    let cids: Vec<ClientOrderId> = (0..3).map(|_| mint.mint().unwrap()).collect();
    let glue = Rc::clone(&run.glue);
    let terminal = |cid: ClientOrderId| {
        let glue = Rc::clone(&glue);
        move || {
            glue.borrow()
                .reg
                .get(cid)
                .is_some_and(|r| r.state().is_terminal())
        }
    };
    let final_of = |rpc: RpcId| {
        let heard = run.heard.clone();
        move || {
            heard.any(|e| {
                matches!(e, ExecEvent::Outcome { rpc: r, outcome, .. }
                    if *r == rpc && *outcome == accepted(AckLevel::Final))
            })
        }
    };
    let mut control = Some(control);
    let mut rpcs = Vec::new();
    let script = async {
        run.until("the session may place", true, || orders.may_place())
            .await;
        {
            let mut g = glue.borrow_mut();
            assert_eq!(g.resyncs, 1);
            assert_eq!(g.reg.position(xmpl), Some(SignedLots(0)));
            g.reg.start(xmpl, Leases::market(lease())).unwrap();
            assert_eq!(g.reg.entry(xmpl).state(), EntryState::Quoting);
        }
        // A post-only buy of 2 lots, filled whole as a maker.
        let buy = submit(
            &glue,
            &orders,
            acct,
            post_only(cids[0], Side::Buy, 2, 20_050, false),
        );
        run.until("the buy's fill", true, || {
            terminal(cids[0])() && glue.borrow().reg.inventory(xmpl) == SignedLots(2)
        })
        .await;
        // A post-only sell of 1 lot, which the venue cancels with nothing left stated.
        let sell = submit(
            &glue,
            &orders,
            acct,
            post_only(cids[1], Side::Sell, 1, 20_100, false),
        );
        run.until("the venue's cancel", true, terminal(cids[1]))
            .await;
        {
            let mut g = glue.borrow_mut();
            let rec = g.reg.get(cids[1]).unwrap();
            // fbc-live's fills_behind: cum_venue above cum_fills. Nothing is owed.
            assert_eq!((rec.cum_venue(), rec.cum_fills()), (Lots::ZERO, Lots::ZERO));
            assert!(rec.cum_venue() <= rec.cum_fills());
            // The owner's Flatten: Exit, with no hand seed.
            g.reg.flatten(xmpl, Leases::none()).unwrap();
            assert_eq!(
                g.reg.entry(xmpl).state(),
                EntryState::Exit(ExitKind::Flatten)
            );
        }
        // Exit admits a reducing post-only sell of the whole position.
        let reducing = post_only(cids[2], Side::Sell, 2, 20_100, true);
        let reducing = submit(&glue, &orders, acct, reducing);
        run.until("the reducing order's final phase", true, final_of(reducing))
            .await;
        // Kill, then its cancel by venue id, which ends the order.
        let cancel = {
            let mut g = glue.borrow_mut();
            g.reg.kill(xmpl);
            let CancelChoice::Send(cmd) = g.reg.cancellable(cids[2]).unwrap().cancel(&order) else {
                panic!("the cancel waits for an acknowledgement");
            };
            g.reg.authorize(acct, cmd).unwrap()
        };
        let cancelled = glue.borrow_mut().submit(&orders, cancel);
        run.until("the reducing order's end", true, terminal(cids[2]))
            .await;
        run.until("the cancel's answer", true, final_of(cancelled))
            .await;
        rpcs = vec![buy, sell, reducing, cancelled];
        drop(control.take());
    };
    let (ran, ()) = tokio::join!(session.run(), script);
    ran.unwrap();
    drop(session);
    let [_, sell, ..] = rpcs[..] else {
        panic!("the script did not finish");
    };

    // The venue's cancel reached the handler as Canceled(Venue), filled nothing, and answered
    // no request: the sell's outcomes are its ACK's and its position's alone.
    let events = run.heard.events();
    let venue_cancel = events.iter().find_map(|e| match e {
        ExecEvent::Order(u)
            if u.cid == Some(CidMatch::Ours(cids[1]))
                && matches!(u.state, VenueOrderState::Canceled(_)) =>
        {
            Some(u)
        }
        _ => None,
    });
    let venue_cancel = venue_cancel.expect("the venue's cancel");
    assert_eq!(
        venue_cancel.state,
        VenueOrderState::Canceled(CancelReason::Venue)
    );
    assert_eq!(venue_cancel.cum_filled, Lots::ZERO);
    let of_sell: Vec<&SubmitOutcome> = (events.iter())
        .filter_map(|e| match e {
            ExecEvent::Outcome { rpc, outcome, .. } if *rpc == sell => Some(outcome),
            _ => None,
        })
        .collect();
    assert_eq!(
        of_sell,
        [&accepted(AckLevel::Provisional), &accepted(AckLevel::Final)]
    );

    // The registry: long the buy's 2 lots, every order ended, nothing the glue could not apply.
    let g = run.glue.borrow();
    assert!(g.problems.is_empty(), "{:?}", g.problems);
    assert_eq!(g.reg.inventory(xmpl), SignedLots(2));
    assert_eq!(g.reg.position(xmpl), Some(SignedLots(2)));
    assert_eq!(
        g.reg.get(cids[0]).unwrap().cum_fills(),
        Lots::new(2).unwrap()
    );
    assert!(
        cids.iter()
            .all(|cid| g.reg.get(*cid).unwrap().state().is_terminal())
    );
    assert_eq!(g.reg.entry(xmpl).state(), EntryState::Killed);

    // The stub: the opening, then three places and one cancel naming the third by venue id.
    let sent = kinds(&server, 0);
    let mut opening = sent[..6].to_vec();
    opening.sort_unstable();
    assert_eq!(opening, OPENING);
    assert_eq!(
        sent[6..],
        ["add_order", "add_order", "add_order", "cancel_order"]
    );
    assert_eq!(server.connections().len(), 1);
}

/// FBC-e0mj on the wire: under the mode the stub refuses a post-only quote for its price band, a
/// buy above it and a sell below it ([price bands](https://docs.qfex.com/qfex/risk-limits)), by an
/// `order_response`; no capture shows whether QFEX uses one or an err, which would settle nothing.
/// The quote's one answer is the rejection, so its order ends in the registry rather than going
/// `Unknown`, nothing of it counts as resting, and the market stays Quoting; the next quote goes
/// out on the same epoch and rests alone. The session met no decode error, which decision 0166
/// item 10 (c) has the consumer stop on.
#[tokio::test]
async fn a_quote_refused_for_the_price_band_ends_and_the_next_one_goes_out_on_the_same_epoch() {
    let dir = dir("price-band");
    let symbol = setup::spec().venue_symbol;
    let xmpl = setup::XMPL;
    let two = Lots::new(2).unwrap();
    for (side, status) in [
        (Side::Buy, "REJECTED_GREATER_THAN_MAX_PRICE_BAND"),
        (Side::Sell, "REJECTED_LESS_THAN_MIN_PRICE_BAND"),
    ] {
        let book = Book {
            refuses: Some(status),
            ..Book::default()
        };
        let (server, _pusher) = stub_of(EMPTY_PAGE, FLAT, book).await;
        let cfg = session_cfg(&server, PRODUCTION_SUPERVISED);
        let (mut session, control, orders, run, acct) = open_session(&cfg, None);
        let ns = NamespaceLease::acquire(&dir.0, acct, NS).unwrap();
        let mut mint = CidMint::new(
            ns,
            fbc_venue_qfex::exec::CLIENT_ID_FORMAT,
            0,
            0,
            WallNs(1_760_000_000_000_000_000),
        );
        let (first, second) = (mint.mint().unwrap(), mint.mint().unwrap());
        let glue = Rc::clone(&run.glue);
        let outcomes = |rpc: RpcId| -> Vec<SubmitOutcome> {
            (run.heard.events().into_iter())
                .filter_map(|e| match e {
                    ExecEvent::Outcome {
                        rpc: r, outcome, ..
                    } if r == rpc => Some(outcome),
                    _ => None,
                })
                .collect()
        };
        let mut control = Some(control);
        let script = async {
            run.until("the session may place", true, || orders.may_place())
                .await;
            let lease = MarketLease::acquire(&dir.0, Qfex.id(), LABEL, &symbol).unwrap();
            glue.borrow_mut()
                .reg
                .start(xmpl, Leases::market(lease))
                .unwrap();
            let refused = post_only(first, side, 2, 20_050, false);
            let refused = submit(&glue, &orders, acct, refused);
            run.until("the refused quote's answer", false, || {
                !outcomes(refused).is_empty()
            })
            .await;
            {
                let g = glue.borrow();
                assert_eq!(
                    g.reg.get(first).unwrap().state(),
                    OrdState::Terminal(TerminalKind::Rejected(RejectKind::InvalidPrice)),
                    "{status}"
                );
                for of in [Side::Buy, Side::Sell] {
                    assert_eq!(g.reg.resting_on(xmpl, of), Some(Lots::ZERO), "{status}");
                }
                assert_eq!(g.reg.entry(xmpl).state(), EntryState::Quoting);
            }
            assert!(orders.may_place(), "{status}: the epoch is open");
            let next = submit(
                &glue,
                &orders,
                acct,
                post_only(second, side, 2, 20_050, false),
            );
            run.until("the next quote's final phase", false, || {
                outcomes(next).contains(&accepted(AckLevel::Final))
            })
            .await;
            // It rests alone: what may rest on its side is its own size.
            let g = glue.borrow();
            assert_eq!(g.reg.get(second).unwrap().state(), OrdState::Open);
            assert_eq!(g.reg.resting_on(xmpl, side), Some(two), "{status}");
            assert_eq!(g.reg.position(xmpl), Some(SignedLots(0)));
            assert!(g.problems.is_empty(), "{:?}", g.problems);
            // Each quote's answers, the refused one's alone a rejection.
            assert_eq!(
                outcomes(refused),
                [SubmitOutcome::Rejected(reject(
                    status,
                    RejectKind::InvalidPrice
                ))]
            );
            assert_eq!(
                outcomes(next),
                [accepted(AckLevel::Provisional), accepted(AckLevel::Final)]
            );
            assert!(run.ended.borrow().is_empty(), "{status}: no epoch ended");
            drop(control.take());
        };
        let (ran, ()) = tokio::join!(session.run(), script);
        ran.unwrap();
        let counters = session.counters();
        assert_eq!(
            (counters.attempts, counters.decode_errors),
            (1, 0),
            "{status}"
        );
        drop(session);

        // The stub: one connection, the opening, then both places.
        assert_eq!(server.connections().len(), 1, "{status}");
        let sent = kinds(&server, 0);
        assert_eq!(sent[6..], ["add_order", "add_order"], "{status}");
    }
}

/// A session under `cfg`'s mode whose handler is fbc-live's link, its registry fresh and the link
/// attached to it, as a consumer wires one.
fn linked(
    cfg: &VenueConfig,
) -> (
    ExecSession<LinkHandler>,
    ExecControl,
    ExecOrders,
    Rc<RefCell<Link>>,
    AccountKey,
) {
    linked_through(cfg, |link| link)
}

/// [`linked`], its handler `wrap`'s of the link's.
fn linked_through<H: ExecHandler>(
    cfg: &VenueConfig,
    wrap: impl FnOnce(LinkHandler) -> H,
) -> (
    ExecSession<H>,
    ExecControl,
    ExecOrders,
    Rc<RefCell<Link>>,
    AccountKey,
) {
    linked_paced(cfg, None, wrap)
}

/// [`linked_through`], its reconnects paced by `pacing` where one is given.
fn linked_paced<H: ExecHandler>(
    cfg: &VenueConfig,
    pacing: Option<ReconnectPacing>,
    wrap: impl FnOnce(LinkHandler) -> H,
) -> (
    ExecSession<H>,
    ExecControl,
    ExecOrders,
    Rc<RefCell<Link>>,
    AccountKey,
) {
    let mut config = session_config(&Qfex, cfg);
    if let Some(pacing) = pacing {
        config.pacing = pacing;
    }
    let acct = config.acct;
    let order = Qfex.caps(cfg).unwrap().exec.unwrap().order;
    let ledger = LedgerConfig {
        max_age: Duration::from_secs(3_600),
        max_entries: 1_000,
    };
    let ledger = FillLedger::new(ledger, glue::wall_now()).unwrap();
    let reg = fresh_registry(&order, acct);
    let link = Rc::new(RefCell::new(Link::new(reg, ledger, order, ladder())));
    let handler = LinkHandler {
        link: Rc::clone(&link),
        wake: Box::new(|| {}),
    };
    let (session, control) = ExecSession::new(config, wrap(handler)).unwrap();
    let orders = session.orders();
    link.borrow_mut().attach(orders.clone(), acct);
    (session, control, orders, link, acct)
}

/// Lets the session run until `done` of its link, failing after 30 s with what the link noted.
async fn until(what: &str, link: &Rc<RefCell<Link>>, done: impl Fn(&Link) -> bool) {
    let end = tokio::time::Instant::now() + Duration::from_secs(30);
    while !done(&link.borrow()) {
        if tokio::time::Instant::now() >= end {
            panic!("{what}: not within 30 s\n{:#?}", link.borrow().notes());
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// The problems `link` noted.
fn problems(link: &Link) -> Vec<String> {
    (link.notes().iter())
        .filter_map(|note| match note {
            Note::Problem(why) => Some(why.clone()),
            _ => None,
        })
        .collect()
}

/// What `link` noted of each answer to request `rpc`, in order.
fn outcomes(link: &Link, rpc: RpcId) -> Vec<SubmitOutcome> {
    (link.notes().iter())
        .filter_map(|note| match note {
            Note::Outcome {
                rpc: r, outcome, ..
            } if *r == rpc => Some(outcome.clone()),
            _ => None,
        })
        .collect()
}

/// The places of ours `link` noted refused after their `ACK`, each with why, in order.
fn refusals(link: &Link) -> Vec<(ClientOrderId, Reject)> {
    (link.notes().iter())
        .filter_map(|note| match note {
            Note::AsyncReject {
                target: OrderRef::Both(cid, _),
                op: OpKind::Place,
                reject,
            } => Some((*cid, reject.clone())),
            Note::AsyncReject { .. } => panic!("{note:?}"),
            _ => None,
        })
        .collect()
}

/// The problem the link notes of `status`, of `kind`, as an error no request carries.
fn problem(status: &str, kind: RejectKind) -> String {
    format!("venue error naming no request: {kind:?}, {status}")
}

/// FBC-valg on the wire, through fbc-live's link: under the mode the stub acknowledges a post-only
/// quote, sends its instrument's position, which makes the place final (decision 0162 item 3),
/// and then names it twice in an `order_response` with a reject status. The link notes the first
/// as the place's asynchronous reject (decision 0177 item 3) and the second, which answers no
/// place, as one problem naming the status, and no refused login; the order stays open in fbc-oms
/// and counts as resting whole, the epoch stays open with no decode error, and a cancel by the
/// venue's id goes out and ends it. Every status the codec maps is one the link shows whole.
#[tokio::test]
async fn a_refusal_of_a_place_made_final_is_told_once_and_its_order_rests_on() {
    for (status, kind) in REJECTS {
        assert_eq!(described(&reject(status, kind)), status);
    }
    let dir = dir("refused-late");
    let symbol = setup::spec().venue_symbol;
    let xmpl = setup::XMPL;
    let two = Lots::new(2).unwrap();
    for (status, kind) in [
        (
            "REJECTED_GREATER_THAN_MAX_PRICE_BAND",
            RejectKind::InvalidPrice,
        ),
        ("FAILED_MARGIN_CHECK", RejectKind::Margin),
    ] {
        let book = Book {
            refuses_late: Some(status),
            ..Book::default()
        };
        let (server, _pusher) = stub_of(EMPTY_PAGE, FLAT, book).await;
        let cfg = session_cfg(&server, PRODUCTION_SUPERVISED);
        let (mut session, control, orders, link, acct) = linked(&cfg);
        let ns = NamespaceLease::acquire(&dir.0, acct, NS).unwrap();
        let mut mint = CidMint::new(
            ns,
            fbc_venue_qfex::exec::CLIENT_ID_FORMAT,
            0,
            0,
            WallNs(1_760_000_000_000_000_000),
        );
        let cid = mint.mint().unwrap();
        let mut control = Some(control);
        let script = async {
            until("the session may place", &link, |_| orders.may_place()).await;
            let lease = MarketLease::acquire(&dir.0, Qfex.id(), LABEL, &symbol).unwrap();
            let placed = {
                let mut link = link.borrow_mut();
                link.reg().start(xmpl, Leases::market(lease)).unwrap();
                let quote = post_only(cid, Side::Buy, 2, 20_050, false);
                let cmd = link.reg().place(quote).unwrap();
                let auth = link.reg().authorize(acct, cmd).unwrap();
                link.submit(&orders, auth).unwrap()
            };
            until("the refusal", &link, |link| !problems(link).is_empty()).await;
            let cancelled = {
                let mut link = link.borrow_mut();
                assert_eq!(problems(&link), [problem(status, kind)]);
                assert_eq!(refusals(&link), [(cid, reject(status, kind))], "{status}");
                let levels = [accepted(AckLevel::Provisional), accepted(AckLevel::Final)];
                assert_eq!(outcomes(&link, placed), levels, "{status}");
                let rec = link.registry().get(cid).unwrap();
                assert_eq!(rec.state(), OrdState::Open, "{status}");
                let resting = link.registry().resting_on(xmpl, Side::Buy);
                assert_eq!(resting, Some(two), "{status}: it counts as resting");
                assert_eq!(link.live_on(xmpl), [cid], "{status}");
                assert!(orders.may_place(), "{status}: the epoch is open");
                let order = link.caps().clone();
                let choice = link.reg().cancellable(cid).unwrap().cancel(&order);
                let CancelChoice::Send(cmd) = choice else {
                    panic!("the cancel waits for an acknowledgement");
                };
                let auth = link.reg().authorize(acct, cmd).unwrap();
                link.submit(&orders, auth).unwrap()
            };
            until("the cancel's end", &link, |link| {
                !outcomes(link, cancelled).is_empty() && link.live_on(xmpl).is_empty()
            })
            .await;
            let link = link.borrow();
            assert_eq!(outcomes(&link, cancelled), [accepted(AckLevel::Final)]);
            assert!(link.registry().get(cid).unwrap().state().is_terminal());
            let resting = link.registry().resting_on(xmpl, Side::Buy);
            assert_eq!(resting, Some(Lots::ZERO), "{status}");
            assert_eq!(problems(&link), [problem(status, kind)]);
            assert_eq!(refusals(&link).len(), 1, "{status}");
            assert!(
                !(link.notes().iter())
                    .any(|note| matches!(note, Note::LoginRefused(_) | Note::EpochEnd { .. })),
                "{status}: {:#?}",
                link.notes()
            );
            drop(control.take());
        };
        let (ran, ()) = tokio::join!(session.run(), script);
        ran.unwrap();
        let counters = session.counters();
        assert_eq!(
            (counters.attempts, counters.decode_errors),
            (1, 0),
            "{status}"
        );
        drop(session);
        assert_eq!(server.connections().len(), 1, "{status}");
        let sent = kinds(&server, 0);
        assert_eq!(sent[6..], ["add_order", "cancel_order"], "{status}");
    }
}

/// FBC-valg on the wire, before the stream is authenticated: under the mode the stub sends a
/// refusal naming no order right after it confirms `order_responses`, with the other two channels
/// still to confirm. The link notes the connection authenticated, then one problem naming the
/// status, and no refused login, on which a consumer would give the session up; the epoch goes on
/// to its arm and resync, and the session may place.
#[tokio::test]
async fn a_refusal_before_the_stream_is_authenticated_is_no_refused_login_to_the_link() {
    let book = Book {
        refuses_early: Some("REJECTED"),
        ..Book::default()
    };
    let (server, _pusher) = stub_of(EMPTY_PAGE, FLAT, book).await;
    let cfg = session_cfg(&server, PRODUCTION_SUPERVISED);
    let (mut session, control, orders, link, _) = linked(&cfg);
    let mut control = Some(control);
    let script = async {
        until("the session may place", &link, |_| orders.may_place()).await;
        let link = link.borrow();
        let notes = link.notes();
        let live = (notes.iter())
            .position(|note| matches!(note, Note::Conn(ConnState::Authenticated)))
            .unwrap();
        let why = problem("REJECTED", RejectKind::Other);
        assert!(
            matches!(notes.get(live + 1), Some(Note::Problem(text)) if *text == why),
            "{notes:#?}"
        );
        assert_eq!(problems(&link), [why]);
        assert!(
            !(notes.iter())
                .any(|note| matches!(note, Note::LoginRefused(_) | Note::EpochEnd { .. })),
            "{notes:#?}"
        );
        drop(control.take());
    };
    let (ran, ()) = tokio::join!(session.run(), script);
    ran.unwrap();
    assert_eq!(session.counters().decode_errors, 0);
}

/// Cancels our order `cid` by its venue id through `link`, as a consumer does.
fn cancel_ours(
    link: &Rc<RefCell<Link>>,
    orders: &ExecOrders,
    acct: AccountKey,
    cid: ClientOrderId,
) -> RpcId {
    submit_cancel(link, orders, acct, cid).0
}

/// [`cancel_ours`], and the command it sent.
fn submit_cancel(
    link: &Rc<RefCell<Link>>,
    orders: &ExecOrders,
    acct: AccountKey,
    cid: ClientOrderId,
) -> (RpcId, VenueCommand) {
    let mut link = link.borrow_mut();
    let caps = link.caps().clone();
    let choice = link.reg().cancellable(cid).unwrap().cancel(&caps);
    let CancelChoice::Send(cmd) = choice else {
        panic!("the cancel waits for an acknowledgement");
    };
    let auth = link.reg().authorize(acct, cmd).unwrap();
    let cmd = auth.command().clone();
    (link.submit(orders, auth).unwrap(), cmd)
}

/// FBC-1ef2 on the wire, through fbc-live's link: under the mode two quotes rest and the first's
/// cancel goes unanswered, so it ends `Unknown` and puts its order on fbc-oms's Unknown ladder.
/// `Link::ladder` queries the order, the stub answers in a `get_order_response` with `left` of its
/// 0.02, and the cancel of the second quote, sent behind the query on the same connection, is
/// answered behind that answer and ends its order: the epoch is open. The answer pushed nothing,
/// so the first order stays open, resting whole, with no part filled, and its query ends `Unknown`
/// at its deadline; the ladder then wants a resync and queries no more, and a later cancel of the
/// first order ends it.
async fn the_ladder_queries(what: &str, left: &'static str) {
    let dir = dir(what);
    let symbol = setup::spec().venue_symbol;
    let xmpl = setup::XMPL;
    let two = Lots::new(2).unwrap();
    let book = Book {
        queried: Some(left),
        ..Book::default()
    };
    let (server, _pusher) = stub_of(EMPTY_PAGE, FLAT, book).await;
    let cfg = session_cfg(&server, PRODUCTION_SUPERVISED);
    let (mut session, control, orders, link, acct) = linked(&cfg);
    let ns = NamespaceLease::acquire(&dir.0, acct, NS).unwrap();
    let mut mint = CidMint::new(
        ns,
        fbc_venue_qfex::exec::CLIENT_ID_FORMAT,
        0,
        0,
        WallNs(1_760_000_000_000_000_000),
    );
    let (first, second) = (mint.mint().unwrap(), mint.mint().unwrap());
    let mut control = Some(control);
    // Waits for `rpc`'s answers, `want`, with the first epoch still open.
    let answered = async |rpc: RpcId, want: &[SubmitOutcome]| {
        until("an answer", &link, |link| {
            let ended = (link.notes().iter()).any(|n| matches!(n, Note::EpochEnd { .. }));
            assert!(!ended, "{what}: the epoch ended\n{:#?}", link.notes());
            outcomes(link, rpc).len() >= want.len()
        })
        .await;
        assert_eq!(outcomes(&link.borrow(), rpc), want, "{what}");
    };
    let resting = || link.borrow().registry().resting_on(xmpl, Side::Buy);
    let script = async {
        until("the session may place", &link, |_| orders.may_place()).await;
        let lease = MarketLease::acquire(&dir.0, Qfex.id(), LABEL, &symbol).unwrap();
        let started = link.borrow_mut().reg().start(xmpl, Leases::market(lease));
        started.unwrap();
        for (cid, px) in [(first, 20_050), (second, 20_040)] {
            let placed = {
                let mut link = link.borrow_mut();
                let quote = post_only(cid, Side::Buy, 2, px, false);
                let cmd = link.reg().place(quote).unwrap();
                let auth = link.reg().authorize(acct, cmd).unwrap();
                link.submit(&orders, auth).unwrap()
            };
            let levels = [accepted(AckLevel::Provisional), accepted(AckLevel::Final)];
            answered(placed, &levels).await;
        }
        let lost = cancel_ours(&link, &orders, acct, first);
        answered(lost, &[SubmitOutcome::Unknown]).await;

        // The ladder's pass queries the first order alone, then the second is cancelled.
        let (now, _) = orders.now();
        let pass = link.borrow_mut().ladder(&orders, now);
        let [(cid, query)] = pass.queries[..] else {
            panic!("{what}: one query: {pass:?}");
        };
        assert_eq!(cid, first, "{what}");
        let gone = cancel_ours(&link, &orders, acct, second);
        answered(gone, &[accepted(AckLevel::Final)]).await;
        until("the second order's end", &link, |link| {
            link.live_on(xmpl) == [first]
        })
        .await;

        // The stub answered the query before that cancel, and the answer moved nothing.
        {
            let link = link.borrow();
            let rec = link.registry().get(first).unwrap();
            assert_eq!(rec.state(), OrdState::Open, "{what}");
            assert!(rec.unknown_since().is_some(), "{what}: still on the ladder");
            assert_eq!((rec.cum_venue(), rec.cum_fills()), (Lots::ZERO, Lots::ZERO));
            assert!(orders.may_place(), "{what}: the epoch is open");
        }
        assert_eq!(resting(), Some(two), "{what}: the first order rests whole");

        // The query ends Unknown at its deadline; the ladder turns to resyncs.
        until("the query's end", &link, |link| {
            link.ladder_notes().len() == 2
        })
        .await;
        let notes = link.borrow_mut().take_ladder_notes();
        assert!(
            matches!(
                notes[..],
                [
                    LadderNote::Query { cid: asked, rpc, of: Queried::Ladder },
                    LadderNote::QueryAnswer {
                        cid: told,
                        rpc: answered,
                        read: QueryRead::Outcome(SubmitOutcome::Unknown),
                        ..
                    },
                ] if (asked, rpc) == (first, query) && (told, answered) == (first, query)
            ),
            "{what}: {notes:#?}"
        );
        let pass = link.borrow_mut().ladder(&orders, now);
        let waits = LadderPass {
            resync_wanted: true,
            ..LadderPass::default()
        };
        assert_eq!(pass, waits, "{what}: queried once");
        assert_eq!(resting(), Some(two), "{what}");

        let gone = cancel_ours(&link, &orders, acct, first);
        answered(gone, &[accepted(AckLevel::Final)]).await;
        until("the first order's end", &link, |link| {
            link.live_on(xmpl).is_empty()
        })
        .await;
        assert_eq!(resting(), Some(Lots::ZERO), "{what}");
        assert_eq!(problems(&link.borrow()), Vec::<String>::new(), "{what}");
        drop(control.take());
    };
    let (ran, ()) = tokio::join!(session.run(), script);
    ran.unwrap();
    let counters = session.counters();
    assert_eq!(
        (counters.attempts, counters.decode_errors),
        (1, 0),
        "{what}"
    );
    drop(session);
    assert_eq!(server.connections().len(), 1, "{what}");
    assert!(server.failures().is_empty(), "{what}");
    let sent = kinds(&server, 0);
    let want = [
        "add_order",
        "add_order",
        "cancel_order",
        "get_order",
        "cancel_order",
        "cancel_order",
    ];
    assert_eq!(sent[6..], want, "{what}");
}

#[tokio::test]
async fn the_ladders_query_is_answered_open_and_the_other_order_cancels_on_the_same_connection() {
    the_ladder_queries("queried-open", "0.02").await;
}

#[tokio::test]
async fn the_ladders_query_is_answered_part_filled_and_the_first_order_still_rests_whole() {
    the_ladder_queries("queried-part-filled", "0.01").await;
}

/// Decision 0176's Consequences on the wire, under each production mode and through fbc-live's
/// link: of a post-only quote of 1.00 the venue trades 0.30 and then 0.20, each `FILLED` stating
/// its trade's quantity and what is left of the order. fbc-oms keeps the order's total, 1.00, and
/// rests the 0.50 left; the order and the epoch go on, with no decode error.
#[tokio::test]
async fn fbc_oms_keeps_an_orders_total_and_what_rests_of_it_through_its_partial_fills() {
    let lots = |n| Lots::new(n).unwrap();
    let xmpl = setup::XMPL;
    for mode in [PRODUCTION_SUPERVISED, PRODUCTION_RECONNECTING] {
        let dir = dir(&format!("parts-{mode}"));
        let book = Book {
            parts: true,
            ..Book::default()
        };
        let (server, _pusher) = stub_of(EMPTY_PAGE, FLAT, book).await;
        let cfg = session_cfg(&server, mode);
        let (mut session, control, orders, link, acct) = linked(&cfg);
        let ns = NamespaceLease::acquire(&dir.0, acct, NS).unwrap();
        let mut mint = CidMint::new(
            ns,
            fbc_venue_qfex::exec::CLIENT_ID_FORMAT,
            0,
            0,
            WallNs(1_760_000_000_000_000_000),
        );
        let cid = mint.mint().unwrap();
        let mut control = Some(control);
        let script = async {
            until("the session may place", &link, |_| orders.may_place()).await;
            let symbol = setup::spec().venue_symbol;
            let lease = MarketLease::acquire(&dir.0, Qfex.id(), LABEL, &symbol).unwrap();
            {
                let mut link = link.borrow_mut();
                link.reg().start(xmpl, Leases::market(lease)).unwrap();
                let quote = post_only(cid, Side::Buy, 100, 20_050, false);
                let cmd = link.reg().place(quote).unwrap();
                let auth = link.reg().authorize(acct, cmd).unwrap();
                link.submit(&orders, auth).unwrap();
            }
            until("both trades", &link, |link| {
                link.registry().get(cid).unwrap().cum_venue() == lots(50)
            })
            .await;
            let link = link.borrow();
            let rec = link.registry().get(cid).unwrap();
            assert_eq!(rec.qty(), lots(100), "{mode}");
            assert_eq!(rec.state(), OrdState::PartiallyFilled, "{mode}");
            let resting = link.registry().resting_on(xmpl, Side::Buy);
            assert_eq!(resting, Some(lots(50)), "{mode}");
            assert_eq!(link.live_on(xmpl), [cid], "{mode}");
            assert_eq!(problems(&link), Vec::<String>::new(), "{mode}");
            assert!(orders.may_place(), "{mode}: the epoch is open");
            drop(control.take());
        };
        let (ran, ()) = tokio::join!(session.run(), script);
        ran.unwrap();
        let counters = session.counters();
        assert_eq!(
            (counters.attempts, counters.decode_errors),
            (1, 0),
            "{mode}"
        );
    }
}

/// A handler that keeps what it heard, then hands each call on to fbc-live's link.
struct Recorded {
    heard: Heard,
    link: LinkHandler,
}

impl ExecHandler for Recorded {
    fn on_exec(&mut self, env: Envelope<ExecEvent>) {
        self.heard.0.borrow_mut().push(env.body.clone());
        self.link.on_exec(env);
    }

    fn on_epoch_end(&mut self, key: ConnKey) {
        self.link.on_epoch_end(key);
    }

    fn on_submitted(&mut self, handle: SubmitHandle) {
        self.link.on_submitted(handle);
    }

    fn on_unprotected(&mut self, orders: &[VenueOrderSnapshot]) {
        self.link.on_unprotected(orders);
    }

    fn on_decode_error(&mut self, key: ConnKey) {
        self.link.on_decode_error(key);
    }
}

/// A replay's handler: what it heard.
struct Replayed(Heard);

impl ExecHandler for Replayed {
    fn on_exec(&mut self, env: Envelope<ExecEvent>) {
        self.0.0.borrow_mut().push(env.body);
    }
}

/// A key for a journal's keyed hashes.
fn redaction_key() -> Arc<RedactionKey> {
    Arc::new(RedactionKey::new(&[17; 32]).unwrap())
}

/// What decoder replay of the journal in `journal` under `cfg` hears, each command it encodes
/// supplied by its request id from `sent`.
fn replay_of(
    cfg: &VenueConfig,
    sent: HashMap<RpcId, VenueCommand>,
    journal: &std::path::Path,
) -> Vec<ExecEvent> {
    let config = ExecReplayConfig {
        venue: &Qfex,
        cfg: cfg.clone(),
        creds: setup::secrets(),
        ns: NS,
        specs: setup::specs(),
        conn: 0,
        compare_outbound: true,
        dead_man: None,
        dead_man_authority: None,
    };
    let heard = Heard::default();
    let (mut replay, _control) = ExecReplay::new(config, Replayed(heard.clone())).unwrap();
    replay.set_commands(move |rpc| sent.get(&rpc).cloned());
    replay
        .run(JournalReader::open(journal, 0).unwrap())
        .unwrap();
    assert!(replay.exact().unwrap().is_exact());
    heard.events()
}

/// FBC-zvaz on the wire (decision 0177), under `production_reconnecting` and through fbc-live's
/// link, the stub ending orders as the record says QFEX does. A first quote rests. A second is
/// refused as crossing, another order's position between its `ACK` and its `CANCELLED`: the link
/// notes one asynchronous reject, then the order's end. A third is cancelled by the venue right
/// after its `ACK`: it ends `Canceled(Venue)` with no asynchronous reject. Then two cancels of
/// the first go out together, answered by one `CANCELLED` and one `NO_SUCH_ORDER`: both are
/// accepted at Final, once each and neither `Unknown`, past their deadline too, and the order
/// ends once. The link notes no problem and no cancel not ours on the way, nothing rests in
/// fbc-oms at the end, and the session's journal, replayed, gives the same events.
#[tokio::test]
async fn a_crossing_quote_a_venue_cancel_and_two_cancels_of_one_order_reach_the_link_as_such() {
    let dir = dir("ends");
    let symbol = setup::spec().venue_symbol;
    let xmpl = setup::XMPL;
    let book = Book {
        ends: true,
        ..Book::default()
    };
    let (server, _pusher) = stub_of(EMPTY_PAGE, FLAT, book).await;
    let cfg = session_cfg(&server, PRODUCTION_RECONNECTING);
    let heard = Heard::default();
    let (mut session, control, orders, link, acct) = linked_through(&cfg, |link| Recorded {
        heard: heard.clone(),
        link,
    });
    let journal = dir.0.join("journal");
    let sink = SinkConfig {
        budget_bytes: 16 << 20,
        soft_limit_pct: 90,
    };
    let (queue, drain) = journal_queue(sink, redaction_key()).unwrap();
    let writer = JournalWriter::create(&journal, 0, redaction_key()).unwrap();
    session.set_journal(Journal::new(Rc::new(RefCell::new(queue))));
    let writer = drain.spawn(writer).unwrap();

    let ns = NamespaceLease::acquire(&dir.0, acct, NS).unwrap();
    let mut mint = CidMint::new(
        ns,
        fbc_venue_qfex::exec::CLIENT_ID_FORMAT,
        0,
        0,
        WallNs(1_760_000_000_000_000_000),
    );
    let quotes: Vec<ClientOrderId> = (0..3).map(|_| mint.mint().unwrap()).collect();
    let [rests, crosses, taken] = quotes[..] else {
        unreachable!()
    };
    let state = |cid| link.borrow().registry().get(cid).unwrap().state();
    let mut sent = HashMap::new();
    let mut control = Some(control);
    let script = async {
        until("the session may place", &link, |_| orders.may_place()).await;
        let lease = MarketLease::acquire(&dir.0, Qfex.id(), LABEL, &symbol).unwrap();
        let started = link.borrow_mut().reg().start(xmpl, Leases::market(lease));
        started.unwrap();
        let passed = [accepted(AckLevel::Provisional), accepted(AckLevel::Final)];
        for (cid, px) in [(rests, 20_050), (crosses, 20_040), (taken, 20_030)] {
            let placed = {
                let mut link = link.borrow_mut();
                let quote = post_only(cid, Side::Buy, 2, px, false);
                let cmd = link.reg().place(quote).unwrap();
                let auth = link.reg().authorize(acct, cmd).unwrap();
                let cmd = auth.command().clone();
                let rpc = link.submit(&orders, auth).unwrap();
                sent.insert(rpc, cmd);
                rpc
            };
            until("the quote's end", &link, |link| {
                let ended = cid == rests || link.registry().get(cid).unwrap().state().is_terminal();
                outcomes(link, placed).len() == 2 && ended
            })
            .await;
            assert_eq!(outcomes(&link.borrow(), placed), passed);
        }
        let by_venue = OrdState::Terminal(TerminalKind::Canceled(CancelReason::Venue));
        assert_eq!((state(crosses), state(taken)), (by_venue, by_venue));
        let crossing = Reject {
            kind: RejectKind::PostOnlyWouldCross,
            venue_code: None,
            raw: "CANCELLED".into(),
        };
        assert_eq!(refusals(&link.borrow()), [(crosses, crossing)]);
        assert_eq!(link.borrow().live_on(xmpl), [rests]);

        let cancels = [(); 2].map(|()| {
            let (rpc, cmd) = submit_cancel(&link, &orders, acct, rests);
            sent.insert(rpc, cmd);
            rpc
        });
        until("the first quote's end", &link, |link| {
            link.live_on(xmpl).is_empty()
        })
        .await;
        // Past the cancels' deadline, the setup's 2500 ms: neither is answered again.
        tokio::time::sleep(Duration::from_millis(2_750)).await;
        for rpc in cancels {
            assert_eq!(outcomes(&link.borrow(), rpc), [accepted(AckLevel::Final)]);
        }
        assert_eq!(state(rests), by_venue);
        let link = link.borrow();
        assert_eq!(refusals(&link).len(), 1);
        assert_eq!(problems(&link), Vec::<String>::new());
        assert!(!link.cancels_not_ours_seen(), "{:#?}", link.notes());
        assert!(
            !(link.notes().iter()).any(|note| matches!(
                note,
                Note::CancelNotOurs { .. } | Note::Orphan { .. } | Note::EpochEnd { .. }
            )),
            "{:#?}",
            link.notes()
        );
        assert_eq!(
            link.registry().resting_on(xmpl, Side::Buy),
            Some(Lots::ZERO)
        );
        drop(control.take());
    };
    let (ran, ()) = tokio::join!(session.run(), script);
    ran.unwrap();
    let counters = session.counters();
    assert_eq!((counters.attempts, counters.decode_errors), (1, 0));
    drop(session);
    writer.close().unwrap();
    assert!(server.failures().is_empty());
    let want = [
        "add_order",
        "add_order",
        "add_order",
        "cancel_order",
        "cancel_order",
    ];
    assert_eq!(kinds(&server, 0)[7..], want);

    // The refusal comes after the place's final acceptance, and right before its order's end.
    let events = heard.events();
    let at = (events.iter())
        .position(|e| matches!(e, ExecEvent::AsyncReject { .. }))
        .unwrap();
    assert!(
        matches!(&events[at + 1], ExecEvent::Order(u)
            if u.cid == Some(CidMatch::Ours(crosses))
                && u.state == VenueOrderState::Canceled(CancelReason::Venue)),
        "{events:#?}"
    );
    assert_eq!(replay_of(&cfg, sent, &journal), events);
}

/// The contrast the flip makes (0055, 0067): the very flat snapshot the session's start gives
/// seeds the market and lets Start arm under the supervised caps, and seeds nothing under the
/// probe's untrustworthy caps, where Start stays refused with no hand seed.
#[test]
fn a_flat_snapshot_seeds_under_the_supervised_caps_and_not_under_the_probes() {
    let dir = dir("contrast");
    let symbol = setup::spec().venue_symbol;
    let flat = ResyncSnapshot {
        watermark: WallNs(1_000),
        requested_at: MonoNs(1_000),
        orders: Vec::new(),
        positions: Vec::new(),
    };
    let key = OrderKey {
        venue: None,
        ingest: 1,
    };
    for (order, seeds) in [
        (supervised_exec_caps().order, true),
        (probe_exec_caps().order, false),
    ] {
        let mut reg = fresh_registry(&order, AccountKey::new(1));
        reg.resync(&ladder(), &order, &flat, key).unwrap();
        let lease = MarketLease::acquire(&dir.0, Qfex.id(), LABEL, &symbol).unwrap();
        let started = reg.start(setup::XMPL, Leases::market(lease));
        if seeds {
            assert!(started.is_ok(), "{started:?}");
            assert_eq!(reg.position(setup::XMPL), Some(SignedLots(0)));
            reg.disarm(setup::XMPL);
        } else {
            assert_eq!(
                started.err(),
                Some(ArmRefusal::PositionUnknown(setup::XMPL))
            );
            assert_eq!(reg.position(setup::XMPL), None);
        }
    }
}
