//! FBC-rpu3's done line, but for the conformance suite (`tests/conformance.rs`) and the guard on the
//! origins (`tests/factory.rs`):
//! [`MonacoExec`](fbc_venue_monaco::exec::MonacoExec) on hand-built frames and answers
//! (`fixtures/monaco/{auth,exec,private}/`), driven as the runtime drives it (`tests/wire/`).

mod common;
mod orders;
#[path = "conformance/setup.rs"]
mod setup;
mod sign_in;
mod signing_vectors;
mod wire;

use std::time::Duration;

use common::{BTC, ETH, ETH_ID, btc_px};
use fbc_conformance::suite;
use fbc_core::{
    CancelReason, CidMatch, ConnState, DecodeError, Effect, ExchNs, ExecCodec, ExecEvent,
    FillEvent, FillIdent, FillOrigin, HttpFailure, Inbound, Liquidity3, Lots, Money, MonoNs,
    NotSentReason, OpKind, OrderUpdate, PxExact, RateCharge, RawFrame, Reject, RejectKind, Side,
    SignedLots, SubmitOutcome, TrafficClass, VenueCommand, VenueFillKind, VenueOrderState, WallNs,
    dispatch,
};
use fbc_oms::{
    Admission, FillLedger, FillTime, LedgerConfig, OrdState, OrderKey, Registry, TerminalKind,
};
use fbc_runtime::DeadManSettings;
use fbc_venue_monaco::Monaco;
use orders::{OID, both, cancel, cid, ioc, order, reply, vid};
use serde_json::{Value, json};
use sign_in::{START, TIMEOUT};
use wire::{LAG, RECHECK, STREAM, Wire, change, event, flat, oid, order_list, private};

/// The matching time of every trade of the fixtures.
const MATCHED: ExchNs = ExchNs(1_790_000_001_400_000_000);

const fn lots(n: i64) -> Lots {
    match Lots::new(n) {
        Some(lots) => lots,
        None => panic!("a count"),
    }
}

/// The order updates among `events`.
fn updates(events: &[ExecEvent]) -> Vec<&OrderUpdate> {
    let mut updates = Vec::new();
    for event in events {
        if let ExecEvent::Order(update) = event {
            updates.push(update);
        }
    }
    updates
}

/// The fills among `events`.
fn fills(events: &[ExecEvent]) -> Vec<&FillEvent> {
    let mut fills = Vec::new();
    for event in events {
        if let ExecEvent::Fill(fill) = event {
            fills.push(fill);
        }
    }
    fills
}

/// What a fill came to: its trade, tick, lots, fee in billionths and whether it was replayed.
fn said(fill: &FillEvent) -> (String, i64, i64, i128, bool) {
    let FillIdent::Venue { fill: id, .. } = &fill.ident else {
        panic!("{fill:?}");
    };
    let FillOrigin::Order { px, .. } = fill.origin else {
        panic!("{fill:?}");
    };
    let fee = fill.fee.cost().nanos;
    let qty = fill.qty.get();
    (id.as_str().to_owned(), px.0, qty, fee, fill.replay)
}

fn trade(n: usize) -> String {
    format!("7ade0000-0000-4000-8000-{n:012}")
}

/// The three trades of `order_taker_fill_of_three.json`, as the history lists them.
fn three() -> Vec<(String, i64, i64, i128, bool)> {
    [
        (3, 6_200_050, 70, 19_530_200),
        (2, 6_199_950, 30, 8_369_900),
        (1, 6_199_900, 50, 13_949_800),
    ]
    .map(|(n, px, qty, fee)| (trade(n), px, qty, fee, true))
    .into()
}

/// A page of trades: `trades_maker.json`'s, each changed.
fn page(rows: impl IntoIterator<Item = Value>) -> Value {
    let one = private("trades_maker");
    let row = |changes| {
        let mut row = one["trades"][0].clone();
        change(&mut row, changes);
        row
    };
    let rows: Vec<Value> = rows.into_iter().map(row).collect();
    json!({"trades": rows, "nextPageToken": "made-up-token/5=="})
}

// The connection.

#[test]
fn it_signs_in_authenticates_and_is_live_once_each_channel_has_its_baseline() {
    let mut wire = Wire::new();
    wire.open();
    assert_eq!(
        wire.try_send(1, &VenueCommand::Place(order())),
        Err(NotSentReason::Disconnected)
    );
    wire.sign_in();
    let sent = wire.written();
    assert_eq!(sent.len(), 1);
    assert_eq!(sent[0]["type"], "Authenticate");
    assert_eq!(sent[0]["timestamp"], START / 1_000_000);

    // A repeat asks for nothing more.
    wire.frame(&private("authenticated"));
    wire.frame(&private("authenticated"));
    let subscribe = json!({"type": "Subscribe", "channels": ["orders", "positions", "account"]});
    assert_eq!(wire.written(), [subscribe]);
    wire.frame(&json!({"type": "Subscribed", "channels": ["orders", "positions", "account"]}));

    wire.frame(&private("orders_snapshot"));
    // One Monaco cannot read is as good: its live frames flow, and the resync reads its rows.
    wire.frame(
        &json!({"type": "Error", "code": "SNAPSHOT_UNAVAILABLE", "message": "made up",
        "channel": "positions"}),
    );
    assert!(!wire.is_live());
    assert_eq!(
        wire.try_send(1, &VenueCommand::Place(order())),
        Err(NotSentReason::Disconnected)
    );
    wire.frame(&private("account_snapshot"));
    assert!(wire.is_live());
    wire.try_send(1, &VenueCommand::Place(order())).unwrap();
    assert!(wire.reconnects.is_empty());

    // It pings, so Monaco's edge keeps the socket open.
    wire.advance(Duration::from_secs(20));
    let ping = json!({"type": "Ping"});
    assert_eq!(wire.written(), [ping.clone(), ping]);
    wire.frame(&json!({"type": "Pong"}));
    assert!(wire.reconnects.is_empty());
}

#[test]
fn a_reconnect_uses_the_session_it_holds() {
    let mut wire = Wire::ready();
    wire.drop_connection();
    wire.open();
    assert!(wire.asked.is_empty(), "no sign-in: {:?}", wire.asked);
    assert_eq!(wire.written()[0]["type"], "Authenticate");
}

#[test]
fn a_handshake_monaco_does_not_answer_is_given_up_after_the_rest_timeout() {
    for answered in [false, true] {
        let mut wire = Wire::new();
        wire.open();
        wire.sign_in();
        if answered {
            wire.advance(TIMEOUT / 2);
            wire.frame(&private("authenticated"));
            wire.frame(&private("orders_snapshot"));
        }
        wire.advance(TIMEOUT - Duration::from_nanos(1));
        assert!(wire.reconnects.is_empty());
        wire.advance(Duration::from_nanos(1));
        assert_eq!(wire.reconnects.len(), 1, "{answered}");
        // What comes after it is for no connection.
        wire.frame(&private("authenticated"));
        assert!(wire.events().is_empty());
    }
}

/// A sign-in that will not pass by itself stops, and only an opening starts another.
#[test]
fn a_sign_in_that_stopped_is_started_again_by_a_reconnect() {
    let mut wire = Wire::new();
    wire.open();
    wire.answer(403, sign_in::answer("refusal"));
    assert!(wire.is_closed());
    assert_eq!(wire.reconnects.len(), 1);
    wire.events();
    wire.drop_connection();
    wire.advance(Duration::from_secs(60));
    wire.up();
}

#[test]
fn a_session_that_ends_ends_the_connection() {
    let error = |code: &str| json!({"type": "Error", "code": code, "message": "made up"});
    // The next opening signs in again, and never uses the refused one.
    let signs_in_again = |wire: &mut Wire| {
        assert_eq!(wire.reconnects.len(), 1);
        wire.drop_connection();
        wire.advance(Duration::from_secs(60));
        wire.open();
        assert_eq!(wire.asked.len(), 1);
        assert!(wire.asked[0].path().contains("/auth/"), "{:?}", wire.asked);
        assert!(wire.written().is_empty());
        wire.sign_in();
        assert_eq!(wire.written()[0]["type"], "Authenticate");
    };
    // Monaco refuses it on the socket.
    let mut wire = Wire::ready();
    wire.frame(&error("SESSION_INVALID"));
    let refused = Reject {
        kind: RejectKind::Other,
        venue_code: Some("SESSION_INVALID".into()),
        raw: "made up".into(),
    };
    let closed = ExecEvent::Conn {
        stream: STREAM,
        state: ConnState::Closed,
    };
    assert_eq!(
        wire.events(),
        [ExecEvent::UncorrelatedError(refused), closed]
    );
    signs_in_again(&mut wire);

    // So does a refusal of a request signed with it.
    let mut wire = Wire::ready();
    wire.ask(1, &VenueCommand::Place(order()), 401, "Unauthorized");
    assert!(wire.is_closed());
    signs_in_again(&mut wire);

    // And of a read, in the resync or not.
    let mut wire = Wire::ready();
    wire.drop_connection();
    wire.up();
    wire.resync();
    wire.answer(401, "Unauthorized");
    assert!(wire.is_closed());
    signs_in_again(&mut wire);

    let mut wire = Wire::ready();
    wire.frame(&private("order_taker_fill_of_three"));
    wire.answer(401, "Unauthorized");
    assert!(wire.is_closed());
    signs_in_again(&mut wire);

    // An on-demand resync says it failed, and the sign-in its refusal starts ends the epoch.
    let mut wire = Wire::ready();
    wire.resync();
    let watermark = WallNs(wire.wall);
    wire.answer(401, "Unauthorized");
    assert_eq!(wire.events(), [ExecEvent::ResyncFailed { watermark }]);
    signs_in_again(&mut wire);
}

/// A session is refreshed on a live connection, which lives on with it, and ends with it when the
/// refresh is refused.
#[test]
fn a_refresh_keeps_the_connection_and_one_refused_ends_it() {
    let mut wire = Wire::ready();
    let refresh = |wire: &mut Wire| {
        while wire.asked.is_empty() {
            wire.advance(Duration::from_secs(1));
        }
        assert!(wire.asked[0].path().contains("/auth/"), "{:?}", wire.asked);
        assert_eq!(wire.asked[0].req.method, fbc_core::HttpMethod::Post);
    };
    refresh(&mut wire);
    let later = wire.wall / 1_000_000_000 + 900;
    let answer = sign_in::changed("refresh", |v| v["expiresAt"] = json!(later));
    wire.answer(200, answer);
    wire.advance(Duration::from_secs(5));
    assert!(wire.reconnects.is_empty());
    wire.try_send(1, &VenueCommand::Place(order())).unwrap();
    wire.asked.clear();

    refresh(&mut wire);
    wire.answer(401, "Unauthorized");
    assert!(wire.is_closed());
    assert_eq!(wire.reconnects.len(), 1);
    // With no session nothing is sent.
    assert_eq!(
        wire.try_send(2, &VenueCommand::Place(order())),
        Err(NotSentReason::Disconnected)
    );
}

#[test]
fn a_refusal_of_the_private_stream_ends_the_connection_and_any_other_is_reported() {
    let error = |code: &str| json!({"type": "Error", "code": code, "message": "made up"});
    for code in [
        "AUTH_REQUIRED",
        "SUBSCRIPTION_LIMIT",
        "INVALID_SUBSCRIPTION",
        "CONNECTION_LIMIT",
        "ACCOUNT_RESTRICTED",
        "MESSAGE_RATE_LIMIT",
    ] {
        let mut wire = Wire::ready();
        wire.frame(&error(code));
        assert!(wire.is_closed(), "{code}");
        assert_eq!(wire.reconnects.len(), 1, "{code}");
        assert_eq!(
            wire.limited.len(),
            usize::from(code == "MESSAGE_RATE_LIMIT")
        );
    }
    let mut wire = Wire::ready();
    wire.frame(&error("ADDED_LATER"));
    assert!(matches!(
        &wire.events()[..],
        [ExecEvent::UncorrelatedError(refused)] if refused.venue_code.as_deref() == Some("ADDED_LATER")
    ));
    assert!(wire.reconnects.is_empty());

    // Before it is live any of them does, since nothing else will end the handshake. Its message
    // is left out, as the journal keeps none.
    let mut wire = Wire::new();
    wire.open();
    wire.sign_in();
    wire.frame(&error("ADDED_LATER"));
    let ExecEvent::UncorrelatedError(refused) = &wire.events()[0] else {
        panic!("the refusal");
    };
    assert_eq!(&*refused.raw, "");
    assert_eq!(wire.reconnects.len(), 1);
}

// Each event.

/// Our order as an event states it.
fn stated(state: VenueOrderState, filled: i64) -> OrderUpdate {
    OrderUpdate {
        cid: Some(CidMatch::Ours(cid(0))),
        vid: Some(vid(OID)),
        inst: BTC,
        side: Side::Buy,
        state,
        cum_filled: lots(filled),
        px: Some(btc_px("62000.5")),
        qty: Some(lots(150)),
        post_only: None,
        reduce_only: None,
    }
}

#[test]
fn each_order_event_states_the_order() {
    use VenueOrderState::{Canceled, Expired, Filled, Open};
    let post_only = |update| OrderUpdate {
        post_only: Some(true),
        ..update
    };
    let placed = OrderUpdate {
        reduce_only: Some(false),
        ..post_only(stated(Open, 0))
    };
    let reduced = OrderUpdate {
        qty: Some(lots(100)),
        ..stated(Open, 50)
    };
    for (name, version, want) in [
        ("order_placed", 918_342, placed),
        ("order_matched_nothing", 918_342, stated(Open, 0)),
        ("order_maker_fill", 918_400, post_only(stated(Open, 50))),
        ("order_taker_fill_of_three", 918_342, stated(Filled, 150)),
        ("order_partially_cancelled", 918_500, reduced),
        (
            "order_cancelled",
            918_600,
            stated(Canceled(CancelReason::Requested), 50),
        ),
        (
            "order_rejected",
            918_342,
            stated(Canceled(CancelReason::Unfilled), 0),
        ),
        ("order_expired", 918_700, stated(Expired, 50)),
    ] {
        let mut wire = Wire::ready();
        wire.frame(&private(name));
        let pushed = wire.metas();
        let (meta, event) = &pushed[0];
        assert_eq!(*event, ExecEvent::Order(want), "{name}");
        assert_eq!(meta.venue_seq, Some(version), "{name}");
        assert_eq!(meta.exch_ts, Some(ExchNs(1_790_000_001_500_000_000)));
        let more = usize::from(name == "order_maker_fill");
        assert_eq!(pushed.len(), 1 + more, "{name}");
    }
}

#[test]
fn an_order_event_not_as_documented_is_refused_and_one_not_ours_to_read_passed_over() {
    let mut wire = Wire::ready();
    for (name, changes) in [
        ("order_placed", json!({"quantity": "0"})),
        ("order_placed", json!({"side": "LONG"})),
        ("order_placed", json!({"price": "62000.505"})),
        (
            "order_placed",
            json!({"order_id": "0D0E0000-0000-4000-8000-000000000001"}),
        ),
        (
            "order_partially_cancelled",
            json!({"filled_quantity": null}),
        ),
        ("order_maker_fill", json!({"filled_quantity": "0.002"})),
        ("order_maker_fill", json!({"role": "both"})),
        ("order_maker_fill", json!({"trades_count": null})),
        ("order_maker_fill", json!({"execution_price": "0"})),
        ("order_maker_fill", json!({"fee": "0.0000000001"})),
        // One of our own can only have traded on the grid.
        ("order_maker_fill", json!({"execution_price": "62000.505"})),
    ] {
        let refused = wire.try_frame(&event(name, changes.clone()));
        assert!(
            matches!(refused, Err(DecodeError::Malformed(_))),
            "{name} {changes}"
        );
    }
    let mut unlike = private("order_placed");
    unlike["data"]["order_id"] = oid(2).into();
    assert!(wire.try_frame(&unlike).is_err());
    let mut unknown = private("order_placed");
    unknown["data"]["event_type"] = "OrderAddedLater".into();
    assert!(wire.try_frame(&unknown).is_err());
    assert!(wire.try_text("[]").is_err());
    let binary = dispatch(&orders::caps(), orders::OWN, |scope| {
        let (mut sink, mut fx) = (orders::Sink::default(), fbc_core::Effects::new());
        let frame = RawFrame::Binary(b"{}");
        wire.exec
            .on_frame(STREAM, frame, scope, &wire.specs, &mut sink, &mut fx)
    });
    assert!(binary.is_err());

    wire.frame(&event("order_placed", json!({"trading_mode": "SPOT"})));
    let unheld = "5f0e0000-0000-4000-8000-00000000beef";
    wire.frame(&event("order_placed", json!({"trading_pair_id": unheld})));
    wire.frame(&event("position_open", json!({"trading_pair_id": unheld})));
    assert!(wire.events().is_empty());
}

/// A maker's fill of one trade is that trade: its own price, its rebate below zero.
#[test]
fn a_fill_of_one_trade_is_reported_live() {
    let mut wire = Wire::ready();
    wire.frame(&private("order_maker_fill"));
    let pushed = wire.metas();
    let (meta, event) = &pushed[1];
    let ExecEvent::Fill(fill) = event else {
        panic!("{event:?}");
    };
    assert_eq!(said(fill), (trade(1), 6_200_050, 50, -1_550_000, false));
    assert_eq!((fill.inst, fill.side), (BTC, Side::Buy));
    assert_eq!(fill.liquidity, Liquidity3::Maker);
    assert!(
        matches!(fill.origin, FillOrigin::Order { cid: Some(CidMatch::Ours(c)), .. } if c == cid(0))
    );
    assert_eq!(meta.exch_ts, Some(MATCHED));
    assert_eq!(wire.reads(), [""; 0]);
}

/// A liquidation is the venue's own fill: it changes the position and is on no order of ours, at
/// whatever price it was made.
#[test]
fn a_liquidation_is_the_venues_fill_on_no_order_of_ours() {
    for (origin, kind) in [
        ("LIQUIDATION", VenueFillKind::Liquidation),
        ("ADL", VenueFillKind::Liquidation),
        ("RFQ", VenueFillKind::BlockTrade),
    ] {
        let mut wire = Wire::ready();
        // Its own limit is the venue's too, on the grid or not.
        let changes = json!({"origin": origin, "client_order_id": null, "price": "62000.505",
            "execution_price": "62000.505"});
        wire.frame(&event("order_maker_fill", changes));
        let pushed = wire.events();
        assert_eq!(pushed.len(), 1, "{pushed:?}");
        let px = PxExact::from_decimal(common::dec("62000.505")).unwrap();
        assert_eq!(fills(&pushed)[0].origin, FillOrigin::Venue { kind, px });
    }
}

#[test]
fn a_position_is_the_sum_of_its_buckets_and_a_closed_one_is_flat() {
    let position = |qty, avg_entry: Option<&str>| ExecEvent::Position {
        inst: BTC,
        qty: SignedLots(qty),
        avg_entry: avg_entry.map(|px| PxExact::from_decimal(common::dec(px)).unwrap()),
    };
    let mut wire = Wire::ready();
    wire.frame(&private("position_open"));
    assert_eq!(wire.events(), [position(50, Some("62000.5"))]);
    wire.frame(&private("position_valuation"));
    // Sent again, or one from before it.
    wire.frame(&private("position_open"));
    wire.frame(&event(
        "position_open",
        json!({"version": 918_399, "size": "0.1"}),
    ));
    // A refresh of its collateral ranks nothing.
    wire.frame(&event(
        "position_open",
        json!({"version": null, "size": "0.1"}),
    ));
    assert!(wire.events().is_empty());

    let other = json!({"position_id": "90500000-0000-4000-8000-000000000002", "side": "SHORT",
        "size": "0.002", "version": 5});
    wire.frame(&event("position_open", other));
    assert_eq!(wire.events(), [position(-150, None)]);

    // The size of a closed one is all it traded.
    wire.frame(&private("position_closed"));
    assert_eq!(wire.events(), [position(-200, Some("62000.5"))]);
    // The funding of its last moment does not open it again.
    wire.frame(&event("position_open", json!({"version": 918_900})));
    assert!(wire.events().is_empty());
}

#[test]
fn the_positions_snapshot_closes_what_it_leaves_out_and_never_goes_back_a_version() {
    let mut wire = Wire::ready();
    let row = |changes| event("position_open", changes)["data"]["data"].clone();
    let snapshot = |rows: Value| {
        let mut frame = private("positions_snapshot");
        frame["data"] = rows;
        frame
    };
    let qty = |events: &[ExecEvent]| match events {
        [ExecEvent::Position { qty, .. }] => qty.0,
        other => panic!("{other:?}"),
    };
    wire.frame(&snapshot(json!([row(json!({}))])));
    assert_eq!(qty(&wire.events()), 50);
    wire.frame(&event(
        "position_open",
        json!({"version": 918_401, "size": "0.001"}),
    ));
    assert_eq!(qty(&wire.events()), 100);
    // Read before that change, then after it.
    wire.frame(&snapshot(json!([row(json!({}))])));
    assert_eq!(qty(&wire.events()), 100);
    wire.frame(&snapshot(json!([row(
        json!({"version": 918_401, "size": "0.0005"})
    )])));
    assert_eq!(qty(&wire.events()), 50);
    // The stream stated it on this connection, so an older reading that lacks it closes nothing.
    wire.frame(&snapshot(json!([])));
    assert_eq!(qty(&wire.events()), 50);
    // On the next one it does.
    wire.drop_connection();
    wire.up();
    assert_eq!(positions(&wire.events()), [(BTC, 0)]);
}

/// The market and size of each position reported.
fn positions(events: &[ExecEvent]) -> Vec<(fbc_core::InstrumentId, i64)> {
    let mut all = Vec::new();
    for event in events {
        if let ExecEvent::Position { inst, qty, .. } = event {
            all.push((*inst, qty.0));
        }
    }
    all
}

/// The positions list with `position_open.json`'s position, each of `rows` changed.
fn position_list(rows: impl IntoIterator<Item = Value>) -> Value {
    let one = private("positions_list")["positions"][0].clone();
    let row = |changes| {
        let mut row = one.clone();
        change(&mut row, json!({"side": "LONG", "size": "0.0005"}));
        change(&mut row, changes);
        row
    };
    json!({"positions": rows.into_iter().map(row).collect::<Vec<_>>()})
}

/// Where Monaco cannot read the positions snapshot, none is reported before the resync has read
/// them, and one that closed while the stream was down is not counted with a later one.
#[test]
fn with_no_positions_snapshot_the_resync_gives_the_baseline() {
    let mut wire = Wire::ready();
    wire.frame(&private("position_open"));
    assert_eq!(positions(&wire.events()), [(BTC, 50)]);
    wire.drop_connection();
    wire.open();
    wire.frame(&private("authenticated"));
    wire.frame(&private("orders_snapshot"));
    wire.frame(&private("account_snapshot"));
    wire.frame(
        &json!({"type": "Error", "code": "SNAPSHOT_UNAVAILABLE", "message": "made up",
        "channel": "positions"}),
    );
    assert!(wire.is_live());
    let other = json!({"position_id": "90500000-0000-4000-8000-000000000002", "size": "0.002",
        "version": 5});
    wire.frame(&event("position_open", other));
    assert_eq!(positions(&wire.events()), []);
    wire.resync();
    wire.answer_lists(flat);
    assert_eq!(positions(&wire.events()), [(BTC, 200)]);
}

/// A reading of the positions may be from before the stream was live, so the second look corrects
/// the first; and what ended is opened again by no late frame, on the next connection either.
#[test]
fn the_second_look_corrects_a_position_the_first_reading_had_from_before() {
    let mut wire = Wire::new();
    // It closed as the stream came up, and the first reading is from before that.
    wire.again(|path| match path {
        p if p.contains("/positions?") => position_list([json!({})]),
        p => flat(p),
    });
    assert_eq!(positions(&wire.events()), [(BTC, 50)]);
    wire.look(flat);
    let pushed = wire.events();
    assert_eq!(positions(&pushed), [(BTC, 0)]);
    assert_eq!(pushed.len(), 1, "no resync is reported: {pushed:?}");
    // One opened just before it, which the first reading lacked.
    wire.again(flat);
    wire.events();
    wire.look(|path| match path {
        p if p.contains("/positions?") => position_list([json!({})]),
        p => flat(p),
    });
    assert_eq!(positions(&wire.events()), [(BTC, 50)]);

    wire.frame(&private("position_closed"));
    assert_eq!(positions(&wire.events()), [(BTC, 0)]);
    wire.drop_connection();
    wire.up();
    wire.events();
    let funding = event("position_open", json!({"version": 918_900}));
    wire.frame(&funding);
    assert_eq!(positions(&wire.events()), []);
}

/// Nor by a row that lags, whether or not either says its version.
#[test]
fn no_late_row_opens_a_position_that_ended() {
    for (closed, listed) in [
        (json!({}), json!({"version": null})),
        (json!({"version": null}), json!({"version": null})),
        (json!({"version": null}), json!({"version": 918_900})),
    ] {
        let mut wire = Wire::new();
        wire.again(flat);
        wire.frame(&private("position_open"));
        wire.frame(&event("position_closed", closed.clone()));
        let pushed = wire.events();
        assert_eq!(positions(&pushed).last(), Some(&(BTC, 0)), "{closed}");
        wire.look(|path| match path {
            p if p.contains("/positions?") => position_list([listed.clone()]),
            p => flat(p),
        });
        assert_eq!(positions(&wire.events()), [], "{closed} {listed}");
    }
}

#[test]
fn the_balance_is_the_one_margin_accounts_newest_health() {
    let usdc = common::specs().get(BTC).unwrap().settle_ccy;
    let balance = |equity, free| ExecEvent::Balance {
        equity: Money::new(equity, usdc),
        available: Money::new(free, usdc),
    };
    let mut wire = Wire::new();
    wire.up();
    let first = balance(1_000_000_000_000, 1_000_000_000_000);
    assert!(wire.events().contains(&first));
    let live = |at: &str, sequence, equity: &str| {
        event(
            "account_update",
            json!({"updated_at": at, "sequence": sequence, "equity": equity}),
        )
    };
    // A live one supersedes the snapshot's, whatever its time.
    wire.frame(&live("2026-09-21T13:00:00Z", 1, "999.0000000019"));
    assert_eq!(wire.events(), [balance(999_000_000_001, 996_900_000_000)]);
    wire.frame(&live("2026-09-21T13:00:00Z", 2, "998"));
    assert_eq!(wire.events(), [balance(998_000_000_000, 996_900_000_000)]);
    // An older one says nothing new, nor does the snapshot.
    wire.frame(&live("2026-09-21T12:59:59Z", 9, "1"));
    wire.frame(&private("account_snapshot"));
    let held = balance(998_000_000_000, 996_900_000_000);
    assert_eq!(wire.events(), [held.clone(), held]);
    // Two accounts have no one balance.
    let other = json!({"margin_account_id": "acc00000-0000-4000-8000-000000000002"});
    wire.frame(&event("account_update", other));
    assert!(wire.events().is_empty());
}

// Each fill once.

/// Applies `events` as a consumer does: the orders to the registry, the fills through the ledger.
struct Books {
    reg: Registry,
    ledger: FillLedger,
    ingest: u64,
}

impl Books {
    fn holding(order: fbc_core::NewOrder) -> Books {
        let mut reg = Registry::new();
        reg.insert(order).unwrap();
        let bounds = LedgerConfig {
            max_age: Duration::from_secs(3_600),
            max_entries: 1_000,
        };
        Books {
            reg,
            ledger: FillLedger::new(bounds, WallNs(START)).unwrap(),
            ingest: 0,
        }
    }

    fn apply(&mut self, wire: &mut Wire) {
        for (meta, event) in wire.metas() {
            self.ingest += 1;
            match event {
                ExecEvent::Order(update) => {
                    let key = OrderKey {
                        venue: meta.venue_seq,
                        ingest: self.ingest,
                    };
                    self.reg.apply_update(&update, key);
                }
                ExecEvent::Fill(fill) => {
                    let time = meta.exch_ts.map(|exch| FillTime {
                        exch,
                        kind: meta.exch_ts_kind,
                        aligned: WallNs(exch.0),
                    });
                    if let Admission::Apply(new) =
                        self.ledger.admit(&fill, time, MonoNs(self.ingest))
                    {
                        self.reg.apply_fill(new).unwrap();
                    }
                }
                _ => {}
            }
        }
    }

    fn fills(&self) -> (i64, i64) {
        let filled = self.reg.get(cid(0)).unwrap().filled().get();
        (filled, self.reg.inventory(BTC).0)
    }
}

#[test]
fn a_fill_of_three_trades_is_read_from_the_history_each_at_its_price_and_fee() {
    let mut wire = Wire::ready();
    let mut books = Books::holding(ioc());
    wire.frame(&private("order_taker_fill_of_three"));
    // The event is the first trade's price with the three's size: no fill.
    assert_eq!(fills(&wire.events()).len(), 0);
    let read = format!("/api/v1/accounts/trades?pageSize=1000&orderId={OID}&pageToken=");
    assert_eq!(wire.reads(), [read]);
    wire.answer(200, private("trades_of_three"));
    let pushed = wire.events();
    let got: Vec<_> = fills(&pushed).into_iter().map(said).collect();
    assert_eq!(got, three());
    // Together what the event summed.
    assert_eq!(got.iter().map(|fill| fill.2).sum::<i64>(), 150);
    assert_eq!(got.iter().map(|fill| fill.3).sum::<i128>(), 41_849_900);

    // Heard again on the next connection's history, they are not reported again.
    wire.drop_connection();
    wire.up();
    wire.events();
    wire.resync();
    wire.answer_lists(|path| match path {
        p if p.contains("/trades") => private("trades_of_three"),
        p => flat(p),
    });
    assert_eq!(fills(&wire.events()).len(), 0);

    // The registry counts them too.
    let mut wire = Wire::ready();
    wire.frame(&private("order_taker_fill_of_three"));
    wire.answer(200, private("trades_of_three"));
    books.apply(&mut wire);
    assert_eq!(books.fills(), (150, 150));
}

#[test]
fn a_fill_heard_live_and_read_again_counts_once() {
    let mut wire = Wire::ready();
    let mut books = Books::holding(order());
    wire.frame(&private("order_placed"));
    wire.frame(&private("order_maker_fill"));
    books.apply(&mut wire);
    assert_eq!(books.fills(), (50, 50));

    wire.drop_connection();
    wire.up();
    wire.resync();
    let row = json!({"status": "PARTIALLY_FILLED", "filledQuantity": "0.0005", "version": 918_400});
    wire.answer_lists(|path| match path {
        p if p.contains("/trades") => private("trades_maker"),
        p if p.contains("/orders?") => order_list([row.clone()]),
        p => flat(p),
    });
    assert!(wire.events.iter().any(|(_, e)| *e == ExecEvent::ResyncEnd));
    books.apply(&mut wire);
    assert_eq!(books.fills(), (50, 50));
    // The history before this session's first opening was never asked past.
    assert!(wire.asked.is_empty());
}

/// The history may bring a trade first, and its live event then adds nothing: the trade is not
/// counted twice on its order, which would hide that a later one is owed.
#[test]
fn a_fill_read_first_and_heard_live_after_counts_once() {
    let mut wire = Wire::ready();
    let mut books = Books::holding(order());
    wire.frame(&private("order_placed"));
    wire.again(|path| match path {
        p if p.contains("/trades") => private("trades_maker"),
        p if p.contains("/orders?") => order_list([json!({})]),
        p => flat(p),
    });
    books.apply(&mut wire);
    assert_eq!(books.fills(), (50, 50));
    wire.frame(&private("order_maker_fill"));
    assert_eq!(
        fills(&wire.metas().into_iter().map(|(_, e)| e).collect::<Vec<_>>()).len(),
        0
    );
    assert!(wire.asked.is_empty());
    let more = json!({"filled_quantity": "0.0010", "trades_count": 2, "version": 918_401});
    wire.frame(&event("order_maker_fill", more));
    let read = format!("/api/v1/accounts/trades?pageSize=1000&orderId={OID}&pageToken=");
    assert_eq!(wire.reads(), [read]);
}

/// Ones heard only of their sum are read by the order again until all are listed: a read may lag.
#[test]
fn an_orders_trades_are_read_until_they_come_to_what_it_filled() {
    let mut wire = Wire::ready();
    wire.frame(&private("order_taker_fill_of_three"));
    let all = private("trades_of_three");
    let mut lagging = all.clone();
    lagging["trades"].as_array_mut().unwrap().remove(0);
    wire.answer(200, &lagging);
    // Only a page with no row proves that there is no more.
    wire.answer(200, page([]));
    assert_eq!(fills(&wire.events()).len(), 2);
    assert!(wire.asked.is_empty());
    wire.advance(RECHECK);
    wire.answer(200, &all);
    let pushed = wire.events();
    let got: Vec<_> = fills(&pushed).into_iter().map(said).collect();
    assert_eq!(got, three()[..1]);
    wire.advance(RECHECK * 5);
    assert!(wire.asked.is_empty());

    // A read that fails is made again too, a refusal for its rate holding the reads' budget.
    for (status, body, held) in [
        (500, reply("refusal_plain"), 0),
        (429, reply("refusal_rate"), 1),
        (404, reply("refusal_plain"), 0),
    ] {
        let mut wire = Wire::ready();
        wire.frame(&private("order_taker_fill_of_three"));
        wire.answer(status, body);
        assert_eq!(wire.limited.len(), held);
        wire.advance(RECHECK);
        wire.answer(200, &all);
        assert_eq!(fills(&wire.events()).len(), 3, "{status}");
    }
    // So is one that cannot be read, which is a decode error, and one of another order.
    for body in [
        "{".to_owned(),
        page([json!({"makerOrderId": oid(9)})]).to_string(),
    ] {
        let mut wire = Wire::ready();
        wire.frame(&private("order_taker_fill_of_three"));
        assert!(wire.try_answer(200, body).is_err());
        wire.advance(RECHECK);
        wire.answer(200, &all);
        assert_eq!(fills(&wire.events()).len(), 3);
    }
}

/// An order of more trades than a page holds.
#[test]
fn an_orders_trades_past_a_full_page_are_on_the_next() {
    let mut wire = Wire::ready();
    let filled =
        json!({"quantity": "0.01001", "filled_quantity": "0.01001", "trades_count": 1_001});
    wire.frame(&event("order_taker_fill_of_three", filled));
    let small = |n: usize| {
        json!({"tradeId": trade(n), "quantity": "0.00001", "liquidityRole": "TAKER",
        "takerOrderId": OID, "makerOrderId": oid(9)})
    };
    wire.answer(200, page((1..=1_000).map(small)));
    assert!(fills(&wire.events()).is_empty(), "not before all are read");
    let next = format!(
        "/api/v1/accounts/trades?pageSize=1000&orderId={OID}&pageToken=made-up-token%2F5%3D%3D"
    );
    assert_eq!(wire.reads(), [next]);
    wire.answer(200, page([small(1_001)]));
    assert_eq!(fills(&wire.events()).len(), 1_001);
}

/// Monaco says of a trade against ourselves only that ours was the maker, so its taker order is
/// not read for ever.
#[test]
fn a_self_trade_leaves_neither_order_owing() {
    let mut wire = Wire::ready();
    let taker = json!({"quantity": "0.0005", "filled_quantity": "0.0005", "trades_count": 2,
        "order_id": oid(2), "client_order_id": null});
    wire.frame(&private("order_placed"));
    wire.frame(&event("order_taker_fill_of_three", taker));
    wire.drop_connection();
    wire.up();
    wire.resync();
    let row = json!({"takerOrderId": oid(2)});
    let resting = json!({"status": "PARTIALLY_FILLED", "filledQuantity": "0.0005"});
    // The history lists it under its maker order alone.
    wire.answer_lists(|path| match path {
        p if p.contains(&format!("orderId={}", oid(2))) => page([]),
        p if p.contains("/trades") => page([row.clone()]),
        p if p.contains("/orders?") => order_list([resting.clone()]),
        p => flat(p),
    });
    wire.advance(RECHECK * 3);
    assert_eq!(wire.reads(), [""; 0]);
}

/// What a replacement had filled before was its original's.
#[test]
fn what_an_order_carries_over_from_the_one_it_replaced_is_not_owed() {
    let mut wire = Wire::ready();
    let carried = json!({"filled_quantity": "0.0005", "status": "PARTIALLY_FILLED"});
    wire.frame(&event("order_placed", carried));
    let pushed = wire.events();
    assert_eq!(updates(&pushed)[0].cum_filled, lots(50));
    assert!(wire.asked.is_empty());
}

/// Where its placement was not heard, nothing says that it replaced another, and Monaco lists its
/// own trades alone. So what a read as long after the first as reads lag still leaves out is taken
/// for what it carried over. One whose placement was heard is read until its trades are there.
#[test]
fn a_replacement_first_seen_after_a_reconnect_does_not_owe_for_ever() {
    let carried = json!({"status": "PARTIALLY_FILLED", "filledQuantity": "0.0005",
        "clientOrderId": null});
    for heard in [false, true] {
        let mut wire = Wire::ready();
        if heard {
            wire.frame(&private("order_placed"));
        }
        let lists = |path: &str| match path {
            p if p.contains("/orders?") => order_list([carried.clone()]),
            p => flat(p),
        };
        wire.again(lists);
        let mut reads = 0;
        for _ in 0..10 {
            wire.advance(RECHECK);
            reads += wire
                .asked
                .iter()
                .filter(|a| a.path().contains("orderId="))
                .count();
            wire.answer_lists(lists);
        }
        // Every two seconds, up to the read made ten after the first.
        assert_eq!(reads, if heard { 10 } else { 5 }, "{heard}");
        assert!(fills(&wire.events()).is_empty());
    }
}

// Versions.

/// One step of the exchange can say several things of an order under one version, in order.
#[test]
fn events_of_one_version_are_applied_in_order() {
    let mut wire = Wire::ready();
    let mut books = Books::holding(ioc());
    wire.frame(&event(
        "order_placed",
        json!({"post_only": null, "time_in_force": "IOC"}),
    ));
    books.apply(&mut wire);
    assert_eq!(books.reg.get(cid(0)).unwrap().state(), OrdState::Open);
    let part = json!({"quantity": "0.002"});
    let mut filled = event("order_taker_fill_of_three", part.clone());
    filled["data"]["event_type"] = "OrderPartiallyFilled".into();
    wire.frame(&filled);
    books.apply(&mut wire);
    assert_eq!(
        books.reg.get(cid(0)).unwrap().state(),
        OrdState::PartiallyFilled
    );
    let ended = json!({"version": 918_342, "quantity": "0.002", "filled_quantity": "0.0015",
        "terminal_reason": "PRICE_BAND"});
    wire.frame(&event("order_cancelled", ended));
    books.apply(&mut wire);
    let record = books.reg.get(cid(0)).unwrap();
    assert!(matches!(
        record.state(),
        OrdState::Terminal(TerminalKind::Canceled(_))
    ));
    assert_eq!(record.filled(), lots(150));
}

// The resync.

#[test]
fn a_resync_reads_the_orders_the_positions_and_the_trades_and_reports_them_whole() {
    let mut wire = Wire::new();
    wire.up();
    wire.events();
    wire.resync();
    assert_eq!(
        wire.reads(),
        [
            "/api/v1/orders?tradingMode=MARGIN&status=SUBMITTED,PARTIALLY_FILLED&pageSize=1000&pageToken=",
            "/api/v1/positions?status=OPEN&pageSize=1000&pageToken=",
            "/api/v1/accounts/trades?pageSize=1000&pageToken=",
        ]
    );
    // Each costs one request, may use the safety reserve and has the REST timeout.
    for asked in &wire.asked {
        assert_eq!(asked.timeout, TIMEOUT);
        assert_eq!(asked.class, TrafficClass::Safety);
        assert_eq!(asked.charge, RateCharge::one(OpKind::Rest, None));
    }
    let resting = json!({"status": "PARTIALLY_FILLED", "filledQuantity": "0.0005"});
    // The answers come in any order, and nothing is reported before the last.
    let tags: Vec<_> = wire.asked.iter().map(|asked| asked.tag).collect();
    let bodies = [
        order_list([resting, json!({"tradingMode": "SPOT", "id": oid(8)})]),
        private("positions_list"),
        private("trades_maker"),
    ];
    for i in [2, 0, 1] {
        assert!(wire.events().is_empty());
        let body = bodies[i].to_string();
        wire.try_answer_to(tags[i], orders::answer(200, body.as_bytes()))
            .unwrap();
        // The history reached no trade of before this session, so its next page is asked too.
        if i == 2 {
            let next = wire.asked.back().unwrap().clone();
            assert!(next.path().ends_with("pageToken=made-up-token%2F2%3D%3D"));
            wire.try_answer_to(next.tag, orders::answer(200, br#"{"trades":[]}"#))
                .unwrap();
        }
    }
    let pushed = wire.events();
    let [begin, resync_order, position, fill, end, held] = &pushed[..] else {
        panic!("{pushed:?}");
    };
    let watermark = WallNs(START);
    assert_eq!(*begin, ExecEvent::ResyncBegin { watermark });
    assert!(matches!(resync_order, ExecEvent::ResyncOrder(row)
        if row.vid == vid(OID) && row.cum_filled == lots(50) && row.qty == lots(150)));
    let avg_entry = PxExact::from_decimal(common::dec("62000.5"));
    let short = ExecEvent::ResyncPosition {
        inst: BTC,
        qty: SignedLots(-200),
        avg_entry,
    };
    assert_eq!(*position, short);
    let ExecEvent::Fill(fill) = fill else {
        panic!("{fill:?}");
    };
    assert_eq!(said(fill), (trade(1), 6_200_050, 50, -1_550_000, true));
    assert_eq!(*end, ExecEvent::ResyncEnd);
    // The stream's own snapshot had left it out.
    assert_eq!(positions(core::slice::from_ref(held)), [(BTC, -200)]);
    assert!(wire.asked.is_empty(), "nothing is owed");
}

/// The history is read back to a minute before the last trade it listed, however many pages that
/// takes; the last page has a token too.
#[test]
fn a_full_page_of_trades_is_followed_until_the_last_known_fill() {
    let mut wire = Wire::new();
    wire.up();
    wire.resync();
    let known = json!({"tradeId": trade(5_000), "executedAt": "2026-09-21T14:20:00+00:00",
        "tradingMode": "SPOT"});
    let mut pages = [page([]), page([known])];
    wire.answer_lists(|path| {
        if path.contains("/trades") {
            json!({})
        } else {
            flat(path)
        }
    });
    assert!(wire.asked.is_empty());

    wire.drop_connection();
    wire.up();
    wire.resync();
    wire.answer_lists(|path| match path {
        p if p.contains("/trades") && p.ends_with("pageToken=") => pages[1].clone(),
        p if p.contains("/trades") => pages[0].clone(),
        p => flat(p),
    });
    wire.events();

    // Down again: a full page of trades since, and the rest on the next, with one from the minute
    // before the known one that was written late.
    wire.drop_connection();
    wire.up();
    wire.events();
    wire.resync();
    let at =
        |n: usize, at: &str| json!({"tradeId": trade(n), "executedAt": at, "quantity": "0.00001"});
    pages[0] = page((1..=1_000).map(|n| at(n, "2026-09-21T14:30:00+00:00")));
    pages[1] = page([
        at(1_001, "2026-09-21T14:29:59+00:00"),
        at(1_002, "2026-09-21T14:19:00+00:00"),
        at(1_003, "2026-09-21T14:18:59.999999+00:00"),
    ]);
    let mut asked = 0;
    let row = json!({"status": "PARTIALLY_FILLED", "quantity": "1", "filledQuantity": "0.01002"});
    while let Some(first) = wire.asked.front() {
        let path = first.path();
        let body = match &path {
            p if p.contains("/trades") => {
                asked += 1;
                pages[asked - 1].clone()
            }
            p if p.contains("/orders?") => order_list([row.clone()]),
            p => flat(p),
        };
        wire.answer(200, body);
    }
    assert_eq!(asked, 2);
    let pushed = wire.events();
    assert_eq!(fills(&pushed).len(), 1_002);
    assert_eq!(pushed.last(), Some(&ExecEvent::ResyncEnd));
}

#[test]
fn a_resync_of_the_epoch_that_cannot_be_read_ends_it() {
    for status in [500, 429] {
        let mut wire = Wire::new();
        wire.up();
        wire.events();
        wire.resync();
        wire.answer(status, reply("refusal_rate"));
        assert!(wire.is_closed());
        assert_eq!(wire.reconnects.len(), 1);
    }
    let mut wire = Wire::new();
    wire.up();
    wire.events();
    wire.resync();
    let tag = wire.asked[1].tag;
    wire.try_answer_to(tag, Err(HttpFailure::TimedOut)).unwrap();
    assert!(wire.is_closed());

    // An answer not as documented reports nothing: the session's deadline ends the epoch.
    let full = order_list((1..=1_000).map(|n| json!({"id": oid(n)})));
    let mut two = order_list([]);
    two["algoOrders"] = json!([{}]);
    // One that says it is not all of them.
    let mut short = order_list([]);
    short["total"] = json!(1);
    let mut capped = order_list([]);
    capped["totalCapped"] = json!(true);
    for orders in [
        full,
        two,
        short,
        capped,
        json!({"orders": [1]}),
        order_list([json!({"id": null})]),
    ] {
        let mut wire = Wire::new();
        wire.up();
        wire.events();
        wire.resync();
        assert!(wire.try_answer(200, &orders).is_err());
        while !wire.asked.is_empty() {
            let path = wire.asked[0].path();
            wire.answer(200, flat(&path));
        }
        assert!(wire.events().is_empty());
        assert!(wire.reconnects.is_empty());
    }
}

#[test]
fn an_on_demand_resync_reads_the_orders_and_positions_alone() {
    let mut wire = Wire::ready();
    wire.advance(Duration::from_secs(1));
    let watermark = WallNs(wire.wall);
    wire.resync();
    assert_eq!(wire.reads().len(), 2);
    wire.answer_lists(flat);
    let whole = [ExecEvent::ResyncBegin { watermark }, ExecEvent::ResyncEnd];
    assert_eq!(wire.events(), whole);

    // One that fails says so, and keeps the connection; what is left of it is passed over.
    wire.resync();
    wire.answer(503, reply("refusal_plain"));
    assert_eq!(wire.events(), [ExecEvent::ResyncFailed { watermark }]);
    wire.answer_lists(flat);
    assert!(wire.events().is_empty());
    assert!(wire.reconnects.is_empty());

    // One asked while another runs replaces it.
    wire.resync();
    let late = wire.asked.clone();
    wire.advance(Duration::from_secs(1));
    wire.resync();
    for asked in late {
        let body = flat(&asked.path()).to_string();
        wire.try_answer_to(asked.tag, orders::answer(200, body.as_bytes()))
            .unwrap();
    }
    assert!(wire.events().is_empty());
    wire.answer_lists(flat);
    let watermark = WallNs(wire.wall);
    let whole = [ExecEvent::ResyncBegin { watermark }, ExecEvent::ResyncEnd];
    assert_eq!(wire.events(), whole);
}

/// An order can end before its place is answered, and the answer does not hold it open again.
#[test]
fn a_place_answered_after_its_order_ended_holds_nothing_open() {
    let mut wire = Wire::ready();
    wire.try_send(1, &VenueCommand::Place(order())).unwrap();
    let place = wire.asked[0].tag;
    wire.frame(&private("order_placed"));
    wire.frame(&event("order_cancelled", json!({"filled_quantity": "0"})));
    let body = reply("place_resting");
    wire.try_answer_to(place, orders::answer(200, body.as_bytes()))
        .unwrap();
    wire.resync();
    wire.answer_lists(flat);
    assert!(wire.asked.is_empty());
    assert_eq!(wire.events().last(), Some(&ExecEvent::ResyncEnd));
    wire.advance(RECHECK * 3);
    assert!(wire.asked.is_empty());
}

/// A place whose answer says that it was taken and ended unfilled rests nothing.
#[test]
fn an_order_its_own_answer_ended_is_not_looked_for() {
    let mut wire = Wire::ready();
    let place = VenueCommand::Place(ioc());
    wire.ask(1, &place, 200, &reply("place_unfilled"));
    let pushed = wire.events();
    assert_ne!(updates(&pushed)[0].state, VenueOrderState::Open);
    wire.resync();
    wire.answer_lists(flat);
    assert_eq!(wire.events().len(), 2);
    assert!(wire.asked.is_empty());
}

// Orders that ended unheard.

/// `order_resting.json`, changed.
fn row(changes: Value) -> Value {
    order_list([changes])["orders"][0].clone()
}

fn cancelled() -> Value {
    row(json!({"status": "CANCELLED", "terminalReason": "USER_REQUESTED", "version": 918_900}))
}

/// Brings up the next connection with a flat resync, our order being held open.
fn reconnected() -> Wire {
    let mut wire = Wire::ready();
    wire.frame(&private("order_placed"));
    wire.drop_connection();
    wire.up();
    wire.resync();
    let path = format!("/api/v1/orders/{OID}");
    while wire.asked[0].path() != path {
        let path = wire.asked[0].path();
        wire.answer(200, flat(&path));
    }
    wire.events();
    wire
}

#[test]
fn an_order_a_snapshot_leaves_out_is_read_by_its_id_and_ended() {
    let mut wire = reconnected();
    wire.answer(200, cancelled());
    let ended = VenueOrderState::Canceled(CancelReason::Requested);
    let pushed = wire.events();
    assert_eq!(updates(&pushed)[0].state, ended);
    assert_eq!(updates(&pushed)[0].cid, Some(CidMatch::Ours(cid(0))));
    wire.look(flat);
    wire.advance(LAG * 3);
    assert!(wire.asked.is_empty(), "read once");

    // Its last fills are read too.
    let mut wire = reconnected();
    let filled = json!({"status": "FILLED", "filledQuantity": "0.00150", "version": 918_900});
    wire.answer(200, row(filled));
    wire.answer(200, private("trades_of_three"));
    assert_eq!(fills(&wire.events()).len(), 3);
    wire.look(flat);
    wire.advance(LAG * 3);
    assert!(wire.asked.is_empty());
}

/// The first reading may be from before the stream was live, and list an order that has ended
/// since: nothing on the stream would ever say so. The second look leaves it out, so it is read.
#[test]
fn an_order_a_lagging_snapshot_still_lists_is_ended_after_the_second_look() {
    let resting = |path: &str| match path {
        p if p.contains("/orders?") => order_list([json!({})]),
        p => flat(p),
    };
    let mut wire = Wire::ready();
    wire.frame(&private("order_placed"));
    wire.again(resting);
    wire.events();
    wire.advance(LAG - Duration::from_nanos(1));
    assert!(wire.asked.is_empty());
    wire.advance(Duration::from_nanos(1));
    assert_eq!(wire.reads().len(), 3);
    let filled = json!({"status": "FILLED", "filledQuantity": "0.00150", "version": 918_900});
    wire.answer_lists(|path| match path {
        p if p.contains("/orders/") => row(filled.clone()),
        p if p.contains("/trades") => private("trades_of_three"),
        p => flat(p),
    });
    let pushed = wire.events();
    assert_eq!(updates(&pushed)[0].state, VenueOrderState::Filled);
    // Its trades, written after the first reading, are read again too.
    assert_eq!(fills(&pushed).len(), 3);
    assert!(!pushed.contains(&ExecEvent::ResyncEnd));
    wire.advance(LAG * 3);
    assert!(wire.asked.is_empty(), "looked once");

    // One it still lists rests.
    let mut wire = Wire::ready();
    wire.frame(&private("order_placed"));
    wire.again(resting);
    wire.look(resting);
    wire.advance(LAG * 3);
    assert!(wire.asked.is_empty());
}

/// An order the second look lists and the stream never stated, or stated ended, is read by its id.
#[test]
fn an_order_only_the_second_look_lists_is_reported_and_read() {
    let mut wire = Wire::new();
    wire.again(flat);
    wire.events();
    wire.look(|path| match path {
        p if p.contains("/orders?") => order_list([json!({})]),
        p if p.contains("/orders/") => cancelled(),
        p => flat(p),
    });
    let pushed = wire.events();
    let states: Vec<_> = updates(&pushed)
        .iter()
        .map(|update| update.state.clone())
        .collect();
    let ended = VenueOrderState::Canceled(CancelReason::Requested);
    assert_eq!(states, [VenueOrderState::Open, ended]);
    wire.advance(LAG * 3);
    assert!(wire.asked.is_empty());
}

/// Nobody waits for the second look, so one that fails is made again.
#[test]
fn a_second_look_that_fails_is_made_again() {
    for body in [None, Some("{")] {
        let mut wire = Wire::new();
        wire.again(flat);
        wire.events();
        wire.advance(LAG);
        match body {
            None => wire.answer(503, reply("refusal_plain")),
            Some(body) => assert!(wire.try_answer(200, body).is_err()),
        }
        wire.answer_lists(flat);
        assert!(wire.events().is_empty());
        assert!(wire.reconnects.is_empty());
        wire.advance(RECHECK);
        assert_eq!(wire.reads().len(), 3);
        wire.answer_lists(flat);
        wire.advance(LAG * 3);
        assert!(wire.asked.is_empty());
    }
    // So is one that fails only once it is whole: a trade of an order of ours off the grid.
    let mut wire = Wire::new();
    wire.frame(&private("order_placed"));
    wire.again(|path| match path {
        p if p.contains("/orders?") => order_list([json!({})]),
        p => flat(p),
    });
    wire.advance(LAG);
    wire.answer(200, order_list([json!({})]));
    wire.answer(200, flat("/positions?"));
    wire.answer(200, page([json!({"price": "62000.505"})]));
    assert!(wire.try_answer(200, page([])).is_err());
    wire.advance(RECHECK);
    assert_eq!(wire.reads().len(), 3);
}

/// The session may never write an on-demand resync's reads, for its rate, so no answer to them
/// comes: the second look goes on beside one, and neither changes the other.
#[test]
fn the_second_look_waits_for_no_on_demand_resync() {
    let mut wire = Wire::new();
    wire.again(flat);
    wire.events();
    wire.resync();
    wire.asked.clear();
    wire.advance(LAG);
    assert_eq!(wire.reads().len(), 3);
    wire.answer_lists(flat);
    assert!(wire.events().is_empty());
    wire.advance(LAG * 3);
    assert!(wire.asked.is_empty(), "made once");
    // One asked while it runs.
    let mut wire = Wire::new();
    wire.again(flat);
    wire.events();
    wire.advance(LAG);
    wire.resync();
    assert_eq!(wire.reads().len(), 5);
    wire.answer_lists(flat);
    assert_eq!(
        wire.events().len(),
        2,
        "the on-demand one alone is reported"
    );
    wire.advance(LAG * 3);
    assert!(wire.asked.is_empty());
}

/// A row that lags may say that an order rests whose end the stream brought meanwhile, so it is
/// read until none can.
#[test]
fn a_late_row_leaves_no_ended_order_open() {
    let mut wire = Wire::ready();
    let place = VenueCommand::Place(orders::order());
    wire.ask(1, &place, 200, &reply("place_resting"));
    wire.try_send(2, &VenueCommand::Cancel(orders::cancel(both())))
        .unwrap();
    let cancel = wire.asked.back().unwrap().tag;
    let plain = reply("refusal_plain");
    wire.try_answer_to(cancel, orders::answer(400, plain.as_bytes()))
        .unwrap();
    assert_eq!(wire.reads(), [format!("/api/v1/orders/{OID}")]);
    wire.frame(&event("order_cancelled", json!({"filled_quantity": "0"})));
    wire.answer(200, row(json!({})));
    wire.events();
    wire.advance(RECHECK);
    assert_eq!(wire.reads(), [format!("/api/v1/orders/{OID}")]);
    wire.answer(200, row(json!({"status": "CANCELLED"})));
    let pushed = wire.events();
    assert!(matches!(
        updates(&pushed)[0].state,
        VenueOrderState::Canceled(_)
    ));
    wire.advance(LAG * 3);
    assert!(wire.asked.is_empty());
}

/// An on-demand resync asked just before the second look and answered after it may be from before
/// the stream was live, so it opens no position that the look showed closed.
#[test]
fn a_resync_older_than_the_second_look_changes_no_position() {
    let open = |path: &str| match path {
        p if p.contains("/positions?") => position_list([json!({})]),
        p => flat(p),
    };
    let mut wire = Wire::new();
    wire.again(open);
    let ms = Duration::from_millis(50);
    wire.advance(LAG - ms);
    wire.resync();
    let late: Vec<_> = wire.asked.drain(..).collect();
    wire.events();
    wire.advance(ms);
    wire.answer_lists(flat);
    assert_eq!(positions(&wire.events()), [(BTC, 0)]);
    wire.asked.extend(late);
    wire.answer_lists(open);
    let pushed = wire.events();
    assert_eq!(positions(&pushed), []);
    assert!(matches!(pushed.last(), Some(ExecEvent::ResyncEnd)));
    // One asked after it is as new as any.
    wire.resync();
    wire.answer_lists(open);
    assert_eq!(positions(&wire.events()), [(BTC, 50)]);
}

/// The second look's history is read page by page too, and is let go with its connection.
#[test]
fn the_second_look_follows_its_history_on_its_own_connection_alone() {
    let looking = || {
        let mut wire = Wire::new();
        wire.again(flat);
        wire.events();
        wire.advance(LAG);
        wire.answer(200, order_list([json!({})]));
        wire.answer(200, flat("/positions?"));
        wire
    };
    let next = "/api/v1/accounts/trades?pageSize=1000&pageToken=made-up-token%2F5%3D%3D";
    let mut wire = looking();
    wire.answer(200, page([json!({"orderId": OID, "makerOrderId": OID})]));
    assert_eq!(wire.reads(), [next]);
    wire.answer(200, page([]));
    assert_eq!(fills(&wire.events()).len(), 1);
    // Its page came as the connection was ending.
    let mut wire = looking();
    let history = wire.asked[0].tag;
    let error = json!({"type": "Error", "code": "SESSION_INVALID", "message": "made up"});
    wire.frame(&error);
    let body = page([json!({})]).to_string();
    wire.try_answer_to(history, orders::answer(200, body.as_bytes()))
        .unwrap();
    wire.drop_connection();
    wire.up();
    assert!(wire.asked.is_empty(), "{:?}", wire.reads());
}

/// A second look that fails leaves the consumer's own resync as it is.
#[test]
fn a_failed_second_look_ends_no_resync() {
    for body in [None, Some("{")] {
        let mut wire = Wire::new();
        wire.again(flat);
        wire.events();
        wire.advance(LAG);
        wire.resync();
        match body {
            None => wire.answer(503, reply("refusal_plain")),
            Some(body) => assert!(wire.try_answer(200, body).is_err()),
        }
        wire.answer_lists(flat);
        let pushed = wire.events();
        assert!(
            matches!(pushed.last(), Some(ExecEvent::ResyncEnd)),
            "{pushed:?}"
        );
    }
}

/// Decision 0186: a list beside the trades is passed over, in the history and in an order's own,
/// while one beside the open orders or positions may be more of them.
#[test]
fn a_list_beside_the_trades_is_passed_over() {
    let beside = |mut body: Value| {
        body["warnings"] = json!(["made up"]);
        body
    };
    let mut wire = Wire::new();
    wire.up();
    wire.events();
    wire.resync();
    wire.answer(200, flat("/orders?"));
    wire.answer(200, flat("/positions?"));
    wire.answer(200, beside(page([])));
    let pushed = wire.events();
    assert!(
        matches!(pushed.last(), Some(ExecEvent::ResyncEnd)),
        "{pushed:?}"
    );

    let mut wire = Wire::ready();
    wire.frame(&private("order_taker_fill_of_three"));
    wire.events();
    wire.answer(200, beside(private("trades_of_three")));
    assert_eq!(fills(&wire.events()).len(), 3);

    for list in ["/orders?", "/positions?"] {
        let mut wire = Wire::ready();
        wire.resync();
        if list == "/positions?" {
            wire.answer(200, flat("/orders?"));
        }
        let read = wire.try_answer(200, beside(flat(list)));
        assert_eq!(read, Err(DecodeError::Malformed("a second list")), "{list}");
    }
}

/// The consumer's own query may be the first to say of a fill or an end the stream missed.
#[test]
fn a_query_that_finds_more_filled_has_the_trades_read() {
    let mut wire = Wire::ready();
    wire.frame(&private("order_placed"));
    wire.events();
    let query = VenueCommand::Query(orders::query(both()));
    let filled = json!({"status": "FILLED", "filledQuantity": "0.00150", "version": 918_900});
    wire.ask(1, &query, 200, &row(filled).to_string());
    let pushed = wire.events();
    assert!(
        matches!(&pushed[..], [ExecEvent::QueryResult(_)]),
        "{pushed:?}"
    );
    wire.answer(200, private("trades_of_three"));
    assert_eq!(fills(&wire.events()).len(), 3);
    // It ended, so no snapshot misses it.
    wire.resync();
    wire.answer_lists(flat);
    assert!(wire.asked.is_empty());

    // One found resting that nothing had said of is watched as any other is.
    let mut wire = Wire::ready();
    wire.ask(1, &query, 200, &row(json!({})).to_string());
    assert_eq!(wire.reads(), [format!("/api/v1/orders/{OID}")]);
}

/// A read may lag as far as the snapshot does, so an order it says rests is read until one made
/// that long after the first says so too, and is left open.
#[test]
fn an_order_that_still_rests_is_left_open() {
    let mut wire = reconnected();
    let lists = |path: &str| match path {
        p if p.contains("/orders/") => row(json!({})),
        p if p.contains("/orders?") => order_list([json!({})]),
        p => flat(p),
    };
    let mut reads = 0;
    let mut waited = Duration::ZERO;
    while waited <= LAG * 2 {
        let read = |asked: &wire::Asked| asked.path().contains("/orders/");
        let read = wire.asked.iter().any(read);
        wire.answer_lists(lists);
        if read {
            reads += 1;
            let pushed = wire.events();
            assert_eq!(updates(&pushed)[0].state, VenueOrderState::Open);
        }
        wire.advance(RECHECK);
        waited += RECHECK;
    }
    // At once, then every two seconds until ten have passed.
    assert_eq!(reads, 6);

    // One not there yet proves nothing.
    let mut wire = reconnected();
    wire.answer(404, reply("refusal_plain"));
    wire.advance(RECHECK);
    assert_eq!(wire.reads(), [format!("/api/v1/orders/{OID}")]);
    assert!(wire.events().is_empty());
}

#[test]
fn an_order_whose_cancel_was_answered_a_plain_400_is_read_by_its_id() {
    for (row, open) in [(cancelled(), false), (row(json!({})), true)] {
        let mut wire = Wire::ready();
        wire.ask(
            1,
            &VenueCommand::Place(order()),
            200,
            &reply("place_resting"),
        );
        let cancel = VenueCommand::Cancel(cancel(both()));
        wire.ask(2, &cancel, 400, &reply("refusal_plain"));
        assert!(matches!(
            wire.events().last(),
            Some(ExecEvent::Outcome {
                outcome: SubmitOutcome::Rejected(_),
                ..
            })
        ));
        assert_eq!(wire.reads(), [format!("/api/v1/orders/{OID}")]);
        wire.answer(200, row);
        let pushed = wire.events();
        assert_eq!(updates(&pushed)[0].state == VenueOrderState::Open, open);
        wire.advance(RECHECK);
        assert_eq!(wire.asked.len(), usize::from(open));
    }
    // One refused for its rate says nothing of the order.
    let mut wire = Wire::ready();
    wire.ask(
        1,
        &VenueCommand::Place(order()),
        200,
        &reply("place_resting"),
    );
    let cancel = VenueCommand::Cancel(cancel(both()));
    wire.ask(2, &cancel, 429, &reply("refusal_rate"));
    assert!(wire.asked.is_empty());
}

/// An order placed after the snapshot was asked is no order it left out.
#[test]
fn an_order_placed_while_a_resync_runs_is_not_missing_from_it() {
    let mut wire = Wire::ready();
    wire.resync();
    wire.frame(&private("order_placed"));
    wire.answer_lists(flat);
    assert!(wire.asked.is_empty());
    // It is from the next.
    wire.resync();
    let lists: Vec<_> = wire.asked.clone().into();
    for asked in lists {
        let body = flat(&asked.path()).to_string();
        wire.try_answer_to(asked.tag, orders::answer(200, body.as_bytes()))
            .unwrap();
    }
    assert_eq!(wire.reads(), [format!("/api/v1/orders/{OID}")]);
}

/// The history does not say whose client id a trade's order had, so the order is read for it.
#[test]
fn a_missed_trade_of_an_order_not_held_waits_for_whose_it_is() {
    let mut wire = Wire::new();
    wire.up();
    wire.events();
    wire.resync();
    let filled = json!({"status": "FILLED", "filledQuantity": "0.00150"});
    wire.answer_lists(|path| match path {
        p if p.contains("/orders/") => row(filled.clone()),
        p if p.contains("/trades") => private("trades_of_three"),
        p => flat(p),
    });
    let pushed = wire.events();
    let end = pushed
        .iter()
        .position(|e| *e == ExecEvent::ResyncEnd)
        .unwrap();
    assert!(fills(&pushed[..end]).is_empty());
    let got: Vec<_> = fills(&pushed[end..]).into_iter().map(said).collect();
    assert_eq!(got, three());
    assert_eq!(updates(&pushed)[0].state, VenueOrderState::Filled);
    let ours = |fill: &&FillEvent| matches!(fill.origin, FillOrigin::Order { cid: Some(CidMatch::Ours(c)), .. } if c == cid(0));
    assert!(fills(&pushed).iter().all(ours));
    wire.look(flat);
    wire.advance(LAG * 2);
    assert!(wire.asked.is_empty());

    // One the venue made itself changes the position alone.
    let mut wire = Wire::new();
    wire.up();
    wire.events();
    wire.resync();
    let liquidation = json!({"status": "FILLED", "filledQuantity": "0.00150", "origin": "LIQUIDATION",
        "clientOrderId": null, "price": "62000.505"});
    wire.answer_lists(|path| match path {
        p if p.contains("/orders/") => row(liquidation.clone()),
        p if p.contains("/trades") => private("trades_of_three"),
        p => flat(p),
    });
    let pushed = wire.events();
    assert!(updates(&pushed).is_empty());
    assert!(
        fills(&pushed)
            .iter()
            .all(|f| matches!(f.origin, FillOrigin::Venue { .. }))
    );
}

/// An expiry says nothing of what had filled when Monaco has no value for it: the order is read.
#[test]
fn an_order_that_ended_with_no_word_of_its_fills_is_read() {
    let mut wire = Wire::ready();
    wire.frame(&private("order_maker_fill"));
    wire.events();
    wire.frame(&event("order_expired", json!({"filled_quantity": null})));
    let pushed = wire.events();
    assert_eq!(*updates(&pushed)[0], stated(VenueOrderState::Expired, 50));
    assert_eq!(wire.reads(), [format!("/api/v1/orders/{OID}")]);
    let expired = json!({"status": "EXPIRED", "filledQuantity": "0.0005"});
    wire.answer(200, row(expired));
    wire.advance(LAG * 2);
    assert!(wire.asked.is_empty());
}

/// What was to be read when the connection ended is read on the next.
#[test]
fn a_read_the_connections_end_cut_short_is_made_on_the_next() {
    let mut wire = Wire::ready();
    wire.frame(&private("order_taker_fill_of_three"));
    assert_eq!(wire.asked.len(), 1);
    wire.drop_connection();
    wire.open();
    assert!(wire.asked.is_empty(), "not before it is live");
    wire.drop_connection();
    wire.up();
    assert_eq!(wire.reads().len(), 1);
    wire.answer(200, private("trades_of_three"));
    assert_eq!(fills(&wire.events()).len(), 3);
}

/// Two markets' orders are kept apart, and each read alone.
#[test]
fn reads_go_one_at_a_time() {
    let mut wire = Wire::ready();
    for (n, pair) in [(2, common::BTC_ID), (3, ETH_ID)] {
        let changes = json!({"order_id": oid(n), "client_order_id": null, "trading_pair_id": pair,
            "price": "62000", "quantity": "1", "filled_quantity": "1"});
        wire.frame(&event("order_taker_fill_of_three", changes));
    }
    assert_eq!(wire.asked.len(), 1);
    let trade = |n: usize, pair| {
        page([json!({"tradingPairId": pair, "makerOrderId": oid(n),
        "tradeId": trade(n), "price": "62000", "quantity": "1"})])
    };
    wire.answer(200, trade(2, common::BTC_ID));
    assert_eq!(wire.asked.len(), 1);
    wire.answer(200, trade(3, ETH_ID));
    let pushed = wire.events();
    let insts: Vec<_> = fills(&pushed).iter().map(|fill| fill.inst).collect();
    assert_eq!(insts, [BTC, ETH]);
}

/// The codec's requests are signed by the session, so with none left the epoch ends.
#[test]
fn with_its_session_expired_the_codec_asks_nothing_and_reconnects() {
    let expire = |wire: &mut Wire| wire.wall += 10 * 86_400_000_000_000;
    // A resync,
    let mut wire = Wire::ready();
    expire(&mut wire);
    wire.resync();
    assert!(wire.asked.is_empty());
    assert_eq!(wire.reconnects.len(), 1);
    // a read of its own, made on the next connection instead,
    let mut wire = Wire::ready();
    expire(&mut wire);
    wire.frame(&private("order_taker_fill_of_three"));
    assert!(wire.asked.is_empty());
    assert_eq!(wire.reconnects.len(), 1);
    // and the history's next page.
    let mut wire = Wire::new();
    wire.up();
    wire.resync();
    let history = wire.asked.pop_back().unwrap();
    expire(&mut wire);
    let body = private("trades_maker").to_string();
    wire.try_answer_to(history.tag, orders::answer(200, body.as_bytes()))
        .unwrap();
    assert!(wire.asked.is_empty());
    assert_eq!(wire.reconnects.len(), 1);
}

/// What still arrives once it has asked for a reconnect is for no connection.
#[test]
fn a_frame_after_the_connections_end_reports_nothing() {
    let mut wire = Wire::ready();
    wire.resync();
    wire.answer(401, "Unauthorized");
    wire.fire(fbc_core::TimerTag(2));
    let error = json!({"type": "Error", "code": "SESSION_INVALID", "message": "made up"});
    wire.frame(&error);
    wire.events();
    wire.frame(&error);
    wire.frame(&private("account_snapshot"));
    wire.fire(fbc_core::TimerTag(2));
    assert!(wire.events().is_empty());
}

/// A read by an order's id that gives another order, or one on a market the consumer does not hold.
#[test]
fn a_row_read_by_its_id_must_be_that_orders() {
    let mut wire = reconnected();
    let other = row(json!({"id": oid(9)}));
    assert_eq!(
        wire.try_answer(200, other),
        Err(DecodeError::Malformed("id"))
    );
    wire.advance(RECHECK);
    assert_eq!(wire.reads(), [format!("/api/v1/orders/{OID}")]);
    let elsewhere = json!({"tradingPairId": "5f0e0000-0000-4000-8000-000000000999"});
    wire.answer(200, row(elsewhere));
    assert!(wire.events().is_empty());
    wire.advance(RECHECK);
    assert!(wire.asked.is_empty());
}

/// Decision 0186 item 4: a frame of a kind not read, whether its type, its channel or its event is
/// new, is passed over and counted, unless it may say of an order, a position or a request.
#[test]
fn a_frame_of_a_kind_added_later_is_refused_only_for_what_it_names() {
    let of = |inner: Value| {
        let mut kinds = vec![json!({"type": "Later", "of": [inner.clone()]})];
        for (kind, channel) in [
            ("Event", "balances"),
            ("Snapshot", "balances"),
            ("Event", "account"),
            ("Event", "positions:made-up"),
            ("Event", "orders:made-up:MARGIN"),
        ] {
            let data = json!({"event_type": "added_later", "data": inner.clone()});
            kinds.push(json!({"type": kind, "channel": channel, "data": data}));
        }
        kinds
    };
    let mut wire = Wire::ready();
    for (counted, frame) in (1..).zip(of(json!({"n": 1, "trading_pair_id": "made up"}))) {
        wire.frame(&frame);
        assert_eq!(wire.exec.unknown_frames(), counted, "{frame}");
    }
    for name in [
        "order_id",
        "trades",
        "position_id",
        "last_fill",
        "request_id",
        "error",
        "rejected",
        // As Monaco's `rfq` frames and REST answers write a name.
        "clientOrderId",
        "openPositions",
        "makerTrades",
        "ownFills",
        "clientRequestId",
        "lastError",
        "autoRejected",
    ] {
        for frame in of(json!({name: "made up"})) {
            assert!(wire.try_frame(&frame).is_err(), "{frame}");
        }
    }
    // Nor is one that does not say what channel it is of, whatever it names.
    for kind in ["Event", "Snapshot"] {
        let data = json!({"event_type": "added_later", "data": {"n": 1}});
        for frame in [
            json!({"type": kind, "data": data}),
            json!({"type": kind, "channel": null, "data": data}),
        ] {
            let read = wire.try_frame(&frame);
            assert_eq!(read, Err(DecodeError::Malformed("channel")), "{frame}");
        }
    }
    assert!(wire.events().is_empty());
    assert_eq!(wire.exec.unknown_frames(), 6);
    assert!(wire.reconnects.is_empty());
}

/// What Monaco does not document is refused where it may say something of an order or a position.
#[test]
fn a_value_the_pages_do_not_list_is_refused() {
    let mut wire = Wire::ready();
    let mut kind = private("position_open");
    kind["data"]["event_type"] = "position_added_later".into();
    for frame in [
        kind,
        event("position_open", json!({"status": "ADDED_LATER"})),
        event("order_maker_fill", json!({"role": "added later"})),
        event("order_placed", json!({"side": "ADDED_LATER"})),
    ] {
        assert!(wire.try_frame(&frame).is_err(), "{frame}");
    }
    assert!(wire.events().is_empty());
    wire.resync();
    let history = json!({"liquidityRole": "ADDED_LATER"});
    let mut wire = Wire::new();
    wire.up();
    wire.resync();
    let asked = wire.asked[2].tag;
    let body = page([history]).to_string();
    let read = wire.try_answer_to(asked, orders::answer(200, body.as_bytes()));
    assert_eq!(read, Err(DecodeError::Malformed("liquidityRole")));
}

/// Its origin once stated, an order of the venue's own stays that where a later event leaves it out.
#[test]
fn a_venues_order_stays_the_venues() {
    let mut wire = Wire::ready();
    let venues = json!({"origin": "LIQUIDATION", "client_order_id": null, "quantity": "0.0015",
        "price": "62000.505"});
    wire.frame(&event("order_placed", venues));
    // Its limit is off the grid still, as only the venue's may be.
    let unsaid = json!({"origin": null, "client_order_id": null, "price": "62000.505"});
    wire.frame(&event("order_maker_fill", unsaid));
    let pushed = wire.events();
    assert_eq!(pushed.len(), 1, "{pushed:?}");
    assert!(matches!(fills(&pushed)[0].origin, FillOrigin::Venue { .. }));
    // Nor does a row that leaves it out change that.
    wire.resync();
    let unsaid = json!({"origin": null, "clientOrderId": null, "price": "62000.505"});
    wire.answer(200, order_list([unsaid]));
    wire.answer_lists(flat);
    let listed = |e: &ExecEvent| matches!(e, ExecEvent::ResyncOrder(_));
    assert!(wire.events().iter().any(listed));
}

/// A post-only order Monaco took and then refused, with no code to say why.
#[test]
fn a_rejected_order_that_is_not_an_ioc_is_rejected() {
    let mut wire = Wire::ready();
    let gtc = json!({"time_in_force": "GTC"});
    wire.frame(&event("order_rejected", gtc));
    let pushed = wire.events();
    assert!(matches!(
        updates(&pushed)[0].state,
        VenueOrderState::Rejected(_)
    ));
}

/// A position first stated with no version takes any that has one.
#[test]
fn a_ranked_position_supersedes_an_unranked_one() {
    let mut wire = Wire::ready();
    wire.frame(&event("position_open", json!({"version": null})));
    wire.frame(&event(
        "position_open",
        json!({"version": 3, "size": "0.001"}),
    ));
    assert_eq!(positions(&wire.events()), [(BTC, 50), (BTC, 100)]);
}

// The timer.

/// A GTC that is not post-only may come to rest as late as its REST timeout and Monaco's hold after
/// it was sent, up to 100 ms by deployment, where the timer that fired meanwhile no longer reaches
/// it. So behind a margin a millisecond shorter than the two together the session sends none, and
/// behind one that long it does (decision 0190). The suite's own orders are such.
#[test]
fn an_order_that_may_outlast_the_timers_margin_is_never_sent() {
    const HELD: Duration = Duration::from_millis(100);
    fn within() -> suite::Setup {
        setup::behind(DeadManSettings {
            margin: TIMEOUT + HELD,
            ..setup::DEAD_MAN
        })
    }
    fn past() -> suite::Setup {
        setup::behind(DeadManSettings {
            margin: TIMEOUT + HELD - Duration::from_millis(1),
            ..setup::DEAD_MAN
        })
    }
    let subject = |setup| suite::Subject::new(&Monaco, setup::FIXTURES, setup).unwrap();
    let sent = suite::two_phase_ack(&subject(within)).unwrap();
    assert!(matches!(sent, suite::Verdict::Passed { .. }), "{sent:?}");
    let refused = suite::two_phase_ack(&subject(past)).unwrap_err();
    assert!(refused.to_string().contains("Unencodable"), "{refused}");
}

// What the journal keeps.

#[test]
fn only_a_sign_ins_answers_and_the_handshakes_are_kept_as_hashes() {
    let mut wire = Wire::new();
    wire.open();
    let challenge = sign_in::challenge(&wire.derived, START);
    let resp = orders::answer(200, challenge.as_bytes()).unwrap();
    let tag = wire.asked[0].tag;
    let spans = |wire: &Wire, input| wire.exec.redact_inbound(input);
    assert!(!spans(&wire, Inbound::Http(tag, resp)).body().is_empty());
    wire.sign_in();
    let text = private("authenticated").to_string();
    let frame = Inbound::Frame(RawFrame::Text(&text));
    let named = spans(&wire, frame);
    named.check(frame).unwrap();
    let kept = |at: usize| {
        !named
            .body()
            .iter()
            .any(|s| (s.start as usize..s.end as usize).contains(&at))
    };
    assert!(!kept(text.find("0x12d8").unwrap()));
    assert!(kept(text.find("Authenticated").unwrap()));

    let mut wire = Wire::ready();
    wire.resync();
    let placed = private("order_placed").to_string();
    let frame = Inbound::Frame(RawFrame::Text(&placed));
    assert!(spans(&wire, frame).body().is_empty());
    let tag = wire.asked[0].tag;
    let resp = orders::answer(200, placed.as_bytes()).unwrap();
    assert!(spans(&wire, Inbound::Http(tag, resp)).body().is_empty());
}

/// The budget it holds is that of every read, and for the seconds the refusal states.
#[test]
fn a_rate_refusal_of_a_read_holds_the_reads_for_as_long_as_it_says() {
    let mut wire = Wire::ready();
    wire.frame(&private("order_taker_fill_of_three"));
    wire.answer(429, reply("refusal_rate"));
    assert!(matches!(
        &wire.limited[..],
        [Effect::RateLimited {
            charge: Some(charge),
            retry_after: Some(wait),
            ..
        }] if *charge == RateCharge::one(OpKind::Rest, None) && *wait == Duration::from_secs(2)
    ));
}

#[test]
fn a_request_past_its_deadline_is_unknown() {
    let mut wire = Wire::ready();
    wire.try_send(5, &VenueCommand::Place(order())).unwrap();
    let mut sink = orders::Sink::default();
    wire.exec.on_rpc_timeout(fbc_core::RpcId(5), &mut sink);
    assert!(matches!(
        &sink.0[..],
        [(
            _,
            ExecEvent::Outcome {
                outcome: SubmitOutcome::Unknown,
                ..
            }
        )]
    ));
}
