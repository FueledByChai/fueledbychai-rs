//! GRVT's order-entry codec (FBC-ry5q), driven as fbc-runtime's session drives it, on
//! `fixtures/grvt/private/`: when a connection is up and what ends it; each fill counted once, whether
//! heard live, read after a reconnect, or both; what ends an order and what does not; which readings
//! are refused; and the end of an order GRVT never received (decision 0198).

mod common;
mod orders;
mod signing_vectors;
mod wire;

use std::time::Duration;

use fbc_core::{
    AckLevel, AssetSym, CancelReason, CidMatch, ClientOrderId, Effect, ExchNs, ExchTsKind,
    ExecCodec, ExecEvent, FillEvent, FillIdent, FillOrigin, HttpFailure, Inbound, ItemRef,
    Liquidity3, MonoNs, OpKind, OrderRef, OrderUpdate, QueryAnswer, RateCharge, RawFrame, Reject,
    RejectKind, RpcId, Side, SignedLots, SnapshotSource, SubmitOutcome, Support, TerminalReject,
    Ticks, VenueCommand, VenueConfig, VenueFillKind, VenueOrderSnapshot, VenueOrderState, WallNs,
    check_redactions, encode_cid,
};
use fbc_oms::{
    Admission, FillLedger, FillTime, LadderConfig, LedgerConfig, OrdState, OrderKey, OrderOp,
    Registry, ResyncSnapshot, TerminalKind,
};
use fbc_runtime::{RateLimiter, SafetyReserve};
use fbc_venue_grvt::exec::{self, GrvtExec};
use fbc_venue_grvt::{KEY_DATA_REST_URL, KEY_DATA_WS_URL, KEY_EXEC_MODE, KEY_TRADE_WS_URL};
use serde_json::{Value, json};

use common::{BTC, ETH};
use orders::{OID, OTHER, START, SUB_ACCOUNT, both, cancel, cid, order, ours, query, reply, vid};
use wire::{
    Account, LAG, SEC, Wire, cancelled, error, feed, instant, list_charge, order_charge, position,
    private, resting, sale, sale_trade, state, subscribed, trade, with,
};

const LISTS: [&str; 4] = [
    "v1/open_orders",
    "v1/positions",
    "v1/order_history",
    "v1/fill_history",
];
const TIMEOUT: Duration = orders::TIMEOUT;

fn updates(events: &[ExecEvent]) -> Vec<&OrderUpdate> {
    events
        .iter()
        .filter_map(|event| match event {
            ExecEvent::Order(update) => Some(update),
            _ => None,
        })
        .collect()
}

fn fills(events: &[ExecEvent]) -> Vec<&FillEvent> {
    events
        .iter()
        .filter_map(|event| match event {
            ExecEvent::Fill(fill) => Some(fill),
            _ => None,
        })
        .collect()
}

/// Each fill's trade id, its lots, and whether it was read.
fn traded(events: &[ExecEvent]) -> Vec<(String, i64, bool)> {
    let said = |fill: &FillEvent| {
        let FillIdent::Venue { fill: id, .. } = &fill.ident else {
            panic!("{fill:?}");
        };
        (id.as_str().to_owned(), fill.qty.get(), fill.replay)
    };
    fills(events).into_iter().map(said).collect()
}

/// Each order event's order, state and lots.
fn stood(events: &[ExecEvent]) -> Vec<(&str, VenueOrderState, i64)> {
    let said = |update: &&OrderUpdate| {
        let id = update.vid.as_ref().map_or("", |vid| vid.as_str());
        (id_of(id), update.state.clone(), update.cum_filled.get())
    };
    updates(events).iter().map(said).collect()
}

fn id_of(id: &str) -> &'static str {
    [OID, OTHER].into_iter().find(|o| *o == id).unwrap_or("")
}

fn canceled() -> VenueOrderState {
    VenueOrderState::Canceled(CancelReason::Requested)
}

fn asset(name: &str) -> AssetSym {
    AssetSym::new(name).unwrap()
}

/// GRVT with `order` resting.
fn with_open(order: Value) -> Account {
    Account {
        open: vec![order],
        ..Account::default()
    }
}

/// [`order`] placed as request 1 and acknowledged open, both by its answer and by its event.
fn placed(wire: &mut Wire) {
    wire.ask(1, &VenueCommand::Place(order()), &reply("create_open"));
    wire.hears("v1.order", &resting());
    wire.account.open.push(resting());
    wire.events();
    wire.written();
}

/// The number the client id of [`order`] is on the wire.
fn number(cid: ClientOrderId) -> u64 {
    let wire = encode_cid(&exec::caps().order.client_id, cid).unwrap();
    wire.parse().unwrap()
}

// A connection.

#[test]
fn it_is_up_once_each_private_stream_is_answered_and_has_sent_its_snapshots() {
    let mut wire = Wire::new();
    wire.open();
    let ids: Vec<u64> = wire.asked.iter().map(|asked| asked.id).collect();
    assert_eq!(ids, [0xf000_0000, 0xf000_0001, 0xf000_0002]);
    for (asked, stream) in wire
        .asked
        .iter()
        .zip(["v1.order", "v1.fill", "v1.position"])
    {
        assert_eq!(asked.method, "subscribe");
        assert_eq!(
            asked.params,
            json!({"stream": stream, "selectors": [SUB_ACCOUNT]})
        );
        assert_eq!(asked.charge, RateCharge::one(OpKind::Subscribe, None));
    }
    let [order, fill, position] = [wire.read(), wire.read(), wire.read()];
    wire.frame(&subscribed(&fill, 9, 0));
    wire.frame(&subscribed(&position, 4, 2));
    // Two snapshots were announced, and may come in either order with the other answers.
    wire.frame(&feed("v1.position", 0, &private("position")["feed"]));
    wire.frame(&subscribed(&order, 5, 0));
    assert!(!wire.is_live());
    wire.frame(&feed(
        "v1.position",
        0,
        &wire::position("ETH_USDT_Perp", "2"),
    ));
    assert!(wire.is_live());
    assert!(wire.reconnects.is_empty());
    wire.advance(TIMEOUT);
    assert!(wire.reconnects.is_empty());

    // The next one takes other ids, and each stream starts anew.
    wire.drop_connection();
    wire.events();
    wire.open();
    assert_eq!(wire.asked[0].id, 0xf000_0003);
    assert!(!wire.is_live());
}

#[test]
fn a_stream_refused_unreadable_or_not_up_in_time_ends_the_connection() {
    for (at, answer) in (0..3).flat_map(|at| [(at, 0), (at, 1), (at, 2), (at, 3), (at, 4), (at, 5)])
    {
        let mut wire = Wire::new();
        wire.open();
        for n in 0..3 {
            let asked = wire.read();
            let mut frame = subscribed(&asked, 1, 0);
            if n == at {
                match answer {
                    0 => frame = with(private("subscribe_refused"), json!({"id": asked.id})),
                    1 => frame["result"]["num_snapshots"] = json!([]),
                    2 => frame["result"]["first_sequence_number"] = json!(null),
                    3 => frame["result"]["subs"] = json!([]),
                    4 => frame["result"]["stream"] = "v1.state".into(),
                    _ => frame["result"] = json!(null),
                }
            }
            let _ = wire.try_frame(&frame);
            assert_eq!(wire.reconnects.len(), usize::from(n == at), "{at} {answer}");
            if n == at {
                break;
            }
        }
        // Nothing after it is read, whatever it says.
        wire.hears("v1.order", &resting());
        assert!(wire.events().is_empty());
    }

    let mut wire = Wire::new();
    wire.open();
    wire.answer(|_| {}).unwrap();
    wire.answer(|_| {}).unwrap();
    wire.advance(TIMEOUT - Duration::from_nanos(1));
    assert!(wire.reconnects.is_empty());
    wire.advance(Duration::from_nanos(1));
    assert_eq!(wire.reconnects.len(), 1);
    assert!(!wire.is_live());
}

/// GRVT's rate refusal of one holds what a subscription spends, and nothing else.
#[test]
fn a_rate_refusal_of_a_subscription_holds_its_budget() {
    let mut wire = Wire::new();
    wire.open();
    let asked = wire.read();
    wire.frame(&with(error(1006), json!({"id": asked.id})));
    assert_eq!(
        wire.limited,
        [held(RateCharge::one(OpKind::Subscribe, None))]
    );
    assert_eq!(wire.reconnects.len(), 1);
}

fn held(charge: RateCharge) -> Effect {
    Effect::RateLimited {
        stream: wire::STREAM,
        charge: Some(charge),
        retry_after: None,
    }
}

#[test]
fn a_stream_that_skips_a_number_ends_the_connection_and_one_repeated_is_passed_over() {
    let row = |stream| match stream {
        "v1.order" => resting(),
        "v1.fill" => trade("1-1", "0.1", 1),
        _ => position("BTC_USDT_Perp", "0.1"),
    };
    for stream in ["v1.order", "v1.fill", "v1.position"] {
        let row = row(stream);
        let mut wire = Wire::ready();
        wire.frame(&feed(stream, 1, &row));
        assert_eq!(wire.events().len(), 1, "{stream}");
        // Again, whatever it holds.
        wire.frame(&feed(stream, 1, &json!({})));
        assert!(wire.events().is_empty());
        assert!(wire.reconnects.is_empty());
        wire.frame(&feed(stream, 2, &row));
        // The same trade is one fill.
        let told = wire.events().len();
        assert_eq!(told, usize::from(stream != "v1.fill"));
        wire.frame(&feed(stream, 4, &row));
        assert_eq!(wire.reconnects.len(), 1, "{stream}");
        assert!(wire.events().is_empty());

        // A number that goes back, one that skips the number before it, and a first one that is not
        // the first the answer gave.
        for (seq, prev) in [(1, 0), (3, 1), (3, 3), (4, 2)] {
            let mut wire = Wire::ready();
            wire.frame(&feed(stream, 1, &row));
            wire.frame(&feed(stream, 2, &row));
            wire.events();
            let frame = with(
                feed(stream, seq, &row),
                json!({"prev_sequence_number": prev}),
            );
            wire.frame(&frame);
            assert_eq!(wire.reconnects.len(), 1, "{stream} {seq} after {prev}");
            assert!(wire.events().is_empty());
        }
        let mut wire = Wire::ready();
        wire.frame(&feed(stream, 2, &row));
        assert_eq!(wire.reconnects.len(), 1, "{stream}");
    }
}

/// A change may overtake the answer. It is told at once, and judged by the answer when that comes.
#[test]
fn a_change_before_its_answer_is_judged_once_the_answer_comes() {
    for (first, up) in [(5, true), (4, false), (6, false)] {
        let mut wire = Wire::new();
        wire.open();
        let asked = wire.read();
        wire.frame(&feed("v1.order", 5, &resting()));
        wire.frame(&feed("v1.order", 6, &cancelled(resting(), "0.0", 2)));
        assert_eq!(updates(&wire.events()).len(), 2);
        wire.answer_all();
        assert!(!wire.is_live());
        wire.frame(&subscribed(&asked, first, 0));
        assert_eq!(wire.is_live(), up, "{first}");
        assert_eq!(wire.reconnects.is_empty(), up);
    }
}

#[test]
fn a_private_frame_that_cannot_be_read_ends_the_connection() {
    let order = resting;
    let mut frames = vec![
        feed("v1.order", 1, &with(order(), json!({"legs": []}))),
        feed("v1.order", 1, &with(order(), json!({"metadata": null}))),
        feed(
            "v1.order",
            1,
            &with(order(), json!({"order_id": "not hex"})),
        ),
        feed("v1.order", 1, &with(order(), json!({"post_only": null}))),
        feed("v1.order", 1, &with(order(), json!({"reduce_only": "no"}))),
        feed(
            "v1.order",
            1,
            &state(order(), "RESTING", "UNSPECIFIED", "0.0", 1),
        ),
        // Its sizes deny its status.
        feed(
            "v1.order",
            1,
            &state(order(), "FILLED", "UNSPECIFIED", "0.1", 1),
        ),
        feed(
            "v1.order",
            1,
            &state(order(), "OPEN", "UNSPECIFIED", "0.25", 1),
        ),
        feed(
            "v1.order",
            1,
            &state(order(), "CANCELLED", "CLIENT_CANCEL", "0.252", 1),
        ),
        // Past the grid and the step.
        feed(
            "v1.order",
            1,
            &state(order(), "OPEN", "UNSPECIFIED", "0.001", 1),
        ),
        json!({"stream": "v1.order", "feed": order()}),
        json!({"stream": "v1.order", "sequence_number": "1", "feed": order()}),
        with(feed("v1.order", 1, &order()), json!({"feed": []})),
    ];
    for change in [
        json!({"instrument": null}),
        json!({"size": "0.0"}),
        json!({"size": "-0.1"}),
        json!({"size": "0.001"}),
        json!({"price": "62000.5"}),
        json!({"price": "0.0"}),
        json!({"trade_id": null}),
        json!({"event_time": "soon"}),
        json!({"is_buyer": null}),
        json!({"is_taker": null}),
        json!({"is_liquidation": null}),
        json!({"venue": null}),
        json!({"fee": null}),
        json!({"fee": "1e3"}),
        json!({"realized_pnl": "--1"}),
        json!({"fee_currency": "NOT AN ASSET NAME"}),
        json!({"order_id": 7}),
        json!({"client_order_id": -5}),
        json!({"client_order_id": {"id": "5"}}),
    ] {
        frames.push(feed("v1.fill", 1, &with(trade("1-1", "0.1", 1), change)));
    }
    for change in [
        json!({"instrument": null}),
        json!({"size": null}),
        json!({"size": "0.001"}),
        json!({"event_time": null}),
    ] {
        let row = with(position("BTC_USDT_Perp", "0.1"), change);
        frames.push(feed("v1.position", 1, &row));
    }
    for frame in frames {
        let mut wire = Wire::ready();
        assert!(wire.try_frame(&frame).is_err(), "{frame}");
        assert_eq!(wire.reconnects.len(), 1, "{frame}");
        assert!(wire.events().is_empty(), "{frame}");
    }
}

#[test]
fn an_answer_that_says_the_login_no_longer_counts_ends_the_connection() {
    let mut wire = Wire::ready();
    wire.try_send(1, &VenueCommand::Place(order())).unwrap();
    wire.frame(&with(error(1000), json!({"id": 1})));
    assert_eq!(wire.reconnects.len(), 1);
    // The request is answered all the same.
    assert_eq!(wire.events().len(), 1);

    // One of the codec's own reads too.
    let mut wire = Wire::new();
    wire.up();
    wire.resync();
    let asked = wire.read();
    wire.frame(&with(error(1000), json!({"id": asked.id})));
    assert_eq!(wire.reconnects.len(), 1);
}

/// 451 stops every place, whichever request it answers.
#[test]
fn a_refusal_by_region_of_a_read_stops_every_place() {
    let mut wire = Wire::new();
    wire.up();
    wire.events();
    wire.resync();
    let asked = wire.read();
    wire.frame(&with(error(451), json!({"id": asked.id})));
    assert!(wire.exec.orders().region_refused());
    assert_eq!(wire.events().len(), 1);
    assert!(wire.try_send(1, &VenueCommand::Place(order())).is_err());
}

#[test]
fn a_frame_of_a_kind_not_known_is_refused_only_for_what_it_names() {
    let mut wire = Wire::ready();
    for frame in [
        json!({"stream": "v1.notice", "feed": {"text": "made up"}}),
        json!({"hello": "made up"}),
        json!({"jsonrpc": "2.0", "method": "heartbeat", "params": {}}),
    ] {
        wire.frame(&frame);
    }
    assert_eq!(wire.exec.unknown_frames(), 3);
    for frame in [
        json!({"stream": "v1.state", "feed": {"order_id": OID}}),
        json!({"order_id": OID}),
    ] {
        assert!(wire.try_frame(&frame).is_err(), "{frame}");
    }
    assert!(wire.try_text("not JSON").is_err());
    assert!(wire.try_text("[]").is_err());
    assert_eq!(wire.exec.unknown_frames(), 3);
    assert!(wire.events().is_empty());
    assert!(wire.reconnects.is_empty());
    // A late answer to a request that timed out is no such frame.
    wire.frame(&json!({"jsonrpc": "2.0", "id": 77, "result": {"ack": true}}));
    assert_eq!(wire.exec.unknown_frames(), 3);
}

/// No command is sent under an id the codec keeps for its own requests, and the codec asks nothing
/// under any other, however many it has asked.
#[test]
fn a_command_never_shares_an_id_with_the_codecs_own_requests() {
    let mut wire = Wire::ready();
    for id in [0xf000_0000_u64, 0xf123_4567, u64::from(u32::MAX)] {
        assert!(
            wire.try_send(id, &VenueCommand::Place(order())).is_err(),
            "{id}"
        );
    }
    assert!(wire.try_send(0xefff_ffff, &query(ours())).is_ok());
    for _ in 0..50 {
        wire.again();
        wire.look();
    }
    // Every one is in the range kept for them.
    wire.resync();
    assert!(wire.asked.iter().all(|asked| asked.id >= 0xf000_0000));
    assert!(
        wire.asked
            .iter()
            .all(|asked| asked.id <= u64::from(u32::MAX))
    );
}

// What the streams tell.

#[test]
fn an_order_event_states_the_order() {
    let mut wire = Wire::ready();
    wire.hears("v1.order", &resting());
    let metas = wire.metas();
    let [(meta, ExecEvent::Order(update))] = &metas[..] else {
        panic!("{metas:?}");
    };
    assert_eq!(meta.exch_ts, Some(ExchNs(1_790_000_000_200_000_001)));
    let open = OrderUpdate {
        cid: Some(CidMatch::Ours(cid(0))),
        vid: Some(vid(OID)),
        inst: BTC,
        side: Side::Buy,
        state: VenueOrderState::Open,
        cum_filled: orders::lots("0"),
        px: Some(Ticks(310_002)),
        qty: Some(orders::lots("0.25")),
        post_only: Some(true),
        reduce_only: Some(false),
    };
    assert_eq!(*update, open);

    // Another market, side and flags, partly filled, then ended.
    let row = with(sale(), json!({"reduce_only": true}));
    wire.hears("v1.order", &cancelled(row, "0.10", 3));
    let events = wire.events();
    assert_eq!(updates(&events)[0].inst, ETH);
    assert_eq!(updates(&events)[0].side, Side::Sell);
    assert_eq!(updates(&events)[0].cid, Some(CidMatch::Ours(cid(1))));
    assert_eq!(updates(&events)[0].reduce_only, Some(true));
    assert_eq!(updates(&events)[0].post_only, Some(false));
    assert_eq!(stood(&events), [(OTHER, canceled(), 10)]);

    wire.hears(
        "v1.order",
        &state(resting(), "FILLED", "UNSPECIFIED", "0.25", 4),
    );
    assert_eq!(stood(&wire.events()), [(OID, VenueOrderState::Filled, 125)]);
}

#[test]
fn an_order_event_that_decides_nothing_tells_nothing() {
    let mut wire = Wire::ready();
    wire.hears(
        "v1.order",
        &state(resting(), "PENDING", "UNSPECIFIED", "0.0", 1),
    );
    // One of ours under this client id may rest.
    let overlap = "OVERLAPPING_CLIENT_ORDER_ID";
    let overlap = state(resting(), "REJECTED", overlap, "0.0", 1);
    wire.hears("v1.order", &overlap);
    assert!(wire.events().is_empty());
    assert!(wire.reconnects.is_empty());
}

/// Another client of the account may send a market order, a client id of any form, or none.
#[test]
fn an_order_of_another_client_is_told_as_not_ours() {
    let mut wire = Wire::ready();
    let row = with(resting(), json!({"is_market": true, "order_id": OTHER}));
    for (id, whose) in [
        ("23042", CidMatch::Unparseable),
        ("0", CidMatch::Unparseable),
    ] {
        let mut row = row.clone();
        row["metadata"]["client_order_id"] = id.into();
        row["legs"][0]["limit_price"] = "0.0".into();
        wire.hears("v1.order", &row);
        let events = wire.events();
        assert_eq!(updates(&events)[0].cid, Some(whose), "{id}");
        assert_eq!(updates(&events)[0].px, None);
    }
}

/// Nothing can be told of a market the spec table lacks: it is counted, and the connection stands.
#[test]
fn an_event_on_a_market_the_spec_table_lacks_is_counted() {
    let mut wire = Wire::ready();
    let mut row = resting();
    row["legs"][0]["instrument"] = "XRP_USDT_Perp".into();
    wire.hears("v1.order", &row);
    wire.hears(
        "v1.fill",
        &with(
            trade("1-1", "0.1", 1),
            json!({"instrument": "XRP_USDT_Perp"}),
        ),
    );
    wire.hears("v1.position", &position("XRP_USDT_Perp", "0.1"));
    assert_eq!(wire.exec.elsewhere(), 3);
    wire.account.positions = vec![position("XRP_USDT_Perp", "0.1")];
    wire.account.fills = vec![with(
        trade("1-1", "0.1", 1),
        json!({"instrument": "XRP_USDT_Perp"}),
    )];
    wire.again();
    assert!(fills(&wire.events()).is_empty());
    assert!(wire.exec.elsewhere() >= 5);
    assert!(wire.events().is_empty());
    assert!(wire.reconnects.is_empty());
}

#[test]
fn a_fill_states_the_trade_and_keeps_the_sign_of_its_fee() {
    let mut wire = Wire::ready();
    wire.hears("v1.fill", &private("fill")["feed"]);
    let metas = wire.metas();
    let [(meta, ExecEvent::Fill(fill))] = &metas[..] else {
        panic!("{metas:?}");
    };
    // Without a time of the match a replay of it could not be counted.
    assert_eq!(meta.exch_ts, Some(ExchNs(1_790_000_001_000_000_001)));
    assert_eq!(meta.exch_ts_kind, ExchTsKind::MatchingEngine);
    let FillIdent::Venue {
        fill: id,
        vid: of,
        cum_after: None,
    } = &fill.ident
    else {
        panic!("{fill:?}");
    };
    assert_eq!((id.as_str(), of), ("209358-2", &Some(vid(OID))));
    let origin = FillOrigin::Order {
        cid: Some(CidMatch::Ours(cid(0))),
        px: Ticks(310_002),
    };
    assert_eq!(fill.origin, origin);
    assert_eq!((fill.inst, fill.side, fill.qty.get()), (BTC, Side::Buy, 50));
    assert_eq!(fill.liquidity, Liquidity3::Maker);
    // A rebate: GRVT's own sign, positive when we paid.
    assert_eq!(
        (fill.fee.cost().nanos, fill.fee.cost().asset),
        (-620_000_000, asset("USDT"))
    );
    let pnl = fill.realized_pnl.unwrap();
    assert_eq!((pnl.nanos, pnl.asset), (-1_500_000_000, asset("USDT")));
    assert_eq!((fill.realized_funding, fill.replay), (None, false));

    // A sell of another market as taker, its fee a cost in another asset.
    let row = with(sale_trade("7-1", "0.1", 2), json!({"fee_currency": "USDC"}));
    wire.hears("v1.fill", &row);
    let events = wire.events();
    let fill = fills(&events)[0];
    assert_eq!(
        (fill.inst, fill.side, fill.qty.get()),
        (ETH, Side::Sell, 10)
    );
    assert_eq!(fill.liquidity, Liquidity3::Taker);
    assert_eq!(
        (fill.fee.cost().nanos, fill.fee.cost().asset),
        (500_000_000, asset("USDC"))
    );

    // Finer than a billionth: never a lower cost, and never a higher gain. No asset named is the
    // market's own.
    let fine = json!({"fee": "0.0000000011", "realized_pnl": "0.0000000019", "fee_currency": ""});
    wire.hears("v1.fill", &with(trade("8-1", "0.1", 3), fine));
    let fine = json!({"fee": "-0.0000000011", "realized_pnl": "-0.0000000011",
        "fee_currency": null});
    wire.hears("v1.fill", &with(trade("8-2", "0.1", 3), fine));
    let events = wire.events();
    let money = |fill: &FillEvent| (fill.fee.cost().nanos, fill.realized_pnl.unwrap().nanos);
    let got: Vec<_> = fills(&events).into_iter().map(money).collect();
    assert_eq!(got, [(2, 1), (-1, -2)]);
    assert_eq!(fills(&events)[1].fee.cost().asset, asset("USDT"));
}

/// Done line: a liquidation counted as the venue's fill.
#[test]
fn a_liquidation_is_the_venues_own_fill_at_the_price_it_states() {
    let mut wire = Wire::ready();
    wire.hears("v1.fill", &private("liquidation")["feed"]);
    let events = wire.events();
    let fill = fills(&events)[0];
    let FillOrigin::Venue { kind, px } = &fill.origin else {
        panic!("{fill:?}");
    };
    assert_eq!(*kind, VenueFillKind::Liquidation);
    assert_eq!(px.to_string(), "61990.123456789");
    assert_eq!((fill.side, fill.qty.get()), (Side::Sell, 25));

    // It moves the position once, on no order, live and read again.
    let mut books = Books::holding(order());
    books.apply_all(vec![(meta_of(2), events[0].clone())]);
    wire.account.fills = vec![private("liquidation")["feed"].clone()];
    wire.again();
    books.apply(&mut wire);
    assert_eq!(books.fills(), (0, -25));

    // One read alone, on the next connection.
    let mut wire = Wire::ready();
    let mut books = Books::holding(order());
    wire.account.fills = vec![private("liquidation")["feed"].clone()];
    wire.again();
    books.apply(&mut wire);
    assert_eq!(books.fills(), (0, -25));

    // An RFQ's is a block trade, off the grid too.
    let block = json!({"venue": "RFQ", "price": "62000.55", "client_order_id": "0",
        "order_id": "0x0d0e00000000000000000000000000f2"});
    wire.hears("v1.fill", &with(trade("9-1", "0.1", 1), block));
    let events = wire.events();
    let FillOrigin::Venue { kind, .. } = &fills(&events)[0].origin else {
        panic!("{events:?}");
    };
    assert_eq!(*kind, VenueFillKind::BlockTrade);
}

/// The flag says that the trade was a liquidation, not whose: one that filled our order, named by
/// either id, is our order's fill.
#[test]
fn a_liquidation_that_filled_our_order_is_our_orders_fill() {
    let mut wire = Wire::ready();
    placed(&mut wire);
    let of_ours = json!({"is_liquidation": true});
    let by_vid = json!({"is_liquidation": true, "client_order_id": "0"});
    let no_cid = json!({"is_liquidation": true, "client_order_id": null});
    for (id, change) in [("1-1", of_ours), ("1-2", by_vid), ("1-4", no_cid)] {
        let mut row = with(trade(id, "0.1", 1), change.clone());
        row["client_order_id"] = change
            .get("client_order_id")
            .unwrap_or(&row["client_order_id"])
            .clone();
        wire.hears("v1.fill", &row);
        let events = wire.events();
        let origin = &fills(&events)[0].origin;
        assert!(matches!(origin, FillOrigin::Order { .. }), "{origin:?}");
    }
    // Another market's order of the same account is not ours.
    let other = json!({"is_liquidation": true, "client_order_id": "0", "order_id": OTHER});
    wire.hears("v1.fill", &with(trade("1-3", "0.1", 1), other));
    let events = wire.events();
    assert!(matches!(fills(&events)[0].origin, FillOrigin::Venue { .. }));
}

#[test]
fn a_position_event_states_the_position() {
    let mut wire = Wire::ready();
    wire.hears("v1.position", &private("position")["feed"]);
    wire.hears("v1.position", &position("ETH_USDT_Perp", "0.3"));
    wire.hears("v1.position", &position("BTC_USDT_Perp", "0.0"));
    let metas = wire.metas();
    assert_eq!(metas[0].0.exch_ts, Some(ExchNs(1_790_000_001_000_000_002)));
    let said = |(_, event): &(_, ExecEvent)| match event {
        ExecEvent::Position {
            inst,
            qty,
            avg_entry,
        } => (*inst, qty.0, avg_entry.map(|px| px.to_string())),
        other => panic!("{other:?}"),
    };
    let got: Vec<_> = metas.iter().map(said).collect();
    let entry = Some("62000.4".to_owned());
    assert_eq!(
        got,
        [(BTC, -50, entry.clone()), (ETH, 30, entry), (BTC, 0, None)]
    );
}

// Client ids, as text and as a number.

/// GRVT's pages give a client id as text. One that comes back as a JSON number is taken when its
/// digits are those of ours, and never when a reader of 53 bits may have changed them (0197).
#[test]
fn a_client_id_sent_back_as_a_number_is_ours_only_when_it_cannot_have_been_rounded() {
    let id = number(cid(0));
    let as_js_writes_it: u64 = format!("{}", id as f64).parse().unwrap();
    let mut wire = Wire::ready();
    for (written, whose) in [
        (json!(id), Some(CidMatch::Ours(cid(0)))),
        (json!(id as f64 as u64), None),
        (json!(as_js_writes_it), None),
        (json!(23_042), Some(CidMatch::Unparseable)),
    ] {
        let mut row = resting();
        row["metadata"]["client_order_id"] = written.clone();
        wire.hears("v1.order", &row);
        let events = wire.events();
        assert_eq!(updates(&events)[0].cid, whose, "{written}");

        let row = with(
            trade(&written.to_string(), "0.1", 1),
            json!({"client_order_id": written,
            "order_id": OTHER}),
        );
        wire.hears("v1.fill", &row);
        let events = wire.events();
        let FillOrigin::Order { cid, .. } = &fills(&events)[0].origin else {
            panic!("{events:?}");
        };
        assert_eq!(*cid, whose, "{written}");
    }
    assert_ne!(
        id, id as f64 as u64,
        "the fixture's id is one a double changes"
    );
}

// Each fill once.

/// Applies events as a consumer does: orders to the registry, fills through the ledger.
struct Books {
    reg: Registry,
    ledger: FillLedger,
    ingest: u64,
}

fn meta_of(secs: i64) -> fbc_core::VenueMeta {
    fbc_core::VenueMeta {
        exch_ts: Some(ExchNs(START + secs * SEC)),
        exch_ts_kind: ExchTsKind::MatchingEngine,
        venue_seq: None,
    }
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
        self.apply_all(wire.metas());
    }

    fn apply_all(&mut self, events: Vec<(fbc_core::VenueMeta, ExecEvent)>) {
        for (meta, event) in events {
            self.ingest += 1;
            match event {
                ExecEvent::Order(update) => {
                    let key = OrderKey {
                        venue: meta.exch_ts.map(|at| at.0 as u64),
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

    /// What our order filled, and the inventory.
    fn fills(&self) -> (i64, i64) {
        let filled = self.reg.get(cid(0)).unwrap().filled().get();
        (filled, self.reg.inventory(BTC).0)
    }
}

/// Done line: a fill counted once whether heard live, read after a reconnect, or both. The codec tells
/// it once, and so it counts once.
#[test]
fn a_fill_counts_once_heard_live_read_after_a_reconnect_or_both() {
    for (live, read) in [(true, false), (false, true), (true, true)] {
        let mut wire = Wire::ready();
        let mut books = Books::holding(order());
        placed(&mut wire);
        let row = trade("1-1", "0.1", 1);
        if live {
            wire.hears("v1.fill", &row);
            assert_eq!(
                traded(&wire.metas_kept(&mut books)),
                [("1-1".to_owned(), 50, false)]
            );
        }
        if read {
            wire.account.fills = vec![row.clone()];
        }
        wire.account.open = vec![state(resting(), "OPEN", "UNSPECIFIED", "0.1", 1)];
        wire.again();
        wire.look();
        let told = traded(&wire.metas_kept(&mut books));
        let missed = !live && read;
        let expected: &[_] = if missed {
            &[("1-1".to_owned(), 50, true)]
        } else {
            &[]
        };
        assert_eq!(told, expected, "{live} {read}");
        assert_eq!(books.fills(), (50, 50), "{live} {read}");

        // Again on the next connection, and live after it was read.
        wire.again();
        wire.look();
        wire.hears("v1.fill", &row);
        assert!(traded(&wire.metas_kept(&mut books)).is_empty());
        assert_eq!(books.fills(), (50, 50));
    }
}

impl Wire {
    /// Applies what was told to `books`, and gives it.
    fn metas_kept(&mut self, books: &mut Books) -> Vec<ExecEvent> {
        let metas = self.metas();
        books.apply_all(metas.clone());
        metas.into_iter().map(|(_, event)| event).collect()
    }
}

/// Two trades of one taker execution, of two orders and two markets, each its own fill.
#[test]
fn trades_that_differ_in_id_alone_are_each_a_fill() {
    let mut wire = Wire::ready();
    wire.account.fills = vec![
        sale_trade("2-3", "0.1", 1),
        trade("2-2", "0.1", 1),
        trade("2-1", "0.1", 1),
    ];
    wire.hears("v1.fill", &trade("2-1", "0.1", 1));
    wire.events();
    wire.again();
    let read = |id: &str, lots| (id.to_owned(), lots, true);
    assert_eq!(traded(&wire.events()), [read("2-3", 10), read("2-2", 50)]);
}

/// A trade told an hour ago is remembered while its order may trade more, and the history of another
/// order brings it up again.
#[test]
fn an_old_trade_of_an_order_still_open_is_not_told_twice() {
    let mut wire = Wire::ready();
    placed(&mut wire);
    let first = trade("1-1", "0.1", 1);
    wire.hears("v1.fill", &first);
    wire.idle(Duration::from_secs(3_600));
    // Time goes on by another market's order.
    wire.hears(
        "v1.order",
        &state(sale(), "OPEN", "UNSPECIFIED", "0.0", 3_600),
    );
    wire.look();
    wire.look();
    wire.events();
    // It then traded more than was heard: its history is read from before it was placed.
    wire.account.fills = vec![trade("5-1", "0.05", 3_601), first];
    wire.hears(
        "v1.order",
        &state(resting(), "OPEN", "UNSPECIFIED", "0.15", 3_602),
    );
    wire.look();
    assert_eq!(traded(&wire.events()), [("5-1".to_owned(), 25, true)]);
}

/// What an order states traded beyond the fills heard is read, not guessed.
#[test]
fn an_order_that_traded_more_than_was_heard_has_its_trades_read() {
    let mut wire = Wire::ready();
    placed(&mut wire);
    wire.idle(Duration::from_secs(300));
    wire.hears(
        "v1.order",
        &state(resting(), "OPEN", "UNSPECIFIED", "0.1", 2),
    );
    assert!(traded(&wire.events()).is_empty(), "a sum is no fill");
    wire.next_look();
    assert_eq!(wire.methods(), ["v1/open_orders"]);
    wire.answer_until(|method| method == "v1/fill_history");
    // From before it was placed.
    let from: i64 = wire.asked[0].params["start_time"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    assert!(from <= START - 10 * SEC, "{from}");
    // GRVT's history lags at first.
    wire.answer_all();
    assert!(traded(&wire.events()).is_empty());
    wire.account.fills = vec![trade("1-1", "0.1", 1)];
    wire.look();
    wire.look();
    assert_eq!(traded(&wire.events()), [("1-1".to_owned(), 50, true)]);
    // And once whole it is read no more.
    wire.idle(Duration::from_secs(600));
    assert!(wire.asked.is_empty(), "{:?}", wire.asked);
}

/// An order that ended owing a trade is followed until it is told.
#[test]
fn an_order_that_ended_owing_a_trade_is_read_until_it_is_told() {
    let mut wire = Wire::ready();
    placed(&mut wire);
    wire.account.open.clear();
    wire.hears(
        "v1.order",
        &state(resting(), "FILLED", "UNSPECIFIED", "0.25", 2),
    );
    wire.hears("v1.fill", &trade("1-1", "0.1", 1));
    for _ in 0..4 {
        wire.look();
    }
    wire.account.fills = vec![trade("1-2", "0.15", 2), trade("1-1", "0.1", 1)];
    wire.events();
    for _ in 0..16 {
        wire.look();
    }
    assert_eq!(traded(&wire.events()), [("1-2".to_owned(), 75, true)]);
}

#[test]
fn a_history_of_many_pages_is_read_to_its_end() {
    let mut wire = Wire::ready();
    wire.account.page = 2;
    wire.account.fills = (1..=5)
        .rev()
        .map(|n| trade(&format!("{n}-1"), "0.1", n))
        .collect();
    wire.again();
    assert_eq!(traded(&wire.events()).len(), 5);
    assert!(wire.asked.is_empty());
}

/// The snapshot a fill stream may open with holds past trades. The history the resync reads holds each
/// not told, so none is told from it.
#[test]
fn a_past_trade_of_a_snapshot_is_told_by_the_history_alone() {
    let mut wire = Wire::new();
    wire.open();
    wire.answer(|_| {}).unwrap();
    let fill = wire.read();
    wire.frame(&subscribed(&fill, 1, 1));
    wire.frame(&feed("v1.fill", 0, &trade("1-1", "0.1", 1)));
    wire.answer_all();
    assert!(wire.is_live());
    assert!(traded(&wire.events()).is_empty());
    wire.account.fills = vec![trade("1-1", "0.1", 1)];
    wire.resync();
    wire.answer_all();
    assert_eq!(traded(&wire.events()), [("1-1".to_owned(), 50, true)]);
}

// The resync.

#[test]
fn the_resync_reads_the_lists_and_both_histories_one_at_a_time_and_tells_them_whole() {
    let mut wire = Wire::ready();
    placed(&mut wire);
    wire.hears("v1.order", &sale());
    wire.events();
    wire.advance(Duration::from_secs(5));
    wire.account = Account {
        open: vec![state(resting(), "OPEN", "UNSPECIFIED", "0.1", 1)],
        positions: vec![
            position("BTC_USDT_Perp", "0.1"),
            position("ETH_USDT_Perp", "-0.3"),
        ],
        orders: vec![cancelled(sale(), "0.0", 2)],
        fills: vec![trade("1-1", "0.1", 1)],
        ..Account::default()
    };
    wire.drop_connection();
    wire.up();
    wire.events();
    let watermark = WallNs(wire.wall);
    wire.resync();
    for (n, method) in LISTS.into_iter().enumerate() {
        assert_eq!(wire.methods(), [method]);
        assert_eq!(wire.asked[0].charge, list_charge());
        assert_eq!(wire.asked[0].params["sub_account_id"], SUB_ACCOUNT);
        let history = n >= 2;
        assert_eq!(wire.asked[0].params.get("start_time").is_some(), history);
        assert!(wire.asked[0].params.get("end_time").is_none());
        assert!(wire.events().is_empty(), "told whole or not at all");
        wire.advance(Duration::from_millis(100));
        wire.answer(|_| {}).unwrap();
    }
    assert!(wire.asked.is_empty());
    let events = wire.events();
    let ExecEvent::ResyncOrder(row) = &events[1] else {
        panic!("{events:?}");
    };
    let listed = VenueOrderSnapshot {
        cid: Some(CidMatch::Ours(cid(0))),
        vid: vid(OID),
        inst: BTC,
        side: Side::Buy,
        state: VenueOrderState::Open,
        px: Some(Ticks(310_002)),
        qty: orders::lots("0.25"),
        cum_filled: orders::lots("0.1"),
        post_only: Some(true),
        reduce_only: Some(false),
    };
    assert_eq!(*row, listed);
    let flat = |event: &ExecEvent| match event {
        ExecEvent::ResyncPosition { inst, qty, .. } => (*inst, *qty),
        other => panic!("{other:?}"),
    };
    assert_eq!(events[0], ExecEvent::ResyncBegin { watermark });
    assert_eq!(flat(&events[2]), (BTC, SignedLots(50)));
    assert_eq!(flat(&events[3]), (ETH, SignedLots(-30)));
    assert_eq!(traded(&events[4..5]), [("1-1".to_owned(), 50, true)]);
    assert_eq!(events[5], ExecEvent::ResyncEnd);
    // What the history says ended follows it.
    assert_eq!(stood(&events[6..]), [(OTHER, canceled(), 0)]);
    assert_eq!(events.len(), 7);
}

/// A list may be the bare rows, or stand one `result` deeper, as an answer in GRVT's SDK does.
#[test]
fn a_list_one_result_deeper_is_read_alike() {
    let mut wire = Wire::new();
    wire.account = with_open(resting());
    wire.account.page = 1;
    wire.account.fills = vec![trade("1-2", "0.1", 2), trade("1-1", "0.1", 1)];
    wire.up();
    wire.events();
    wire.resync();
    while !wire.asked.is_empty() {
        wire.answer(|answer| {
            let mut inner = json!({"result": answer["result"]});
            if let Some(next) = answer.get("next").cloned() {
                inner["next"] = next;
                answer.as_object_mut().unwrap().remove("next");
            }
            answer["result"] = inner;
        })
        .unwrap();
    }
    let events = wire.events();
    assert_eq!(traded(&events).len(), 2);
    assert!(
        events
            .iter()
            .any(|event| matches!(event, ExecEvent::ResyncOrder(_)))
    );
}

/// Done line: a resync refused when a list may not be whole. Nothing of it is told, and it is read
/// again.
#[test]
fn a_resync_is_refused_when_a_list_may_not_be_whole() {
    type Change = fn(&mut Value);
    let cases: [(usize, Change); 24] = [
        // A next page of a list GRVT gives none.
        (0, |a| a["next"] = "more".into()),
        (1, |a| a["next"] = "more".into()),
        // A second list, beside the first or within the deeper form.
        (0, |a| a["triggers"] = json!([{}])),
        (1, |a| a["isolated"] = json!([{}])),
        (0, |a| {
            a["result"] = json!({"result": a["result"], "more": [{}]})
        }),
        // No list, and no word on whether there is more.
        (0, |a| a["result"] = json!(null)),
        (1, |a| a["result"] = json!({})),
        (2, |a| a["next"] = json!(null)),
        (2, |a| drop(a.as_object_mut().unwrap().remove("next"))),
        (3, |a| drop(a.as_object_mut().unwrap().remove("next"))),
        (3, |a| a["next"] = json!(7)),
        // A page named before.
        (3, |a| a["next"] = "1".into()),
        // A row that cannot be read.
        (0, |a| a["result"][0]["legs"][0]["size"] = "much".into()),
        (0, |a| a["result"][0] = json!([])),
        (1, |a| a["result"][0]["size"] = json!(null)),
        (2, |a| a["result"][0]["state"]["traded_size"] = json!([])),
        (3, |a| a["result"][0]["price"] = "62000.5".into()),
        // An open order on a market the spec table lacks.
        (0, |a| {
            a["result"][0]["legs"][0]["instrument"] = "XRP_USDT_Perp".into()
        }),
        // Two rows that cannot both hold, and an open order under no id.
        (0, |a| a["result"] = json!([a["result"][0], a["result"][0]])),
        (1, |a| a["result"] = json!([a["result"][0], a["result"][0]])),
        (0, |a| a["result"][0]["order_id"] = "0x00".into()),
        // Refused, by its rate or otherwise.
        (0, |a| *a = with(error(1002), json!({"id": a["id"]}))),
        (3, |a| *a = with(error(1006), json!({"id": a["id"]}))),
        (2, |a| *a = with(error(1014), json!({"id": a["id"]}))),
    ];
    for (case, (at, change)) in cases.into_iter().enumerate() {
        let mut wire = Wire::new();
        wire.account = Account {
            open: vec![resting()],
            positions: vec![position("BTC_USDT_Perp", "0.2")],
            orders: vec![cancelled(resting(), "0.0", 1)],
            fills: vec![trade("1-2", "0.1", 2), trade("1-1", "0.1", 1)],
            page: 1,
            ..Account::default()
        };
        // Followed, so that its history row is read.
        wire.up();
        wire.hears("v1.order", &resting());
        wire.events();
        wire.resync();
        wire.answer_until(|method| method == LISTS[at]);
        if case == 11 {
            wire.answer(|_| {}).unwrap();
        }
        let _ = wire.answer(change);
        assert!(
            wire.asked.is_empty(),
            "{case}: it waits for the read's timer"
        );
        assert!(wire.events().is_empty(), "{case}");
        assert!(wire.reconnects.is_empty(), "{case}");
        assert_eq!(wire.limited.len(), usize::from(case == 22), "{case}");
        // The read is made again, the same page of it, and the resync is whole.
        wire.advance(TIMEOUT);
        wire.answer_all();
        let events = wire.events();
        assert_eq!(events.resyncs(), Some(1), "{case}: {events:?}");
        assert_eq!(traded(&events).len(), 2, "{case}");
        let rows = events
            .iter()
            .filter(|e| matches!(e, ExecEvent::ResyncOrder(_)));
        assert_eq!(rows.count(), 1, "{case}");
    }
}

trait Ends {
    fn resyncs(&self) -> Option<usize>;
}

impl Ends for Vec<ExecEvent> {
    /// How many resyncs were told whole, if any.
    fn resyncs(&self) -> Option<usize> {
        let ends = self.iter().filter(|event| **event == ExecEvent::ResyncEnd);
        Some(ends.count()).filter(|ends| *ends > 0)
    }
}

/// A read the buckets had no room for is never written, and no one says so.
#[test]
fn a_read_never_answered_is_asked_again_under_another_id() {
    let mut wire = Wire::new();
    wire.up();
    wire.events();
    wire.resync();
    let first = wire.read();
    wire.advance(TIMEOUT);
    assert_eq!(wire.methods(), ["v1/open_orders"]);
    // The answer to the first try is late: nothing waits for it.
    let late = wire.account.answer(&first, wire.wall);
    wire.frame(&with(late, json!({"result": [resting()]})));
    wire.answer_all();
    let events = wire.events();
    assert_eq!(events.resyncs(), Some(1));
    assert!(
        !events
            .iter()
            .any(|event| matches!(event, ExecEvent::ResyncOrder(_)))
    );
}

/// Members GRVT adds are passed over, whatever stands beside a history among them, and a list beside the
/// open orders or the positions that holds nothing (decision 0186).
#[test]
fn a_member_not_read_is_passed_over() {
    let mut wire = Wire::new();
    wire.account = with_open(with(resting(), json!({"added": {"by": "GRVT"}})));
    wire.account.fills = vec![trade("1-1", "0.1", 1)];
    wire.up();
    wire.resync();
    while !wire.asked.is_empty() {
        wire.answer(|answer| {
            answer["added"] = match answer["method"].as_str().unwrap().ends_with("_history") {
                true => json!([{}]),
                false => json!([]),
            };
            answer["also"] = 7.into();
        })
        .unwrap();
    }
    let events = wire.events();
    assert_eq!(events.resyncs(), Some(1));
    assert_eq!(traded(&events).len(), 1);
}

/// An order that ended as the lists were read is not told as resting by one from before its end.
#[test]
fn a_lagging_list_never_shows_an_ended_order_open() {
    let mut wire = Wire::ready();
    placed(&mut wire);
    wire.resync();
    wire.hears("v1.order", &cancelled(resting(), "0.0", 2));
    wire.events();
    wire.answer_all();
    let events = wire.events();
    assert_eq!(events.resyncs(), Some(1));
    assert!(
        !events
            .iter()
            .any(|event| matches!(event, ExecEvent::ResyncOrder(_)))
    );
    // Nor by the next look.
    wire.look();
    assert!(updates(&wire.events()).is_empty());
}

// The on-demand resync (decision 0171).

#[test]
fn an_on_demand_resync_asks_both_lists_at_once_and_tells_them_whole() {
    assert_eq!(exec::caps().order.resync_on_demand, Support::Native);
    let mut wire = Wire::ready();
    wire.account = with_open(resting());
    wire.account.positions = vec![position("BTC_USDT_Perp", "0.1")];
    let watermark = WallNs(wire.wall);
    wire.resync();
    assert_eq!(wire.methods(), ["v1/open_orders", "v1/positions"]);
    let [open, positions] = [wire.read(), wire.read()];
    let (open, positions) = (
        wire.account.answer(&open, wire.wall),
        wire.account.answer(&positions, wire.wall),
    );
    wire.advance(Duration::from_secs(1));
    // In either order.
    wire.frame(&positions);
    assert!(wire.events().is_empty());
    wire.frame(&open);
    let events = wire.events();
    assert_eq!(events[0], ExecEvent::ResyncBegin { watermark });
    assert!(matches!(events[1], ExecEvent::ResyncOrder(_)));
    assert!(matches!(events[2], ExecEvent::ResyncPosition { .. }));
    assert_eq!(events[3], ExecEvent::ResyncEnd);
    // Each answered once.
    wire.frame(&open);
    wire.frame(&positions);
    assert!(wire.events().is_empty());
}

#[test]
fn an_on_demand_resync_replaces_one_not_answered_and_a_bad_answer_tells_nothing() {
    let mut wire = Wire::ready();
    wire.resync();
    let first: Vec<_> = wire.asked.drain(..).collect();
    wire.account = with_open(resting());
    wire.resync();
    for asked in &first {
        let late = wire.account.answer(asked, wire.wall);
        wire.frame(&late);
    }
    assert!(wire.events().is_empty());
    wire.answer_all();
    assert_eq!(wire.events().resyncs(), Some(1));

    // Not whole: a decode error, and nothing told, by the other list either. It is not asked again.
    wire.resync();
    assert!(
        wire.answer(|answer| answer["next"] = "more".into())
            .is_err()
    );
    wire.answer(|_| {}).unwrap();
    assert!(wire.events().is_empty());
    assert!(wire.asked.is_empty());
}

/// A list of it refused, for its rate or anything else, fails it whole: told once, nothing asked again and
/// no reconnect, whichever list it was and whatever the other one answers (decision 0171 items 2 and 6).
#[test]
fn an_on_demand_resync_refused_is_told_as_failed_and_asked_no_more() {
    // Its rate, "internal error", a malformed request, one the pages do not list, and no code at all.
    for (code, holds) in [(1006, 1), (1002, 0), (1012, 0), (987_654, 0), (0, 0)] {
        for refused in [[true, false], [false, true], [true, true]] {
            for reversed in [false, true] {
                let case = format!("{code} {refused:?} {reversed}");
                let mut wire = Wire::ready();
                wire.account = with_open(resting());
                let watermark = WallNs(wire.wall);
                wire.resync();
                let mut answers = Vec::new();
                for refused in refused {
                    let asked = wire.read();
                    let whole = wire.account.answer(&asked, wire.wall);
                    let error = with(error(code), json!({"id": asked.id}));
                    answers.push((if refused { error } else { whole }, refused));
                }
                if reversed {
                    answers.reverse();
                }
                let first = answers.iter().position(|(_, refused)| *refused).unwrap();
                for (at, (answer, _)) in answers.iter().enumerate() {
                    wire.advance(Duration::from_millis(100));
                    wire.frame(answer);
                    let told = wire.events();
                    match at == first {
                        true => assert_eq!(told, [ExecEvent::ResyncFailed { watermark }], "{case}"),
                        false => assert!(told.is_empty(), "{case}: {told:?}"),
                    }
                }
                // Of a rate refused, the budget is held; the other's answer after it is not read.
                assert_eq!(wire.limited, vec![held(list_charge()); holds], "{case}");
                // Nothing of it is asked again, by any timer.
                for _ in 0..4 {
                    wire.advance(TIMEOUT);
                    let asked = wire.methods();
                    assert!(asked.iter().all(|m| *m == "v1/order"), "{case}: {asked:?}");
                    wire.answer_all();
                }
                assert!(wire.reconnects.is_empty(), "{case}");
                assert_eq!(wire.events().resyncs(), None, "{case}");
                // The next one is a resync of its own.
                let watermark = WallNs(wire.wall);
                wire.resync();
                assert_eq!(wire.methods(), ["v1/open_orders", "v1/positions"], "{case}");
                // The late answers of the failed one are none of its.
                for (answer, _) in &answers {
                    wire.frame(answer);
                }
                assert!(wire.events().is_empty(), "{case}");
                wire.answer_all();
                let events = wire.events();
                assert_eq!(events[0], ExecEvent::ResyncBegin { watermark }, "{case}");
                assert_eq!(events.resyncs(), Some(1), "{case}");
            }
        }
    }
}

/// One never answered is asked no more either: the session ends the epoch at its deadline.
#[test]
fn an_on_demand_resync_never_answered_is_left_to_the_session() {
    let mut wire = Wire::ready();
    wire.resync();
    wire.asked.clear();
    for _ in 0..4 {
        wire.advance(TIMEOUT);
        assert!(wire.asked.is_empty(), "{:?}", wire.asked);
    }
    assert!(wire.events().is_empty());
    assert!(wire.reconnects.is_empty());
}

// What ends an order.

/// Done line: ended by its own event, a query or a trustworthy resync, and by no cancel's answer.
#[test]
fn a_cancels_answer_ends_no_order_and_its_own_event_does() {
    let mut wire = Wire::ready();
    let mut books = Books::holding(order());
    placed(&mut wire);
    books.apply_all(vec![(meta_of(0), open_event())]);
    wire.ask(2, &cancel(both()), &reply("cancel"));
    let events = wire.metas_kept(&mut books);
    assert!(updates(&events).is_empty(), "{events:?}");
    assert_eq!(books.state(), OrdState::Open);
    // Nor does a refusal of it, one that finds nothing included.
    for code in [1004, 1002, 2300] {
        wire.ask(3, &cancel(both()), &error(code));
        assert!(updates(&wire.metas_kept(&mut books)).is_empty(), "{code}");
    }
    assert_eq!(books.state(), OrdState::Open);
    wire.hears("v1.order", &cancelled(resting(), "0.0", 2));
    wire.metas_kept(&mut books);
    assert_eq!(
        books.state(),
        OrdState::Terminal(TerminalKind::Canceled(CancelReason::Requested))
    );
}

/// A place accepted only provisionally is accepted for good, or refused, by what is told of it next,
/// once, before the order's own event; and one GRVT said rests before it answered is accepted for good at
/// once.
#[test]
fn a_provisional_acceptance_gets_its_second_phase_once() {
    let item = |vid| ItemRef {
        idx: 0,
        cid: Some(cid(0)),
        vid,
    };
    let accepted = |ack, vid| ExecEvent::Outcome {
        rpc: RpcId(1),
        item: Some(item(vid)),
        outcome: SubmitOutcome::Accepted { ack },
    };
    let pending = |wire: &mut Wire| {
        wire.ask(1, &VenueCommand::Place(order()), &reply("create_pending"));
        assert_eq!(wire.events(), [accepted(AckLevel::Provisional, None)]);
    };
    let last = accepted(AckLevel::Final, Some(vid(OID)));

    let mut wire = Wire::ready();
    pending(&mut wire);
    // Still under no id of GRVT's, it may yet be refused.
    let unnamed = with(resting(), json!({"order_id": "0x00"}));
    wire.hears("v1.order", &unnamed);
    assert_eq!(wire.events().len(), 1);
    wire.hears("v1.order", &resting());
    let events = wire.events();
    assert_eq!((events.len(), &events[0]), (2, &last));
    assert!(matches!(&events[1], ExecEvent::Order(_)));
    wire.hears("v1.order", &cancelled(resting(), "0.0", 2));
    assert_eq!(wire.events().len(), 1);

    // An IOC that found nothing was accepted all the same.
    let mut wire = Wire::ready();
    pending(&mut wire);
    wire.hears("v1.order", &cancelled(resting(), "0.0", 1));
    let events = wire.events();
    assert_eq!((events.len(), &events[0]), (2, &last));

    let mut wire = Wire::ready();
    pending(&mut wire);
    let refused = state(resting(), "REJECTED", "FAIL_POST_ONLY", "0.0", 1);
    wire.hears("v1.order", &with(refused, json!({"order_id": "0x00"})));
    let events = wire.events();
    let [
        ExecEvent::AsyncReject { target, op, reject },
        ExecEvent::Order(ended),
    ] = events.as_slice()
    else {
        panic!("{events:?}")
    };
    assert_eq!((target, *op), (&OrderRef::Client(cid(0)), OpKind::Place));
    assert_eq!(reject.kind, RejectKind::PostOnlyWouldCross);
    assert_eq!(reject.venue_code.as_deref(), Some("FAIL_POST_ONLY"));
    assert!(matches!(ended.state, VenueOrderState::Rejected(_)));

    let mut wire = Wire::ready();
    wire.try_send(1, &VenueCommand::Place(order())).unwrap();
    wire.hears("v1.order", &resting());
    assert_eq!(wire.events().len(), 1);
    wire.try_text(&orders::to(1, &reply("create_pending")))
        .unwrap();
    assert_eq!(wire.events(), [last]);
}

fn open_event() -> ExecEvent {
    ExecEvent::Order(OrderUpdate {
        cid: Some(CidMatch::Ours(cid(0))),
        vid: Some(vid(OID)),
        inst: BTC,
        side: Side::Buy,
        state: VenueOrderState::Open,
        cum_filled: orders::lots("0"),
        px: None,
        qty: None,
        post_only: None,
        reduce_only: None,
    })
}

impl Books {
    fn state(&self) -> OrdState {
        self.reg.get(cid(0)).unwrap().state()
    }
}

/// The consumer's own query finds how it ended, and says nothing of an order it does not find.
#[test]
fn a_query_ends_an_order_only_when_it_shows_it_ended() {
    let mut wire = Wire::ready();
    placed(&mut wire);
    wire.ask(2, &query(both()), &reply("order_cancelled"));
    let events = wire.events();
    let [ExecEvent::QueryResult(answer)] = &events[..] else {
        panic!("{events:?}");
    };
    assert_eq!(answer.found().unwrap().state, canceled());
    wire.ask(3, &query(both()), &error(1004));
    let nothing = QueryAnswer::new(RpcId(3), both(), None).unwrap();
    assert_eq!(wire.events(), [ExecEvent::QueryResult(nothing)]);
}

/// Applies the last resync told to `reg` with GRVT's snapshot declared `source`, an absence counting
/// `settle` after the order was sent.
fn resynced(books: &mut Books, events: &[ExecEvent], source: SnapshotSource, settle: Duration) {
    let caps = fbc_core::OrderCaps {
        snapshot_source: source,
        ..exec::caps().order
    };
    let mut snapshot = ResyncSnapshot {
        watermark: WallNs(0),
        requested_at: MonoNs(0),
        orders: vec![],
        positions: vec![],
    };
    for event in events {
        match event {
            ExecEvent::ResyncBegin { watermark } => snapshot.watermark = *watermark,
            ExecEvent::ResyncOrder(row) => snapshot.orders.push(row.clone()),
            ExecEvent::ResyncPosition { inst, qty, .. } => snapshot.positions.push((*inst, *qty)),
            _ => {}
        }
    }
    snapshot.requested_at = MonoNs(1_000 * SEC as u64);
    let sec = Duration::from_secs(1);
    let ladder = LadderConfig::new(sec, settle, sec, 1).unwrap();
    books.ingest += 1;
    let key = OrderKey {
        venue: None,
        ingest: books.ingest,
    };
    books.reg.resync(&ladder, &caps, &snapshot, key).unwrap();
}

/// The place's deadline passes: `Unknown`, in the codec and in the registry.
fn unanswered(wire: &mut Wire, books: &mut Books) {
    wire.expire(1);
    let events = wire.events();
    let [ExecEvent::Outcome { outcome, .. }] = &events[..] else {
        panic!("{events:?}");
    };
    let item = ItemRef {
        idx: 0,
        cid: Some(cid(0)),
        vid: None,
    };
    let at = MonoNs(5 * SEC as u64);
    let reg = &mut books.reg;
    reg.on_outcome(cid(0), OrderOp::Place, &item, outcome, at)
        .unwrap();
    assert_eq!(books.state(), OrdState::Unknown);
}

/// GRVT's snapshot is declared trustworthy (decision 0201 item 2), so its silence on an order in doubt ends
/// it once the consumer's settle time has passed. Were it not, the same resync would end nothing.
#[test]
fn an_orders_absence_ends_it_only_in_a_trustworthy_resync() {
    for source in [SnapshotSource::Untrustworthy, SnapshotSource::Trustworthy] {
        let mut wire = Wire::ready();
        let mut books = Books::holding(order());
        wire.try_send(1, &VenueCommand::Place(order())).unwrap();
        let sent = WallNs(wire.wall);
        books.reg.placement_sent(cid(0), MonoNs(1), sent).unwrap();
        unanswered(&mut wire, &mut books);
        wire.advance(LAG);
        wire.again();
        let events = wire.events();
        assert_eq!(events.resyncs(), Some(1));
        resynced(&mut books, &events, source, Duration::from_secs(1));
        let ended = source == SnapshotSource::Trustworthy;
        assert_eq!(books.state().is_terminal(), ended, "{source:?}");
    }
    let declared = exec::caps().order.snapshot_source;
    assert_eq!(declared, SnapshotSource::Trustworthy);
}

/// An order whose end was missed while disconnected is found by a read of that order.
#[test]
fn an_order_that_ended_while_disconnected_is_read_by_itself_and_ended() {
    let mut wire = Wire::ready();
    placed(&mut wire);
    wire.hears("v1.order", &sale());
    wire.events();
    // Neither list shows the first, and the history lags for both.
    wire.account = with_open(sale());
    wire.again();
    assert!(updates(&wire.events()).is_empty());
    wire.account.orders = vec![];
    wire.next_look();
    wire.answer_until(|method| method == "v1/order");
    let asked = wire.read();
    assert_eq!(
        asked.params,
        json!({"sub_account_id": SUB_ACCOUNT, "order_id": OID})
    );
    assert_eq!(asked.charge, order_charge());
    let mut answer = reply("order_cancelled");
    answer["id"] = asked.id.into();
    wire.frame(&answer);
    // The other was listed open, so it needs no read.
    assert_eq!(wire.methods(), ["v1/order_history"]);
    wire.answer_all();
    let events = wire.events();
    let told = stood(&events);
    assert_eq!(
        told,
        [(OTHER, VenueOrderState::Open, 0), (OID, canceled(), 50)]
    );
    // It traded 0.1 before it ended, and that trade is then read.
    wire.account.fills = vec![trade("1-1", "0.1", 1)];
    wire.look();
    assert_eq!(traded(&wire.events()), [("1-1".to_owned(), 50, true)]);
    wire.idle(Duration::from_secs(300));
    assert!(wire.asked.is_empty());
}

/// The order history shows it first where it can, in the resync itself.
#[test]
fn an_order_that_ended_while_disconnected_is_ended_by_the_history() {
    let mut wire = Wire::ready();
    placed(&mut wire);
    let foreign = with(cancelled(sale(), "0.0", 1), json!({"order_id": "0x0d0e01"}));
    let mut foreign = foreign;
    foreign["metadata"]["client_order_id"] = "5".into();
    wire.account = Account {
        orders: vec![foreign, cancelled(resting(), "0.0", 2), resting()],
        ..Account::default()
    };
    wire.again();
    assert_eq!(stood(&wire.events()), [(OID, canceled(), 0)]);
    wire.look();
    assert!(updates(&wire.events()).is_empty());
}

/// An order GRVT gave an id and then finds no trace of may still rest: it is asked for again, ever more
/// rarely, and never ended.
#[test]
fn an_order_grvt_knew_and_no_longer_finds_is_never_ended() {
    let mut wire = Wire::ready();
    placed(&mut wire);
    wire.account = Account::default();
    wire.again();
    let mut reads = Vec::new();
    for n in 0..1_000 {
        wire.next_look();
        reads.extend(wire.methods().contains(&"v1/order").then_some(n));
        while !wire.asked.is_empty() {
            if wire.methods() == ["v1/order"] && reads.last() != Some(&n) {
                reads.push(n);
            }
            wire.answer(|_| {}).unwrap();
        }
    }
    assert!(updates(&wire.events()).is_empty());
    let gaps: Vec<_> = reads.windows(2).map(|two| two[1] - two[0]).collect();
    assert_eq!(&gaps[..7], [1, 2, 4, 8, 16, 32, 64]);
    assert!(gaps[7..].iter().all(|gap| *gap == 64), "{gaps:?}");
}

/// A read of one order that is never answered is asked for three times, and the look goes on without it.
/// What another gave is told as it comes.
#[test]
fn a_read_of_a_look_that_fails_costs_only_itself() {
    let mut wire = Wire::ready();
    placed(&mut wire);
    wire.hears("v1.order", &sale());
    wire.events();
    wire.account = Account::default();
    wire.again();
    wire.next_look();
    wire.account.orders = vec![cancelled(sale(), "0.0", 1), cancelled(resting(), "0.0", 1)];
    wire.answer_until(|method| method == "v1/order");
    let first = wire.asked[0].params["order_id"].clone();
    wire.answer(|_| {}).unwrap();
    let ended = [(id_of(first.as_str().unwrap()), canceled(), 0)];
    assert_eq!(stood(&wire.events()), ended);
    for _ in 0..3 {
        assert_eq!(wire.methods(), ["v1/order"]);
        let other = wire.read();
        assert_ne!(other.params["order_id"], first);
        wire.advance(TIMEOUT);
    }
    // The history then ends it.
    assert_eq!(wire.methods(), ["v1/order_history"]);
    wire.answer_all();
    assert_eq!(updates(&wire.events()).len(), 1);

    // One refused is not asked for again by the same look.
    let mut wire = Wire::ready();
    placed(&mut wire);
    wire.account = Account::default();
    wire.again();
    wire.next_look();
    wire.answer_until(|method| method == "v1/order");
    wire.answer(|a| *a = with(error(1002), json!({"id": a["id"]})))
        .unwrap();
    assert_eq!(wire.methods(), ["v1/order_history"]);
}

/// An order of another client that a missed event told is told by the first look.
#[test]
fn an_open_order_not_followed_is_told_by_the_look() {
    let mut wire = Wire::new();
    wire.again();
    wire.events();
    let mut row = with(resting(), json!({"order_id": OTHER}));
    row["metadata"]["client_order_id"] = "5".into();
    wire.account = with_open(row);
    wire.look();
    let events = wire.events();
    assert_eq!(stood(&events), [(OTHER, VenueOrderState::Open, 0)]);
    assert_eq!(updates(&events)[0].cid, Some(CidMatch::Unparseable));
    wire.advance(Duration::from_secs(60));
    assert!(wire.asked.is_empty());
}

/// Its reads never crowd anything out: one at a time, no more than ten orders a look.
#[test]
fn a_look_reads_no_more_than_ten_orders_one_at_a_time() {
    let mut wire = Wire::ready();
    for n in 0..25 {
        let mut row = with(resting(), json!({"order_id": format!("0x0d0e{n:02}")}));
        row["metadata"]["client_order_id"] = "5".into();
        wire.hears("v1.order", &row);
    }
    wire.again();
    let mut asked = Vec::new();
    for _ in 0..3 {
        wire.next_look();
        let mut singles = 0;
        while let Some(front) = wire.asked.front().cloned() {
            assert_eq!(wire.asked.len(), 1);
            if front.method == "v1/order" {
                singles += 1;
                asked.push(front.params["order_id"].to_string());
            }
            wire.answer(|_| {}).unwrap();
        }
        assert!(singles <= 10, "{singles}");
    }
    asked.sort();
    asked.dedup();
    assert_eq!(asked.len(), 25, "none is left waiting by another");
}

/// A late answer says GRVT has the order, and nothing says how it stands: it is read.
#[test]
fn an_order_a_late_answer_names_is_read() {
    let mut wire = Wire::ready();
    wire.try_send(1, &VenueCommand::Place(order())).unwrap();
    wire.expire(1);
    wire.try_text(&orders::to(1, &reply("create_open")))
        .unwrap();
    wire.events();
    wire.account.orders = vec![cancelled(resting(), "0.0", 2)];
    wire.look();
    assert_eq!(stood(&wire.events()), [(OID, canceled(), 0)]);
}

/// A create refused leaves nothing to look for.
#[test]
fn an_order_refused_is_not_looked_for() {
    let mut wire = Wire::ready();
    wire.ask(1, &VenueCommand::Place(order()), &reply("create_rejected"));
    wire.again();
    wire.look();
    wire.idle(Duration::from_secs(4_000));
    assert!(wire.asked.is_empty(), "{:?}", wire.asked);
}

// The end of an order GRVT never received (decision 0198).

/// An hour, the orders' expiry.
const EXPIRY: Duration = Duration::from_secs(3_600);

/// [`order`] sent and never answered, on GRVT with `account`, and its expiry, the lag bound and the
/// look after them reached. The look's reads are not answered yet.
fn never_answered(account: Account) -> Wire {
    let mut wire = Wire::ready();
    wire.try_send(1, &VenueCommand::Place(order())).unwrap();
    wire.expire(1);
    wire.idle(EXPIRY);
    wire.events();
    // Up to the first look past the bound.
    wire.look_for("v1/account_summary");
    wire.account = account;
    wire
}

#[test]
fn an_order_grvt_never_received_is_ended_once_its_expiry_and_the_lag_are_past() {
    let mut wire = never_answered(Account::default());
    let look = wire.wall;
    assert!(
        look > START + (3_600 + 20) * SEC,
        "past the expiry by more than the bound"
    );
    let mut asked = Vec::new();
    while let Some(front) = wire.asked.front().cloned() {
        asked.push(front.method.clone());
        if front.method.ends_with("_history") {
            let from: i64 = front.params["start_time"]
                .as_str()
                .unwrap()
                .parse()
                .unwrap();
            assert!(from <= START + 10 * SEC - 10 * SEC, "{from}");
        }
        assert!(updates(&wire.events()).is_empty());
        wire.answer(|_| {}).unwrap();
    }
    let reads = [
        "v1/account_summary",
        "v1/open_orders",
        "v1/order",
        "v1/order_history",
        "v1/fill_history",
    ];
    assert_eq!(asked, reads);
    let metas = wire.metas();
    let [(meta, ExecEvent::Order(end))] = &metas[..] else {
        panic!("{metas:?}");
    };
    assert_eq!((meta.exch_ts, meta.venue_seq), (None, None));
    assert_eq!(end.cid, Some(CidMatch::Ours(cid(0))));
    assert_eq!(end.state, VenueOrderState::Canceled(CancelReason::Venue));
    assert_eq!(end.cum_filled.get(), 0);
    assert_eq!(wire.exec.orders().never_received(), 1);
    wire.idle(Duration::from_secs(600));
    assert!(wire.asked.is_empty());
}

/// Why an absence must never count on GRVT (decision 0201 item 2). The place is lost with its connection,
/// which comes back only well past the order's expiry. The new connection's resync misses the order before
/// the codec has read that GRVT never had it, however long past the expiry a settle time reaches. One that
/// never passes leaves the order to the codec, and it is let go.
#[test]
fn an_order_lost_with_its_connection_is_let_go_only_if_no_absence_counts() {
    let past_expiry = EXPIRY + Duration::from_secs(60);
    for (settle, let_go) in [(past_expiry, false), (Duration::MAX, true)] {
        let mut wire = Wire::ready();
        let mut books = Books::holding(order());
        wire.try_send(1, &VenueCommand::Place(order())).unwrap();
        let sent = WallNs(wire.wall);
        books.reg.placement_sent(cid(0), MonoNs(1), sent).unwrap();
        unanswered(&mut wire, &mut books);
        wire.drop_connection();
        wire.advance(EXPIRY + Duration::from_secs(120));
        wire.again();
        let events = wire.events();
        assert_eq!(events.resyncs(), Some(1));
        assert_eq!(wire.exec.orders().never_received(), 0);
        let source = exec::caps().order.snapshot_source;
        resynced(&mut books, &events, source, settle);
        assert_eq!(books.state().is_terminal(), !let_go, "{settle:?}");

        for _ in 0..3 {
            wire.look();
            books.apply(&mut wire);
        }
        assert_eq!(wire.exec.orders().never_received(), 1);
        assert!(books.state().is_terminal());
        assert_eq!(books.reg.held_unheard().is_empty(), let_go, "{settle:?}");
    }
}

/// Any one of the reads that fails, is refused, is not whole or names the order leaves it as it is,
/// and it is read again.
#[test]
fn an_order_is_not_ended_as_never_received_on_anything_less() {
    type Change = fn(&mut Value);
    let refused: Change = |a| *a = with(error(1002), json!({"id": a["id"]}));
    let nothing: Change = |a| *a = json!({});
    let garbled: Change = |a| *a = json!({"id": a["id"], "result": 7});
    let not_whole: Change = |a| a["next"] = "2".into();
    let mut cases: Vec<(&str, Change)> = Vec::new();
    for method in [
        "v1/account_summary",
        "v1/open_orders",
        "v1/order_history",
        "v1/fill_history",
        "v1/order",
    ] {
        cases.extend([(method, refused), (method, garbled), (method, nothing)]);
    }
    cases.push(("v1/open_orders", not_whole));
    for (n, (method, change)) in cases.into_iter().enumerate() {
        let mut wire = never_answered(Account::default());
        for _ in 0..12 {
            let Some(front) = wire.asked.front() else {
                break;
            };
            if front.method == method {
                let _ = wire.answer(change);
                // One with no answer that can be read is given up by its timer.
                if wire.asked.is_empty() {
                    wire.advance(TIMEOUT);
                }
            } else {
                wire.answer(|_| {}).unwrap();
            }
        }
        assert!(updates(&wire.events()).is_empty(), "{n} {method}");
        assert_eq!(wire.exec.orders().never_received(), 0, "{n} {method}");
        // Made again, whole, it ends it.
        for _ in 0..8 {
            wire.look();
        }
        assert_eq!(wire.exec.orders().never_received(), 1, "{n} {method}");
        assert_eq!(updates(&wire.events()).len(), 1);
    }
}

/// A page cut off after the first is no whole history, whatever the first held.
#[test]
fn a_history_whose_later_page_fails_ends_nothing() {
    let mut wire = never_answered(Account {
        fills: vec![sale_trade("8-2", "0.1", 200), sale_trade("8-1", "0.1", 100)],
        page: 1,
        ..Account::default()
    });
    wire.answer_until(|method| method == "v1/fill_history");
    wire.answer(|_| {}).unwrap();
    assert_eq!(wire.asked[0].params["cursor"], "1");
    wire.answer(|a| *a = with(error(1015), json!({"id": a["id"]})))
        .unwrap();
    wire.answer_all();
    assert_eq!(wire.exec.orders().never_received(), 0);
}

/// This machine's clock more than 10 s ahead of GRVT's ends nothing: by GRVT's the order may still
/// arrive.
#[test]
fn a_clock_ahead_of_grvts_by_more_than_the_lag_ends_nothing() {
    for (behind, ends) in [
        (10 * SEC, true),
        (10 * SEC + 1, false),
        (3_600 * SEC, false),
    ] {
        let mut wire = never_answered(Account {
            ahead: -behind,
            ..Account::default()
        });
        wire.answer_all();
        for _ in 0..4 {
            wire.look();
        }
        assert_eq!(wire.exec.orders().never_received() == 1, ends, "{behind}");
        // GRVT's ahead of this one's only makes the expiry surer.
        wire.account.ahead = 3_600 * SEC;
        for _ in 0..20 {
            wire.look();
        }
        assert_eq!(wire.exec.orders().never_received(), 1);
    }
}

/// How long the read of the clock took counts against it: the answer may have been written at once.
#[test]
fn a_time_grvt_stated_long_before_it_was_heard_proves_no_clock() {
    let mut wire = never_answered(Account::default());
    let asked = wire.read();
    assert_eq!(asked.method, "v1/account_summary");
    let stated = wire.account.answer(&asked, wire.wall - 7 * SEC);
    wire.advance(Duration::from_secs(4));
    wire.frame(&stated);
    wire.answer_all();
    assert_eq!(wire.exec.orders().never_received(), 0);
}

/// An order that filled is never called gone. Only the fill history shows it here.
#[test]
fn an_order_whose_fill_only_the_history_shows_is_not_ended_as_never_received() {
    let mut wire = never_answered(Account {
        fills: vec![trade("1-1", "0.25", 5)],
        ..Account::default()
    });
    wire.answer_all();
    let events = wire.events();
    assert_eq!(traded(&events), [("1-1".to_owned(), 125, true)]);
    assert!(updates(&events).is_empty());
    // Its end is then read, by the id the fill gave.
    wire.account.orders = vec![state(resting(), "FILLED", "UNSPECIFIED", "0.25", 5)];
    for _ in 0..3 {
        wire.look();
    }
    assert_eq!(stood(&wire.events()), [(OID, VenueOrderState::Filled, 125)]);
    assert_eq!(wire.exec.orders().never_received(), 0);
}

/// One GRVT named, so that nothing can be made of it, is read for and never ended so. That holds for a
/// name a reader of 53 bits may have changed.
#[test]
fn an_order_grvt_named_is_read_for_and_never_ended_as_never_received() {
    let id = number(cid(0));
    let rounded: u64 = format!("{}", id as f64).parse().unwrap();
    for named in [
        json!(id.to_string()),
        json!(rounded),
        json!(id as f64 as u64),
    ] {
        // Under no id of GRVT's, so it may yet be refused.
        let mut row = with(resting(), json!({"order_id": "0x00"}));
        row["metadata"]["client_order_id"] = named.clone();
        let mut wire = Wire::ready();
        wire.try_send(1, &VenueCommand::Place(order())).unwrap();
        wire.hears("v1.order", &state(row, "PENDING", "UNSPECIFIED", "0.0", 1));
        wire.look_until(3_600 + 200);
        assert!(updates(&wire.events()).is_empty(), "{named}");
        assert_eq!(wire.exec.orders().never_received(), 0, "{named}");
        // GRVT's clock is not asked for, since its expiry ends nothing.
        while wire.asked.is_empty() {
            wire.next_look();
        }
        assert_eq!(wire.methods(), ["v1/open_orders"], "{named}");
        wire.account.orders = vec![cancelled(resting(), "0.0", 7)];
        wire.answer_all();
        for _ in 0..20 {
            wire.look();
        }
        assert_eq!(stood(&wire.events()), [(OID, canceled(), 0)], "{named}");
    }
}

/// A row that says it was refused with nothing traded shows that GRVT does not have it. It tells its end
/// itself.
#[test]
fn an_order_a_history_shows_refused_ends_as_refused() {
    let row = state(resting(), "REJECTED", "FAIL_POST_ONLY", "0.0", 1);
    let mut wire = never_answered(Account {
        orders: vec![with(row, json!({"order_id": "0x00"}))],
        ..Account::default()
    });
    wire.answer_all();
    let refused = TerminalReject::new(RejectKind::PostOnlyWouldCross).unwrap();
    assert_eq!(
        stood(&wire.events()),
        [("", VenueOrderState::Rejected(refused), 0)]
    );
    assert_eq!(wire.exec.orders().never_received(), 0);
}

/// Two orders of ours past their expiry, one of which GRVT has.
#[test]
fn only_the_order_with_no_trace_is_ended() {
    let mut wire = Wire::ready();
    wire.try_send(1, &VenueCommand::Place(order())).unwrap();
    wire.try_send(2, &VenueCommand::Place(orders::sale()))
        .unwrap();
    wire.account.orders = vec![cancelled(sale(), "0.1", 9)];
    wire.account.fills = vec![sale_trade("3-1", "0.1", 9)];
    wire.look_until(3_600 + 40);
    let events = wire.events();
    let ends = stood(&events);
    let gone = VenueOrderState::Canceled(CancelReason::Venue);
    assert_eq!(ends, [(OTHER, canceled(), 10), ("", gone, 0)]);
    assert_eq!(traded(&events), [("3-1".to_owned(), 10, true)]);
    assert_eq!(wire.exec.orders().never_received(), 1);
}

// Rates, timers and what the journal keeps.

#[test]
fn a_rate_refusal_of_a_read_holds_its_budget_alone() {
    let mut wire = Wire::ready();
    placed(&mut wire);
    wire.account = Account::default();
    wire.again();
    wire.next_look();
    wire.answer_until(|method| method == "v1/order");
    wire.answer(|a| *a = with(error(1006), json!({"id": a["id"]})))
        .unwrap();
    assert_eq!(wire.limited, [held(order_charge())]);
}

/// Every member of a private frame that names the account is hidden, and the codec decodes what is left
/// as it did the whole.
#[test]
fn what_names_the_account_is_hidden_and_nothing_decoded_rests_on_it() {
    let codec = Wire::ready();
    let hide = |frame: &Value| {
        let text = frame.to_string();
        let spans = codec
            .exec
            .redact_inbound(Inbound::Frame(RawFrame::Text(&text)));
        let spans = spans.body().to_vec();
        check_redactions(text.as_bytes(), &spans).unwrap();
        let mut blanked = text.into_bytes();
        for span in &spans {
            blanked[span.start as usize..span.end as usize].fill(b'2');
        }
        String::from_utf8(blanked).unwrap()
    };
    let signer = "5a5a5a5a";
    let shown = |text: &str| {
        for hidden in [SUB_ACCOUNT, signer, "1a1a1a1a", "2b2b2b2b", "abcdef0123"] {
            assert!(!text.contains(hidden), "{hidden} in {text}");
        }
    };
    let builder = format!("0x{}", "abcdef0123".repeat(4));
    let mut order = with(resting(), json!({"builder": builder}));
    order["metadata"]["client_order_id"] = number(cid(0)).to_string().into();
    let fill = with(trade("209358-2", "0.1", 1), json!({"builder": builder}));
    let selector = format!("{SUB_ACCOUNT}-BTC_USDT_Perp");
    let (mut whole, mut blank) = (Wire::ready(), Wire::ready());
    for frame in [
        with(feed("v1.order", 1, &order), json!({"selector": selector})),
        with(feed("v1.fill", 1, &fill), json!({"selector": SUB_ACCOUNT})),
        feed("v1.position", 1, &position("BTC_USDT_Perp", "0.1")),
    ] {
        let hidden = hide(&frame);
        shown(&hidden);
        for kept in [OID, "9224360184359420471", "209358-2"] {
            assert_eq!(
                hidden.contains(kept),
                frame.to_string().contains(kept),
                "{kept}"
            );
        }
        whole.frame(&frame);
        blank.try_text(&hidden).unwrap();
    }
    assert_eq!(whole.metas(), blank.metas());

    // The answers, a refusal that names the account among them.
    for name in [
        "subscribed",
        "open_orders",
        "order_history",
        "fill_history",
        "account_summary",
        "positions",
    ] {
        shown(&hide(&private(name)));
    }
    let named =
        json!({"error": {"code": 1001, "message": format!("no such account {SUB_ACCOUNT}")}});
    let hidden = hide(&named);
    shown(&hidden);
    assert!(hidden.contains("1001"));
    // An address may stand in any member.
    let wallet = json!({"added_later": crate::signing_vectors::header("address")});
    assert!(!hide(&wallet).contains(&crate::signing_vectors::header("address")[2..]));
    let plain = json!({"error": {"code": 2064, "message": "Invalid limit price tick"}});
    assert_eq!(hide(&plain), plain.to_string());
    // A frame cut short, or none, is still one the journal can keep.
    for text in [
        "",
        "\"",
        "{\"signer\":\"0x5a",
        "{\"signer\":\"a\\",
        "\u{e9}\"\u{e9}",
    ] {
        let spans = codec
            .exec
            .redact_inbound(Inbound::Frame(RawFrame::Text(text)));
        check_redactions(text.as_bytes(), spans.body()).unwrap();
    }
    // GRVT sends no binary frame, so of one nothing is known, and all of it is hidden.
    for bytes in [&b""[..], b"x", b"\x00abc"] {
        let binary = codec
            .exec
            .redact_inbound(Inbound::Frame(RawFrame::Binary(bytes)));
        let hidden = binary.body().iter().flat_map(|part| part.clone());
        assert!(hidden.eq(0..bytes.len() as u32), "{bytes:?}");
    }
}

#[test]
fn the_codec_asks_for_no_nonce_of_its_own_and_plans_its_login() {
    let wire = Wire::new();
    let plan = wire.exec.login(wire::STREAM, &wire.ctx()).unwrap();
    assert!(!format!("{plan:?}").contains("synthetic-api-key"));
}

// How far back a history goes, and what is remembered.

/// From when the next history asked is read.
fn history_from(wire: &mut Wire) -> i64 {
    wire.answer_until(|method| method.ends_with("_history"));
    let from = wire.asked[0].params["start_time"].as_str().unwrap();
    from.parse().unwrap()
}

const MINUTE: i64 = 60 * SEC;

/// The next connection reads from a minute before the time a stream had last given when the last fill
/// history read whole began, and from no later for anything heard since. It never goes back.
#[test]
fn a_reconnect_reads_from_before_the_last_history_read_whole_began() {
    let open = |at| state(sale(), "OPEN", "UNSPECIFIED", "0.0", at);
    let next = |wire: &mut Wire| {
        wire.drop_connection();
        wire.up();
        wire.resync();
        history_from(wire)
    };
    let from = |secs| START + secs * SEC - MINUTE;
    for (stream, row) in [
        ("v1.order", open(100)),
        ("v1.fill", sale_trade("3-1", "0.1", 100)),
    ] {
        let mut wire = Wire::ready();
        wire.account = with_open(sale());
        // Past each time below.
        wire.advance(Duration::from_secs(600));
        wire.hears(stream, &row);
        // What a stream gives says nothing of what it lost.
        assert_eq!(next(&mut wire), START - MINUTE, "{stream}");
        // Nor while that read is under way.
        wire.hears("v1.order", &open(180));
        wire.answer_until(|method| method == "v1/fill_history");
        assert_eq!(next(&mut wire), START - MINUTE, "{stream}");
        // Read whole, it goes on to what was known as it began.
        wire.hears("v1.order", &open(200));
        wire.answer_all();
        assert_eq!(next(&mut wire), from(180), "{stream}");
        // The first look the same, and one that is not whole says nothing.
        wire.answer_all();
        wire.hears("v1.order", &open(300));
        wire.next_look();
        wire.answer_until(|method| method == "v1/fill_history");
        assert_eq!(next(&mut wire), from(200), "{stream}");
        wire.answer_all();
        wire.look();
        assert_eq!(next(&mut wire), from(300), "{stream}");
        // Never back.
        wire.answer_all();
        wire.look();
        wire.hears("v1.order", &open(-7_200));
        wire.idle(Duration::from_secs(310));
        assert_eq!(next(&mut wire), from(300), "{stream}");
        // Either stream's latest time counts, whichever came last.
        wire.answer_all();
        wire.look();
        wire.hears("v1.fill", &sale_trade("3-2", "0.1", 500));
        wire.hears("v1.order", &open(450));
        wire.idle(Duration::from_secs(310));
        assert_eq!(next(&mut wire), from(500), "{stream}");
    }
    // Nor to before this codec began, from which on every trade is told.
    let mut wire = Wire::ready();
    wire.account = with_open(sale());
    wire.hears("v1.order", &open(-7_200));
    wire.idle(Duration::from_secs(310));
    assert_eq!(next(&mut wire), START - MINUTE);
}

/// A time far ahead is taken for this machine's when the read began, for good: the
/// next time GRVT gives counts again, and a trade lost after it is found.
#[test]
fn a_wild_time_moves_the_start_of_no_later_history_past_a_trade() {
    let day = 86_400;
    let order = |at| state(sale(), "OPEN", "UNSPECIFIED", "0.0", at);
    let mut stranger = with(order(day), json!({"order_id": "0x0d0e07"}));
    stranger["metadata"]["client_order_id"] = "5".into();
    let mut elsewhere = stranger.clone();
    elsewhere["legs"][0]["instrument"] = "XRP_USDT_Perp".into();
    let of_no_one = json!({"order_id": "0x0d0e07", "client_order_id": "5"});
    for (stream, row) in [
        ("v1.order", stranger),
        ("v1.order", elsewhere),
        ("v1.fill", with(trade("8-1", "0.1", day), of_no_one)),
    ] {
        let mut wire = Wire::ready();
        wire.look();
        wire.hears(stream, &row);
        wire.account.open.push(order(1));
        if stream == "v1.order" && row["legs"][0]["instrument"] != "XRP_USDT_Perp" {
            wire.account.open.push(row);
        }
        let begun = |wire: &mut Wire| {
            wire.look_for("v1/open_orders");
            wire.answer(|_| {}).unwrap();
            assert_eq!(wire.methods(), ["v1/fill_history"]);
            let from = wire.asked[0].params["start_time"].as_str().unwrap();
            let from: i64 = from.parse().unwrap();
            let at = wire.wall;
            wire.answer_all();
            (at, from)
        };
        let (first, _) = begun(&mut wire);
        wire.events();
        // GRVT's next time is later than that, and long before the read after it.
        wire.idle(Duration::from_secs(290));
        let (second, from) = begun(&mut wire);
        assert_eq!(from, first - MINUTE, "{stream}");
        let real = (second - START) / SEC + 5;
        wire.hears("v1.order", &order(real));
        wire.idle(Duration::from_secs(290));
        begun(&mut wire);
        let lost = &lost_trades(real + 1)[0];
        wire.next("v1.fill", lost);
        wire.account.fills = vec![lost.clone()];
        assert_eq!(begun(&mut wire).1, START + real * SEC - MINUTE, "{stream}");
        assert_eq!(traded(&wire.events()).len(), 1, "{stream}");
    }
}

/// The same when a reconnect's own resync is the first to read after it.
#[test]
fn a_wild_time_moves_no_resyncs_start_past_a_trade() {
    let mut wire = Wire::ready();
    wire.account = with_open(sale());
    wire.look();
    let day = state(sale(), "OPEN", "UNSPECIFIED", "0.0", 86_400);
    wire.hears("v1.order", &day);
    wire.again();
    let read = wire.wall;
    wire.advance(Duration::from_secs(5));
    wire.drop_connection();
    wire.up();
    wire.resync();
    assert_eq!(history_from(&mut wire), read - MINUTE);
}

/// An account whose orders and trades are all on markets the spec table lacks reads no longer a history
/// each time.
#[test]
fn the_times_of_other_markets_move_the_start_of_the_next_history() {
    let market = json!({"instrument": "XRP_USDT_Perp"});
    let mut order = state(resting(), "OPEN", "UNSPECIFIED", "0.0", 200);
    order["legs"][0]["instrument"] = "XRP_USDT_Perp".into();
    for (stream, row) in [
        ("v1.order", order),
        ("v1.fill", with(trade("8-1", "0.1", 200), market)),
    ] {
        let mut wire = Wire::ready();
        wire.look();
        wire.idle(Duration::from_secs(200));
        wire.hears(stream, &row);
        wire.idle(Duration::from_secs(300));
        wire.drop_connection();
        wire.up();
        wire.resync();
        let from = history_from(&mut wire);
        assert_eq!(from, START + 200 * SEC - MINUTE, "{stream}");
    }
}

/// A look that reads an order by itself, and no history, says nothing of the trades.
#[test]
fn a_look_without_the_fill_history_moves_no_start_of_the_next() {
    let mut wire = Wire::ready();
    placed(&mut wire);
    wire.look();
    // A list leaves the order out, so it is read.
    let whole = std::mem::take(&mut wire.account);
    wire.resync();
    wire.answer_all();
    wire.account = whole;
    wire.hears(
        "v1.order",
        &state(sale(), "OPEN", "UNSPECIFIED", "0.0", 200),
    );
    wire.next_look();
    assert_eq!(wire.methods(), ["v1/order"]);
    wire.answer_all();
    wire.drop_connection();
    wire.up();
    wire.resync();
    assert_eq!(history_from(&mut wire), START - MINUTE);
}

// What a stream lost.

/// The trades a stream may lose here: a liquidation, and a trade of another client's order.
fn lost_trades(at: i64) -> [Value; 2] {
    let liquidation = with(
        private("liquidation")["feed"].clone(),
        json!({"trade_id": "9-1", "event_time": instant(at)}),
    );
    let foreign = json!({"order_id": "0x0d0e07", "client_order_id": "5"});
    [liquidation, with(trade("9-1", "0.1", at), foreign)]
}

/// A trade whose frame was lost is told, once, however late the loss shows: by the next trade's number,
/// or by none before the connection is gone. Meanwhile the other streams go on, and give later times.
#[test]
fn a_trade_lost_long_before_it_shows_is_read_all_the_same() {
    // The last before the look of the fifth minute, the first after it, and much later.
    for (until, seen) in [(290, false), (330, true), (900, true)] {
        for (kind, lost) in lost_trades(30).into_iter().enumerate() {
            // Whether the end of the order it filled is heard, and whether a number shows the loss.
            for (ended, jumps) in [(false, false), (false, true), (true, false), (true, true)] {
                let case = format!("{until} {kind} {ended} {jumps}");
                let mut wire = Wire::ready();
                wire.account = with_open(sale());
                wire.idle(Duration::from_secs(20));
                wire.next("v1.fill", &lost);
                wire.account.fills = vec![lost.clone()];
                if ended {
                    let whole = state(resting(), "FILLED", "UNSPECIFIED", "0.25", 30);
                    let mut whole = with(whole, json!({"order_id": "0x0d0e07"}));
                    whole["metadata"]["client_order_id"] = "5".into();
                    wire.hears("v1.order", &whole);
                }
                for at in (40..=until).step_by(10) {
                    wire.idle(Duration::from_secs(10));
                    wire.hears("v1.order", &state(sale(), "OPEN", "UNSPECIFIED", "0.0", at));
                }
                let told = traded(&wire.events());
                assert_eq!(told.len(), usize::from(seen), "{case}");
                if jumps {
                    wire.hears("v1.fill", &sale_trade("3-1", "0.1", until));
                    assert_eq!(wire.reconnects.len(), 1, "{case}");
                    wire.account
                        .fills
                        .insert(0, sale_trade("3-1", "0.1", until));
                }
                wire.again();
                wire.look();
                let mut all = told;
                all.extend(traded(&wire.events()));
                all.sort();
                let ids: Vec<_> = all.iter().map(|(id, ..)| id.as_str()).collect();
                let expected: &[_] = if jumps { &["3-1", "9-1"] } else { &["9-1"] };
                assert_eq!(ids, expected, "{case}");
            }
        }
    }
}

/// With nothing amiss to be seen, the open orders and the fill history are read every five minutes, from
/// where the last such read left off. That alone finds a lost trade, and an order whose end was lost.
#[test]
fn every_five_minutes_what_was_lost_unseen_is_read() {
    let mut wire = Wire::ready();
    placed(&mut wire);
    let mut sweeps = Vec::new();
    let mut froms = Vec::new();
    for n in 1..=90 {
        wire.next_look();
        let at = n * 10 + 10;
        if !wire.asked.is_empty() {
            assert_eq!(wire.methods(), ["v1/open_orders"], "one list at a time");
            wire.answer(|_| {}).unwrap();
            assert_eq!(wire.methods(), ["v1/fill_history"]);
            let from = wire.asked[0].params["start_time"].as_str().unwrap();
            froms.push((from.parse::<i64>().unwrap() - START) / SEC);
            wire.answer(|_| {}).unwrap();
            assert!(wire.asked.is_empty());
            sweeps.push(at);
        }
        wire.hears(
            "v1.order",
            &state(resting(), "OPEN", "UNSPECIFIED", "0.0", at),
        );
    }
    assert_eq!(sweeps, [310, 610, 910]);
    assert_eq!(froms, [-60, 240, 540]);

    for lost in lost_trades(500) {
        let mut wire = Wire::ready();
        placed(&mut wire);
        wire.idle(Duration::from_secs(490));
        wire.events();
        wire.next("v1.fill", &lost);
        wire.account.fills = vec![lost];
        wire.next("v1.order", &cancelled(resting(), "0.0", 500));
        wire.account.open.clear();
        wire.account.orders = vec![cancelled(resting(), "0.0", 500)];
        for _ in 0..12 {
            wire.look();
        }
        let events = wire.events();
        let told = traded(&events);
        assert_eq!(told.len(), 1);
        assert!(told[0].2, "read");
        assert_eq!(stood(&events), [(OID, canceled(), 0)]);
        assert!(wire.reconnects.is_empty());
    }
}

/// A fill history GRVT keeps refusing is given up, and made again five minutes later, from where it
/// was to start. What else a look reads goes on meanwhile.
#[test]
fn a_slow_read_that_fails_keeps_nothing_else_waiting() {
    let mut wire = Wire::ready();
    placed(&mut wire);
    wire.look_for("v1/open_orders");
    let mut begun = vec![wire.wall];
    while begun.len() < 3 {
        wire.answer_until(|method| method == "v1/fill_history");
        if wire.asked.is_empty() {
            wire.next_look();
            if !wire.asked.is_empty() {
                begun.push(wire.wall);
            }
            continue;
        }
        let page = wire.read();
        assert_eq!(page.params["start_time"], instant(-60));
        wire.frame(&with(error(1015), json!({"id": page.id})));
        wire.advance(TIMEOUT);
    }
    let apart: Vec<_> = begun.windows(2).map(|b| (b[1] - b[0]) / SEC).collect();
    assert_eq!(apart, [300, 300]);
    // An order a list leaves out is read before it, in the same look.
    wire.answer_until(|_| false);
    wire.account = Account::default();
    wire.resync();
    wire.answer_all();
    wire.next_look();
    assert_eq!(wire.methods(), ["v1/order"]);
}

/// A read that is due while another look reads the same is that one.
#[test]
fn a_look_for_something_else_puts_the_slow_read_off() {
    let mut wire = Wire::ready();
    placed(&mut wire);
    wire.idle(Duration::from_secs(200));
    // Owing, at 210 s, a trade no history has at first.
    wire.hears(
        "v1.order",
        &state(resting(), "OPEN", "UNSPECIFIED", "0.1", 1),
    );
    wire.look();
    wire.account.fills = vec![trade("1-1", "0.1", 1)];
    wire.look();
    assert_eq!(traded(&wire.events()).len(), 1);
    let last = wire.wall;
    wire.look_for("v1/open_orders");
    assert_eq!(wire.wall - last, 300 * SEC);
}

/// A made-up sequence, the same for the same seed.
struct Dice(u64);

impl Dice {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % n
    }

    fn one_in(&mut self, n: u64) -> bool {
        self.below(n) == 0
    }
}

/// GRVT in a random run: every trade and every version of every order of ours, each with when it was.
#[derive(Default)]
struct Venue {
    trades: Vec<(i64, Value)>,
    orders: Vec<Vec<(i64, Value)>>,
    /// Lots of the position in BTC.
    held: i64,
    /// How many seconds its reads are behind.
    lag: i64,
    /// As [`Account`]'s.
    finds_open_only: bool,
    by_creation: bool,
}

impl Venue {
    /// What its reads show `now`.
    fn shows(&self, now: i64) -> Account {
        let seen = |at: &i64| *at <= now - self.lag;
        let newest = |rows: &Vec<(i64, Value)>| {
            let row = rows.iter().rev().find(|(at, _)| seen(at));
            row.map(|(_, row)| row.clone())
        };
        let rows: Vec<_> = self.orders.iter().rev().filter_map(newest).collect();
        let (open, orders) = rows
            .into_iter()
            .partition(|row| row["state"]["status"] == "OPEN");
        let fills = self.trades.iter().rev().filter(|(at, _)| seen(at));
        Account {
            open,
            orders,
            fills: fills.map(|(_, row)| row.clone()).collect(),
            positions: vec![position("BTC_USDT_Perp", &btc(self.held))],
            finds_open_only: self.finds_open_only,
            by_creation: self.by_creation,
            ..Account::default()
        }
    }
}

/// `lots` of 0.002 BTC.
fn btc(lots: i64) -> String {
    let thousandths = lots.abs() * 2;
    let sign = if lots < 0 { "-" } else { "" };
    format!("{sign}{}.{:03}", thousandths / 1_000, thousandths % 1_000)
}

/// Random runs in which frames of all three streams are lost, some never showing, connections drop, answers
/// to places are lost and GRVT's reads lag: once it is quiet each trade was told once and no other, each
/// order of ours that ended was told so once, with all it traded, and none that rests was.
#[test]
fn nothing_a_stream_loses_is_lost_or_told_twice() {
    const RUNS: u64 = 40;
    let (mut lost, mut trades, mut ends) = ([0; 3], 0, 0);
    for seed in 0..RUNS {
        let mut dice = Dice(seed);
        let mut venue = Venue {
            lag: dice.below(10) as i64,
            finds_open_only: seed % 2 == 1,
            by_creation: seed % 4 > 1,
            ..Venue::default()
        };
        // One frame in so many is lost, and one second in so many ends a connection.
        let rarely = [4, 20, 100][dice.below(3) as usize];
        let drops = [150, 1_000][dice.below(2) as usize];
        let mut wire = Wire::ready();
        let mut down = 0;
        let mut events = Vec::new();
        for now in 11..3_000 {
            wire.advance(Duration::from_secs(1));
            if !wire.asked.is_empty() || down == 1 {
                wire.account = venue.shows(now);
            }
            let quiet = now > 1_500;
            if down > 0 {
                down -= 1;
                if down == 0 {
                    wire.again();
                }
            } else if !quiet && dice.one_in(drops) {
                wire.drop_connection();
                down = 1 + dice.below(200);
            }
            if down == 0 && !quiet && dice.one_in(200) {
                wire.account = venue.shows(now);
                wire.resync();
            }
            wire.answer_all();
            // What happens now, by stream.
            let mut said: Vec<(usize, Value)> = Vec::new();
            let resting_now = |venue: &Venue| {
                let open =
                    |rows: &Vec<(i64, Value)>| rows.last().unwrap().1["state"]["status"] == "OPEN";
                (0..venue.orders.len()).find(|n| open(&venue.orders[*n]))
            };
            if !quiet && down == 0 && venue.orders.len() < 30 && dice.one_in(40) {
                let n = venue.orders.len();
                let place = VenueCommand::Place(fbc_core::NewOrder {
                    cid: cid(n),
                    ..order()
                });
                let vid = format!("0x0d0e00000000000000000000000001{n:02x}");
                let mut row = with(
                    state(resting(), "OPEN", "UNSPECIFIED", "0.0", now),
                    json!({"order_id": vid}),
                );
                row["metadata"]["client_order_id"] = number(cid(n)).to_string().into();
                row["metadata"]["create_time"] = instant(now).into();
                let rpc = 1 + n as u64;
                wire.try_send(rpc, &place).unwrap();
                if dice.one_in(5) {
                    wire.expire(rpc);
                } else {
                    let answer = json!({"jsonrpc": "2.0", "result": row});
                    wire.try_text(&orders::to(rpc, &answer)).unwrap();
                }
                venue.orders.push(vec![(now, row.clone())]);
                said.push((0, row));
            }
            if !quiet && dice.one_in(15) {
                let id = format!("7-{}", venue.trades.len());
                let kind = dice.below(3);
                let mut row = trade(&id, &btc(1 + dice.below(9) as i64), now);
                if let Some(n) = resting_now(&venue).filter(|_| kind == 0) {
                    let order = venue.orders[n].last().unwrap().1.clone();
                    let had: f64 = order["state"]["traded_size"][0]
                        .as_str()
                        .unwrap()
                        .parse()
                        .unwrap();
                    let had = (had * 500.0).round() as i64;
                    let lots = 1 + dice.below(125 - had as u64) as i64;
                    let status = if had + lots == 125 { "FILLED" } else { "OPEN" };
                    row = with(
                        row,
                        json!({"size": btc(lots), "order_id": order["order_id"],
                        "client_order_id": order["metadata"]["client_order_id"]}),
                    );
                    let then = state(order, status, "UNSPECIFIED", &btc(had + lots), now);
                    venue.orders[n].push((now, then.clone()));
                    said.push((0, then));
                } else {
                    row = with(
                        row,
                        json!({"order_id": "0x0d0e07", "client_order_id": "5",
                        "is_liquidation": kind == 1}),
                    );
                }
                let size: f64 = row["size"].as_str().unwrap().parse().unwrap();
                venue.held += (size * 500.0).round() as i64;
                venue.trades.push((now, row.clone()));
                let held = with(
                    position("BTC_USDT_Perp", &btc(venue.held)),
                    json!({"event_time": instant(now)}),
                );
                said.extend([(1, row), (2, held)]);
            }
            if !quiet
                && dice.one_in(60)
                && let Some(n) = resting_now(&venue)
            {
                let order = venue.orders[n].last().unwrap().1.clone();
                let had = order["state"]["traded_size"][0]
                    .as_str()
                    .unwrap()
                    .to_owned();
                let then = cancelled(order, &had, now);
                venue.orders[n].push((now, then.clone()));
                said.push((0, then));
            }
            for (at, row) in said {
                if down > 0 {
                    break;
                }
                let frame = wire.next(["v1.order", "v1.fill", "v1.position"][at], &row);
                if dice.one_in(rarely) {
                    lost[at] += 1;
                } else {
                    wire.frame(&frame);
                }
                if !wire.reconnects.is_empty() {
                    wire.reconnects.clear();
                    wire.drop_connection();
                    down = 1 + dice.below(60);
                }
            }
            events.extend(wire.events());
        }
        // The position is the next resync's, which tells no trade again.
        wire.again();
        events.extend(wire.events());
        let held = events.iter().rev().find_map(|event| match event {
            ExecEvent::ResyncPosition { qty, .. } => Some(qty.0),
            _ => None,
        });
        assert_eq!(held, Some(venue.held), "{seed}");
        let mut told: Vec<_> = traded(&events).into_iter().map(|(id, ..)| id).collect();
        let mut all: Vec<_> = (0..venue.trades.len()).map(|n| format!("7-{n}")).collect();
        told.sort();
        all.sort();
        assert_eq!(told, all, "{seed}");
        for (n, rows) in venue.orders.iter().enumerate() {
            let row = &rows.last().unwrap().1;
            let ours = Some(CidMatch::Ours(cid(n)));
            let ended: Vec<_> = updates(&events)
                .into_iter()
                .filter(|update| update.cid == ours && update.state != VenueOrderState::Open)
                .collect();
            let rests = row["state"]["status"] == "OPEN";
            assert_eq!(ended.len(), usize::from(!rests), "{seed}: {row} {ended:?}");
            if let [end] = ended[..] {
                let traded = btc(end.cum_filled.get());
                let stated: f64 = row["state"]["traded_size"][0]
                    .as_str()
                    .unwrap()
                    .parse()
                    .unwrap();
                assert_eq!(traded.parse::<f64>().unwrap(), stated, "{seed}");
                ends += 1;
            }
        }
        trades += all.len();
    }
    // It had something to lose.
    assert!(lost.iter().all(|n| *n > 100), "{lost:?}");
    assert!(trades > 2_000 && ends > 400, "{trades} {ends}");
}

/// The resync comes first: nothing is looked for before it.
#[test]
fn nothing_is_looked_for_before_the_resync() {
    let mut wire = Wire::new();
    wire.up();
    wire.advance(Duration::from_secs(45));
    assert!(wire.asked.is_empty());
}

/// A history read from long before, for one order, holds the trades of others told long ago and no longer
/// remembered. Those are not told again, while one of the order itself that was never heard is.
#[test]
fn a_history_from_long_ago_tells_no_trade_again() {
    let mut wire = Wire::ready();
    // An order of the consumer's own that ended, its trade told.
    wire.ask(1, &VenueCommand::Place(orders::sale()), &reply("cancel"));
    wire.hears("v1.order", &sale());
    let old = sale_trade("3-1", "0.1", 5);
    wire.hears("v1.fill", &old);
    wire.hears("v1.order", &cancelled(sale(), "0.1", 6));
    // Another whose answer is lost, and which traded with nothing heard of it.
    wire.try_send(2, &VenueCommand::Place(order())).unwrap();
    wire.expire(2);
    wire.idle(Duration::from_secs(3_000));
    let later = with(
        state(sale(), "OPEN", "UNSPECIFIED", "0.0", 3_000),
        json!({"order_id": "0x0d0e07"}),
    );
    let later = with(later, json!({"metadata": {"client_order_id": "5"}}));
    wire.hears("v1.order", &later);
    wire.account = with_open(later);
    wire.idle(Duration::from_secs(310));
    // What is told long ago is forgotten once nothing can bring it up but a trade that old.
    assert!(!format!("{:?}", wire.exec).contains("3-1"));
    wire.events();
    wire.account.fills = vec![trade("1-1", "0.25", 7), old];
    wire.look_until(3_600 + 60);
    let events = wire.events();
    assert_eq!(traded(&events), [("1-1".to_owned(), 125, true)]);
}

/// An order placed long before the last time heard, and never named, is ended only on histories from
/// before it was sent.
#[test]
fn an_order_sent_long_ago_has_its_histories_read_from_then() {
    let mut wire = Wire::ready();
    wire.try_send(1, &VenueCommand::Place(order())).unwrap();
    let sent = wire.wall;
    wire.expire(1);
    wire.idle(Duration::from_secs(3_000));
    wire.hears(
        "v1.fill",
        &with(
            sale_trade("3-1", "0.1", 3_000),
            json!({"client_order_id": "5"}),
        ),
    );
    wire.idle(Duration::from_secs(605));
    wire.events();
    wire.look_for("v1/account_summary");
    assert!(history_from(&mut wire) <= sent - 10 * SEC);
    wire.answer_all();
    assert_eq!(wire.exec.orders().never_received(), 1);
}

// What each part of what is heard settles.

/// An order that rests under no id of GRVT's yet, a trade of a snapshot, and a trade that a history
/// holds under a rounded id each name the place, so it is never ended as one GRVT never received.
#[test]
fn whatever_names_a_place_keeps_it_from_being_called_never_received() {
    let named = |wire: &Wire| {
        let far = WallNs(START + 90_000 * SEC);
        let held = wire.exec.orders().expired(far);
        held.iter().map(|order| order.named).collect::<Vec<_>>()
    };
    let lost = |wire: &mut Wire| {
        wire.try_send(1, &VenueCommand::Place(order())).unwrap();
        wire.expire(1);
        assert_eq!(named(wire), [false]);
    };
    let mut wire = Wire::ready();
    lost(&mut wire);
    wire.hears("v1.order", &with(resting(), json!({"order_id": "0x00"})));
    assert_eq!(named(&wire), [true]);

    let mut wire = Wire::ready();
    lost(&mut wire);
    wire.drop_connection();
    wire.open();
    wire.answer_all();
    wire.frame(&feed("v1.fill", 0, &trade("1-1", "0.1", 1)));
    assert_eq!(named(&wire), [true]);
    // Told, it is held no more: its own events and reads settle it.
    wire.hears("v1.fill", &trade("1-1", "0.1", 1));
    assert!(named(&wire).is_empty());

    let id = number(cid(0));
    let rounded = json!({"client_order_id": id as f64 as u64});
    let mut wire = never_answered(Account {
        fills: vec![with(trade("1-1", "0.1", 1), rounded)],
        ..Account::default()
    });
    wire.answer_all();
    assert_eq!(wire.exec.orders().never_received(), 0);
    assert_eq!(named(&wire), [true]);

    // A refusal because another order has the id says nothing of how ours stands, and frees nothing.
    let taken = "OVERLAPPING_CLIENT_ORDER_ID";
    let row = state(resting(), "REJECTED", taken, "0.0", 1);
    let mut wire = never_answered(Account {
        orders: vec![with(row, json!({"order_id": "0x00"}))],
        ..Account::default()
    });
    wire.answer_until(|method| method == "v1/order");
    wire.answer(|_| {}).unwrap();
    assert!(updates(&wire.events()).is_empty());
    assert_eq!(named(&wire), [false]);
}

/// An answer that belongs to an earlier connection says nothing on this one.
#[test]
fn an_answer_to_an_earlier_connections_request_is_not_taken() {
    let mut wire = Wire::ready();
    wire.try_send(1, &VenueCommand::Place(order())).unwrap();
    wire.again();
    wire.events();
    wire.try_text(&orders::to(1, &reply("create_open")))
        .unwrap();
    assert!(wire.events().is_empty());
}

/// A place never answered that a read finds no trace of is not asked for again at each look: only its
/// expiry can settle it.
#[test]
fn a_place_no_read_finds_is_left_until_its_expiry() {
    let mut wire = Wire::ready();
    wire.try_send(1, &VenueCommand::Place(order())).unwrap();
    wire.expire(1);
    wire.again();
    wire.look();
    wire.idle(Duration::from_secs(1_000));
    assert!(wire.asked.is_empty(), "{:?}", wire.asked);
}

/// A snapshot of a stream may be as old as a list, so an order it shows open is still read for by the first
/// look, whether or not the resync's list, which may be as old, shows it too. Nor is its time one the
/// stream has told everything up to.
#[test]
fn an_order_a_streams_snapshot_shows_open_is_still_in_doubt() {
    for listed in [false, true] {
        let row = state(resting(), "OPEN", "UNSPECIFIED", "0.0", 900);
        let mut wire = Wire::ready();
        placed(&mut wire);
        wire.account = Account::default();
        wire.drop_connection();
        wire.open();
        let orders = wire.read();
        wire.frame(&subscribed(&orders, 1, 1));
        wire.answer_all();
        wire.frame(&feed("v1.order", 0, &row));
        assert!(wire.is_live());
        wire.account.open.extend(listed.then(|| row.clone()));
        wire.resync();
        wire.answer_all();
        wire.account = Account::default();
        wire.next_look();
        wire.answer_until(|method| method == "v1/order");
        assert_eq!(wire.methods(), ["v1/order"], "{listed}");
        wire.answer_all();
        wire.drop_connection();
        wire.up();
        wire.resync();
        assert!(history_from(&mut wire) <= START, "{listed}");
    }
}

/// A history lags, so its word that an order is open settles nothing.
#[test]
fn a_history_that_shows_an_order_open_settles_nothing() {
    let mut wire = Wire::ready();
    placed(&mut wire);
    wire.account = Account {
        orders: vec![resting()],
        ..Account::default()
    };
    wire.again();
    wire.events();
    wire.next_look();
    wire.answer_until(|method| method == "v1/order");
    assert_eq!(wire.methods(), ["v1/order"]);
    wire.account.orders = vec![cancelled(resting(), "0.0", 1)];
    wire.answer_all();
    assert_eq!(stood(&wire.events()), [(OID, canceled(), 0)]);
}

/// The first look tells what the streams did not, and nothing they did.
#[test]
fn a_look_tells_only_what_is_new() {
    for (traded, news) in [("0.0", 0), ("0.1", 1)] {
        let mut wire = Wire::ready();
        placed(&mut wire);
        wire.again();
        wire.hears("v1.order", &resting());
        wire.events();
        wire.account = with_open(state(resting(), "OPEN", "UNSPECIFIED", traded, 1));
        wire.look();
        assert_eq!(updates(&wire.events()).len(), news, "{traded}");
    }
}

/// An order that ended with a trade still to be told is told as ended once, whatever a list or a history
/// says of it after that, and is not read by itself.
#[test]
fn an_order_that_ended_owing_a_trade_is_told_as_ended_once() {
    let mut wire = Wire::ready();
    placed(&mut wire);
    wire.hears("v1.order", &cancelled(resting(), "0.1", 1));
    wire.events();
    wire.account = Account {
        open: vec![resting()],
        orders: vec![cancelled(resting(), "0.1", 1)],
        ..Account::default()
    };
    wire.look();
    wire.again();
    wire.look();
    // On a third connection neither shows it.
    wire.account = Account::default();
    wire.again();
    wire.next_look();
    while !wire.asked.is_empty() {
        assert_ne!(wire.methods(), ["v1/order"]);
        wire.answer(|_| {}).unwrap();
    }
    assert!(updates(&wire.events()).is_empty());
}

/// One lot is enough to owe. A list from before the trade does not make it any less.
#[test]
fn an_order_that_owes_one_lot_has_its_trade_read() {
    let mut wire = Wire::ready();
    placed(&mut wire);
    wire.hears(
        "v1.order",
        &state(resting(), "OPEN", "UNSPECIFIED", "0.002", 1),
    );
    wire.account.open = vec![resting()];
    wire.resync();
    wire.answer_all();
    wire.account.fills = vec![trade("1-1", "0.002", 1)];
    wire.look();
    assert_eq!(traded(&wire.events()), [("1-1".to_owned(), 1, true)]);

    // One not placed here owes nothing for what it had traded when it was first seen.
    let mut wire = Wire::ready();
    let mut row = state(resting(), "OPEN", "UNSPECIFIED", "0.1", 1);
    row["metadata"]["client_order_id"] = "5".into();
    wire.hears("v1.order", &row);
    wire.idle(Duration::from_secs(300));
    assert!(wire.asked.is_empty(), "{:?}", wire.asked);
}

/// Two places GRVT has given no id: what is told of the second is not taken for the first.
#[test]
fn an_order_with_no_id_of_grvts_is_told_apart_by_ours() {
    let mut wire = Wire::ready();
    wire.try_send(1, &VenueCommand::Place(order())).unwrap();
    wire.try_send(2, &VenueCommand::Place(orders::sale()))
        .unwrap();
    let refused = state(sale(), "REJECTED", "BELOW_MARGIN", "0.0", 1);
    wire.hears("v1.order", &with(refused, json!({"order_id": "0x00"})));
    assert_eq!(updates(&wire.events()).len(), 1);
    wire.account.orders = vec![cancelled(resting(), "0.0", 2)];
    wire.again();
    assert_eq!(stood(&wire.events()), [(OID, canceled(), 0)]);
}

/// A liquidation that filled another client's order is not our order's fill, though the codec follows
/// that order too.
#[test]
fn a_liquidation_that_filled_another_clients_order_is_the_venues() {
    let mut wire = Wire::ready();
    let mut row = with(resting(), json!({"order_id": OTHER}));
    row["metadata"]["client_order_id"] = "5".into();
    wire.hears("v1.order", &row);
    wire.events();
    let change = json!({"is_liquidation": true, "client_order_id": "0", "order_id": OTHER});
    wire.hears("v1.fill", &with(trade("1-3", "0.1", 1), change));
    let events = wire.events();
    assert!(matches!(fills(&events)[0].origin, FillOrigin::Venue { .. }));
}

/// A new connection starts the reads of an order over, however rarely it had come to be asked for.
#[test]
fn a_new_connection_reads_at_once_for_an_order_long_in_doubt() {
    let mut wire = Wire::ready();
    placed(&mut wire);
    wire.account = Account::default();
    wire.again();
    for _ in 0..40 {
        wire.look();
    }
    wire.again();
    wire.next_look();
    wire.answer_until(|method| method == "v1/order");
    assert_eq!(wire.methods(), ["v1/order"]);
}

/// An order that ended is remembered for longer than a list lags.
#[test]
fn a_list_that_lags_by_two_looks_shows_no_ended_order() {
    let mut wire = Wire::ready();
    placed(&mut wire);
    wire.hears("v1.order", &cancelled(resting(), "0.0", 1));
    wire.look();
    wire.look();
    wire.events();
    wire.account = with_open(resting());
    wire.resync();
    wire.answer_all();
    let events = wire.events();
    assert_eq!(events.resyncs(), Some(1));
    assert_eq!(events.len(), 2, "{events:?}");
}

/// A query's answer may lag too: one that shows an ended order open brings nothing back.
#[test]
fn a_query_that_lags_an_orders_end_starts_no_read_of_it() {
    let mut wire = Wire::ready();
    placed(&mut wire);
    wire.hears("v1.order", &cancelled(resting(), "0.0", 1));
    wire.look();
    wire.events();
    let open = json!({"jsonrpc": "2.0", "result": resting(), "id": 0, "method": "v1/order"});
    wire.ask(2, &query(both()), &open);
    assert_eq!(wire.events().len(), 1);
    wire.idle(Duration::from_secs(300));
    assert!(wire.asked.is_empty(), "{:?}", wire.asked);
}

// Long histories.

/// Of the reads still to be asked for, each answered `after` it was asked, until `done`. Gives how long
/// that took, and when each was asked for.
fn answered_after(
    wire: &mut Wire,
    after: Duration,
    done: impl Fn(&Wire) -> bool,
) -> (Duration, Vec<u64>) {
    let start = wire.mono;
    let mut asked = Vec::new();
    while !done(wire) {
        assert!(wire.mono < start + 3_600 * SEC as u64, "it never ends");
        if wire.asked.is_empty() {
            wire.advance(Duration::from_millis(50));
            continue;
        }
        asked.push(wire.mono);
        wire.advance(after);
        wire.answer(|_| {}).unwrap();
    }
    (Duration::from_nanos(wire.mono - start), asked)
}

/// An order never answered whose expiry comes with `pages` pages of each history to read, all of them of
/// other clients' orders told long ago.
fn never_answered_with_pages(pages: usize) -> Wire {
    let mut wire = Wire::ready();
    wire.try_send(1, &VenueCommand::Place(order())).unwrap();
    wire.expire(1);
    wire.idle(Duration::from_secs(3_500));
    wire.hears(
        "v1.order",
        &state(sale(), "OPEN", "UNSPECIFIED", "0.0", 3_500),
    );
    wire.events();
    wire.look_for("v1/account_summary");
    let foreign = json!({"client_order_id": "5", "order_id": "0x0d0e0f"});
    let trades = (0..pages).map(|n| trade(&format!("77-{n}"), "0.1", 20 + n as i64));
    let orders = (0..pages).map(|n| {
        let row = with(resting(), json!({"order_id": format!("0x0d0e{n:04}")}));
        cancelled(
            with(row, json!({"metadata": foreign})),
            "0.0",
            20 + n as i64,
        )
    });
    wire.account.fills = trades.map(|row| with(row, foreign.clone())).collect();
    wire.account.orders = orders.collect();
    wire.account.page = 1;
    wire
}

/// Sixty pages are read in eight ticks, under GRVT's own budget, with room left in it for a login and an
/// on-demand resync at every instant; and then the order is ended.
#[test]
fn long_histories_are_read_a_share_each_tick_and_end_an_order_never_received() {
    for (reserve, millis, most) in [(10, 0, 80), (10, 300, 85), (60, 0, 120), (80, 0, 400)] {
        let mut wire = never_answered_with_pages(30);
        let reserve = SafetyReserve::percent(reserve).unwrap();
        wire.limiter = Some(RateLimiter::new(&exec::limits(), reserve).unwrap());
        let ended = |wire: &Wire| wire.exec.orders().never_received() == 1;
        let (took, asked) = answered_after(&mut wire, Duration::from_millis(millis), ended);
        assert!(took <= Duration::from_secs(most), "{took:?}");
        assert!(traded(&wire.events()).is_empty());
        // Nothing of a page is kept.
        assert!(!format!("{:?}", wire.exec).contains("77-"));
        for (n, at) in asked.iter().enumerate() {
            let within = asked[n..].iter().take_while(|t| **t < at + 10 * SEC as u64);
            assert!(within.count() <= 17, "sixteen, and one of a single order");
        }
        if most <= 85 {
            assert!(took >= Duration::from_secs(70), "{took:?}");
            assert_eq!(wire.charged[1], 0, "none refused");
        }
    }
}

/// A page that fails is asked for again, that page alone, however it failed.
#[test]
fn a_page_that_fails_is_asked_for_again_from_where_it_starts() {
    for code in [Some(1015), Some(1006), None] {
        let mut wire = never_answered_with_pages(3);
        wire.answer_until(|method| method == "v1/fill_history");
        wire.answer(|_| {}).unwrap();
        for _ in 0..11 {
            let page = wire.read();
            assert_eq!(page.method, "v1/fill_history", "{code:?}");
            assert_eq!(page.params["cursor"], "1", "{code:?}");
            if let Some(code) = code {
                wire.frame(&with(error(code), json!({"id": page.id})));
            }
            assert!(wire.asked.is_empty());
            wire.advance(TIMEOUT);
        }
        wire.answer_all();
        assert_eq!(wire.exec.orders().never_received(), 1, "{code:?}");
    }
}

/// One refused for good is given up in the end, and with it all the look read: the next starts over. A
/// refusal for its rate is never one of those.
#[test]
fn a_look_whose_page_is_refused_for_good_starts_over() {
    for (code, over) in [(1015, true), (1006, false)] {
        let mut wire = never_answered_with_pages(3);
        wire.answer_until(|method| method == "v1/fill_history");
        wire.answer(|_| {}).unwrap();
        for _ in 0..40 {
            if wire.asked[0].params["cursor"] != "1" {
                break;
            }
            let page = wire.read();
            wire.frame(&with(error(code), json!({"id": page.id})));
            while wire.asked.is_empty() {
                wire.advance(Duration::from_secs(1));
            }
        }
        let again = wire.asked[0].method == "v1/account_summary";
        assert_eq!(again, over, "{code}");
        assert_eq!(wire.exec.orders().never_received(), 0);
        wire.answer_all();
        wire.look();
        assert_eq!(wire.exec.orders().never_received(), 1, "{code}");
    }
}

/// An order whose expiry comes while a look is under way is ended by the next one, though this one found
/// nothing under its id: every read has to start after it was due (decision 0198).
#[test]
fn an_order_due_in_the_middle_of_a_look_waits_for_the_next() {
    let mut wire = Wire::ready();
    wire.try_send(1, &VenueCommand::Place(order())).unwrap();
    wire.advance(Duration::from_secs(15));
    wire.try_send(2, &VenueCommand::Place(orders::sale()))
        .unwrap();
    let due = wire.wall + (3_600 + 10) * SEC;
    // The first falls due 15 s before the second, which is in doubt when the look for the first starts.
    wire.advance(Duration::from_nanos((due - wire.wall - 17 * SEC) as u64));
    wire.again();
    wire.next_look();
    assert_eq!(wire.exec.orders().expired(WallNs(wire.wall)).len(), 1);
    assert_eq!(wire.wall, due - 7 * SEC);
    let mut ids = Vec::new();
    while wire.exec.orders().never_received() == 0 {
        let id = wire.asked[0].params["client_order_id"].clone();
        ids.extend((!id.is_null()).then_some(id));
        wire.advance(Duration::from_secs(4));
        wire.answer(|_| {}).unwrap();
    }
    assert!(wire.wall > due, "it fell due meanwhile");
    assert_eq!(ids.len(), 2, "and was read, with nothing found");
    assert_eq!(wire.exec.orders().never_received(), 1);
    for _ in 0..4 {
        wire.look();
    }
    assert_eq!(wire.exec.orders().never_received(), 2);
}

/// A resync's pages wait for the next tick past the tick's share, and no look takes its place.
#[test]
fn a_long_resync_is_read_across_ticks_and_told_whole() {
    let mut wire = Wire::new();
    wire.account.page = 1;
    wire.account.fills = (1..=20)
        .rev()
        .map(|n| trade(&format!("{n}-1"), "0.002", n))
        .collect();
    wire.up();
    wire.events();
    wire.resync();
    wire.answer_all();
    assert!(wire.events().is_empty());
    wire.look();
    assert!(wire.events().is_empty());
    wire.look();
    let events = wire.events();
    assert_eq!(events.resyncs(), Some(1));
    assert_eq!(traded(&events).len(), 20);

    // Four reads of 4 s each take longer than a tick.
    let mut wire = Wire::new();
    wire.up();
    wire.events();
    wire.resync();
    let whole = |wire: &Wire| wire.events.iter().any(|(_, e)| *e == ExecEvent::ResyncEnd);
    let (_, asked) = answered_after(&mut wire, Duration::from_secs(4), whole);
    assert_eq!(asked.len(), 4);
}

/// Each history starts at its own first page.
#[test]
fn the_second_history_does_not_go_on_from_the_firsts_page() {
    let mut wire = Wire::ready();
    placed(&mut wire);
    wire.account.orders = vec![cancelled(resting(), "0.0", 2), resting()];
    wire.account.fills = vec![trade("1-2", "0.1", 2), trade("1-1", "0.1", 1)];
    wire.account.page = 1;
    wire.drop_connection();
    wire.up();
    wire.resync();
    let mut cursors = Vec::new();
    while let Some(asked) = wire.asked.front().cloned() {
        cursors.extend(asked.params.get("cursor").cloned());
        wire.answer(|_| {}).unwrap();
    }
    assert_eq!(cursors, ["", "1", "", "1"]);
}

/// The histories go back to before the earliest of the orders due.
#[test]
fn a_look_reads_from_before_the_earliest_order_it_is_for() {
    for swapped in [false, true] {
        let mut wire = Wire::ready();
        let sent = wire.wall;
        let mut orders = [order(), orders::sale()];
        if swapped {
            orders.reverse();
        }
        for (rpc, order) in orders.into_iter().enumerate() {
            wire.try_send(1 + rpc as u64, &VenueCommand::Place(order))
                .unwrap();
            wire.idle(Duration::from_secs(300));
        }
        wire.advance(EXPIRY);
        wire.hears(
            "v1.order",
            &with(
                state(resting(), "OPEN", "UNSPECIFIED", "0.0", 3_000),
                json!({"order_id": "0x0d0e07", "metadata": {"client_order_id": "5"}}),
            ),
        );
        // A look for both, each due since long ago.
        wire.again();
        wire.next_look();
        assert_eq!(history_from(&mut wire), sent - MINUTE, "{swapped}");
    }
}

/// The first resync reads a minute back.
#[test]
fn the_first_resync_reads_from_a_minute_before_it_opened() {
    let mut wire = Wire::new();
    wire.up();
    wire.resync();
    assert_eq!(history_from(&mut wire), START - MINUTE);
}

// What each trade counts for.

/// An order placed before a restart, `filled` by then, as GRVT holds it.
fn from_before(filled: &str) -> Value {
    let mut row = state(resting(), "OPEN", "UNSPECIFIED", filled, -5);
    row["metadata"]["create_time"] = instant(-7_200).into();
    row
}

/// A codec that did not place an order may first see it with some of it traded, and the history then
/// brings one of those trades up. That trade makes up for none that is missed later.
#[test]
fn a_trade_from_before_an_order_was_first_seen_never_hides_one_missed_later() {
    let recent = trade("0-9", "0.1", -30);
    let old = trade("0-1", "0.05", -7_000);
    // Traded by the first list: by the recent trade alone; by an old one too; and, from before the
    // recent one, by none.
    for (listed, before) in [
        ("0.1", vec![recent.clone()]),
        ("0.15", vec![recent.clone(), old]),
        ("0.0", vec![recent]),
    ] {
        // On the first connection after a restart, and on the next.
        for reconnects in 0..2 {
            let mut wire = Wire::new();
            wire.account = with_open(from_before(listed));
            wire.account.fills = before.clone();
            wire.again();
            wire.look();
            for _ in 0..reconnects {
                wire.again();
                wire.look();
            }
            let told = traded(&wire.events());
            assert_eq!(told, [("0-9".to_owned(), 50, true)], "{listed}");
            // Two trades more, one of them never heard.
            let total = if listed == "0.15" { "0.24" } else { "0.19" };
            wire.hears("v1.fill", &trade("1-2", "0.05", 12));
            wire.hears(
                "v1.order",
                &state(from_before(listed), "OPEN", "UNSPECIFIED", total, 13),
            );
            wire.account.open = vec![state(from_before(listed), "OPEN", "UNSPECIFIED", total, 13)];
            wire.account
                .fills
                .splice(0..0, [trade("1-2", "0.05", 12), trade("1-1", "0.04", 11)]);
            for _ in 0..3 {
                wire.look();
            }
            assert_eq!(
                traded(&wire.events()),
                [("1-2".to_owned(), 25, false), ("1-1".to_owned(), 20, true)],
                "{listed} {reconnects}"
            );
            wire.idle(Duration::from_secs(600));
            assert!(wire.asked.is_empty(), "{listed}: {:?}", wire.asked);
        }
    }
}

/// When it cannot be told whether a trade was missed the history is read, back to when GRVT received the
/// order. That settles it, and tells no trade from before every one was told.
#[test]
fn an_order_that_seems_to_owe_a_trade_is_read_for_once() {
    let mut wire = Wire::new();
    wire.account = with_open(from_before("0.1"));
    wire.account.fills = vec![trade("0-1", "0.1", -7_000)];
    wire.again();
    wire.look();
    wire.hears("v1.fill", &trade("1-1", "0.05", 12));
    let row = state(from_before("0.1"), "OPEN", "UNSPECIFIED", "0.15", 12);
    wire.hears("v1.order", &row);
    wire.account.open = vec![row.clone()];
    wire.events();
    wire.next_look();
    assert_eq!(history_from(&mut wire), START - 7_200 * SEC - MINUTE);
    wire.answer_all();
    assert!(wire.events().is_empty());
    wire.idle(Duration::from_secs(600));
    assert!(wire.asked.is_empty(), "{:?}", wire.asked);
}

/// A sum past what a number holds is no crash.
#[test]
fn trades_whose_sum_is_past_every_number_are_each_told() {
    let mut wire = Wire::ready();
    placed(&mut wire);
    for id in ["1-1", "1-2"] {
        wire.hears("v1.fill", &trade(id, "18446744073709551.0", 1));
    }
    wire.look();
    assert_eq!(traded(&wire.events()).len(), 2);
}

// Ends and lists that cross.

/// A list read before an order ended never brings it back, however long the rest of its reading takes.
#[test]
fn an_order_that_ends_while_a_reading_goes_on_is_never_told_open_after_it() {
    let other = |id: &str| {
        let row = with(resting(), json!({"order_id": id}));
        with(row, json!({"metadata": {"client_order_id": "5"}}))
    };
    // A look, with ten orders to read one by one after its list.
    let mut wire = Wire::ready();
    for n in 0..10 {
        wire.hears("v1.order", &other(&format!("0x0d0e{n:02}")));
    }
    wire.again();
    wire.events();
    wire.account = with_open(other(OTHER));
    wire.next_look();
    wire.answer(|_| {}).unwrap();
    assert_eq!(stood(&wire.events()), [(OTHER, VenueOrderState::Open, 0)]);
    wire.hears("v1.order", &cancelled(other(OTHER), "0.0", 25));
    wire.account = Account::default();
    assert_eq!(stood(&wire.events()), [(OTHER, canceled(), 0)]);
    let over = |wire: &Wire| wire.asked.is_empty();
    let (took, _) = answered_after(&mut wire, Duration::from_millis(2_500), over);
    assert!(took >= Duration::from_secs(30), "{took:?}");
    assert!(updates(&wire.events()).is_empty());

    // The epoch's resync, with pages enough to outlast three ticks.
    let mut wire = Wire::ready();
    placed(&mut wire);
    wire.account.page = 1;
    wire.account.fills = (1..=9)
        .map(|n| sale_trade(&format!("{n}-1"), "0.1", n))
        .collect();
    wire.drop_connection();
    wire.up();
    wire.resync();
    wire.answer(|_| {}).unwrap();
    wire.hears("v1.order", &cancelled(resting(), "0.0", 25));
    wire.events();
    let (took, _) = answered_after(&mut wire, Duration::from_millis(4_900), over);
    assert!(took >= Duration::from_secs(45), "{took:?}");
    let events = wire.events();
    assert_eq!(events.resyncs(), Some(1));
    let shown = |e: &ExecEvent| matches!(e, ExecEvent::ResyncOrder(_));
    assert!(!events.iter().any(shown), "{events:?}");

    // One on demand, whose other list takes as long.
    let mut wire = Wire::ready();
    placed(&mut wire);
    wire.resync();
    wire.answer(|_| {}).unwrap();
    wire.hears("v1.order", &cancelled(resting(), "0.0", 25));
    wire.events();
    wire.advance(Duration::from_secs(45));
    wire.answer(|_| {}).unwrap();
    assert_eq!(wire.events().len(), 2);
    // Then it is forgotten.
    for _ in 0..4 {
        wire.look();
    }
    assert!(!format!("{:?}", wire.exec).contains(OID));
}

/// An order that ended just before the connection was lost is not told open by the next one's lists,
/// which lag; nor is one that ended owing a trade, however long ago.
#[test]
fn a_new_connections_lists_never_show_an_ended_order_open() {
    for (traded, wait) in [("0.0", 0), ("0.1", 60)] {
        let mut wire = Wire::ready();
        placed(&mut wire);
        wire.hears("v1.order", &cancelled(resting(), traded, 1));
        for _ in 0..wait / 10 {
            wire.look();
        }
        wire.events();
        wire.account = with_open(resting());
        wire.again();
        wire.look();
        let events = wire.events();
        assert_eq!(events.resyncs(), Some(1));
        let open = |e: &ExecEvent| matches!(e, ExecEvent::ResyncOrder(_) | ExecEvent::Order(_));
        assert!(!events.iter().any(open), "{traded}: {events:?}");
        // Nor is it in doubt again.
        wire.account = Account::default();
        wire.next_look();
        while !wire.asked.is_empty() {
            assert_ne!(wire.methods(), ["v1/order"], "{traded}");
            wire.answer(|_| {}).unwrap();
        }
    }
}

/// An order heard to rest that a list then leaves out may have ended unheard: it is read by itself. One
/// heard after the list was asked for is not.
#[test]
fn an_order_a_list_leaves_out_is_read_by_itself() {
    let ended_row = cancelled(resting(), "0.0", 1);
    for shown in [None, Some(ended_row)] {
        // By an on-demand resync's list.
        let mut wire = Wire::ready();
        placed(&mut wire);
        wire.account = Account::default();
        wire.account.open.extend(shown);
        wire.resync();
        wire.answer_all();
        assert_eq!(wire.events().len(), 2);
        wire.next_look();
        assert_eq!(wire.methods(), ["v1/order"]);
        wire.account = with_open(resting());
        wire.answer_all();
        // Shown to rest after all, it is in doubt no more.
        wire.idle(Duration::from_secs(300));
        assert!(wire.asked.is_empty(), "{:?}", wire.asked);
    }

    // By a look's.
    let mut wire = Wire::ready();
    placed(&mut wire);
    wire.account = Account::default();
    wire.again();
    wire.hears("v1.order", &resting());
    wire.next_look();
    wire.answer(|_| {}).unwrap();
    wire.answer_all();
    wire.next_look();
    assert_eq!(wire.methods(), ["v1/order"]);

    // Heard after it was asked for.
    let mut wire = Wire::ready();
    wire.resync();
    wire.ask(1, &VenueCommand::Place(order()), &reply("create_open"));
    wire.hears("v1.order", &resting());
    wire.answer_all();
    wire.advance(Duration::from_secs(60));
    assert!(wire.asked.is_empty(), "{:?}", wire.asked);
}

/// What was told of a place before its answer came decides what that answer comes to: a provisional one
/// that nothing would follow is accepted for good, or refused with GRVT's reason.
#[test]
fn a_provisional_answer_that_comes_after_the_orders_end_is_final() {
    let refused = with(
        state(resting(), "REJECTED", "FAIL_POST_ONLY", "0.0", 1),
        json!({"order_id": "0x00"}),
    );
    let reject = SubmitOutcome::Rejected(Reject {
        kind: RejectKind::PostOnlyWouldCross,
        venue_code: Some("FAIL_POST_ONLY".into()),
        raw: Default::default(),
    });
    let last = SubmitOutcome::Accepted {
        ack: AckLevel::Final,
    };
    let filled = state(resting(), "FILLED", "UNSPECIFIED", "0.25", 1);
    for (stream, row, known, expected) in [
        (
            "v1.order",
            cancelled(resting(), "0.0", 1),
            Some(vid(OID)),
            &last,
        ),
        ("v1.order", filled, Some(vid(OID)), &last),
        ("v1.fill", trade("1-1", "0.1", 1), Some(vid(OID)), &last),
        ("v1.order", refused, None, &reject),
    ] {
        let mut wire = Wire::ready();
        wire.try_send(1, &VenueCommand::Place(order())).unwrap();
        wire.hears(stream, &row);
        assert_eq!(wire.events().len(), 1);
        let pending = orders::to(1, &reply("create_pending"));
        wire.try_text(&pending).unwrap();
        let item = ItemRef {
            idx: 0,
            cid: Some(cid(0)),
            vid: known,
        };
        let outcome = ExecEvent::Outcome {
            rpc: RpcId(1),
            item: Some(item),
            outcome: expected.clone(),
        };
        assert_eq!(wire.events(), [outcome], "{row}");
    }
}

// What names an order.

/// Whatever else of a frame cannot be read or told, GRVT has the order it names.
#[test]
fn a_frame_that_cannot_be_told_still_names_its_place() {
    let elsewhere = |row: &mut Value| row["legs"][0]["instrument"] = "XRP_USDT_Perp".into();
    let no_legs = |row: &mut Value| row["legs"] = json!([]);
    let no_size = |row: &mut Value| {
        row["order_id"] = "0x00".into();
        row["legs"][0]["size"] = "much".into();
    };
    type Change = fn(&mut Value);
    let cases: [(Change, bool); 3] = [(elsewhere, true), (no_legs, false), (no_size, false)];
    for (n, (change, read)) in cases.into_iter().enumerate() {
        let mut wire = Wire::ready();
        wire.try_send(1, &VenueCommand::Place(order())).unwrap();
        wire.expire(1);
        // Under no id of GRVT's, so that it stays held.
        let mut row = with(resting(), json!({"order_id": "0x00"}));
        change(&mut row);
        let frame = wire.next("v1.order", &row);
        assert_eq!(wire.try_frame(&frame).is_ok(), read, "{n}");
        let far = WallNs(START + 90_000 * SEC);
        let held = wire.exec.orders().expired(far);
        assert_eq!(held.len(), 1, "{n}");
        assert!(held[0].named, "{n}");
    }
}

/// GRVT's page requires no flag, no price and, for a market order, neither. So an order of another
/// client's that leaves one out is told without it, as is one that leaves out its client id. Ours states
/// what we sent.
#[test]
fn an_order_of_another_client_may_leave_out_what_the_page_does_not_require() {
    let foreign = |without: &[&str]| {
        let mut row = with(resting(), json!({"order_id": OTHER}));
        row["metadata"]["client_order_id"] = "5".into();
        for name in without {
            for part in ["", "/legs/0", "/metadata"] {
                let part = row.pointer_mut(part).unwrap().as_object_mut().unwrap();
                part.remove(*name);
            }
        }
        row
    };
    let mut wire = Wire::ready();
    let all = [
        "post_only",
        "reduce_only",
        "client_order_id",
        "limit_price",
        "is_market",
    ];
    wire.hears("v1.order", &foreign(&all));
    let events = wire.events();
    let told = updates(&events)[0];
    assert_eq!(
        (told.vid.clone(), &told.state),
        (Some(vid(OTHER)), &VenueOrderState::Open)
    );
    assert_eq!((told.cid, told.px), (None, None));
    assert_eq!((told.post_only, told.reduce_only), (None, None));
    // It is listed so too.
    wire.account = with_open(foreign(&all));
    wire.resync();
    wire.answer_all();
    assert_eq!(wire.events().len(), 3);
    // Each by itself leaves the others as they are.
    wire.hears("v1.order", &foreign(&["post_only"]));
    let events = wire.events();
    let told = updates(&events)[0];
    assert_eq!((told.post_only, told.reduce_only), (None, Some(false)));
    assert_eq!(told.cid, Some(CidMatch::Unparseable));
    assert_eq!(told.px, Some(Ticks(310_002)));

    // A price of zero is one not stated, whether or not the order says that it is a market order.
    for is_market in [json!(null), json!(false), json!(true)] {
        let mut row = foreign(&[]);
        row["is_market"] = is_market;
        row["legs"][0]["limit_price"] = "0.0".into();
        wire.hears("v1.order", &row);
        assert_eq!(updates(&wire.events())[0].px, None);
    }

    let ours = |change: Value| with(resting(), change);
    let mut no_price = resting();
    no_price["legs"][0]["limit_price"].take();
    let mut no_id = with(resting(), json!({"order_id": "0x00"}));
    no_id["metadata"]["client_order_id"].take();
    let mut a_word = foreign(&[]);
    a_word["post_only"] = "yes".into();
    let named = |id: Value| {
        let mut row = foreign(&[]);
        row["metadata"]["client_order_id"] = id;
        row
    };
    let mut no_size = foreign(&[]);
    no_size["legs"][0]["size"] = "0.0".into();
    // It waits for its price, perhaps, and the list that shows it cannot be read; one not open yet can.
    let mut waits = no_size.clone();
    waits["state"]["status"] = "PENDING".into();
    for (row, told) in [(no_size.clone(), None), (waits, Some(1))] {
        let mut wire = Wire::new();
        wire.account = with_open(row);
        wire.up();
        wire.resync();
        for _ in 0..2 {
            while !wire.asked.is_empty() {
                let answered = wire.answer(|_| {});
                assert!(told.is_none() || answered.is_ok());
            }
            wire.advance(TIMEOUT);
        }
        assert_eq!(wire.events().resyncs(), told);
    }
    let mut off_grid = foreign(&[]);
    off_grid["legs"][0]["size"] = "0.0015".into();
    for row in [&no_size, &off_grid] {
        let mut wire = Wire::ready();
        let frame = wire.next("v1.order", row);
        let error = wire.try_frame(&frame).unwrap_err();
        assert!(error.to_string().contains("size"), "{error}");
    }
    for row in [
        ours(json!({"post_only": null})),
        ours(json!({"reduce_only": null})),
        ours(json!({"is_market": null})),
        no_price,
        // Under neither id nothing says whose it is.
        no_id,
        a_word,
        // A client id is there, and nothing says whose: it may be ours.
        named(json!({"id": "5"})),
        named(json!(-5)),
        named(json!(5.5)),
        // One that would trade no one knows how much.
        no_size,
    ] {
        let mut wire = Wire::ready();
        let frame = wire.next("v1.order", &row);
        assert!(wire.try_frame(&frame).is_err(), "{row}");
        assert_eq!(wire.reconnects.len(), 1, "{row}");
    }
}

// What a list or a read holds beside what it is asked for.

#[test]
fn rows_that_say_nothing_here_cost_a_resync_nothing() {
    // Another client's ended order on a market the spec table lacks, one refused under no id, one not
    // resting yet in the open list, and one that ended.
    let mut elsewhere = cancelled(with(resting(), json!({"order_id": OTHER})), "0.0", 1);
    elsewhere["metadata"]["client_order_id"] = "5".into();
    elsewhere["legs"][0]["instrument"] = "XRP_USDT_Perp".into();
    let pending = state(resting(), "PENDING", "UNSPECIFIED", "0.0", 1);
    let mut wire = Wire::new();
    wire.account.open = vec![pending, cancelled(sale(), "0.0", 1)];
    wire.account.orders = vec![elsewhere];
    wire.up();
    wire.events();
    wire.resync();
    wire.answer_all();
    let events = wire.events();
    assert_eq!(events.resyncs(), Some(1));
    assert_eq!(events.len(), 2, "{events:?}");
}

/// An order first seen in a resync, or in the answer to the consumer's query, is followed: its end is read
/// for when it was missed.
#[test]
fn an_order_first_shown_by_a_read_is_followed() {
    let other = |row: Value| {
        let mut row = with(row, json!({"order_id": OTHER}));
        row["metadata"]["client_order_id"] = "5".into();
        row
    };
    let gone = Account {
        orders: vec![other(cancelled(resting(), "0.0", 1))],
        ..Account::default()
    };
    // By the resync alone: the first look finds it in no list.
    let mut wire = Wire::new();
    wire.account = with_open(other(resting()));
    wire.again();
    wire.events();
    wire.account = Account::default();
    wire.next_look();
    wire.answer_until(|method| method == "v1/order");
    assert_eq!(wire.asked[0].params["order_id"], OTHER);
    wire.account = gone.clone();
    wire.answer_all();
    assert_eq!(stood(&wire.events()), [(OTHER, canceled(), 0)]);

    let mut wire = Wire::ready();
    let open = json!({"jsonrpc": "2.0", "result": other(resting()), "id": 0, "method": "v1/order"});
    wire.ask(2, &query(OrderRef::Venue(vid(OTHER))), &open);
    assert_eq!(wire.events().len(), 1);
    wire.account = gone;
    wire.look();
    assert_eq!(stood(&wire.events()), [(OTHER, canceled(), 0)]);
}

/// A read of one order that shows it resting is told, and settles the doubt.
#[test]
fn a_read_that_shows_an_order_resting_is_told_and_settles_it() {
    let mut wire = Wire::ready();
    placed(&mut wire);
    wire.account = Account::default();
    wire.again();
    wire.events();
    wire.next_look();
    wire.answer_until(|method| method == "v1/order");
    wire.account = with_open(state(resting(), "OPEN", "UNSPECIFIED", "0.0", 1));
    wire.answer_all();
    assert_eq!(stood(&wire.events()), [(OID, VenueOrderState::Open, 0)]);
    wire.idle(Duration::from_secs(300));
    assert!(wire.asked.is_empty(), "{:?}", wire.asked);
}

/// GRVT's id of an order is learnt from whatever gives it, and reads then go by it.
#[test]
fn grvts_id_is_learnt_from_an_answer_and_from_a_trade() {
    type Gives = fn(&mut Wire);
    let answer: Gives = |wire| wire.ask(1, &VenueCommand::Place(order()), &reply("create_open"));
    let trades: Gives = |wire| {
        wire.try_send(1, &VenueCommand::Place(order())).unwrap();
        wire.hears("v1.fill", &trade("1-1", "0.1", 1));
    };
    for gives in [answer, trades] {
        let mut wire = Wire::ready();
        gives(&mut wire);
        wire.again();
        wire.next_look();
        wire.answer_until(|method| method == "v1/order");
        assert_eq!(wire.asked[0].params["order_id"], OID);
        // And a history row whose client id may have been rounded is matched by it.
        let mut row = cancelled(resting(), "0.0", 2);
        row["metadata"]["client_order_id"] = json!(number(cid(0)) as f64 as u64);
        wire.account.orders = vec![row];
        wire.answer(|a| *a = with(error(1002), json!({"id": a["id"]})))
            .unwrap();
        wire.answer_all();
        assert_eq!(stood(&wire.events()), [(OID, canceled(), 0)]);
    }
}

/// A place GRVT named and a read then finds nothing under is still in doubt: the "nothing" may be from
/// before it.
#[test]
fn a_place_grvt_named_is_read_again_though_a_read_finds_nothing() {
    let mut wire = Wire::ready();
    wire.try_send(1, &VenueCommand::Place(order())).unwrap();
    wire.hears("v1.order", &with(resting(), json!({"order_id": "0x00"})));
    wire.again();
    wire.look();
    let mut reads = 0;
    for _ in 0..8 {
        wire.next_look();
        reads += usize::from(wire.methods().contains(&"v1/order"));
        wire.answer_all();
    }
    assert!(reads >= 2, "{reads}");
}

/// A history that shows how an order ended settles its place: it is held no more.
#[test]
fn a_place_a_history_shows_ended_is_held_no_more() {
    let mut wire = Wire::ready();
    wire.try_send(1, &VenueCommand::Place(order())).unwrap();
    wire.expire(1);
    wire.account.orders = vec![cancelled(resting(), "0.0", 1)];
    wire.again();
    assert_eq!(stood(&wire.events()), [(OID, canceled(), 0)]);
    let far = WallNs(START + 90_000 * SEC);
    assert!(wire.exec.orders().expired(far).is_empty());
}

// Small things each stated once.

#[test]
fn an_on_demand_resync_spends_the_budget_of_lists() {
    let mut wire = Wire::ready();
    wire.resync();
    assert!(wire.asked.iter().all(|asked| asked.charge == list_charge()));
    // One refused for another reason holds none.
    wire.answer(|a| *a = with(error(1002), json!({"id": a["id"]})))
        .unwrap();
    assert!(wire.limited.is_empty());
}

#[test]
fn a_subscription_refused_for_another_reason_holds_no_budget() {
    let mut wire = Wire::new();
    wire.open();
    wire.answer(|a| *a = with(error(1002), json!({"id": a["id"]})))
        .unwrap();
    assert_eq!(wire.reconnects.len(), 1);
    assert!(wire.limited.is_empty());
}

/// More snapshots than were announced, and one after a change, lose nothing.
#[test]
fn a_snapshot_more_ends_no_connection() {
    let mut wire = Wire::new();
    wire.open();
    let first = wire.read();
    wire.frame(&feed("v1.order", 0, &resting()));
    wire.frame(&feed("v1.order", 0, &sale()));
    wire.frame(&subscribed(&first, 1, 1));
    wire.answer_all();
    assert!(wire.is_live());
    wire.hears("v1.order", &resting());
    wire.frame(&feed("v1.order", 0, &sale()));
    wire.hears("v1.order", &resting());
    assert!(wire.reconnects.is_empty());
}

#[test]
fn a_query_by_grvts_id_is_answered_whatever_became_of_ours() {
    let mut wire = Wire::ready();
    placed(&mut wire);
    let mut row = resting();
    row["metadata"]["client_order_id"] = json!(number(cid(0)) as f64 as u64);
    let answer = json!({"jsonrpc": "2.0", "result": row, "id": 0, "method": "v1/order"});
    wire.ask(2, &query(both()), &answer);
    let events = wire.events();
    let [ExecEvent::QueryResult(answer)] = &events[..] else {
        panic!("{events:?}");
    };
    assert_eq!(answer.found().unwrap().vid, vid(OID));
}

#[test]
fn a_trade_states_its_profit_in_the_settlement_asset_and_whose_it_is() {
    let mut wire = Wire::ready();
    // An RFQ trade that carries our client id filled our order.
    let row = json!({"fee_currency": "ETH", "realized_pnl": "1.5", "venue": "RFQ"});
    wire.hears("v1.fill", &with(trade("1-1", "0.1", 1), row));
    let events = wire.events();
    let fill = fills(&events)[0];
    assert_eq!(fill.fee.cost().asset, asset("ETH"));
    assert_eq!(fill.realized_pnl.unwrap().asset, asset("USDT"));
    assert!(matches!(fill.origin, FillOrigin::Order { .. }));

    let free = json!({"is_liquidation": true, "client_order_id": "0", "price": "0.0"});
    let frame = wire.next("v1.fill", &with(trade("1-2", "0.1", 1), free));
    assert!(wire.try_frame(&frame).is_err());
    assert_eq!(wire.reconnects.len(), 1);
}

#[test]
fn a_position_states_when_and_no_entry_of_nothing() {
    let mut wire = Wire::ready();
    let row = with(
        position("BTC_USDT_Perp", "0.1"),
        json!({"entry_price": "0.0"}),
    );
    wire.hears("v1.position", &row);
    let metas = wire.metas();
    let [(meta, ExecEvent::Position { avg_entry, .. })] = &metas[..] else {
        panic!("{metas:?}");
    };
    assert_eq!(meta.exch_ts_kind, ExchTsKind::Unknown);
    assert_eq!(*avg_entry, None);
}

/// A number a reader of 53 bits holds exactly is taken as it is, and none above that.
#[test]
fn a_client_id_written_as_a_number_is_exact_only_below_two_to_the_53rd() {
    let mut wire = Wire::ready();
    for (id, whose) in [
        ((1u64 << 53) - 1, Some(CidMatch::Unparseable)),
        ((1 << 53) + 2, None),
        ((1 << 54) - 2, None),
    ] {
        let mut row = with(resting(), json!({"order_id": OTHER}));
        row["metadata"]["client_order_id"] = json!(id);
        wire.hears("v1.order", &row);
        assert_eq!(updates(&wire.events())[0].cid, whose, "{id}");
    }
}

/// The codec asks for no HTTP request and GRVT sends no binary frame.
#[test]
fn an_http_answer_says_nothing_and_a_binary_frame_is_refused() {
    let mut wire = Wire::ready();
    assert_eq!(wire.http(HttpFailure::TimedOut), Ok(()));
    assert_eq!(wire.http(HttpFailure::Stale), Ok(()));
    assert!(wire.binary(b"\x00\x01").is_err());
    assert!(wire.events().is_empty() && wire.asked.is_empty());
    assert!(wire.reconnects.is_empty());
}

/// It is built only where the configuration turns order entry on, on origins it may run on.
#[test]
fn the_codec_is_built_only_where_order_entry_is_on() {
    let refused = |change: fn(&mut VenueConfig)| {
        let mut cfg = VenueConfig::new();
        wire::values()
            .iter()
            .for_each(|(k, v)| drop(cfg.insert(k, v)));
        change(&mut cfg);
        GrvtExec::new(&cfg, wire::secrets())
            .unwrap_err()
            .to_string()
    };
    let without = || {
        let mut cfg = VenueConfig::new();
        let on = |(key, _): &&(&str, &str)| *key != KEY_EXEC_MODE;
        wire::values()
            .iter()
            .filter(on)
            .for_each(|(k, v)| drop(cfg.insert(k, v)));
        cfg
    };
    let err = GrvtExec::new(&without(), wire::secrets()).unwrap_err();
    assert!(err.to_string().contains(KEY_EXEC_MODE), "{err}");
    let err = refused(|cfg| drop(cfg.insert(KEY_EXEC_MODE, "on")));
    assert!(err.contains(KEY_EXEC_MODE), "{err}");
    let err = refused(|cfg| {
        // The other three GRVT's own.
        cfg.insert(KEY_DATA_REST_URL, "https://market-data.grvt.io");
        cfg.insert(KEY_DATA_WS_URL, "wss://market-data.grvt.io");
        cfg.insert(fbc_venue_grvt::auth::EDGE_URL, "https://edge.grvt.io");
        cfg.insert(KEY_TRADE_WS_URL, "wss://trades.example");
    });
    assert!(err.contains(KEY_TRADE_WS_URL), "{err}");
}

/// Every member hidden and every member kept, each by itself, and what is hidden of any other.
#[test]
fn each_member_is_hidden_or_kept_as_it_should_be() {
    let codec = Wire::ready();
    let hide = |member: &str, value: Value| {
        let text = json!({ member: value }).to_string();
        let spans = codec
            .exec
            .redact_inbound(Inbound::Frame(RawFrame::Text(&text)));
        check_redactions(text.as_bytes(), spans.body()).unwrap();
        let hidden = spans.body().iter();
        let hidden = hidden.map(|s| text[s.start as usize..s.end as usize].to_owned());
        hidden.collect::<Vec<_>>()
    };
    let signer = crate::signing_vectors::header("address");
    let bare = signer[2..].to_ascii_uppercase();
    for member in [
        "sub_account_id",
        "main_account_id",
        "account_id",
        "funding_account_address",
        "address",
        "signer",
        "builder",
        "r",
        "s",
        "cookie",
        "signature",
        "from_sub_account_id",
        "to_sub_account_id",
    ] {
        assert_eq!(hide(member, "plain".into()), ["plain"], "{member}");
        assert_eq!(hide(member, json!(7)), ["7"], "{member}");
    }
    // What the codec reads, whatever it holds.
    for member in [
        "order_id",
        "client_order_id",
        "trade_id",
        "sequence_number",
        "prev_sequence_number",
        "stream",
        "num_snapshots",
        "first_sequence_number",
        "id",
        "code",
        "status",
        "instrument",
        "is_buying_asset",
        "size",
        "limit_price",
        "is_market",
        "post_only",
        "reduce_only",
        "reject_reason",
        "traded_size",
        "create_time",
        "update_time",
        "event_time",
        "is_buyer",
        "is_taker",
        "is_liquidation",
        "venue",
        "price",
        "fee",
        "fee_currency",
        "realized_pnl",
        "entry_price",
        "ack",
    ] {
        for value in [json!(SUB_ACCOUNT), json!(signer), json!([SUB_ACCOUNT])] {
            assert!(hide(member, value).is_empty(), "{member}");
        }
    }
    // A subject, by the account alone, to its last digit.
    for member in ["selector", "subs", "unsubs", "next", "cursor"] {
        let subject = format!("{SUB_ACCOUNT}-BTC_USDT_Perp");
        assert_eq!(hide(member, json!([subject])), [SUB_ACCOUNT], "{member}");
        let page = format!("1-{signer}/{SUB_ACCOUNT}/{bare}");
        assert_eq!(hide(member, page.into()), [&*signer, SUB_ACCOUNT, &*bare]);
        // One longer than an address, and two that touch, to their ends.
        for whole in [format!("{signer}ab"), format!("{SUB_ACCOUNT}{signer}")] {
            assert_eq!(hide(member, format!("1-{whole}-2").into()), [whole]);
        }
        assert!(hide(member, "77-19".into()).is_empty(), "{member}");
    }
    // Any other member, and a message, are hidden whole for what they hold.
    for member in ["added_later", "message"] {
        for told in [
            format!("to {SUB_ACCOUNT}"),
            signer.clone(),
            bare.clone(),
            format!("0x{}", "AbcdeF0123".repeat(4)),
        ] {
            assert_eq!(hide(member, told.clone().into()), [told], "{member}");
        }
        assert!(hide(member, "0xabcdef too long".into()).is_empty());
    }
    // And a message for any number as long as an account's.
    assert_eq!(hide("message", "of 7654321".into()), ["of 7654321"]);
    assert_eq!(hide("message", json!(7_654_321)), ["7654321"]);
    assert!(hide("message", "of 654321".into()).is_empty());
    assert!(hide("added_later", "of 7654321".into()).is_empty());
}

/// Whatever first gave GRVT's id of an order, a list asked for after that has to show it.
#[test]
fn an_order_known_by_any_event_is_read_when_a_list_leaves_it_out() {
    let foreign = || {
        let mut row = with(resting(), json!({"order_id": OTHER}));
        row["metadata"]["client_order_id"] = "5".into();
        row
    };
    for way in 0..4 {
        let mut wire = Wire::ready();
        if way < 3 {
            wire.try_send(1, &VenueCommand::Place(order())).unwrap();
        }
        match way {
            0 => wire
                .try_text(&orders::to(1, &reply("create_open")))
                .unwrap(),
            1 => wire.hears("v1.order", &resting()),
            2 => wire.hears("v1.fill", &trade("1-1", "0.1", 1)),
            _ => wire.hears("v1.order", &foreign()),
        }
        wire.next_look();
        assert!(wire.asked.is_empty(), "{way}: {:?}", wire.asked);
        wire.resync();
        wire.answer_all();
        wire.next_look();
        assert_eq!(wire.methods(), ["v1/order"], "{way}");
    }
}

/// Nothing of an order is kept once it ended and each trade of it was told, however its end was learnt.
#[test]
fn nothing_is_kept_of_an_order_that_ended() {
    let ended = state(resting(), "FILLED", "UNSPECIFIED", "0.25", 1);
    let whole = || trade("1-1", "0.25", 1);
    for way in 0..5 {
        let mut wire = Wire::ready();
        wire.try_send(1, &VenueCommand::Place(order())).unwrap();
        let answer = orders::to(1, &reply("create_open"));
        match way {
            // The answer first; last; never, for want of the connection or in
            // time; and the trade last.
            0 => {
                wire.try_text(&answer).unwrap();
                wire.hears("v1.fill", &whole());
                wire.hears("v1.order", &ended);
            }
            1 => {
                wire.hears("v1.fill", &whole());
                wire.hears("v1.order", &ended);
                wire.try_text(&answer).unwrap();
            }
            2 => {
                wire.hears("v1.fill", &trade("1-1", "0.1", 1));
                wire.drop_connection();
                wire.up();
                wire.hears("v1.fill", &trade("1-2", "0.15", 1));
                wire.hears("v1.order", &ended);
                wire.resync();
                wire.answer_all();
            }
            3 => {
                wire.expire(1);
                wire.hears("v1.fill", &whole());
                wire.hears("v1.order", &ended);
            }
            _ => {
                wire.try_text(&answer).unwrap();
                wire.hears("v1.order", &ended);
                wire.hears("v1.fill", &whole());
            }
        }
        for _ in 0..12 {
            wire.look();
        }
        let held = format!("{:?}", wire.exec);
        for empty in ["recs: []", "early: {}", "gone: []"] {
            assert!(held.contains(empty), "{way} {empty}: {held}");
        }
    }
    // One GRVT never received, whose place was never said to be unanswered either.
    let mut wire = Wire::ready();
    wire.try_send(1, &VenueCommand::Place(order())).unwrap();
    wire.look_until(3_700);
    assert_eq!(wire.exec.orders().never_received(), 1);
    let held = format!("{:?}", wire.exec);
    assert!(held.contains("recs: []") && held.contains("early: {}"));
}

/// A trade the stream tells is told, however long ago it is said to be from.
#[test]
fn a_trade_heard_live_is_told_whatever_its_time() {
    let mut wire = Wire::ready();
    let foreign = json!({"order_id": OTHER, "client_order_id": "5"});
    wire.hears("v1.fill", &with(trade("1-1", "0.1", -600), foreign));
    assert_eq!(traded(&wire.events()), [("1-1".to_owned(), 50, false)]);
    // The order's own event follows it, so it needs no read.
    wire.try_send(1, &VenueCommand::Place(order())).unwrap();
    wire.hears("v1.fill", &trade("1-2", "0.1", 1));
    wire.next_look();
    assert!(wire.asked.is_empty(), "{:?}", wire.asked);
}

/// Once an order ended a late event that says it rests changes nothing here.
#[test]
fn an_order_that_ended_is_not_open_again_by_a_late_event() {
    let mut wire = Wire::ready();
    placed(&mut wire);
    wire.hears("v1.order", &cancelled(resting(), "0.1", 1));
    for _ in 0..5 {
        wire.look();
    }
    wire.hears("v1.order", &resting());
    wire.account = with_open(resting());
    wire.events();
    wire.again();
    let events = wire.events();
    assert_eq!((events.resyncs(), events.len()), (Some(1), 3), "{events:?}");
}

/// An order the consumer's query shows ended is no more accepted only provisionally by an answer that
/// comes after.
#[test]
fn a_provisional_answer_after_a_query_showed_the_end_is_final() {
    let mut wire = Wire::ready();
    wire.try_send(1, &VenueCommand::Place(order())).unwrap();
    let ended = cancelled(resting(), "0.0", 1);
    let answer = json!({"jsonrpc": "2.0", "result": ended, "id": 0, "method": "v1/order"});
    wire.ask(2, &query(ours()), &answer);
    wire.events();
    wire.try_text(&orders::to(1, &reply("create_pending")))
        .unwrap();
    let events = wire.events();
    let [ExecEvent::Outcome { outcome, .. }] = &events[..] else {
        panic!("{events:?}");
    };
    assert_eq!(
        *outcome,
        SubmitOutcome::Accepted {
            ack: AckLevel::Final
        }
    );
}

/// A list that shows of an order only what was told of it tells nothing.
#[test]
fn a_list_that_shows_what_was_told_tells_nothing() {
    let mut wire = Wire::ready();
    placed(&mut wire);
    let mut other = state(resting(), "OPEN", "UNSPECIFIED", "0.1", 1);
    other["order_id"] = OTHER.into();
    other["metadata"]["client_order_id"] = "5".into();
    wire.account = with_open(resting());
    wire.again();
    wire.hears("v1.order", &other);
    wire.account.open.push(other);
    wire.events();
    wire.look();
    assert_eq!(stood(&wire.events()), [(OID, VenueOrderState::Open, 0)]);
}

/// Only a provisional answer is made more of: a refusal, and no answer at all, stay what they are.
#[test]
fn an_answer_that_is_not_provisional_is_told_as_it_is() {
    for refused in [false, true] {
        let mut wire = Wire::ready();
        wire.try_send(1, &VenueCommand::Place(order())).unwrap();
        wire.hears("v1.order", &resting());
        wire.events();
        if refused {
            wire.try_text(&orders::to(1, &reply("refused"))).unwrap();
        } else {
            wire.expire(1);
        }
        let events = wire.events();
        let [ExecEvent::Outcome { outcome, .. }] = &events[..] else {
            panic!("{events:?}");
        };
        assert!(
            !matches!(outcome, SubmitOutcome::Accepted { .. }),
            "{outcome:?}"
        );
    }
}

/// A look that gives a list up ends no order and settles nothing, whichever of its lists that is; and a
/// resync never gives one up.
#[test]
fn a_look_goes_on_without_no_list_and_a_resync_gives_none_up() {
    for given_up in ["v1/open_orders", "v1/order_history"] {
        let mut wire = never_answered_with_pages(1);
        wire.answer_until(|method| method == given_up);
        for _ in 0..12 {
            assert_eq!(wire.methods(), [given_up]);
            let list = wire.read();
            wire.frame(&with(error(1015), json!({"id": list.id})));
            wire.advance(TIMEOUT);
        }
        wire.answer_all();
        assert_eq!(wire.exec.orders().never_received(), 0, "{given_up}");
        wire.look();
        assert_eq!(wire.exec.orders().never_received(), 1, "{given_up}");
    }

    let mut wire = Wire::new();
    wire.up();
    wire.events();
    wire.resync();
    for _ in 0..30 {
        assert_eq!(wire.methods(), ["v1/open_orders"]);
        wire.read();
        wire.advance(TIMEOUT);
    }
    wire.answer_all();
    assert_eq!(wire.events().resyncs(), Some(1));
}

/// When GRVT received an order is learnt from whatever first tells of it, and a missed trade is then read
/// for from before that.
#[test]
fn a_missed_trade_is_read_for_from_before_its_order_was_received() {
    let more = || state(from_before("0.0"), "OPEN", "UNSPECIFIED", "0.05", 700);
    // Heard live, long after this codec began to.
    let mut wire = Wire::ready();
    wire.advance(Duration::from_secs(600));
    wire.answer_all();
    wire.hears(
        "v1.order",
        &state(from_before("0.0"), "OPEN", "UNSPECIFIED", "0.0", 600),
    );
    wire.look();
    wire.hears("v1.order", &more());
    wire.next_look();
    assert_eq!(history_from(&mut wire), START - 7_200 * SEC - MINUTE);

    // Shown by the resync, and by nothing else before the first look.
    let mut wire = Wire::new();
    wire.account = with_open(from_before("0.0"));
    wire.again();
    wire.hears(
        "v1.order",
        &with(
            more(),
            json!({"metadata": {"client_order_id": number(cid(0)).to_string()}}),
        ),
    );
    wire.next_look();
    assert_eq!(history_from(&mut wire), START - 7_200 * SEC - MINUTE);

    // A time before all time is the start of it.
    let mut wire = Wire::ready();
    let early = |traded: &str| {
        let mut row = state(sale(), "OPEN", "UNSPECIFIED", traded, 1);
        row["metadata"]["create_time"] = "5".into();
        row
    };
    wire.hears("v1.order", &early("0.0"));
    wire.hears("v1.order", &early("0.1"));
    wire.next_look();
    assert_eq!(history_from(&mut wire), 0);
}

/// A row that names a place and cannot be read still shows that GRVT has it, so a later "nothing found"
/// never ends it.
#[test]
fn a_row_of_a_read_that_cannot_be_read_still_names_its_place() {
    let mut wire = never_answered_with_pages(1);
    let mut row = with(resting(), json!({"order_id": "0x00"}));
    row["legs"][0]["size"] = "much".into();
    let clean = wire.account.clone();
    wire.account.open = vec![row];
    wire.answer_until(|method| method == "v1/open_orders");
    assert!(wire.answer(|_| {}).is_err());
    wire.account = clean;
    wire.advance(TIMEOUT);
    wire.answer_all();
    wire.look_until(8_000);
    assert_eq!(wire.exec.orders().never_received(), 0);
    assert!(wire.events().is_empty());
}

/// A trade no history shows is read for less and less often.
#[test]
fn an_order_that_goes_on_owing_a_trade_costs_ever_fewer_reads() {
    let mut wire = Wire::ready();
    placed(&mut wire);
    wire.hears(
        "v1.order",
        &state(resting(), "OPEN", "UNSPECIFIED", "0.1", 1),
    );
    wire.account = with_open(state(resting(), "OPEN", "UNSPECIFIED", "0.1", 1));
    let mut looks = 0;
    for _ in 0..63 {
        wire.next_look();
        wire.answer_until(|method| method == "v1/order_history");
        looks += usize::from(!wire.asked.is_empty());
        wire.answer_all();
    }
    assert_eq!(looks, 6);
}

/// Of a resync's pages only what is new is kept until its end.
#[test]
fn a_resync_keeps_no_trade_it_knows() {
    let mut wire = Wire::ready();
    placed(&mut wire);
    wire.hears("v1.fill", &trade("7717-1", "0.1", 1));
    let held = |wire: &Wire, id: &str| format!("{:?}", wire.exec).matches(id).count();
    let known = held(&wire, "7717-1");
    let fills = ["7718-1", "7717-1", "7716-1"];
    wire.account.fills = fills.map(|id| trade(id, "0.01", 1)).to_vec();
    wire.account.page = 1;
    wire.drop_connection();
    wire.up();
    wire.resync();
    wire.answer_until(|method| method == "v1/fill_history");
    wire.answer(|_| {}).unwrap();
    wire.answer(|_| {}).unwrap();
    assert!(held(&wire, "7718-1") > 0);
    assert_eq!(held(&wire, "7717-1"), known);
}

/// An order that rests, whose end is lost and shown by no later frame of its stream, on a GRVT whose
/// `v1/order` finds only open orders. The end is `secs` after [`orders::START`].
fn end_lost_for_good(account: Account, secs: i64) -> Wire {
    let mut wire = Wire::ready();
    placed(&mut wire);
    wire.idle(Duration::from_secs(280));
    let end = cancelled(resting(), "0.0", secs);
    wire.next("v1.order", &end);
    wire.account = account;
    wire.account.finds_open_only = true;
    wire
}

/// Whether a history is asked for from before the order of [`end_lost_for_good`] was placed.
fn is_search(asked: &wire::Asked) -> bool {
    let from = asked.params["start_time"].as_str();
    from.is_some_and(|from| from.parse::<i64>().unwrap() <= START)
}

/// Looks `n` times, a trade of another client's order heard at every tenth, and returns at which looks
/// the order history was asked for from before the order was placed.
fn searches(wire: &mut Wire, n: u32) -> Vec<u32> {
    let mut searches = Vec::new();
    for look in 0..n {
        wire.next_look();
        while let Some(asked) = wire.asked.front() {
            if asked.method == "v1/order_history" && is_search(asked) {
                searches.push(look);
            }
            wire.answer(|_| {}).unwrap();
        }
        if look % 10 == 0 {
            let at = (wire.wall - START) / SEC;
            let of = json!({"order_id": "0x0d0e07", "client_order_id": "5"});
            let fill = with(trade(&format!("9-{look}"), "0.002", at), of);
            wire.account.fills.insert(0, fill.clone());
            wire.hears("v1.fill", &fill);
        }
    }
    searches
}

/// The order history is read back to when the order was placed, whatever its filter goes by, and what it
/// shows traded is read for too.
#[test]
fn an_end_only_the_order_history_shows_is_found() {
    for by_creation in [false, true] {
        for traded_too in [false, true] {
            let case = format!("{by_creation} {traded_too}");
            let end = match traded_too {
                true => cancelled(resting(), "0.1", 295),
                false => cancelled(resting(), "0.0", 295),
            };
            let account = Account {
                orders: vec![end],
                fills: match traded_too {
                    true => vec![trade("1-1", "0.1", 294)],
                    false => Vec::new(),
                },
                by_creation,
                ..Account::default()
            };
            let mut wire = end_lost_for_good(account, 295);
            let searches = searches(&mut wire, 40);
            let events = wire.events();
            let filled = if traded_too {
                common::btc_qty("0.1").get()
            } else {
                0
            };
            assert_eq!(stood(&events), [(OID, canceled(), filled)], "{case}");
            assert_eq!(
                traded(&events).iter().filter(|t| t.0 == "1-1").count(),
                usize::from(traded_too),
                "{case}"
            );
            // Once.
            assert_eq!(searches.len(), 1, "{case}: {searches:?}");
        }
    }
}

/// One whose end is nowhere is ended by nothing, however long it is looked for, and costs ever fewer reads.
#[test]
fn an_order_found_nowhere_is_held_and_searched_for_ever_less_often() {
    let mut wire = end_lost_for_good(Account::default(), 295);
    let searches = searches(&mut wire, 5_000);
    assert_eq!(stood(&wire.events()), []);
    let waits: Vec<_> = searches.windows(2).map(|two| two[1] - two[0]).collect();
    assert!((10..=16).contains(&searches.len()), "{searches:?}");
    assert!(waits.is_sorted(), "{waits:?}");
    assert!(waits.iter().all(|wait| *wait <= 1_024 + 64), "{waits:?}");
    // It is followed still: its end is told when GRVT tells of it at last.
    wire.account.orders = vec![cancelled(resting(), "0.0", 295)];
    for _ in 0..1_100 {
        wire.look();
    }
    assert_eq!(stood(&wire.events()), [(OID, canceled(), 0)]);
}

/// A search that did not read its histories whole is made again at the order's next look, not put off as
/// one that found nothing is; and one a list shows open after all is searched for no more.
#[test]
fn a_search_cut_short_is_made_again_and_one_settled_is_not() {
    let mut wire = end_lost_for_good(Account::default(), 295);
    wire.look_for("v1/order");
    wire.answer_all();
    let mut cut = 0;
    for _ in 0..80 {
        wire.next_look();
        wire.answer_until(|method| method == "v1/order_history");
        if wire.asked.front().is_some_and(is_search) {
            // The connection goes before it is answered.
            cut += 1;
            wire.again();
        }
    }
    assert!(cut > 30, "{cut}");

    // It rested all along: the list lagged.
    wire.account.open = vec![resting()];
    wire.look_until((wire.wall - START) / SEC + 3_000);
    let searches = searches(&mut wire, 200);
    assert_eq!(searches, Vec::<u32>::new());
    assert!(
        stood(&wire.events())
            .iter()
            .all(|(_, state, _)| *state == VenueOrderState::Open)
    );
}

/// A search given up is not counted as one made, though another order's histories, from later, are read whole
/// meanwhile: it is made again at the order's next look, within 64, and not after the wait it had come to.
#[test]
fn another_orders_histories_are_no_search_for_this_one() {
    let mut wire = end_lost_for_good(Account::default(), 295);
    let before = searches(&mut wire, 600);
    assert_eq!(before.len(), 10, "{before:?}");
    // The next one, 512 looks after the last, is refused until it is given up.
    let mut refused = 0;
    for _ in 0..700 {
        wire.next_look();
        wire.answer_until(|method| method == "v1/order_history");
        while wire.asked.front().is_some_and(is_search) {
            wire.answer(|a| *a = with(error(1002), json!({"id": a["id"]})))
                .unwrap();
            refused += 1;
            wire.advance(TIMEOUT);
        }
        if refused > 0 {
            break;
        }
    }
    assert_eq!(refused, 12);
    // Another order owes a trade, so its histories are read, from a minute before it was placed.
    let at = (wire.wall - START) / SEC;
    let row = state(sale(), "OPEN", "UNSPECIFIED", "0.1", at);
    wire.account.open = vec![row.clone()];
    let answer = json!({"jsonrpc": "2.0", "result": row});
    wire.ask(2, &VenueCommand::Place(orders::sale()), &answer);
    let mut looks = 0;
    loop {
        looks += 1;
        wire.next_look();
        wire.answer_until(|method| method == "v1/order_history");
        if !wire.asked.is_empty() {
            assert!(!is_search(&wire.asked[0]), "{looks}");
            wire.answer_all();
            break;
        }
    }
    let again = searches(&mut wire, 65 - looks);
    assert_eq!(again.len(), 1, "{again:?}");
}

/// Once a list shows the order resting after all, a later end is searched for from the start again.
#[test]
fn an_order_seen_resting_is_searched_for_anew() {
    let mut wire = end_lost_for_good(Account::default(), 295);
    searches(&mut wire, 600);
    wire.account.open = vec![resting()];
    // A sweep's list shows it.
    assert_eq!(searches(&mut wire, 31), Vec::<u32>::new());
    wire.events();
    wire.account.open.clear();
    wire.account.orders = vec![cancelled(resting(), "0.0", (wire.wall - START) / SEC)];
    wire.account.by_creation = true;
    let found = searches(&mut wire, 40);
    assert_eq!(found.len(), 1, "{found:?}");
    assert_eq!(stood(&wire.events()), [(OID, canceled(), 0)]);
}

/// What a frame leaves in clear once what the codec names of it is blanked, as the journal blanks it.
fn blanked(codec: &Wire, text: &str) -> String {
    let spans = codec
        .exec
        .redact_inbound(Inbound::Frame(RawFrame::Text(text)));
    check_redactions(text.as_bytes(), spans.body()).unwrap();
    let mut bytes = text.as_bytes().to_vec();
    for span in spans.body() {
        bytes[span.start as usize..span.end as usize].fill(b'2');
    }
    String::from_utf8(bytes).unwrap()
}

/// A value is judged by the member it stands under, whatever object or array came before it there; and a
/// member's name is searched as a value is, at any depth.
#[test]
fn nothing_is_hidden_by_what_stood_before_it_nor_by_being_a_name() {
    let codec = Wire::ready();
    let address = crate::signing_vectors::header("address");
    let bare = &address[2..];
    let a = SUB_ACCOUNT;
    let twos = |text: &str| "2".repeat(text.len());
    let (x, y, z) = (twos(a), twos(&address), twos(bare));
    for (frame, left) in [
        // After an object, and after an array, in an array.
        (
            format!(r#"{{"extra":[{{"status":"ok"}},"{a}"]}}"#),
            format!(r#"{{"extra":[{{"status":"ok"}},"{x}"]}}"#),
        ),
        (
            format!(r#"{{"extra":[{{"status":"ok"}},{a}]}}"#),
            format!(r#"{{"extra":[{{"status":"ok"}},{x}]}}"#),
        ),
        (
            format!(r#"{{"extra":[{{"code":1}},"{address}"]}}"#),
            format!(r#"{{"extra":[{{"code":1}},"{y}"]}}"#),
        ),
        (
            format!(r#"{{"extra":[{{"code":[1]}},["{a}"],"{a}"]}}"#),
            format!(r#"{{"extra":[{{"code":[1]}},["{x}"],"{x}"]}}"#),
        ),
        (
            r#"{"signature":[{"status":1},"1a1a1a1a"]}"#.into(),
            r#"{"signature":[{"status":1},"22222222"]}"#.into(),
        ),
        (
            r#"{"signature":[[],"1a",{"id":[{}]},7]}"#.into(),
            r#"{"signature":[[],"22",{"id":[{}]},2]}"#.into(),
        ),
        // And what is kept goes on being kept.
        (
            format!(r#"{{"status":[{{"signer":"5a"}},"{a}"],"signer":"5a"}}"#),
            format!(r#"{{"status":[{{"signer":"22"}},"{a}"],"signer":"22"}}"#),
        ),
        // Names: at depth one and two, in an array, and part of one.
        (format!(r#"{{"{a}":1}}"#), format!(r#"{{"{x}":1}}"#)),
        (
            format!(r#"{{"accounts":{{"{a}":{{"size":"1"}}}}}}"#),
            format!(r#"{{"accounts":{{"{x}":{{"size":"1"}}}}}}"#),
        ),
        (
            format!(r#"{{"accounts":[{{"{address}" : 1}}]}}"#),
            format!(r#"{{"accounts":[{{"{y}" : 1}}]}}"#),
        ),
        (
            format!(r#"{{"id":{{"{bare}":1}}}}"#),
            format!(r#"{{"id":{{"{z}":1}}}}"#),
        ),
        (
            format!(r#"{{"of-{a}/{address}":"{a}"}}"#),
            format!(r#"{{"of-{x}/{y}":"{x}"}}"#),
        ),
        // Brackets inside a text open and end nothing.
        (
            format!(r#"{{"extra":["]}}[{{",{{"id":"}}"}},"{a}"]}}"#),
            format!(r#"{{"extra":["]}}[{{",{{"id":"}}"}},"{x}"]}}"#),
        ),
        // Nor do more ends than there were beginnings.
        (
            format!(r#"]}}{{"extra":"{a}"}}"#),
            format!(r#"]}}{{"extra":"{x}"}}"#),
        ),
    ] {
        assert_eq!(blanked(&codec, &frame), left, "{frame}");
    }
}

/// Of every documented frame, whatever the codec decodes is left as it was, and nothing but the members
/// that name the account, its signer or a signature is changed.
#[test]
fn no_value_decoded_of_a_documented_frame_is_blanked() {
    const HIDDEN: [&str; 6] = ["sub_account_id", "selector", "signer", "r", "s", "builder"];
    fn differs(whole: &Value, left: &Value, member: &str, seen: &mut usize) {
        match (whole, left) {
            (Value::Object(whole), Value::Object(left)) => {
                assert_eq!(whole.len(), left.len());
                for (name, value) in whole {
                    differs(value, &left[name], name, seen);
                }
            }
            (Value::Array(whole), Value::Array(left)) => {
                assert_eq!(whole.len(), left.len());
                let both = whole.iter().zip(left);
                both.for_each(|(whole, left)| differs(whole, left, member, seen));
            }
            _ if whole == left => {}
            _ => {
                assert!(
                    HIDDEN.contains(&member) || member == "subs",
                    "{member}: {whole}"
                );
                *seen += 1;
            }
        }
    }
    let codec = Wire::ready();
    let mut seen = 0;
    for name in [
        "account_summary",
        "fill",
        "fill_history",
        "liquidation",
        "open_orders",
        "order",
        "order_history",
        "position",
        "positions",
        "subscribe_refused",
        "subscribed",
    ] {
        let whole = private(name);
        let left = blanked(&codec, &whole.to_string());
        differs(&whole, &serde_json::from_str(&left).unwrap(), "", &mut seen);
    }
    assert!(seen > 10, "{seen}");
}

/// JSON made at random, holding the account or an address anywhere: in names, in texts, as a number, after
/// anything, at any depth.
struct Wild<'a> {
    dice: Dice,
    text: String,
    /// The account's id, and the signer's address with `0x` and without, in either case.
    secrets: &'a [String],
    /// How often each kind was written under a member that is kept as it is, and elsewhere.
    kept: usize,
    told: usize,
}

impl Wild<'_> {
    fn pick<'s>(&mut self, of: &'s [&'s str]) -> &'s str {
        of[self.dice.below(of.len() as u64) as usize]
    }

    fn space(&mut self) {
        let space = self.pick(&["", "", " ", "\n\t"]);
        self.text.push_str(space);
    }

    /// Some text, holding a secret at one in two.
    fn words(&mut self, kept: bool) {
        for _ in 0..self.dice.below(3) {
            let plain = self.pick(&[
                "ab", "-", "7", "\\\"", "\\\\", "]", "{", ":", "\u{e9}", "0x",
            ]);
            self.text.push_str(plain);
        }
        if self.dice.one_in(2) {
            let secret = &self.secrets[self.dice.below(self.secrets.len() as u64) as usize];
            self.text.push_str(secret);
            *if kept { &mut self.kept } else { &mut self.told } += 1;
            let after = self.pick(&["", "-BTC", "/", " z"]);
            self.text.push_str(after);
        }
    }

    /// A value under `member`.
    fn value(&mut self, member: &str, depth: u32) {
        const KEPT: [&str; 4] = ["status", "id", "size", "order_id"];
        let kept = KEPT.contains(&member);
        self.space();
        match self.dice.below(if depth == 0 { 4 } else { 8 }) {
            0 => self
                .text
                .push_str(["7", "true", "null", "-1.5e3"][self.dice.below(4) as usize]),
            1 => {
                self.text.push_str(&self.secrets[0]);
                *if kept { &mut self.kept } else { &mut self.told } += 1;
            }
            2 | 3 => {
                self.text.push('"');
                self.words(kept);
                self.text.push('"');
            }
            4 | 5 => {
                self.text.push('[');
                for n in 0..self.dice.below(4) {
                    self.text.push_str(if n == 0 { "" } else { "," });
                    self.value(member, depth - 1);
                }
                self.text.push(']');
            }
            _ => self.object(depth - 1),
        }
        self.space();
    }

    fn object(&mut self, depth: u32) {
        self.text.push('{');
        for n in 0..self.dice.below(4) {
            self.text.push_str(if n == 0 { "\"" } else { ",\"" });
            let name = self.pick(&[
                "",
                "status",
                "id",
                "size",
                "order_id",
                "signer",
                "signature",
                "r",
                "extra",
                "message",
                "selector",
                "next",
                "added",
            ]);
            self.text.push_str(name);
            if name.is_empty() {
                // Never the name of a member kept: something always stands before what is random.
                self.text.push('n');
                self.words(false);
            }
            self.text.push('"');
            self.space();
            self.text.push(':');
            self.value(name, depth);
        }
        self.text.push('}');
    }
}

#[test]
fn no_clear_copy_of_the_account_or_an_address_survives_in_any_json() {
    let codec = Wire::ready();
    let address = crate::signing_vectors::header("address");
    let bare = address[2..].to_owned();
    let secrets = [
        SUB_ACCOUNT.to_owned(),
        address.clone(),
        bare.clone(),
        bare.to_ascii_uppercase(),
    ];
    let (mut kept, mut told) = (0, 0);
    for seed in 0..5_000 {
        let mut wild = Wild {
            dice: Dice(seed),
            text: String::new(),
            secrets: &secrets,
            kept: 0,
            told: 0,
        };
        wild.object(4);
        let whole: Value =
            serde_json::from_str(&wild.text).unwrap_or_else(|e| panic!("{e}: {}", wild.text));
        let left = blanked(&codec, &wild.text);
        // Still the JSON it was, for a replay to read.
        let read: Value = serde_json::from_str(&left).unwrap_or_else(|e| panic!("{e}: {left}"));
        assert_eq!(
            whole.as_object().unwrap().is_empty(),
            read.as_object().unwrap().is_empty()
        );
        let lower = left.to_ascii_lowercase();
        let clear =
            lower.matches(SUB_ACCOUNT).count() + lower.matches(&*bare.to_ascii_lowercase()).count();
        assert_eq!(clear, wild.kept, "{seed}: {}\n{left}", wild.text);
        kept += wild.kept;
        told += wild.told;
    }
    assert!(kept > 1_000 && told > 5_000, "{kept} {told}");
}
