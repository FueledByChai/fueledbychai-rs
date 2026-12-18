//! FBC-e25h's done line, the other channels: the touch from `bbo`, live trades from `trades`
//! (keyed and linked as Monaco's pages say), mark, index, funding and stats from
//! `market_stats`, each funding value exact, and each market's trading status reported once per
//! change from `market_stats` and `instrument` (decision 0130). Beside them: the subscription
//! frames the codec writes, the keepalive, and what an `Error` frame does.

mod common;

use std::time::Duration;

use common::*;
use fbc_core::{
    Aggressor, AssetSym, BookId, ConfigError, DecodeError, Effect, Effects, ExchNs, ExchTsKind,
    Feed, FeedHealth, HttpFailure, HttpTag, Inbound, InboundSpans, InstrumentId, Keepalive,
    KeepaliveKind, Lots, Lvl, MdCodec, MdEvent, Money, MonoNs, OpKind, PriceGrid, PxExact,
    RateCharge, RawFrame, Subscription, TimerTag, TouchSourceId, TradeId, TradingStatus,
    TrafficClass, VenueConfig, VenueError, VenueFactory, VenueNativeId, WallNs, WireSlice,
    dispatch_market_data,
};
use fbc_venue_monaco::{KEY_WS_URL, Monaco, MonacoMd, MonacoMdCounts, TOUCH_BBO};
use serde_json::{Value, json};

fn touch(bid: Option<Lvl>, ask: Option<Lvl>) -> MdEvent {
    MdEvent::Touch {
        inst: BTC,
        bid,
        ask,
        source: TOUCH_BBO,
    }
}

fn status(inst: InstrumentId, status: TradingStatus) -> MdEvent {
    MdEvent::Status { inst, status }
}

fn refused(inst: InstrumentId, feed: Feed) -> MdEvent {
    MdEvent::Health {
        inst,
        feed,
        h: FeedHealth::Refused,
    }
}

fn trade_id(text: &str) -> TradeId {
    let caps = Monaco.caps(&config()).unwrap();
    dispatch_market_data(&caps, |scope| scope.trade_id_uuid(text)).unwrap()
}

fn edited(name: &str, f: impl FnOnce(&mut Value)) -> Value {
    let mut v = json(name);
    f(&mut v);
    v
}

/// Frame `name` with each of `keys` left out of the object at `path` (`data`, a Snapshot's row
/// `data`, `0`, or the stats or row under `data.data`), a step that is a number an index.
fn without(name: &str, path: &[&str], keys: &[&str]) -> Value {
    edited(name, |v| {
        let at = path.iter().fold(v, |v, key| match key.parse::<usize>() {
            Ok(index) => &mut v[index],
            Err(_) => &mut v[*key],
        });
        let at = at.as_object_mut().unwrap();
        for key in keys {
            assert!(at.remove(*key).is_some(), "{key}");
        }
    })
}

/// The four keys of a bbo frame's two sides, each set in reading order, the first the one a
/// refusal names.
const BBO_SIDES: [&[&str]; 7] = [
    &["best_ask", "ask_qty"],
    &["best_bid", "bid_qty"],
    &["best_bid"],
    &["bid_qty"],
    &["best_ask"],
    &["ask_qty"],
    &["best_bid", "bid_qty", "best_ask", "ask_qty"],
];

// ---------------------------------------------------------------- bbo

#[test]
fn bbo_pushes_a_touch_from_each_frame_past_the_book_seq_held() {
    let mut d = Driver::new(&[touch_sub(BTC)]);
    d.take_fx();
    let pushed = d.try_text(&frame("bbo_snapshot")).unwrap();
    assert_eq!(
        pushed[0].1,
        touch(
            Some(btc_lvl("64250.5", "0.5")),
            Some(btc_lvl("64251", "0.3"))
        )
    );
    assert_eq!(pushed[0].0.exch_ts, None);
    assert_eq!(pushed[0].0.exch_ts_kind, ExchTsKind::Unknown);
    assert_eq!(pushed[0].0.venue_seq, Some(100));
    // A live frame at the `book_seq` held, 100, is not past it.
    assert_eq!(d.feed("bbo_old"), []);
    assert_eq!(d.counts().old_touches, 1);
    let pushed = d.try_text(&frame("bbo_101")).unwrap();
    assert_eq!(
        pushed[0].1,
        touch(
            Some(btc_lvl("64250.5", "0.4")),
            Some(btc_lvl("64251", "0.3"))
        )
    );
    assert_eq!(pushed[0].0.exch_ts, Some(ExchNs(1_760_013_296_900_000_000)));
    assert_eq!(pushed[0].0.exch_ts_kind, ExchTsKind::MatchingEngine);
    // `book_seq` 100 is not past the 101 held.
    assert_eq!(d.feed("bbo_old"), []);
    assert_eq!(d.counts().old_touches, 2);
    // An empty side is `None`.
    assert_eq!(
        d.feed("bbo_empty_ask"),
        [touch(Some(btc_lvl("64250.5", "0.4")), None)]
    );
    // A crossed top pushes no touch and invalidates the one in force, once.
    let touch_gap = gap(BTC, Feed::Touch(TOUCH_BBO));
    assert_eq!(d.feed("bbo_crossed"), [touch_gap]);
    assert_eq!(d.feed("bbo_unsized"), []);
    assert_eq!(
        (d.counts().crossed_touches, d.counts().unsized_touches),
        (1, 1)
    );
    // The next whole top is a touch again; this one is late, and counted so.
    assert_eq!(
        d.feed("bbo_105"),
        [touch(
            Some(btc_lvl("64250", "1")),
            Some(btc_lvl("64251", "0.3"))
        )]
    );
    assert_eq!(d.counts().stale_frames, 1);
    // A side with its price alone invalidates the touch in force too.
    let half_sized = edited("bbo_unsized", |v| {
        v["data"]["book_seq"] = json!(106);
        v["data"]["prev_book_seq"] = json!(105);
    });
    assert_eq!(d.feed_json(&half_sized), [touch_gap]);
    // A snapshot is the top as the venue holds it, whatever its `book_seq`.
    assert_eq!(d.feed("bbo_snapshot").len(), 1);
    assert!(d.sent().is_empty());
}

#[test]
fn a_malformed_bbo_frame_changes_nothing() {
    for (what, variant) in [
        (
            "zero size",
            edited("bbo_101", |v| v["data"]["bid_qty"] = json!("0")),
        ),
        (
            "off tick",
            edited("bbo_101", |v| v["data"]["best_ask"] = json!("64251.001")),
        ),
        (
            "price as number",
            edited("bbo_101", |v| v["data"]["best_bid"] = json!(64250.5)),
        ),
        (
            "other pair",
            edited("bbo_101", |v| v["data"]["trading_pair_id"] = json!(ETH_ID)),
        ),
        (
            "spot",
            edited("bbo_101", |v| v["data"]["trading_mode"] = json!("SPOT")),
        ),
        (
            "no seq",
            edited("bbo_101", |v| drop(v["data"]["book_seq"].take())),
        ),
        (
            "stale as number",
            edited("bbo_101", |v| v["data"]["stale"] = json!(1)),
        ),
        (
            "time as text",
            edited("bbo_101", |v| v["data"]["timestamp_ms"] = json!("1")),
        ),
        ("no data", edited("bbo_101", |v| drop(v["data"].take()))),
    ] {
        let mut d = Driver::new(&[touch_sub(BTC)]);
        d.feed("bbo_snapshot");
        assert!(d.try_text(&variant.to_string()).is_err(), "{what}");
        // The `book_seq` held is the snapshot's: the next frame is taken.
        assert_eq!(d.feed("bbo_101").len(), 1, "{what}");
    }
}

#[test]
fn a_live_bbo_frame_missing_a_sides_keys_is_refused_and_changes_nothing() {
    // MKT, BBO: each side's price and size are "decimal string or `null`", `null` for an empty
    // side. A key left out is no empty side: the frame is refused by the key's name.
    for keys in BBO_SIDES {
        let mut d = Driver::new(&[touch_sub(BTC)]);
        assert_eq!(d.feed("bbo_snapshot").len(), 1);
        let counts = d.counts();
        // Past the `book_seq` held (101 over 100), with a side's keys absent.
        let frame = without("bbo_101", &["data"], keys).to_string();
        assert_eq!(
            d.try_text(&frame),
            Err(DecodeError::Malformed(keys[0])),
            "{keys:?}"
        );
        assert_eq!(d.counts(), counts, "{keys:?}");
        // The touch and the `book_seq` held stay: the complete frame at that seq is taken.
        assert_eq!(
            d.feed("bbo_101"),
            [MdEvent::Touch {
                inst: BTC,
                source: TOUCH_BBO,
                bid: Some(btc_lvl("64250.5", "0.4")),
                ask: Some(btc_lvl("64251", "0.3")),
            }],
            "{keys:?}"
        );
    }
    // An explicit `null` pair is the empty side the page documents.
    let mut d = Driver::new(&[touch_sub(BTC)]);
    d.feed("bbo_snapshot");
    let empty = edited("bbo_101", |v| {
        v["data"]["best_ask"] = Value::Null;
        v["data"]["ask_qty"] = Value::Null;
    });
    assert_eq!(
        d.feed_json(&empty),
        [MdEvent::Touch {
            inst: BTC,
            source: TOUCH_BBO,
            bid: Some(btc_lvl("64250.5", "0.4")),
            ask: None,
        }]
    );
}

#[test]
fn a_bbo_snapshot_missing_a_sides_keys_is_refused_and_changes_nothing() {
    for keys in BBO_SIDES {
        // The first frame: refused, and the complete snapshot is then taken.
        let mut d = Driver::new(&[touch_sub(BTC)]);
        let counts = d.counts();
        let frame = without("bbo_snapshot", &["data"], keys).to_string();
        assert_eq!(
            d.try_text(&frame),
            Err(DecodeError::Malformed(keys[0])),
            "{keys:?}"
        );
        assert_eq!(d.counts(), counts, "{keys:?}");
        assert_eq!(d.feed("bbo_snapshot").len(), 1, "{keys:?}");
        // Mid-stream, at a later `book_seq` (105): refused, so the `book_seq` held stays 101 and
        // the live frame at 102 is taken.
        assert_eq!(d.feed("bbo_101").len(), 1, "{keys:?}");
        let later = edited("bbo_snapshot", |v| {
            v["data"]["book_seq"] = json!(105);
            for key in keys {
                v["data"].as_object_mut().unwrap().remove(*key);
            }
        });
        assert_eq!(
            d.try_text(&later.to_string()),
            Err(DecodeError::Malformed(keys[0])),
            "{keys:?}"
        );
        let next = edited("bbo_101", |v| {
            v["data"]["book_seq"] = json!(102);
            v["data"]["prev_book_seq"] = json!(101);
            v["data"]["bid_qty"] = json!("0.6");
        });
        assert_eq!(
            d.feed_json(&next),
            [MdEvent::Touch {
                inst: BTC,
                source: TOUCH_BBO,
                bid: Some(btc_lvl("64250.5", "0.6")),
                ask: Some(btc_lvl("64251", "0.3")),
            }],
            "{keys:?}"
        );
    }
}

#[test]
fn a_live_bbo_frame_without_its_link_time_or_staleness_is_refused() {
    // MKT, BBO: `prev_book_seq` is an integer, and `timestamp_ms` and `stale` are "As on depth",
    // an integer and a boolean on every live frame; none is `null`. Absent or `null`, each
    // refuses the frame, which changes nothing.
    for key in ["prev_book_seq", "timestamp_ms", "stale"] {
        for variant in [
            without("bbo_101", &["data"], &[key]),
            edited("bbo_101", |v| v["data"][key] = Value::Null),
        ] {
            let mut d = Driver::new(&[touch_sub(BTC)]);
            d.feed("bbo_snapshot");
            let counts = d.counts();
            assert_eq!(
                d.try_text(&variant.to_string()),
                Err(DecodeError::Malformed(key)),
                "{variant}"
            );
            assert_eq!(d.counts(), counts, "{key}");
            assert_eq!(d.feed("bbo_101").len(), 1, "{key}");
        }
    }
}

#[test]
fn an_unlisted_error_code_on_bbo_invalidates_the_touch_and_asks_nothing() {
    let mut d = Driver::new(&[touch_sub(BTC)]);
    d.feed("bbo_snapshot");
    d.take_fx();
    assert_eq!(
        d.feed("error_unlisted_code"),
        [gap(BTC, Feed::Touch(TOUCH_BBO))]
    );
    assert_eq!(d.feed("error_unlisted_code"), []);
    assert_eq!(d.counts().unknown_errors, 2);
    assert!(d.sent().is_empty());
    // The subscription stays: the next frame is a touch.
    assert_eq!(d.feed("bbo_101").len(), 1);
}

// ---------------------------------------------------------------- trades

#[test]
fn trades_are_live_only_keyed_and_linked() {
    let mut d = Driver::new(&[sub(BTC, Feed::Trades)]);
    d.take_fx();
    // Before the snapshot, a live trade has nothing to link to.
    assert_eq!(d.feed("trade_119_0"), []);
    assert_eq!(d.counts().trades_before_snapshot, 1);
    // The snapshot's past trades are not pushed; its cursor is held.
    assert_eq!(d.feed("trades_snapshot"), []);
    let pushed = d.try_text(&frame("trade_119_0")).unwrap();
    assert_eq!(
        pushed[0].1,
        MdEvent::Trade {
            inst: BTC,
            id: Some(trade_id("7ade0000-0000-4000-8000-000000011900")),
            // The maker bought: the taker sold.
            aggressor: Aggressor::Seller,
            px: btc_px("64250.5"),
            qty: btc_qty("0.01"),
        }
    );
    // `executed_at` 2025-10-09T12:34:58.102Z.
    assert_eq!(pushed[0].0.exch_ts, Some(ExchNs(1_760_013_298_102_000_000)));
    assert_eq!(pushed[0].0.exch_ts_kind, ExchTsKind::MatchingEngine);
    assert_eq!(pushed[0].0.venue_seq, Some(119));
    // At or below the key held: dropped.
    assert_eq!(d.feed("trade_119_0"), []);
    assert_eq!(d.counts().old_trades, 1);
    assert_eq!(
        d.feed("trade_119_1"),
        [MdEvent::Trade {
            inst: BTC,
            id: Some(trade_id("7ade0000-0000-4000-8000-000000011901")),
            aggressor: Aggressor::Buyer,
            px: btc_px("64251"),
            qty: btc_qty("0.02"),
        }]
    );
    assert!(d.sent().is_empty());
    // Linked to a trade not seen: a gap, and the channel subscribed again, its snapshot awaited
    // for the configured wait.
    assert_eq!(d.feed("trade_121_0"), [gap(BTC, Feed::Trades)]);
    assert_eq!(d.counts().trade_gaps, 1);
    let (frames, timers) = d.sent_and_timers();
    assert_eq!(frames, again(trades(BTC_ID)));
    let [(tag, RESUBSCRIBE_WAIT)] = timers[..] else {
        panic!("{timers:?}")
    };
    assert_eq!(d.feed("trade_121_0"), []);
    assert_eq!(d.counts().trades_before_snapshot, 2);
    // A snapshot whose cursor is `null`: the next live trade is the base, whatever it links to.
    assert_eq!(d.feed("trades_snapshot_empty"), []);
    assert_eq!(d.feed("trade_first").len(), 1);
    assert_eq!(d.feed("trade_first"), []);
    // The snapshot answered the resubscribe: its timer asks nothing.
    assert_eq!(d.fire(tag), []);
    assert!(d.take_fx().is_empty());
    // Broken again and never answered: a reconnect.
    let broken = edited("trade_121_0", |v| {
        v["data"]["seq"] = json!(140);
        v["data"]["prev_seq"] = json!(139);
    });
    assert_eq!(d.feed_json(&broken), [gap(BTC, Feed::Trades)]);
    let (_, timers) = d.sent_and_timers();
    let [(tag, _)] = timers[..] else {
        panic!("{timers:?}")
    };
    assert_eq!(d.fire(tag), []);
    let effects = d.take_fx();
    assert!(
        matches!(effects[..], [Effect::Reconnect { stream: STREAM, .. }]),
        "{effects:?}"
    );
    assert_eq!(d.counts().reconnects, 1);
}

#[test]
fn a_trades_snapshot_mid_stream_gaps_only_what_may_be_missed() {
    let mut d = Driver::new(&[sub(BTC, Feed::Trades)]);
    d.take_fx();
    d.feed("trades_snapshot");
    d.feed("trade_119_0");
    d.feed("trade_119_1");
    // A cursor at or below the key held: nothing missed, the key kept.
    assert_eq!(d.feed("trades_snapshot"), []);
    assert_eq!(d.feed("trade_119_1"), []);
    // A cursor past it: the trades between were missed.
    let past = edited("trades_snapshot", |v| {
        v["cursor"] = json!({"seq": 120, "match_index": 0})
    });
    assert_eq!(d.feed_json(&past), [gap(BTC, Feed::Trades)]);
    assert_eq!(d.feed("trade_121_0").len(), 1);
    // A `null` cursor after a trade was taken: the link is lost.
    assert_eq!(d.feed("trades_snapshot_empty"), [gap(BTC, Feed::Trades)]);
    assert_eq!(d.feed("trade_121_0"), [], "a repeat is still dropped");
    let next = edited("trade_119_0", |v| {
        v["data"]["seq"] = json!(130);
        v["data"]["prev_seq"] = json!(129);
    });
    assert_eq!(d.feed_json(&next).len(), 1);
    assert_eq!(d.counts().trade_gaps, 2);
    assert!(d.sent().is_empty());
}

#[test]
fn a_live_trade_without_its_link_is_refused() {
    // MKT, Trades: `prev_seq` is an integer and `prev_match_index` an "integer or `null`",
    // `null` meaning no known predecessor; both are on every live frame. A key left out is no
    // predecessor unknown: it refuses the trade, which changes nothing.
    let live = "trade_119_0";
    for (what, variant, named) in [
        (
            "no prev_match_index",
            without(live, &["data"], &["prev_match_index"]),
            "prev_match_index",
        ),
        (
            "no prev_seq",
            without(live, &["data"], &["prev_seq"]),
            "prev_seq",
        ),
        (
            "no prev_seq, prev_match_index null",
            edited(live, |v| {
                v["data"].as_object_mut().unwrap().remove("prev_seq");
                v["data"]["prev_match_index"] = Value::Null;
            }),
            "prev_seq",
        ),
        (
            "prev_seq null, prev_match_index null",
            edited(live, |v| {
                v["data"]["prev_seq"] = Value::Null;
                v["data"]["prev_match_index"] = Value::Null;
            }),
            "prev_seq",
        ),
    ] {
        let mut d = Driver::new(&[sub(BTC, Feed::Trades)]);
        d.feed("trades_snapshot");
        let counts = d.counts();
        assert_eq!(
            d.try_text(&variant.to_string()),
            Err(DecodeError::Malformed(named)),
            "{what}"
        );
        assert_eq!(d.counts(), counts, "{what}");
        // The key held is the cursor's: the trade linked to it is taken.
        assert_eq!(d.feed(live).len(), 1, "{what}");
    }
    // `null` `prev_match_index`, with its `prev_seq`, is the page's no known predecessor: after a
    // `null` cursor it is the base.
    let mut d = Driver::new(&[sub(BTC, Feed::Trades)]);
    d.feed("trades_snapshot_empty");
    let first = edited(live, |v| v["data"]["prev_match_index"] = Value::Null);
    assert_eq!(d.feed_json(&first).len(), 1);
}

#[test]
fn a_malformed_trades_frame_changes_nothing() {
    let live = "trade_119_0";
    for (what, variant) in [
        (
            "maker in lowercase",
            edited(live, |v| v["data"]["data"]["maker_side"] = json!("buy")),
        ),
        (
            "no maker",
            edited(live, |v| drop(v["data"]["data"]["maker_side"].take())),
        ),
        (
            "trade id",
            edited(live, |v| v["data"]["data"]["trade_id"] = json!("119-0")),
        ),
        (
            "time",
            edited(live, |v| {
                v["data"]["data"]["executed_at"] = json!("12:34:58")
            }),
        ),
        (
            "zero size",
            edited(live, |v| v["data"]["data"]["quantity"] = json!("0")),
        ),
        (
            "off tick",
            edited(live, |v| v["data"]["data"]["price"] = json!("64250.555")),
        ),
        (
            "event type",
            edited(live, |v| v["data"]["event_type"] = json!("liquidation")),
        ),
        (
            "other pair",
            edited(live, |v| v["data"]["trading_pair_id"] = json!(ETH_ID)),
        ),
        (
            "spot",
            edited(live, |v| v["data"]["trading_mode"] = json!("SPOT")),
        ),
        ("no seq", edited(live, |v| drop(v["data"]["seq"].take()))),
        (
            "no prev seq",
            edited(live, |v| drop(v["data"]["prev_seq"].take())),
        ),
        (
            "prev as text",
            edited(live, |v| v["data"]["prev_seq"] = json!("118")),
        ),
        ("no trade", edited(live, |v| drop(v["data"]["data"].take()))),
    ] {
        let mut d = Driver::new(&[sub(BTC, Feed::Trades)]);
        d.feed("trades_snapshot");
        assert!(d.try_text(&variant.to_string()).is_err(), "{what}");
        assert_eq!(d.feed(live).len(), 1, "{what}");
    }
    for (what, variant) in [
        (
            "no cursor",
            edited("trades_snapshot", |v| {
                drop(v.as_object_mut().unwrap().remove("cursor"))
            }),
        ),
        (
            "cursor as list",
            edited("trades_snapshot", |v| v["cursor"] = json!([118, 0])),
        ),
        (
            "cursor without index",
            edited("trades_snapshot", |v| v["cursor"] = json!({"seq": 118})),
        ),
        (
            "data not a list",
            edited("trades_snapshot", |v| v["data"] = json!({})),
        ),
        (
            "a row not an object",
            edited("trades_snapshot", |v| v["data"] = json!([1])),
        ),
    ] {
        let mut d = Driver::new(&[sub(BTC, Feed::Trades)]);
        assert!(d.try_text(&variant.to_string()).is_err(), "{what}");
        assert_eq!(d.feed("trade_119_0"), [], "{what}: still before a snapshot");
    }
    // A predecessor of `null` index is no predecessor, whatever `prev_seq` says.
    let mut d = Driver::new(&[sub(BTC, Feed::Trades)]);
    d.feed("trades_snapshot_empty");
    let unlinked = edited(live, |v| v["data"]["prev_match_index"] = Value::Null);
    assert_eq!(d.feed_json(&unlinked).len(), 1);
}

// ---------------------------------------------------------------- market_stats

/// The stats subscriptions of BTC: mark, index, funding and stats.
fn stats_subs() -> Vec<Subscription> {
    [Feed::Mark, Feed::Index, Feed::Funding, Feed::Stats]
        .into_iter()
        .map(|f| sub(BTC, f))
        .collect()
}

fn usdc() -> AssetSym {
    AssetSym::new("USDC").unwrap()
}

#[test]
fn market_stats_pushes_mark_index_funding_and_stats_exactly() {
    let mut d = Driver::new(&stats_subs());
    let events = d.feed("stats_snapshot");
    assert_eq!(
        events,
        [
            MdEvent::Mark {
                inst: BTC,
                px: PxExact::from_decimal(dec("64250.3")).unwrap()
            },
            MdEvent::Index {
                inst: BTC,
                px: PxExact::from_decimal(dec("64250.12")).unwrap()
            },
            MdEvent::Funding {
                inst: BTC,
                rate_e12: 12_500_000,
                interval: Some(Duration::from_secs(3_600)),
                next: Some(WallNs(1_760_014_800_000_000_000)),
            },
            MdEvent::Stats {
                inst: BTC,
                volume_24h_quote: Some(Money::new(1_234_567_891_000_000, usdc())),
                oi: Some(btc_qty("12.5")),
            },
        ]
    );
    // A frame without open interest or last funding time, each omitted until known, is no error.
    let events = d.feed("stats_quiet");
    assert_eq!(events.len(), 5, "{events:?}");
    assert!(matches!(
        events[3],
        MdEvent::Stats {
            oi: None,
            volume_24h_quote: Some(_),
            ..
        }
    ));
    assert!(matches!(
        events[4],
        MdEvent::Status {
            status: TradingStatus::Halted,
            ..
        }
    ));
    assert_eq!(stats_counts(&d.counts()), [0; 9]);
}

#[test]
fn each_funding_value_is_exact_and_a_finer_one_is_never_rounded() {
    for (rate, e12) in [
        ("0.0000125", Some(12_500_000)),
        ("-0.00003", Some(-30_000_000)),
        ("0.00115", Some(1_150_000_000)),
        ("-0.00115", Some(-1_150_000_000)),
        ("0.000000000001", Some(1)),
        ("-0.000000000001", Some(-1)),
        ("0", Some(0)),
        ("0.000000000000", Some(0)),
        ("0.0000000000001", None),
        ("0.0000208333333333", None),
        ("9223372.036854775807", Some(i64::MAX)),
        ("9223372.036854775808", None),
    ] {
        let mut d = Driver::new(&[sub(BTC, Feed::Funding)]);
        let frame = edited("stats_snapshot", |v| {
            v["data"][0]["funding_rate"] = json!(rate)
        });
        let funding: Vec<_> = d
            .feed_json(&frame)
            .into_iter()
            .filter(|e| matches!(e, MdEvent::Funding { .. }))
            .collect();
        match e12 {
            Some(rate_e12) => assert_eq!(
                funding,
                [MdEvent::Funding {
                    inst: BTC,
                    rate_e12,
                    interval: Some(Duration::from_secs(3_600)),
                    next: Some(WallNs(1_760_014_800_000_000_000)),
                }],
                "{rate}"
            ),
            None => {
                assert_eq!(funding, [], "{rate}");
                assert_eq!(d.counts().funding_too_fine, 1, "{rate}");
            }
        }
    }
    // The fixture's finer rate: no funding, the rest of the frame taken.
    let mut d = Driver::new(&[sub(BTC, Feed::Funding), sub(BTC, Feed::Mark)]);
    let events = d.feed("stats_fine_funding");
    assert!(events.iter().any(|e| matches!(e, MdEvent::Mark { .. })));
    assert!(!events.iter().any(|e| matches!(e, MdEvent::Funding { .. })));
    // A perpetual's frame carries its interval and next boundary with its rate: without them
    // the funding cannot be read, and no rate is pushed alone.
    let mut d = Driver::new(&[sub(BTC, Feed::Funding)]);
    let alone = edited("stats_snapshot", |v| {
        let stats = v["data"][0].as_object_mut().unwrap();
        stats.remove("funding_interval_seconds");
        stats.remove("funding_timestamp");
    });
    assert_eq!(d.feed_json(&alone), []);
    assert_eq!(d.counts().unreadable_funding, 1);
}

#[test]
fn a_value_too_fine_for_its_unit_is_left_out_and_counted() {
    let mut d = Driver::new(&stats_subs());
    let fine = edited("stats_snapshot", |v| {
        let stats = &mut v["data"][0];
        stats["daily_quote_token_volume"] = json!("0.0000000001");
        stats["open_interest"] = json!("0.000001");
        // More digits than an exact price holds.
        stats["mark_price"] = json!("92233720368547758081.5");
    });
    let events = d.feed_json(&fine);
    assert!(!events.iter().any(|e| matches!(e, MdEvent::Stats { .. })));
    assert!(!events.iter().any(|e| matches!(e, MdEvent::Mark { .. })));
    let counts = d.counts();
    assert_eq!(
        (
            counts.volume_too_fine,
            counts.oi_off_step,
            counts.inexact_prices
        ),
        (1, 1, 1)
    );
    // One left out, the other kept.
    let half = edited("stats_snapshot", |v| {
        v["data"][0]["open_interest"] = json!("0.000001")
    });
    assert!(d.feed_json(&half).contains(&MdEvent::Stats {
        inst: BTC,
        volume_24h_quote: Some(Money::new(1_234_567_891_000_000, usdc())),
        oi: None,
    }));
}

#[test]
fn a_stats_frame_that_names_no_market_held_is_refused_whole() {
    let snap = "stats_snapshot";
    let live = "stats_post_only";
    for (what, variant) in [
        (
            "no pair",
            edited(snap, |v| drop(v["data"][0]["trading_pair_id"].take())),
        ),
        (
            "pair as number",
            edited(snap, |v| v["data"][0]["trading_pair_id"] = json!(1)),
        ),
        ("data object", edited(snap, |v| v["data"] = json!({}))),
        (
            "element not object",
            edited(snap, |v| v["data"] = json!(["x"])),
        ),
        (
            "live other pair",
            edited(live, |v| v["data"]["trading_pair_id"] = json!(ETH_ID)),
        ),
        (
            "live no pair",
            edited(live, |v| drop(v["data"]["trading_pair_id"].take())),
        ),
        ("live data list", edited(live, |v| v["data"] = json!([]))),
    ] {
        let mut d = Driver::new(&[book_sub(BTC), sub(BTC, Feed::Mark)]);
        d.feed("instrument_snapshot");
        let counts = d.counts();
        assert!(d.try_text(&variant.to_string()).is_err(), "{what}");
        assert_eq!(d.counts(), counts, "{what}");
        // No status was taken from it: the first good frame reports one.
        assert!(
            d.feed(snap).contains(&status(BTC, TradingStatus::Trading)),
            "{what}"
        );
    }
}

/// What a frame of BTC's `market_stats` channel stating `market_status` `HALTED` pushes.
fn halted_stats(f: impl FnOnce(&mut Value)) -> Value {
    edited("stats_post_only", |v| {
        v["data"]["data"]["market_status"] = json!("HALTED");
        f(&mut v["data"]["data"]);
    })
}

#[test]
fn a_halt_is_never_lost_to_a_value_of_a_feed_not_subscribed() {
    // The book alone is subscribed: no value of the stats is read but the status, so none that
    // cannot be read keeps the halt from being reported, and none is counted.
    for (field, value) in [
        ("mark_price", json!("")),
        ("mark_price", json!(64250.3)),
        ("index_price", json!("-1")),
        ("funding_rate", json!("1e-5")),
        ("funding_interval_seconds", json!(0)),
        ("funding_timestamp", json!(-1)),
        ("funding_timestamp", json!(u64::MAX)),
        ("daily_quote_token_volume", json!("1,234")),
        ("open_interest", json!(12.5)),
    ] {
        let mut d = Driver::new(&[book_sub(BTC)]);
        d.feed("instrument_snapshot");
        assert_eq!(
            d.feed("stats_snapshot"),
            [status(BTC, TradingStatus::Trading)]
        );
        let counts = d.counts();
        let frame = halted_stats(|stats| stats[field] = value.clone());
        assert_eq!(
            d.feed_json(&frame),
            [status(BTC, TradingStatus::Halted)],
            "{field}"
        );
        assert_eq!(d.counts(), counts, "{field}");
    }
}

/// One of the counts.
type Count = fn(&MonacoMdCounts) -> u64;

/// The feed a stats event is of, `None` for a status.
fn feed_of(event: &MdEvent) -> Option<Feed> {
    match event {
        MdEvent::Mark { .. } => Some(Feed::Mark),
        MdEvent::Index { .. } => Some(Feed::Index),
        MdEvent::Funding { .. } => Some(Feed::Funding),
        MdEvent::Stats { .. } => Some(Feed::Stats),
        _ => None,
    }
}

#[test]
fn an_unreadable_value_leaves_out_its_own_feed_alone_and_is_counted() {
    let prices: Count = |c| c.unreadable_prices;
    let funding: Count = |c| c.unreadable_funding;
    let fresh = || {
        let mut d = Driver::new(&stats_subs());
        d.feed("instrument_snapshot");
        d
    };
    // Every feed and the halt, from a frame read whole.
    let all = fresh().feed_json(&halted_stats(|_| {}));
    assert_eq!(all.len(), 5, "{all:?}");
    assert_eq!(all[4], status(BTC, TradingStatus::Halted));
    let cases: [(&str, Value, Feed, Count); 11] = [
        ("mark_price", json!(""), Feed::Mark, prices),
        ("mark_price", json!(64250.3), Feed::Mark, prices),
        ("index_price", json!("-1"), Feed::Index, prices),
        ("index_price", json!("64250.12 "), Feed::Index, prices),
        ("funding_rate", json!("1e-5"), Feed::Funding, funding),
        ("funding_rate", json!("+0.0001"), Feed::Funding, funding),
        ("funding_rate", json!(0.0001), Feed::Funding, funding),
        ("funding_interval_seconds", json!(0), Feed::Funding, funding),
        (
            "funding_interval_seconds",
            json!("3600"),
            Feed::Funding,
            funding,
        ),
        ("funding_timestamp", json!(-1), Feed::Funding, funding),
        ("funding_timestamp", json!(u64::MAX), Feed::Funding, funding),
    ];
    for (field, value, left_out, count) in cases {
        let mut d = fresh();
        let frame = halted_stats(|stats| stats[field] = value.clone());
        let expected: Vec<MdEvent> = all
            .iter()
            .filter(|e| feed_of(e) != Some(left_out))
            .copied()
            .collect();
        assert_eq!(d.feed_json(&frame), expected, "{field} {value}");
        assert_eq!(count(&d.counts()), 1, "{field} {value}");
    }
    // The volume and the open interest are each left out of the stats alone.
    let volume = Money::new(1_234_567_891_000_000, usdc());
    for (field, value, stats) in [
        (
            "daily_quote_token_volume",
            json!("1,234"),
            (None, Some(btc_qty("12.5"))),
        ),
        (
            "daily_quote_token_volume",
            json!(1234.5),
            (None, Some(btc_qty("12.5"))),
        ),
        ("open_interest", json!(12.5), (Some(volume), None)),
        ("open_interest", json!("-1"), (Some(volume), None)),
    ] {
        let mut d = fresh();
        let frame = halted_stats(|s| s[field] = value.clone());
        let events = d.feed_json(&frame);
        assert!(
            events.contains(&MdEvent::Stats {
                inst: BTC,
                volume_24h_quote: stats.0,
                oi: stats.1,
            }),
            "{field} {value}: {events:?}"
        );
        assert_eq!(events.len(), 5, "{field} {value}");
        assert_eq!(d.counts().unreadable_stats, 1, "{field} {value}");
    }
    // Both: no stats at all.
    let mut d = fresh();
    let frame = halted_stats(|s| {
        s["daily_quote_token_volume"] = json!("x");
        s["open_interest"] = json!("y");
    });
    let events = d.feed_json(&frame);
    assert!(!events.iter().any(|e| feed_of(e) == Some(Feed::Stats)));
    assert_eq!(events.last(), Some(&status(BTC, TradingStatus::Halted)));
    assert_eq!(d.counts().unreadable_stats, 2);
}

/// Every count a stats frame can add to.
fn stats_counts(c: &MonacoMdCounts) -> [u64; 9] {
    [
        c.unreadable_prices,
        c.inexact_prices,
        c.unreadable_funding,
        c.funding_too_fine,
        c.unreadable_stats,
        c.volume_too_fine,
        c.oi_off_step,
        c.unknown_market_status,
        c.unreadable_stats_frames,
    ]
}

#[test]
fn a_stats_value_a_perpetual_always_carries_is_unreadable_absent_or_null() {
    // MKT, Market stats: "Optional fields are omitted, not `null`", and `open_interest` is
    // "Omitted, never zero, until known, while every other field still arrives." So on a
    // perpetual every value read here but `open_interest` is on every frame, and none is ever
    // `null`: absent or `null`, it leaves out its own feed's event, counted, as a value that
    // cannot be read does, and never the status.
    let prices: Count = |c| c.unreadable_prices;
    let funding: Count = |c| c.unreadable_funding;
    let fresh = || {
        let mut d = Driver::new(&stats_subs());
        d.feed("instrument_snapshot");
        d
    };
    let all = fresh().feed_json(&halted_stats(|_| {}));
    assert_eq!(all.len(), 5, "{all:?}");
    for (key, left_out, count) in [
        ("mark_price", Feed::Mark, prices),
        ("index_price", Feed::Index, prices),
        ("funding_rate", Feed::Funding, funding),
        ("funding_interval_seconds", Feed::Funding, funding),
        ("funding_timestamp", Feed::Funding, funding),
    ] {
        for absent in [true, false] {
            let mut d = fresh();
            let frame = halted_stats(|s| match absent {
                true => drop(s.as_object_mut().unwrap().remove(key)),
                false => s[key] = Value::Null,
            });
            let expected: Vec<MdEvent> = all
                .iter()
                .filter(|e| feed_of(e) != Some(left_out))
                .copied()
                .collect();
            assert_eq!(d.feed_json(&frame), expected, "{key} absent {absent}");
            assert_eq!(count(&d.counts()), 1, "{key} absent {absent}");
        }
    }
    let volume = Money::new(1_234_567_891_000_000, usdc());
    let stats_of = |events: &[MdEvent]| {
        events
            .iter()
            .find(|e| feed_of(e) == Some(Feed::Stats))
            .copied()
    };
    for (key, absent, stats, unreadable) in [
        // The volume, absent or `null`: left out of the stats alone, counted.
        (
            "daily_quote_token_volume",
            true,
            (None, Some(btc_qty("12.5"))),
            1,
        ),
        (
            "daily_quote_token_volume",
            false,
            (None, Some(btc_qty("12.5"))),
            1,
        ),
        // The open interest omitted until known: the stats carry none, and nothing is counted.
        ("open_interest", true, (Some(volume), None), 0),
        // `null` is no omission: counted.
        ("open_interest", false, (Some(volume), None), 1),
    ] {
        let mut d = fresh();
        let frame = halted_stats(|s| match absent {
            true => drop(s.as_object_mut().unwrap().remove(key)),
            false => s[key] = Value::Null,
        });
        let events = d.feed_json(&frame);
        assert_eq!(
            stats_of(&events),
            Some(MdEvent::Stats {
                inst: BTC,
                volume_24h_quote: stats.0,
                oi: stats.1,
            }),
            "{key} absent {absent}"
        );
        assert_eq!(events.len(), 5, "{key} absent {absent}");
        let mut counted = [0; 9];
        counted[4] = unreadable;
        assert_eq!(stats_counts(&d.counts()), counted, "{key} absent {absent}");
    }
}

#[test]
fn a_stats_frame_of_the_market_whose_status_cannot_be_read_halts_it() {
    let snap = "stats_snapshot";
    let live = "stats_post_only";
    let unknown: Count = |c| c.unknown_market_status;
    let unreadable: Count = |c| c.unreadable_stats_frames;
    let mark = MdEvent::Mark {
        inst: BTC,
        px: PxExact::from_decimal(dec("64250.3")).unwrap(),
    };
    let halted = status(BTC, TradingStatus::Halted);
    let cases: [(&str, Value, Vec<MdEvent>, Count); 9] = [
        // The stats are read; the status is not one the pages list.
        (
            "status absent",
            edited(snap, |v| drop(v["data"][0]["market_status"].take())),
            vec![mark, halted],
            unknown,
        ),
        (
            "status number",
            edited(snap, |v| v["data"][0]["market_status"] = json!(1)),
            vec![mark, halted],
            unknown,
        ),
        (
            "status in lowercase",
            edited(snap, |v| v["data"][0]["market_status"] = json!("tradable")),
            vec![mark, halted],
            unknown,
        ),
        // Which of the frame's stats are the market's cannot be told: none are pushed.
        (
            "listed twice",
            edited(snap, |v| {
                let one = v["data"][0].clone();
                v["data"].as_array_mut().unwrap().push(one);
            }),
            vec![halted],
            unreadable,
        ),
        (
            "live stats of another pair",
            edited(live, |v| {
                v["data"]["data"]["trading_pair_id"] = json!(ETH_ID)
            }),
            vec![halted],
            unreadable,
        ),
        (
            "live stats naming no pair",
            edited(live, |v| drop(v["data"]["data"]["trading_pair_id"].take())),
            vec![halted],
            unreadable,
        ),
        (
            "live no stats",
            edited(live, |v| drop(v["data"]["data"].take())),
            vec![halted],
            unreadable,
        ),
        (
            "live stats absent",
            edited(live, |v| {
                drop(v["data"].as_object_mut().unwrap().remove("data"))
            }),
            vec![halted],
            unreadable,
        ),
        (
            "live stats not an object",
            edited(live, |v| v["data"]["data"] = json!("TRADABLE")),
            vec![halted],
            unreadable,
        ),
    ];
    for (what, variant, expected, count) in cases {
        let mut d = Driver::new(&[book_sub(BTC), sub(BTC, Feed::Mark)]);
        d.feed("instrument_snapshot");
        assert!(d.feed(snap).contains(&status(BTC, TradingStatus::Trading)));
        assert_eq!(d.feed_json(&variant), expected, "{what}");
        assert_eq!(count(&d.counts()), 1, "{what}");
        // The next good frame lifts it.
        assert!(
            d.feed(snap).contains(&status(BTC, TradingStatus::Trading)),
            "{what}"
        );
    }
}

#[test]
fn an_unlisted_error_on_a_status_channel_halts_the_market_until_its_next_good_frame() {
    for (channel, good) in [
        (stats(BTC_ID), "stats_snapshot"),
        (instrument(BTC_ID), "instrument_snapshot"),
    ] {
        let mut d = Driver::new(&[book_sub(BTC)]);
        d.feed("instrument_snapshot");
        assert_eq!(
            d.feed("stats_snapshot"),
            [status(BTC, TradingStatus::Trading)]
        );
        d.take_fx();
        let error = edited("error_unlisted_code", |v| v["channel"] = json!(channel));
        assert_eq!(
            d.feed_json(&error),
            [status(BTC, TradingStatus::Halted)],
            "{channel}"
        );
        assert_eq!(d.feed_json(&error), [], "{channel}");
        assert_eq!(d.counts().unknown_errors, 2, "{channel}");
        assert!(d.sent().is_empty(), "{channel}");
        // The book is no status channel's: it is untouched.
        assert_eq!(d.feed("depth_snapshot").len(), 8, "{channel}");
        assert_eq!(
            d.feed(good),
            [status(BTC, TradingStatus::Trading)],
            "{channel}"
        );
    }
}

#[test]
fn a_stats_snapshot_takes_this_markets_element_alone() {
    let mut d = Driver::new(&[sub(BTC, Feed::Mark)]);
    let eth = edited("stats_snapshot", |v| {
        v["data"][0]["trading_pair_id"] = json!(ETH_ID);
    });
    assert_eq!(d.feed_json(&eth), []);
    let both = edited("stats_snapshot", |v| {
        let mut other = v["data"][0].clone();
        other["trading_pair_id"] = json!(ETH_ID);
        v["data"].as_array_mut().unwrap().insert(0, other);
    });
    assert_eq!(d.feed_json(&both).len(), 1);
    let none = edited("stats_snapshot", |v| v["data"] = json!([]));
    assert_eq!(d.feed_json(&none), []);
    let counts = d.counts();
    assert_eq!((counts.other_stats, counts.empty_stats), (2, 2));
}

// ---------------------------------------------------------------- status

#[test]
fn the_trading_status_is_reported_once_per_change() {
    let mut d = Driver::new(&[book_sub(BTC)]);
    // An instrument row alone, trading, says nothing until `market_stats` does.
    assert_eq!(d.feed("instrument_snapshot"), []);
    let only_status = |events: Vec<MdEvent>| -> Vec<MdEvent> {
        events
            .into_iter()
            .filter(|e| matches!(e, MdEvent::Status { .. }))
            .collect()
    };
    let steps: [(&str, &[MdEvent]); 12] = [
        ("stats_snapshot", &[status(BTC, TradingStatus::Trading)]),
        ("stats_snapshot", &[]),
        ("stats_post_only", &[status(BTC, TradingStatus::PostOnly)]),
        ("stats_post_only", &[]),
        ("instrument_inactive", &[status(BTC, TradingStatus::Halted)]),
        ("instrument_active", &[status(BTC, TradingStatus::PostOnly)]),
        ("stats_snapshot", &[status(BTC, TradingStatus::Trading)]),
        (
            "stats_unlisted_status",
            &[status(BTC, TradingStatus::Halted)],
        ),
        ("stats_quiet", &[]),
        ("stats_snapshot", &[status(BTC, TradingStatus::Trading)]),
        (
            "instrument_delisting",
            &[status(BTC, TradingStatus::Delisted)],
        ),
        ("stats_snapshot", &[]),
    ];
    for (name, expected) in steps {
        let events = only_status(d.feed(name));
        assert_eq!(events, expected, "{name}");
    }
    assert_eq!(d.counts().unknown_market_status, 1);
    // The book is no trading status's: it is untouched.
    assert_eq!(d.feed("depth_snapshot").len(), 8);
}

#[test]
fn a_halt_is_reported_before_the_other_channel_speaks() {
    let mut d = Driver::new(&[book_sub(BTC)]);
    assert_eq!(d.feed("stats_quiet"), [status(BTC, TradingStatus::Halted)]);
    let mut d = Driver::new(&[book_sub(BTC)]);
    assert_eq!(
        d.feed("instrument_delisting"),
        [status(BTC, TradingStatus::Delisted)]
    );
    // A snapshot of the instrument channel with no row of the market: it is listed no more.
    let mut d = Driver::new(&[book_sub(BTC)]);
    let other = edited("instrument_snapshot", |v| {
        v["data"][0]["trading_pair_id"] = json!(ETH_ID)
    });
    assert_eq!(d.feed_json(&other), [status(BTC, TradingStatus::Halted)]);
    assert_eq!((d.counts().missing_rows, d.counts().other_rows), (1, 1));
}

/// Decision 0130 item 1: the status is reported as the market data shows it now. A source more
/// restrictive than trading is reported alone, post-only included, so a market whose instrument
/// snapshot never comes is not left at discovery's trading; trading is reported only once both
/// sources have been read and neither is more restrictive (reviewer-367's P3 on PR #367).
#[test]
fn a_restriction_is_reported_before_the_other_channel_speaks_and_trading_only_after_both() {
    let unavailable = edited("error_snapshot_unavailable", |v| {
        v["channel"] = json!(instrument(BTC_ID))
    });
    let mut d = Driver::new(&[book_sub(BTC)]);
    assert_eq!(
        d.feed("stats_post_only"),
        [status(BTC, TradingStatus::PostOnly)]
    );
    // The instrument snapshot is unavailable: nothing changes, the post-only stands.
    assert_eq!(d.feed_json(&unavailable), []);
    // The row arrives active: the more restrictive of the two is still post-only.
    assert_eq!(d.feed("instrument_snapshot"), []);
    // Stats trading, with the row read: now both agree.
    assert_eq!(
        d.feed("stats_snapshot"),
        [status(BTC, TradingStatus::Trading)]
    );
    // The post-only alone from the snapshot too, the one restriction short of a halt the pages
    // list (`src/md/status.rs`' unit test holds the others).
    let mut d = Driver::new(&[book_sub(BTC)]);
    let frame = edited("stats_snapshot", |v| {
        v["data"][0]["market_status"] = json!("POST_ONLY")
    });
    assert_eq!(d.feed_json(&frame), [status(BTC, TradingStatus::PostOnly)]);
    // A trading `market_stats` with no instrument row read says nothing, nor a trading row with
    // no `market_stats` read.
    let mut d = Driver::new(&[book_sub(BTC)]);
    assert_eq!(d.feed("stats_snapshot"), []);
    assert_eq!(d.feed_json(&unavailable), []);
    let mut d = Driver::new(&[book_sub(BTC)]);
    assert_eq!(d.feed("instrument_snapshot"), []);
}

#[test]
fn a_spec_the_venue_no_longer_states_halts_the_market_until_a_row_matches_it_again() {
    let mut d = Driver::new(&[book_sub(BTC), touch_sub(BTC), sub(BTC, Feed::Trades)]);
    d.take_fx();
    d.feed("depth_snapshot");
    d.feed("bbo_snapshot");
    d.feed("trades_snapshot");
    assert_eq!(d.feed("trade_119_0").len(), 1);
    d.feed("instrument_snapshot");
    assert_eq!(
        d.feed("stats_snapshot"),
        [status(BTC, TradingStatus::Trading)]
    );
    assert_eq!(
        d.feed("instrument_tick_change"),
        [
            book_gap(BTC),
            gap(BTC, Feed::Touch(TOUCH_BBO)),
            gap(BTC, Feed::Trades),
            status(BTC, TradingStatus::Halted)
        ]
    );
    assert_eq!(d.counts().spec_mismatches, 1);
    // Its book, touch and trades are read by a spec no longer the venue's: passed over.
    assert_eq!(d.feed("depth_snapshot"), []);
    assert_eq!(d.feed("bbo_101"), []);
    assert_eq!(d.feed("trade_119_1"), []);
    assert_eq!(d.counts().mismatched_frames, 3);
    // It stays halted, whatever `market_stats` says, while the rows do not match; a second row
    // that does not is no second mismatch.
    assert_eq!(d.feed("stats_snapshot"), []);
    assert_eq!(d.feed("instrument_tick_change"), []);
    assert_eq!(d.counts().spec_mismatches, 1);
    assert!(d.sent().is_empty());
    // A row that states the spec again lifts it, as the rows say, and the codec subscribes the
    // book, touch and trades channels again, so that their snapshots rebuild them.
    assert_eq!(
        d.feed("instrument_active"),
        [status(BTC, TradingStatus::Trading)]
    );
    let (frames, timers) = d.sent_and_timers();
    assert_eq!(
        frames,
        [
            again(depth(BTC_ID)),
            again(bbo(BTC_ID)),
            again(trades(BTC_ID))
        ]
        .concat()
    );
    assert_eq!(timers.len(), 3);
    assert_eq!(d.counts().resubscribes, 3);
    assert_eq!(d.feed("depth_snapshot").len(), 8);
    assert!(d.valid(BTC));
    assert_eq!(d.feed("bbo_snapshot").len(), 1);
    assert_eq!(d.feed("trades_snapshot"), []);
    assert_eq!(d.feed("trade_119_0").len(), 1);
    // Each answered in time: no timer asks for anything.
    for (tag, _) in timers {
        assert_eq!(d.fire(tag), []);
    }
    assert!(d.take_fx().is_empty());
    // A mismatch while those snapshots are still awaited passes them over, so their timers ask
    // for no reconnect: the next rematch asks for the snapshots again.
    d.feed("instrument_tick_change");
    d.take_fx();
    d.feed("instrument_active");
    let (_, timers) = d.sent_and_timers();
    assert_eq!(timers.len(), 3);
    // No touch is in force to invalidate: none has come since the last mismatch.
    assert_eq!(
        d.feed("instrument_tick_change"),
        [
            book_gap(BTC),
            gap(BTC, Feed::Trades),
            status(BTC, TradingStatus::Halted)
        ]
    );
    for (tag, _) in timers {
        assert_eq!(d.fire(tag), []);
    }
    assert!(d.take_fx().is_empty());
    assert_eq!(d.counts().reconnects, 0);
    // Each grid or size the spec holds is compared, the largest order only when the spec states
    // one (BTC's is 150).
    for (field, value) in [
        ("quantity_step_size", json!("0.0001")),
        ("min_order_size", json!("0.001")),
        ("max_order_size", json!("100")),
    ] {
        let mut d = Driver::new(&[book_sub(BTC)]);
        d.feed("stats_snapshot");
        let changed = edited("instrument_active", |v| {
            v["data"]["data"][field] = value.clone()
        });
        assert_eq!(
            d.feed_json(&changed),
            [book_gap(BTC), status(BTC, TradingStatus::Halted)],
            "{field} {value}"
        );
    }
    // DOGE's spec states no largest order, as REST's `null` says: a row stating one matches,
    // which no rediscovery would put in the spec. (A row stating none cannot be read: the
    // WebSocket types `max_order_size` as a decimal string.)
    let mut d = Driver::new(&[book_sub(DOGE)]);
    let doge = edited("instrument_snapshot", |v| {
        let row = &mut v["data"][0];
        row["trading_pair_id"] = json!(DOGE_ID);
        row["tick_size"] = json!("0.00001");
        row["quantity_step_size"] = json!("1");
        row["min_order_size"] = json!("100");
        row["max_order_size"] = json!("1000");
        v["channel"] = json!(instrument(DOGE_ID));
    });
    assert_eq!(d.feed_json(&doge), []);
    assert_eq!(d.counts().spec_mismatches, 0);
}

#[test]
fn a_spec_discovered_afresh_that_matches_the_row_kept_lifts_the_mismatch() {
    let mut d = Driver::new(&[book_sub(BTC), touch_sub(BTC)]);
    d.feed("stats_snapshot");
    d.feed("instrument_snapshot");
    d.feed("depth_snapshot");
    d.take_fx();
    // The tick goes to 0.1: the market is halted and its frames passed over.
    assert_eq!(
        d.feed("instrument_tick_change"),
        [book_gap(BTC), status(BTC, TradingStatus::Halted)]
    );
    assert_eq!(d.feed("bbo_101"), []);
    assert!(d.sent().is_empty());
    // The consumer discovers BTC again and passes the spec stating the new tick. The next frame
    // of its book or touch is judged by it: the row kept matches, so the market is lifted and its
    // book and touch subscribed again. The frame itself, from before, is still passed over.
    let mut fresh = d.specs.get(BTC).unwrap().clone();
    fresh.price_grid = PriceGrid::fixed(dec("0.1")).unwrap();
    d.specs.insert(fresh);
    assert_eq!(d.feed("bbo_101"), [status(BTC, TradingStatus::Trading)]);
    assert_eq!(d.counts().mismatched_frames, 2);
    let (frames, timers) = d.sent_and_timers();
    assert_eq!(frames, [again(depth(BTC_ID)), again(bbo(BTC_ID))].concat());
    assert_eq!(timers.len(), 2);
    // Its touch snapshot, on the new tick, is taken.
    assert_eq!(d.feed("bbo_snapshot").len(), 1);
}

#[test]
fn a_spec_mismatch_with_only_trades_held_gaps_the_trades() {
    let mut d = Driver::new(&[sub(BTC, Feed::Trades)]);
    d.take_fx();
    d.feed("trades_snapshot");
    d.feed("stats_snapshot");
    d.feed("instrument_snapshot");
    assert_eq!(
        d.feed("instrument_tick_change"),
        [gap(BTC, Feed::Trades), status(BTC, TradingStatus::Halted)]
    );
    // Held and still waiting for their snapshot, they are gapped all the same, as the book is.
    let mut d = Driver::new(&[sub(BTC, Feed::Trades)]);
    d.feed("stats_snapshot");
    d.feed("instrument_snapshot");
    assert_eq!(
        d.feed("instrument_tick_change"),
        [gap(BTC, Feed::Trades), status(BTC, TradingStatus::Halted)]
    );
}

#[test]
fn an_instrument_frame_that_names_no_market_held_is_refused_whole() {
    let snap = "instrument_snapshot";
    let live = "instrument_inactive";
    for (what, variant) in [
        ("row not object", edited(snap, |v| v["data"] = json!([1]))),
        ("rows not a list", edited(snap, |v| v["data"] = json!({}))),
        (
            "a row with no pair",
            edited(snap, |v| drop(v["data"][0]["trading_pair_id"].take())),
        ),
        (
            "live other pair",
            edited(live, |v| v["data"]["trading_pair_id"] = json!(ETH_ID)),
        ),
        (
            "live no pair",
            edited(live, |v| drop(v["data"]["trading_pair_id"].take())),
        ),
    ] {
        let mut d = Driver::new(&[book_sub(BTC)]);
        d.feed("stats_snapshot");
        let counts = d.counts();
        assert!(d.try_text(&variant.to_string()).is_err(), "{what}");
        assert_eq!(d.counts(), counts, "{what}");
        assert_eq!(
            d.feed(snap),
            [status(BTC, TradingStatus::Trading)],
            "{what}"
        );
    }
}

#[test]
fn an_instrument_row_of_the_market_that_cannot_be_read_halts_it() {
    let snap = "instrument_snapshot";
    let live = "instrument_inactive";
    for (what, variant) in [
        (
            "active as text",
            edited(snap, |v| v["data"][0]["is_active"] = json!("true")),
        ),
        (
            "no change",
            edited(snap, |v| drop(v["data"][0]["change"].take())),
        ),
        (
            "tick negative",
            edited(snap, |v| v["data"][0]["tick_size"] = json!("-0.01")),
        ),
        (
            "max as number",
            edited(snap, |v| v["data"][0]["max_order_size"] = json!(150)),
        ),
        // MKT, Instrument: `max_order_size` is a "decimal string", where the same table types the
        // fields that may be `null` as "string or `null`".
        ("no max", without(snap, &["data", "0"], &["max_order_size"])),
        (
            "max null",
            edited(snap, |v| v["data"][0]["max_order_size"] = Value::Null),
        ),
        (
            "live row with no max",
            without(live, &["data", "data"], &["max_order_size"]),
        ),
        (
            "listed twice",
            edited(snap, |v| {
                let one = v["data"][0].clone();
                v["data"].as_array_mut().unwrap().push(one);
            }),
        ),
        (
            "live row of another",
            edited(live, |v| {
                v["data"]["data"]["trading_pair_id"] = json!(ETH_ID)
            }),
        ),
        (
            "live row naming no pair",
            edited(live, |v| drop(v["data"]["data"]["trading_pair_id"].take())),
        ),
        (
            "live no row",
            edited(live, |v| drop(v["data"]["data"].take())),
        ),
    ] {
        let mut d = Driver::new(&[book_sub(BTC)]);
        d.feed("stats_snapshot");
        assert_eq!(
            d.feed_json(&variant),
            [status(BTC, TradingStatus::Halted)],
            "{what}"
        );
        assert_eq!(d.counts().unreadable_rows, 1, "{what}");
        assert_eq!(d.counts().spec_mismatches, 0, "{what}");
        // The book is not judged by it: it is taken as before.
        assert_eq!(d.feed("depth_snapshot").len(), 8, "{what}");
        assert_eq!(
            d.feed(snap),
            [status(BTC, TradingStatus::Trading)],
            "{what}"
        );
    }
    // A change the pages reserve is read as halted, and counted.
    let mut d = Driver::new(&[book_sub(BTC)]);
    d.feed("stats_snapshot");
    let halt = edited(live, |v| v["data"]["data"]["change"] = json!("halt"));
    assert_eq!(d.feed_json(&halt), [status(BTC, TradingStatus::Halted)]);
    assert_eq!(d.counts().unknown_changes, 1);
}

// ---------------------------------------------------------------- errors

#[test]
fn a_refused_channel_reports_its_subscriptions_refused_and_asks_nothing() {
    let mut d = Driver::new(&[sub(BTC, Feed::Trades), book_sub(BTC)]);
    d.take_fx();
    d.feed("trades_snapshot");
    assert_eq!(
        d.feed("error_invalid_subscription"),
        [refused(BTC, Feed::Trades)]
    );
    assert_eq!(d.counts().refusals, 1);
    assert!(d.sent().is_empty(), "nothing is retried (decision 0042)");
    // Its frames are no longer held.
    assert_eq!(d.feed("trade_119_0"), []);
    assert_eq!(d.counts().unheld_frames, 1);
    // A second error on it names a channel no longer held.
    assert_eq!(d.feed("error_invalid_subscription"), []);
    assert_eq!(d.counts().unheld_errors, 1);
    // Removing the refused subscription sends nothing; adding it again asks for it again.
    d.subscribe(&[], &[sub(BTC, Feed::Trades)]);
    assert!(d.sent().is_empty());
    d.subscribe(&[sub(BTC, Feed::Trades)], &[]);
    assert_eq!(d.sent(), [wire("Subscribe", &[trades(BTC_ID)])]);
}

#[test]
fn a_refused_status_channel_halts_the_market() {
    for code in [
        "AUTH_REQUIRED",
        "SUBSCRIPTION_LIMIT",
        "INVALID_SUBSCRIPTION",
        "FORBIDDEN",
        "RFQ_DISABLED",
    ] {
        let mut d = Driver::new(&[book_sub(BTC), sub(BTC, Feed::Mark), sub(BTC, Feed::Funding)]);
        d.feed("instrument_snapshot");
        d.feed("stats_snapshot");
        let error = edited("error_invalid_subscription", |v| {
            v["code"] = json!(code);
            v["channel"] = json!(stats(BTC_ID));
        });
        assert_eq!(
            d.feed_json(&error),
            [
                refused(BTC, Feed::Mark),
                refused(BTC, Feed::Funding),
                status(BTC, TradingStatus::Halted)
            ],
            "{code}"
        );
        // The book stays.
        assert_eq!(d.feed("depth_snapshot").len(), 8, "{code}");
    }
    // The instrument channel carries no feed: refused, it halts the market alone.
    let mut d = Driver::new(&[book_sub(BTC)]);
    let error = edited("error_invalid_subscription", |v| {
        v["channel"] = json!(instrument(BTC_ID));
    });
    assert_eq!(d.feed_json(&error), [status(BTC, TradingStatus::Halted)]);
    // And a new subscription on the market asks for both status channels again.
    d.take_fx();
    d.subscribe(&[touch_sub(BTC)], &[]);
    assert_eq!(
        d.sent(),
        [wire("Subscribe", &[bbo(BTC_ID), instrument(BTC_ID)])]
    );
}

#[test]
fn errors_naming_no_channel_or_an_unlisted_code_are_counted() {
    let mut d = Driver::new(&[book_sub(BTC), sub(BTC, Feed::Trades)]);
    d.take_fx();
    assert_eq!(d.feed("error_invalid_message"), []);
    assert_eq!(d.counts().connection_errors, 1);
    assert_eq!(d.feed("unlisted_type"), []);
    assert_eq!(d.counts().unknown_frames, 1);
    assert_eq!(d.feed("pong"), []);
    assert_eq!(d.counts().pongs, 1);
    // SNAPSHOT_UNAVAILABLE on trades: the feed waits for its snapshot.
    d.feed("trades_snapshot");
    let trades_unavailable = edited("error_snapshot_unavailable", |v| {
        v["channel"] = json!(trades(BTC_ID))
    });
    assert_eq!(d.feed_json(&trades_unavailable), [gap(BTC, Feed::Trades)]);
    assert_eq!(d.feed_json(&trades_unavailable), []);
    assert_eq!(d.feed("trade_119_0"), []);
    // On a status channel, it changes nothing.
    let stats_unavailable = edited("error_snapshot_unavailable", |v| {
        v["channel"] = json!(stats(BTC_ID))
    });
    assert_eq!(d.feed_json(&stats_unavailable), []);
    assert_eq!(d.counts().snapshots_unavailable, 3);
    assert!(d.sent().is_empty());
    // An error about a market never asked for on this connection, or naming no channel the
    // codec asks for, answers no request it sent (decision 0042).
    for bad in [
        edited("error_invalid_subscription", |v| {
            v["channel"] = json!(trades(ETH_ID))
        }),
        edited("error_invalid_subscription", |v| {
            v["channel"] = json!("trades:*")
        }),
        edited("error_invalid_subscription", |v| drop(v["code"].take())),
        edited("error_invalid_subscription", |v| v["channel"] = json!(5)),
    ] {
        assert!(d.try_text(&bad.to_string()).is_err(), "{bad}");
    }
    // WS, Errors: "a connection-wide failure has no `channel` key". A `null` one is neither
    // that nor a per-channel failure's channel string: refused, changing nothing.
    let counts = d.counts();
    let null = edited("error_invalid_subscription", |v| v["channel"] = Value::Null);
    assert_eq!(
        d.try_text(&null.to_string()),
        Err(DecodeError::Malformed("channel"))
    );
    assert_eq!(d.counts(), counts);
}

#[test]
fn an_error_for_a_market_let_go_is_counted_and_one_never_asked_for_refused() {
    let mut d = Driver::new(&[book_sub(BTC), book_sub(ETH)]);
    d.subscribe(&[], &[book_sub(ETH)]);
    d.take_fx();
    let counts = d.counts();
    // Answers in flight to requests the codec sent for ETH before it let ETH go.
    for (code, channel) in [
        ("INVALID_SUBSCRIPTION", depth(ETH_ID)),
        ("SNAPSHOT_UNAVAILABLE", depth(ETH_ID)),
        ("SOMETHING_NEW", stats(ETH_ID)),
        ("SUBSCRIPTION_LIMIT", instrument(ETH_ID)),
    ] {
        let error = edited("error_invalid_subscription", |v| {
            v["code"] = json!(code);
            v["channel"] = json!(channel);
        });
        assert_eq!(d.feed_json(&error), [], "{code} {channel}");
    }
    let after = d.counts();
    assert_eq!(after.unheld_errors, counts.unheld_errors + 4);
    assert_eq!(
        (
            after.refusals,
            after.snapshots_unavailable,
            after.unknown_errors
        ),
        (0, 0, 0)
    );
    assert!(d.sent().is_empty());
    // DOGE was never asked for on this connection: an error about it answers nothing the codec
    // sent (decision 0042).
    let never = edited("error_invalid_subscription", |v| {
        v["channel"] = json!(depth(DOGE_ID))
    });
    let counts = d.counts();
    assert!(d.try_text(&never.to_string()).is_err());
    assert_eq!(d.counts(), counts);
    // A codec of a later epoch has asked for nothing yet.
    let mut fresh = Driver::new(&[]);
    let eth = edited("error_invalid_subscription", |v| {
        v["channel"] = json!(depth(ETH_ID))
    });
    assert!(fresh.try_text(&eth.to_string()).is_err());
}

#[test]
fn a_refusal_that_leaves_a_market_nothing_lets_its_status_channels_go() {
    let mut d = Driver::new(&[sub(BTC, Feed::Trades)]);
    d.feed("instrument_snapshot");
    assert_eq!(
        d.feed("stats_snapshot"),
        [status(BTC, TradingStatus::Trading)]
    );
    d.take_fx();
    // Its one subscription refused: nothing more is reported of the market, its status
    // included, and its status channels are let go.
    assert_eq!(
        d.feed("error_invalid_subscription"),
        [refused(BTC, Feed::Trades)]
    );
    assert_eq!(
        d.sent(),
        [wire("Unsubscribe", &[stats(BTC_ID), instrument(BTC_ID)])]
    );
    let unheld = d.counts().unheld_frames;
    assert_eq!(d.feed("stats_quiet"), []);
    assert_eq!(d.feed("instrument_delisting"), []);
    assert_eq!(d.counts().unheld_frames, unheld + 2);
    // An error in flight on its channels answers a request the codec sent: counted.
    let unheld = d.counts().unheld_errors;
    assert_eq!(d.feed("error_invalid_subscription"), []);
    assert_eq!(d.counts().unheld_errors, unheld + 1);
    // Removing the refused subscription sends nothing; adding it again asks for every channel.
    d.subscribe(&[], &[sub(BTC, Feed::Trades)]);
    assert!(d.sent().is_empty());
    d.subscribe(&[sub(BTC, Feed::Trades)], &[]);
    assert_eq!(
        d.sent(),
        [wire(
            "Subscribe",
            &[trades(BTC_ID), stats(BTC_ID), instrument(BTC_ID)]
        )]
    );
    // A refused status channel that carried the market's one subscription: the other goes.
    let mut d = Driver::new(&[sub(BTC, Feed::Mark)]);
    d.take_fx();
    let error = edited("error_invalid_subscription", |v| {
        v["channel"] = json!(stats(BTC_ID))
    });
    assert_eq!(d.feed_json(&error), [refused(BTC, Feed::Mark)]);
    assert_eq!(d.sent(), [wire("Unsubscribe", &[instrument(BTC_ID)])]);
    assert_eq!(d.feed("instrument_delisting"), []);
    // A market that keeps a subscription keeps its status channels.
    let mut d = Driver::new(&[sub(BTC, Feed::Trades), sub(BTC, Feed::Mark)]);
    d.take_fx();
    assert_eq!(
        d.feed("error_invalid_subscription"),
        [refused(BTC, Feed::Trades)]
    );
    assert!(d.sent().is_empty());
    assert_eq!(
        d.feed("instrument_delisting"),
        [status(BTC, TradingStatus::Delisted)]
    );
}

#[test]
fn a_binary_frame_is_refused() {
    let mut d = Driver::new(&[book_sub(BTC)]);
    let caps = Monaco.caps(&config()).unwrap();
    let mut sink = Kept::default();
    let (codec, specs, fx) = (&mut d.codec, &d.specs, &mut d.fx);
    let result = dispatch_market_data(&caps, |scope| {
        codec.on_frame(RawFrame::Binary(b"{}"), scope, specs, &mut sink, fx)
    });
    assert_eq!(result, Err(DecodeError::Malformed("a binary frame")));
    assert!(sink.0.is_empty());
}

// ---------------------------------------------------------------- subscriptions

#[test]
fn the_codec_subscribes_each_channel_once_and_lets_it_go_with_its_last_subscription() {
    let mut d = Driver::new(&every_feed(BTC));
    let effects = d.take_fx();
    let [
        Effect::Send {
            stream,
            frame,
            rpc,
            class,
            charge,
        },
    ] = effects.as_slice()
    else {
        panic!("{effects:?}")
    };
    assert_eq!(*stream, STREAM);
    assert_eq!(*rpc, None);
    assert_eq!(*class, TrafficClass::Normal);
    assert_eq!(*charge, RateCharge::one(OpKind::Subscribe, Some(BTC)));
    let btc_all = [
        depth(BTC_ID),
        bbo(BTC_ID),
        trades(BTC_ID),
        stats(BTC_ID),
        instrument(BTC_ID),
    ];
    assert_eq!(frame.bytes(), wire("Subscribe", &btc_all).as_bytes());
    // Taken again, nothing.
    d.subscribe(&every_feed(BTC), &[]);
    assert!(d.sent().is_empty());
    // Removing one of a market never taken: nothing.
    d.subscribe(&[], &[book_sub(ETH)]);
    assert!(d.sent().is_empty());
    // Two markets in one call: one frame, charged to no single instrument.
    d.subscribe(&[book_sub(ETH), sub(DOGE, Feed::Mark)], &[]);
    let effects = d.take_fx();
    let [Effect::Send { frame, charge, .. }] = effects.as_slice() else {
        panic!("{effects:?}")
    };
    assert_eq!(*charge, RateCharge::one(OpKind::Subscribe, None));
    let expected = [
        depth(ETH_ID),
        stats(ETH_ID),
        instrument(ETH_ID),
        stats(DOGE_ID),
        instrument(DOGE_ID),
    ];
    assert_eq!(frame.bytes(), wire("Subscribe", &expected).as_bytes());
    // Removing a stats feed while others need the channel, or the book while the status does:
    // nothing is let go.
    d.subscribe(&[], &[sub(BTC, Feed::Mark), sub(BTC, Feed::Index)]);
    assert!(d.sent().is_empty());
    // Removing one never taken: nothing.
    d.subscribe(&[], &[sub(ETH, Feed::Trades)]);
    assert!(d.sent().is_empty());
    d.subscribe(&[], &[book_sub(BTC)]);
    assert_eq!(d.sent(), [wire("Unsubscribe", &[depth(BTC_ID)])]);
    // A removal and an addition in one call: the unsubscribe first.
    d.subscribe(&[book_sub(BTC)], &[touch_sub(BTC)]);
    assert_eq!(
        d.sent(),
        [
            wire("Unsubscribe", &[bbo(BTC_ID)]),
            wire("Subscribe", &[depth(BTC_ID)])
        ]
    );
    // The last subscription of a market lets its status channels go too.
    d.subscribe(&[], &[sub(DOGE, Feed::Mark)]);
    assert_eq!(
        d.sent(),
        [wire("Unsubscribe", &[stats(DOGE_ID), instrument(DOGE_ID)])]
    );
}

#[test]
fn a_subscription_the_codec_cannot_take_is_refused_with_nothing_sent() {
    let mut d = Driver::new(&[book_sub(BTC)]);
    d.take_fx();
    let other_book = sub(BTC, Feed::Book(BookId(1)));
    let other_touch = sub(BTC, Feed::Touch(TouchSourceId(1)));
    let unknown = sub(InstrumentId::new(99), Feed::Trades);
    for (bad, error) in [
        (other_book, VenueError::UnsupportedFeed(other_book)),
        (other_touch, VenueError::UnsupportedFeed(other_touch)),
        (unknown, VenueError::UnknownInstrument(unknown.inst)),
    ] {
        let mut fx = Effects::new();
        let result = d
            .codec
            .subscribe(&[touch_sub(ETH), bad], &[], &d.specs, &mut fx);
        assert_eq!(result, Err(error));
        assert!(fx.is_empty());
        let result = d
            .codec
            .subscribe(&[], &[book_sub(BTC), bad], &d.specs, &mut fx);
        assert_eq!(result, Err(error));
        assert!(fx.is_empty());
    }
    // Nothing changed: ETH's touch was not taken, BTC's book was not let go.
    assert_eq!(d.feed("depth_snapshot").len(), 8);
    // An instrument whose native id is no pair UUID cannot be asked for.
    let mut specs = d.specs.clone();
    for native in [
        None,
        Some(VenueNativeId::Text("BTC/USDC".into())),
        Some(VenueNativeId::Number(1)),
    ] {
        let mut spec = specs.get(ETH).unwrap().clone();
        spec.native_id = native;
        specs.insert(spec);
        let mut fx = Effects::new();
        assert_eq!(
            d.codec.subscribe(&[book_sub(ETH)], &[], &specs, &mut fx),
            Err(VenueError::UnknownInstrument(ETH))
        );
        assert!(fx.is_empty());
    }
}

#[test]
fn a_codec_under_a_configuration_the_factory_refuses_takes_nothing() {
    let mut cfg = VenueConfig::new();
    for (key, value) in CONFIG {
        if key != KEY_WS_URL {
            cfg.insert(key, value);
        }
    }
    let mut codec = MonacoMd::new(STREAM, &cfg);
    let mut fx = Effects::new();
    assert_eq!(
        codec.subscribe(&[book_sub(BTC)], &[], &specs(), &mut fx),
        Err(VenueError::Config(ConfigError::Missing(KEY_WS_URL)))
    );
    assert!(fx.is_empty());
}

#[test]
fn a_frame_names_at_most_1024_channels() {
    let specs = many_specs(400);
    let mut codec = MonacoMd::new(STREAM, &config());
    let mut fx = Effects::new();
    let subs: Vec<_> = specs.iter().map(|s| book_sub(s.id)).collect();
    codec.subscribe(&subs, &[], &specs, &mut fx).unwrap();
    let counts: Vec<usize> = fx
        .take()
        .into_iter()
        .map(|e| match e {
            Effect::Send { frame, .. } => {
                let v: Value = serde_json::from_slice(frame.bytes()).unwrap();
                assert_eq!(v["type"], "Subscribe");
                v["channels"].as_array().unwrap().len()
            }
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(counts, [1_024, 176]);
}

// ---------------------------------------------------------------- the rest of the codec

#[test]
fn the_codec_pings_every_ten_seconds_and_asks_nothing_else() {
    let mut codec = MonacoMd::new(STREAM, &config());
    assert_eq!(
        codec.keepalive(),
        Some(Keepalive {
            interval: Duration::from_secs(10),
            kind: KeepaliveKind::Frame(WireSlice::plain(br#"{"type":"Ping"}"#.to_vec())),
            charge: RateCharge::one(OpKind::Control, None),
        })
    );
    let mut fx = Effects::new();
    codec.on_open(&mut fx);
    assert!(fx.is_empty());
    let specs = specs();
    let caps = Monaco.caps(&config()).unwrap();
    let mut sink = Kept::default();
    let answered = dispatch_market_data(&caps, |scope| {
        codec.on_http(
            HttpTag(1),
            Err(HttpFailure::NotSent),
            scope,
            &specs,
            &mut sink,
            &mut fx,
        )
    });
    assert!(answered.is_err());
    codec.on_timer(TimerTag(1), MonoNs(1), WallNs(1), &mut sink, &mut fx);
    assert!(sink.0.is_empty());
    assert!(fx.is_empty());
    let text = frame("depth_snapshot");
    assert_eq!(
        codec.redact_inbound(Inbound::Frame(RawFrame::Text(&text))),
        InboundSpans::NONE
    );
}

#[test]
fn units_are_the_specs() {
    // A guard on the helpers the tests read prices and sizes with.
    assert_eq!(btc_px("64250.5"), fbc_core::Ticks(6_425_050));
    assert_eq!(btc_qty("0.01"), Lots::new(1_000).unwrap());
}
