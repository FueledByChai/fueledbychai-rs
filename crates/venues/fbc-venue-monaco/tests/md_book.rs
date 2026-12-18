//! FBC-e25h's done line, the book half: Monaco's `depth` channel kept as its pages say, through
//! an `fbc-book` book built from the codec's events. A book equals each snapshot that follows; a
//! frame whose `prev_book_seq` overlaps the held `book_seq` is applied and an older one ignored;
//! a lost frame gaps that book alone, which the codec unsubscribes and subscribes again, and the
//! next snapshot recovers it; an incomplete side's levels beyond its deepest are never shown as
//! known; and a malformed frame changes nothing.

mod common;

use common::*;
use fbc_book::BookState;
use fbc_core::{
    BookSide, DecodeError, Effect, ExchNs, ExchTsKind, MdEvent, OpKind, RateCharge, Ticks,
};
use fbc_venue_monaco::BOOK_DEPTH;
use serde_json::{Value, json};

use BookSide::{Ask, Bid};

/// One side's levels, best first, as (price, size in lots).
type Side = Vec<(Ticks, i64)>;

/// BTC's book as `fbc-book` holds it: each side best first, as (price, size) text pairs.
fn shown(d: &Driver) -> (Side, Side) {
    let top = d.book(BTC).top(usize::MAX).unwrap();
    let side = |lvls: Vec<fbc_core::Lvl>| lvls.into_iter().map(|l| (l.px, l.qty.get())).collect();
    (side(top.bids), side(top.asks))
}

/// Levels as (price, size) text pairs, best first, in BTC's units.
fn levels(pairs: &[(&str, &str)]) -> Side {
    pairs
        .iter()
        .map(|(p, q)| (btc_px(p), btc_qty(q).get()))
        .collect()
}

/// The book `snapshot` (a Snapshot frame) states, each side best first.
fn stated(snapshot: &Value) -> (Side, Side) {
    let side = |key: &str| -> Side {
        snapshot["data"][key]
            .as_array()
            .unwrap()
            .iter()
            .map(|l| {
                let (p, q) = (
                    l["price"].as_str().unwrap(),
                    l["quantity"].as_str().unwrap(),
                );
                (btc_px(p), btc_qty(q).get())
            })
            .collect()
    };
    (side("bids"), side("asks"))
}

fn btc_book() -> Driver {
    let mut d = Driver::new(&[book_sub(BTC), book_sub(ETH)]);
    d.take_fx();
    d
}

#[test]
fn a_snapshot_builds_the_book_and_every_later_one_replaces_it() {
    let mut d = btc_book();
    let events = d.feed("depth_snapshot");
    assert_eq!(
        events.first(),
        Some(&MdEvent::BookSnapshotBegin {
            inst: BTC,
            book: BOOK_DEPTH,
            epoch: 1
        })
    );
    assert_eq!(
        events.last(),
        Some(&MdEvent::BookSnapshotEnd {
            inst: BTC,
            book: BOOK_DEPTH
        })
    );
    assert!(d.valid(BTC));
    assert_eq!(shown(&d), stated(&json("depth_snapshot")));
    d.feed("depth_101");
    // A Snapshot mid-stream, with no gap before it, replaces the book whole: a level the first
    // book held and the second does not is gone.
    let events = d.feed("depth_snapshot_2");
    assert!(matches!(
        events.first(),
        Some(MdEvent::BookSnapshotBegin { epoch: 2, .. })
    ));
    assert_eq!(shown(&d), stated(&json("depth_snapshot_2")));
    assert_eq!(d.state(BTC), BookState::Valid { epoch: 2 });
    // And the next frame in sequence follows the snapshot's `book_seq`.
    d.feed("depth_121");
    assert_eq!(
        shown(&d),
        (
            levels(&[("64250", "0.2"), ("64249", "1"), ("64248.75", "0.6")]),
            levels(&[("64253", "1.5")])
        )
    );
    // The first snapshot again replaces it, though its `book_seq` is older: a snapshot is the
    // book as the venue holds it.
    d.feed("depth_snapshot");
    assert_eq!(shown(&d), stated(&json("depth_snapshot")));
}

#[test]
fn a_frame_in_sequence_or_overlapping_is_applied_and_an_older_one_ignored() {
    let mut d = btc_book();
    d.feed("depth_snapshot");
    let events = d.try_text(&frame("depth_101")).unwrap();
    assert_eq!(
        events.iter().map(|(_, e)| *e).collect::<Vec<_>>(),
        [level(Bid, "64250.5", "0"), level(Ask, "64251", "0.45")]
    );
    // Each level carries the frame's time and its `book_seq`.
    for (meta, _) in &events {
        assert_eq!(meta.exch_ts, Some(ExchNs(1_760_013_296_900_000_000)));
        assert_eq!(meta.exch_ts_kind, ExchTsKind::MatchingEngine);
        assert_eq!(meta.venue_seq, Some(101));
    }
    assert_eq!(
        shown(&d),
        (
            levels(&[("64250", "1.25"), ("64249.5", "0.75")]),
            levels(&[("64251", "0.45"), ("64251.5", "0.8"), ("64252", "2")])
        )
    );
    // `prev_book_seq` 100 is at or below the 101 held: applied, and 103 held.
    assert_eq!(
        d.feed("depth_overlap"),
        [level(Bid, "64249.5", "1.5"), level(Ask, "64252", "0")]
    );
    // `book_seq` 102 is at or below the 103 held: ignored, the book as it was.
    let before = shown(&d);
    assert_eq!(d.feed("depth_old"), []);
    assert_eq!(d.feed("depth_101"), []);
    assert_eq!(shown(&d), before);
    assert_eq!(d.counts().old_depth, 2);
    assert!(d.sent().is_empty(), "nothing is asked for in sequence");
}

#[test]
fn a_lost_frame_gaps_its_book_alone_until_the_next_snapshot() {
    let mut d = btc_book();
    d.feed("depth_snapshot");
    d.feed("depth_snapshot_eth");
    d.feed("depth_101");
    d.feed("depth_overlap");
    let eth_before = d.book(ETH).canonical_bytes();
    // `prev_book_seq` 105 is above the 103 held: one gap, on BTC's book alone.
    let events = d.try_text(&frame("depth_lost")).unwrap();
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].1, book_gap(BTC));
    assert_eq!(events[0].0.venue_seq, Some(110));
    assert_eq!(d.state(BTC), BookState::Gapped);
    assert!(d.valid(ETH));
    assert_eq!(d.book(ETH).canonical_bytes(), eth_before);
    assert_eq!(d.counts().depth_gaps, 1);
    // The codec unsubscribes and subscribes the channel again, each charged to BTC, then waits
    // for its snapshot for the configured wait.
    let effects = d.take_fx();
    let channel = vec![depth(BTC_ID)];
    let frames: Vec<_> = effects
        .iter()
        .filter_map(|e| match e {
            Effect::Send {
                frame, rpc, charge, ..
            } => {
                assert_eq!(*rpc, None);
                assert_eq!(*charge, RateCharge::one(OpKind::Subscribe, Some(BTC)));
                Some(String::from_utf8(frame.bytes().to_vec()).unwrap())
            }
            Effect::Timer { after, .. } => {
                assert_eq!(*after, RESUBSCRIBE_WAIT);
                None
            }
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(effects.len(), 3);
    assert!(matches!(effects[2], Effect::Timer { .. }));
    assert_eq!(
        frames,
        [wire("Unsubscribe", &channel), wire("Subscribe", &channel)]
    );
    assert_eq!(d.counts().resubscribes, 1);
    assert_eq!(d.codec.book_copy(BTC), None);
    // Until the snapshot, live frames change nothing and push nothing, and ETH's go on.
    assert_eq!(d.feed("depth_121"), []);
    assert_eq!(d.feed("depth_lost"), []);
    assert_eq!(d.counts().depth_without_book, 2);
    assert_eq!(d.feed("depth_eth_51").len(), 1);
    // The acks push nothing.
    assert_eq!(d.feed("unsubscribed"), []);
    assert_eq!(d.feed("subscribed"), []);
    assert_eq!(d.counts().acks, 2);
    // The snapshot after the resubscribe recovers the book.
    d.feed("depth_snapshot_2");
    assert_eq!(d.state(BTC), BookState::Valid { epoch: 2 });
    assert_eq!(shown(&d), stated(&json("depth_snapshot_2")));
    assert_eq!(d.feed("depth_121").len(), 1);
    assert!(d.sent().is_empty());
}

#[test]
fn an_incomplete_sides_unknown_levels_are_never_shown_known() {
    let mut d = btc_book();
    d.feed("depth_snapshot_incomplete");
    // Beyond the deepest bid (64249.5) and the deepest ask (64251) nothing is known.
    let book = d.book(BTC);
    assert_eq!(book.level(Bid, btc_px("64249")), Ok(None));
    assert_eq!(book.level(Ask, btc_px("64251.5")), Ok(None));
    // A live level beyond either is dropped; one inside is applied.
    assert_eq!(d.feed("depth_beyond"), [level(Bid, "64249.75", "0.5")]);
    assert_eq!(d.counts().beyond_bound, 2);
    let book = d.book(BTC);
    assert_eq!(book.level(Bid, btc_px("64249")), Ok(None));
    assert_eq!(book.level(Ask, btc_px("64251.5")), Ok(None));
    assert_eq!(
        book.level(Bid, btc_px("64249.75")),
        Ok(Some(btc_qty("0.5")))
    );
    assert_eq!(
        shown(&d),
        (
            levels(&[("64250", "1"), ("64249.75", "0.5"), ("64249.5", "2")]),
            levels(&[("64251", "1")])
        )
    );
    d.take_fx();
    // A frame that would leave the incomplete bid side with no level gaps the book rather than
    // showing it with no bid, and resubscribes it.
    assert_eq!(d.feed("depth_empties"), [book_gap(BTC)]);
    assert_eq!(d.counts().emptied_sides, 1);
    assert_eq!(d.state(BTC), BookState::Gapped);
    let (frames, timers) = d.sent_and_timers();
    assert_eq!(frames, again(depth(BTC_ID)));
    assert_eq!(timers.len(), 1);
}

#[test]
fn a_crossed_frame_in_sequence_is_taken_as_a_lost_one() {
    let mut d = btc_book();
    d.feed("depth_snapshot_2");
    d.feed("depth_121");
    d.take_fx();
    // A bid at the best ask: the book the frame would leave is no book Monaco keeps, so the one
    // held is no longer the venue's. It is gapped and resubscribed, never kept as valid.
    assert_eq!(d.feed("depth_crossed"), [book_gap(BTC)]);
    assert_eq!(d.counts().crossed_depth, 1);
    assert_eq!(d.state(BTC), BookState::Gapped);
    assert_eq!(d.codec.book_copy(BTC), None);
    let (frames, timers) = d.sent_and_timers();
    assert_eq!(frames, again(depth(BTC_ID)));
    assert_eq!(timers.len(), 1);
    assert_eq!(d.counts().resubscribes, 1);
    // Its snapshot recovers it.
    d.feed("depth_snapshot_2");
    assert!(d.valid(BTC));
}

/// A live frame of BTC's book in sequence after `depth_snapshot_incomplete` (`book_seq` 200).
fn after_incomplete(bids: Value, asks: Value) -> Value {
    let mut v = json("depth_empties");
    v["data"]["book_seq"] = json!(201);
    v["data"]["prev_book_seq"] = json!(200);
    v["data"]["bids"] = bids;
    v["data"]["asks"] = asks;
    v
}

#[test]
fn an_incomplete_ask_side_emptied_gaps_the_book_and_resubscribes_it() {
    let mut d = btc_book();
    d.feed("depth_snapshot_incomplete");
    let empties = after_incomplete(
        json!([]),
        json!([{"price": "64251", "quantity": "0", "order_count": 0}]),
    );
    assert_eq!(d.feed_json(&empties), [book_gap(BTC)]);
    assert_eq!(d.counts().emptied_sides, 1);
    assert_eq!(d.state(BTC), BookState::Gapped);
    let (frames, timers) = d.sent_and_timers();
    assert_eq!(frames, again(depth(BTC_ID)));
    assert_eq!(timers.len(), 1);
}

#[test]
fn a_live_level_at_an_incomplete_sides_deepest_price_is_applied() {
    let mut d = btc_book();
    d.feed("depth_snapshot_incomplete");
    // The deepest bid is 64249.5 and the deepest ask 64251: a level at either is known.
    let at = after_incomplete(
        json!([{"price": "64249.5", "quantity": "3", "order_count": 3}]),
        json!([{"price": "64251", "quantity": "0.3", "order_count": 1}]),
    );
    assert_eq!(
        d.feed_json(&at),
        [level(Bid, "64249.5", "3"), level(Ask, "64251", "0.3")]
    );
    assert_eq!(d.counts().beyond_bound, 0);
    assert_eq!(
        shown(&d),
        (
            levels(&[("64250", "1"), ("64249.5", "3")]),
            levels(&[("64251", "0.3")])
        )
    );
}

#[test]
fn a_live_frame_may_change_more_than_1000_levels_of_a_side() {
    let mut d = btc_book();
    d.feed("depth_snapshot_2");
    // The 1,000-level cap is a snapshot's [MKT]; a live frame lists every level that changed.
    let many: Vec<Value> = (0..1_001)
        .map(|i| json!({"price": format!("{}", 60_000 + i), "quantity": "1", "order_count": 1}))
        .collect();
    let mut frame = json("depth_121");
    frame["data"]["bids"] = json!(many);
    assert_eq!(d.feed_json(&frame).len(), 1_001);
    assert!(d.valid(BTC));
    assert_eq!(d.book(BTC).top(usize::MAX).unwrap().bids.len(), 1_003);
}

/// A live frame of BTC's book at `seq` naming `prev`, changing BTC's 64250 bid.
fn depth_at(seq: u64, prev: u64) -> Value {
    let mut v = json("depth_121");
    v["data"]["book_seq"] = json!(seq);
    v["data"]["prev_book_seq"] = json!(prev);
    v
}

#[test]
fn a_resubscribe_no_snapshot_answers_in_time_asks_for_one_reconnect() {
    let mut d = btc_book();
    d.feed("depth_snapshot_2");
    d.feed("depth_snapshot_eth");
    // A frame lost: resubscribed, and a timer of the configured wait armed.
    assert_eq!(d.feed_json(&depth_at(130, 125)), [book_gap(BTC)]);
    let (frames, timers) = d.sent_and_timers();
    assert_eq!(frames, again(depth(BTC_ID)));
    let [(answered, wait)] = timers[..] else {
        panic!("{timers:?}")
    };
    assert_eq!(wait, RESUBSCRIBE_WAIT);
    // Its snapshot came in time: the timer does nothing.
    d.feed("depth_snapshot_2");
    assert_eq!(d.fire(answered), []);
    assert!(d.take_fx().is_empty());
    // Answered by `SNAPSHOT_UNAVAILABLE`: the subscription stands and waits for its snapshot
    // [WS], so nothing is asked.
    assert_eq!(d.feed_json(&depth_at(130, 125)), [book_gap(BTC)]);
    let (_, timers) = d.sent_and_timers();
    let [(unavailable, _)] = timers[..] else {
        panic!("{timers:?}")
    };
    assert_eq!(d.feed("error_snapshot_unavailable"), []);
    assert_eq!(d.fire(unavailable), []);
    assert!(d.take_fx().is_empty());
    // A refused snapshot answers nothing, and neither does a live frame.
    d.feed("depth_snapshot_2");
    assert_eq!(d.feed_json(&depth_at(130, 125)), [book_gap(BTC)]);
    let (_, timers) = d.sent_and_timers();
    let [(unanswered, _)] = timers[..] else {
        panic!("{timers:?}")
    };
    let mut refused = json("depth_snapshot_2");
    refused["data"]["bids"][0]["price"] = json!("64249.001");
    assert!(d.try_text(&refused.to_string()).is_err());
    assert_eq!(d.feed_json(&depth_at(140, 130)), []);
    assert_eq!(d.counts().reconnects, 0);
    assert_eq!(d.fire(unanswered), []);
    let effects = d.take_fx();
    assert!(
        matches!(effects[..], [Effect::Reconnect { stream: STREAM, .. }]),
        "{effects:?}"
    );
    assert_eq!(d.counts().reconnects, 1);
    // ETH's book lost too and never answered: the reconnect is already asked for.
    let mut eth_lost = json("depth_eth_51");
    eth_lost["data"]["book_seq"] = json!(70);
    eth_lost["data"]["prev_book_seq"] = json!(65);
    assert_eq!(d.feed_json(&eth_lost), [book_gap(ETH)]);
    let (_, timers) = d.sent_and_timers();
    let [(eth, _)] = timers[..] else {
        panic!("{timers:?}")
    };
    assert_eq!(d.fire(eth), []);
    assert!(d.take_fx().is_empty());
    assert_eq!(d.counts().reconnects, 1);
}

#[test]
fn a_resubscribe_of_a_book_let_go_asks_nothing_when_its_timer_fires() {
    let mut d = btc_book();
    d.feed("depth_snapshot_2");
    assert_eq!(d.feed_json(&depth_at(130, 125)), [book_gap(BTC)]);
    let (_, timers) = d.sent_and_timers();
    let [(tag, _)] = timers[..] else {
        panic!("{timers:?}")
    };
    d.subscribe(&[], &[book_sub(BTC)]);
    d.take_fx();
    assert_eq!(d.fire(tag), []);
    assert!(d.take_fx().is_empty());
    // Taken again before the timer fires, the book waits for the snapshot its own subscribe
    // asks for, which no timer of the codec's watches.
    let mut d = btc_book();
    d.feed("depth_snapshot_2");
    assert_eq!(d.feed_json(&depth_at(130, 125)), [book_gap(BTC)]);
    let (_, timers) = d.sent_and_timers();
    let [(tag, _)] = timers[..] else {
        panic!("{timers:?}")
    };
    d.subscribe(&[], &[book_sub(BTC)]);
    d.subscribe(&[book_sub(BTC)], &[]);
    d.take_fx();
    assert_eq!(d.fire(tag), []);
    assert!(d.take_fx().is_empty());
}

#[test]
fn a_complete_side_may_empty() {
    let mut d = btc_book();
    d.feed("depth_snapshot_2");
    // Removing BTC's every ask on a complete side leaves a book with no ask.
    let mut empties = json("depth_121");
    empties["data"]["bids"] = json!([]);
    empties["data"]["asks"] = json!([{"price": "64253", "quantity": "0", "order_count": 0}]);
    assert_eq!(d.feed_json(&empties), [level(Ask, "64253", "0")]);
    assert_eq!(d.book(BTC).touch().unwrap().ask, None);
}

#[test]
fn a_stale_frame_is_applied_and_counted() {
    let mut d = btc_book();
    d.feed("depth_snapshot_2");
    d.feed("depth_121");
    assert_eq!(d.feed("depth_stale"), [level(Ask, "64253.5", "0.1")]);
    assert_eq!(d.counts().stale_frames, 1);
    assert!(d.valid(BTC));
}

#[test]
fn a_live_frame_without_its_time_or_staleness_is_refused() {
    // MKT, Depth: a live frame's `timestamp_ms` is an integer and its `stale` a boolean, each on
    // every frame and neither `null`. Absent or `null`, each refuses the frame, which changes
    // nothing: no time is made up and no frame is taken as fresh that does not say so.
    let mut variants = vec![("no timestamp_ms", json("depth_no_time"))];
    for key in ["timestamp_ms", "stale"] {
        let mut absent = json("depth_stale");
        absent["data"].as_object_mut().unwrap().remove(key);
        variants.push((key, absent));
        let mut null = json("depth_stale");
        null["data"][key] = Value::Null;
        variants.push((key, null));
    }
    for (what, variant) in variants {
        let mut d = btc_book();
        d.feed("depth_snapshot_2");
        d.feed("depth_121");
        let before = d.book(BTC).canonical_bytes();
        let counts = d.counts();
        assert_eq!(
            d.try_text(&variant.to_string()).unwrap_err(),
            DecodeError::Malformed(if what == "stale" {
                "stale"
            } else {
                "timestamp_ms"
            }),
            "{what} {variant}"
        );
        assert_eq!(d.book(BTC).canonical_bytes(), before, "{what}");
        assert_eq!(d.counts(), counts, "{what}");
        // The `book_seq` held is 121 still: the frame in sequence after it is taken, its time
        // the venue's.
        let events = d.try_text(&frame("depth_stale")).unwrap();
        assert_eq!(events.len(), 1, "{what}");
        assert!(events[0].0.exch_ts.is_some(), "{what}");
    }
}

/// Variants of `depth_121`, and frames in sequence after it, each malformed.
fn malformed_live() -> Vec<(&'static str, Value)> {
    let base = json("depth_121");
    let edit = |f: &dyn Fn(&mut Value)| {
        let mut v = base.clone();
        f(&mut v);
        v
    };
    vec![
        ("off tick", json("depth_off_tick")),
        (
            "no book_seq",
            edit(&|v| drop(v["data"].as_object_mut().unwrap().remove("book_seq"))),
        ),
        (
            "no prev",
            edit(&|v| drop(v["data"].as_object_mut().unwrap().remove("prev_book_seq"))),
        ),
        (
            "seq as text",
            edit(&|v| v["data"]["book_seq"] = json!("121")),
        ),
        ("negative seq", edit(&|v| v["data"]["book_seq"] = json!(-1))),
        (
            "seq too large",
            edit(&|v| v["data"]["book_seq"] = json!(1e20)),
        ),
        (
            "time as text",
            edit(&|v| v["data"]["timestamp_ms"] = json!("1")),
        ),
        (
            "time too large",
            edit(&|v| v["data"]["timestamp_ms"] = json!(u64::MAX)),
        ),
        (
            "stale as text",
            edit(&|v| v["data"]["stale"] = json!("false")),
        ),
        (
            "negative size",
            edit(&|v| v["data"]["bids"][0]["quantity"] = json!("-0.2")),
        ),
        (
            "size off step",
            edit(&|v| v["data"]["bids"][0]["quantity"] = json!("0.000001")),
        ),
        (
            "size as number",
            edit(&|v| v["data"]["bids"][0]["quantity"] = json!(0.2)),
        ),
        (
            "zero price",
            edit(&|v| v["data"]["bids"][0]["price"] = json!("0")),
        ),
        (
            "price exponent",
            edit(&|v| v["data"]["bids"][0]["price"] = json!("6.425e4")),
        ),
        (
            "no price",
            edit(&|v| {
                drop(
                    v["data"]["bids"][0]
                        .as_object_mut()
                        .unwrap()
                        .remove("price"),
                )
            }),
        ),
        (
            "level not object",
            edit(&|v| v["data"]["bids"][0] = json!(["64250", "0.2"])),
        ),
        ("bids not list", edit(&|v| v["data"]["bids"] = json!({}))),
        (
            "no asks",
            edit(&|v| drop(v["data"].as_object_mut().unwrap().remove("asks"))),
        ),
        (
            "a price twice",
            edit(&|v| {
                v["data"]["bids"] = json!([
                    {"price": "64250", "quantity": "0.2", "order_count": 1},
                    {"price": "64250", "quantity": "0", "order_count": 0},
                ])
            }),
        ),
        (
            "other pair",
            edit(&|v| v["data"]["trading_pair_id"] = json!(ETH_ID)),
        ),
        (
            "spot mode",
            edit(&|v| v["data"]["trading_mode"] = json!("SPOT")),
        ),
        (
            "no data",
            edit(&|v| drop(v.as_object_mut().unwrap().remove("data"))),
        ),
        ("data not object", edit(&|v| v["data"] = json!([]))),
        (
            "no channel",
            edit(&|v| drop(v.as_object_mut().unwrap().remove("channel"))),
        ),
        (
            "channel not read",
            edit(&|v| v["channel"] = json!("depth:BTC/USDC:MARGIN")),
        ),
        (
            "channel mode",
            edit(&|v| v["channel"] = json!(format!("depth:{BTC_ID}:*"))),
        ),
        (
            "no type",
            edit(&|v| drop(v.as_object_mut().unwrap().remove("type"))),
        ),
        ("type not text", edit(&|v| v["type"] = json!(1))),
    ]
}

#[test]
fn a_malformed_frame_changes_nothing() {
    for (what, variant) in malformed_live() {
        let mut d = btc_book();
        d.feed("depth_snapshot_2");
        d.feed("depth_121");
        let before = d.book(BTC).canonical_bytes();
        let copy = d.codec.book_copy(BTC);
        let counts = d.counts();
        assert!(d.try_text(&variant.to_string()).is_err(), "{what}");
        assert_eq!(d.book(BTC).canonical_bytes(), before, "{what}");
        assert_eq!(d.codec.book_copy(BTC), copy, "{what}");
        assert_eq!(d.counts(), counts, "{what}");
        // The `book_seq` held is 121 still: the frame in sequence after it is taken.
        assert_eq!(d.feed("depth_stale").len(), 1, "{what}");
    }
    let mut d = btc_book();
    for bad in [
        "",
        "not json",
        "[]",
        "null",
        r#"{"type":"Event","channel":7}"#,
    ] {
        assert!(d.try_text(bad).is_err(), "{bad}");
    }
}

/// Variants of `depth_snapshot`, each malformed.
fn malformed_snapshots() -> Vec<(&'static str, Value)> {
    let base = json("depth_snapshot");
    let edit = |f: &dyn Fn(&mut Value)| {
        let mut v = base.clone();
        f(&mut v);
        v
    };
    vec![
        (
            "zero size",
            edit(&|v| v["data"]["bids"][1]["quantity"] = json!("0")),
        ),
        (
            "bids not best first",
            edit(&|v| {
                let bids = v["data"]["bids"].as_array_mut().unwrap();
                bids.swap(0, 1);
            }),
        ),
        (
            "asks not best first",
            edit(&|v| {
                let asks = v["data"]["asks"].as_array_mut().unwrap();
                asks.swap(1, 2);
            }),
        ),
        (
            "crossed",
            edit(&|v| v["data"]["bids"][0]["price"] = json!("64251")),
        ),
        (
            "no complete flag",
            edit(&|v| drop(v["data"].as_object_mut().unwrap().remove("bids_complete"))),
        ),
        (
            "flag as text",
            edit(&|v| v["data"]["asks_complete"] = json!("true")),
        ),
        (
            "an incomplete ask side with no level",
            edit(&|v| {
                v["data"]["asks"] = json!([]);
                v["data"]["asks_complete"] = json!(false);
            }),
        ),
        (
            "an incomplete bid side with no level",
            edit(&|v| {
                v["data"]["bids"] = json!([]);
                v["data"]["bids_complete"] = json!(false);
            }),
        ),
        (
            "over 1,000 levels",
            edit(&|v| {
                let many: Vec<Value> = (0..1_001)
                    .map(|i| {
                        json!({"price": format!("{}", 64_000 - i), "quantity": "1", "order_count": 1})
                    })
                    .collect();
                v["data"]["bids"] = json!(many);
            }),
        ),
        (
            "no book_seq",
            edit(&|v| drop(v["data"].as_object_mut().unwrap().remove("book_seq"))),
        ),
    ]
}

#[test]
fn a_malformed_snapshot_changes_nothing() {
    for (what, variant) in malformed_snapshots() {
        let mut d = btc_book();
        d.feed("depth_snapshot_2");
        let before = d.book(BTC).canonical_bytes();
        let counts = d.counts();
        assert!(d.try_text(&variant.to_string()).is_err(), "{what}");
        assert_eq!(d.book(BTC).canonical_bytes(), before, "{what}");
        assert_eq!(d.counts(), counts, "{what}");
        assert_eq!(d.feed("depth_121").len(), 1, "{what}");
    }
    // A snapshot with an empty complete side is a book with no order on it.
    let mut d = btc_book();
    let mut empty = json("depth_snapshot");
    empty["data"]["asks"] = json!([]);
    d.feed_json(&empty);
    assert!(d.valid(BTC));
    assert_eq!(d.book(BTC).touch().unwrap().ask, None);
}

#[test]
fn snapshot_unavailable_gaps_the_book_and_sends_nothing() {
    let mut d = btc_book();
    d.feed("depth_snapshot");
    d.feed("depth_snapshot_eth");
    assert_eq!(d.feed("error_snapshot_unavailable"), [book_gap(BTC)]);
    assert_eq!(d.counts().snapshots_unavailable, 1);
    assert!(
        d.sent().is_empty(),
        "the subscription stays: nothing is asked"
    );
    assert_eq!(d.state(BTC), BookState::Gapped);
    assert!(d.valid(ETH));
    // Again while waiting: nothing more to gap.
    assert_eq!(d.feed("error_snapshot_unavailable"), []);
    // Live frames wait for the snapshot, which heals it.
    assert_eq!(d.feed("depth_101"), []);
    d.feed("depth_snapshot_2");
    assert!(d.valid(BTC));
}

#[test]
fn frames_of_a_channel_not_held_are_passed_over() {
    // Subscribed to ETH's book alone: BTC's depth frames and its other channels are not held.
    let mut d = Driver::new(&[book_sub(ETH)]);
    assert_eq!(d.feed("depth_snapshot"), []);
    assert_eq!(d.feed("depth_101"), []);
    assert_eq!(d.feed("bbo_snapshot"), []);
    assert_eq!(d.counts().unheld_frames, 3);
    // So are ETH's bbo frames: its touch is not subscribed.
    let mut eth_bbo = json("bbo_snapshot");
    eth_bbo["channel"] = json!(bbo(ETH_ID));
    eth_bbo["data"]["trading_pair_id"] = json!(ETH_ID);
    assert_eq!(d.feed_json(&eth_bbo), []);
    assert_eq!(d.counts().unheld_frames, 4);
    // A channel named in capitals is the same channel.
    let mut upper = json("depth_snapshot_eth");
    upper["channel"] = json!(depth(&ETH_ID.to_ascii_uppercase()));
    assert_eq!(d.feed_json(&upper).len(), 4);
    assert!(d.valid(ETH));
}

#[test]
fn removing_the_book_forgets_it_and_adding_it_again_waits_for_a_snapshot() {
    let mut d = btc_book();
    d.feed("depth_snapshot");
    d.subscribe(&[], &[book_sub(BTC)]);
    assert_eq!(
        d.sent(),
        [wire(
            "Unsubscribe",
            &[depth(BTC_ID), stats(BTC_ID), instrument(BTC_ID)]
        )]
    );
    assert_eq!(d.codec.book_copy(BTC), None);
    // A frame in flight after the unsubscribe is passed over.
    assert_eq!(d.feed("depth_101"), []);
    d.subscribe(&[book_sub(BTC)], &[]);
    assert_eq!(
        d.sent(),
        [wire(
            "Subscribe",
            &[depth(BTC_ID), stats(BTC_ID), instrument(BTC_ID)]
        )]
    );
    assert_eq!(d.feed("depth_101"), []);
    assert_eq!(d.counts().depth_without_book, 1);
    let events = d.feed("depth_snapshot");
    assert!(matches!(
        events.first(),
        Some(MdEvent::BookSnapshotBegin { inst: BTC, .. })
    ));
}

#[test]
fn a_snapshot_names_no_venue_time_and_carries_its_book_seq() {
    let mut d = btc_book();
    for (meta, _) in d.try_text(&frame("depth_snapshot")).unwrap() {
        assert_eq!(meta.exch_ts, None);
        assert_eq!(meta.exch_ts_kind, ExchTsKind::Unknown);
        assert_eq!(meta.venue_seq, Some(100));
    }
}
