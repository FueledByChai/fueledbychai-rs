//! FBC-asng's done line, the book half: GRVT's `v1.book.d` stream kept as its pages say, through an
//! `fbc-book` book built from the codec's events. A book built from changes equals a snapshot of
//! the same event time; a broken link gaps that book alone, which the codec ends and asks for again
//! once its end is answered, and nothing more is read of it until its next snapshot; a repeated
//! change is ignored; a change that would cross the book is a loss; a stream that does not answer
//! brings one reconnect; and a malformed frame changes nothing.

mod common;

use common::*;
use fbc_core::{
    BookSide, DecodeError, Effect, ExchNs, ExchTsKind, MdEvent, OpKind, RateCharge, TrafficClass,
};
use fbc_venue_grvt::BOOK_DELTA;
use serde_json::{Value, json};

use BookSide::{Ask, Bid};

/// BTC's and ETH's books, each subscribed and answered.
fn books() -> Driver {
    Driver::open(&[book_sub(BTC), book_sub(ETH)])
}

/// The levels a snapshot frame states, each side best first.
fn stated(name: &str) -> (Vec<fbc_core::Lvl>, Vec<fbc_core::Lvl>) {
    let frame = json(name);
    let side = |key: &str| {
        let rows = frame["feed"][key].as_array().unwrap().iter();
        rows.map(|l| btc_lvl(l["price"].as_str().unwrap(), l["size"].as_str().unwrap()))
            .collect()
    };
    (side("bids"), side("asks"))
}

/// BTC's book as `fbc-book` holds it, each side best first.
fn shown(d: &Driver) -> (Vec<fbc_core::Lvl>, Vec<fbc_core::Lvl>) {
    let top = d.book(BTC).top(usize::MAX).unwrap();
    (top.bids, top.asks)
}

fn begin(epoch: u32) -> MdEvent {
    MdEvent::BookSnapshotBegin {
        inst: BTC,
        book: BOOK_DELTA,
        epoch,
    }
}

const END: MdEvent = MdEvent::BookSnapshotEnd {
    inst: BTC,
    book: BOOK_DELTA,
};

#[test]
fn a_book_built_from_changes_equals_a_snapshot_of_the_same_event_time() {
    let mut d = books();
    let events = d.feed("book_snapshot");
    assert_eq!(events.first(), Some(&begin(1)));
    assert_eq!(events.last(), Some(&END));
    assert_eq!(events.len(), 8, "a begin, six levels and an end");
    assert_eq!(shown(&d), stated("book_snapshot"));
    // Each change pushes the levels it lists and nothing else, a size of zero removing one.
    assert_eq!(
        d.feed("book_101"),
        [
            level(Bid, "64250.4", "0.7"),
            level(Ask, "64251.0", "0"),
            level(Ask, "64251.6", "1"),
        ]
    );
    d.feed("book_102");
    let built = shown(&d);
    assert_eq!(built, stated("book_snapshot_102"));
    // The snapshot of that same time replaces it, to the same levels.
    let (changed, snapshot) = (json("book_102"), json("book_snapshot_102"));
    assert_eq!(
        changed["feed"]["event_time"],
        snapshot["feed"]["event_time"]
    );
    assert_eq!(d.feed("book_snapshot_102").first(), Some(&begin(2)));
    assert_eq!(shown(&d), built);
    // The numbers go on from the change before it.
    d.feed("book_103");
    assert!(d.valid(BTC));
    assert_eq!(d.counts().book_gaps, 0);
}

#[test]
fn a_snapshot_replaces_the_whole_book_and_an_older_one_is_passed_over() {
    let mut d = books();
    d.feed("book_snapshot");
    d.feed("book_101");
    let held = shown(&d);
    // Its time is before the change held: GRVT sent it twice.
    assert_eq!(d.feed("book_snapshot"), []);
    assert_eq!(shown(&d), held);
    assert_eq!(d.counts().old_snapshots, 1);
    d.feed("book_snapshot_2");
    assert_eq!(shown(&d), stated("book_snapshot_2"));
}

#[test]
fn every_level_carries_the_frames_event_time_and_its_number() {
    let mut d = books();
    let pushed = d.try_text(&frame("book_snapshot")).unwrap();
    let meta = pushed[0].0;
    assert_eq!(meta.exch_ts, Some(ExchNs(1_790_000_000_000_000_000)));
    assert_eq!(meta.exch_ts_kind, ExchTsKind::Unknown);
    assert_eq!(meta.venue_seq, None, "a snapshot's 0 is no place");
    let pushed = d.try_text(&frame("book_101")).unwrap();
    assert_eq!(pushed[0].0.venue_seq, Some(101));
    assert!(pushed.iter().all(|(meta, _)| *meta == pushed[0].0));
}

#[test]
fn a_broken_link_gaps_that_book_alone_until_its_next_snapshot() {
    let mut d = books();
    for name in ["book_snapshot", "book_101", "book_snapshot_eth"] {
        d.feed(name);
    }
    let eth = d.book(ETH).canonical_bytes();
    // 103 names 102, past the 101 held.
    assert_eq!(d.feed("book_103"), [book_gap(BTC)]);
    assert!(!d.valid(BTC));
    assert_eq!(d.codec.book_copy(BTC), None);
    assert!(d.valid(ETH));
    assert_eq!(d.book(ETH).canonical_bytes(), eth);
    // The end is asked for alone: GRVT answers requests out of order, so the subscription waits
    // for its answer.
    let (sent, timers) = d.sent_and_timers();
    assert_eq!(sent, [unsubscribe(BOOK, BTC_NAME, 5)]);
    assert_eq!(timers.len(), 1);
    assert_eq!(timers[0].1, WAIT);
    // Changes still in flight are passed over, in sequence or not.
    assert_eq!(d.feed("book_104"), []);
    assert_eq!(d.feed("book_snapshot_102"), []);
    assert_eq!(d.feed_text(&answer(&sent[0], 0)), []);
    let (asked, timers) = d.sent_and_timers();
    assert_eq!(asked, [subscribe(BOOK, BTC_NAME, 6)]);
    assert_eq!(timers, [], "one wait covers both");
    assert_eq!(d.feed("book_104"), []);
    assert_eq!(d.counts().unheld_frames, 3);
    // The answer alone does not heal it; the snapshot does, and the change numbered after it.
    assert_eq!(d.feed_text(&answer(&asked[0], 201)), []);
    assert!(!d.valid(BTC));
    assert_eq!(d.feed("book_snapshot_2").first(), Some(&begin(2)));
    d.feed("book_201");
    assert!(d.valid(BTC));
    // ETH's stream went on meanwhile.
    d.feed("book_eth_51");
    assert!(d.valid(ETH));
    let counts = d.counts();
    assert_eq!((counts.book_gaps, counts.resubscribes), (1, 1));
}

#[test]
fn a_number_gone_back_is_a_loss_and_one_repeated_is_not() {
    let mut d = books();
    for name in ["book_snapshot", "book_101", "book_102"] {
        d.feed(name);
    }
    let held = shown(&d);
    assert_eq!(d.feed("book_102"), []);
    assert_eq!(d.counts().repeats, 1);
    assert_eq!(shown(&d), held);
    assert_eq!(d.feed("book_101"), [book_gap(BTC)]);
}

#[test]
fn a_change_must_be_the_next_number_and_name_the_one_held() {
    // The next by its number, but following one never received.
    let mut d = books();
    d.feed("book_snapshot");
    d.feed("book_101");
    let mut odd = json("book_102");
    odd["prev_sequence_number"] = json!("100");
    assert_eq!(d.feed_json(&odd), [book_gap(BTC)]);
    for seq in ["103", "100", "18446744073709551615"] {
        let mut d = books();
        d.feed("book_snapshot");
        d.feed("book_101");
        let mut skipping = json("book_102");
        skipping["sequence_number"] = json!(seq);
        assert_eq!(skipping["prev_sequence_number"], "101");
        assert_eq!(d.feed_json(&skipping), [book_gap(BTC)], "{seq}");
    }
}

#[test]
fn nothing_of_an_earlier_subscription_judges_a_later_ones_frames() {
    // A change ahead of the new snapshot is a loss though the earlier subscription had one.
    let mut d = books();
    d.feed("book_snapshot");
    assert_eq!(d.feed("book_102"), [book_gap(BTC)]);
    d.renewed(201);
    assert_eq!(d.feed("book_201"), [book_gap(BTC)]);
    // And the new snapshot is taken though the last change of the earlier one was later.
    let mut d = books();
    d.feed("book_snapshot");
    d.feed("book_101");
    assert_eq!(d.feed("book_103"), [book_gap(BTC)]);
    d.renewed(201);
    d.feed("book_snapshot");
    assert!(d.valid(BTC));
}

#[test]
fn a_change_that_would_cross_the_book_is_a_loss() {
    // A bid at the best ask, and one above it.
    for bid in ["64250.8", "64251.0"] {
        let mut d = books();
        d.feed("book_snapshot");
        let mut crossing = json("book_101");
        crossing["feed"]["bids"][0]["price"] = json!(bid);
        crossing["feed"]["asks"] = json!([]);
        // None of its levels is pushed.
        assert_eq!(d.feed_json(&crossing), [book_gap(BTC)]);
        assert_eq!(d.sent_and_timers().0, [unsubscribe(BOOK, BTC_NAME, 5)]);
        let counts = d.counts();
        assert_eq!((counts.crossed_books, counts.book_gaps), (1, 0));
    }
}

#[test]
fn a_change_ahead_of_its_snapshot_shows_that_one_was_missed() {
    let mut d = books();
    assert_eq!(d.feed("book_101"), [book_gap(BTC)]);
    assert_eq!(d.codec.book_copy(BTC), None);
    // The stream is asked for again: without that, no snapshot need ever come.
    assert_eq!(d.sent_and_timers().0, [unsubscribe(BOOK, BTC_NAME, 5)]);
    assert_eq!(d.feed("book_snapshot"), []);
    assert_eq!(d.counts().book_gaps, 1);
}

#[test]
fn a_frame_before_the_answer_is_not_read() {
    let mut d = Driver::new(&[book_sub(BTC)]);
    assert_eq!(d.feed("book_snapshot"), []);
    assert_eq!(d.counts().unheld_frames, 1);
}

#[test]
fn a_malformed_frame_changes_nothing_and_the_next_change_finds_the_loss() {
    type Edit = fn(&mut Value);
    let edits: [(&str, Edit); 14] = [
        ("event_time", |f| f["feed"]["event_time"] = json!("")),
        ("sequence_number", |f| f["sequence_number"] = json!("x")),
        ("prev_sequence_number", |f| {
            f.as_object_mut().unwrap().remove("prev_sequence_number");
        }),
        ("instrument", |f| {
            f["feed"]["instrument"] = json!("ETH_USDT_Perp")
        }),
        ("feed", |f| f["feed"] = json!([])),
        ("bids", |f| f["feed"]["bids"] = json!({})),
        ("asks", |f| {
            f["feed"].as_object_mut().unwrap().remove("asks");
        }),
        ("bids", |f| f["feed"]["bids"][0] = json!("64250.4")),
        ("price", |f| f["feed"]["bids"][0]["price"] = json!(64250.4)),
        // Off the tick of 0.2, zero and signed.
        ("price", |f| {
            f["feed"]["bids"][0]["price"] = json!("64250.5")
        }),
        ("price", |f| f["feed"]["bids"][0]["price"] = json!("0.0")),
        ("price", |f| {
            f["feed"]["bids"][0]["price"] = json!("-64250.4")
        }),
        // Off the step of 0.002, and signed.
        ("size", |f| f["feed"]["asks"][1]["size"] = json!("1.001")),
        ("size", |f| f["feed"]["asks"][1]["size"] = json!("-1.0")),
    ];
    for (what, edit) in edits {
        let mut d = books();
        d.feed("book_snapshot");
        let held = shown(&d);
        let mut bad = json("book_101");
        edit(&mut bad);
        let refused = d.try_text(&bad.to_string());
        assert_eq!(refused, Err(DecodeError::Malformed(what)), "{bad}");
        assert_eq!(shown(&d), held);
        assert_eq!(d.feed("book_102"), [book_gap(BTC)]);
    }
}

#[test]
fn a_snapshot_that_is_no_book_is_refused() {
    for (edit, what) in [
        (json!("0.0"), "a snapshot level of no size"),
        (
            json!("64250.2"),
            "a price listed twice on a side of a snapshot",
        ),
        (json!("64250.8"), "a crossed book snapshot"),
        (json!("64251.0"), "a crossed book snapshot"),
    ] {
        let mut d = books();
        let mut bad = json("book_snapshot");
        let key = if edit == "0.0" { "size" } else { "price" };
        bad["feed"]["bids"][0][key] = edit;
        let refused = d.try_text(&bad.to_string());
        assert_eq!(refused, Err(DecodeError::Malformed(what)));
        assert_eq!(d.codec.book_copy(BTC), None);
    }
    // Levels in another order are the same book.
    let mut d = books();
    let mut turned = json("book_snapshot");
    turned["feed"]["bids"].as_array_mut().unwrap().reverse();
    d.feed_json(&turned);
    assert_eq!(shown(&d), stated("book_snapshot"));
}

#[test]
fn a_member_not_read_is_passed_over_at_every_depth() {
    let mut d = books();
    let mut frame = json("book_snapshot");
    frame["added"] = json!({"x": 1});
    frame["feed"]["added"] = json!([1]);
    frame["feed"]["bids"][0]["added"] = json!("x");
    d.feed_json(&frame);
    assert_eq!(shown(&d), stated("book_snapshot"));
    // As is a level's `num_orders`, whatever it holds.
    let mut change = json("book_101");
    change["feed"]["bids"][0]["num_orders"] = Value::Null;
    assert_eq!(d.feed_json(&change).len(), 3);
}

#[test]
fn each_stream_is_one_request_charged_as_one_subscription() {
    let mut d = Driver::new(&[book_sub(BTC)]);
    let fx = d.take_fx();
    let sent: Vec<_> = fx
        .iter()
        .filter_map(|e| match e {
            Effect::Send {
                rpc, class, charge, ..
            } => Some((*rpc, *class, *charge)),
            _ => None,
        })
        .collect();
    let charge = RateCharge::one(OpKind::Subscribe, Some(BTC));
    assert_eq!(sent, [(None, TrafficClass::Normal, charge); 2]);
    // Its end is charged alike: GRVT does not say that one is free.
    let mut d = books();
    d.subscribe(&[], &[book_sub(BTC)]);
    let fx = d.take_fx();
    let charged = |e: &&Effect| matches!(e, Effect::Send { charge: c, .. } if *c == charge);
    assert_eq!((fx.len(), fx.iter().filter(charged).count()), (2, 2));
}

/// The reconnects asked for since the last take.
fn reconnects(d: &mut Driver) -> usize {
    let reconnect = |e: &Effect| matches!(e, Effect::Reconnect { stream, .. } if *stream == STREAM);
    d.take_fx().iter().filter(|e| reconnect(e)).count()
}

#[test]
fn a_stream_that_does_not_answer_brings_one_reconnect_an_epoch() {
    // Neither the book's subscription nor its market's ticker is answered.
    let mut d = Driver::new(&[book_sub(BTC)]);
    let (_, timers) = d.sent_and_timers();
    assert_eq!(timers.len(), 2);
    d.fire(timers[0].0);
    assert_eq!(reconnects(&mut d), 1);
    d.fire(timers[1].0);
    assert_eq!(reconnects(&mut d), 0);
    assert_eq!(d.counts().reconnects, 1);
}

#[test]
fn a_first_snapshot_that_never_comes_is_asked_for_again_then_brings_a_reconnect() {
    let mut d = Driver::new(&[book_sub(BTC)]);
    let (sent, timers) = d.sent_and_timers();
    for asked in &sent {
        d.feed_text(&answer(asked, first_of(asked)));
    }
    d.feed("ticker_snapshot");
    // Accepted, and nothing after it: the book is gapped, and its stream asked for again.
    assert_eq!(d.fire(timers[0].0), [book_gap(BTC)]);
    let (ended, again) = d.sent_and_timers();
    assert_eq!(ended, [unsubscribe(BOOK, BTC_NAME, 3)]);
    assert_eq!((again.len(), again[0].1), (1, WAIT));
    d.feed_text(&answer(&ended[0], 0));
    let (asked, timers) = d.sent_and_timers();
    assert_eq!(asked, [subscribe(BOOK, BTC_NAME, 4)]);
    assert_eq!(timers, []);
    d.feed_text(&answer(&asked[0], 201));
    // Nothing again: a reconnect, once.
    assert_eq!(d.fire(again[0].0), []);
    assert_eq!(reconnects(&mut d), 1);
    d.fire(again[0].0);
    assert_eq!(reconnects(&mut d), 0);
}

#[test]
fn a_book_asked_for_again_heals_at_its_snapshot() {
    let mut d = Driver::new(&[book_sub(BTC)]);
    let (sent, timers) = d.sent_and_timers();
    d.feed_text(&answer(&sent[0], 101));
    d.fire(timers[0].0);
    let (ended, again) = d.sent_and_timers();
    d.feed_text(&answer(&ended[0], 0));
    let (asked, _) = d.sent_and_timers();
    d.feed_text(&answer(&asked[0], 201));
    d.feed("book_snapshot_2");
    d.feed("book_201");
    assert!(d.valid(BTC));
    assert_eq!(d.fire(again[0].0), []);
    assert!(d.take_fx().is_empty());
}

#[test]
fn a_quiet_market_is_left_alone_once_its_snapshots_came() {
    let mut d = Driver::new(&[book_sub(BTC)]);
    let (sent, timers) = d.sent_and_timers();
    for asked in &sent {
        d.feed_text(&answer(asked, first_of(asked)));
    }
    d.feed("book_snapshot");
    d.feed("ticker_snapshot");
    // No change ever follows.
    for (tag, _) in timers {
        assert_eq!(d.fire(tag), []);
    }
    assert!(d.take_fx().is_empty());
    assert!(d.valid(BTC));
}

#[test]
fn a_loss_waits_afresh_and_a_second_before_its_snapshot_does_not() {
    let mut d = Driver::new(&[book_sub(BTC)]);
    let (sent, first) = d.sent_and_timers();
    d.feed_text(&answer(&sent[0], 101));
    // A change ahead of the snapshot, late in the first wait: the rebuild has a whole one.
    assert_eq!(d.feed("book_101"), [book_gap(BTC)]);
    let (ended, again) = d.sent_and_timers();
    assert_eq!(again.len(), 1);
    assert_eq!(d.fire(first[0].0), []);
    assert_eq!(reconnects(&mut d), 0);
    // The same again is still the one rebuild, so it ends in the reconnect.
    d.feed_text(&answer(&ended[0], 0));
    let (asked, _) = d.sent_and_timers();
    d.feed_text(&answer(&asked[0], 201));
    d.feed("book_201");
    assert!(d.take_fx().is_empty());
    d.fire(again[0].0);
    assert_eq!(reconnects(&mut d), 1);
}

#[test]
fn a_snapshot_that_cannot_be_read_brings_no_flood_of_requests() {
    let mut d = Driver::new(&[book_sub(BTC)]);
    let (sent, _) = d.sent_and_timers();
    for asked in &sent {
        d.feed_text(&answer(asked, first_of(asked)));
    }
    let mut bad = json("book_snapshot");
    bad["feed"]["bids"][0]["price"] = json!("64250.5");
    let unread = |d: &mut Driver| assert!(d.try_text(&bad.to_string()).is_err());
    unread(&mut d);
    // The first loss is rebuilt at once.
    assert_eq!(d.feed("book_101"), [book_gap(BTC)]);
    let wait = d.renewed(201);
    // The same again: gapped, and nothing asked, however many changes follow.
    unread(&mut d);
    assert_eq!(d.feed("book_201"), [book_gap(BTC)]);
    for seq in 202..300 {
        assert_eq!(d.feed_json(&numbered("book_201", seq)), []);
    }
    assert!(d.take_fx().is_empty());
    assert_eq!((d.counts().book_gaps, d.counts().resubscribes), (2, 1));
    // Not even its snapshot is read any more: changes were passed over.
    assert_eq!(d.feed("book_snapshot_2"), []);
    assert!(!d.valid(BTC));
    d.fire(wait);
    assert_eq!(reconnects(&mut d), 1);
}

#[test]
fn a_book_let_go_while_its_rebuild_is_held_is_ended() {
    let mut d = books();
    d.feed("book_snapshot");
    d.feed("book_102");
    let wait = d.renewed(201);
    assert_eq!(d.feed("book_201"), [book_gap(BTC)]);
    d.subscribe(&[], &[book_sub(BTC)]);
    let ended = d.sent();
    assert_eq!(ended.len(), 2);
    d.fire(wait);
    assert!(d.take_fx().is_empty());
    // Added back, it owes nothing to the hold.
    d.subscribe(&[book_sub(BTC)], &[]);
    d.take_fx();
    d.feed_text(&answer(&ended[0], 0));
    let asked = d.sent();
    d.feed_text(&answer(&asked[0], 201));
    d.feed("book_snapshot_2");
    assert!(d.valid(BTC));
}

#[test]
fn a_rebuilt_book_whose_snapshot_never_comes_brings_a_reconnect() {
    let mut d = books();
    d.feed("book_snapshot");
    d.feed("book_102");
    let (sent, timers) = d.sent_and_timers();
    d.feed_text(&answer(&sent[0], 0));
    let (asked, _) = d.sent_and_timers();
    d.feed_text(&answer(&asked[0], 201));
    d.fire(timers[0].0);
    assert_eq!(reconnects(&mut d), 1);
}

#[test]
fn a_rebuilt_book_ends_its_wait_at_its_snapshot() {
    let mut d = books();
    d.feed("book_snapshot");
    d.feed("book_102");
    let (sent, timers) = d.sent_and_timers();
    d.feed_text(&answer(&sent[0], 0));
    let (asked, _) = d.sent_and_timers();
    d.feed_text(&answer(&asked[0], 201));
    d.feed("book_snapshot_2");
    d.fire(timers[0].0);
    assert!(d.take_fx().is_empty());
}

#[test]
fn a_book_let_go_is_ended_and_one_added_back_is_asked_for_once_that_is_answered() {
    let mut d = books();
    d.feed("book_snapshot");
    d.subscribe(&[], &[book_sub(BTC)]);
    let (ended, timers) = d.sent_and_timers();
    assert_eq!(
        ended,
        [
            unsubscribe(BOOK, BTC_NAME, 5),
            unsubscribe(TICKER, BTC_NAME, 6)
        ]
    );
    assert_eq!(timers, [], "nothing is waited for");
    assert_eq!(d.codec.book_copy(BTC), None);
    assert_eq!(d.feed("book_101"), []);
    d.subscribe(&[book_sub(BTC)], &[]);
    let (sent, timers) = d.sent_and_timers();
    assert_eq!((sent.len(), timers.len()), (0, 2));
    // The answers come in the other order.
    d.feed_text(&answer(&ended[1], 0));
    d.feed_text(&answer(&ended[0], 0));
    let (asked, _) = d.sent_and_timers();
    assert_eq!(
        asked,
        [subscribe(TICKER, BTC_NAME, 7), subscribe(BOOK, BTC_NAME, 8)]
    );
    d.feed_text(&answer(&asked[1], 201));
    d.feed("book_snapshot_2");
    assert!(d.valid(BTC));
}
