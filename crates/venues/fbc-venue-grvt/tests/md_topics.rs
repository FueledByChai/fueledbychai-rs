//! FBC-asng's done line, the other streams: a partial `v1.mini.d` or `v1.ticker.d` frame clears no
//! value and one never received is never reported; past trades are never reported live, on a
//! reconnect too; a member not read is passed over; a loss gaps its own stream's feeds alone; a
//! refused stream is refused alone (decision 0042); and the trading status is reported once each
//! time it changes (decision 0130).

mod common;

use std::time::Duration;

use common::*;
use fbc_core::{
    Aggressor, AssetSym, DecodeError, Effect, ExchNs, ExchTsKind, Feed, FeedHealth, InstrumentId,
    Lots, Lvl, MdEvent, Money, PxExact, Ticks, TradingStatus, VenueMeta, WallNs,
};
use fbc_venue_grvt::{BOOK_DELTA, TOUCH_MINI};
use serde_json::{Value, json};

const TOUCH: Feed = Feed::Touch(TOUCH_MINI);

fn touch(bid: Option<Lvl>, ask: Option<Lvl>) -> MdEvent {
    MdEvent::Touch {
        inst: BTC,
        bid,
        ask,
        source: TOUCH_MINI,
    }
}

fn trade(aggressor: Aggressor, px: &str, qty: &str) -> MdEvent {
    MdEvent::Trade {
        inst: BTC,
        id: None,
        aggressor,
        px: btc_px(px),
        qty: btc_qty(qty),
    }
}

fn px(text: &str) -> PxExact {
    PxExact::from_decimal(dec(text)).unwrap()
}

fn mark(price: &str) -> MdEvent {
    MdEvent::Mark {
        inst: BTC,
        px: px(price),
    }
}

fn index(price: &str) -> MdEvent {
    MdEvent::Index {
        inst: BTC,
        px: px(price),
    }
}

/// BTC's stats: the volume in nanos of USDT, the open interest in lots of 0.002.
fn stats(volume: Option<i128>, oi: Option<&str>) -> MdEvent {
    let quote = AssetSym::new("USDT").unwrap();
    MdEvent::Stats {
        inst: BTC,
        volume_24h_quote: volume.map(|v| Money::new(v, quote)),
        oi: oi.map(btc_qty),
    }
}

/// The number an event states and whether its time is the frame's, tagged as GRVT's.
fn stamped(d: &mut Driver, name: &str) -> Vec<Option<u64>> {
    let at: i64 = json(name)["feed"]["event_time"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();
    let pushed = d.try_text(&frame(name)).unwrap();
    let meta = |(meta, _): (VenueMeta, MdEvent)| {
        assert_eq!(
            (meta.exch_ts, meta.exch_ts_kind),
            (Some(ExchNs(at)), ExchTsKind::Unknown)
        );
        meta.venue_seq
    };
    pushed.into_iter().map(meta).collect()
}

fn status(status: TradingStatus) -> MdEvent {
    MdEvent::Status { inst: BTC, status }
}

fn refused(inst: InstrumentId, feed: Feed) -> MdEvent {
    MdEvent::Health {
        inst,
        feed,
        h: FeedHealth::Refused,
    }
}

const TICKER_FEEDS: [Feed; 3] = [Feed::Mark, Feed::Index, Feed::Stats];

fn ticker_subs() -> Vec<fbc_core::Subscription> {
    TICKER_FEEDS.map(|f| sub(BTC, f)).to_vec()
}

// The touch.

#[test]
fn a_partial_mini_frame_changes_only_what_it_states() {
    let mut d = Driver::open(&[touch_sub(BTC)]);
    let (bid, ask) = (btc_lvl("64250.4", "0.5"), btc_lvl("64250.8", "0.4"));
    assert_eq!(d.feed("mini_snapshot"), [touch(Some(bid), Some(ask))]);
    // The bid's size alone: its price and the ask stand.
    let bid = btc_lvl("64250.4", "0.7");
    assert_eq!(d.feed("mini_301"), [touch(Some(bid), Some(ask))]);
    // Nothing of the touch: nothing is pushed, and nothing is lost.
    assert_eq!(d.feed("mini_302"), []);
    let ask = btc_lvl("64251.0", "0.9");
    assert_eq!(d.feed("mini_303"), [touch(Some(bid), Some(ask))]);
}

#[test]
fn a_side_never_received_or_half_known_is_never_a_touch() {
    let sides = [
        "best_bid_price",
        "best_bid_size",
        "best_ask_price",
        "best_ask_size",
    ];
    for missing in sides {
        let mut d = Driver::open(&[touch_sub(BTC)]);
        let partial = edited("mini_snapshot", &[(missing, Value::Null)]);
        assert_eq!(d.feed_json(&partial), [], "{missing}");
        assert_eq!(d.counts().partial_touches, 1);
        // Once it is stated the touch is whole.
        let value = json("mini_snapshot")["feed"][missing].clone();
        let mut stated = numbered("mini_302", 301);
        stated["feed"][missing] = value;
        let (bid, ask) = (btc_lvl("64250.4", "0.5"), btc_lvl("64250.8", "0.4"));
        assert_eq!(d.feed_json(&stated), [touch(Some(bid), Some(ask))]);
    }
}

#[test]
fn an_empty_side_is_one_stated_to_have_no_price_and_no_size() {
    let mut d = Driver::open(&[touch_sub(BTC)]);
    d.feed("mini_snapshot");
    let bid = btc_lvl("64250.4", "0.5");
    let mut empty = numbered("mini_303", 301);
    empty["feed"]["best_ask_price"] = json!("");
    empty["feed"]["best_ask_size"] = json!("");
    assert_eq!(d.feed_json(&empty), [touch(Some(bid), None)]);
    // Zeros say the same.
    let mut zeros = numbered("mini_303", 302);
    zeros["feed"]["best_ask_price"] = json!("0.0");
    zeros["feed"]["best_ask_size"] = json!("0.0");
    assert_eq!(d.feed_json(&zeros), [touch(Some(bid), None)]);
    // A price with no size is neither: the touch in force is gapped, once.
    let mut half = numbered("mini_303", 303);
    half["feed"]["best_ask_size"] = json!("");
    assert_eq!(d.feed_json(&half), [gap(BTC, TOUCH)]);
    half = numbered("mini_303", 304);
    half["feed"]["best_ask_size"] = json!("");
    assert_eq!(d.feed_json(&half), []);
}

#[test]
fn a_crossed_or_locked_touch_is_not_pushed_and_gaps_the_one_in_force() {
    // An ask at the best bid, and one below it.
    for ask in ["64250.4", "64250.2"] {
        let mut d = Driver::open(&[touch_sub(BTC)]);
        d.feed("mini_snapshot");
        let mut crossed = numbered("mini_303", 301);
        crossed["feed"]["best_ask_price"] = json!(ask);
        assert_eq!(d.feed_json(&crossed), [gap(BTC, TOUCH)]);
        assert_eq!(d.counts().crossed_touches, 1);
        // The next that is not is pushed.
        let bid = btc_lvl("64250.4", "0.5");
        let ask = btc_lvl("64251.0", "0.9");
        let next = numbered("mini_303", 302);
        assert_eq!(d.feed_json(&next), [touch(Some(bid), Some(ask))]);
    }
}

#[test]
fn an_older_snapshot_sent_twice_rolls_no_value_back() {
    let mut d = Driver::open(&[touch_sub(BTC), sub(BTC, Feed::Mark), sub(BTC, Feed::Index)]);
    d.feed("mini_snapshot");
    d.feed("mini_301");
    assert_eq!(d.feed("mini_snapshot"), []);
    let (bid, ask) = (btc_lvl("64250.4", "0.7"), btc_lvl("64251.0", "0.9"));
    let next = numbered("mini_303", 302);
    assert_eq!(d.feed_json(&next), [touch(Some(bid), Some(ask))]);
    d.feed("ticker_snapshot");
    d.feed("ticker_701");
    assert_eq!(d.feed("ticker_snapshot"), []);
    assert_eq!(d.counts().old_snapshots, 2);
    // A feed added since gets the value held, not the older one's.
    d.subscribe(&[], &[sub(BTC, Feed::Mark)]);
    d.subscribe(&[sub(BTC, Feed::Mark)], &[]);
    assert_eq!(d.feed("ticker_702"), [mark("64251.25")]);
}

#[test]
fn every_event_carries_its_frames_event_time_and_its_number() {
    let mut d = Driver::open(&[touch_sub(BTC), sub(BTC, Feed::Trades), sub(BTC, Feed::Mark)]);
    // A snapshot's 0 is no place.
    assert_eq!(stamped(&mut d, "mini_snapshot"), [None]);
    assert_eq!(stamped(&mut d, "mini_301"), [Some(301)]);
    assert_eq!(stamped(&mut d, "trade_501"), [Some(501)]);
    assert_eq!(stamped(&mut d, "ticker_snapshot"), [None; 2]);
    assert_eq!(stamped(&mut d, "ticker_701"), [Some(701)]);
}

#[test]
fn each_markets_events_are_its_own() {
    let feeds = |inst| {
        let of = |f| sub(inst, f);
        [
            touch_sub(inst),
            of(Feed::Trades),
            of(Feed::Mark),
            of(Feed::Funding),
        ]
    };
    let both: Vec<_> = feeds(BTC).into_iter().chain(feeds(ETH)).collect();
    let mut d = Driver::open(&both);
    for name in ["mini_snapshot", "trade_501"] {
        assert_eq!(d.feed(name).len(), 1);
    }
    let btc = d.feed("ticker_snapshot");
    assert!(btc.contains(&mark("64250.512345678")));
    assert!(btc.contains(&status(TradingStatus::Trading)));
    // ETH's tick is 0.05 and its step 0.01.
    let prices = [
        ("best_bid_price", json!("3000.05")),
        ("best_ask_price", json!("3000.2")),
    ];
    let lvl = |px, qty| {
        Some(Lvl {
            px: Ticks(px),
            qty: Lots::new(qty).unwrap(),
        })
    };
    let touch = MdEvent::Touch {
        inst: ETH,
        bid: lvl(60_001, 50),
        ask: lvl(60_004, 40),
        source: TOUCH_MINI,
    };
    assert_eq!(d.feed_json(&eths("mini_snapshot", &prices)), [touch]);
    let sale = [("price", json!("3000.1")), ("size", json!("0.03"))];
    let trade = MdEvent::Trade {
        inst: ETH,
        id: None,
        aggressor: Aggressor::Buyer,
        px: Ticks(60_002),
        qty: Lots::new(3).unwrap(),
    };
    assert_eq!(d.feed_json(&eths("trade_501", &sale)), [trade]);
    let funding = MdEvent::Funding {
        inst: ETH,
        rate_e12: 200_000_000,
        interval: Some(Duration::from_secs(4 * 3_600)),
        next: Some(WallNs(NEXT)),
    };
    let status = MdEvent::Status {
        inst: ETH,
        status: TradingStatus::Trading,
    };
    let mark = MdEvent::Mark {
        inst: ETH,
        px: px("3000.1"),
    };
    assert_eq!(d.feed("ticker_snapshot_eth"), [mark, funding, status]);
}

#[test]
fn a_lost_mini_frame_gaps_the_touch_and_its_merge_starts_again_empty() {
    let mut d = Driver::open(&[touch_sub(BTC), book_sub(BTC)]);
    d.feed("book_snapshot");
    d.feed("mini_snapshot");
    d.feed("mini_301");
    // 303 names 302, past the 301 held.
    assert_eq!(d.feed("mini_303"), [gap(BTC, TOUCH)]);
    assert!(d.valid(BTC), "the book is another stream");
    let (sent, _) = d.sent_and_timers();
    assert_eq!(sent, [unsubscribe(MINI, BTC_NAME, 4)]);
    d.feed_text(&answer(&sent[0], 0));
    let (asked, _) = d.sent_and_timers();
    d.feed_text(&answer(&asked[0], 305));
    // A snapshot that leaves the ask out: nothing of the earlier subscription fills it.
    let partial = edited(
        "mini_snapshot",
        &[
            ("best_ask_price", Value::Null),
            ("best_ask_size", Value::Null),
        ],
    );
    assert_eq!(d.feed_json(&partial), []);
    assert_eq!(d.counts().touch_gaps, 1);
}

#[test]
fn a_mini_value_not_as_documented_refuses_the_frame() {
    for (key, value) in [
        ("best_bid_price", json!(64250.4)),
        ("best_bid_price", json!("64250.5")),
        ("best_bid_size", json!("0.001")),
        ("best_ask_size", json!("-1")),
        ("best_ask_price", json!(null)),
    ] {
        let mut d = Driver::open(&[touch_sub(BTC)]);
        d.feed("mini_snapshot");
        let mut bad = numbered("mini_303", 301);
        bad["feed"][key] = value;
        let refused = d.try_text(&bad.to_string());
        assert_eq!(refused, Err(DecodeError::Malformed(key)));
    }
}

// Trades.

#[test]
fn past_trades_are_never_reported_live() {
    let mut d = Driver::open(&[sub(BTC, Feed::Trades)]);
    assert_eq!(d.feed("trade_past"), []);
    assert_eq!(d.feed("trade_past_2"), []);
    assert_eq!(d.counts().past_trades, 2);
    let buy = Aggressor::Buyer;
    assert_eq!(d.feed("trade_501"), [trade(buy, "64250.8", "0.004")]);
    assert_eq!(d.feed("trade_502"), [trade(buy, "64251.0", "0.006")]);
    // One repeated is the one held: reported once.
    assert_eq!(d.feed("trade_502"), []);
    // One agreed off the book is not a trade of the book, and is no gap.
    assert_eq!(d.feed("trade_503_rfq"), []);
    assert_eq!(d.counts().off_book_trades, 1);
    let sell = Aggressor::Seller;
    assert_eq!(d.feed("trade_504"), [trade(sell, "64250.4", "0.002")]);
    // Nor is one of any other venue GRVT comes to name.
    let mut other = numbered("trade_504", 505);
    other["feed"]["venue"] = json!("ADDED_LATER");
    assert_eq!(d.feed_json(&other), []);
    assert_eq!(d.counts().off_book_trades, 2);
    // A past trade is one whenever it comes, one newer than the last live one included.
    assert_eq!(d.feed("trade_past"), []);
    assert_eq!(d.feed_json(&numbered("trade_506", 0)), []);
}

#[test]
fn a_reconnect_reports_no_trade_twice() {
    let mut d = Driver::open(&[sub(BTC, Feed::Trades)]);
    assert_eq!(d.feed("trade_501").len(), 1);
    // The next connection's codec is a new one. GRVT sends it the same trade again, as a past one.
    let mut next = Driver::open(&[sub(BTC, Feed::Trades)]);
    let mut again = numbered("trade_501", 0);
    again["prev_sequence_number"] = json!("0");
    assert_eq!(next.feed_json(&again), []);
}

#[test]
fn a_lost_trade_gaps_the_trades_until_they_are_answered_again() {
    let mut d = Driver::open(&[sub(BTC, Feed::Trades), book_sub(BTC)]);
    d.feed("book_snapshot");
    d.feed("trade_501");
    // 506 names 505, past the 501 held. It is not reported either.
    assert_eq!(d.feed("trade_506"), [gap(BTC, Feed::Trades)]);
    assert!(d.valid(BTC));
    let (sent, timers) = d.sent_and_timers();
    d.feed_text(&answer(&sent[0], 0));
    let (asked, _) = d.sent_and_timers();
    d.feed_text(&answer(&asked[0], 507));
    // The answer says one past trade is to come. It ends the wait, and is not reported.
    assert_eq!(d.feed("trade_past"), []);
    // Nor is one traded since the last live one: the loss is not filled from the past ones.
    assert_eq!(d.feed_json(&numbered("trade_506", 0)), []);
    d.fire(timers[0].0);
    assert!(d.take_fx().is_empty());
    assert_eq!(d.feed_json(&numbered("trade_506", 507)).len(), 1);
    assert_eq!(d.counts().trade_gaps, 1);
}

#[test]
fn a_trade_not_as_documented_is_refused() {
    for (key, value) in [
        ("price", json!("64250.5")),
        ("size", json!("0.0")),
        ("size", json!("0.001")),
        ("is_taker_buyer", json!("true")),
        ("venue", json!(7)),
    ] {
        let mut d = Driver::open(&[sub(BTC, Feed::Trades)]);
        let bad = edited("trade_501", &[(key, value)]);
        let refused = d.try_text(&bad.to_string());
        assert_eq!(refused, Err(DecodeError::Malformed(key)));
        // The next one shows it was missed.
        assert_eq!(d.feed("trade_502"), [gap(BTC, Feed::Trades)]);
    }
}

/// GRVT's answer to a trade subscription, saying `num` past trades are to come.
fn announcing(asked: &str, num: Value) -> String {
    let mut answered: Value = serde_json::from_str(&answer(asked, 501)).unwrap();
    answered["result"]["num_snapshots"] = num;
    answered.to_string()
}

#[test]
fn a_trade_stream_is_waited_for_until_the_first_of_the_trades_its_answer_announces() {
    // What it was answered, the frame that came, and whether the stream is asked for again.
    for (num, came, again) in [
        (json!([50]), None, true),
        (json!([50]), Some("trade_past"), false),
        (json!([50]), Some("trade_501"), false),
        // A market with no past trade has none to send, and may trade no more for hours. An answer
        // that does not say is taken so too.
        (json!([0]), None, false),
        (json!([]), None, false),
        (json!("x"), None, false),
    ] {
        let mut d = Driver::new(&[sub(BTC, Feed::Trades)]);
        let (sent, timers) = d.sent_and_timers();
        assert_eq!(sent[0], subscribe(TRADE, BTC_NAME, 1));
        d.feed_text(&announcing(&sent[0], num.clone()));
        if let Some(name) = came {
            d.feed(name);
        }
        let pushed = d.fire(timers[0].0);
        let (asked, _) = d.sent_and_timers();
        if again {
            assert_eq!(pushed, [gap(BTC, Feed::Trades)]);
            assert_eq!(asked, [unsubscribe(TRADE, BTC_NAME, 3)]);
        } else {
            assert_eq!((pushed, asked), (vec![], vec![]), "{num} {came:?}");
        }
    }
}

#[test]
fn a_ticker_or_touch_whose_snapshot_never_comes_is_asked_for_again() {
    let mut d = Driver::new(&[touch_sub(BTC), sub(BTC, Feed::Mark)]);
    let (sent, timers) = d.sent_and_timers();
    for asked in &sent {
        d.feed_text(&answer(asked, first_of(asked)));
    }
    // No touch is in force to gap; a consumer never had one.
    assert_eq!(d.fire(timers[0].0), []);
    assert_eq!(d.sent_and_timers().0, [unsubscribe(MINI, BTC_NAME, 3)]);
    assert_eq!(d.fire(timers[1].0), [gap(BTC, Feed::Mark)]);
    assert_eq!(d.sent_and_timers().0, [unsubscribe(TICKER, BTC_NAME, 4)]);
}

// The ticker.

#[test]
fn a_partial_ticker_frame_clears_no_value() {
    let mut d = Driver::open(&ticker_subs());
    assert_eq!(
        d.feed("ticker_snapshot"),
        [
            mark("64250.512345678"),
            index("64260.25"),
            stats(Some(12_207_500_750_000_000), Some("1500.5")),
            status(TradingStatus::Trading),
        ]
    );
    // The mark alone: no other value is pushed, or lost.
    assert_eq!(d.feed("ticker_701"), [mark("64251.25")]);
    // The volume takers bought and the open interest: what they sold is as it was.
    assert_eq!(
        d.feed("ticker_702"),
        [stats(Some(12_207_600_750_000_000), Some("1500.504"))]
    );
    assert_eq!(
        d.feed("ticker_703_reduce_only"),
        [status(TradingStatus::ReduceOnly)]
    );
}

#[test]
fn a_value_never_received_is_never_reported() {
    let mut d = Driver::open(&ticker_subs());
    let snapshot = edited(
        "ticker_snapshot",
        &[
            ("mark_price", json!("")),
            ("index_price", Value::Null),
            ("sell_volume_24h_q", Value::Null),
            ("status", Value::Null),
        ],
    );
    // Half a volume is none; the open interest stands alone.
    assert_eq!(d.feed_json(&snapshot), [stats(None, Some("1500.5"))]);
    // A price of zero is none.
    let zero = edited("ticker_701", &[("mark_price", json!("0.0"))]);
    assert_eq!(d.feed_json(&zero), []);
    assert_eq!(d.counts().unreadable_values, 0);
}

#[test]
fn a_ticker_value_that_cannot_be_read_hides_no_other() {
    let mut d = Driver::open(&ticker_subs());
    let odd = edited(
        "ticker_snapshot",
        &[
            ("mark_price", json!(64250.5)),
            ("buy_volume_24h_q", json!("-1")),
        ],
    );
    assert_eq!(
        d.feed_json(&odd),
        [
            index("64260.25"),
            stats(None, Some("1500.5")),
            status(TradingStatus::Trading)
        ]
    );
    assert_eq!(d.counts().unreadable_values, 2);
    // One finer than a nano is left out of the stats alone.
    let mut fine = numbered("ticker_702", 701);
    fine["feed"]["buy_volume_24h_q"] = json!("0.00000000001");
    assert_eq!(d.feed_json(&fine), [stats(None, Some("1500.504"))]);
    assert_eq!(d.counts().volume_too_fine, 1);
}

#[test]
fn an_open_interest_between_steps_is_rounded_down() {
    let mut d = Driver::open(&[sub(BTC, Feed::Stats)]);
    // GRVT states nine decimals, finer than BTC's step of 0.002.
    for (seq, stated, reported) in [
        (700, "1500.501999999", "1500.5"),
        (701, "1500.502", "1500.502"),
        (702, "0.001999999", "0"),
    ] {
        let volume = Some(12_207_500_750_000_000);
        let mut frame = edited("ticker_snapshot", &[("open_interest", json!(stated))]);
        if seq > 700 {
            frame = numbered("ticker_702", seq);
            frame["feed"] = json!({"event_time": "1790000001000000000",
                "instrument": BTC_NAME, "open_interest": stated});
        }
        let pushed = d.feed_json(&frame);
        assert_eq!(pushed[0], stats(volume, Some(reported)), "{stated}");
    }
    // One past what the unit holds, or no number, is none.
    for (seq, odd) in [(703, json!("99999999999999999999.5")), (704, json!(-1))] {
        let mut frame = numbered("ticker_702", seq);
        frame["feed"]["open_interest"] = odd;
        assert_eq!(
            d.feed_json(&frame),
            [stats(Some(12_207_600_750_000_000), None)]
        );
    }
    assert_eq!(d.counts().unreadable_values, 2);
}

#[test]
fn a_feed_added_to_a_ticker_already_held_gets_its_value_at_the_next_frame() {
    let mut d = Driver::open(&[sub(BTC, Feed::Mark)]);
    assert_eq!(
        d.feed("ticker_snapshot"),
        [mark("64250.512345678"), status(TradingStatus::Trading)]
    );
    d.subscribe(&[sub(BTC, Feed::Index)], &[]);
    assert!(d.take_fx().is_empty(), "the stream is held");
    let next = d.feed("ticker_701");
    assert_eq!(next, [mark("64251.25"), index("64260.25")]);
    assert_eq!(d.feed("ticker_702"), []);
    // One removed and added back is told its value again.
    d.subscribe(&[], &[sub(BTC, Feed::Index)]);
    d.subscribe(&[sub(BTC, Feed::Index)], &[]);
    let next = d.feed("ticker_703_reduce_only");
    assert_eq!(next, [index("64260.25"), status(TradingStatus::ReduceOnly)]);
}

#[test]
fn a_status_that_changed_over_a_lost_ticker_frame_is_told_at_the_snapshot() {
    let mut d = Driver::open(&[book_sub(BTC)]);
    d.feed("ticker_snapshot");
    assert_eq!(d.feed("ticker_705"), []);
    d.renewed(706);
    let halted = edited("ticker_snapshot", &[("status", json!("HALTED"))]);
    assert_eq!(d.feed_json(&halted), [status(TradingStatus::Halted)]);
}

#[test]
fn a_ticker_frame_that_shows_a_loss_still_tells_a_more_restrictive_status() {
    // The status of a frame that names one never received, and what of it is told.
    for (stated, told) in [
        ("HALTED", Some(TradingStatus::Halted)),
        ("MAINTENANCE", Some(TradingStatus::CancelOnly)),
        ("ADDED_LATER", Some(TradingStatus::Halted)),
        // What it states may be older than what is in force, so it lifts nothing.
        ("REDUCE_ONLY", None),
        ("ACTIVE", None),
    ] {
        let mut d = Driver::open(&[book_sub(BTC), sub(BTC, Feed::Mark)]);
        d.feed("ticker_snapshot");
        d.feed_json(&numbered("ticker_703_reduce_only", 701));
        let lost = edited("ticker_705", &[("status", json!(stated))]);
        let mut expected: Vec<_> = told.map(status).into_iter().collect();
        expected.push(gap(BTC, Feed::Mark));
        assert_eq!(d.feed_json(&lost), expected, "{stated}");
        let unlisted = u64::from(stated == "ADDED_LATER");
        assert_eq!(d.counts().unknown_statuses, unlisted);
    }
    // With none in force it is told, but trading is not taken from it.
    for (stated, told) in [("HALTED", Some(TradingStatus::Halted)), ("ACTIVE", None)] {
        let mut d = Driver::open(&[book_sub(BTC)]);
        let lost = edited("ticker_705", &[("status", json!(stated))]);
        let expected: Vec<_> = told.map(status).into_iter().collect();
        assert_eq!(d.feed_json(&lost), expected, "{stated}");
    }
}

#[test]
fn a_lost_ticker_frame_gaps_its_feeds_and_leaves_the_status() {
    let mut d = Driver::open(&[sub(BTC, Feed::Mark), sub(BTC, Feed::Index), book_sub(BTC)]);
    d.feed("book_snapshot");
    d.feed("ticker_snapshot");
    // 705 names 704, past the 700 held.
    assert_eq!(
        d.feed("ticker_705"),
        [gap(BTC, Feed::Mark), gap(BTC, Feed::Index)]
    );
    assert!(d.valid(BTC));
    let (sent, _) = d.sent_and_timers();
    d.feed_text(&answer(&sent[0], 0));
    let (asked, _) = d.sent_and_timers();
    d.feed_text(&answer(&asked[0], 706));
    // The new snapshot states the same status, so it is not reported again.
    assert_eq!(
        d.feed("ticker_snapshot"),
        [mark("64250.512345678"), index("64260.25")]
    );
    assert_eq!(d.counts().ticker_gaps, 1);
}

// Funding.

/// When the fixtures' snapshot says funding comes next: an hour after it.
const NEXT: i64 = 1_790_003_600_000_000_000;

/// BTC's funding: the rate in units of 1e-12, the interval in hours and the next time.
fn funding(rate_e12: i64, hours: Option<u64>, next: Option<i64>) -> MdEvent {
    MdEvent::Funding {
        inst: BTC,
        rate_e12,
        interval: hours.map(|h| Duration::from_secs(h * 3_600)),
        next: next.map(WallNs),
    }
}

/// BTC's funding alone, its ticker's snapshot taken with `edits`: what that pushed but the status.
fn funded(edits: &[(&str, Value)]) -> (Driver, Vec<MdEvent>) {
    let mut d = Driver::open(&[sub(BTC, Feed::Funding)]);
    let mut pushed = d.feed_json(&edited("ticker_snapshot", edits));
    pushed.retain(|e| !matches!(e, MdEvent::Status { .. }));
    (d, pushed)
}

#[test]
fn a_funding_rate_is_percent_an_interval_reported_exactly() {
    // 0.02 percent is 2 basis points, 200,000,000 units of 1e-12, over the 8 hours stated.
    let (mut d, pushed) = funded(&[]);
    assert_eq!(pushed, [funding(200_000_000, Some(8), Some(NEXT))]);
    // A frame that states none of it pushes none, and clears none.
    assert_eq!(d.feed("ticker_701"), []);
    // A negative rate alone: the interval and the next time are as they were.
    let negative = d.feed_json(&numbered("ticker_704_funding", 702));
    assert_eq!(negative, [funding(-125_000_000, Some(8), Some(NEXT))]);
    let mut other = numbered("ticker_701", 703);
    other["feed"]["funding_interval_hours"] = json!(4);
    let four = funding(-125_000_000, Some(4), Some(NEXT));
    assert_eq!(d.feed_json(&other), [four]);
}

#[test]
fn a_funding_rate_finer_than_the_unit_is_left_out_never_rounded() {
    let least = [("funding_rate", json!("-0.0000000001"))];
    assert_eq!(funded(&least).1, [funding(-1, Some(8), Some(NEXT))]);
    for fine in ["0.00000000001", "0.01000000001", "-0.00000000015"] {
        let (mut d, pushed) = funded(&[("funding_rate", json!(fine))]);
        assert_eq!(pushed, [], "{fine}");
        assert_eq!(d.counts().funding_too_fine, 1, "{fine}");
        // The next that is not is pushed.
        assert_eq!(d.feed_json(&numbered("ticker_704_funding", 701)).len(), 1);
    }
}

#[test]
fn a_funding_interval_and_next_time_are_reported_only_when_received() {
    let rate = 200_000_000;
    let without = |key| funded(&[(key, Value::Null)]).1;
    assert_eq!(without("funding_rate"), []);
    let interval = without("funding_interval_hours");
    assert_eq!(interval, [funding(rate, None, Some(NEXT))]);
    let next = without("next_funding_time");
    assert_eq!(next, [funding(rate, Some(8), None)]);
    // A value of `''` is none.
    assert_eq!(funded(&[("funding_rate", json!(""))]).1, []);
    // One that cannot be read is none, and hides no other.
    for (key, value, expected) in [
        ("funding_rate", json!(0.02), vec![]),
        ("funding_rate", json!("+0.02"), vec![]),
        ("funding_rate", json!("--0.02"), vec![]),
        ("funding_rate", json!("2e-2"), vec![]),
        (
            "funding_interval_hours",
            json!(0),
            vec![funding(rate, None, Some(NEXT))],
        ),
        (
            "funding_interval_hours",
            json!(1.5),
            vec![funding(rate, None, Some(NEXT))],
        ),
        (
            "next_funding_time",
            json!("soon"),
            vec![funding(rate, Some(8), None)],
        ),
    ] {
        let (d, pushed) = funded(&[(key, value.clone())]);
        assert_eq!(pushed, expected, "{key} {value}");
        assert_eq!(d.counts().unreadable_values, 1, "{key} {value}");
    }
}

#[test]
fn a_next_funding_time_already_past_is_not_reported_as_the_next() {
    // A delisted market states the last it had.
    let past = [
        ("funding_rate", json!("0.0")),
        ("next_funding_time", json!("1780000000000000000")),
        ("status", json!("DELISTED")),
    ];
    assert_eq!(funded(&past).1, [funding(0, Some(8), None)]);
    // One that passes while the stream goes on is not repeated either, at its very instant or
    // later; the one that replaces it is.
    let (mut d, _) = funded(&[]);
    for (seq, after) in [(701, 0), (702, 1)] {
        let mut late = numbered("ticker_704_funding", seq);
        late["feed"]["event_time"] = json!((NEXT + after).to_string());
        assert_eq!(d.feed_json(&late), [funding(-125_000_000, Some(8), None)]);
    }
    let mut next = numbered("ticker_704_funding", 703);
    next["feed"]["event_time"] = json!((NEXT + 2).to_string());
    next["feed"]["next_funding_time"] = json!((2 * NEXT).to_string());
    let replaced = funding(-125_000_000, Some(8), Some(2 * NEXT));
    assert_eq!(d.feed_json(&next), [replaced]);
}

#[test]
fn a_lost_ticker_frame_gaps_the_funding_and_nothing_of_it_is_kept() {
    let (mut d, _) = funded(&[]);
    assert_eq!(d.feed("ticker_705"), [gap(BTC, Feed::Funding)]);
    let (sent, _) = d.sent_and_timers();
    d.feed_text(&answer(&sent[0], 0));
    let (asked, _) = d.sent_and_timers();
    d.feed_text(&answer(&asked[0], 706));
    let snapshot = edited("ticker_snapshot", &[("next_funding_time", Value::Null)]);
    let rate = funding(200_000_000, Some(8), None);
    assert_eq!(d.feed_json(&snapshot), [rate]);
}

// The trading status.

#[test]
fn every_subscribed_market_reports_its_status_once_each_time_it_changes() {
    // A book alone holds the ticker too.
    let mut d = Driver::new(&[book_sub(BTC)]);
    let asked = d.answer_all();
    assert_eq!(
        asked,
        [subscribe(BOOK, BTC_NAME, 1), subscribe(TICKER, BTC_NAME, 2)]
    );
    assert_eq!(d.feed("ticker_snapshot"), [status(TradingStatus::Trading)]);
    let mut seq = 700;
    for (stated, reported) in [
        (json!("ACTIVE"), None),
        (json!("REDUCE_ONLY"), Some(TradingStatus::ReduceOnly)),
        (json!("MAINTENANCE"), Some(TradingStatus::CancelOnly)),
        (json!("CLOSED"), None),
        (json!("HALTED"), Some(TradingStatus::Halted)),
        (json!("PENDING"), None),
        (json!("DELISTED"), None),
        (json!("ACTIVE"), Some(TradingStatus::Trading)),
        // One GRVT does not list is not known to trade.
        (json!("ADDED_LATER"), Some(TradingStatus::Halted)),
        (json!(""), None),
        (json!(1), None),
        (json!("ACTIVE"), Some(TradingStatus::Trading)),
    ] {
        seq += 1;
        let mut frame = numbered("ticker_703_reduce_only", seq);
        frame["feed"]["status"] = stated.clone();
        let expected: Vec<_> = reported.map(status).into_iter().collect();
        assert_eq!(d.feed_json(&frame), expected, "{stated}");
    }
    assert_eq!(d.counts().unknown_statuses, 3);
}

// Refusals.

#[test]
fn a_refused_stream_is_refused_alone_and_not_asked_for_again() {
    let mut d = Driver::new(&[book_sub(BTC), touch_sub(BTC), book_sub(ETH)]);
    let (sent, timers) = d.sent_and_timers();
    // Book, mini and ticker of BTC, then ETH's book and ticker; ETH's answers first.
    assert_eq!(sent.len(), 5);
    for i in [4, 3, 2, 0] {
        d.feed_text(&answer(&sent[i], first_of(&sent[i])));
    }
    let pushed = d.try_text(&refusal(&sent[1])).unwrap();
    assert_eq!(pushed, [(fbc_core::VenueMeta::NONE, refused(BTC, TOUCH))]);
    d.feed("book_snapshot");
    d.feed("book_snapshot_eth");
    assert!(d.valid(BTC) && d.valid(ETH));
    d.feed("ticker_snapshot");
    d.feed("ticker_snapshot_eth");
    for (tag, _) in timers {
        d.fire(tag);
    }
    assert!(d.take_fx().is_empty());
    assert_eq!(d.counts().refusals, 1);
    // Subscribed anew, it is asked for again.
    d.subscribe(&[touch_sub(BTC)], &[]);
    let (sent, _) = d.sent_and_timers();
    assert_eq!(sent, [subscribe(MINI, BTC_NAME, 6)]);
}

#[test]
fn a_book_refused_leaves_its_markets_ticker_let_go() {
    let mut d = Driver::new(&[book_sub(BTC)]);
    let (sent, _) = d.sent_and_timers();
    assert_eq!(
        d.feed_text(&refusal(&sent[0])),
        [refused(BTC, Feed::Book(BOOK_DELTA))]
    );
    // Nothing of the market is subscribed any more, so its ticker is let go once answered.
    d.feed_text(&answer(&sent[1], 701));
    assert_eq!(d.sent(), [unsubscribe(TICKER, BTC_NAME, 3)]);
}

#[test]
fn a_code_that_condemns_the_request_itself_is_a_refusal() {
    for code in [1101, 1102, 1103, 3000, 3001, 3011, 3013, 3030, 7725] {
        let mut d = Driver::new(&[sub(BTC, Feed::Trades)]);
        let (sent, _) = d.sent_and_timers();
        let pushed = d.feed_text(&failure(&sent[0], json!(code)));
        assert_eq!(pushed, [refused(BTC, Feed::Trades)], "{code}");
    }
}

/// The answers that fail a subscription for no reason of its own: an error whose code is one of the
/// server's, not listed, or no code; and answers that list no subscription, or another's.
fn failures(asked: &str) -> Vec<String> {
    let codes = [1002, 1004, 1006, 9999].map(|c| json!(c));
    let odd = [json!("3000"), Value::Null, json!(3000.5), json!(-1)];
    let failed = codes.into_iter().chain(odd).map(|c| failure(asked, c));
    let subs = [json!([]), json!(["ETH_USDT_Perp@50"]), json!([7])];
    let unlisted = subs.map(|subs| {
        let mut answered: Value = serde_json::from_str(&answer(asked, 101)).unwrap();
        answered["result"]["subs"] = subs;
        answered.to_string()
    });
    let mut text: Value = serde_json::from_str(&refusal(asked)).unwrap();
    text["error"] = json!("busy");
    failed.chain(unlisted).chain([text.to_string()]).collect()
}

#[test]
fn a_failure_of_grvts_own_is_no_refusal_and_is_asked_again_when_the_wait_ends() {
    let book = Feed::Book(BOOK_DELTA);
    let n = failures(&subscribe(BOOK, BTC_NAME, 1)).len();
    for i in 0..n {
        let mut d = Driver::new(&[book_sub(BTC)]);
        let (sent, timers) = d.sent_and_timers();
        d.feed_text(&answer(&sent[1], 701));
        d.feed("ticker_snapshot");
        let failed = &failures(&sent[0])[i];
        assert_eq!(d.feed_text(failed), [gap(BTC, book)], "{failed}");
        // Never at once, a change of the consumer's subscriptions included.
        d.subscribe(&[touch_sub(BTC)], &[]);
        assert_eq!(d.answer_all(), [subscribe(MINI, BTC_NAME, 3)]);
        assert_eq!((d.counts().failures, d.counts().refusals), (1, 0));
        // When its wait ends, by the same path as a silent stream.
        assert_eq!(d.fire(timers[0].0), [gap(BTC, book)]);
        let (asked, again) = d.sent_and_timers();
        assert_eq!(asked, [subscribe(BOOK, BTC_NAME, 4)]);
        assert_eq!((again.len(), again[0].1), (1, WAIT));
        if i % 2 == 0 {
            d.feed_text(&answer(&asked[0], 101));
            d.feed("book_snapshot");
            assert!(d.valid(BTC));
            d.fire(again[0].0);
            assert!(d.take_fx().is_empty());
        } else {
            // Failed again: a reconnect, once, and nothing before it.
            d.feed_text(&failure(&asked[0], json!(1002)));
            assert!(d.take_fx().is_empty());
            d.fire(again[0].0);
            d.fire(again[0].0);
            let fx = d.take_fx();
            assert!(matches!(fx[..], [Effect::Reconnect { .. }]), "{fx:?}");
        }
    }
}

#[test]
fn a_market_whose_ticker_fails_is_halted_until_its_status_is_read() {
    let mut d = Driver::new(&[book_sub(BTC), sub(BTC, Feed::Mark)]);
    let (sent, timers) = d.sent_and_timers();
    d.feed_text(&answer(&sent[0], 101));
    d.feed("book_snapshot");
    assert_eq!(
        d.feed_text(&failure(&sent[1], json!(1002))),
        [gap(BTC, Feed::Mark), status(TradingStatus::Halted)]
    );
    assert!(d.valid(BTC));
    assert_eq!(d.fire(timers[1].0), [gap(BTC, Feed::Mark)]);
    let (asked, _) = d.sent_and_timers();
    assert_eq!(asked, [subscribe(TICKER, BTC_NAME, 3)]);
    assert_eq!(d.feed_text(&answer(&asked[0], 701)), []);
    let healed = d.feed("ticker_snapshot");
    assert_eq!(
        healed,
        [mark("64250.512345678"), status(TradingStatus::Trading)]
    );
}

#[test]
fn a_stream_let_go_after_it_failed_is_forgotten() {
    let mut d = Driver::new(&[book_sub(BTC)]);
    let (sent, timers) = d.sent_and_timers();
    d.feed_text(&failure(&sent[0], json!(1002)));
    d.feed_text(&failure(&sent[1], json!(1002)));
    d.subscribe(&[], &[book_sub(BTC)]);
    for (tag, _) in timers {
        assert_eq!(d.fire(tag), []);
    }
    // GRVT holds neither stream, so there is none to end.
    assert!(d.take_fx().is_empty());
    d.subscribe(&[book_sub(BTC)], &[]);
    assert_eq!(d.answer_all().len(), 2);
    // One let go before it failed is not waited for either.
    let mut d = Driver::new(&[book_sub(BTC)]);
    let (sent, _) = d.sent_and_timers();
    d.subscribe(&[], &[book_sub(BTC)]);
    for asked in &sent {
        assert_eq!(d.feed_text(&failure(asked, json!(1002))), []);
    }
    d.subscribe(&[book_sub(BTC)], &[]);
    let (sent, timers) = d.sent_and_timers();
    assert_eq!((sent.len(), timers.len()), (2, 2));
}

#[test]
fn a_null_error_beside_a_result_is_no_refusal() {
    let mut d = Driver::new(&[book_sub(BTC)]);
    for asked in d.sent_and_timers().0 {
        let mut answered: Value = serde_json::from_str(&answer(&asked, first_of(&asked))).unwrap();
        answered["error"] = Value::Null;
        assert_eq!(d.feed_json(&answered), []);
    }
    d.feed("book_snapshot");
    assert!(d.valid(BTC));
}

#[test]
fn a_status_from_before_a_refused_ticker_is_never_told_again() {
    let mut d = Driver::open(&[book_sub(BTC)]);
    assert_eq!(d.feed("ticker_snapshot"), [status(TradingStatus::Trading)]);
    // A frame lost, the stream asked for again, and that refused.
    d.feed("ticker_705");
    let (ended, _) = d.sent_and_timers();
    d.feed_text(&answer(&ended[0], 0));
    let (asked, _) = d.sent_and_timers();
    let pushed = d.feed_text(&refusal(&asked[0]));
    assert_eq!(pushed, [status(TradingStatus::Halted)]);
    // Trades added: the ticker is asked for again with them.
    d.subscribe(&[sub(BTC, Feed::Trades)], &[]);
    let (asked, _) = d.sent_and_timers();
    let (trades, ticker) = (
        subscribe(TRADE, BTC_NAME, 5),
        subscribe(TICKER, BTC_NAME, 6),
    );
    assert_eq!(asked, [trades, ticker]);
    // The trades refused with the ticker unanswered: nothing says the market trades.
    let pushed = d.feed_text(&refusal(&asked[0]));
    assert_eq!(pushed, [refused(BTC, Feed::Trades)]);
    d.feed_text(&answer(&asked[1], 701));
    assert_eq!(d.feed("ticker_snapshot"), [status(TradingStatus::Trading)]);
}

#[test]
fn a_market_whose_ticker_is_refused_is_halted() {
    let mut d = Driver::new(&[book_sub(BTC), sub(BTC, Feed::Mark)]);
    let (sent, _) = d.sent_and_timers();
    d.feed_text(&answer(&sent[0], 101));
    assert_eq!(
        d.feed_text(&refusal(&sent[1])),
        [refused(BTC, Feed::Mark), status(TradingStatus::Halted)]
    );
    d.feed("book_snapshot");
    assert!(d.valid(BTC));
}

#[test]
fn an_answer_to_no_request_is_a_decode_error() {
    let mut d = Driver::open(&[book_sub(BTC)]);
    let nobody = DecodeError::Malformed("an answer to no request waiting for one");
    for name in ["subscribed", "refused"] {
        assert_eq!(d.try_text(&frame(name)), Err(nobody), "{name}");
    }
    // As is a refused end, and a taken subscription that does not say how it is numbered.
    d.subscribe(&[], &[book_sub(BTC)]);
    let sent = d.sent();
    let end = DecodeError::Malformed("an unsubscribe refused");
    assert_eq!(d.try_text(&refusal(&sent[0])), Err(end));
    let mut d = Driver::new(&[book_sub(BTC)]);
    let (sent, _) = d.sent_and_timers();
    let mut answered: Value = serde_json::from_str(&answer(&sent[0], 101)).unwrap();
    answered["result"]["first_sequence_number"] = json!([]);
    let first = DecodeError::Malformed("first_sequence_number");
    assert_eq!(d.try_text(&answered.to_string()), Err(first));
    // The page's examples write it as a number.
    answered["result"]["first_sequence_number"] = json!([101]);
    d.feed_json(&answered);
    d.feed("book_snapshot");
    d.feed("book_101");
    assert!(d.valid(BTC));
}

// The tolerant reader (decision 0186).

#[test]
fn a_member_or_a_kind_not_read_is_passed_over() {
    let mut d = Driver::new(&every_feed(BTC));
    for asked in d.sent_and_timers().0 {
        let mut answered: Value = serde_json::from_str(&answer(&asked, first_of(&asked))).unwrap();
        answered["added"] = json!(1);
        answered["result"]["added"] = json!([1]);
        assert_eq!(d.feed_json(&answered), []);
    }
    for (name, pushed) in [
        ("mini_snapshot", 1),
        ("trade_501", 1),
        ("ticker_snapshot", 5),
    ] {
        let mut frame = edited(name, &[("added", json!({"x": 1}))]);
        frame["added"] = json!("x");
        assert_eq!(d.feed_json(&frame).len(), pushed, "{name}");
    }
    // A stream the codec never asked for, and a frame that is none of its kinds.
    let mut other = json("book_snapshot");
    other["stream"] = json!("v1.candle");
    assert_eq!(d.feed_json(&other), []);
    assert_eq!(d.feed_json(&json!({"notice": "x"})), []);
    assert_eq!(d.counts().unknown_frames, 2);
    // A market not subscribed, and another rate of one that is.
    assert_eq!(d.feed("ticker_snapshot_eth"), []);
    let mut rate = json("mini_301");
    rate["selector"] = json!("BTC_USDT_Perp@200");
    assert_eq!(d.feed_json(&rate), []);
    assert_eq!(d.counts().unheld_frames, 2);
    // GRVT's page examples leave the rate out.
    rate["selector"] = json!("BTC_USDT_Perp");
    assert_eq!(d.feed_json(&rate).len(), 1);
    for bad in ["", "[]", "7"] {
        assert!(d.try_text(bad).is_err(), "{bad:?}");
    }
}
