//! FBC-b4l1, decision 0179: under `production_reconnecting` QFEX's trade codec subscribes the
//! `balances` channel and pushes each `balance_response` as the account's balance, and a balance
//! refused, missing or not as documented does not stop trading but in the cases the record lists.
//!
//! - **The subscription.** The third of `CHANNELS`' confirmations, the one that reports the stream
//!   authenticated, sends `balances`' subscription, as Normal traffic; `production_supervised`, the
//!   probe modes and no mode never send it (item 1).
//! - **Its replies** are counted and end nothing (item 2). In every other mode a `balances`
//!   confirmation is still a frame the codec does not recognise.
//! - **A refusal** ends nothing and is no decode error: an err echoing a `subscribe`, whatever its
//!   code, and, until the epoch's resync has ended, one frame that does not say what it answers: an
//!   err naming no request type, or a frame the codec cannot read or does not recognise and which
//!   names no private state. Every other err and frame is read as before. After two epochs in a row
//!   that asked and ended before both a `balance_response` had come and their resync had ended, the
//!   codec asks no more (item 3).
//! - **The balance.** A `balance_response` pushes `ExecEvent::Balance` in USD nanos: `available`
//!   its `available_balance`, `equity` that plus `order_margin` and `position_margin`, each cut to
//!   the nano. One not as documented, or repeating a member, pushes nothing, counted, and is no
//!   decode error; past the resync one that is no JSON still is one (item 4).
//! - **The journal** keeps a `balance_response`'s numbers in clear and blanks its `id` and
//!   `user_id`, so replay pushes the balance the live run pushed (item 5); `tests/signing.rs` holds
//!   the fixture's redacted paths through the journal.
//!
//! `tests/supervised_session.rs` holds a refused, an unreadable and an unanswered balance to a
//! session against the conformance stub.
//!
//! QFEX's trade AsyncAPI (<https://docs.qfex.com/websocket/trade.yaml>, read 2026-12-15) gives the
//! shapes: `SubscribeBalanceCommand` and `BalanceResponse` with its `BalancePayload`. Every frame
//! here is synthetic, and no capture shows how QFEX refuses a subscription.

#[allow(dead_code)]
mod probe_harness;

use fbc_core::{
    AssetSym, Effect, ExecEvent, HttpResponse, Money, OpKind, RateCharge, RawFrame, TrafficClass,
    VenueConfig, VenueMeta, WireSlice,
};
use fbc_venue_qfex::auth::{self, TradeAuth};
use fbc_venue_qfex::exec::{ARM, BALANCES, BALANCES_TRIES, CHANNELS, ErrCode, QfexExec, TRADE};
use fbc_venue_qfex::probe::{
    KEY_EXEC_MODE, KEY_PAGE_SIZE, KEY_RESYNC_TIMEOUT, KEY_RPC_TIMEOUT, PRODUCTION_RECONNECTING,
    PRODUCTION_SUPERVISED,
};
use fbc_venue_qfex::{KEY_MDS_URL, KEY_REST_TIMEOUT, KEY_REST_URL};

use probe_harness::{
    ARM_ON, AUTHENTICATED, Out, SUB, Step, ack, authenticated, confirm, encode, every_mode, flat,
    loopback, nested, open, probe_on, run_twice_on, secrets, specs, text, with,
};

/// The balances subscription as QFEX would echo it.
const ASKED: &str = r#"{"type":"subscribe","params":{"channels":["balances"]}}"#;

fn of(mode: &str) -> QfexExec {
    let cfg = with(loopback(SUB), KEY_EXEC_MODE, mode);
    QfexExec::supervised(TradeAuth::new(&cfg, secrets()).unwrap(), &cfg).unwrap()
}

fn reconnecting() -> QfexExec {
    of(PRODUCTION_RECONNECTING)
}

/// Every codec that decodes QFEX's frames but `production_reconnecting`.
fn others() -> Vec<(&'static str, QfexExec)> {
    let mut out = vec![("production_supervised", of(PRODUCTION_SUPERVISED))];
    out.extend(every_mode(SUB).map(|cfg| ("a probe mode", probe_on(&cfg))));
    let mut cfg = VenueConfig::new();
    let moded = loopback(SUB);
    for key in [
        auth::TRADE_URL,
        KEY_REST_URL,
        KEY_MDS_URL,
        KEY_REST_TIMEOUT,
        KEY_PAGE_SIZE,
        KEY_RESYNC_TIMEOUT,
        KEY_RPC_TIMEOUT,
        auth::ACCOUNT_ID,
        auth::ACCOUNT_KEY,
        auth::PUBLIC_KEY,
    ] {
        cfg.insert(key, moded.get(key).unwrap());
    }
    let auth = TradeAuth::new(&cfg, secrets()).unwrap();
    out.push(("no mode", QfexExec::unprobed(auth, &cfg).unwrap()));
    out
}

fn subscribe(channel: &str, class: TrafficClass) -> Effect {
    Effect::Send {
        stream: TRADE,
        frame: WireSlice::plain(
            format!(r#"{{"type":"subscribe","params":{{"channels":["{channel}"]}}}}"#).into_bytes(),
        ),
        rpc: None,
        class,
        charge: RateCharge::one(OpKind::Subscribe, None),
    }
}

fn usd(nanos: i128) -> Money {
    Money::new(nanos, AssetSym::new("USD").unwrap())
}

fn balance(equity: i128, available: i128) -> Vec<(VenueMeta, ExecEvent)> {
    vec![(
        VenueMeta::NONE,
        ExecEvent::Balance {
            equity: usd(equity),
            available: usd(available),
        },
    )]
}

/// A `balance_response` with these members, the rest as QFEX's schema gives them.
fn snapshot(available: &str, order_margin: &str, position_margin: &str) -> String {
    format!(
        r#"{{"balance_response":{{"id":"77777777-7777-4777-8777-777777777777","user_id":"5a5a5a5a-0000-4000-8000-0000000000a1","deposit":1000.0,"realised_pnl":-1.25,"order_margin":{order_margin},"position_margin":{position_margin},"unrealised_pnl":0.5,"net_funding":0.0,"available_balance":{available},"referral_rewards":0.0,"builder_rewards":0.0,"fees":0.002}}}}"#
    )
}

/// Opens epoch `n` and answers its authentication; what the auth reply asked for.
fn opened(codec: &mut QfexExec, n: u64) -> Vec<Effect> {
    open(codec, n);
    let out = text(codec, AUTHENTICATED);
    assert!(out.events.is_empty() && out.result.is_ok(), "{out:?}");
    out.effects
}

/// Opens epoch `n` and confirms its three channels; what the last confirmation asked for.
fn authenticate(codec: &mut QfexExec, n: u64) -> Vec<Effect> {
    opened(codec, n);
    let mut last = Vec::new();
    for channel in CHANNELS {
        assert!(last.is_empty(), "{last:?}");
        last = text(codec, &confirm(channel)).effects;
    }
    last
}

/// The frame did nothing the session or its consumer hears: no event, no effect, no decode error.
fn quiet(out: &Out) -> bool {
    out.result.is_ok() && out.events.is_empty() && out.effects.is_empty()
}

fn ends(out: &Out) -> bool {
    matches!(out.effects.as_slice(), [Effect::Reconnect { .. }])
}

#[test]
fn only_production_reconnecting_asks_and_once_the_three_channels_are_confirmed() {
    let three: Vec<Effect> = CHANNELS
        .into_iter()
        .map(|channel| subscribe(channel, TrafficClass::Safety))
        .collect();
    // In any order, the confirmation that completes the three asks, beside the stream's report.
    for order in [[0, 1, 2], [2, 0, 1], [1, 2, 0]] {
        let mut codec = reconnecting();
        assert_eq!(opened(&mut codec, 1), three);
        for at in &order[..2] {
            assert!(quiet(&text(&mut codec, &confirm(CHANNELS[*at]))));
        }
        let out = text(&mut codec, &confirm(CHANNELS[order[2]]));
        assert_eq!(out.events, [(VenueMeta::NONE, authenticated())]);
        assert_eq!(out.effects, [subscribe(BALANCES, TrafficClass::Normal)]);
        // A repeat asks nothing again.
        assert!(quiet(&text(&mut codec, &confirm(CHANNELS[order[2]]))));
    }
    for (mode, mut codec) in others() {
        assert_eq!(opened(&mut codec, 1), three, "{mode}");
        for channel in CHANNELS {
            let out = text(&mut codec, &confirm(channel));
            assert!(out.effects.is_empty(), "{mode}: {out:?}");
        }
    }
}

#[test]
fn the_balances_replies_end_nothing() {
    let mut codec = reconnecting();
    authenticate(&mut codec, 1);
    assert!(quiet(&text(&mut codec, &confirm(BALANCES))));
    assert!(quiet(&text(&mut codec, r#"{"unsubscribed":"balances"}"#)));
    let counts = codec.counts();
    assert_eq!((counts.subscribed, counts.unsubscribed), (3, 0));
    assert_eq!((counts.balance_replies, counts.balance_refusals), (2, 0));
    // Alone in its frame: private state beside one is never passed over.
    for name in ["subscribed", "unsubscribed"] {
        for state in STATE {
            let mut codec = reconnecting();
            authenticate(&mut codec, 1);
            let out = text(
                &mut codec,
                &format!(r#"{{"{name}":"balances","{state}":{{}}}}"#),
            );
            assert!(out.result.is_err(), "{name} {state}: {out:?}");
            assert_eq!(codec.counts().balance_replies, 0);
        }
    }

    // Every other mode: the confirmation is not recognised, and, saying nothing of an order, a
    // fill or a position, is passed over and counted (decision 0186).
    for (mode, mut codec) in others() {
        probe_harness::authenticate(&mut codec, 1);
        let out = text(&mut codec, &confirm(BALANCES));
        assert!(out.result.is_ok() && !ends(&out), "{mode}: {out:?}");
        assert_eq!(codec.counts().balance_replies, 0);
        assert_eq!(codec.counts().unknown_frames, 1, "{mode}");
    }
}

/// Every documented code but `RateLimited`, and one QFEX does not document.
fn codes() -> Vec<&'static str> {
    let documented = ErrCode::ALL.into_iter().map(ErrCode::wire);
    (documented.filter(|code| *code != "RateLimited"))
        .chain(["NotListed"])
        .collect()
}

#[test]
fn a_refused_balances_subscription_ends_nothing_whatever_its_code_or_shape() {
    // Echoed, echoed as a string or not at all, and one whose message holds an escape, which the
    // journal keeps whole before the arm is sent (decision 0134 item 2).
    let shapes = |code: &str| {
        [
            nested(code, r#""no""#, ASKED),
            flat(code, "null", ASKED),
            nested(code, r#""no""#, r#""subscribe""#),
            nested(code, r#""no""#, "{}"),
            format!(r#"{{"err":{{"error_code":"{code}"}}}}"#),
            nested(code, r#""needs \"view_balance\"""#, ASKED),
        ]
    };
    for code in codes() {
        for frame in shapes(code) {
            let mut codec = reconnecting();
            authenticate(&mut codec, 1);
            let out = text(&mut codec, &frame);
            assert!(quiet(&out), "{frame}: {out:?}");
            let counts = codec.counts();
            assert_eq!(counts.balance_refusals, 1, "{frame}");
            // Its code is counted as any err's is, but of one kept whole, which shows none.
            let known = ErrCode::ALL.into_iter().find(|known| known.wire() == code);
            let counted = known.map_or(counts.undocumented_errs, |code| counts.errs(code));
            assert_eq!(counted, u64::from(!frame.contains('\\')), "{frame}");
            // The epoch is open: a balance is still read, and a session's err still ends it.
            let out = text(&mut codec, &snapshot("1", "0", "0"));
            assert_eq!(out.events, balance(1_000_000_000, 1_000_000_000), "{frame}");
            let out = text(&mut codec, &nested("PermissionDenied", "null", "{}"));
            assert!(ends(&out), "{frame}: {out:?}");
            assert_eq!(codec.counts().balance_refusals, 1, "{frame}");
        }
    }

    // With the arm in flight, as a session has it: the refusal ends nothing and answers nothing,
    // and the arm's own ack still accepts it.
    for frame in codes().into_iter().flat_map(shapes) {
        let mut codec = reconnecting();
        authenticate(&mut codec, 1);
        encode(&mut codec, &ARM_ON, 2);
        assert!(quiet(&text(&mut codec, &frame)), "{frame}");
        assert_eq!(codec.counts().balance_refusals, 1, "{frame}");
        let out = text(&mut codec, &ack(ARM));
        assert!(
            matches!(out.events.as_slice(), [(_, ExecEvent::Outcome { .. })]),
            "{frame}: {out:?}"
        );
        assert_eq!(codec.counts().arm_accepted, 1, "{frame}");
    }

    // A refusal for rate holds its bucket as every such err does, and ends nothing either.
    let mut codec = reconnecting();
    authenticate(&mut codec, 1);
    let out = text(&mut codec, &nested("RateLimited", "null", ASKED));
    let held = Effect::RateLimited {
        stream: TRADE,
        charge: Some(RateCharge::one(OpKind::Subscribe, None)),
        retry_after: None,
    };
    assert_eq!((out.effects, out.result), (vec![held], Ok(())));
    assert_eq!(codec.counts().balance_refusals, 1);

    // Whatever was read of the subscription before, an err echoing it is its refusal: here one
    // that names no request, read as the refusal, then QFEX's own; and one after a balance.
    for before in [
        confirm(BALANCES),
        WHOLE.to_owned(),
        BARE.to_owned(),
        snapshot("1", "0", "0"),
    ] {
        let mut codec = reconnecting();
        authenticate(&mut codec, 1);
        assert_eq!(text(&mut codec, &before).result, Ok(()), "{before}");
        let out = text(&mut codec, &nested("PermissionDenied", "null", ASKED));
        assert!(quiet(&out), "{before}: {out:?}");
    }
}

/// An err naming no request, and a frame the journal keeps whole.
const BARE: &str = r#"{"err":{"error_code":"PermissionDenied"}}"#;
const WHOLE: &str = r#"{"err":{"error_code":"ServerError","message":"a \"b\"","incoming_message":{"type":"add_order"}}}"#;

/// Frames that are decode errors to every other mode, and to this one past the resync: one kept
/// whole; ones that repeat a member or are two envelopes; shapes QFEX's errors page does not give,
/// the `"type":"error"` its sample client reads among them; plain text; a frame of nothing; and balances that are no JSON, which
/// the journal blanks all but the first character of, so nothing tells one from a garbled fill.
const ODD: [&str; 14] = [
    WHOLE,
    r#"{"error":"no","error":"no"}"#,
    r#"{"err":{"error_code":"PermissionDenied","message":"a","message":"b"}}"#,
    r#"{"type":"Err","err":{"error_code":"PermissionDenied"}}"#,
    r#"{"err":"no"}"#,
    r#"{"type":"error","error_code":"PermissionDenied","message":"no"}"#,
    r#"{"error":"permission denied"}"#,
    r#"{"error":"balances"}"#,
    "permission denied",
    "5",
    "",
    r#"{"balance_response":{"available_balance":NaN,"order_margin":1,"position_margin":1}}"#,
    r#"{"balance_response":{"available_balance":1e400,"order_margin":1,"position_margin":1}}"#,
    r#"{"balance_response":{"available_balance":1,"#,
];

/// QFEX's errors page has an err quote the request only "when available", and no page says whether
/// QFEX confirms the subscription or sends a balance before it refuses it. So until the resync ends one frame that does not say what it answers is taken for the
/// refusal, whatever came before it, and no second.
#[test]
fn one_frame_that_does_not_say_what_it_answers_is_the_refusal_until_the_resync_ends() {
    let served = snapshot("1", "0", "0");
    let confirmed = confirm(BALANCES);
    let before: [&[&str]; 5] = [
        &[],
        &[&confirmed],
        &[r#"{"unsubscribed":"balances"}"#],
        &[&confirmed, &served],
        &[TWICE],
    ];
    for before in before {
        for first in ODD.into_iter().chain([BARE]) {
            for second in ODD.into_iter().chain([BARE]) {
                let mut codec = reconnecting();
                authenticate(&mut codec, 1);
                for frame in before {
                    assert_eq!(text(&mut codec, frame).result, Ok(()));
                }
                let out = text(&mut codec, first);
                assert!(quiet(&out), "{before:?} {first}: {out:?}");
                let out = text(&mut codec, second);
                assert!(ends(&out), "{second}: {out:?}");
                assert_eq!(out.result.is_err(), second != BARE, "{second}");
                assert_eq!(codec.counts().balance_refusals, 1);
            }
        }
    }
    // A binary frame is one the codec cannot read, too.
    let mut codec = reconnecting();
    authenticate(&mut codec, 1);
    let binary = RawFrame::Binary(BARE.as_bytes());
    assert!(quiet(&probe_harness::frame_with(
        &mut codec,
        binary,
        &specs()
    )));
    assert_eq!(codec.counts().balance_refusals, 1);
    // A RateLimited err naming no request is QFEX's word on the budget, and no refusal.
    let mut codec = reconnecting();
    authenticate(&mut codec, 1);
    let out = text(&mut codec, r#"{"err":{"error_code":"RateLimited"}}"#);
    assert!(
        matches!(out.effects.as_slice(), [Effect::RateLimited { .. }]),
        "{out:?}"
    );
    assert_eq!(codec.counts().balance_refusals, 0);
    assert!(quiet(&text(&mut codec, BARE)));
    assert_eq!(codec.counts().balance_refusals, 1);
}

/// Private state is never taken for the refusal, however odd: a decode error as ever, and beside
/// an err, one that ends the epoch as ever.
#[test]
fn private_state_not_as_documented_is_a_decode_error_while_a_refusal_may_come() {
    for state in STATE {
        for body in [r#"{"x":1,"x":1}"#, "null", r#"{"x":1}"#] {
            let mut codec = reconnecting();
            authenticate(&mut codec, 1);
            let frame = format!(r#"{{"{state}":{body}}}"#);
            let out = text(&mut codec, &frame);
            assert!(
                out.result.is_err() && out.events.is_empty(),
                "{frame}: {out:?}"
            );
            let counts = codec.counts();
            assert_eq!(
                (counts.balance_refusals, counts.balances_unread),
                (0, 0),
                "{frame}"
            );
        }
        // Bare, echoing the subscription, and in two envelopes (one that echoes too is kept whole,
        // so the codec cannot see what it names).
        let bare = r#""err":{"error_code":"PermissionDenied"}"#;
        let echoed =
            format!(r#""err":{{"error_code":"PermissionDenied","incoming_message":{ASKED}}}"#);
        let both = format!(r#""type":"Err",{bare}"#);
        for err in [bare, &echoed, &both] {
            let mut codec = reconnecting();
            authenticate(&mut codec, 1);
            let out = text(&mut codec, &format!(r#"{{{err},"{state}":{{}}}}"#));
            assert!(ends(&out), "{err} {state}: {out:?}");
            assert_eq!(codec.counts().balance_refusals, 0, "{err} {state}");
        }
    }
}

#[test]
fn an_err_that_is_not_the_balances_is_read_as_before() {
    // Before the three are confirmed nothing has asked for the balance: every err ends the epoch.
    for confirmed in 0..3 {
        let mut codec = reconnecting();
        opened(&mut codec, 1);
        for channel in &CHANNELS[..confirmed] {
            text(&mut codec, &confirm(channel));
        }
        let out = text(&mut codec, &nested("InvalidParameter", "null", ASKED));
        assert!(ends(&out), "{confirmed}: {out:?}");
        assert_eq!(codec.counts().balance_refusals, 0);
    }
    // One echoing another request, the subscription still unanswered: by its code, as ever.
    let arm = r#"{"type":"cancel_on_disconnect","params":{"cancel_on_disconnect":true}}"#;
    let place = r#"{"type":"add_order","params":{}}"#;
    for echo in [arm, place] {
        for code in [
            "PermissionDenied",
            "KycRequired",
            "TncRequired",
            "NotListed",
        ] {
            let mut codec = reconnecting();
            authenticate(&mut codec, 1);
            let out = text(&mut codec, &nested(code, "null", echo));
            assert!(ends(&out), "{code} {echo}: {out:?}");
            assert_eq!(codec.counts().balance_refusals, 0);
        }
    }
    // One that names no request, and a frame the codec cannot read or does not recognise, are read
    // as ever on an epoch that ended, one that has not asked yet, a balance come included, and one
    // that asks no more.
    let after_its_end = || {
        let mut codec = reconnecting();
        authenticate(&mut codec, 1);
        assert!(ends(&text(
            &mut codec,
            &nested("PermissionDenied", "null", place)
        )));
        codec
    };
    let not_asked_yet = || {
        let mut codec = reconnecting();
        authenticate(&mut codec, 1);
        opened(&mut codec, 2);
        codec
    };
    let a_balance_unasked = || {
        let mut codec = not_asked_yet();
        let out = text(&mut codec, &snapshot("1", "0", "0"));
        assert_eq!(out.events, balance(1_000_000_000, 1_000_000_000));
        codec
    };
    let asking_no_more = || {
        let mut codec = reconnecting();
        for n in 1..=3 {
            authenticate(&mut codec, n);
        }
        codec
    };
    let cases: [&dyn Fn() -> QfexExec; 4] = [
        &after_its_end,
        &not_asked_yet,
        &a_balance_unasked,
        &asking_no_more,
    ];
    for (at, make) in cases.iter().enumerate() {
        for frame in ODD.into_iter().chain([BARE]) {
            let mut codec = make();
            let out = text(&mut codec, frame);
            assert!(ends(&out), "{at} {frame}: {out:?}");
            // After an epoch's end a frame the codec can read is dropped, not refused.
            assert!(out.result.is_ok() || frame != BARE, "{at} {frame}");
            assert!(
                out.result.is_err() || at == 0 || frame == BARE,
                "{at} {frame}"
            );
            assert_eq!(codec.counts().balance_refusals, 0, "{at} {frame}");
        }
    }
    for make in &cases[1..] {
        let mut codec = make();
        let out = text(&mut codec, &nested("PermissionDenied", "null", ASKED));
        assert!(ends(&out), "{out:?}");
        assert_eq!(codec.counts().balance_refusals, 0);
    }
    // And under every other mode.
    for (mode, mut codec) in others() {
        probe_harness::authenticate(&mut codec, 1);
        let out = text(&mut codec, &nested("PermissionDenied", "null", ASKED));
        assert!(ends(&out), "{mode}: {out:?}");
        assert_eq!(codec.counts().balance_refusals, 0);
    }
}

/// Once the epoch's resync has ended, orders may be in flight, so no frame that does not say what
/// it answers is taken for the balance's refusal, a garbled balance and one still unanswered
/// included.
#[test]
fn past_the_resync_only_an_echoed_subscribe_is_the_balances_refusal() {
    for frame in ODD.into_iter().chain([BARE]) {
        let mut codec = resynced();
        let out = text(&mut codec, frame);
        assert!(ends(&out), "{frame}: {out:?}");
        assert_eq!(out.result.is_err(), frame != BARE, "{frame}");
        let counts = codec.counts();
        assert_eq!((counts.balance_refusals, counts.balances_unread), (0, 0));
    }
    let mut codec = resynced();
    let out = text(&mut codec, &nested("PermissionDenied", "null", ASKED));
    assert!(quiet(&out), "{out:?}");
    assert_eq!(codec.counts().balance_refusals, 1);
}

/// Runs the current epoch's resync to its end, flat and with no order open; `n` counts its calls.
fn finish_resync(codec: &mut QfexExec, n: u64) {
    let asked = probe_harness::resync(codec, n);
    let read = asked.effects.iter().find_map(|effect| match effect {
        Effect::Http { tag, .. } => Some(*tag),
        _ => None,
    });
    let first = text(codec, NO_ORDERS);
    let flat = HttpResponse {
        status: 200,
        headers: &[],
        body: FLAT.as_bytes(),
    };
    let last = probe_harness::http(codec, read.unwrap(), Ok(flat));
    let ended = |out: &Out| (out.events.iter()).any(|(_, e)| matches!(e, ExecEvent::ResyncEnd));
    assert!(ended(&first) || ended(&last), "{first:?} {last:?}");
}

const NO_ORDERS: &str = r#"{"all_orders_response":{"orders":[],"twaps":[]}}"#;
const FLAT: &str = r#"{"balance":{},"positions":[]}"#;

/// A codec whose first epoch's resync ended, its balances subscription confirmed and no balance
/// come.
fn resynced() -> QfexExec {
    let mut codec = reconnecting();
    authenticate(&mut codec, 1);
    text(&mut codec, &confirm(BALANCES));
    finish_resync(&mut codec, 2);
    codec
}

/// The bound on what the balance may cost: whatever QFEX answers before the connection ends, a
/// confirmation, a refusal of any shape, a balance or nothing, two epochs in a row that ended
/// before both a balance had come and the resync had ended are the last to ask.
#[test]
fn two_epochs_in_a_row_that_came_to_nothing_are_the_last_to_ask() {
    let asked = [subscribe(BALANCES, TrafficClass::Normal)];
    let refusal = nested("PermissionDenied", "null", ASKED);
    let rated = nested("RateLimited", "null", ASKED);
    let confirmed = confirm(BALANCES);
    let served = snapshot("1", "0", "0");
    let answers: [&[&str]; 10] = [
        &[],
        &[&confirmed],
        &[&refusal],
        &[&rated],
        &[BARE],
        &[WHOLE],
        &[&confirmed, &refusal],
        &[&confirmed, &served],
        &[&confirmed, &served, BARE],
        &[TWICE, &refusal],
    ];
    for answer in answers {
        let mut codec = reconnecting();
        for n in 1..=5 {
            let sent = authenticate(&mut codec, n);
            if n <= u64::from(BALANCES_TRIES) {
                assert_eq!(sent, asked, "{answer:?}, epoch {n}");
                for frame in answer {
                    assert_eq!(text(&mut codec, frame).result, Ok(()), "{answer:?}");
                }
            } else {
                assert_eq!(sent, [], "{answer:?}, epoch {n}");
            }
        }
    }
    // One that came to nothing, then one whose balance came, unreadable included, before its
    // resync's end or after it, and though a refusal came too: the count starts again.
    let mut codec = reconnecting();
    let mut n = 0;
    let mut epoch = |codec: &mut QfexExec| {
        n += 1;
        authenticate(codec, n)
    };
    for balance in [&served, r#"{"balance_response":null}"#, TWICE] {
        for resync_first in [false, true] {
            assert_eq!(epoch(&mut codec), asked);
            assert_eq!(epoch(&mut codec), asked);
            if resync_first {
                finish_resync(&mut codec, 100);
            }
            text(&mut codec, balance);
            if !resync_first {
                finish_resync(&mut codec, 100);
            }
            assert!(quiet(&text(&mut codec, &refusal)));
        }
    }
    // A resync that ends with no balance is one that came to nothing.
    for _ in 0..BALANCES_TRIES {
        assert_eq!(epoch(&mut codec), asked);
        finish_resync(&mut codec, 100);
    }
    for _ in 0..3 {
        assert_eq!(epoch(&mut codec), []);
        finish_resync(&mut codec, 100);
        // One that comes all the same is read, and asks for nothing more.
        assert_eq!(text(&mut codec, &served).events.len(), 1);
    }
    // An epoch that never asked, its authentication or its confirmations unanswered, counts for
    // nothing, and does not break the row.
    let mut codec = reconnecting();
    for n in 1..=5 {
        open(&mut codec, n);
    }
    assert_eq!(authenticate(&mut codec, 6), asked);
    for n in 7..=9 {
        opened(&mut codec, n);
    }
    assert_eq!(authenticate(&mut codec, 10), asked);
    assert_eq!(authenticate(&mut codec, 11), []);
    // A balance that comes before it is asked for is one that came.
    let mut codec = reconnecting();
    for n in 1..=4 {
        opened(&mut codec, n);
        text(&mut codec, &served);
        for channel in &CHANNELS[..2] {
            text(&mut codec, &confirm(channel));
        }
        assert_eq!(text(&mut codec, &confirm(CHANNELS[2])).effects, asked);
        finish_resync(&mut codec, 100);
    }
}

#[test]
fn a_balance_response_is_the_accounts_balance_in_usd_nanos() {
    let mut codec = reconnecting();
    authenticate(&mut codec, 1);
    // 963.42 free, 27.08 and 10 held: equity 1000.5.
    let out = text(&mut codec, &snapshot("963.42", "27.08", "10.0"));
    assert_eq!(out.result, Ok(()));
    assert!(out.effects.is_empty());
    assert_eq!(out.events, balance(1_000_500_000_000, 963_420_000_000));

    for (written, nanos) in [
        // Exponents, and digits past the nano dropped, never rounded up.
        ("9.6342e2", 963_420_000_000),
        ("1E+1", 10_000_000_000),
        ("0.0000000019", 1),
        ("-0.0000000019", -1),
        ("0.99999999999999999999", 999_999_999),
        ("12345678.123456789123", 12_345_678_123_456_789),
        ("-250.5", -250_500_000_000),
        ("5e-9", 5),
        ("5e-10", 0),
        ("-5e-10", 0),
        ("0.00012e3", 120_000_000),
        // What a venue's floating-point sums leave of zero, past a Decimal's 28 places.
        ("1.4210854715202004e-14", 0),
        ("-3.552713678800501e-15", 0),
        ("0e999999", 0),
        ("0.0", 0),
        ("-0", 0),
        ("0e-99999999999999999999", 0),
    ] {
        let out = text(&mut codec, &snapshot(written, "0", "0"));
        assert_eq!(out.events, balance(nanos, nanos), "{written}");
        let out = text(&mut codec, &snapshot("1", written, "0"));
        assert_eq!(out.events, balance(1_000_000_000 + nanos, 1_000_000_000));
        let out = text(&mut codec, &snapshot("1", "0", written));
        assert_eq!(out.events, balance(1_000_000_000 + nanos, 1_000_000_000));
    }
    assert_eq!(codec.counts().balances_unread, 0);

    // The largest amount a balance holds, and no larger one, nor a sum past it.
    let most = 10_i128.pow(38);
    let out = text(&mut codec, &snapshot("1e29", "0", "0"));
    assert_eq!(out.events, balance(most, most));
    for (available, order, position) in [
        ("2e29", "0", "0"),
        ("1e29", "1e29", "0"),
        ("0", "1e29", "1e29"),
    ] {
        let out = text(&mut codec, &snapshot(available, order, position));
        assert!(quiet(&out), "{available} {order} {position}: {out:?}");
    }
    assert_eq!(codec.counts().balances_unread, 3);

    // A member QFEX adds beside the body changes nothing.
    let beside = snapshot("1", "2", "3").replacen('{', r#"{"sent_at":5,"#, 1);
    let out = text(&mut codec, &beside);
    assert_eq!(out.events, balance(6_000_000_000, 1_000_000_000));
    // Private state beside one is never passed over: the frame is read as any other.
    for state in STATE {
        for body in [snapshot("1", "2", "3"), TWICE.to_owned()] {
            let mut codec = reconnecting();
            authenticate(&mut codec, 1);
            text(&mut codec, &snapshot("1", "0", "0"));
            let beside = body.replacen('{', &format!(r#"{{"{state}":{{}},"#), 1);
            let after = format!(r#"{},"{state}":{{}}}}"#, &body[..body.len() - 1]);
            for frame in [beside, after] {
                let out = text(&mut codec, &frame);
                assert!(
                    out.result.is_err() && out.events.is_empty(),
                    "{frame}: {out:?}"
                );
            }
        }
    }
}

/// The envelopes QFEX's private state comes in.
const STATE: [&str; 7] = [
    "order_response",
    "fill_response",
    "all_orders_response",
    "user_trades",
    "user_trades_response",
    "position_response",
    "get_order_response",
];

/// A `balance_response` that repeats a member.
const TWICE: &str = r#"{"balance_response":{"available_balance":1,"order_margin":1,"position_margin":1,"fees":1,"fees":1}}"#;

#[test]
fn a_balance_response_not_as_documented_pushes_nothing_and_is_no_decode_error() {
    let mut codec = reconnecting();
    authenticate(&mut codec, 1);
    let misshapen = [
        r#"{"balance_response":{"order_margin":1,"position_margin":1}}"#,
        r#"{"balance_response":{"available_balance":1,"position_margin":1}}"#,
        r#"{"balance_response":{"available_balance":1,"order_margin":1}}"#,
        r#"{"balance_response":{"available_balance":"1","order_margin":1,"position_margin":1}}"#,
        r#"{"balance_response":{"available_balance":null,"order_margin":1,"position_margin":1}}"#,
        r#"{"balance_response":{"available_balance":1e40,"order_margin":1,"position_margin":1}}"#,
        r#"{"balance_response":{"available_balance":1e300,"order_margin":1,"position_margin":1}}"#,
        r#"{"balance_response":{"available_balance":1e-99999999999999999999,"order_margin":1,"position_margin":1}}"#,
        r#"{"balance_response":{"available_balance":0.000000000001e-9223372036854775808,"order_margin":1,"position_margin":1}}"#,
        TWICE,
        r#"{"sent_at":5,"balance_response":{"available_balance":1,"fees":1,"fees":1}}"#,
        r#"{"balance_response":[]}"#,
        r#"{"balance_response":"x"}"#,
        r#"{"balance_response":null}"#,
    ];
    for frame in misshapen {
        let out = text(&mut codec, frame);
        assert!(quiet(&out), "{frame}: {out:?}");
    }
    let counts = codec.counts();
    assert_eq!(counts.balances_unread, misshapen.len() as u64);
    assert_eq!(counts.balances, 0);
    // The next one reads.
    let out = text(&mut codec, &snapshot("1", "0", "0"));
    assert_eq!(out.events, balance(1_000_000_000, 1_000_000_000));

    // Every other mode does not recognise the frame and passes it over, counted (decision 0186).
    for (mode, mut codec) in others() {
        probe_harness::authenticate(&mut codec, 1);
        let out = text(&mut codec, &snapshot("1", "0", "0"));
        assert!(out.result.is_ok() && out.events.is_empty(), "{mode}");
        assert!(!ends(&out), "{mode}: {out:?}");
        assert_eq!(codec.counts().unknown_frames, 1, "{mode}");
    }
    for (mode, mut codec) in others() {
        probe_harness::authenticate(&mut codec, 1);
        let out = text(&mut codec, TWICE);
        assert!(out.result.is_err() && ends(&out), "{mode}: {out:?}");
        assert_eq!(codec.counts().balances_unread, 0);
    }
    // And so does one before the authentication is answered, and once the epoch has ended.
    let mut codec = reconnecting();
    open(&mut codec, 1);
    for _ in 0..2 {
        let out = text(&mut codec, TWICE);
        assert!(out.result.is_err() && ends(&out), "{out:?}");
    }
}

/// The steps of epoch `n` up to its three confirmations.
fn steps(n: u64) -> Vec<Step> {
    let mut steps = vec![Step::Open(n), Step::frame(AUTHENTICATED)];
    steps.extend(CHANNELS.iter().map(|c| Step::Frame(confirm(c))));
    steps
}

#[test]
fn the_journal_keeps_a_balances_numbers_and_replay_reads_the_same_balance() {
    let mut steps = steps(1);
    steps.push(Step::Frame(confirm(BALANCES)));
    steps.push(Step::frame(TWICE));
    steps.push(Step::Frame(snapshot("963.42", "27.08", "10.0")));
    // Live and replayed from its journal alike (the harness asserts it).
    let (codec, outs, disk) = run_twice_on(&specs(), reconnecting, &steps);
    assert_eq!(
        outs.last().unwrap().events,
        balance(1_000_500_000_000, 963_420_000_000)
    );
    let counts = codec.counts();
    assert_eq!((counts.balances, counts.balances_unread), (1, 1));
    // Its ids are blanked, its numbers kept (decision 0179 item 5).
    let kept = disk.frames.last().unwrap();
    assert!(kept.contains(r#""available_balance":963.42"#), "{kept}");
    assert!(!kept.contains("77777777"), "{kept}");
    assert!(!kept.contains("5a5a5a5a"), "{kept}");
}

/// Replay reads each refusal, one kept whole and one that is no JSON included, the epochs that
/// came to nothing and the one that did not as the live run did: the harness asserts the two
/// alike, counts too.
#[test]
fn replay_reads_the_refusals_and_the_giving_up_alike() {
    let served = |n: u64, nth: usize| {
        let mut all = steps(n);
        all.extend([
            Step::Frame(snapshot("1", "0", "0")),
            Step::Resync(n),
            Step::frame(NO_ORDERS),
            Step::Http {
                nth,
                status: 200,
                body: FLAT.to_owned(),
            },
        ]);
        all
    };
    let refusals = [
        nested("PermissionDenied", r#""no""#, ASKED),
        nested("PermissionDenied", r#""needs \"view_balance\"""#, ASKED),
        r#"{"err":{"error_code":"NotListed"}}"#.to_owned(),
        "permission denied".to_owned(),
        r#"{"error":"permission denied"}"#.to_owned(),
    ];
    for refusal in &refusals {
        // Refused, served, refused, refused, and no more.
        let mut all = Vec::new();
        for n in 1..=6 {
            if n == 2 {
                all.extend(served(n, 0));
                continue;
            }
            all.extend(steps(n));
            if n < 5 {
                all.push(Step::Frame(refusal.clone()));
            }
        }
        let (codec, outs, disk) = run_twice_on(&specs(), reconnecting, &all);
        assert_eq!(codec.counts().balance_refusals, 3, "{refusal}");
        assert_eq!(codec.counts().balances, 1, "{refusal}");
        let asks = |out: &&Out| out.effects == [subscribe(BALANCES, TrafficClass::Normal)];
        assert_eq!(outs.iter().filter(asks).count(), 4, "{refusal}");
        let whole = |kept: &String| !kept.is_empty() && kept.bytes().all(|b| b == b'2');
        assert_eq!(disk.frames.iter().any(whole), refusal.contains('\\'));
    }
}
