//! FBC-b4l1, decision 0179: under `production_reconnecting` QFEX's trade codec subscribes the
//! `balances` channel and pushes each `balance_response` as the account's balance.
//!
//! - **The subscription.** The auth reply sends a fourth subscribe frame, `balances`, after the
//!   three of `CHANNELS`, charged and classed as they are; `production_supervised`, the probe modes
//!   and no mode send the three alone (item 1).
//! - **It gates nothing.** The stream is reported authenticated on the last of the three
//!   confirmations, whether or not `balances` is confirmed, before them or after; its
//!   confirmation and an `unsubscribed` naming it are counted and end nothing. In every other mode
//!   a `balances` confirmation is still a frame the codec does not recognise (item 2).
//! - **The balance.** A `balance_response` pushes `ExecEvent::Balance` in USD nanos: `available`
//!   its `available_balance`, `equity` that plus `order_margin` and `position_margin`, each
//!   rounded toward zero to the nano, exponents read exactly. One missing any of the three, or
//!   with one that is no number, is a decode error that keeps the epoch and pushes nothing (item
//!   3). Every other mode leaves the frame unrecognised.
//! - **The journal** keeps a `balance_response`'s numbers in clear and blanks its `id` and
//!   `user_id`, so replay pushes the balance the live run pushed (item 4); `tests/signing.rs` holds
//!   the fixture's redacted paths through the journal.
//!
//! QFEX's trade AsyncAPI (<https://docs.qfex.com/websocket/trade.yaml>, read 2026-12-15) gives the
//! shapes: `SubscribeBalanceCommand` and `BalanceResponse` with its `BalancePayload`. Every frame
//! here is synthetic.

#[allow(dead_code)]
mod probe_harness;

use fbc_core::{
    AssetSym, Effect, ExecEvent, Money, OpKind, RateCharge, TrafficClass, VenueMeta, WireSlice,
};
use fbc_venue_qfex::auth::TradeAuth;
use fbc_venue_qfex::exec::{BALANCES, CHANNELS, QfexExec};
use fbc_venue_qfex::probe::{KEY_EXEC_MODE, PRODUCTION_RECONNECTING, PRODUCTION_SUPERVISED};

use probe_harness::{
    AUTHENTICATED, SUB, authenticated, confirm, every_mode, loopback, open, probe_on, secrets,
    text, with,
};

fn reconnecting() -> QfexExec {
    let cfg = with(loopback(SUB), KEY_EXEC_MODE, PRODUCTION_RECONNECTING);
    QfexExec::supervised(TradeAuth::new(&cfg, secrets()).unwrap(), &cfg).unwrap()
}

fn supervised() -> QfexExec {
    let cfg = with(loopback(SUB), KEY_EXEC_MODE, PRODUCTION_SUPERVISED);
    QfexExec::supervised(TradeAuth::new(&cfg, secrets()).unwrap(), &cfg).unwrap()
}

/// Every codec that decodes QFEX's frames but `production_reconnecting`.
fn others() -> Vec<(&'static str, QfexExec)> {
    let mut out = vec![("production_supervised", supervised())];
    for cfg in every_mode(SUB) {
        if cfg.get(KEY_EXEC_MODE).is_some() {
            out.push(("a probe mode", probe_on(&cfg)));
        }
    }
    out
}

fn subscribe(channel: &str) -> Effect {
    Effect::Send {
        stream: fbc_venue_qfex::exec::TRADE,
        frame: WireSlice::plain(
            format!(r#"{{"type":"subscribe","params":{{"channels":["{channel}"]}}}}"#).into_bytes(),
        ),
        rpc: None,
        class: TrafficClass::Safety,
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

/// Opens epoch 1 and answers its authentication; what the auth reply asked for.
fn opened(codec: &mut QfexExec) -> Vec<Effect> {
    open(codec, 1);
    let out = text(codec, AUTHENTICATED);
    assert!(out.events.is_empty() && out.result.is_ok(), "{out:?}");
    out.effects
}

/// Opens epoch 1 and authenticates it under `production_reconnecting`.
fn authenticate(codec: &mut QfexExec) {
    opened(codec);
    for channel in CHANNELS {
        text(codec, &confirm(channel));
    }
}

#[test]
fn only_production_reconnecting_subscribes_the_balances_channel_last() {
    let mut codec = reconnecting();
    let want: Vec<Effect> = CHANNELS
        .into_iter()
        .chain([BALANCES])
        .map(subscribe)
        .collect();
    assert_eq!(opened(&mut codec), want);

    for (mode, mut codec) in others() {
        let want: Vec<Effect> = CHANNELS.into_iter().map(subscribe).collect();
        assert_eq!(opened(&mut codec), want, "{mode}");
    }
}

#[test]
fn the_balances_confirmation_gates_nothing_and_its_replies_end_nothing() {
    let report = vec![(VenueMeta::NONE, authenticated())];
    // Confirmed first, last or never: the third of CHANNELS reports the stream.
    for balances_at in [Some(0), Some(3), None] {
        let mut codec = reconnecting();
        opened(&mut codec);
        let mut confirms: Vec<&str> = CHANNELS.to_vec();
        if let Some(at) = balances_at {
            confirms.insert(at, BALANCES);
        }
        let mut reports = 0;
        for channel in confirms {
            let out = text(&mut codec, &confirm(channel));
            assert!(out.result.is_ok() && out.effects.is_empty(), "{out:?}");
            if out.events == report {
                assert_ne!(channel, BALANCES);
                reports += 1;
            } else {
                assert!(out.events.is_empty(), "{out:?}");
            }
        }
        assert_eq!(reports, 1, "{balances_at:?}");
        let unsubscribed = text(&mut codec, r#"{"unsubscribed":"balances"}"#);
        assert!(unsubscribed.effects.is_empty() && unsubscribed.events.is_empty());
        assert!(unsubscribed.result.is_ok());
        let counts = codec.counts();
        assert_eq!(counts.subscribed, 3);
        assert_eq!(counts.unsubscribed, 0);
        assert_eq!(counts.balance_replies, u64::from(balances_at.is_some()) + 1);
    }

    // Every other mode: the confirmation is not recognised and ends the epoch, as before.
    for (mode, mut codec) in others() {
        probe_harness::authenticate(&mut codec, 1);
        let out = text(&mut codec, &confirm(BALANCES));
        assert!(out.result.is_err(), "{mode}: {out:?}");
        assert!(
            matches!(out.effects.as_slice(), [Effect::Reconnect { .. }]),
            "{mode}: {out:?}"
        );
        assert_eq!(codec.counts().balance_replies, 0);
    }
}

#[test]
fn a_balance_response_is_the_accounts_balance_in_usd_nanos() {
    let mut codec = reconnecting();
    authenticate(&mut codec);
    // 963.42 free, 27.08 and 10 held: equity 1000.5.
    let out = text(&mut codec, &snapshot("963.42", "27.08", "10.0"));
    assert_eq!(out.result, Ok(()));
    assert!(out.effects.is_empty());
    assert_eq!(out.events, balance(1_000_500_000_000, 963_420_000_000));

    // Exponents read exactly, and a value finer than the nano rounded toward zero.
    let out = text(&mut codec, &snapshot("9.6342e2", "0.0000000019", "1E1"));
    assert_eq!(out.events, balance(973_420_000_001, 963_420_000_000));
    let out = text(&mut codec, &snapshot("-0.0000000019", "0", "0"));
    assert_eq!(out.events, balance(-1, -1));

    // QFEX's default for an account with nothing cached: all zeros.
    let out = text(&mut codec, &snapshot("0", "0", "0"));
    assert_eq!(out.events, balance(0, 0));
    assert_eq!(codec.counts().balances, 4);

    // Before the stream is reported authenticated too: QFEX sends one right after its
    // confirmation.
    let mut early = reconnecting();
    opened(&mut early);
    let out = text(&mut early, &snapshot("1", "2", "3"));
    assert_eq!(out.events, balance(6_000_000_000, 1_000_000_000));
}

#[test]
fn a_balance_response_not_as_documented_pushes_nothing_and_keeps_the_epoch() {
    let mut codec = reconnecting();
    authenticate(&mut codec);
    let missing = [
        r#"{"balance_response":{"order_margin":1,"position_margin":1}}"#,
        r#"{"balance_response":{"available_balance":1,"position_margin":1}}"#,
        r#"{"balance_response":{"available_balance":1,"order_margin":1}}"#,
        r#"{"balance_response":{"available_balance":"1","order_margin":1,"position_margin":1}}"#,
        r#"{"balance_response":{"available_balance":null,"order_margin":1,"position_margin":1}}"#,
        r#"{"balance_response":[]}"#,
        r#"{"balance_response":"x"}"#,
    ];
    for frame in missing {
        let out = text(&mut codec, frame);
        assert!(out.result.is_err(), "{frame}");
        assert!(
            out.events.is_empty() && out.effects.is_empty(),
            "{frame}: {out:?}"
        );
    }
    assert_eq!(codec.counts().balances, 0);
    // The epoch is still open: the next one reads.
    let out = text(&mut codec, &snapshot("1", "0", "0"));
    assert_eq!(out.events, balance(1_000_000_000, 1_000_000_000));

    // Every other mode does not recognise the frame and ends the epoch.
    for (mode, mut codec) in others() {
        probe_harness::authenticate(&mut codec, 1);
        let out = text(&mut codec, &snapshot("1", "0", "0"));
        assert!(out.result.is_err() && out.events.is_empty(), "{mode}");
        assert!(
            matches!(out.effects.as_slice(), [Effect::Reconnect { .. }]),
            "{mode}: {out:?}"
        );
    }
}

#[test]
fn the_journal_keeps_a_balances_numbers_and_replay_reads_the_same_balance() {
    use probe_harness::{Step, run_twice_on, specs};
    let mut steps = vec![Step::Open(1), Step::frame(AUTHENTICATED)];
    steps.extend(
        CHANNELS
            .iter()
            .chain([&BALANCES])
            .map(|c| Step::Frame(confirm(c))),
    );
    steps.push(Step::Frame(snapshot("963.42", "27.08", "10.0")));
    // Live and replayed from its journal alike (the harness asserts it).
    let (codec, outs, disk) = run_twice_on(&specs(), reconnecting, &steps);
    assert_eq!(
        outs.last().unwrap().events,
        balance(1_000_500_000_000, 963_420_000_000)
    );
    assert_eq!(codec.counts().balances, 1);
    // Its ids are blanked, its numbers kept (decision 0179 item 4).
    let kept = disk.frames.last().unwrap();
    assert!(kept.contains(r#""available_balance":963.42"#), "{kept}");
    assert!(!kept.contains("77777777"), "{kept}");
    assert!(!kept.contains("5a5a5a5a"), "{kept}");
}
