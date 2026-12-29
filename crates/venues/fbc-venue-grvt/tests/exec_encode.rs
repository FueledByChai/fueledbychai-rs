//! FBC-llua (decisions 0003, 0194, 0196 and 0197): what GRVT's order entry declares, and each
//! command it takes as the one frame it becomes. Every form equals its golden in
//! `fixtures/grvt/exec/requests/` byte for byte, twice, each time from a fresh [`GrvtOrders`];
//! `oracle.py` there wrote the goldens with Python's standard library, so only the client id in
//! them, which fbc-core mints, comes from code of ours. Every form the capabilities do not declare,
//! and every value that cannot be written exactly, is refused with its reason, nothing sent, signed
//! or kept.

mod common;
mod orders;
mod signing_vectors;

use std::time::Duration;

use common::{BTC, BTC_NAME, DOGE, ETH, ETH_NAME, btc_px, btc_qty};
use fbc_core::{
    AckModel, AmendOrder, CancelOnDisconnect, CancelOrder, CancelScope, Channel, ClientIdFormat,
    ConfigError, ConfigScope, ConnKey, DeadManScope, DeadManTimer, Decimal, Effect, Effects,
    EncodeCtx, ExecCaps, Feature, FieldUnit, FillCaps, FillSource, InstrumentId, InstrumentSpec,
    LimitScope, Lots, NewOrder, NonceBlock, NonceScope, NotSentReason, OpKind, OrderKind,
    OrderKindTag, OrderRef, OrderingKey, PathEdge, PathMark, PathRecorder, PathStage, PathStamps,
    RateCharge, RefKind, RpcCall, RpcId, Side, SigningParams, SizeStep, SnapshotReads,
    SnapshotSource, Support, TagSet, Ticks, Tif, TifTag, TrafficClass, VenueCommand, VenueFeeSign,
    VenueNativeId, WallNs,
};
use fbc_runtime::{RateLimiter, Request, SafetyReserve};
use fbc_venue_grvt::exec::{
    self, GrvtOrders, KEY_ORDER_EXPIRY, KEY_RPC_TIMEOUT, ORDER_STREAM, probe_fence,
};
use fbc_venue_grvt::sign::{AssetId, Order, SubAccountId, TimeInForce};
use fbc_venue_grvt::{KEY_EXEC_MODE, MODE_ORDERS, MODE_PRODUCTION_PROBE};
use orders::{
    Desk, NONCE, OID, START, SUB_ACCOUNT, TIMEOUT, both, cancel, config, ctx, dead_man,
    each_command, fixture, ioc, order, ours, query, sale, signer, text, vid,
};
use serde_json::Value;

/// The request the goldens are numbered.
const RPC: u64 = 41;

/// [`config`]'s expiry.
const HOUR: i64 = 3_600_000_000_000;

fn place(order: NewOrder) -> VenueCommand {
    VenueCommand::Place(order)
}

fn limit(order: NewOrder, px: &str) -> NewOrder {
    let kind = OrderKind::Limit { px: btc_px(px) };
    NewOrder { kind, ..order }
}

/// Every form taken, under its golden's name.
fn forms() -> Vec<(&'static str, VenueCommand)> {
    let sell = |order, qty: &str, px| NewOrder {
        side: Side::Sell,
        qty: btc_qty(qty),
        reduce_only: true,
        reducing: true,
        ..limit(order, px)
    };
    vec![
        ("place_post_only", place(order())),
        (
            "place_good_till_time",
            place(NewOrder {
                post_only: false,
                ..order()
            }),
        ),
        ("place_ioc", place(ioc())),
        ("place_reduce_only", place(sell(order(), "3", "63100"))),
        (
            "place_reduce_only_ioc",
            place(sell(ioc(), "0.002", "61000")),
        ),
        ("cancel", cancel(both())),
        ("cancel", cancel(OrderRef::Venue(vid(OID)))),
        ("cancel_by_client", cancel(ours())),
        ("dead_man", dead_man(30_000)),
        ("query", query(both())),
        ("query", query(OrderRef::Venue(vid(OID)))),
        ("query_by_client", query(ours())),
    ]
}

#[test]
fn each_frame_equals_its_golden_twice() {
    let mut names = std::collections::BTreeSet::new();
    for (name, cmd) in forms() {
        let golden = fixture(&format!("requests/{name}.json"));
        for _ in 0..2 {
            assert_eq!(Desk::new().send(RPC, &cmd), golden, "{name}");
        }
        names.insert(name);
    }
    let dir = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../../fixtures/grvt/exec/requests"
    );
    let goldens = std::fs::read_dir(dir).unwrap().filter(|entry| {
        let path = entry.as_ref().unwrap().path();
        path.extension().is_some_and(|e| e == "json")
    });
    assert_eq!(goldens.count(), names.len(), "a golden no form is held to");
}

/// What GRVT hashes is what the frame says: the order read back from each frame, signed again, has
/// the frame's own signature. A size, price, side, flag, nonce or expiry written from any other
/// value than the one signed would not. And each is the one asked for, on either market.
#[test]
fn what_is_signed_is_what_is_sent() {
    let mut read = 0;
    for (name, cmd) in forms() {
        let VenueCommand::Place(new) = &cmd else {
            continue;
        };
        // Each market's hash, decimals, size step and tick, as the REST fixture gives them.
        for (inst, asset, decimals, name_of, step, tick) in [
            (BTC, "0xfbc001", 8, BTC_NAME, "0.002", "0.2"),
            (ETH, "0xfbc003", 10, ETH_NAME, "0.01", "0.05"),
        ] {
            let frame = Desk::new().send(RPC, &place(NewOrder { inst, ..*new }));
            let frame: Value = serde_json::from_str(&frame).unwrap();
            let sent = &frame["params"]["order"];
            let (leg, sig) = (&sent["legs"][0], &sent["signature"]);
            let word = |v: &Value| v.as_str().unwrap().to_owned();
            let again = Order {
                sub_account: SubAccountId::parse(&word(&sent["sub_account_id"])).unwrap(),
                time_in_force: match word(&sent["time_in_force"]).as_str() {
                    "GOOD_TILL_TIME" => TimeInForce::GoodTillTime,
                    "IMMEDIATE_OR_CANCEL" => TimeInForce::ImmediateOrCancel,
                    other => panic!("{other}"),
                },
                post_only: sent["post_only"].as_bool().unwrap(),
                reduce_only: sent["reduce_only"].as_bool().unwrap(),
                asset: AssetId::from_hex(asset).unwrap(),
                base_decimals: decimals,
                side: match leg["is_buying_asset"].as_bool().unwrap() {
                    true => Side::Buy,
                    false => Side::Sell,
                },
                size: word(&leg["size"]).parse().unwrap(),
                limit_price: word(&leg["limit_price"]).parse().unwrap(),
                nonce: sig["nonce"].as_u64().unwrap().try_into().unwrap(),
                expires: WallNs(word(&sig["expiration"]).parse().unwrap()),
            };
            let signed = signer().sign(&again, WallNs(START)).unwrap();
            assert_eq!(
                (word(&sig["r"]), word(&sig["s"]), sig["v"].as_u64()),
                (signed.r_hex(), signed.s_hex(), Some(signed.v().into())),
                "{name}"
            );
            assert_eq!(word(&sig["signer"]), signer().address().as_str());
            // And it is the order asked for.
            assert_eq!(word(&leg["instrument"]), name_of);
            let of =
                |count: i64, unit: &str| Decimal::from(count) * unit.parse::<Decimal>().unwrap();
            let OrderKind::Limit { px } = new.kind else {
                panic!("{new:?}");
            };
            assert_eq!(again.size, of(new.qty.get(), step), "{name}");
            assert_eq!(again.limit_price, of(px.0, tick), "{name}");
            assert_eq!(
                (again.nonce, again.expires),
                (NONCE as u32, WallNs(START + HOUR))
            );
            assert_eq!(again.side, new.side);
            assert_eq!(
                (again.post_only, again.reduce_only),
                (new.post_only, new.reduce_only)
            );
            read += 1;
        }
    }
    assert_eq!(read, 10);
}

/// GRVT's page writes `r` and `s` with `0x` in its examples and forbids it beside error 2006. The
/// examples are followed, as GRVT's own SDK follows them.
#[test]
fn a_signatures_two_halves_are_sent_with_their_prefix() {
    let frame: Value = serde_json::from_str(&Desk::new().send(RPC, &place(order()))).unwrap();
    for half in ["r", "s"] {
        let half = frame["params"]["order"]["signature"][half]
            .as_str()
            .unwrap();
        assert!(half.starts_with("0x") && half.len() == 66, "{half}");
    }
}

#[test]
fn each_effect_names_its_request_with_its_class_charge_and_timeout() {
    let [post, cancel, timer, query] = each_command();
    let reducing = place(NewOrder {
        reducing: true,
        reduce_only: true,
        ..order()
    });
    let VenueCommand::Cancel(elsewhere) = cancel.clone() else {
        unreachable!()
    };
    let elsewhere = VenueCommand::Cancel(CancelOrder {
        inst: ETH,
        ..elsewhere
    });
    let mut quick = config();
    quick.insert(KEY_RPC_TIMEOUT, "700ms");
    let cases = [
        (post, TrafficClass::Normal, OpKind::Place, Some(BTC)),
        (
            place(sale()),
            TrafficClass::Normal,
            OpKind::Place,
            Some(ETH),
        ),
        (reducing, TrafficClass::Safety, OpKind::Place, Some(BTC)),
        (cancel, TrafficClass::Safety, OpKind::Cancel, Some(BTC)),
        (elsewhere, TrafficClass::Safety, OpKind::Cancel, Some(ETH)),
        (timer, TrafficClass::Safety, OpKind::CancelAll, None),
        (query, TrafficClass::Safety, OpKind::Query, Some(BTC)),
    ];
    let timeouts = [(config(), TIMEOUT), (quick, Duration::from_millis(700))];
    for ((cmd, class, op, inst), (cfg, timeout)) in cases
        .iter()
        .flat_map(|case| timeouts.iter().map(move |set| (case.clone(), set)))
    {
        assert_eq!(cmd.traffic_class(), class, "{cmd:?}");
        let sent = Desk::of(cfg).try_at(RPC, &cmd, &ctx(1_000)).unwrap().0;
        let Effect::Send {
            stream,
            rpc,
            class: sent_class,
            charge,
            ..
        } = &sent
        else {
            panic!("{sent:?}");
        };
        let call = RpcCall {
            id: RpcId(RPC),
            timeout: *timeout,
        };
        assert_eq!((*stream, *rpc), (ORDER_STREAM, Some(call)));
        assert_eq!((*sent_class, *charge), (class, RateCharge::one(op, inst)));
    }
}

/// The account and the signer are kept out of every printed form of a frame; the bytes sent hold
/// them, and no other part is marked. A signature is kept as it is (decision 0006).
#[test]
fn a_frame_marks_the_account_and_the_signer_and_nothing_else() {
    let signer = signer().address().as_str().to_owned();
    for (name, cmd) in forms() {
        let sent = Desk::new().try_send(RPC, &cmd).unwrap();
        let Effect::Send { frame, .. } = &sent else {
            panic!("{sent:?}");
        };
        let bytes = frame.bytes();
        let marked: Vec<&str> = frame
            .redactions()
            .iter()
            .map(|r| std::str::from_utf8(&bytes[r.start as usize..r.end as usize]).unwrap())
            .collect();
        match cmd {
            VenueCommand::Place(_) => assert_eq!(marked, [SUB_ACCOUNT, &signer], "{name}"),
            _ => assert_eq!(marked, [SUB_ACCOUNT], "{name}"),
        }
        let shown = format!("{sent:?}");
        assert!(!shown.contains(SUB_ACCOUNT), "{name}");
        assert!(!shown.contains(&signer), "{name}");
    }
}

/// `cmd` refused for `why`, and nothing kept: a later answer under its number is nobody's.
fn refused(desk: &mut Desk, cmd: &VenueCommand, why: NotSentReason) {
    assert_eq!(desk.try_send(RPC, cmd), Err(why), "{cmd:?}");
    let answer = orders::to(RPC, &orders::reply("cancel"));
    assert!(!desk.take(&answer).held, "{cmd:?}");
}

#[test]
fn a_form_the_capabilities_do_not_declare_is_refused_unsent() {
    let mut desk = Desk::new();
    let amend = AmendOrder {
        target: both(),
        inst: BTC,
        side: Side::Buy,
        tif: Tif::Gtc,
        channel: Channel::Public,
        post_only: true,
        reduce_only: false,
        reducing: false,
        px: Ticks(6_200_000),
        qty: Lots::new(150).unwrap(),
        cum_filled: Lots::ZERO,
    };
    let VenueCommand::Cancel(one) = cancel(both()) else {
        unreachable!()
    };
    for cmd in [
        place(NewOrder {
            kind: OrderKind::Market,
            ..ioc()
        }),
        place(NewOrder {
            tif: Tif::Fok,
            ..ioc()
        }),
        place(NewOrder {
            tif: Tif::Fok,
            ..order()
        }),
        place(NewOrder {
            channel: Channel::Rpi,
            ..order()
        }),
        VenueCommand::PlaceBatch(vec![order()]),
        VenueCommand::Amend(amend),
        VenueCommand::CancelMany(vec![one]),
        VenueCommand::CancelAll(CancelScope::Account),
        VenueCommand::CancelAll(CancelScope::Instrument(BTC)),
        VenueCommand::ArmCancelOnDisconnect(true),
        VenueCommand::ArmCancelOnDisconnect(false),
        VenueCommand::RefreshDeadMan {
            timer: DeadManTimer::Instrument(BTC),
            ttl: Duration::from_secs(30),
        },
        VenueCommand::FeeQuery,
    ] {
        refused(&mut desk, &cmd, NotSentReason::Unsupported);
    }
}

/// The signer signs a post-only IOC when asked, so nothing past the encoder refuses one.
#[test]
fn a_post_only_ioc_is_a_flag_conflict_whichever_way_it_faces() {
    for side in [Side::Buy, Side::Sell] {
        for reduce_only in [false, true] {
            let both = NewOrder {
                side,
                reduce_only,
                post_only: true,
                ..ioc()
            };
            refused(
                &mut Desk::new(),
                &place(both.clone()),
                NotSentReason::FlagConflict,
            );
            assert_eq!(marks(&place(both)), (false, vec![]));
        }
    }
    let conflicts = exec::caps().order.flag_conflicts;
    assert_eq!(conflicts, [(Feature::PostOnly, Feature::Ioc)]);
}

/// The specs with BTC's changed.
fn respecified(change: impl FnOnce(&mut InstrumentSpec)) -> Desk {
    let mut desk = Desk::new();
    let mut spec = desk.specs.get(BTC).unwrap().clone();
    change(&mut spec);
    desk.specs.insert(spec);
    desk
}

#[test]
fn a_value_that_cannot_be_written_exactly_is_refused_unsent() {
    let raw = |px| NewOrder {
        kind: OrderKind::Limit { px: Ticks(px) },
        ..order()
    };
    let qty = |lots| NewOrder {
        qty: Lots::new(lots).unwrap(),
        ..order()
    };
    let unlisted = InstrumentId::new(99);
    for cmd in [
        place(raw(0)),
        place(raw(-1)),
        place(raw(i64::MAX)),
        place(qty(0)),
        place(qty(i64::MAX)),
        place(NewOrder {
            inst: unlisted,
            ..order()
        }),
        dead_man(0),
        dead_man(1_999),
        dead_man(2_001),
        dead_man(300_001),
        dead_man(301_000),
        VenueCommand::RefreshDeadMan {
            timer: DeadManTimer::Account,
            ttl: Duration::new(30, 1),
        },
    ] {
        refused(&mut Desk::new(), &cmd, NotSentReason::Unencodable);
    }
    for id in [
        "0x",
        "0x00",
        "00",
        "a1",
        "0xg1",
        "0X0d",
        "0x0d0e00000000000000000000000000a1a",
        r#"0x1","x":""#,
    ] {
        // Our own id does not stand in for one that cannot be sent.
        for target in [
            OrderRef::Venue(vid(id)),
            OrderRef::Both(orders::cid(0), vid(id)),
        ] {
            for cmd in [cancel(target.clone()), query(target)] {
                refused(&mut Desk::new(), &cmd, NotSentReason::Unencodable);
            }
        }
    }
}

#[test]
fn the_longest_and_shortest_ids_and_timers_are_sent() {
    for id in ["0x1", "0xFfFfFfFfFfFfFfFfFfFfFfFfFfFfFfFf"] {
        let sent = Desk::new().send(RPC, &cancel(OrderRef::Venue(vid(id))));
        assert!(sent.contains(&format!(r#""order_id":"{id}"}}"#)), "{sent}");
    }
    for ms in [2_000, 300_000] {
        let sent = Desk::new().send(RPC, &dead_man(ms));
        let length = format!(r#""countdown_time":"{ms}"}}"#);
        assert!(sent.contains(&length), "{sent}");
    }
}

/// The market must carry what the signature needs, and a size GRVT's number of decimals holds.
#[test]
fn a_market_that_cannot_be_signed_for_is_refused_unsent() {
    let changes: [fn(&mut InstrumentSpec); 6] = [
        |s| s.native_id = None,
        |s| s.native_id = Some(VenueNativeId::Number(7)),
        |s| s.native_id = Some(VenueNativeId::Text("0xnothex".into())),
        |s| s.signing = None,
        // 0.25 is finer than one decimal.
        |s| {
            s.signing = Some(SigningParams::AssetDecimals {
                underlying: 1,
                settlement: 6,
            })
        },
        |s| s.size_step = SizeStep::new(Decimal::MAX).unwrap(),
    ];
    for change in changes {
        refused(
            &mut respecified(change),
            &place(order()),
            NotSentReason::Unencodable,
        );
    }
    // A cancel and a query need none of it, so a market lost from the table keeps no order.
    for cmd in [
        cancel(both()),
        cancel(ours()),
        query(both()),
        dead_man(2_000),
    ] {
        let mut desk = Desk::new();
        desk.specs = fbc_core::SpecTable::new();
        assert!(desk.try_send(RPC, &cmd).is_ok(), "{cmd:?}");
    }
}

/// GRVT reads an `id` of zero as none, and holds one in 32 bits. The codec keeps the last of those for
/// its own requests.
#[test]
fn a_request_number_grvt_cannot_give_back_is_refused_unsent() {
    for cmd in each_command() {
        for rpc in [0, 0xf000_0000, u64::from(u32::MAX), 1 << 32, u64::MAX] {
            assert_eq!(
                Desk::new().try_send(rpc, &cmd),
                Err(NotSentReason::Unencodable)
            );
        }
        let most = 0xefff_ffff;
        let sent = Desk::new().send(most, &cmd);
        assert!(sent.ends_with(&format!(r#""id":{most}}}"#)), "{sent}");
    }
}

/// A place spends the one nonce its context reserved and says which; nothing else spends any.
#[test]
fn a_place_says_which_nonce_it_used() {
    let with = |nonces: Vec<u64>| EncodeCtx {
        nonces: NonceBlock::new(nonces),
        ..ctx(0)
    };
    for nonce in [0, 7, NONCE, u64::from(u32::MAX)] {
        let sent = Desk::new().try_at(RPC, &place(order()), &with(vec![nonce]));
        let (effect, receipt) = sent.unwrap();
        assert_eq!(receipt.nonces(), [(0, nonce)]);
        assert!(text(&effect).contains(&format!(r#""nonce":{nonce}}}"#)));
    }
    for nonces in [vec![], vec![1 << 32]] {
        let sent = Desk::new().try_at(RPC, &place(order()), &with(nonces));
        assert_eq!(sent.unwrap_err(), NotSentReason::Unencodable);
    }
    let [_, others @ ..] = each_command();
    for cmd in others {
        let (_, receipt) = Desk::new().try_at(RPC, &cmd, &with(vec![])).unwrap();
        assert_eq!(receipt.nonces(), []);
    }
}

/// The expiry counts from the wall time of the encode, as long as the consumer set.
#[test]
fn an_order_expires_the_set_time_after_its_encode() {
    let day = 86_400_000_000_000;
    for (set, ns) in [("1ms", 1_000_000), ("2592000000ms", 30 * day)] {
        let mut cfg = config();
        cfg.insert(KEY_ORDER_EXPIRY, set);
        for secs in [0, 90] {
            let (effect, _) = Desk::of(&cfg)
                .try_at(RPC, &place(order()), &ctx(secs))
                .unwrap();
            let expiry = START + secs * 1_000_000_000 + ns;
            let expected = format!(r#""expiration":"{expiry}""#);
            assert!(text(&effect).contains(&expected), "{expected}");
        }
    }
    // A clock too near the end of its range has no expiry to give.
    let late = EncodeCtx {
        wall: WallNs(i64::MAX - 1),
        ..ctx(0)
    };
    let sent = Desk::new().try_at(RPC, &place(order()), &late);
    assert_eq!(sent.unwrap_err(), NotSentReason::Unencodable);
}

#[derive(Default)]
struct Marks(Vec<PathMark>);

impl PathRecorder for Marks {
    fn mark(&mut self, mark: PathMark) {
        self.0.push(mark);
    }
}

/// Whether `cmd` was sent, and the marks its encode made.
fn marks(cmd: &VenueCommand) -> (bool, Vec<PathMark>) {
    let Desk {
        mut orders, specs, ..
    } = Desk::new();
    let (mut marks, mut fx) = (Marks::default(), Effects::new());
    let mut t = PathStamps::new(&mut marks);
    let sent = orders.encode(cmd, RpcId(RPC), &specs, &ctx(0), &mut t, &mut fx);
    (sent.is_ok(), marks.0)
}

/// Every check comes before the signature (decision 0034 marks each signer call): a place sent is
/// signed once, one refused not at all, and nothing else is signed.
#[test]
fn a_refused_place_is_never_signed() {
    let once = [PathEdge::Start, PathEdge::End].map(|edge| PathMark {
        stage: PathStage::Sign,
        edge,
    });
    assert_eq!(marks(&place(order())), (true, once.to_vec()));
    let [_, others @ ..] = each_command();
    for cmd in others {
        assert_eq!(marks(&cmd), (true, vec![]), "{cmd:?}");
    }
    let empty = NewOrder {
        qty: Lots::ZERO,
        ..order()
    };
    let fok = NewOrder {
        tif: Tif::Fok,
        ..order()
    };
    for refused in [empty, fok] {
        assert_eq!(
            marks(&place(refused.clone())),
            (false, vec![]),
            "{refused:?}"
        );
    }
}

/// Order requests under `mode`, with BTC's spec changed.
fn under(mode: &str, change: impl FnOnce(&mut InstrumentSpec)) -> Desk {
    let mut cfg = config();
    cfg.insert(KEY_EXEC_MODE, mode);
    let mut desk = Desk::of(&cfg);
    let mut spec = desk.specs.get(BTC).unwrap().clone();
    change(&mut spec);
    desk.specs.insert(spec);
    desk
}

fn of(order: NewOrder, px: &str, lots: i64) -> NewOrder {
    NewOrder {
        qty: Lots::new(lots).unwrap(),
        ..limit(order, px)
    }
}

/// On GRVT's production a buy is at most the smallest number of steps worth twice the smallest order
/// value at its own limit, or the smallest order where that is larger (decision 0200 item 2). BTC's step
/// is 0.002 and its smallest value 130, so at 65000 two steps are worth exactly twice it, and one tick
/// lower they are not.
#[test]
fn production_probe_refuses_a_buy_past_its_fence() {
    let as_listed = |_: &mut InstrumentSpec| {};
    let least_is_ten = |spec: &mut InstrumentSpec| spec.min_size = Lots::new(10).unwrap();
    let finer = |spec: &mut InstrumentSpec| {
        // Half of a nano past two steps' worth at 65000.
        spec.min_notional.as_mut().unwrap().nanos += 1;
    };
    type Change = fn(&mut InstrumentSpec);
    let cases: [(Change, &str, i64); 7] = [
        (as_listed, "65000", 2),
        (as_listed, "64999.8", 3),
        (as_listed, "0.2", 650_000),
        (as_listed, "13000000", 1),
        (least_is_ten, "65000", 10),
        (least_is_ten, "13000", 10),
        (finer, "65000", 3),
    ];
    for (change, px, most) in cases {
        let mut desk = under(MODE_PRODUCTION_PROBE, change);
        let spec = desk.specs.get(BTC).unwrap();
        assert_eq!(probe_fence(spec, btc_px(px)), Lots::new(most), "{px}");
        // A reducing buy is held to it like any other.
        let reducing = NewOrder {
            reduce_only: true,
            reducing: true,
            ..ioc()
        };
        for form in [order(), ioc(), reducing] {
            let past = place(of(form.clone(), px, most + 1));
            refused(&mut desk, &past, NotSentReason::Unsupported);
            // `orders` sends it, as it sends any size.
            assert!(under(MODE_ORDERS, change).try_send(5, &past).is_ok());
            for within in [1, most] {
                let within = place(of(form.clone(), px, within));
                assert!(desk.try_send(6, &within).is_ok(), "{px} {within:?}");
            }
        }
    }
}

/// And nothing leaves but a post-only buy that rests, a buy IOC, and a reduce-only sell IOC, whatever
/// its size, since its limit bounds nothing.
#[test]
fn production_probe_sends_two_kinds_of_order_alone() {
    let sell = NewOrder {
        side: Side::Sell,
        reduce_only: true,
        reducing: true,
        ..ioc()
    };
    let refused_forms = [
        // A sell that may open a position, though its caller says it reduces one.
        NewOrder {
            reduce_only: false,
            ..sell.clone()
        },
        NewOrder {
            reduce_only: false,
            reducing: false,
            ..sell.clone()
        },
        // A reducing sell that rests.
        NewOrder {
            tif: Tif::Gtc,
            post_only: true,
            ..sell.clone()
        },
        NewOrder {
            tif: Tif::Gtc,
            ..sell.clone()
        },
        // A buy that rests and may take.
        NewOrder {
            post_only: false,
            ..order()
        },
        NewOrder {
            post_only: false,
            reduce_only: true,
            reducing: true,
            ..order()
        },
    ];
    let mut desk = under(MODE_PRODUCTION_PROBE, |_| {});
    for form in refused_forms {
        let cmd = place(of(form, "65000", 1));
        refused(&mut desk, &cmd, NotSentReason::Unsupported);
        assert_eq!(desk.orders.expired(WallNs(i64::MAX)), [], "nothing is held");
        assert!(Desk::new().try_send(5, &cmd).is_ok(), "{cmd:?}");
    }
    for lots in [1, 1_000_000] {
        assert!(
            desk.try_send(6, &place(of(sell.clone(), "0.2", lots)))
                .is_ok()
        );
    }
    // Whatever is no place goes out as ever.
    let [_, others @ ..] = each_command();
    for cmd in others {
        assert!(desk.try_send(7, &cmd).is_ok(), "{cmd:?}");
    }
    // No smallest value, no fence: no buy, and still a sell that closes.
    let mut none = under(MODE_PRODUCTION_PROBE, |spec| spec.min_notional = None);
    for buy in [order(), ioc()] {
        let buy = place(of(buy, "65000", 1));
        refused(&mut none, &buy, NotSentReason::Unsupported);
        assert!(
            under(MODE_ORDERS, |spec| spec.min_notional = None)
                .try_send(5, &buy)
                .is_ok()
        );
    }
    assert!(none.try_send(8, &place(of(sell, "65000", 1))).is_ok());
}

/// A value no text of ours holds, so a refusal that showed it would be told.
const LEAK: &str = "made-up-value";

#[test]
fn each_setting_is_required_and_refused_by_its_key_alone() {
    let new = |cfg: &fbc_core::VenueConfig| {
        let account = SubAccountId::parse(SUB_ACCOUNT).unwrap();
        GrvtOrders::new(cfg, signer(), account).map(|_| ())
    };
    assert_eq!(new(&config()), Ok(()));
    let too_long = ["2592000001ms", "99999999999999ms"];
    for (key, more) in [(KEY_ORDER_EXPIRY, &too_long[..]), (KEY_RPC_TIMEOUT, &[])] {
        let mut cfg = common::config();
        for field in exec::FIELDS.iter().filter(|f| f.key != key) {
            cfg.insert(field.key, "1000ms");
        }
        assert_eq!(new(&cfg), Err(ConfigError::Missing(key)));
        for bad in ["0ms", "5", "5s", "1.5ms", LEAK].iter().chain(more) {
            let mut cfg = config();
            cfg.insert(key, bad);
            let err = new(&cfg).unwrap_err();
            assert!(
                matches!(err, ConfigError::Invalid { key: named, .. } if named == key),
                "{bad}: {err:?}"
            );
            assert!(!format!("{err} {err:?}").contains(LEAK));
        }
    }
    let listed: Vec<_> = exec::FIELDS
        .iter()
        .map(|f| (f.key, f.scope, f.unit))
        .collect();
    assert_eq!(
        listed,
        [
            (KEY_ORDER_EXPIRY, ConfigScope::Account, FieldUnit::Duration),
            (KEY_RPC_TIMEOUT, ConfigScope::Process, FieldUnit::Duration),
        ]
    );
}

#[test]
fn the_capabilities_are_those_the_requests_have() {
    let ExecCaps {
        order,
        fills,
        max_conn_lifetime,
    } = exec::caps();
    assert_eq!(order.kinds, TagSet::of(&[OrderKindTag::Limit]));
    assert_eq!(order.tifs, TagSet::of(&[TifTag::Gtc, TifTag::Ioc]));
    assert_eq!(order.channels, TagSet::of(&[Channel::Public]));
    assert!(order.post_only && order.reduce_only);
    assert_eq!(order.amend, None);
    let named = TagSet::of(&[RefKind::Venue, RefKind::Client]);
    assert_eq!((order.cancel_refs, order.query_refs), (named, named));
    assert!(order.cancel_before_ack && !order.cancel_is_signed);
    assert_eq!((order.batch_place, order.batch_cancel), (None, None));
    assert_eq!(order.cancel_all_account, Support::Unsupported);
    assert_eq!(order.cancel_all_instrument, Support::Unsupported);
    assert_eq!(
        order.cancel_on_disconnect,
        CancelOnDisconnect::DeadMan {
            scope: DeadManScope::Account,
            min_ttl: Duration::from_secs(2),
            max_ttl: Duration::from_secs(300),
        }
    );
    let window = Duration::from_secs(10);
    assert_eq!(
        order.ack,
        AckModel::TwoPhase {
            risk_reject_window: window
        }
    );
    assert_eq!(order.client_id, ClientIdFormat::U64);
    assert!(order.cid_echoed_on_events);
    assert_eq!(order.nonce_scope, NonceScope::Random);
    assert_eq!(order.ordering_key, OrderingKey::VenueTs);
    // An order's absence from a snapshot proves nothing.
    assert_eq!(order.snapshot_source, SnapshotSource::Untrustworthy);
    assert_eq!(order.snapshot_reads, SnapshotReads::Separate);
    assert_eq!(order.snapshot_lag_bound, window);
    assert_eq!(order.resync_on_demand, Support::Native);
    assert!(order.events_echo_flags);
    assert_eq!(
        fills,
        FillCaps {
            source: FillSource::Native,
            liquidity_flag: true,
            realized_pnl: true,
            realized_funding: false,
            fee_sign: VenueFeeSign::PositiveIsCost,
            fee_asset_reported: true,
            fill_id: true,
            replays_fills_on_reconnect: false,
        }
    );
    assert_eq!(max_conn_lifetime, None);
}

const CONN: ConnKey = ConnKey { conn: 0, epoch: 1 };

/// 260 creates a market and 2,600 cancels in ten seconds, through the runtime's own limiter: one
/// market's creates never spend another's, and none spends a cancel's.
#[tokio::test(start_paused = true)]
async fn the_limits_are_grvts_budgets() {
    let of = |op| {
        exec::limits()
            .iter()
            .filter(|l| l.ops.iter().any(|o| o == op))
            .map(|l| (l.scope, l.units, l.per.as_secs()))
            .collect::<Vec<_>>()
    };
    assert_eq!(of(OpKind::Place), [(LimitScope::Pair, 260, 10)]);
    assert_eq!(of(OpKind::Cancel), [(LimitScope::Account, 2_600, 10)]);
    assert_eq!(of(OpKind::CancelAll), of(OpKind::Cancel));
    // Tier 1's, the lowest.
    assert_eq!(of(OpKind::Query), [(LimitScope::Account, 50, 10)]);
    assert_eq!(of(OpKind::Rest), [(LimitScope::Account, 25, 10)]);
    assert_eq!(of(OpKind::Subscribe), [(LimitScope::Account, 30, 60)]);

    let reserve = SafetyReserve::percent(20).unwrap();
    let limiter = RateLimiter::new(&exec::limits(), reserve).unwrap();
    let mut desk = Desk::new();
    let now = tokio::time::Instant::now();
    let mut sent = |cmd: &VenueCommand| {
        let request = Request::of(&desk.try_send(RPC, cmd).unwrap()).unwrap();
        limiter.charge(now, CONN, &[request]).is_ok()
    };
    // Normal traffic stops at the reserve, 208 of the 260, and a reducing order does not.
    for inst in [BTC, ETH, DOGE] {
        let post = |reducing| {
            place(NewOrder {
                inst,
                reducing,
                ..order()
            })
        };
        let places = (0..300).take_while(|_| sent(&post(false))).count();
        assert_eq!(places, 208, "{inst:?}");
        let reducing = (0..300).take_while(|_| sent(&post(true))).count();
        assert_eq!(reducing, 52, "{inst:?}");
    }
    let [_, cancel, timer, query] = each_command();
    let cancels = (0..3_000)
        .take_while(|i| sent(if i % 2 == 0 { &cancel } else { &timer }))
        .count();
    assert_eq!(cancels, 2_600, "the timer spends the cancels' budget");
    let queries = (0..300).take_while(|_| sent(&query)).count();
    assert_eq!(queries, 50);
}
