//! FBC-7pvr (decisions 0003, 0180, 0181 and 0182): what Monaco's order entry declares, and each
//! command it takes as the one signed request it becomes. Every request form equals its golden in
//! `fixtures/monaco/exec/requests/` byte for byte, twice, each time from a fresh [`MonacoOrders`]
//! and a fresh session at one instant; `oracle.py` there wrote the goldens with Python's standard
//! library, so only the client id in them, which fbc-core mints, comes from code of ours. Every
//! form the capabilities do not declare, and every value that cannot be written exactly, is refused
//! with its reason, nothing sent and nothing kept.

mod common;
mod orders;
mod sign_in;
mod signing_vectors;

use std::time::Duration;

use common::{BTC, BTC_ID, DOGE, ETH};
use fbc_core::{
    AckModel, AmendOrder, CancelOnDisconnect, CancelScope, Channel, Charset, ClientIdFormat,
    ConfigError, ConfigScope, ConnKey, DeadManTimer, Decimal, Effect, Effects, ExecCaps, ExecEvent,
    Feature, FillCaps, FillSource, HttpMethod, HttpRequest, HttpTag, InstrumentId, InstrumentSpec,
    LimitScope, Lots, NewOrder, NonceScope, NotSentReason, OpKind, OrderKind, OrderKindTag,
    OrderRef, OrderingKey, PathEdge, PathMark, PathRecorder, PathStage, PathStamps, RateCharge,
    RefKind, RpcId, Side, SizeStep, SnapshotReads, SnapshotSource, SpecTable, StreamId,
    SubmitOutcome, Support, TagSet, Ticks, Tif, TifTag, TrafficClass, VenueCommand, VenueFactory,
    VenueFeeSign, VenueNativeId, Via,
};
use fbc_runtime::{RateLimiter, Request, SafetyReserve};
use fbc_venue_monaco::Monaco;
use fbc_venue_monaco::auth::{Round, SignInCycle};
use fbc_venue_monaco::exec::{self, KEY_LEVERAGE, KEY_MARGIN_MODE, MonacoOrders};
use orders::{
    Desk, OID, answer, both, cancel, config, dead_man, each_command, fixture, ioc, order, query,
    reply, vid,
};
use sign_in::{Rig, TIMEOUT};

/// A request as the goldens write one.
fn written(req: &HttpRequest) -> String {
    let method = match req.method {
        HttpMethod::Get => "GET",
        HttpMethod::Post => "POST",
        other => panic!("{other:?}"),
    };
    let mut text = format!("{method} {}\n", req.url.as_str());
    for h in &req.headers {
        let mark = if h.redact { "[redacted] " } else { "" };
        text.push_str(&format!("{mark}{}: {}\n", h.name, h.value));
    }
    text.push('\n');
    text.push_str(std::str::from_utf8(req.body.bytes()).unwrap());
    text
}

fn golden(name: &str) -> String {
    fixture(&format!("requests/{name}.http"))
}

fn limit(order: NewOrder, px: i64) -> NewOrder {
    let kind = OrderKind::Limit { px: Ticks(px) };
    NewOrder { kind, ..order }
}

fn place(order: NewOrder) -> VenueCommand {
    VenueCommand::Place(order)
}

/// Every request form, and the command each comes from.
fn forms() -> Vec<(&'static str, VenueCommand)> {
    let reduce = NewOrder {
        side: Side::Sell,
        reduce_only: true,
        ..ioc()
    };
    let gtc = NewOrder {
        inst: ETH,
        side: Side::Sell,
        qty: Lots::new(1_250).unwrap(),
        tif: Tif::Gtc,
        ..limit(ioc(), 50_000)
    };
    let resting = NewOrder {
        tif: Tif::Gtc,
        post_only: true,
        ..reduce.clone()
    };
    vec![
        ("place_post_only", place(order())),
        ("place_gtc", place(gtc)),
        ("place_ioc", place(limit(ioc(), 6_200_051))),
        ("place_reduce_only", place(limit(reduce, 6_199_999))),
        (
            "place_reduce_only_post_only",
            place(limit(resting, 6_200_100)),
        ),
        ("cancel", VenueCommand::Cancel(cancel(both()))),
        ("dead_man", dead_man(BTC, 30_000)),
        ("query", VenueCommand::Query(query(both()))),
    ]
}

#[test]
fn each_request_equals_its_golden_twice() {
    for _ in 0..2 {
        for (name, cmd) in forms() {
            let (_, req) = Desk::new().send(1, &cmd);
            assert_eq!(written(&req), golden(name), "{name}");
            assert!(req.url.redactions().is_empty(), "{name}");
            assert!(req.body.redactions().is_empty(), "{name}");
        }
        // The other margin mode, at a leverage with a fraction and zeros after it.
        let mut cfg = config();
        cfg.insert(KEY_MARGIN_MODE, "cross");
        cfg.insert(KEY_LEVERAGE, "2.50");
        let (_, req) = Desk::of(&cfg).send(1, &place(order()));
        assert_eq!(written(&req), golden("place_cross"));
    }
}

#[test]
fn a_command_names_its_order_by_the_venues_id_with_or_without_ours() {
    let venue = OrderRef::Venue(vid(OID));
    for (name, cmd) in [
        ("cancel", VenueCommand::Cancel(cancel(venue.clone()))),
        ("query", VenueCommand::Query(query(venue))),
    ] {
        let (_, req) = Desk::new().send(1, &cmd);
        assert_eq!(written(&req), golden(name));
    }
}

#[test]
fn each_effect_names_its_request_with_its_tag_class_charge_and_timeout() {
    let charges = [
        (OpKind::Place, TrafficClass::Normal),
        (OpKind::Cancel, TrafficClass::Safety),
        (OpKind::CancelAll, TrafficClass::Safety),
        (OpKind::Query, TrafficClass::Safety),
    ];
    let mut desk = Desk::new();
    for (i, (cmd, (op, class))) in each_command().iter().zip(charges).enumerate() {
        let rpc = i as u64 + 9;
        let Effect::Http {
            tag,
            rpc: named,
            timeout,
            class: labelled,
            charge,
            ..
        } = desk.try_send(rpc, cmd).unwrap()
        else {
            panic!("{cmd:?} is one HTTP request");
        };
        assert_eq!(tag, HttpTag((1 << 62) + rpc));
        assert!(MonacoOrders::owns_request(tag));
        assert_eq!(named, Some(RpcId(rpc)));
        assert_eq!(timeout, TIMEOUT);
        assert_eq!(labelled, cmd.traffic_class());
        assert_eq!(labelled, class, "{op:?}");
        assert_eq!(charge, RateCharge::one(op, Some(BTC)));
    }
}

/// The two ranges of tags never meet: the sign-in's have the top bit, an order request's have the
/// next one and not the top one, so no tag is both, and a request id that would reach either bit
/// is refused.
#[test]
fn an_order_requests_tag_is_never_the_sign_ins() {
    let last = (1u64 << 62) - 1;
    let mut desk = Desk::new();
    for rpc in [0, 1, last] {
        let (tag, _) = desk.send(rpc, &place(order()));
        assert!(MonacoOrders::owns_request(tag) && !SignInCycle::owns_request(tag));
    }
    for rpc in [last + 1, 1 << 63, u64::MAX] {
        let refused = desk.try_send(rpc, &place(order()));
        assert_eq!(refused, Err(NotSentReason::Unencodable), "{rpc}");
    }
    for round in [Round::Challenge, Round::Verify, Round::Owners, Round::Open] {
        let tag = Rig::at(round).sent.unwrap().tag;
        assert!(SignInCycle::owns_request(tag) && !MonacoOrders::owns_request(tag));
    }
    // Each end of both ranges, and of what is in neither.
    for (tag, ours, sign_ins) in [
        (0, false, false),
        (last, false, false),
        (1 << 62, true, false),
        ((1 << 63) - 1, true, false),
        (1 << 63, false, true),
        (3 << 62, false, true),
        (u64::MAX, false, true),
    ] {
        assert_eq!(MonacoOrders::owns_request(HttpTag(tag)), ours, "{tag:x}");
        assert_eq!(SignInCycle::owns_request(HttpTag(tag)), sign_ins, "{tag:x}");
    }
}

/// `cmd` refused for `why` with nothing sent, and nothing kept: an answer to the request it would
/// have been, a success in shape, is an answer to no request held.
fn refused(desk: &mut Desk, cmd: &VenueCommand, why: NotSentReason) {
    assert_eq!(desk.try_send(5, cmd), Err(why), "{cmd:?}");
    let tag = HttpTag((1 << 62) + 5);
    let read = desk.take(tag, answer(200, reply("place_resting").as_bytes()));
    let unknown = ExecEvent::Outcome {
        rpc: RpcId(5),
        item: None,
        outcome: SubmitOutcome::Unknown,
    };
    assert_eq!(read.events, [unknown], "{cmd:?}");
}

#[test]
fn a_form_the_capabilities_do_not_declare_is_refused_unsent() {
    let ours = || OrderRef::Client(orders::cid(0));
    let mut by_nonce = cancel(ours());
    by_nonce.placement_nonce = Some(4);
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
    let undeclared = [
        place(NewOrder {
            kind: OrderKind::Market,
            ..ioc()
        }),
        place(NewOrder {
            tif: Tif::Fok,
            ..ioc()
        }),
        place(NewOrder {
            channel: Channel::Rpi,
            ..order()
        }),
        VenueCommand::PlaceBatch(vec![order()]),
        VenueCommand::Amend(amend),
        VenueCommand::CancelMany(vec![cancel(both())]),
        VenueCommand::CancelAll(CancelScope::Account),
        VenueCommand::CancelAll(CancelScope::Instrument(BTC)),
        VenueCommand::ArmCancelOnDisconnect(true),
        VenueCommand::ArmCancelOnDisconnect(false),
        VenueCommand::FeeQuery,
        VenueCommand::Cancel(cancel(ours())),
        VenueCommand::Cancel(by_nonce),
        VenueCommand::Query(query(ours())),
    ];
    let mut desk = Desk::new();
    for cmd in &undeclared {
        refused(&mut desk, cmd, NotSentReason::Unsupported);
    }
    let crossing = place(NewOrder {
        tif: Tif::Ioc,
        ..order()
    });
    refused(&mut desk, &crossing, NotSentReason::FlagConflict);
}

/// On production no place above the pair's smallest order leaves, whatever its form, and the rest go
/// out as ever (decision 0193).
#[test]
fn production_probe_refuses_a_place_above_the_smallest() {
    let mut cfg = config();
    cfg.insert(exec::KEY_EXEC_MODE, exec::MODE_PRODUCTION_PROBE);
    let mut desk = Desk::of(&cfg);
    let least = desk.specs.get(BTC).unwrap().min_size;
    let above = Lots::new(least.get() + 1).unwrap();
    let forms = |qty| {
        let reduce = NewOrder {
            reduce_only: true,
            reducing: true,
            ..ioc()
        };
        [order(), ioc(), reduce].map(|form| place(NewOrder { qty, ..form }))
    };
    for cmd in &forms(above) {
        refused(&mut desk, cmd, NotSentReason::Unsupported);
        // `orders` sends it.
        assert!(Desk::new().try_send(5, cmd).is_ok(), "{cmd:?}");
    }
    for cmd in &forms(least) {
        assert!(desk.try_send(6, cmd).is_ok(), "{cmd:?}");
    }
    let cancel = VenueCommand::Cancel(cancel(both()));
    assert!(desk.try_send(7, &cancel).is_ok());
}

/// What the capabilities declare of a place is what is sent, for every shape a place can have.
#[test]
fn a_place_goes_out_exactly_when_the_capabilities_declare_its_shape() {
    let caps = exec::caps().order;
    let mut sent = 0;
    for shape in 0..96 {
        let [market, rpi, post_only, reduce_only, sell] =
            [0, 1, 2, 3, 4].map(|n| shape >> n & 1 == 1);
        let (tif, tag) = [
            (Tif::Gtc, TifTag::Gtc),
            (Tif::Ioc, TifTag::Ioc),
            (Tif::Fok, TifTag::Fok),
        ][shape / 32];
        let mut asked = NewOrder {
            tif,
            post_only,
            reduce_only,
            ..order()
        };
        let mut declared = caps.tifs.contains(tag);
        if market {
            asked.kind = OrderKind::Market;
            declared &= caps.kinds.contains(OrderKindTag::Market);
        }
        if rpi {
            asked.channel = Channel::Rpi;
            declared &= caps.channels.contains(Channel::Rpi);
        }
        if sell {
            asked.side = Side::Sell;
        }
        let conflict = caps.flag_conflicts == [(Feature::PostOnly, Feature::Ioc)];
        let expected = match declared {
            false => Err(NotSentReason::Unsupported),
            true if conflict && post_only && tif == Tif::Ioc => Err(NotSentReason::FlagConflict),
            true => Ok(()),
        };
        let got = Desk::new().try_send(1, &place(asked.clone())).map(|_| ());
        assert_eq!(got, expected, "{asked:?}");
        sent += usize::from(got.is_ok());
    }
    // GTC, GTC post-only and IOC, reduce-only or not, on each side.
    assert_eq!(sent, 12);
}

#[test]
fn a_value_that_cannot_be_written_exactly_is_refused_unsent() {
    let absent = InstrumentId::new(99);
    let mut unencodable = vec![
        place(NewOrder {
            inst: absent,
            ..order()
        }),
        dead_man(absent, 30_000),
        place(NewOrder {
            qty: Lots::ZERO,
            ..order()
        }),
    ];
    // Not positive, past what the grid holds, and one tick above Monaco's 100,000,000.
    for px in [0, -1, i64::MIN, i64::MAX, 10_000_000_001] {
        unencodable.push(place(limit(order(), px)));
    }
    // An order id goes into a URL's path.
    for wire in [
        "42",
        "0d0e0000000040008000000000000001",
        "0D0E0000-0000-4000-8000-000000000001",
        "0d0e0000-0000-4000-8000-00000000000g",
        "../accounts/balances?x=0d0e0000-0000",
    ] {
        let target = OrderRef::Both(orders::cid(0), vid(wire));
        unencodable.push(VenueCommand::Cancel(cancel(target.clone())));
        unencodable.push(VenueCommand::Query(query(target)));
    }
    let ttls = [
        Duration::ZERO,
        Duration::from_millis(4_999),
        Duration::from_millis(900_001),
        Duration::from_secs(5) + Duration::from_nanos(1),
        Duration::MAX,
    ];
    unencodable.extend(ttls.map(|ttl| VenueCommand::RefreshDeadMan {
        timer: DeadManTimer::Instrument(BTC),
        ttl,
    }));
    let mut desk = Desk::new();
    for cmd in &unencodable {
        refused(&mut desk, cmd, NotSentReason::Unencodable);
    }
    // Each bound itself is taken.
    let (_, req) = desk.send(1, &place(limit(order(), 10_000_000_000)));
    assert!(written(&req).contains(r#""price":"100000000","#));
    for ms in [5_000, 900_000] {
        let (_, req) = desk.send(ms, &dead_man(BTC, ms));
        assert!(written(&req).contains(&format!(r#"{{"timeoutMs":{ms},"#)));
    }
}

/// A desk whose BTC/USDC is `change`d.
fn respecified(change: impl FnOnce(&mut InstrumentSpec)) -> Desk {
    let mut desk = Desk::new();
    let mut spec = desk.specs.get(BTC).unwrap().clone();
    change(&mut spec);
    desk.specs = SpecTable::new();
    desk.specs.insert(spec);
    desk
}

/// The most lots there are of a step that large is more than a decimal holds.
#[test]
fn a_quantity_no_decimal_holds_is_refused_unsent() {
    let step = SizeStep::new(Decimal::from(100_000_000_000u64)).unwrap();
    let mut desk = respecified(|spec| spec.size_step = step);
    let of = |lots| {
        place(NewOrder {
            qty: Lots::new(lots).unwrap(),
            ..order()
        })
    };
    refused(&mut desk, &of(i64::MAX), NotSentReason::Unencodable);
    let (_, req) = desk.send(1, &of(1));
    assert!(written(&req).contains(r#""quantity":"100000000000","#));
}

/// A pair's id is sent in the one form Monaco writes, and its answer is read in it, however the
/// spec table spells it.
#[test]
fn a_pair_id_in_capitals_is_sent_as_monaco_writes_it() {
    let capitals = VenueNativeId::Text(BTC_ID.to_uppercase().into());
    for ((name, cmd), answered) in [
        ("place_post_only", "place_resting"),
        ("cancel", "cancel"),
        ("dead_man", "dead_man"),
        ("query", "order_resting"),
    ]
    .map(|(form, answered)| {
        (
            forms().into_iter().find(|(n, _)| *n == form).unwrap(),
            answered,
        )
    }) {
        let mut desk = respecified(|spec| spec.native_id = Some(capitals.clone()));
        let (tag, req) = desk.send(1, &cmd);
        assert_eq!(written(&req), golden(name));
        let read = desk.take(tag, answer(200, reply(answered).as_bytes()));
        let unknown = |ev: &ExecEvent| {
            matches!(
                ev,
                ExecEvent::Outcome {
                    outcome: SubmitOutcome::Unknown,
                    ..
                }
            )
        };
        assert!(!read.events.iter().any(unknown), "{name}: {read:?}");
    }
}

/// A pair is named by its UUID alone: an instrument whose native id is none, a number or other
/// text has no request.
#[test]
fn an_instrument_with_no_pair_id_is_refused_unsent() {
    for native in [
        None,
        Some(VenueNativeId::Number(7)),
        Some(VenueNativeId::Text("BTC/USDC".into())),
    ] {
        let mut desk = respecified(|spec| spec.native_id = native);
        let [post, cancel, timer, query] = each_command();
        for cmd in [post, timer, query] {
            refused(&mut desk, &cmd, NotSentReason::Unencodable);
        }
        // A cancel names no pair, so nothing of the spec table can stop one.
        assert_eq!(written(&desk.send(6, &cancel).1), golden("cancel"));
    }
}

/// Whole numbers keep their zeros, and a quantity is whole steps of the pair's size.
#[test]
fn a_price_and_a_quantity_are_exact_with_no_zeros_after_the_last_digit() {
    let mut desk = Desk::new();
    for (inst, px, qty, shown) in [
        (
            BTC,
            6_200_000,
            100_000,
            r#""price":"62000","quantity":"1","#,
        ),
        (BTC, 1, 1, r#""price":"0.01","quantity":"0.00001","#),
        (
            DOGE,
            12_340,
            1_000,
            r#""price":"0.1234","quantity":"1000","#,
        ),
    ] {
        let asked = NewOrder {
            inst,
            qty: Lots::new(qty).unwrap(),
            ..limit(order(), px)
        };
        let (_, req) = desk.send(1, &place(asked));
        assert!(written(&req).contains(shown), "{}", written(&req));
    }
}

#[derive(Default)]
struct Marks(Vec<PathMark>);

impl PathRecorder for Marks {
    fn mark(&mut self, mark: PathMark) {
        self.0.push(mark);
    }
}

/// Every check comes before the signature (decision 0034 marks each signer call): a command
/// sent is signed once, and one refused not at all.
#[test]
fn a_refused_command_is_never_signed() {
    let marks = |cmd: &VenueCommand| {
        let Desk {
            rig,
            mut orders,
            specs,
            ..
        } = Desk::new();
        let (mut marks, mut fx) = (Marks::default(), Effects::new());
        let (ctx, rpc) = (rig.ctx(), RpcId(1));
        let session = rig.cycle.session(ctx.wall).unwrap();
        let mut t = PathStamps::new(&mut marks);
        let sent = orders.encode(session, cmd, rpc, &specs, &ctx, &mut t, &mut fx);
        (sent.is_ok(), marks.0)
    };
    let once = [PathEdge::Start, PathEdge::End].map(|edge| PathMark {
        stage: PathStage::Sign,
        edge,
    });
    for cmd in &each_command() {
        assert_eq!(marks(cmd), (true, once.to_vec()), "{cmd:?}");
    }
    for cmd in [
        place(limit(order(), 0)),
        VenueCommand::FeeQuery,
        VenueCommand::Cancel(cancel(OrderRef::Venue(vid("42")))),
        dead_man(BTC, 1),
    ] {
        assert_eq!(marks(&cmd), (false, Vec::new()), "{cmd:?}");
    }
}

/// A value no text of ours holds, so a refusal that showed it would be told.
const LEAK: &str = "made-up-value";

#[test]
fn each_setting_is_required_and_refused_by_its_key_alone() {
    let keys = [KEY_LEVERAGE, KEY_MARGIN_MODE];
    assert_eq!(keys, ["monaco.leverage", "monaco.margin_mode"]);
    let listed = |f: &&fbc_core::FieldSpec| keys.contains(&f.key);
    let fields: Vec<_> = exec::FIELDS.iter().filter(listed).collect();
    assert_eq!(fields.len(), 2);
    assert!(
        fields
            .iter()
            .all(|f| f.scope == ConfigScope::Account && !f.doc.is_empty())
    );
    let schema = Monaco.config_schema();
    assert!(exec::FIELDS.iter().all(|f| schema.contains(f)));

    for key in [
        KEY_LEVERAGE,
        KEY_MARGIN_MODE,
        fbc_venue_monaco::KEY_REST_TIMEOUT,
    ] {
        let mut cfg = fbc_core::VenueConfig::new();
        let order = [(KEY_LEVERAGE, "10"), (KEY_MARGIN_MODE, "isolated")];
        let settings = sign_in::CONFIG.into_iter().chain(order);
        for (other, value) in settings.filter(|(other, _)| *other != key) {
            cfg.insert(other, value);
        }
        let why = MonacoOrders::new(&cfg).unwrap_err();
        assert_eq!(why, ConfigError::Missing(key));
    }
    let bad = [
        (
            KEY_LEVERAGE,
            vec![
                "", "0", "0.99", "100.01", "101", "-5", "+5", "1e1", " 10", "10 ", "10x", ".5",
                "5.", "1,5", "ten", LEAK,
            ],
        ),
        (
            KEY_MARGIN_MODE,
            vec!["", "ISOLATED", "CROSS", "Cross", " cross", "crossed", LEAK],
        ),
    ];
    for (key, values) in bad {
        for value in values {
            let mut cfg = config();
            cfg.insert(key, value);
            let why = MonacoOrders::new(&cfg).unwrap_err();
            assert!(
                matches!(why, ConfigError::Invalid { key: named, .. } if named == key),
                "{key} {value:?}: {why}"
            );
            assert!(!format!("{why} {why:?}").contains(LEAK));
        }
    }
    // Each bound itself is taken, and written with no zeros after the last digit.
    for (value, shown) in [
        ("1", "1"),
        ("100", "100"),
        ("100.0", "100"),
        ("7.250", "7.25"),
    ] {
        let mut cfg = config();
        cfg.insert(KEY_LEVERAGE, value);
        let (_, req) = Desk::of(&cfg).send(1, &place(order()));
        assert!(written(&req).contains(&format!(r#""leverage":"{shown}","#)));
    }
}

/// What order entry declares, beside what its requests do (decisions 0180 to 0182).
#[test]
fn the_capabilities_are_those_the_requests_have() {
    let ExecCaps {
        order,
        fills,
        max_conn_lifetime,
    } = exec::caps();
    assert!(order.post_only && order.reduce_only);
    assert!(order.amend.is_none() && order.batch_place.is_none() && order.batch_cancel.is_none());
    assert_eq!(order.cancel_all_account, Support::Unsupported);
    assert_eq!(order.cancel_all_instrument, Support::Unsupported);
    // The order's id on Monaco is all a cancel or a query can name.
    assert_eq!(order.cancel_refs, TagSet::of(&[RefKind::Venue]));
    assert_eq!(order.query_refs, TagSet::of(&[RefKind::Venue]));
    assert!(!order.cancel_before_ack && order.cancel_is_signed);
    let CancelOnDisconnect::DeadMan {
        scope,
        min_ttl,
        max_ttl,
    } = order.cancel_on_disconnect
    else {
        panic!("a timer, not a connection's cancel");
    };
    assert_eq!(scope, fbc_core::DeadManScope::Instrument);
    assert_eq!((min_ttl.as_secs(), max_ttl.as_secs()), (5, 900));
    assert_eq!(order.ack, AckModel::SinglePhase);
    assert_eq!(order.nonce_scope, NonceScope::None);
    assert_eq!(order.ordering_key, OrderingKey::VenueSeq);
    assert!(order.cid_echoed_on_events && !order.events_echo_flags);
    let client_id = ClientIdFormat::Alnum {
        max_len: 64,
        charset: Charset::Alphanumeric,
    };
    assert_eq!(order.client_id, client_id);
    // The stream the private channels' connection is to be planned on.
    assert_eq!(exec::ORDER_STREAM, StreamId(0));

    // An order a resync leaves out proves nothing. One asked mid-epoch is served.
    assert_eq!(order.snapshot_source, SnapshotSource::Untrustworthy);
    assert_eq!(order.snapshot_reads, SnapshotReads::Separate);
    assert_eq!(order.snapshot_lag_bound, Duration::from_secs(10));
    assert_eq!(order.resync_on_demand, Support::Native);

    let expected = FillCaps {
        source: FillSource::Native,
        liquidity_flag: true,
        realized_pnl: false,
        realized_funding: false,
        fee_sign: VenueFeeSign::PositiveIsCost,
        fee_asset_reported: false,
        fill_id: true,
        replays_fills_on_reconnect: false,
    };
    assert_eq!(fills, expected);
    assert_eq!(max_conn_lifetime, None);
}

const CONN: ConnKey = ConnKey { conn: 0, epoch: 1 };

fn limiter() -> RateLimiter {
    let reserve = SafetyReserve::percent(20).unwrap();
    RateLimiter::new(&exec::limits(), reserve).unwrap()
}

/// What the runtime charges an HTTP request with no kept connection: itself and the connection it opens, together.
fn with_its_connection(effect: &Effect) -> [Request; 2] {
    let request = Request::of(effect).unwrap();
    assert_eq!(request.via, Via::Http);
    let connect = RateCharge::one(OpKind::Connect, None);
    [
        request,
        Request {
            charge: connect,
            ..request
        },
    ]
}

/// Monaco counts the WebSocket's handshakes alone against 6 new connections a minute, while the
/// runtime charges each order the connection it opens. Were that limit declared here, the seventh
/// order in a minute would be held.
#[tokio::test(start_paused = true)]
async fn a_hundred_places_in_a_minute_go_out_with_their_connections() {
    let (limiter, mut desk) = (limiter(), Desk::new());
    let begun = tokio::time::Instant::now();
    for rpc in 0..100 {
        let effect = desk.try_send(rpc, &place(order())).unwrap();
        let charged = limiter.charge(
            tokio::time::Instant::now(),
            CONN,
            &with_its_connection(&effect),
        );
        assert!(charged.is_ok(), "place {rpc}");
        tokio::time::advance(Duration::from_millis(500)).await;
    }
    assert!(begun.elapsed() < Duration::from_secs(60));
    let ops = |limit: &fbc_core::RateLimit| limit.ops.iter().collect::<Vec<_>>();
    assert!(
        exec::limits()
            .iter()
            .all(|l| !ops(l).contains(&OpKind::Connect))
    );
}

/// Each budget Monaco publishes, in its own unit and window; an order's never spends a cancel's.
#[tokio::test(start_paused = true)]
async fn the_limits_are_monacos_budgets() {
    let account = |op| {
        exec::limits()
            .iter()
            .filter(|l| l.scope == LimitScope::Account && l.ops.iter().any(|o| o == op))
            .map(|l| (l.units, l.per.as_secs()))
            .collect::<Vec<_>>()
    };
    assert_eq!(account(OpKind::Place), [(500, 1), (15_000, 60)]);
    assert_eq!(account(OpKind::Cancel), [(1_000, 1), (30_000, 60)]);
    assert_eq!(account(OpKind::CancelAll), account(OpKind::Cancel));
    assert_eq!(account(OpKind::Query), [(30, 1)]);
    assert_eq!(account(OpKind::Rest), [(30, 1)]);
    assert_eq!(account(OpKind::Control), []);
    // The private stream's own frames, as the market data's caps count theirs.
    let mut frames = exec::limits();
    frames.retain(|l| l.scope == LimitScope::Connection);
    let market_data = Monaco.caps(&common::config()).unwrap().limits;
    assert_eq!(frames.len(), 1);
    assert!(market_data.contains(&frames[0]));

    let (limiter, mut desk) = (limiter(), Desk::new());
    let now = tokio::time::Instant::now();
    let [post, cancel, timer, _] = each_command();
    let mut charge = |cmd: &VenueCommand| {
        let effect = desk.try_send(1, cmd).unwrap();
        limiter
            .charge(now, CONN, &with_its_connection(&effect))
            .is_ok()
    };
    // Normal traffic stops at the reserve, 400 of the 500 a second.
    let places = (0..500).take_while(|_| charge(&post)).count();
    assert_eq!(places, 400);
    let cancels = (0..2_000)
        .take_while(|i| charge(if i % 2 == 0 { &cancel } else { &timer }))
        .count();
    assert_eq!(cancels, 1_000, "the timer spends the cancels' budget");
}
