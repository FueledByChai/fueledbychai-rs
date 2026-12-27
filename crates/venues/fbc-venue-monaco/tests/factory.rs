//! FBC-0b29's factory half: a configuration that does not turn order entry on declares none
//! (`exec: None`, `Readiness::Record`, no order-entry codec, endpoint or credential), the
//! matching values as Monaco documents them; every configuration key is required with no default
//! and checked. FBC-e25h's: the market-data feeds and limits its WebSocket has, and `plan_md`
//! planning connections to `/ws` on the configured origin, each within the 1,024 channels a
//! connection may hold, the codec it gives writing to the endpoint's stream.
//! FBC-rpu3's: `monaco.exec.mode` turns order entry on, on Monaco's testnet or a loopback host
//! alone, any other origin refused by its key (decision 0190).

mod common;
mod orders;
mod sign_in;
mod signing_vectors;
mod wire;

use std::collections::BTreeSet;
use std::time::Duration;

use fbc_core::{
    BookCaps, BookId, Cadence, Channel, ConfigError, ConfigScope, ConnTopology, Continuity, Effect,
    Effects, Encoding, EndpointPlan, ExchTsKind, Feed, FeedSource, FieldUnit, FundingCaps,
    Handshake, HttpResponse, HttpTag, Inbound, InboundSpans, InstrumentId, LimitScope,
    MatchingCaps, MdCaps, MdTransport, OpKind, QueueModelQuality, RateLimit, RawFrame, Readiness,
    Secrets, SeqDomain, SpecTable, SpeedBump, SpeedBumpScope, StpScope, StreamId, Subscription,
    SymbolError, TagSet, TouchSourceCaps, TouchSourceId, TradeCaps, VenueCaps, VenueConfig,
    VenueError, VenueFactory, WireUrl,
};
use fbc_venue_monaco::{
    BOOK_DEPTH, KEY_REST_TIMEOUT, KEY_REST_URL, KEY_RESUBSCRIBE_WAIT, KEY_WS_URL, Monaco,
    TOUCH_BBO, auth, exec,
};

const CONFIG: [(&str, &str); 4] = [
    (KEY_REST_URL, "https://staging.apimonaco.xyz"),
    (KEY_REST_TIMEOUT, "5000ms"),
    (KEY_WS_URL, "wss://ws-staging.apimonaco.xyz"),
    (KEY_RESUBSCRIBE_WAIT, "2000ms"),
];

const BTC: InstrumentId = InstrumentId::new(1);

fn config() -> VenueConfig {
    let mut cfg = VenueConfig::new();
    for (key, value) in CONFIG {
        cfg.insert(key, value);
    }
    cfg
}

fn without(key: &str) -> VenueConfig {
    let mut cfg = VenueConfig::new();
    for (k, v) in CONFIG {
        if k != key {
            cfg.insert(k, v);
        }
    }
    cfg
}

fn sub(feed: Feed) -> Subscription {
    Subscription { inst: BTC, feed }
}

#[test]
fn without_the_mode_there_is_no_order_entry() {
    let cfg = config();
    let caps = Monaco.caps(&cfg).unwrap();
    assert_eq!(caps.exec, None);
    assert_eq!(caps.exec_limits, None);
    assert_eq!(caps.readiness_ceiling, Readiness::Record);
    assert!(Monaco.exec_codec(&cfg, Secrets::new()).is_none());
    assert!(Monaco.test_connection(&cfg, Secrets::new()).is_none());
    assert_eq!(Monaco.plan_exec(&cfg), Ok(Vec::new()));
    assert_eq!(Monaco.exec_account_key(&cfg), Ok(None));
    assert_eq!(Monaco.id(), "MONACO");
    // Discovery exists; the Java library never traded Monaco, so no ticker rule does.
    assert!(Monaco.discover(&cfg).is_ok());
    assert_eq!(
        Monaco.parse_fbc_common_symbol("BTC/USDC"),
        Err(SymbolError::NoRule)
    );
}

#[test]
fn the_caps_declare_the_public_feeds_and_monacos_matching() {
    let expected = VenueCaps {
        exec: None,
        matching: MatchingCaps {
            // The deployment maximum, 100 ms (50 ms today, set per deployment and reported by no
            // endpoint), on every order but a cancel: an overstatement, since post-only orders,
            // RFQ and the operator's closes are not held either.
            speed_bump: Some(SpeedBump {
                delay: Duration::from_millis(100),
                applies_to: SpeedBumpScope::AllButCancels,
            }),
            // Across every account under one wallet address.
            stp_scope: StpScope::Owner,
        },
        md: MdCaps {
            encoding: Encoding::Json,
            touch_sources: vec![TouchSourceCaps {
                channel: "bbo",
                cadence: Cadence::Unknown,
                seq_domain: SeqDomain::Own,
                // The exchange's time of the book's step at `book_seq`.
                ts_kind: ExchTsKind::MatchingEngine,
                includes_channels: TagSet::of(&[Channel::Public]),
            }],
            books: vec![BookCaps {
                channel: "depth",
                max_depth: 1_000,
                cadence: Cadence::Capped(Duration::from_millis(100)),
                continuity: Continuity::PrevId,
                windowed: false,
                rest_anchor: false,
                includes_channels: TagSet::of(&[Channel::Public]),
                queue_model: QueueModelQuality::BracketOnly,
            }],
            trades: TradeCaps {
                source: FeedSource::Stream,
                aggressor: true,
                trade_id: true,
            },
            funding: FundingCaps {
                source: FeedSource::Stream,
                interval_reported: true,
                next_time_reported: true,
            },
            stats: FeedSource::Stream,
            mark: FeedSource::Stream,
            index: FeedSource::Stream,
            status: FeedSource::Stream,
            ts_precision: Duration::from_millis(1),
            // 1,024 channels a connection, a subscription taking up to three.
            topology: ConnTopology::Shared {
                max_subscriptions: Some(341),
            },
            max_conn_lifetime: None,
        },
        limits: vec![
            RateLimit {
                scope: LimitScope::Connection,
                ops: TagSet::of(&[OpKind::Subscribe, OpKind::Control]),
                per: Duration::from_secs(60),
                units: 1_200,
            },
            RateLimit {
                scope: LimitScope::Ip,
                ops: TagSet::of(&[OpKind::Connect]),
                per: Duration::from_secs(60),
                units: 6,
            },
        ],
        exec_limits: None,
        readiness_ceiling: Readiness::Record,
    };
    assert_eq!(Monaco.caps(&config()), Ok(expected));
    // The touch and the book the codec decodes are the ones the caps declare.
    assert_eq!((BOOK_DEPTH, TOUCH_BBO), (BookId(0), TouchSourceId(0)));
}

#[test]
fn the_schema_names_every_key_the_venue_reads() {
    let schema = Monaco.config_schema();
    let keys: Vec<_> = schema.iter().map(|f| f.key).collect();
    let (market_data, order_entry) = keys.split_at(4);
    assert_eq!(
        market_data,
        [
            KEY_REST_URL,
            KEY_REST_TIMEOUT,
            KEY_WS_URL,
            KEY_RESUBSCRIBE_WAIT
        ]
    );
    let sign_in = auth::FIELDS.iter().map(|f| f.key);
    let all = sign_in.chain(exec::FIELDS.iter().map(|f| f.key));
    assert!(all.eq(order_entry.iter().copied()));
    let ours = exec::FIELDS.iter().map(|f| f.key);
    assert!(ours.eq([
        "monaco.exec.mode",
        "monaco.recheck_wait",
        "monaco.leverage",
        "monaco.margin_mode",
    ]));
    let named: BTreeSet<_> = keys.iter().collect();
    assert_eq!(named.len(), keys.len(), "each key once");
    assert_eq!(
        (
            KEY_REST_URL,
            KEY_REST_TIMEOUT,
            KEY_WS_URL,
            KEY_RESUBSCRIBE_WAIT
        ),
        (
            "monaco.rest_url",
            "monaco.rest_timeout",
            "monaco.ws_url",
            "monaco.resubscribe_wait"
        )
    );
    let units: Vec<_> = schema[..4].iter().map(|f| f.unit).collect();
    assert_eq!(
        units,
        [
            FieldUnit::Dimensionless,
            FieldUnit::Duration,
            FieldUnit::Dimensionless,
            FieldUnit::Duration
        ]
    );
    assert!(schema[..4].iter().all(|f| f.scope == ConfigScope::Process));
    assert!(schema.iter().all(|f| !f.doc.is_empty()));
    // No host is written into the schema's text: the consumer configures it.
    assert!(schema.iter().all(|f| !f.doc.contains("apimonaco")));
}

#[test]
fn every_key_is_required_with_no_default() {
    let subs = BTreeSet::new();
    for (key, _) in CONFIG {
        let cfg = without(key);
        assert_eq!(Monaco.caps(&cfg), Err(ConfigError::Missing(key)), "{key}");
        assert_eq!(
            Monaco.plan_md(&cfg, &SpecTable::new(), &subs),
            Err(VenueError::Config(ConfigError::Missing(key))),
            "{key}"
        );
        assert_eq!(
            Monaco.discover(&cfg).err(),
            Some(VenueError::Config(ConfigError::Missing(key))),
            "{key}"
        );
    }
}

#[test]
fn an_invalid_origin_or_timeout_is_refused() {
    for (key, value) in [
        (KEY_REST_URL, "wss://staging.apimonaco.xyz"),
        (KEY_REST_URL, "staging.apimonaco.xyz"),
        (KEY_REST_URL, "https://"),
        (KEY_REST_URL, "https://staging.apimonaco.xyz/api"),
        (KEY_REST_URL, "https://staging.apimonaco.xyz?x=1"),
        (KEY_REST_URL, "https://user@staging.apimonaco.xyz"),
        (KEY_REST_URL, "https://staging..apimonaco.xyz"),
        (KEY_REST_URL, "https://staging.apimonaco.xyz:"),
        (KEY_REST_URL, "https://staging.apimonaco.xyz:0"),
        (KEY_REST_URL, "https://staging.apimonaco.xyz:65536"),
        (KEY_REST_URL, "https://staging.apimonaco.xyz:x"),
        (KEY_REST_URL, "https://staging.apimonaco.xyz:+443"),
        (KEY_REST_URL, "https://a_b.example"),
        (KEY_REST_URL, "https://999.1.1.1"),
        (KEY_REST_URL, "https://[::1"),
        (KEY_REST_URL, "https://[g::1]"),
        (KEY_REST_URL, "https://[::1]x"),
        (KEY_REST_URL, "https://[::1]:"),
        // Plain HTTP only to a loopback test stub.
        (KEY_REST_URL, "http://staging.apimonaco.xyz"),
        (KEY_REST_URL, "http://10.0.0.1:8080"),
        (KEY_REST_URL, "http://[2001:db8::1]"),
        (KEY_WS_URL, "https://ws-staging.apimonaco.xyz"),
        (KEY_WS_URL, "ws-staging.apimonaco.xyz"),
        (KEY_WS_URL, "wss://"),
        (KEY_WS_URL, "wss://ws-staging.apimonaco.xyz/ws"),
        (KEY_WS_URL, "wss://ws-staging.apimonaco.xyz?x=1"),
        (KEY_WS_URL, "wss://user@ws-staging.apimonaco.xyz"),
        (KEY_WS_URL, "wss://ws-staging.apimonaco.xyz:0"),
        (KEY_WS_URL, "wss://[::1"),
        // Plain WebSocket only to a loopback test stub.
        (KEY_WS_URL, "ws://ws-staging.apimonaco.xyz"),
        (KEY_WS_URL, "ws://10.0.0.1:8080"),
        (KEY_REST_TIMEOUT, "5s"),
        (KEY_REST_TIMEOUT, "5000"),
        (KEY_REST_TIMEOUT, "ms"),
        (KEY_REST_TIMEOUT, "0ms"),
        (KEY_REST_TIMEOUT, "+5ms"),
        (KEY_REST_TIMEOUT, "99999999999999999999ms"),
        (KEY_RESUBSCRIBE_WAIT, "2s"),
        (KEY_RESUBSCRIBE_WAIT, "2000"),
        (KEY_RESUBSCRIBE_WAIT, "ms"),
        (KEY_RESUBSCRIBE_WAIT, "0ms"),
        (KEY_RESUBSCRIBE_WAIT, "-5ms"),
        (KEY_RESUBSCRIBE_WAIT, "99999999999999999999ms"),
    ] {
        let mut cfg = config();
        cfg.insert(key, value);
        match Monaco.caps(&cfg) {
            Err(ConfigError::Invalid { key: named, .. }) => assert_eq!(named, key, "{value}"),
            other => panic!("{key}={value}: {other:?}"),
        }
        match Monaco.discover(&cfg) {
            Err(VenueError::Config(ConfigError::Invalid { key: named, .. })) => {
                assert_eq!(named, key, "{value}")
            }
            Err(other) => panic!("{key}={value}: {other:?}"),
            Ok(_) => panic!("{key}={value}: planned"),
        }
    }
    for origin in [
        "https://apimonaco.xyz",
        "https://staging.apimonaco.xyz/",
        "https://127.0.0.1",
        "https://[2001:db8::1]:443",
        "http://127.0.0.2:80",
        "http://localhost",
        "http://[::1]:3456",
    ] {
        let mut cfg = config();
        cfg.insert(KEY_REST_URL, origin);
        assert!(Monaco.caps(&cfg).is_ok(), "{origin}");
        assert!(Monaco.discover(&cfg).is_ok(), "{origin}");
    }
    for origin in [
        "wss://ws.apimonaco.xyz",
        "wss://ws-staging.apimonaco.xyz/",
        "wss://[2001:db8::1]:443",
        "ws://127.0.0.1:9000",
        "ws://localhost",
        "ws://[::1]:3456",
    ] {
        let mut cfg = config();
        cfg.insert(KEY_WS_URL, origin);
        assert!(Monaco.caps(&cfg).is_ok(), "{origin}");
    }
}

fn ws_url(plan: &EndpointPlan) -> &str {
    match &plan.transport {
        MdTransport::Socket { url } => url.as_str(),
        other => panic!("{other:?}"),
    }
}

#[test]
fn plan_md_plans_one_connection_to_ws_on_the_origin() {
    let cfg = config();
    let specs = common::specs();
    assert_eq!(
        Monaco.plan_md(&cfg, &specs, &BTreeSet::new()),
        Ok(Vec::new())
    );
    let subs: BTreeSet<_> = common::every_feed(BTC)
        .into_iter()
        .chain(common::every_feed(common::ETH))
        .collect();
    let plans = Monaco.plan_md(&cfg, &specs, &subs).unwrap();
    let [plan] = plans.as_slice() else {
        panic!("{plans:?}")
    };
    assert_eq!(plan.stream, StreamId(0));
    assert_eq!(ws_url(plan), "wss://ws-staging.apimonaco.xyz/ws");
    assert_eq!(plan.subs, subs.iter().copied().collect::<Vec<_>>());
    // A trailing slash on the origin, and a loopback stub.
    for (origin, url) in [
        (
            "wss://ws-staging.apimonaco.xyz/",
            "wss://ws-staging.apimonaco.xyz/ws",
        ),
        ("ws://127.0.0.1:9000", "ws://127.0.0.1:9000/ws"),
    ] {
        let mut cfg = config();
        cfg.insert(KEY_WS_URL, origin);
        let plans = Monaco.plan_md(&cfg, &specs, &subs).unwrap();
        assert_eq!(ws_url(&plans[0]), url, "{origin}");
    }
    // The codec it gives writes to the endpoint's stream.
    let mut codec = Monaco.md_codec(&cfg, plan);
    let mut fx = Effects::new();
    codec
        .subscribe(&[sub(Feed::Trades)], &[], &specs, &mut fx)
        .unwrap();
    match fx.take().as_slice() {
        [Effect::Send { stream, .. }] => assert_eq!(*stream, StreamId(0)),
        other => panic!("{other:?}"),
    }
}

#[test]
fn plan_md_refuses_a_feed_it_cannot_decode_or_an_instrument_it_cannot_name() {
    let cfg = config();
    let specs = common::specs();
    for bad in [
        sub(Feed::Book(BookId(1))),
        sub(Feed::Touch(TouchSourceId(1))),
    ] {
        assert_eq!(
            Monaco.plan_md(&cfg, &specs, &BTreeSet::from([sub(Feed::Trades), bad])),
            Err(VenueError::UnsupportedFeed(bad))
        );
    }
    let unknown = Subscription {
        inst: InstrumentId::new(99),
        feed: Feed::Trades,
    };
    assert_eq!(
        Monaco.plan_md(&cfg, &specs, &BTreeSet::from([unknown])),
        Err(VenueError::UnknownInstrument(unknown.inst))
    );
    assert_eq!(
        Monaco.plan_md(&cfg, &SpecTable::new(), &BTreeSet::from([sub(Feed::Mark)])),
        Err(VenueError::UnknownInstrument(BTC))
    );
}

#[test]
fn plan_md_splits_a_set_past_341_subscriptions_or_1024_channels_keeping_each_market_whole() {
    let cfg = config();
    let specs = common::many_specs(400);
    // Each market's book takes three channels (its depth and the two its status comes from):
    // 341 markets are 341 subscriptions and 1,023 channels, and the 342nd starts a second
    // connection.
    let subs: BTreeSet<_> = specs.iter().map(|s| common::book_sub(s.id)).collect();
    let plans = Monaco.plan_md(&cfg, &specs, &subs).unwrap();
    assert_eq!(plans.len(), 2);
    assert_eq!(
        plans.iter().map(|p| p.stream).collect::<Vec<_>>(),
        [StreamId(0), StreamId(1)]
    );
    assert_eq!(plans[0].subs.len(), 341);
    assert_eq!(plans[1].subs.len(), 59);
    assert!(
        plans
            .iter()
            .all(|p| ws_url(p) == "wss://ws-staging.apimonaco.xyz/ws")
    );
    // Every feed of a market: five channels, seven subscriptions. The caps declare at most 341
    // subscriptions a connection, so 48 markets (336 subscriptions, 240 channels) fill one.
    let subs: BTreeSet<_> = specs
        .iter()
        .take(205)
        .flat_map(|s| common::every_feed(s.id))
        .collect();
    let plans = Monaco.plan_md(&cfg, &specs, &subs).unwrap();
    assert_eq!(
        plans.iter().map(|p| p.subs.len()).collect::<Vec<_>>(),
        [48 * 7, 48 * 7, 48 * 7, 48 * 7, 13 * 7]
    );
    let caps = Monaco.caps(&cfg).unwrap();
    let ConnTopology::Shared {
        max_subscriptions: Some(most),
    } = caps.md.topology
    else {
        panic!("{:?}", caps.md.topology)
    };
    assert!(plans.iter().all(|p| p.subs.len() <= most as usize));
    // A market's subscriptions are never split across connections.
    for (i, plan) in plans.iter().enumerate() {
        let here: BTreeSet<_> = plan.subs.iter().map(|s| s.inst).collect();
        for other in &plans[i + 1..] {
            assert!(other.subs.iter().all(|s| !here.contains(&s.inst)));
        }
    }
}

#[test]
fn the_codec_holds_no_credential() {
    let cfg = config();
    let ep = EndpointPlan {
        stream: StreamId(0),
        transport: MdTransport::Socket {
            url: WireUrl::plain("wss://ws-staging.apimonaco.xyz/ws"),
        },
        subs: Vec::new(),
    };
    let codec = Monaco.md_codec(&cfg, &ep);
    let response = HttpResponse {
        status: 200,
        headers: &[],
        body: b"{}",
    };
    let frame = r#"{"type":"Pong"}"#;
    assert_eq!(
        codec.redact_inbound(Inbound::Frame(RawFrame::Text(frame))),
        InboundSpans::NONE
    );
    assert_eq!(
        codec.redact_inbound(Inbound::Http(HttpTag(1), response)),
        InboundSpans::NONE
    );
}

/// Everything an account needs, by the setup the order-entry tests share.
fn creds() -> Secrets {
    sign_in::secrets(&signing_vectors::Derived::read())
}

#[test]
fn the_mode_turns_order_entry_on_and_nothing_else_does() {
    let cfg = wire::config();
    let caps = Monaco.caps(&cfg).unwrap();
    assert_eq!(caps, orders::caps(), "market data's and order entry's");
    assert_eq!(caps.readiness_ceiling, Readiness::Record);
    let plans = Monaco.plan_exec(&cfg).unwrap();
    let [plan] = &plans[..] else {
        panic!("{plans:?}");
    };
    assert_eq!(plan.stream, exec::ORDER_STREAM);
    assert_eq!(plan.url.as_str(), "wss://ws-staging.apimonaco.xyz/ws");
    assert_eq!(plan.handshake, Handshake::NONE);
    assert!(matches!(Monaco.exec_codec(&cfg, creds()), Some(Ok(_))));
    // The session acts for the owner the configuration names, not for a consumer's account, and no
    // connection is tested yet.
    assert_eq!(Monaco.exec_account_key(&cfg), Ok(None));
    assert!(Monaco.test_connection(&cfg, creds()).is_none());

    // Every key but the mode: nothing is on.
    let mut off = common::config();
    for field in Monaco.config_schema() {
        if let Some(value) = cfg
            .get(field.key)
            .filter(|_| field.key != exec::KEY_EXEC_MODE)
        {
            off.insert(field.key, value);
        }
    }
    assert_eq!(Monaco.caps(&off).unwrap().exec, None);
    assert!(Monaco.exec_codec(&off, creds()).is_none());
    let built = exec::MonacoExec::new(&off, creds()).unwrap_err();
    assert_eq!(built, ConfigError::Missing(exec::KEY_EXEC_MODE));
}

/// What each call of order entry says of `cfg`, all the same.
fn refused(cfg: &VenueConfig) -> ConfigError {
    let why = Monaco.caps(cfg).unwrap_err();
    let same = VenueError::Config(why);
    assert_eq!(Monaco.exec_codec(cfg, creds()).unwrap().err(), Some(same));
    why
}

#[test]
fn order_entry_is_refused_on_a_production_origin_by_name() {
    let invalid = |cfg: &VenueConfig| match refused(cfg) {
        ConfigError::Invalid { key, .. } => key,
        other => panic!("{other:?}"),
    };
    for (key, bad) in [
        (
            KEY_REST_URL,
            [
                "https://api.monaco.xyz",
                "https://apimonaco.xyz",
                "https://ws-staging.apimonaco.xyz",
                "https://staging.apimonaco.xyz.example",
                "https://xstaging.apimonaco.xyz",
                "https://10.0.0.1",
            ],
        ),
        (
            KEY_WS_URL,
            [
                "wss://ws.monaco.xyz",
                "wss://ws.apimonaco.xyz",
                "wss://staging.apimonaco.xyz",
                "wss://ws-staging.apimonaco.xyz.example",
                "wss://xws-staging.apimonaco.xyz",
                "wss://10.0.0.1",
            ],
        ),
    ] {
        for origin in bad {
            let mut cfg = wire::config();
            cfg.insert(key, origin);
            assert_eq!(invalid(&cfg), key, "{origin}");
            // Nor does the codec itself, built with no factory.
            let built = exec::MonacoExec::new(&cfg, creds()).unwrap_err();
            assert!(matches!(built, ConfigError::Invalid { key: named, .. } if named == key));
            let planned = Monaco.plan_exec(&cfg);
            assert!(planned.is_err(), "{origin}");
            // Market data runs there.
            let mut cfg = config();
            cfg.insert(key, origin);
            assert!(Monaco.caps(&cfg).is_ok(), "{origin}");
        }
    }
    for (key, origin) in [
        (KEY_REST_URL, "https://STAGING.apimonaco.xyz:443/"),
        (KEY_REST_URL, "http://127.0.0.1:8080"),
        (KEY_REST_URL, "https://localhost"),
        (KEY_WS_URL, "wss://ws-staging.apimonaco.xyz:443"),
        (KEY_WS_URL, "ws://[::1]:9000"),
    ] {
        let mut cfg = wire::config();
        cfg.insert(key, origin);
        assert!(Monaco.caps(&cfg).unwrap().exec.is_some(), "{origin}");
    }
}

/// The configuration of the owner's run on production (decision 0193).
fn probe() -> VenueConfig {
    let mut cfg = wire::config();
    cfg.insert(exec::KEY_EXEC_MODE, exec::MODE_PRODUCTION_PROBE);
    cfg.insert(KEY_REST_URL, "https://apimonaco.xyz");
    cfg.insert(KEY_WS_URL, "wss://ws.apimonaco.xyz");
    cfg
}

#[test]
fn production_probe_is_monacos_production_or_this_machine_and_nothing_else() {
    let named = |cfg: &VenueConfig| match refused(cfg) {
        ConfigError::Invalid { key, .. } => key,
        other => panic!("{other:?}"),
    };
    let orders = Monaco.caps(&wire::config()).unwrap();
    assert_eq!(Monaco.caps(&probe()).unwrap(), orders);
    assert!(Monaco.exec_codec(&probe(), creds()).unwrap().is_ok());
    let planned = Monaco.plan_exec(&probe()).unwrap();
    assert_eq!(planned.len(), 1);
    for (rest, ws) in [
        ("https://APIMONACO.xyz:443/", "wss://ws.apimonaco.xyz:443"),
        ("http://127.0.0.1:8080", "ws://[::1]:9000"),
        ("http://localhost:1", "ws://127.0.0.1:1"),
    ] {
        let mut cfg = probe();
        cfg.insert(KEY_REST_URL, rest);
        cfg.insert(KEY_WS_URL, ws);
        assert!(Monaco.caps(&cfg).unwrap().exec.is_some(), "{rest} {ws}");
    }
    for (key, bad) in [
        (KEY_REST_URL, "https://staging.apimonaco.xyz"),
        (KEY_REST_URL, "https://ws.apimonaco.xyz"),
        (KEY_REST_URL, "https://apimonaco.xyz.example"),
        (KEY_REST_URL, "https://xapimonaco.xyz"),
        (KEY_REST_URL, "https://10.0.0.1"),
        // One origin on this machine and the other not.
        (KEY_REST_URL, "http://127.0.0.1:8080"),
        (KEY_WS_URL, "wss://ws-staging.apimonaco.xyz"),
        (KEY_WS_URL, "wss://apimonaco.xyz"),
        (KEY_WS_URL, "wss://ws.apimonaco.xyz.example"),
        (KEY_WS_URL, "ws://127.0.0.1:9000"),
    ] {
        let mut cfg = probe();
        cfg.insert(key, bad);
        assert_eq!(named(&cfg), key, "{bad}");
        let built = exec::MonacoExec::new(&cfg, creds()).unwrap_err();
        assert!(matches!(built, ConfigError::Invalid { key: named, .. } if named == key));
        assert!(Monaco.plan_exec(&cfg).is_err(), "{bad}");
    }
}

#[test]
fn a_mode_or_wait_that_cannot_be_read_is_refused_by_its_key() {
    for mode in ["", "Orders", "orders ", "true", "production", "probe"] {
        let mut cfg = wire::config();
        cfg.insert(exec::KEY_EXEC_MODE, mode);
        let named =
            matches!(refused(&cfg), ConfigError::Invalid { key, .. } if key == exec::KEY_EXEC_MODE);
        assert!(named, "{mode:?}");
        assert!(Monaco.plan_exec(&cfg).is_err());
    }
    for wait in ["", "0ms", "2s", "2000"] {
        let mut cfg = wire::config();
        cfg.insert(exec::KEY_RECHECK_WAIT, wait);
        let named = matches!(refused(&cfg), ConfigError::Invalid { key, .. } if key == exec::KEY_RECHECK_WAIT);
        assert!(named, "{wait:?}");
    }
}
