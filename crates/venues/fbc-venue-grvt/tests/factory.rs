//! FBC-tw23's factory half: GRVT is declared with no order entry (`exec: None`,
//! `Readiness::Record`, no order-entry codec, endpoint or credential; decision 0194 item 9) and no
//! feed decoded yet, its matching values and its rate limit as GRVT documents them; both
//! configuration keys are required with no default and checked; and until the market-data codec
//! lands (FBC-asng) no feed is planned and the codec decodes nothing.

use std::collections::BTreeSet;
use std::time::Duration;

use fbc_core::{
    BookId, ConfigError, ConfigScope, ConnTopology, DecodeError, Effects, Encoding, EndpointPlan,
    Feed, FeedSource, FieldUnit, FundingCaps, HttpFailure, HttpResponse, HttpTag, Inbound,
    InboundSpans, InstrumentId, LimitScope, MatchingCaps, MdCaps, MdEvent, MdSink, MdTransport,
    MonoNs, OpKind, RateLimit, RawFrame, Readiness, Secrets, SpecTable, SpeedBump, SpeedBumpScope,
    StpScope, StreamId, Subscription, TagSet, TimerTag, TouchSourceId, TradeCaps, VenueCaps,
    VenueConfig, VenueError, VenueFactory, VenueMeta, WallNs, WireUrl, dispatch_market_data,
};
use fbc_venue_grvt::{Grvt, KEY_DATA_REST_URL, KEY_REST_TIMEOUT};

const CONFIG: [(&str, &str); 2] = [
    (KEY_DATA_REST_URL, "https://market-data.testnet.grvt.io"),
    (KEY_REST_TIMEOUT, "5000ms"),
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
fn the_factory_declares_no_order_entry_at_record_readiness() {
    let cfg = config();
    let caps = Grvt.caps(&cfg).unwrap();
    assert_eq!(caps.exec, None);
    assert_eq!(caps.exec_limits, None);
    assert_eq!(caps.readiness_ceiling, Readiness::Record);
    assert!(Grvt.exec_codec(&cfg, Secrets::new()).is_none());
    assert!(Grvt.test_connection(&cfg, Secrets::new()).is_none());
    assert_eq!(Grvt.plan_exec(&cfg), Ok(Vec::new()));
    assert_eq!(Grvt.exec_account_key(&cfg), Ok(None));
    assert_eq!(Grvt.id(), "GRVT");
    assert!(Grvt.discover(&cfg).is_ok());
}

#[test]
fn the_caps_declare_no_feed_yet_and_grvts_matching() {
    let expected = VenueCaps {
        exec: None,
        matching: MatchingCaps {
            // 25 ms on every order but a cancel: an overstatement, since a post-only order is
            // not held either.
            speed_bump: Some(SpeedBump {
                delay: Duration::from_millis(25),
                applies_to: SpeedBumpScope::AllButCancels,
            }),
            // Within one sub-account.
            stp_scope: StpScope::Account,
        },
        md: MdCaps {
            encoding: Encoding::Json,
            touch_sources: Vec::new(),
            books: Vec::new(),
            trades: TradeCaps {
                source: FeedSource::None,
                aggressor: false,
                trade_id: false,
            },
            funding: FundingCaps {
                source: FeedSource::None,
                interval_reported: false,
                next_time_reported: false,
            },
            stats: FeedSource::None,
            mark: FeedSource::None,
            index: FeedSource::None,
            status: FeedSource::None,
            ts_precision: Duration::from_nanos(1),
            topology: ConnTopology::Shared {
                max_subscriptions: Some(150),
            },
            max_conn_lifetime: None,
        },
        limits: vec![RateLimit {
            scope: LimitScope::Ip,
            ops: TagSet::of(&[OpKind::Rest]),
            per: Duration::from_secs(60),
            units: 500,
        }],
        exec_limits: None,
        readiness_ceiling: Readiness::Record,
    };
    assert_eq!(Grvt.caps(&config()), Ok(expected));
}

#[test]
fn the_schema_names_every_key_the_venue_reads() {
    let schema = Grvt.config_schema();
    let keys: Vec<_> = schema.iter().map(|f| f.key).collect();
    assert_eq!(keys, [KEY_DATA_REST_URL, KEY_REST_TIMEOUT]);
    assert_eq!(
        (KEY_DATA_REST_URL, KEY_REST_TIMEOUT),
        ("grvt.data_rest_url", "grvt.rest_timeout")
    );
    let units: Vec<_> = schema.iter().map(|f| f.unit).collect();
    assert_eq!(units, [FieldUnit::Dimensionless, FieldUnit::Duration]);
    assert!(schema.iter().all(|f| f.scope == ConfigScope::Process));
    assert!(schema.iter().all(|f| !f.doc.is_empty()));
    // No host is written into the schema's text: the consumer configures it.
    assert!(schema.iter().all(|f| !f.doc.contains("grvt.io")));
}

#[test]
fn every_key_is_required_with_no_default() {
    let subs = BTreeSet::new();
    for (key, _) in CONFIG {
        let cfg = without(key);
        assert_eq!(Grvt.caps(&cfg), Err(ConfigError::Missing(key)), "{key}");
        assert_eq!(
            Grvt.plan_md(&cfg, &SpecTable::new(), &subs),
            Err(VenueError::Config(ConfigError::Missing(key))),
            "{key}"
        );
        assert_eq!(
            Grvt.discover(&cfg).err(),
            Some(VenueError::Config(ConfigError::Missing(key))),
            "{key}"
        );
    }
}

#[test]
fn an_invalid_origin_or_timeout_is_refused() {
    for (key, value) in [
        (KEY_DATA_REST_URL, "wss://market-data.testnet.grvt.io"),
        (KEY_DATA_REST_URL, "market-data.testnet.grvt.io"),
        (KEY_DATA_REST_URL, "https://"),
        (
            KEY_DATA_REST_URL,
            "https://market-data.testnet.grvt.io/full",
        ),
        (KEY_DATA_REST_URL, "https://market-data.testnet.grvt.io?x=1"),
        (
            KEY_DATA_REST_URL,
            "https://user@market-data.testnet.grvt.io",
        ),
        (KEY_DATA_REST_URL, "https://testnet..grvt.io"),
        (KEY_DATA_REST_URL, "https://market-data.testnet.grvt.io:"),
        (KEY_DATA_REST_URL, "https://market-data.testnet.grvt.io:0"),
        (
            KEY_DATA_REST_URL,
            "https://market-data.testnet.grvt.io:65536",
        ),
        (KEY_DATA_REST_URL, "https://market-data.testnet.grvt.io:x"),
        (
            KEY_DATA_REST_URL,
            "https://market-data.testnet.grvt.io:+443",
        ),
        (KEY_DATA_REST_URL, "https://a_b.example"),
        (KEY_DATA_REST_URL, "https://999.1.1.1"),
        (KEY_DATA_REST_URL, "https://[::1"),
        (KEY_DATA_REST_URL, "https://[g::1]"),
        (KEY_DATA_REST_URL, "https://[::1]x"),
        (KEY_DATA_REST_URL, "https://[::1]:"),
        // Plain HTTP only to a loopback test stub.
        (KEY_DATA_REST_URL, "http://market-data.testnet.grvt.io"),
        (KEY_DATA_REST_URL, "http://10.0.0.1:8080"),
        (KEY_DATA_REST_URL, "http://[2001:db8::1]"),
        (KEY_REST_TIMEOUT, "5s"),
        (KEY_REST_TIMEOUT, "5000"),
        (KEY_REST_TIMEOUT, "ms"),
        (KEY_REST_TIMEOUT, "0ms"),
        (KEY_REST_TIMEOUT, "+5ms"),
        (KEY_REST_TIMEOUT, "99999999999999999999ms"),
    ] {
        let mut cfg = config();
        cfg.insert(key, value);
        match Grvt.caps(&cfg) {
            Err(ConfigError::Invalid { key: named, .. }) => assert_eq!(named, key, "{value}"),
            other => panic!("{key}={value}: {other:?}"),
        }
        match Grvt.discover(&cfg) {
            Err(VenueError::Config(ConfigError::Invalid { key: named, .. })) => {
                assert_eq!(named, key, "{value}")
            }
            Err(other) => panic!("{key}={value}: {other:?}"),
            Ok(_) => panic!("{key}={value}: planned"),
        }
    }
    for origin in [
        "https://market-data.grvt.io",
        "https://market-data.testnet.grvt.io/",
        "https://127.0.0.1",
        "https://[2001:db8::1]:443",
        "http://127.0.0.2:80",
        "http://localhost",
        "http://[::1]:3456",
    ] {
        let mut cfg = config();
        cfg.insert(KEY_DATA_REST_URL, origin);
        assert!(Grvt.caps(&cfg).is_ok(), "{origin}");
        assert!(Grvt.discover(&cfg).is_ok(), "{origin}");
    }
}

#[test]
fn plan_md_plans_nothing_and_refuses_every_feed_until_the_codec_lands() {
    let cfg = config();
    let specs = SpecTable::new();
    assert_eq!(Grvt.plan_md(&cfg, &specs, &BTreeSet::new()), Ok(Vec::new()));
    for feed in [
        Feed::Book(BookId(0)),
        Feed::Touch(TouchSourceId(0)),
        Feed::Trades,
        Feed::Mark,
        Feed::Index,
        Feed::Funding,
        Feed::Stats,
    ] {
        let s = sub(feed);
        assert_eq!(
            Grvt.plan_md(&cfg, &specs, &BTreeSet::from([s])),
            Err(VenueError::UnsupportedFeed(s)),
            "{feed:?}"
        );
    }
}

/// A sink that keeps what it is handed.
#[derive(Default)]
struct Kept(Vec<MdEvent>);

impl MdSink for Kept {
    fn push(&mut self, _meta: VenueMeta, event: MdEvent) {
        self.0.push(event);
    }
}

#[test]
fn the_codec_refuses_every_subscription_and_decodes_nothing() {
    let cfg = config();
    let ep = EndpointPlan {
        stream: StreamId(0),
        transport: MdTransport::Socket {
            url: WireUrl::plain("wss://market-data.testnet.grvt.io/ws/full"),
        },
        subs: Vec::new(),
    };
    let mut codec = Grvt.md_codec(&cfg, &ep);
    let specs = SpecTable::new();
    let mut fx = Effects::new();
    codec.on_open(&mut fx);
    assert!(fx.is_empty());
    assert_eq!(codec.subscribe(&[], &[], &specs, &mut fx), Ok(()));
    let trades = sub(Feed::Trades);
    let mark = sub(Feed::Mark);
    assert_eq!(
        codec.subscribe(&[trades, mark], &[], &specs, &mut fx),
        Err(VenueError::UnsupportedFeed(trades))
    );
    assert_eq!(
        codec.subscribe(&[], &[mark], &specs, &mut fx),
        Err(VenueError::UnsupportedFeed(mark))
    );
    assert!(fx.is_empty());
    let caps = Grvt.caps(&cfg).unwrap();
    let mut sink = Kept::default();
    let frame = r#"{"stream":"v1.book.d"}"#;
    let decoded = dispatch_market_data(&caps, |scope| {
        codec.on_frame(RawFrame::Text(frame), scope, &specs, &mut sink, &mut fx)
    });
    assert_eq!(
        decoded,
        Err(DecodeError::Malformed("no GRVT feed is decoded yet"))
    );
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
    assert_eq!(
        answered,
        Err(DecodeError::Malformed(
            "no GRVT market-data request is made"
        ))
    );
    codec.on_timer(TimerTag(1), MonoNs(1), WallNs(1), &mut sink, &mut fx);
    assert!(sink.0.is_empty());
    assert!(fx.is_empty());
    assert_eq!(codec.keepalive(), None);
    let response = HttpResponse {
        status: 200,
        headers: &[],
        body: b"{}",
    };
    assert_eq!(
        codec.redact_inbound(Inbound::Frame(RawFrame::Text(frame))),
        InboundSpans::NONE
    );
    assert_eq!(
        codec.redact_inbound(Inbound::Http(HttpTag(1), response)),
        InboundSpans::NONE
    );
}
