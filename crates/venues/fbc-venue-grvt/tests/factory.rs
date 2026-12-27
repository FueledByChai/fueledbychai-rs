//! GRVT's factory (FBC-tw23, FBC-asng): declared with no order entry (`exec: None`,
//! `Readiness::Record`, no order-entry codec, endpoint or credential; decision 0194 item 9), its
//! feeds, its matching values and its rate limits as GRVT documents them; every
//! configuration key required with no default and checked; and one connection planned to `/ws/full`
//! until the streams pass the 150 GRVT allows, every subscription checked first.

mod common;

use std::collections::BTreeSet;
use std::time::Duration;

use fbc_core::{
    BookCaps, BookId, Cadence, Channel, ConfigError, ConfigScope, ConnTopology, Continuity,
    DecodeError, Effects, Encoding, ExchTsKind, Feed, FeedSource, FieldUnit, FundingCaps,
    HttpFailure, HttpResponse, HttpTag, Inbound, InboundSpans, InstrumentId, LimitScope,
    MatchingCaps, MdCaps, MdCodec, MdTransport, OpKind, QueueModelQuality, RateLimit, RawFrame,
    Readiness, Secrets, SeqDomain, SpecTable, SpeedBump, SpeedBumpScope, StpScope, StreamId,
    Subscription, TagSet, TouchSourceCaps, TouchSourceId, TradeCaps, VenueCaps, VenueConfig,
    VenueError, VenueFactory, WireUrl, dispatch_market_data,
};
use fbc_venue_grvt::{
    Grvt, KEY_DATA_REST_URL, KEY_DATA_WS_URL, KEY_REST_TIMEOUT, KEY_RESUBSCRIBE_WAIT,
};

use common::{
    BOOK, BTC, BTC_NAME, CONFIG, Kept, TICKER, book_sub, config, every_feed, many_specs, specs,
    sub, subscribe,
};

fn without(key: &str) -> VenueConfig {
    let mut cfg = VenueConfig::new();
    for (k, v) in CONFIG {
        if k != key {
            cfg.insert(k, v);
        }
    }
    cfg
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
fn the_caps_declare_each_feed_and_grvts_matching() {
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
            touch_sources: vec![TouchSourceCaps {
                channel: "v1.mini.d",
                cadence: Cadence::Realtime,
                seq_domain: SeqDomain::Own,
                ts_kind: ExchTsKind::Unknown,
                includes_channels: TagSet::of(&[Channel::Public]),
            }],
            books: vec![BookCaps {
                channel: "v1.book.d",
                max_depth: u16::MAX,
                cadence: Cadence::Capped(Duration::from_millis(50)),
                continuity: Continuity::PrevId,
                windowed: false,
                rest_anchor: false,
                includes_channels: TagSet::of(&[Channel::Public]),
                queue_model: QueueModelQuality::BracketOnly,
            }],
            trades: TradeCaps {
                source: FeedSource::Stream,
                aggressor: true,
                // Two numbers joined by a hyphen, which no `TradeId` holds.
                trade_id: false,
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
            ts_precision: Duration::from_nanos(1),
            topology: ConnTopology::Shared {
                // 150 streams, two of them at most for one subscription.
                max_subscriptions: Some(75),
            },
            max_conn_lifetime: None,
        },
        limits: vec![
            RateLimit {
                scope: LimitScope::Ip,
                ops: TagSet::of(&[OpKind::Rest]),
                per: Duration::from_secs(60),
                units: 500,
            },
            RateLimit {
                scope: LimitScope::Ip,
                ops: TagSet::of(&[OpKind::Subscribe]),
                per: Duration::from_secs(60),
                units: 300,
            },
        ],
        exec_limits: None,
        readiness_ceiling: Readiness::Record,
    };
    assert_eq!(Grvt.caps(&config()), Ok(expected));
}

#[test]
fn the_schema_names_every_key_the_venue_reads() {
    let schema = Grvt.config_schema();
    let keys: Vec<_> = schema.iter().map(|f| f.key).collect();
    assert_eq!(keys, CONFIG.map(|(key, _)| key));
    assert_eq!(
        keys,
        [
            "grvt.data_rest_url",
            "grvt.rest_timeout",
            "grvt.data_ws_url",
            "grvt.resubscribe_wait"
        ]
    );
    let units: Vec<_> = schema.iter().map(|f| f.unit).collect();
    let (origin, wait) = (FieldUnit::Dimensionless, FieldUnit::Duration);
    assert_eq!(units, [origin, wait, origin, wait]);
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
        (KEY_DATA_WS_URL, "https://market-data.testnet.grvt.io"),
        (KEY_DATA_WS_URL, "market-data.testnet.grvt.io"),
        (KEY_DATA_WS_URL, "wss://market-data.testnet.grvt.io/ws/full"),
        (KEY_DATA_WS_URL, "ws://market-data.testnet.grvt.io"),
        (KEY_RESUBSCRIBE_WAIT, "2s"),
        (KEY_RESUBSCRIBE_WAIT, "0ms"),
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
fn a_websocket_origin_is_wss_or_ws_to_a_loopback_host() {
    for origin in [
        "wss://market-data.grvt.io",
        "wss://market-data.testnet.grvt.io/",
        "ws://127.0.0.1:3456",
        "ws://localhost",
    ] {
        let mut cfg = config();
        cfg.insert(KEY_DATA_WS_URL, origin);
        let subs = BTreeSet::from([book_sub(BTC)]);
        let plans = Grvt.plan_md(&cfg, &specs(), &subs).unwrap();
        let url = format!("{}/ws/full", origin.trim_end_matches('/'));
        assert_eq!(
            plans[0].transport,
            MdTransport::Socket {
                url: WireUrl::plain(url)
            }
        );
    }
}

#[test]
fn plan_md_carries_a_set_on_one_connection_and_refuses_what_is_not_decoded() {
    let cfg = config();
    let specs = specs();
    assert_eq!(Grvt.plan_md(&cfg, &specs, &BTreeSet::new()), Ok(Vec::new()));
    let mut subs: BTreeSet<Subscription> = every_feed(BTC).into_iter().collect();
    subs.insert(book_sub(common::ETH));
    let plans = Grvt.plan_md(&cfg, &specs, &subs).unwrap();
    assert_eq!(plans.len(), 1);
    assert_eq!(plans[0].stream, StreamId(0));
    assert_eq!(plans[0].subs, subs.iter().copied().collect::<Vec<_>>());
    for feed in [Feed::Book(BookId(1)), Feed::Touch(TouchSourceId(1))] {
        let s = sub(BTC, feed);
        let set = BTreeSet::from([book_sub(BTC), s]);
        let refused = Err(VenueError::UnsupportedFeed(s));
        assert_eq!(Grvt.plan_md(&cfg, &specs, &set), refused, "{feed:?}");
    }
    let unlisted = InstrumentId::new(99);
    assert_eq!(
        Grvt.plan_md(&cfg, &specs, &BTreeSet::from([book_sub(unlisted)])),
        Err(VenueError::UnknownInstrument(unlisted))
    );
}

#[test]
fn a_set_past_what_a_connection_holds_is_split_by_whole_markets() {
    let cfg = config();
    let specs = many_specs(80);
    let subs_of = |feeds: &[Feed], n: u32| -> BTreeSet<Subscription> {
        let insts = (1..=n).map(InstrumentId::new);
        insts
            .flat_map(|i| feeds.iter().map(move |f| sub(i, *f)))
            .collect()
    };
    let sizes = |subs: &BTreeSet<Subscription>| -> Vec<usize> {
        let plans = Grvt.plan_md(&cfg, &specs, subs).unwrap();
        let carried: Vec<_> = plans.iter().flat_map(|p| p.subs.clone()).collect();
        assert_eq!(carried, subs.iter().copied().collect::<Vec<_>>());
        for (i, plan) in plans.iter().enumerate() {
            assert_eq!(usize::from(plan.stream.0), i);
        }
        plans.iter().map(|p| p.subs.len()).collect()
    };
    // Two streams a market, its book and its ticker: 75 markets are 150 streams.
    let book = [Feed::Book(fbc_venue_grvt::BOOK_DELTA)];
    assert_eq!(sizes(&subs_of(&book, 75)), [75]);
    assert_eq!(sizes(&subs_of(&book, 76)), [75, 1]);
    // Seven subscriptions a market: ten markets are 70, and an eleventh would be 77.
    let every: Vec<Feed> = every_feed(BTC).iter().map(|s| s.feed).collect();
    assert_eq!(sizes(&subs_of(&every, 11)), [70, 7]);
}

#[test]
fn the_factory_s_codec_subscribes_on_its_stream_and_needs_no_http_or_keepalive() {
    let cfg = config();
    let specs = specs();
    let plan = Grvt.plan_md(&cfg, &specs, &BTreeSet::from([book_sub(BTC)]));
    let mut codec = Grvt.md_codec(&cfg, &plan.unwrap()[0]);
    let mut fx = Effects::new();
    codec.on_open(&mut fx);
    assert!(fx.is_empty());
    codec
        .subscribe(&[book_sub(BTC)], &[], &specs, &mut fx)
        .unwrap();
    let frames: Vec<_> = fx.take().into_iter().filter_map(sent).collect();
    assert_eq!(
        frames,
        [subscribe(BOOK, BTC_NAME, 1), subscribe(TICKER, BTC_NAME, 2)]
    );
    let caps = Grvt.caps(&cfg).unwrap();
    let mut sink = Kept::default();
    let answered = dispatch_market_data(&caps, |scope| {
        let failed = Err(HttpFailure::NotSent);
        codec.on_http(HttpTag(1), failed, scope, &specs, &mut sink, &mut fx)
    });
    let refused = DecodeError::Malformed("no GRVT market-data request is made");
    assert_eq!(answered, Err(refused));
    assert!(sink.0.is_empty() && fx.is_empty());
    assert_eq!(codec.keepalive(), None);
    let response = HttpResponse {
        status: 200,
        headers: &[],
        body: b"{}",
    };
    for input in [
        Inbound::Frame(RawFrame::Text("{}")),
        Inbound::Http(HttpTag(1), response),
    ] {
        assert_eq!(codec.redact_inbound(input), InboundSpans::NONE);
    }
}

/// The frame an effect sends on the plan's stream, or `None` for a timer.
fn sent(effect: fbc_core::Effect) -> Option<String> {
    match effect {
        fbc_core::Effect::Send { stream, frame, .. } => {
            assert_eq!(stream, StreamId(0));
            Some(String::from_utf8(frame.bytes().to_vec()).unwrap())
        }
        _ => None,
    }
}

/// A codec under a configuration the factory refuses refuses every subscription with its error.
#[test]
fn a_codec_under_a_refused_configuration_takes_no_subscription() {
    let cfg = without(KEY_RESUBSCRIBE_WAIT);
    let mut codec = fbc_venue_grvt::GrvtMd::new(StreamId(0), &cfg);
    let mut fx = Effects::new();
    let missing = VenueError::Config(ConfigError::Missing(KEY_RESUBSCRIBE_WAIT));
    let refused = codec.subscribe(&[book_sub(BTC)], &[], &specs(), &mut fx);
    assert_eq!(refused, Err(missing));
    assert!(fx.is_empty());
}
