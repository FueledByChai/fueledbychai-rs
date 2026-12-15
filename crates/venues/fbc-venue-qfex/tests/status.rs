//! FBC-64hq's done line, the codec alone (decision 0178): the status poll `plan_md` plans when the
//! consumer sets both status keys, driven as the runtime drives a poll endpoint
//! (`status_harness::Sim`) on the hand-built one-symbol answers of `fixtures/qfex/rest/status/`.
//! `tests/status_stub.rs` runs it in the runtime.

#[allow(dead_code)]
mod probe_harness;
mod status_harness;

use std::collections::BTreeSet;

use fbc_core::{
    ConfigError, DecodeError, Effect, Effects, EndpointPlan, Feed, FeedSource, FieldUnit,
    HttpFailure, HttpResponse, Inbound, InboundSpans, InstrumentId, MdEvent, MdSink, MdTransport,
    PlanError, RawFrame, StreamId, TradingStatus, VenueConfig, VenueError, VenueFactory, VenueMeta,
    WireUrl, dispatch_market_data,
};
use fbc_venue_qfex::discover::REFDATA_TAG;
use fbc_venue_qfex::probe::{
    KEY_EXEC_MODE, PRODUCTION_MDS, PRODUCTION_RECONNECTING, PRODUCTION_REST, PRODUCTION_SUPERVISED,
    PRODUCTION_TRADE,
};
use fbc_venue_qfex::{
    KEY_MDS_URL, KEY_REST_TIMEOUT, KEY_REST_URL, KEY_STATUS_INTERVAL, KEY_STATUS_MAX_AGE, Qfex,
    STATUS_STREAM,
};
use serde_json::{Value, json};

use status_harness::{
    AAPL, DELISTED, HALTED, INTERVAL, MAX_AGE, NVDA, SYMBOLS, Seen, Sim, TRADING, answer,
    answer_json, config, keyed, poll_plan, polled, specs, specs_from, sub, subs,
};

/// A configuration of each mode, with no status key: none, both probe modes on QFEX's origins and
/// on loopback, and both production modes.
fn every_mode() -> Vec<VenueConfig> {
    let production = |mode| {
        let cfg = probe_harness::on("primary", PRODUCTION_TRADE, PRODUCTION_REST, PRODUCTION_MDS);
        probe_harness::with(cfg, KEY_EXEC_MODE, mode)
    };
    let mut modes = vec![
        config(),
        production(PRODUCTION_SUPERVISED),
        production(PRODUCTION_RECONNECTING),
    ];
    modes.extend(probe_harness::every_mode("primary"));
    modes
}

// ----- The keys, the plan and the caps (item 1) -----

#[test]
fn with_neither_key_nothing_changes_and_with_both_the_poll_is_planned_and_declared() {
    let (specs, subs) = (specs(), subs());
    for cfg in every_mode() {
        let socket = EndpointPlan {
            stream: StreamId(0),
            transport: MdTransport::Socket {
                url: WireUrl::plain(cfg.get(KEY_MDS_URL).unwrap()),
            },
            subs: subs.iter().copied().collect(),
        };
        let without = Qfex.caps(&cfg).unwrap();
        assert_eq!(without.md.status, FeedSource::None);
        let planned = Qfex.plan_md(&cfg, &specs, &subs).unwrap();
        assert_eq!(planned, std::slice::from_ref(&socket));

        // The socket keeps its place, so its connection number, and the poll carries what it does.
        let both = keyed(cfg.clone(), Some("10s"), Some("30s"));
        let rest = cfg.get(KEY_REST_URL).unwrap().trim_end_matches('/');
        let poll = EndpointPlan {
            stream: STATUS_STREAM,
            transport: MdTransport::Poll {
                base_url: WireUrl::plain(rest),
            },
            subs: socket.subs.clone(),
        };
        let planned = Qfex.plan_md(&both, &specs, &subs).unwrap();
        assert_eq!(planned, [socket, poll]);
        let mut with = Qfex.caps(&both).unwrap();
        assert_eq!(with.md.status, FeedSource::Poll);
        with.md.status = FeedSource::None;
        assert_eq!(with, without);

        for cfg in [&cfg, &both] {
            let none = Qfex.plan_md(cfg, &specs, &BTreeSet::new()).unwrap();
            assert_eq!(none, []);
        }
        // Each endpoint gets its own codec: the socket's writes its subscriptions.
        let mut fx = Effects::new();
        let mut codec = Qfex.md_codec(&both, &planned[0]);
        (codec.subscribe(&planned[0].subs, &[], &specs, &mut fx)).unwrap();
        let wrote = |e: &Effect| matches!(e, Effect::Send { .. });
        assert!(!fx.is_empty() && fx.as_slice().iter().all(wrote), "{fx:?}");
    }
    // With neither key the REST origin and timeout stay discovery's alone.
    let mut md = VenueConfig::new();
    md.insert(KEY_MDS_URL, "wss://mds.qfex.com");
    assert!(Qfex.caps(&md).is_ok());
    assert!(Qfex.plan_md(&md, &specs, &subs).is_ok());

    let schema = Qfex.config_schema();
    let field = |key: &str| schema.iter().find(|f| f.key == key).unwrap();
    for key in [KEY_STATUS_INTERVAL, KEY_STATUS_MAX_AGE] {
        assert_eq!(field(key).unit, FieldUnit::Duration, "{key}");
        assert_eq!(field(key).scope, field(KEY_REST_TIMEOUT).scope, "{key}");
    }
}

#[test]
fn one_key_alone_or_one_out_of_range_is_refused_naming_it() {
    let (specs, subs) = (specs(), subs());
    let poll = poll_plan(&polled(), &specs, &subs);
    let refused = |cfg: VenueConfig, key: &str, what: &str| {
        let err = Qfex.caps(&cfg).unwrap_err();
        let (ConfigError::Missing(named) | ConfigError::Invalid { key: named, .. }) = err;
        assert_eq!(named, key, "{what}");
        for subs in [subs.clone(), BTreeSet::new()] {
            let planned = Qfex.plan_md(&cfg, &specs, &subs);
            assert_eq!(planned, Err(VenueError::Config(err)), "{what}");
        }
        let discovered = Qfex.discover(&cfg).map(|_| ());
        assert_eq!(discovered, Err(VenueError::Config(err)), "{what}");
        // A codec built for the endpoint all the same refuses every subscription with it.
        let mut fx = Effects::new();
        let mut codec = Qfex.md_codec(&cfg, &poll);
        codec.on_open(&mut fx);
        let taken = codec.subscribe(&poll.subs, &[], &specs, &mut fx);
        assert_eq!(taken, Err(VenueError::Config(err)), "{what}");
        assert!(fx.is_empty(), "{what}");
        err
    };
    // With neither key no poll is planned, and a codec built for one all the same refuses too.
    let mut codec = Qfex.md_codec(&config(), &poll);
    let taken = codec.subscribe(&poll.subs, &[], &specs, &mut Effects::new());
    let missing = ConfigError::Missing(KEY_STATUS_INTERVAL);
    assert_eq!(taken, Err(VenueError::Config(missing)));

    let one = |interval, age| keyed(config(), interval, age);
    assert_eq!(
        refused(one(Some("10s"), None), KEY_STATUS_MAX_AGE, "no age"),
        ConfigError::Missing(KEY_STATUS_MAX_AGE)
    );
    assert_eq!(
        refused(one(None, Some("30s")), KEY_STATUS_INTERVAL, "no interval"),
        ConfigError::Missing(KEY_STATUS_INTERVAL)
    );
    for bad in [
        "0s",
        "0ms",
        "",
        "10",
        "1.5s",
        "-1s",
        "+9s",
        "ten",
        "18446744073709551615s",
    ] {
        refused(one(Some(bad), Some("30s")), KEY_STATUS_INTERVAL, bad);
        refused(one(Some("10s"), Some(bad)), KEY_STATUS_MAX_AGE, bad);
    }
    // No longer than the 5 s REST timeout, so two reads of a market could overlap.
    for short in ["4999ms", "5000ms", "5s"] {
        refused(one(Some(short), Some("30s")), KEY_STATUS_INTERVAL, short);
    }
    // Under three intervals, so one lost read could halt a market.
    refused(one(Some("10s"), Some("29999ms")), KEY_STATUS_MAX_AGE, "age");
    let most = "18446744073709551615ms";
    refused(one(Some(most), Some(most)), KEY_STATUS_MAX_AGE, "past u64");
    for (interval, age) in [("5001ms", "15003ms"), ("10s", "30s"), ("10s", "30000ms")] {
        assert!(Qfex.caps(&one(Some(interval), Some(age))).is_ok());
    }
    // What the poll reads beside them is discovery's, and required with them.
    let mut no_rest = VenueConfig::new();
    no_rest.insert(KEY_MDS_URL, "wss://mds.qfex.com");
    let no_rest = keyed(no_rest, Some("10s"), Some("30s"));
    refused(no_rest.clone(), KEY_REST_TIMEOUT, "no timeout");
    let mut no_origin = no_rest;
    no_origin.insert(KEY_REST_TIMEOUT, "5s");
    refused(no_origin, KEY_REST_URL, "no origin");
}

// ----- The reads (item 2) -----

#[test]
fn each_market_is_read_at_once_then_every_interval_as_discovery_reads_it() {
    let mut sim = Sim::new();
    assert_eq!(sim.in_flight(), [(AAPL, 0.0), (NVDA, 0.0)]);

    // Discovery's request but for its tag and the symbol asked for.
    let plan = Qfex.discover(&polled()).unwrap();
    let [discovery] = plan.requests() else {
        panic!("one GET")
    };
    for (asked, (_, symbol)) in sim.asked.iter().zip(SYMBOLS) {
        let mut asked = asked.clone();
        let Effect::Http { tag, req, .. } = &mut asked else {
            unreachable!()
        };
        assert_eq!(
            req.url.as_str(),
            format!("https://api.qfex.com/refdata?ticker={symbol}")
        );
        *tag = REFDATA_TAG;
        req.url = WireUrl::plain("https://api.qfex.com/refdata");
        assert_eq!(asked, *discovery);
    }

    for at in [10.0, 20.0, 30.0] {
        sim.show(AAPL, "aapl_active");
        sim.show(NVDA, "nvda_inactive");
        sim.to(at - 0.001);
        assert_eq!(sim.in_flight(), [], "before {at}");
        sim.to(at);
        assert_eq!(sim.in_flight(), [(AAPL, at), (NVDA, at)]);
    }
}

#[test]
fn one_read_of_a_market_is_in_flight_at_a_time() {
    let mut sim = Sim::new();
    sim.show(NVDA, "nvda_inactive");
    // Held past its next timer, which the runtime does only when its thread ran late: the read due
    // then follows the answer, and the next comes an interval after it.
    sim.to(10.0);
    assert_eq!(sim.in_flight(), [(AAPL, 0.0), (NVDA, 10.0)]);
    sim.to(12.0);
    sim.show(AAPL, "aapl_active");
    assert_eq!(sim.in_flight(), [(NVDA, 10.0), (AAPL, 12.0)]);
    sim.show(NVDA, "nvda_inactive");
    sim.show(AAPL, "aapl_active");
    sim.to(21.999);
    assert_eq!(sim.in_flight(), [(NVDA, 20.0)]);
    sim.to(22.0);
    assert_eq!(sim.in_flight(), [(NVDA, 20.0), (AAPL, 22.0)]);
}

#[test]
fn a_symbol_goes_into_the_query_percent_encoded() {
    // No symbol QFEX lists needs it; discovery admits any printable ASCII asset.
    let mut doc = answer_json("aapl_active");
    doc["data"][0]["base_asset"] = json!("A&B#1");
    doc["data"][0]["symbol"] = json!("A&B#1-USD");
    let body = doc.to_string();
    let specs = specs_from(body.as_bytes(), &[(AAPL, "A&B#1-USD")]);
    let mut sim = Sim::with(&polled(), specs, &BTreeSet::from([sub(AAPL, Feed::Mark)]));
    let read = sim.reads.remove(0);
    assert_eq!(
        read.url,
        "https://api.qfex.com/refdata?ticker=A%26B%231-USD"
    );
    let response = HttpResponse {
        status: 200,
        headers: &[],
        body: body.as_bytes(),
    };
    sim.respond(&read, Ok(response)).unwrap();
    assert_eq!(sim.reported, [(0.0, AAPL, TRADING)]);
}

// ----- What an answer shows (item 3) -----

#[test]
fn each_status_is_reported_once_and_again_only_when_it_changes() {
    let mut sim = Sim::new();
    let script = [
        ("aapl_active", "nvda_inactive"),
        ("aapl_active", "nvda_inactive"),
        ("aapl_inactive", "nvda_inactive"),
        ("aapl_inactive", "nvda_active"),
        // Back to ACTIVE is Trading at that answer, with no window after it.
        ("aapl_active", "nvda_active"),
        ("aapl_delisted", "nvda_active"),
        ("aapl_delisted", "nvda_active"),
        ("aapl_active", "nvda_active"),
    ];
    for (k, (aapl, nvda)) in script.into_iter().enumerate() {
        let sent = (k as u64 * INTERVAL) as f64;
        sim.to(sent + 0.5);
        sim.show(NVDA, nvda);
        sim.to(sent + 1.0);
        sim.show(AAPL, aapl);
    }
    let expected = [
        (0.5, NVDA, HALTED),
        (1.0, AAPL, TRADING),
        (21.0, AAPL, HALTED),
        (30.5, NVDA, TRADING),
        (41.0, AAPL, TRADING),
        (51.0, AAPL, DELISTED),
        (71.0, AAPL, TRADING),
    ];
    assert_eq!(sim.reported, expected);
}

/// `name`'s answer, its entry's `status` set to `status`, or removed.
fn with_status(name: &str, status: Option<Value>) -> Value {
    let mut doc = answer_json(name);
    let entry = doc["data"][0].as_object_mut().unwrap();
    match status {
        Some(status) => entry.insert("status".to_owned(), status),
        None => entry.remove("status"),
    };
    doc
}

#[test]
fn an_unknown_status_halts_the_market_it_was_asked_for_alone() {
    let unknown = [
        answer_json("aapl_unknown"),
        with_status("aapl_active", Some(json!("active"))),
        with_status("aapl_active", Some(json!(""))),
        with_status("aapl_active", Some(Value::Null)),
        with_status("aapl_active", Some(json!(1))),
        with_status("aapl_active", None),
    ];
    for doc in unknown {
        let mut sim = Sim::new();
        sim.show(AAPL, "aapl_active");
        sim.show(NVDA, "nvda_active");
        sim.to(10.0);
        sim.reply(AAPL, 200, doc.to_string().as_bytes()).unwrap();
        sim.show(NVDA, "nvda_active");
        sim.to(20.0);
        sim.show(AAPL, "aapl_active");
        let expected = [
            (0.0, AAPL, TRADING),
            (0.0, NVDA, TRADING),
            (10.0, AAPL, HALTED),
            (20.0, AAPL, TRADING),
        ];
        assert_eq!(sim.reported, expected, "{doc}");
    }
    // An answer is read for the market it was asked for alone, whatever else it lists.
    let mut sim = Sim::new();
    let mut doc = with_status("nvda_inactive", None);
    let aapl = answer_json("aapl_active")["data"][0].clone();
    let rest = [json!({"symbol": 7}), json!("x"), Value::Null, aapl];
    doc["data"].as_array_mut().unwrap().extend(rest);
    sim.reply(AAPL, 200, doc.to_string().as_bytes()).unwrap();
    assert_eq!(sim.reported, [(0.0, AAPL, TRADING)]);
}

#[test]
fn discovery_and_the_poll_map_a_status_alike() {
    let cfg = config();
    let caps = Qfex.caps(&cfg).unwrap();
    let discovered = |doc: &Value| {
        let body = doc.to_string();
        let response = HttpResponse {
            status: 200,
            headers: &[],
            body: body.as_bytes(),
        };
        let plan = Qfex.discover(&cfg).unwrap();
        dispatch_market_data(&caps, |scope| {
            plan.parse(&[(REFDATA_TAG, Ok(response))], scope)
        })
        .map(|step| step.done().unwrap()[0].status)
    };
    let polled = |doc: &Value| {
        let mut sim = Sim::new();
        sim.reply(AAPL, 200, doc.to_string().as_bytes()).unwrap();
        sim.reported[0].2
    };
    let known: [(&str, TradingStatus); 3] = [
        ("ACTIVE", TRADING),
        ("INACTIVE", HALTED),
        ("DELISTED", DELISTED),
    ];
    for (name, status) in known {
        let doc = with_status("aapl_active", Some(json!(name)));
        assert_eq!(
            (discovered(&doc), polled(&doc)),
            (Ok(status), status),
            "{name}"
        );
    }
    // Discovery keeps its own rule for any other: the whole answer is refused.
    let doc = answer_json("aapl_unknown");
    let refused = PlanError::Decode(DecodeError::Malformed("status"));
    assert_eq!((discovered(&doc), polled(&doc)), (Err(refused), HALTED));
}

// ----- What shows nothing, and the bound (items 4 to 6) -----

/// How a read shows nothing of `AAPL-USD`: no response, or an answer with its status and body; and
/// whether the codec takes it, or refuses it so that the session counts a decode error.
type Nothing = (Result<(u16, Vec<u8>), HttpFailure>, bool);

fn showing_nothing() -> Vec<Nothing> {
    let halted = answer("aapl_inactive");
    let with = |key: &str, value: Option<Value>| {
        let mut doc = answer_json("aapl_inactive");
        let members = doc.as_object_mut().unwrap();
        match value {
            Some(value) => members.insert(key.to_owned(), value),
            None => members.remove(key),
        };
        doc.to_string().into_bytes()
    };
    let no_list = |body: Vec<u8>| (Ok((200, body)), false);
    let no_market = |body: Vec<u8>| (Ok((200, body)), true);
    let mut unnamed = answer_json("aapl_inactive");
    unnamed["data"][0].as_object_mut().unwrap().remove("symbol");
    vec![
        (Err(HttpFailure::NotSent), true),
        (Err(HttpFailure::TimedOut), true),
        (Err(HttpFailure::Lost), true),
        (Ok((304, halted.clone())), true),
        (Ok((429, halted.clone())), true),
        (Ok((500, halted.clone())), true),
        // Not a refdata list.
        no_list(Vec::new()),
        no_list(halted[..halted.len() / 2].to_vec()),
        no_list(b"[]".to_vec()),
        no_list(with("type", None)),
        no_list(with("type", Some(json!("error")))),
        no_list(with("data", None)),
        no_list(with("data", Some(json!({})))),
        // A list without the market.
        no_market(answer("empty")),
        no_market(with("data", Some(Value::Null))),
        no_market(with("data", Some(json!([null, 7, {}])))),
        no_market(answer("nvda_inactive")),
        no_market(unnamed.to_string().into_bytes()),
    ]
}

/// Answers `sim`'s read of `AAPL-USD` in flight with one of [`showing_nothing`].
fn nothing(sim: &mut Sim, (what, taken): &Nothing) {
    let result = match what {
        Ok((status, body)) => sim.reply(AAPL, *status, body),
        Err(failure) => {
            let read = sim.read_of(AAPL);
            sim.respond(&read, Err(*failure))
        }
    };
    assert_eq!(result.is_ok(), *taken, "{what:?}");
}

#[test]
fn one_read_that_shows_nothing_changes_nothing_at_the_smallest_maximum_age() {
    assert_eq!(MAX_AGE, 3 * INTERVAL);
    for case in showing_nothing() {
        let mut sim = Sim::new();
        sim.show(AAPL, "aapl_active");
        // Every second read shows nothing, each answered as late as its timeout allows.
        for k in 1..=8 {
            sim.to((k * INTERVAL) as f64 + 4.999);
            match k % 2 {
                1 => nothing(&mut sim, &case),
                _ => sim.show(AAPL, "aapl_active"),
            }
        }
        sim.reported.retain(|(_, inst, _)| *inst == AAPL);
        assert_eq!(sim.reported, [(0.0, AAPL, TRADING)], "{case:?}");
    }
}

#[test]
fn one_lost_read_halts_nothing_though_its_timeout_is_taken_after_the_next_timer() {
    // The shortest interval and maximum age a 5 s timeout admits. A lost read's timeout is due 1 ms
    // before the market's next timer, and the runtime may take that timer first.
    let cfg = keyed(config(), Some("5001ms"), Some("15003ms"));
    for case in showing_nothing() {
        let mut sim = Sim::with(&cfg, specs(), &BTreeSet::from([sub(AAPL, Feed::Mark)]));
        sim.late = 1_000_000;
        let mut answered = 0;
        while sim.at() < 60.0 {
            if let Some(&(_, sent)) = sim.in_flight().first() {
                if answered % 2 == 0 {
                    sim.show(AAPL, "aapl_active");
                    answered += 1;
                } else if sim.at() > sent + 5.004 {
                    nothing(&mut sim, &case);
                    answered += 1;
                }
            }
            sim.to(sim.at() + 0.001);
        }
        assert_eq!(sim.reported, [(0.0, AAPL, TRADING)], "{case:?}");
        assert!(answered > 10, "{answered} reads answered");
    }
}

#[test]
fn a_timer_fired_past_the_maximum_age_halts_a_market_until_its_next_answer() {
    // The process stood still for `late` seconds, with no read lost: 30 s halts nothing, 31 s does.
    for (late, halted) in [(20, false), (21, true)] {
        let mut sim = Sim::with(&polled(), specs(), &BTreeSet::from([sub(AAPL, Feed::Mark)]));
        sim.show(AAPL, "aapl_active");
        sim.late = late * 1_000_000_000;
        sim.to(10.0);
        sim.show(AAPL, "aapl_active");
        sim.to(42.0);
        sim.show(AAPL, "aapl_active");
        let mut expected = vec![(0.0, AAPL, TRADING)];
        if halted {
            expected.extend([(41.0, AAPL, HALTED), (42.0, AAPL, TRADING)]);
        }
        assert_eq!(sim.reported, expected, "{late} s late");
    }
}

#[test]
fn a_market_no_read_has_shown_for_the_maximum_age_is_halted_alone_and_the_next_read_lifts_it() {
    for case in showing_nothing() {
        // The age counts from the send of the last read that showed it, at 10 s, not from its
        // answer 4.9 s later: 38 s is passed at 50 s by the first alone.
        let cfg = keyed(config(), Some("10s"), Some("38s"));
        let mut sim = Sim::with(&cfg, specs(), &subs());
        sim.show(AAPL, "aapl_active");
        sim.show(NVDA, "nvda_active");
        sim.to(14.9);
        sim.show(AAPL, "aapl_active");
        sim.show(NVDA, "nvda_active");
        for at in [20.0, 30.0, 40.0, 50.0, 60.0, 70.0] {
            sim.to(at);
            nothing(&mut sim, &case);
            sim.show(NVDA, "nvda_active");
        }
        sim.to(81.0);
        sim.show(AAPL, "aapl_active");
        let expected = [
            (0.0, AAPL, TRADING),
            (0.0, NVDA, TRADING),
            (50.0, AAPL, HALTED),
            (81.0, AAPL, TRADING),
        ];
        assert_eq!(sim.reported, expected, "{case:?}");
    }
}

#[test]
fn the_maximum_age_itself_halts_nothing() {
    let mut sim = Sim::new();
    sim.show(AAPL, "aapl_active");
    sim.show(NVDA, "nvda_active");
    for at in [10.0, 20.0, 30.0, 40.0] {
        sim.to(at);
        sim.lose(AAPL);
        sim.lose(NVDA);
    }
    // 30 s old at 30 s, 40 s old at 40 s.
    let halted = [(40.0, AAPL, HALTED), (40.0, NVDA, HALTED)];
    assert_eq!(sim.reported[2..], halted);
}

#[test]
fn a_market_never_shown_is_halted_one_maximum_age_after_it_was_subscribed() {
    let mut sim = Sim::with(&polled(), specs(), &BTreeSet::from([sub(AAPL, Feed::Mark)]));
    let mut subscribed = false;
    while sim.at() < 60.0 {
        let at = sim.at();
        for (inst, _) in sim.in_flight() {
            sim.lose(inst);
        }
        if at >= 13.0 && !subscribed {
            sim.subscribe(&[sub(NVDA, Feed::Mark)], &[]);
            subscribed = true;
        }
        sim.to(at + 1.0);
    }
    assert_eq!(sim.reported, [(40.0, AAPL, HALTED), (53.0, NVDA, HALTED)]);
}

#[test]
fn a_market_reported_delisted_stays_so_past_the_bound() {
    let mut sim = Sim::new();
    sim.show(AAPL, "aapl_delisted");
    sim.show(NVDA, "nvda_inactive");
    for k in 1..=9 {
        sim.to((k * INTERVAL) as f64);
        sim.reply(AAPL, 200, &answer("empty")).unwrap();
        sim.lose(NVDA);
    }
    assert_eq!(sim.reported, [(0.0, AAPL, DELISTED), (0.0, NVDA, HALTED)]);
}

// ----- Subscriptions (item 8) -----

#[test]
fn a_market_subscribed_midway_is_read_at_once_and_reported_at_its_first_answer() {
    let mut sim = Sim::with(&polled(), specs(), &BTreeSet::from([sub(AAPL, Feed::Mark)]));
    sim.show(AAPL, "aapl_active");
    sim.to(13.0);
    sim.show(AAPL, "aapl_active");
    sim.subscribe(&[sub(NVDA, Feed::Mark), sub(AAPL, Feed::Trades)], &[]);
    // A second subscription of a market asks for nothing more.
    assert_eq!(sim.in_flight(), [(NVDA, 13.0)]);
    sim.to(14.0);
    sim.show(NVDA, "nvda_inactive");
    assert_eq!(sim.reported, [(0.0, AAPL, TRADING), (14.0, NVDA, HALTED)]);
    sim.to(23.0);
    assert_eq!(sim.in_flight(), [(AAPL, 20.0), (NVDA, 23.0)]);
}

#[test]
fn a_market_whose_one_feed_is_swapped_in_one_call_keeps_its_timer_and_its_last_report() {
    // As the runtime asks when a consumer wants another feed of a market in place of its only one.
    let mut sim = Sim::with(&polled(), specs(), &BTreeSet::from([sub(AAPL, Feed::Mark)]));
    sim.show(AAPL, "aapl_active");
    sim.to(5.0);
    sim.subscribe(&[sub(AAPL, Feed::Trades)], &[sub(AAPL, Feed::Mark)]);
    assert_eq!(sim.in_flight(), []);
    sim.to(10.0);
    sim.show(AAPL, "aapl_active");
    assert_eq!(sim.reported, [(0.0, AAPL, TRADING)]);
}

#[test]
fn a_subscription_change_naming_an_unknown_instrument_is_refused_whole() {
    let mut sim = Sim::with(&polled(), specs(), &BTreeSet::from([sub(NVDA, Feed::Mark)]));
    sim.show(NVDA, "nvda_active");
    let mut fx = Effects::new();
    let add = [AAPL, InstrumentId::new(9)].map(|inst| sub(inst, Feed::Mark));
    let taken = (sim.codec).subscribe(&add, &[sub(NVDA, Feed::Mark)], &sim.specs, &mut fx);
    assert!(taken.is_err());
    assert!(fx.is_empty(), "{fx:?}");
    // Nothing of it was kept: the market it would have added is none once its own feed is taken
    // and removed, and the one it would have removed is still read.
    sim.subscribe(&[sub(AAPL, Feed::Trades)], &[]);
    sim.subscribe(&[], &[sub(AAPL, Feed::Trades)]);
    sim.show(AAPL, "aapl_active");
    assert_eq!(sim.reported, [(0.0, NVDA, TRADING)]);
    sim.to(10.0);
    assert_eq!(sim.in_flight(), [(NVDA, 10.0)]);
}

#[test]
fn a_removed_market_is_read_no_more_and_a_late_answer_for_it_changes_nothing() {
    let mut sim = Sim::new();
    sim.show(NVDA, "nvda_active");
    // One of its two subscriptions left: still a market, its read still its own.
    sim.subscribe(&[], &[sub(AAPL, Feed::Trades)]);
    assert_eq!(sim.in_flight(), [(AAPL, 0.0)]);
    sim.to(1.0);
    sim.subscribe(&[], &[sub(AAPL, Feed::Mark)]);
    sim.to(2.0);
    // Subscribed again while the old read is in flight: read afresh.
    sim.subscribe(&[sub(AAPL, Feed::Mark)], &[]);
    assert_eq!(sim.in_flight(), [(AAPL, 0.0), (AAPL, 2.0)]);
    let before = sim.reported.clone();
    sim.show(AAPL, "aapl_inactive");
    assert_eq!(sim.reported, before, "the removed market's answer");
    sim.show(AAPL, "aapl_active");
    assert_eq!(sim.reported[1..], [(2.0, AAPL, TRADING)]);
    // Its old timer asks for nothing: one read at 10 s, NVDA's, and its own at 12 s.
    sim.to(11.9);
    assert_eq!(sim.in_flight(), [(NVDA, 10.0)]);
    sim.to(12.0);
    assert_eq!(sim.in_flight(), [(NVDA, 10.0), (AAPL, 12.0)]);

    // With no market left, no read and no timer.
    sim.subscribe(&[], &[sub(AAPL, Feed::Mark), sub(NVDA, Feed::Mark)]);
    let (asked, reported) = (sim.asked.len(), sim.reported.clone());
    sim.to(100.0);
    assert_eq!((sim.asked.len(), sim.timers()), (asked, 0));
    assert_eq!(sim.reported, reported);
}

#[test]
fn two_markets_answers_are_taken_in_either_order() {
    let run = |order: [(_, &str); 2]| {
        let mut sim = Sim::new();
        for (inst, name) in order {
            sim.show(inst, name);
        }
        let mut seen: Vec<Seen> = sim.reported;
        seen.sort_by_key(|(_, inst, _)| *inst);
        seen
    };
    let (aapl, nvda) = ((AAPL, "aapl_active"), (NVDA, "nvda_inactive"));
    let expected = [(0.0, AAPL, TRADING), (0.0, NVDA, HALTED)];
    assert_eq!(run([aapl, nvda]), expected);
    assert_eq!(run([nvda, aapl]), expected);
}

#[test]
fn the_poll_takes_no_frame_keeps_no_stream_alive_and_names_no_credential() {
    struct Nothing;
    impl MdSink for Nothing {
        fn push(&mut self, _: VenueMeta, ev: MdEvent) {
            panic!("pushed {ev:?}")
        }
    }
    let mut sim = Sim::new();
    assert_eq!(sim.codec.keepalive(), None);
    let frame = RawFrame::Text("{}");
    assert_eq!(
        sim.codec.redact_inbound(Inbound::Frame(frame)),
        InboundSpans::NONE
    );
    let (codec, specs) = (&mut sim.codec, &sim.specs);
    let caps = Qfex.caps(&polled()).unwrap();
    let taken = dispatch_market_data(&caps, |scope| {
        codec.on_frame(frame, scope, specs, &mut Nothing, &mut Effects::new())
    });
    assert!(taken.is_err());
}
