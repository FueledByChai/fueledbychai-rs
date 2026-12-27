//! FBC-tw23's done line: the hand-built `fixtures/grvt/rest` answer of
//! `POST /full/v1/all_instruments` decodes into one draft per perpetual on the order book, with
//! its exact tick, smallest size, smallest order value and signing parameters; an instrument of
//! another kind and one not on the order book are not listed; an inactive one is listed as not
//! trading, with what its status still allows, as is one whose status is missing or not known, and
//! a delisted one is not listed; and any other required field that is missing or malformed, or a
//! zero tick, size or order value, refuses the answer by its name. Beside it: the request, what no
//! row states, the tolerant reader (decision 0186), and the Java library's ticker rule.

use std::time::Duration;

use fbc_core::{
    AssetKey, AssetSym, DecodeError, Effect, FundingSpec, Header, HttpFailure, HttpMethod,
    HttpRequest, HttpResponse, InstrumentKind, InstrumentSpecDraft, Lots, Money, OpKind, PlanError,
    PlanStep, PriceGrid, RateCharge, SigningParams, SizeStep, SymbolError, TradingStatus,
    TrafficClass, VenueConfig, VenueFactory, VenueNativeId, WireSlice, WireUrl,
    dispatch_market_data,
};
use fbc_venue_grvt::discover::{INSTRUMENTS_BODY, INSTRUMENTS_PATH, INSTRUMENTS_TAG};
use fbc_venue_grvt::{
    Grvt, KEY_DATA_REST_URL, KEY_DATA_WS_URL, KEY_REST_TIMEOUT, KEY_RESUBSCRIBE_WAIT,
};
use rust_decimal::Decimal;
use serde_json::{Map, Value, json};

const ANSWER: &str = include_str!("../../../../fixtures/grvt/rest/all_instruments.json");

const ORIGIN: &str = "https://market-data.testnet.grvt.io";

/// The rows listed, in the answer's order.
const LISTED: [&str; 10] = [
    "BTC_USDT_Perp",
    "ETH_USDT_Perp",
    "KPEPE_USDT_Perp",
    "AAPL_USDT_Perp",
    "XAU_USDT_Perp",
    "DOGE_USDT_Perp",
    "ADA_USDT_Perp",
    "NVDA_USDT_Perp",
    "TSLA_USDT_Perp",
    "SUI_USDT_Perp",
];

fn cfg() -> VenueConfig {
    let mut cfg = VenueConfig::new();
    cfg.insert(KEY_DATA_REST_URL, ORIGIN);
    cfg.insert(KEY_REST_TIMEOUT, "5000ms");
    cfg.insert(KEY_DATA_WS_URL, "wss://market-data.testnet.grvt.io");
    cfg.insert(KEY_RESUBSCRIBE_WAIT, "2000ms");
    cfg
}

/// Discovery's plan run against one answer.
fn run(
    answer: Result<HttpResponse<'_>, HttpFailure>,
) -> Result<Vec<InstrumentSpecDraft>, PlanError> {
    let caps = Grvt.caps(&cfg()).unwrap();
    let plan = Grvt.discover(&cfg()).unwrap();
    let step = dispatch_market_data(&caps, |scope| {
        plan.parse(&[(INSTRUMENTS_TAG, answer)], scope)
    })?;
    match step {
        PlanStep::Done(drafts) => Ok(drafts),
        PlanStep::Next(_) => panic!("discovery is one round"),
    }
}

fn status(status: u16, body: &[u8]) -> Result<Vec<InstrumentSpecDraft>, PlanError> {
    run(Ok(HttpResponse {
        status,
        headers: &[],
        body,
    }))
}

fn decode(answer: &Value) -> Result<Vec<InstrumentSpecDraft>, PlanError> {
    status(200, answer.to_string().as_bytes())
}

fn answer() -> Value {
    serde_json::from_str(ANSWER).unwrap()
}

/// The row of `answer` with this name.
fn row<'a>(answer: &'a mut Value, name: &str) -> &'a mut Map<String, Value> {
    answer["result"]
        .as_array_mut()
        .unwrap()
        .iter_mut()
        .find(|r| r["instrument"] == name)
        .unwrap_or_else(|| panic!("{name} in the answer"))
        .as_object_mut()
        .unwrap()
}

/// The fixture with one field of one row set, or removed.
fn edited(name: &str, field: &str, value: Option<Value>) -> Value {
    let mut answer = answer();
    let row = row(&mut answer, name);
    match value {
        Some(v) => row.insert(field.into(), v),
        None => row.remove(field),
    };
    answer
}

fn names(drafts: &[InstrumentSpecDraft]) -> Vec<&str> {
    drafts.iter().map(|d| d.venue_symbol.as_wire()).collect()
}

fn find<'a>(drafts: &'a [InstrumentSpecDraft], name: &str) -> &'a InstrumentSpecDraft {
    drafts
        .iter()
        .find(|d| d.venue_symbol.as_wire() == name)
        .unwrap_or_else(|| panic!("{name} listed"))
}

fn dec(s: &str) -> Decimal {
    Decimal::from_str_exact(s).unwrap()
}

fn sym(s: &str) -> AssetSym {
    AssetSym::new(s).unwrap()
}

fn lots(n: i64) -> Lots {
    Lots::new(n).unwrap()
}

fn malformed(part: &'static str) -> Result<Vec<InstrumentSpecDraft>, PlanError> {
    Err(PlanError::Decode(DecodeError::Malformed(part)))
}

fn missing(field: &'static str) -> Result<Vec<InstrumentSpecDraft>, PlanError> {
    Err(PlanError::Missing(field))
}

// ---------------------------------------------------------------------------------------------
// The done line.
// ---------------------------------------------------------------------------------------------

#[test]
fn each_perpetuals_tick_size_order_value_and_signing_parameters_are_exact() {
    let drafts = decode(&answer()).unwrap();
    assert_eq!(names(&drafts), LISTED);
    // (name, tick, smallest size, smallest order value in nanos, hash, base and quote decimals)
    for (name, tick, size, notional, hash, underlying, settlement) in [
        (
            "BTC_USDT_Perp",
            "0.2",
            "0.002",
            130_000_000_000,
            "0xfbc001",
            8,
            7,
        ),
        (
            "ETH_USDT_Perp",
            "0.05",
            "0.01",
            17_000_000_000,
            "0xfbc003",
            10,
            5,
        ),
        (
            "KPEPE_USDT_Perp",
            "0.0000004",
            "3",
            4_000_000_000,
            "0xfbc006",
            4,
            7,
        ),
        (
            "AAPL_USDT_Perp",
            "0.03",
            "0.02",
            5_500_000_000,
            "0xfbc007",
            7,
            8,
        ),
        (
            "XAU_USDT_Perp",
            "0.25",
            "10",
            7_000_000_001,
            "0xfbc008",
            0,
            4,
        ),
    ] {
        let d = find(&drafts, name);
        assert_eq!(d.price_grid, PriceGrid::fixed(dec(tick)).unwrap(), "{name}");
        assert_eq!(d.price_grid.finest(), dec(tick), "{name}");
        // The smallest size is the step, and the smallest order is one step.
        assert_eq!(d.size_step, SizeStep::new(dec(size)).unwrap(), "{name}");
        assert_eq!(d.size_step.get(), dec(size), "{name}");
        assert_eq!(d.min_size, lots(1), "{name}");
        assert_eq!(
            d.min_notional,
            Some(Money::new(notional, sym("USDT"))),
            "{name}"
        );
        assert_eq!(
            d.native_id,
            Some(VenueNativeId::Text(hash.into())),
            "{name}"
        );
        assert_eq!(
            d.signing,
            Some(SigningParams::AssetDecimals {
                underlying,
                settlement,
            }),
            "{name}"
        );
        assert_eq!(d.status, TradingStatus::Trading, "{name}");
    }
    // The base and quote decimals are not taken for each other, and the whole draft is as said.
    let btc = find(&drafts, "BTC_USDT_Perp");
    let expected = InstrumentSpecDraft {
        asset: AssetKey {
            base: sym("BTC"),
            quote: sym("USDT"),
            kind: InstrumentKind::Perpetual,
        },
        venue_symbol: btc.venue_symbol.clone(),
        native_id: Some(VenueNativeId::Text("0xfbc001".into())),
        price_grid: PriceGrid::fixed(dec("0.2")).unwrap(),
        quote_grid: None,
        size_step: SizeStep::new(dec("0.002")).unwrap(),
        min_size: lots(1),
        min_notional: Some(Money::new(130_000_000_000, sym("USDT"))),
        max_order_size: None,
        position_limit: Some(lots(600_000)),
        price_band: None,
        max_open_orders: Some(20),
        multiplier: Decimal::ONE,
        settle_ccy: sym("USDT"),
        funding: FundingSpec::Unknown,
        public_fees: None,
        status: TradingStatus::Trading,
        sessions: None,
        signing: Some(SigningParams::AssetDecimals {
            underlying: 8,
            settlement: 7,
        }),
        order_shapes: None,
    };
    assert_eq!(btc, &expected);
    // More digits than a floating-point reading holds are kept.
    let long = "0.1234567890123456789";
    for field in ["tick_size", "min_size"] {
        let drafts = decode(&edited("ETH_USDT_Perp", field, Some(json!(long)))).unwrap();
        let eth = find(&drafts, "ETH_USDT_Perp");
        let read = match field {
            "tick_size" => eth.price_grid.finest(),
            _ => eth.size_step.get(),
        };
        assert_eq!(read, dec(long), "{field}");
    }
}

#[test]
fn an_instrument_of_another_kind_is_not_listed() {
    let drafts = decode(&answer()).unwrap();
    for name in [
        "BTC_USDT_Fut_20Oct23",
        "ETH_USDT_Call_20Oct23_2800",
        "ETH_USDT_Put_20Oct23_2800",
        "EUR_USDC_SFP",
    ] {
        assert!(!names(&drafts).contains(&name), "{name}");
    }
    // The row's kind decides, one GRVT adds later included, and the rest of the row is unread.
    for kind in ["FUTURE", "CALL", "PUT", "STABLE_PERP", "SPOT", "perpetual"] {
        let mut answer = edited("BTC_USDT_Perp", "kind", Some(json!(kind)));
        let btc = row(&mut answer, "BTC_USDT_Perp");
        btc.insert("tick_size".into(), json!("0"));
        for unread in ["status", "venues", "instrument_hash"] {
            btc.remove(unread);
        }
        assert_eq!(names(&decode(&answer).unwrap()), LISTED[1..], "{kind}");
    }
}

#[test]
fn a_perpetual_not_on_the_order_book_is_not_listed() {
    let drafts = decode(&answer()).unwrap();
    assert!(!names(&drafts).contains(&"SOL_USDT_Perp"));
    // Its venues alone keep it out.
    let on_book = edited(
        "SOL_USDT_Perp",
        "venues",
        Some(json!(["ADDED_LATER", "RFQ", "ORDERBOOK"])),
    );
    assert!(names(&decode(&on_book).unwrap()).contains(&"SOL_USDT_Perp"));
    for venues in [json!([]), json!(["RFQ"]), json!(["ADDED_LATER"])] {
        let mut answer = edited("BTC_USDT_Perp", "venues", Some(venues.clone()));
        row(&mut answer, "BTC_USDT_Perp").remove("status");
        assert_eq!(names(&decode(&answer).unwrap()), LISTED[1..], "{venues}");
    }
}

#[test]
fn an_inactive_perpetual_is_listed_as_not_trading() {
    let drafts = decode(&answer()).unwrap();
    for (name, status, read) in [
        ("BTC_USDT_Perp", "ACTIVE", TradingStatus::Trading),
        ("DOGE_USDT_Perp", "REDUCE_ONLY", TradingStatus::ReduceOnly),
        ("ADA_USDT_Perp", "MAINTENANCE", TradingStatus::CancelOnly),
        ("NVDA_USDT_Perp", "HALTED", TradingStatus::Halted),
        ("TSLA_USDT_Perp", "CLOSED", TradingStatus::CancelOnly),
        ("SUI_USDT_Perp", "PENDING", TradingStatus::Halted),
    ] {
        assert_eq!(row(&mut answer(), name)["status"], status);
        let listed = find(&drafts, name);
        assert_eq!(listed.status, read, "{status}");
        // Its status changes nothing else of its draft: what an exit or a cancel needs is there.
        let active = decode(&edited(name, "status", Some(json!("ACTIVE")))).unwrap();
        let mut expected = find(&active, name).clone();
        assert_eq!(expected.status, TradingStatus::Trading, "{name}");
        expected.status = read;
        assert_eq!(listed, &expected, "{name}");
        // And it is held to every field, as an active one is.
        assert_eq!(
            decode(&edited(name, "tick_size", None)),
            missing("tick_size"),
            "{name}"
        );
    }
}

#[test]
fn a_perpetual_whose_status_is_missing_or_not_known_is_listed_as_halted() {
    for name in ["BTC_USDT_Perp", "SUI_USDT_Perp"] {
        let known = decode(&answer()).unwrap();
        for status in [
            None,
            Some(Value::Null),
            Some(json!("ADDED_LATER")),
            Some(json!("active")),
            Some(json!("")),
        ] {
            let unknown = edited(name, "status", status.clone());
            let drafts = decode(&unknown).unwrap();
            // It is halted, the rest of its draft is as before, and so is every other market's.
            let mut expected = known.clone();
            for d in &mut expected {
                if d.venue_symbol.as_wire() == name {
                    d.status = TradingStatus::Halted;
                }
            }
            assert_eq!(drafts, expected, "{status:?} on {name}");
            // The rest of the row is read in full.
            let mut broken = unknown;
            row(&mut broken, name).remove("min_notional");
            assert_eq!(
                decode(&broken),
                missing("min_notional"),
                "{status:?} on {name}"
            );
        }
    }
}

#[test]
fn a_delisted_perpetual_is_not_listed() {
    let drafts = decode(&answer()).unwrap();
    assert_eq!(row(&mut answer(), "LUNA_USDT_Perp")["status"], "DELISTED");
    assert!(!names(&drafts).contains(&"LUNA_USDT_Perp"));
    // Its status alone keeps it out, and the rest of it is unread.
    let active = edited("LUNA_USDT_Perp", "status", Some(json!("ACTIVE")));
    assert!(names(&decode(&active).unwrap()).contains(&"LUNA_USDT_Perp"));
    let broken = edited("LUNA_USDT_Perp", "tick_size", None);
    assert_eq!(names(&decode(&broken).unwrap()), LISTED);
}

#[test]
fn a_missing_field_refuses_the_answer_by_its_name() {
    for field in [
        "instrument",
        "instrument_hash",
        "base",
        "quote",
        "kind",
        "venues",
        "base_decimals",
        "quote_decimals",
        "tick_size",
        "min_size",
        "min_notional",
    ] {
        // On the first row and the last listed, not yet open: the whole answer is refused.
        for name in ["BTC_USDT_Perp", "SUI_USDT_Perp"] {
            for value in [None, Some(Value::Null)] {
                assert_eq!(
                    decode(&edited(name, field, value.clone())),
                    missing(field),
                    "{field} {value:?} on {name}"
                );
            }
        }
    }
    assert_eq!(decode(&json!({})), missing("result"));
    assert_eq!(decode(&json!({"result": null})), missing("result"));
}

#[test]
fn a_malformed_or_zero_field_refuses_the_answer_by_its_name() {
    let refused = |field: &'static str, value: Value| {
        for name in ["BTC_USDT_Perp", "AAPL_USDT_Perp", "TSLA_USDT_Perp"] {
            assert_eq!(
                decode(&edited(name, field, Some(value.clone()))),
                malformed(field),
                "{field}={value} on {name}"
            );
        }
    };
    for field in ["tick_size", "min_size", "min_notional"] {
        for value in [
            json!("0"),
            json!("0.000"),
            // Finer than a decimal holds: refused, never rounded.
            json!("0.010000000000000000000000000000001"),
        ] {
            refused(field, value);
        }
    }
    for field in ["tick_size", "min_size", "min_notional", "max_position_size"] {
        for value in [
            json!("-0.01"),
            json!("abc"),
            json!(""),
            json!("1e-2"),
            json!(" 0.01"),
            json!(".01"),
            json!("1."),
            json!("+0.01"),
            json!("0,01"),
            json!("1_0"),
            json!("1.2.3"),
            json!(0.01),
            json!(1),
            json!(true),
        ] {
            refused(field, value);
        }
    }
    for value in [
        json!("0x0"),
        json!("0x000000"),
        json!("0x"),
        json!("fbc001"),
        json!("0Xfbc001"),
        json!("0xfbc00g"),
        json!(format!("0x{}", "1".repeat(65))),
        json!(16_498_689),
    ] {
        refused("instrument_hash", value);
    }
    for field in ["base_decimals", "quote_decimals"] {
        for value in [json!(-3), json!(256), json!(9.5), json!("9"), json!(true)] {
            refused(field, value);
        }
    }
    for field in ["base", "quote"] {
        for value in [
            json!(""),
            json!("SEVENTEEN_LETTERS"),
            json!("B TC"),
            json!(1),
        ] {
            refused(field, value);
        }
    }
    for value in [
        json!("BTC-USDT-Perp"),
        json!("BTC_USDT"),
        json!("SOL_USDT_Perp"),
        json!("BTC_USDT_perp"),
        json!(""),
        json!(7),
    ] {
        refused("instrument", value);
    }
    refused("kind", json!(1));
    for value in [
        json!("ORDERBOOK"),
        json!({}),
        json!([1]),
        json!(["ORDERBOOK", null]),
    ] {
        refused("venues", value);
    }
    for value in [json!(1), json!(true), json!(["ACTIVE"]), json!({})] {
        refused("status", value);
    }
    // An order value finer than a nano, or past what a decimal holds in nanos, is not exact.
    refused("min_notional", json!("0.0000000001"));
    refused("min_notional", json!("79228162514264337593543950335"));
    // A position limit of more steps than a count of lots holds.
    refused("max_position_size", json!("79228162514264337593543950335"));
}

#[test]
fn an_answer_of_another_shape_is_refused() {
    assert_eq!(
        status(200, b"not json"),
        malformed("instruments answer is not JSON")
    );
    assert_eq!(
        decode(&json!([])),
        malformed("instruments answer is not an object")
    );
    assert_eq!(decode(&json!({"result": {}})), malformed("result"));
    assert_eq!(
        decode(&json!({"result": ["BTC_USDT_Perp"]})),
        malformed("result: a row is not an object")
    );
    // GRVT's documented rate refusal.
    assert_eq!(
        status(
            429,
            br#"{"request_id":1,"code":1006,"message":"m","status":429}"#
        ),
        Err(PlanError::Status {
            tag: INSTRUMENTS_TAG,
            status: 429
        })
    );
    assert_eq!(
        run(Err(HttpFailure::TimedOut)),
        Err(PlanError::Http {
            tag: INSTRUMENTS_TAG,
            failure: HttpFailure::TimedOut
        })
    );
    // An answer listing nothing lists nothing.
    assert_eq!(decode(&json!({"result": []})), Ok(Vec::new()));
}

// ---------------------------------------------------------------------------------------------
// Beside it.
// ---------------------------------------------------------------------------------------------

#[test]
fn discovery_is_one_public_request() {
    let plan = Grvt.discover(&cfg()).unwrap();
    assert_eq!(
        plan.requests(),
        [Effect::Http {
            tag: INSTRUMENTS_TAG,
            req: HttpRequest {
                method: HttpMethod::Post,
                url: WireUrl::plain("https://market-data.testnet.grvt.io/full/v1/all_instruments"),
                headers: vec![Header {
                    name: "Content-Type",
                    value: "application/json".to_owned(),
                    redact: false,
                }],
                body: WireSlice::plain(INSTRUMENTS_BODY.as_bytes().to_vec()),
            },
            rpc: None,
            timeout: Duration::from_secs(5),
            class: TrafficClass::Normal,
            charge: RateCharge::one(OpKind::Rest, None),
        }]
    );
    assert_eq!(INSTRUMENTS_PATH, "/full/v1/all_instruments");
    assert_eq!(
        serde_json::from_str::<Value>(INSTRUMENTS_BODY).unwrap(),
        json!({"kinds": ["PERPETUAL"]}),
        "no is_active filter, which could hide a market that still takes cancels"
    );
    // A trailing slash on the origin is not doubled.
    let mut slashed = cfg();
    slashed.insert(KEY_DATA_REST_URL, &format!("{ORIGIN}/"));
    assert_eq!(Grvt.discover(&slashed).unwrap().requests(), plan.requests());
}

#[test]
fn two_listed_rows_naming_one_instrument_or_sharing_a_hash_refuse_the_answer() {
    let mut twice = answer();
    let mut again = row(&mut twice, "BTC_USDT_Perp").clone();
    again.insert("instrument_hash".into(), json!("0xfbc0ff"));
    twice["result"].as_array_mut().unwrap().push(json!(again));
    assert_eq!(decode(&twice), malformed("instrument: listed twice"));
    // As a number: neither the digits' case nor leading zeros make it another.
    for hash in ["0xfbc001", "0xFBC001", "0x00fbc001"] {
        for name in ["XAU_USDT_Perp", "TSLA_USDT_Perp"] {
            assert_eq!(
                decode(&edited(name, "instrument_hash", Some(json!(hash)))),
                malformed("instrument_hash: two instruments share it"),
                "{hash} on {name}"
            );
        }
    }
    // A row left out holds nothing against one that is listed, a delisted one of its name included.
    for left_out in ["SOL_USDT_Perp", "LUNA_USDT_Perp"] {
        let mut shared = edited(left_out, "instrument_hash", Some(json!("0xfbc001")));
        row(&mut shared, left_out).insert("instrument".into(), json!("BTC_USDT_Perp"));
        assert_eq!(names(&decode(&shared).unwrap()), LISTED, "{left_out}");
    }
}

#[test]
fn a_hash_and_the_decimals_are_kept_as_stated() {
    let longest = format!("0x{}", "1".repeat(64));
    for hash in ["0x03b301", "0x03B30F", longest.as_str()] {
        let drafts = decode(&edited(
            "ETH_USDT_Perp",
            "instrument_hash",
            Some(json!(hash)),
        ))
        .unwrap();
        assert_eq!(
            find(&drafts, "ETH_USDT_Perp").native_id,
            Some(VenueNativeId::Text(hash.into()))
        );
    }
    for (field, underlying, settlement) in [("base_decimals", 255, 5), ("quote_decimals", 10, 255)]
    {
        let drafts = decode(&edited("ETH_USDT_Perp", field, Some(json!(255)))).unwrap();
        assert_eq!(
            find(&drafts, "ETH_USDT_Perp").signing,
            Some(SigningParams::AssetDecimals {
                underlying,
                settlement
            }),
            "{field}"
        );
    }
}

#[test]
fn the_quote_is_the_currency_of_settlement_and_of_the_order_value() {
    let mut answer = edited("ETH_USDT_Perp", "quote", Some(json!("USDC")));
    row(&mut answer, "ETH_USDT_Perp").insert("instrument".into(), json!("ETH_USDC_Perp"));
    let drafts = decode(&answer).unwrap();
    let eth = find(&drafts, "ETH_USDC_Perp");
    assert_eq!(eth.asset.quote, sym("USDC"));
    assert_eq!(eth.settle_ccy, sym("USDC"));
    assert_eq!(
        eth.min_notional,
        Some(Money::new(17_000_000_000, sym("USDC")))
    );
}

#[test]
fn a_position_limit_is_whole_steps_within_what_is_stated() {
    let limit = |value: Option<Value>| {
        let drafts = decode(&edited("AAPL_USDT_Perp", "max_position_size", value)).unwrap();
        find(&drafts, "AAPL_USDT_Perp").position_limit
    };
    // The step is 0.02.
    for (stated, steps) in [
        ("14250.0", 712_500),
        ("0.05", 2),
        ("0.0599999999999999999999999999", 2),
        ("0.01", 0),
        // One digit short of the hundredth step: a rounded quotient would give 100.
        ("1.9999999999999999999999999999", 99),
        ("0", 0),
        ("0.000", 0),
    ] {
        assert_eq!(limit(Some(json!(stated))), Some(lots(steps)), "{stated}");
    }
    assert_eq!(limit(None), None);
    assert_eq!(limit(Some(Value::Null)), None);
}

#[test]
fn what_no_field_settles_is_left_unset() {
    for d in decode(&answer()).unwrap() {
        // The cap on the funding rate has no stated unit, so no schedule is claimed.
        assert_eq!(d.funding, FundingSpec::Unknown);
        assert_eq!(d.sessions, None);
        assert_eq!(d.max_order_size, None);
        assert_eq!(d.order_shapes, None);
        assert_eq!(d.public_fees, None);
        assert_eq!(d.max_open_orders, Some(20));
    }
}

#[test]
fn a_member_not_read_is_passed_over() {
    let mut added = answer();
    added["added_later"] = json!([{"instrument": 1}]);
    let btc = row(&mut added, "BTC_USDT_Perp");
    btc.insert("added_later".into(), json!({"tick_size": "0"}));
    // Documented members that are not read, whatever they hold.
    btc.insert("funding_interval_hours".into(), json!("eight"));
    btc.insert("triple_swap_day".into(), json!("FRIDAY"));
    btc.remove("asset_class");
    assert_eq!(decode(&added), decode(&answer()));
}

#[test]
fn the_ticker_rule_maps_x_usdt_to_the_perpetual_discovery_lists() {
    let drafts = decode(&answer()).unwrap();
    for (ticker, name) in [
        ("BTC/USDT", "BTC_USDT_Perp"),
        (" kpepe/usdt ", "KPEPE_USDT_Perp"),
    ] {
        assert_eq!(
            Grvt.parse_fbc_common_symbol(ticker),
            Ok(find(&drafts, name).asset),
            "{ticker}"
        );
    }
    for (ticker, err) in [
        ("BTC/USDC", SymbolError::Unmapped),
        ("BTC/USD", SymbolError::Unmapped),
        ("BTC", SymbolError::NotCommonForm),
        ("BTC_USDT_Perp", SymbolError::NotCommonForm),
        ("", SymbolError::NotCommonForm),
    ] {
        assert_eq!(Grvt.parse_fbc_common_symbol(ticker), Err(err), "{ticker}");
    }
}
