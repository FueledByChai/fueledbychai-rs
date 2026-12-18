//! FBC-0b29's done line, the discovery half: the hand-built `fixtures/monaco/rest` pages of
//! `GET /api/v1/market/pairs` decode into one list of perpetual drafts, each round of the plan
//! naming the next until `totalPages` (decisions 0048 and 0183); a spot pair sharing a
//! perpetual's symbol is left out; the grids and sizes are exact; an inactive pair is not trading;
//! and a tick or step that is missing, malformed, zero or negative refuses the answer by its
//! field's name. Beside it: every request carries Monaco's required `User-Agent`, and the paging
//! is bounded as 0183 says (a `totalPages` past 10000 or one that changes, a `total` that changes,
//! a wrong `page` or `pageSize`, a capped total, a page over 100 pairs or a perpetual listed twice
//! refuses the answer, a short page or a `total` above the pairs read is read, and no page past
//! `totalPages` is asked for).

use std::time::Duration;

use fbc_core::{
    AssetKey, AssetSym, DecodeError, Effect, EncodeCtx, FundingSpec, Header, HttpFailure,
    HttpMethod, HttpPlan, HttpRequest, HttpResponse, InstrumentKind, InstrumentSpecDraft, Lots,
    MonoNs, NonceBlock, OpKind, PlanError, PlanStep, PriceGrid, RateCharge, SizeStep,
    TradingStatus, TrafficClass, VenueConfig, VenueFactory, VenueNativeId, WallNs, WireSlice,
    WireUrl, dispatch_market_data,
};
use fbc_venue_monaco::discover::{
    MAX_PAGES, PAGE_SIZE, PAIRS_PATH, PAIRS_TAG, USER_AGENT, decode_pairs_page,
};
use fbc_venue_monaco::{KEY_REST_TIMEOUT, KEY_REST_URL, KEY_RESUBSCRIBE_WAIT, KEY_WS_URL, Monaco};
use rust_decimal::Decimal;
use serde_json::{Map, Value, json};

const PAGE_1: &str = include_str!("../../../../fixtures/monaco/rest/pairs_page_1.json");
const PAGE_2: &str = include_str!("../../../../fixtures/monaco/rest/pairs_page_2.json");

const ORIGIN: &str = "https://staging.apimonaco.xyz";

fn cfg() -> VenueConfig {
    let mut cfg = VenueConfig::new();
    cfg.insert(KEY_REST_URL, ORIGIN);
    cfg.insert(KEY_REST_TIMEOUT, "5000ms");
    cfg.insert(KEY_WS_URL, "wss://ws-staging.apimonaco.xyz");
    cfg.insert(KEY_RESUBSCRIBE_WAIT, "2000ms");
    cfg
}

fn ctx() -> EncodeCtx {
    EncodeCtx {
        wall: WallNs(1_800_000_000_000_000_000),
        mono: MonoNs(1),
        nonces: NonceBlock::EMPTY,
    }
}

/// What a run of the plan asked for, and what it ended in.
struct Run {
    /// Each round's one request, in order.
    asked: Vec<Effect>,
    result: Result<Vec<InstrumentSpecDraft>, PlanError>,
}

/// The plan under `cfg` run against `answers`, one per round in order: each round asks for one
/// request, and a round that names the next is built from a context holding no nonce. Panics
/// when the plan asks for more rounds than there are answers.
fn run_with(cfg: &VenueConfig, answers: &[Result<HttpResponse<'_>, HttpFailure>]) -> Run {
    let caps = Monaco.caps(cfg).unwrap();
    let mut plan: HttpPlan<Vec<InstrumentSpecDraft>> = Monaco.discover(cfg).unwrap();
    let mut asked = Vec::new();
    for answer in answers {
        let [request] = plan.requests() else {
            panic!("each round asks for one page")
        };
        asked.push(request.clone());
        let step = dispatch_market_data(&caps, |scope| plan.parse(&[(PAIRS_TAG, *answer)], scope));
        match step {
            Err(err) => {
                return Run {
                    asked,
                    result: Err(err),
                };
            }
            Ok(PlanStep::Done(drafts)) => {
                return Run {
                    asked,
                    result: Ok(drafts),
                };
            }
            Ok(PlanStep::Next(next)) => {
                assert_eq!(next.nonces(), 0, "a page reserves no nonce");
                plan = next.build(&ctx()).unwrap();
            }
        }
    }
    panic!(
        "the plan asked for page {}, past the answers",
        asked.len() + 1
    )
}

fn ok(body: &[u8]) -> Result<HttpResponse<'_>, HttpFailure> {
    Ok(HttpResponse {
        status: 200,
        headers: &[],
        body,
    })
}

/// The plan run against these page bodies, in order.
fn run_pages(pages: &[Value]) -> Run {
    let bodies: Vec<String> = pages.iter().map(Value::to_string).collect();
    let answers: Vec<_> = bodies.iter().map(|b| ok(b.as_bytes())).collect();
    run_with(&cfg(), &answers)
}

fn decode(pages: &[Value]) -> Result<Vec<InstrumentSpecDraft>, PlanError> {
    run_pages(pages).result
}

fn page_1() -> Value {
    serde_json::from_str(PAGE_1).unwrap()
}

fn page_2() -> Value {
    serde_json::from_str(PAGE_2).unwrap()
}

fn fixture() -> Vec<InstrumentSpecDraft> {
    decode(&[page_1(), page_2()]).expect("the fixture's two pages decode")
}

fn rows(page: &mut Value) -> &mut Vec<Value> {
    page["tradingPairs"].as_array_mut().unwrap()
}

/// The pair of `page` with this symbol and market type.
fn pair<'a>(page: &'a mut Value, symbol: &str, market: &str) -> &'a mut Map<String, Value> {
    rows(page)
        .iter_mut()
        .find(|p| p["symbol"] == symbol && p["marketType"] == market)
        .unwrap_or_else(|| panic!("{symbol} {market} in the page"))
        .as_object_mut()
        .unwrap()
}

/// The two fixture pages with `edit` applied to one pair (by symbol and market type) on `page`.
fn with_pair(
    page: usize,
    symbol: &str,
    market: &str,
    edit: impl FnOnce(&mut Map<String, Value>),
) -> [Value; 2] {
    let mut pages = [page_1(), page_2()];
    edit(pair(&mut pages[page - 1], symbol, market));
    pages
}

fn find<'a>(drafts: &'a [InstrumentSpecDraft], symbol: &str) -> &'a InstrumentSpecDraft {
    drafts
        .iter()
        .find(|d| d.venue_symbol.as_wire() == symbol)
        .unwrap_or_else(|| panic!("{symbol} discovered"))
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

/// A page of `n` spot pairs whose ids start at `from`, stating `total_pages`.
fn spot_page(page: u64, from: u64, n: u64, total_pages: u64) -> Value {
    let template = pair(&mut page_1(), "T008/USDC", "SPOT").clone();
    let pairs: Vec<Value> = (from..from + n)
        .map(|i| {
            let mut p = template.clone();
            p.insert(
                "id".into(),
                json!(format!("0e0e0000-0000-4000-8000-{i:012}")),
            );
            p.insert("symbol".into(), json!(format!("S{i}/USDC")));
            Value::Object(p)
        })
        .collect();
    json!({ "tradingPairs": pairs, "page": page, "pageSize": 100, "totalPages": total_pages })
}

// ---------------------------------------------------------------------------------------------
// The done line.
// ---------------------------------------------------------------------------------------------

#[test]
fn two_pages_are_read_as_one_list() {
    let run = run_pages(&[page_1(), page_2()]);
    // The perpetuals of both pages, in the answer's order: page 1's, then page 2's.
    let drafts = run.result.unwrap();
    let symbols: Vec<_> = drafts.iter().map(|d| d.venue_symbol.as_wire()).collect();
    assert_eq!(
        symbols,
        [
            "BTC/USDC",
            "ETH/USDC",
            "AAPL/USDC",
            "XAU/USDC",
            "EUR/USDC",
            "DOGE/USDC",
            "SOL/USDC",
            "LINK/USDC"
        ]
    );
    // Two rounds: page 1, then page 2, each of pageSize 100, the second named by the first.
    let urls: Vec<_> = run
        .asked
        .iter()
        .map(|e| match e {
            Effect::Http { req, .. } => req.url.as_str().to_owned(),
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(
        urls,
        [
            format!("{ORIGIN}{PAIRS_PATH}?page=1&pageSize=100"),
            format!("{ORIGIN}{PAIRS_PATH}?page=2&pageSize=100"),
        ]
    );
    assert_eq!(PAGE_SIZE, 100);
    // Page 1 alone is not the answer: its round names page 2 rather than ending.
    let caps = Monaco.caps(&cfg()).unwrap();
    let plan = Monaco.discover(&cfg()).unwrap();
    let step = dispatch_market_data(&caps, |scope| {
        plan.parse(&[(PAIRS_TAG, ok(PAGE_1.as_bytes()))], scope)
    });
    assert!(matches!(step, Ok(PlanStep::Next(_))));
}

#[test]
fn a_spot_pair_sharing_a_perpetuals_symbol_is_left_out() {
    let drafts = fixture();
    // One draft per perpetual: BTC/USDC and SOL/USDC each once, from the MARGIN row (its id),
    // never the SPOT row that shares the symbol, on page 1 and on page 2.
    for (symbol, margin_id) in [
        ("BTC/USDC", "5f0e0000-0000-4000-8000-000000000001"),
        ("SOL/USDC", "5f0e0000-0000-4000-8000-000000000101"),
    ] {
        let found: Vec<_> = drafts
            .iter()
            .filter(|d| d.venue_symbol.as_wire() == symbol)
            .collect();
        assert_eq!(found.len(), 1, "{symbol}");
        assert_eq!(
            found[0].native_id,
            Some(VenueNativeId::Text(margin_id.into()))
        );
    }
    // No spot pair becomes a draft: the 93 spot-only pairs on page 1 are all left out.
    assert_eq!(drafts.len(), 8);
    assert!(
        drafts
            .iter()
            .all(|d| !d.venue_symbol.as_wire().starts_with('T'))
    );
    // The row's own type selects: with the perpetual's row made SPOT, BTC/USDC is gone, and
    // with the spot row first in the page it is still the perpetual that is read.
    let pages = with_pair(1, "BTC/USDC", "MARGIN", |p| {
        p.insert("marketType".into(), json!("SPOT"));
    });
    let drafts = decode(&pages).unwrap();
    assert!(
        drafts
            .iter()
            .all(|d| d.venue_symbol.as_wire() != "BTC/USDC")
    );
    let mut pages = [page_1(), page_2()];
    rows(&mut pages[0]).swap(0, 1);
    let btc = find(&decode(&pages).unwrap(), "BTC/USDC").clone();
    assert_eq!(
        btc.native_id,
        Some(VenueNativeId::Text(
            "5f0e0000-0000-4000-8000-000000000001".into()
        ))
    );
    // A spot pair is read no further than its id and type: its tick is never judged.
    let pages = with_pair(1, "BTC/USDC", "SPOT", |p| {
        p.insert("tickSize".into(), json!("0"));
        p.remove("quantityStepSize");
    });
    assert_eq!(decode(&pages).unwrap().len(), 8);
    // The request asks the server for no filter: the rows alone decide.
    let run = run_pages(&[page_1(), page_2()]);
    for effect in &run.asked {
        let Effect::Http { req, .. } = effect else {
            panic!()
        };
        assert!(!req.url.as_str().contains("marketType"));
        assert!(!req.url.as_str().contains("isActive"));
    }
}

#[test]
fn grids_and_sizes_are_exact() {
    let drafts = fixture();
    // (symbol, tick, step, smallest order in steps, largest order in steps)
    for (symbol, tick, step, min, max) in [
        // Monaco's testnet reference perpetual: 0.0001 / 0.00001 = 10, 150 / 0.00001.
        ("BTC/USDC", "0.01", "0.00001", 10, Some(15_000_000)),
        ("ETH/USDC", "0.05", "0.001", 2, Some(500_000)),
        ("AAPL/USDC", "0.01", "0.01", 10, Some(100_000)),
        ("XAU/USDC", "0.1", "0.001", 10, Some(50_000)),
        ("EUR/USDC", "0.00001", "1", 10, Some(1_000_000)),
        ("DOGE/USDC", "0.00001", "1", 100, None),
        ("SOL/USDC", "0.001", "0.01", 10, Some(1_000_000)),
        ("LINK/USDC", "0.001", "0.1", 10, None),
    ] {
        let d = find(&drafts, symbol);
        assert_eq!(
            d.price_grid,
            PriceGrid::fixed(dec(tick)).unwrap(),
            "{symbol}"
        );
        assert_eq!(d.size_step, SizeStep::new(dec(step)).unwrap(), "{symbol}");
        assert_eq!(d.size_step.get(), dec(step), "{symbol}");
        assert_eq!(d.min_size, lots(min), "{symbol}");
        assert_eq!(d.max_order_size, max.map(lots), "{symbol}");
    }
    // The tick is held exactly, as written.
    let btc = find(&drafts, "BTC/USDC");
    assert_eq!(btc.price_grid.finest(), dec("0.01"));
    // The rest of the draft: the pair's UUID as its native id, its symbol, the asset key the
    // symbol spells, and what no pair states left unset.
    let expected = InstrumentSpecDraft {
        asset: AssetKey {
            base: sym("BTC"),
            quote: sym("USDC"),
            kind: InstrumentKind::Perpetual,
        },
        venue_symbol: btc.venue_symbol.clone(),
        native_id: Some(VenueNativeId::Text(
            "5f0e0000-0000-4000-8000-000000000001".into(),
        )),
        price_grid: PriceGrid::fixed(dec("0.01")).unwrap(),
        quote_grid: None,
        size_step: SizeStep::new(dec("0.00001")).unwrap(),
        min_size: lots(10),
        min_notional: None,
        max_order_size: Some(lots(15_000_000)),
        position_limit: None,
        price_band: None,
        max_open_orders: Some(500),
        multiplier: Decimal::ONE,
        settle_ccy: sym("USDC"),
        funding: FundingSpec::Unknown,
        public_fees: None,
        status: TradingStatus::Trading,
        sessions: None,
        signing: None,
        order_shapes: None,
    };
    assert_eq!(btc, &expected);
    assert_eq!(btc.venue_symbol.as_wire(), "BTC/USDC");
    let aapl = find(&drafts, "AAPL/USDC");
    assert_eq!(aapl.asset.base, sym("AAPL"));
    // No pair states a minimum notional, trading hours or funding: none is guessed, whatever
    // its category (equities, commodities, fx).
    for d in &drafts {
        assert_eq!(d.min_notional, None);
        assert_eq!(d.sessions, None);
        assert_eq!(d.funding, FundingSpec::Unknown);
        assert_eq!(d.asset.kind, InstrumentKind::Perpetual);
    }
    // Nineteen significant digits and more are held exactly, as no floating-point reading would.
    let long = "0.1234567890123456789";
    let pages = with_pair(1, "ETH/USDC", "MARGIN", |p| {
        p.insert("tickSize".into(), json!(long));
        p.insert("quantityStepSize".into(), json!(long));
        p.insert("minOrderSize".into(), json!(long));
        p.insert("maxOrderSize".into(), json!("1.2345678901234567890"));
    });
    let eth = find(&decode(&pages).unwrap(), "ETH/USDC").clone();
    assert_eq!(eth.price_grid.finest(), dec(long));
    assert_eq!(eth.price_grid, PriceGrid::fixed(dec(long)).unwrap());
    assert_eq!(eth.size_step.get(), dec(long));
    assert_eq!(
        (eth.min_size, eth.max_order_size),
        (lots(1), Some(lots(10)))
    );
    // A written trailing zero changes nothing: "150.0" is the same largest order.
    let pages = with_pair(1, "BTC/USDC", "MARGIN", |p| {
        p.insert("maxOrderSize".into(), json!("150.0"));
        p.insert("tickSize".into(), json!("0.010"));
    });
    let btc = find(&decode(&pages).unwrap(), "BTC/USDC").clone();
    assert_eq!(btc.max_order_size, Some(lots(15_000_000)));
    assert_eq!(btc.price_grid, PriceGrid::fixed(dec("0.01")).unwrap());
}

#[test]
fn an_inactive_pair_is_not_trading() {
    let drafts = fixture();
    assert_eq!(find(&drafts, "DOGE/USDC").status, TradingStatus::Halted);
    for d in drafts
        .iter()
        .filter(|d| d.venue_symbol.as_wire() != "DOGE/USDC")
    {
        assert_eq!(
            d.status,
            TradingStatus::Trading,
            "{}",
            d.venue_symbol.as_wire()
        );
    }
    // Only a pair stated live trades: `isActive` absent or null is not trading either.
    for edit in [None, Some(Value::Null)] {
        let pages = with_pair(2, "LINK/USDC", "MARGIN", |p| match &edit {
            None => {
                p.remove("isActive");
            }
            Some(v) => {
                p.insert("isActive".into(), v.clone());
            }
        });
        let drafts = decode(&pages).unwrap();
        assert_eq!(
            find(&drafts, "LINK/USDC").status,
            TradingStatus::Halted,
            "{edit:?}"
        );
    }
    // A value that is not a boolean refuses the answer.
    for value in [json!("true"), json!(1), json!("ACTIVE")] {
        let pages = with_pair(2, "LINK/USDC", "MARGIN", |p| {
            p.insert("isActive".into(), value.clone());
        });
        assert_eq!(decode(&pages), malformed("isActive"), "{value}");
    }
}

#[test]
fn a_missing_malformed_zero_or_negative_tick_or_step_refuses_the_answer_by_name() {
    for field in ["tickSize", "quantityStepSize"] {
        // On either page: the whole answer is refused, page 1's perpetuals included.
        for (page, symbol) in [(1, "BTC/USDC"), (2, "SOL/USDC")] {
            let absent = with_pair(page, symbol, "MARGIN", |p| {
                p.remove(field);
            });
            assert_eq!(
                decode(&absent),
                missing(field),
                "{field} absent on page {page}"
            );
            let null = with_pair(page, symbol, "MARGIN", |p| {
                p.insert(field.into(), Value::Null);
            });
            assert_eq!(decode(&null), missing(field), "{field} null on page {page}");
            for value in [
                json!("0"),
                json!("0.000"),
                json!("-0.01"),
                json!("-1"),
                json!("abc"),
                json!(""),
                json!("1e-2"),
                json!(" 0.01"),
                json!("0.01 "),
                json!(".01"),
                json!("1."),
                json!("+0.01"),
                json!("0,01"),
                json!(0.01),
                json!(1),
                json!(true),
            ] {
                let pages = with_pair(page, symbol, "MARGIN", |p| {
                    p.insert(field.into(), value.clone());
                });
                assert_eq!(
                    decode(&pages),
                    malformed(field),
                    "{field}={value} on page {page}"
                );
            }
        }
    }
}

// ---------------------------------------------------------------------------------------------
// The order sizes.
// ---------------------------------------------------------------------------------------------

#[test]
fn an_order_size_off_the_step_grid_zero_or_missing_refuses_the_answer() {
    let refused = |field: &'static str, value: Value| {
        let pages = with_pair(1, "BTC/USDC", "MARGIN", |p| {
            p.insert(field.into(), value.clone());
        });
        assert_eq!(decode(&pages), malformed(field), "{field}={value}");
    };
    for field in ["minOrderSize", "maxOrderSize"] {
        // Zero, off the step (0.00001), not a decimal string.
        for value in [
            json!("0"),
            json!("0.000015"),
            json!("-1"),
            json!(150),
            json!("1e2"),
        ] {
            refused(field, value);
        }
    }
    // A largest order below the smallest.
    refused("maxOrderSize", json!("0.00009"));
    // The smallest order is required; the largest may be absent or null.
    let pages = with_pair(1, "BTC/USDC", "MARGIN", |p| {
        p.remove("minOrderSize");
    });
    assert_eq!(decode(&pages), missing("minOrderSize"));
    let pages = with_pair(1, "BTC/USDC", "MARGIN", |p| {
        p.insert("minOrderSize".into(), Value::Null);
    });
    assert_eq!(decode(&pages), missing("minOrderSize"));
    let pages = with_pair(1, "BTC/USDC", "MARGIN", |p| {
        p.remove("maxOrderSize");
    });
    assert_eq!(
        find(&decode(&pages).unwrap(), "BTC/USDC").max_order_size,
        None
    );
    // Equal smallest and largest is accepted.
    let pages = with_pair(1, "BTC/USDC", "MARGIN", |p| {
        p.insert("maxOrderSize".into(), json!("0.0001"));
    });
    assert_eq!(
        find(&decode(&pages).unwrap(), "BTC/USDC").max_order_size,
        Some(lots(10))
    );
    // A size whose quotient by the step rounds to a whole number is off the grid all the same:
    // the whole number of steps must make the size exactly.
    let pages = with_pair(1, "ETH/USDC", "MARGIN", |p| {
        p.insert("quantityStepSize".into(), json!("3"));
        p.insert(
            "minOrderSize".into(),
            json!("3.0000000000000000000000000001"),
        );
        p.remove("maxOrderSize");
    });
    assert_eq!(decode(&pages), malformed("minOrderSize"));
    // A count of steps no `Lots` holds: past `Decimal`'s range in the division, or past
    // `i64::MAX` (10^19 steps of 0.00001).
    for max in ["79228162514264337593543950335", "100000000000000"] {
        refused("maxOrderSize", json!(max));
    }
    // Off the grid by less than Decimal's precision is still off the grid.
    let pages = with_pair(1, "BTC/USDC", "MARGIN", |p| {
        p.insert(
            "minOrderSize".into(),
            json!("0.0001000000000000000000000001"),
        );
    });
    assert_eq!(decode(&pages), malformed("minOrderSize"));
}

// ---------------------------------------------------------------------------------------------
// A pair's id, type and symbol.
// ---------------------------------------------------------------------------------------------

#[test]
fn a_row_of_any_type_but_margin_is_left_out_unread() {
    // A spot row, or a row of a type Monaco adds later, in another case, or with none: left out
    // before anything else on it is read, so neither its id, its symbol nor its tick is judged.
    for market in [
        None,
        Some(Value::Null),
        Some(json!("SPOT")),
        Some(json!("PERP")),
        Some(json!("margin")),
        Some(json!(" MARGIN")),
        Some(json!(1)),
    ] {
        let pages = with_pair(1, "ETH/USDC", "MARGIN", |p| {
            match &market {
                None => p.remove("marketType"),
                Some(v) => p.insert("marketType".into(), v.clone()),
            };
            p.remove("id");
            p.insert("symbol".into(), json!("not a symbol"));
            p.insert("tickSize".into(), json!("0"));
        });
        let drafts = decode(&pages).unwrap();
        assert_eq!(drafts.len(), 7, "{market:?}");
        assert!(
            drafts
                .iter()
                .all(|d| d.venue_symbol.as_wire() != "ETH/USDC")
        );
    }
    // A spot row's id is not a perpetual's: two spot rows and a perpetual under one id refuse
    // nothing.
    let mut pages = [page_1(), page_2()];
    let btc_id = pair(&mut pages[0], "BTC/USDC", "MARGIN")["id"].clone();
    pair(&mut pages[0], "BTC/USDC", "SPOT").insert("id".into(), btc_id.clone());
    pair(&mut pages[1], "SOL/USDC", "SPOT").insert("id".into(), btc_id);
    assert_eq!(decode(&pages).unwrap().len(), 8);
}

#[test]
fn a_perpetual_states_a_uuid() {
    let absent = with_pair(1, "BTC/USDC", "MARGIN", |p| {
        p.remove("id");
    });
    assert_eq!(decode(&absent), missing("id"));
    let null = with_pair(1, "BTC/USDC", "MARGIN", |p| {
        p.insert("id".into(), Value::Null);
    });
    assert_eq!(decode(&null), missing("id"));
    for id in [
        json!("BTC-PERP"),
        json!(""),
        json!(7),
        json!("5f0e0000-0000-4000-8000-00000000001"),
        json!("5f0e0000-0000-4000-8000-0000000000011"),
        json!("5f0e0000000040008000000000000001aaaa"),
        json!("5f0e0000-0000-4000-8000-00000000000g"),
        json!("{5f0e0000-0000-4000-8000-0000000001}"),
    ] {
        let pages = with_pair(1, "BTC/USDC", "MARGIN", |p| {
            p.insert("id".into(), id.clone());
        });
        assert_eq!(decode(&pages), malformed("id"), "{id}");
    }
    // An upper-case UUID is a UUID, kept as written.
    let pages = with_pair(1, "ETH/USDC", "MARGIN", |p| {
        p.insert("id".into(), json!("5F0E0000-0000-4000-8000-0000000000AB"));
    });
    let eth = find(&decode(&pages).unwrap(), "ETH/USDC").clone();
    assert_eq!(
        eth.native_id,
        Some(VenueNativeId::Text(
            "5F0E0000-0000-4000-8000-0000000000AB".into()
        ))
    );
}

#[test]
fn a_perpetuals_symbol_is_two_assets_around_one_slash() {
    for value in [
        json!("BTCUSDC"),
        json!("BTC/USDC/X"),
        json!("/USDC"),
        json!("BTC/"),
        json!("BTC/ABCDEFGHIJKLMNOPQ"),
        json!(5),
    ] {
        let pages = with_pair(1, "ETH/USDC", "MARGIN", |p| {
            p.insert("symbol".into(), value.clone());
        });
        assert_eq!(decode(&pages), malformed("symbol"), "{value}");
    }
    let pages = with_pair(1, "ETH/USDC", "MARGIN", |p| {
        p.remove("symbol");
    });
    assert_eq!(decode(&pages), missing("symbol"));
    // The longest asset an asset symbol holds, sixteen bytes, is read.
    let pages = with_pair(1, "ETH/USDC", "MARGIN", |p| {
        p.insert("symbol".into(), json!("ABCDEFGHIJKLMNOP/USDC"));
    });
    let drafts = decode(&pages).unwrap();
    assert_eq!(
        find(&drafts, "ABCDEFGHIJKLMNOP/USDC").asset.base,
        sym("ABCDEFGHIJKLMNOP")
    );
}

#[test]
fn a_perpetual_listed_twice_refuses_the_answer() {
    let twice = malformed("id: a perpetual is listed twice");
    // A perpetual shifted onto the next page while the list changed, read again there.
    let mut pages = [page_1(), page_2()];
    let shifted = pair(&mut pages[0], "ETH/USDC", "MARGIN").clone();
    rows(&mut pages[1])[2] = Value::Object(shifted);
    assert_eq!(decode(&pages), twice);
    // The same id in another case is the same perpetual.
    let mut pages = [page_1(), page_2()];
    let id = pair(&mut pages[0], "BTC/USDC", "MARGIN")["id"]
        .as_str()
        .unwrap()
        .to_ascii_uppercase();
    pair(&mut pages[1], "LINK/USDC", "MARGIN").insert("id".into(), json!(id));
    assert_eq!(decode(&pages), twice);
    // A spot row shifted and read again is not a perpetual, so it refuses nothing.
    let mut pages = [page_1(), page_2()];
    let spot = rows(&mut pages[0])[50].clone();
    rows(&mut pages[1])[1] = spot;
    assert_eq!(decode(&pages).unwrap().len(), 8);
}

#[test]
fn of_perpetuals_sharing_a_symbol_the_live_one_is_the_instrument() {
    const DOGE: &str = "5f0e0000-0000-4000-8000-000000000007";
    const LINK: &str = "5f0e0000-0000-4000-8000-000000000103";
    let id_of = |d: &InstrumentSpecDraft| match &d.native_id {
        Some(VenueNativeId::Text(id)) => id.to_string(),
        other => panic!("{other:?}"),
    };
    let symbols = |drafts: &[InstrumentSpecDraft]| -> Vec<String> {
        drafts
            .iter()
            .map(|d| d.venue_symbol.as_wire().to_owned())
            .collect()
    };
    // DOGE/USDC halted on page 1, and LINK's live row renamed DOGE/USDC on page 2: the live one
    // is DOGE/USDC, in the symbol's first place.
    let pages = with_pair(2, "LINK/USDC", "MARGIN", |p| {
        p.insert("symbol".into(), json!("DOGE/USDC"));
    });
    let drafts = decode(&pages).unwrap();
    assert_eq!(
        symbols(&drafts),
        [
            "BTC/USDC",
            "ETH/USDC",
            "AAPL/USDC",
            "XAU/USDC",
            "EUR/USDC",
            "DOGE/USDC",
            "SOL/USDC"
        ]
    );
    let doge = find(&drafts, "DOGE/USDC");
    assert_eq!(
        (id_of(doge).as_str(), doge.status),
        (LINK, TradingStatus::Trading)
    );
    // The live one first and the halted one after: the live one still.
    let mut pages = [page_1(), page_2()];
    pair(&mut pages[0], "DOGE/USDC", "MARGIN").insert("isActive".into(), json!(true));
    let link = pair(&mut pages[1], "LINK/USDC", "MARGIN");
    link.insert("symbol".into(), json!("DOGE/USDC"));
    link.insert("isActive".into(), json!(false));
    let drafts = decode(&pages).unwrap();
    assert_eq!(drafts.len(), 7);
    let doge = find(&drafts, "DOGE/USDC");
    assert_eq!(
        (id_of(doge).as_str(), doge.status),
        (DOGE, TradingStatus::Trading)
    );
    // Three under one symbol, one live: the live one.
    let mut pages = [page_1(), page_2()];
    let aapl = pair(&mut pages[0], "AAPL/USDC", "MARGIN");
    aapl.insert("symbol".into(), json!("DOGE/USDC"));
    aapl.insert("isActive".into(), json!(false));
    pair(&mut pages[1], "LINK/USDC", "MARGIN").insert("symbol".into(), json!("DOGE/USDC"));
    let drafts = decode(&pages).unwrap();
    assert_eq!(drafts.len(), 6);
    assert_eq!(id_of(find(&drafts, "DOGE/USDC")), LINK);
    // None live: every one of them left out.
    let pages = with_pair(2, "LINK/USDC", "MARGIN", |p| {
        p.insert("symbol".into(), json!("DOGE/USDC"));
        p.insert("isActive".into(), json!(false));
    });
    let drafts = decode(&pages).unwrap();
    assert_eq!(
        symbols(&drafts),
        [
            "BTC/USDC",
            "ETH/USDC",
            "AAPL/USDC",
            "XAU/USDC",
            "EUR/USDC",
            "SOL/USDC"
        ]
    );
    // Two live, on one page or across two: refused.
    let two_live = malformed("symbol: two live perpetuals share it");
    let pages = with_pair(1, "ETH/USDC", "MARGIN", |p| {
        p.insert("symbol".into(), json!("BTC/USDC"));
    });
    assert_eq!(decode(&pages), two_live);
    let pages = with_pair(2, "LINK/USDC", "MARGIN", |p| {
        p.insert("symbol".into(), json!("BTC/USDC"));
    });
    assert_eq!(decode(&pages), two_live);
    // Each is read whole: a halted one beside the live one, malformed, refuses the answer.
    let pages = with_pair(2, "LINK/USDC", "MARGIN", |p| {
        p.insert("symbol".into(), json!("BTC/USDC"));
        p.insert("isActive".into(), json!(false));
        p.insert("tickSize".into(), json!("0"));
    });
    assert_eq!(decode(&pages), malformed("tickSize"));
}

// ---------------------------------------------------------------------------------------------
// Paging.
// ---------------------------------------------------------------------------------------------

#[test]
fn every_request_carries_the_fixed_user_agent_and_nothing_else() {
    assert!(!USER_AGENT.is_empty());
    assert!(USER_AGENT.bytes().all(|b| b.is_ascii_graphic()));
    let run = run_pages(&[page_1(), page_2()]);
    assert_eq!(run.asked.len(), 2);
    for (n, effect) in run.asked.iter().enumerate() {
        let page = n + 1;
        assert_eq!(
            effect,
            &Effect::Http {
                tag: PAIRS_TAG,
                req: HttpRequest {
                    method: HttpMethod::Get,
                    url: WireUrl::plain(format!(
                        "{ORIGIN}/api/v1/market/pairs?page={page}&pageSize=100"
                    )),
                    headers: vec![Header {
                        name: "User-Agent",
                        value: USER_AGENT.to_owned(),
                        redact: false,
                    }],
                    body: WireSlice::plain(Vec::new()),
                },
                rpc: None,
                timeout: Duration::from_millis(5000),
                class: TrafficClass::Normal,
                charge: RateCharge::one(OpKind::Rest, None),
            }
        );
    }
    // The configuration names no agent: the same header under any origin and timeout, and the
    // configured timeout on every page.
    let mut cfg = cfg();
    cfg.insert(KEY_REST_URL, "http://127.0.0.1:3456/");
    cfg.insert(KEY_REST_TIMEOUT, "1500ms");
    let bodies = [PAGE_1, PAGE_2];
    let run = run_with(&cfg, &[ok(bodies[0].as_bytes()), ok(bodies[1].as_bytes())]);
    assert_eq!(run.result.unwrap().len(), 8);
    for (n, effect) in run.asked.iter().enumerate() {
        let Effect::Http { req, timeout, .. } = effect else {
            panic!()
        };
        assert_eq!(
            req.url.as_str(),
            format!(
                "http://127.0.0.1:3456/api/v1/market/pairs?page={}&pageSize=100",
                n + 1
            )
        );
        assert_eq!(*timeout, Duration::from_millis(1500));
        assert_eq!(req.headers.len(), 1);
        assert_eq!(
            (req.headers[0].name, req.headers[0].value.as_str()),
            ("User-Agent", USER_AGENT)
        );
    }
}

#[test]
fn the_plan_asks_for_exactly_total_pages_and_no_more() {
    // Three pages: the third ends the plan, so no fourth is asked for even with one at hand.
    let pages = [
        spot_page(1, 1, 100, 3),
        spot_page(2, 101, 100, 3),
        spot_page(3, 201, 7, 3),
        spot_page(4, 301, 7, 3),
    ];
    let bodies: Vec<String> = pages.iter().map(Value::to_string).collect();
    let answers: Vec<_> = bodies.iter().map(|b| ok(b.as_bytes())).collect();
    let caps = Monaco.caps(&cfg()).unwrap();
    let mut plan = Monaco.discover(&cfg()).unwrap();
    let mut rounds = 0;
    let drafts = loop {
        rounds += 1;
        let answer = answers[rounds - 1];
        match dispatch_market_data(&caps, |scope| plan.parse(&[(PAIRS_TAG, answer)], scope)) {
            Ok(PlanStep::Next(next)) => plan = next.build(&ctx()).unwrap(),
            Ok(PlanStep::Done(drafts)) => break drafts,
            Err(err) => panic!("{err}"),
        }
    };
    assert_eq!(rounds, 3);
    assert!(drafts.is_empty(), "spot pairs only");
    // One page: the plan ends after it.
    let mut one = page_2();
    one["totalPages"] = json!(1);
    one["page"] = json!(1);
    one["total"] = json!(3);
    let run = run_pages(&[one]);
    assert_eq!(run.asked.len(), 1);
    assert_eq!(run.result.unwrap().len(), 2);
}

#[test]
fn total_pages_is_required_bounded_and_the_same_on_every_page() {
    // Absent or null.
    let mut absent = page_1();
    absent.as_object_mut().unwrap().remove("totalPages");
    assert_eq!(decode(&[absent]), missing("totalPages"));
    let mut null = page_1();
    null["totalPages"] = Value::Null;
    assert_eq!(decode(&[null]), missing("totalPages"));
    // Not a whole number, or past the largest page Monaco takes.
    for value in [
        json!("2"),
        json!(-1),
        json!(2.5),
        json!(MAX_PAGES + 1),
        json!(u64::MAX),
    ] {
        let mut page = page_1();
        page["totalPages"] = value.clone();
        assert_eq!(decode(&[page]), malformed("totalPages"), "{value}");
    }
    assert_eq!(MAX_PAGES, 10_000);
    // The largest is read: after two pages, the second one short, the plan names a third.
    let pages = [
        spot_page(1, 1, 100, MAX_PAGES),
        spot_page(2, 101, 99, MAX_PAGES),
    ];
    let bodies: Vec<String> = pages.iter().map(Value::to_string).collect();
    let caps = Monaco.caps(&cfg()).unwrap();
    let mut plan = Monaco.discover(&cfg()).unwrap();
    for body in &bodies {
        let answer = ok(body.as_bytes());
        match dispatch_market_data(&caps, |scope| plan.parse(&[(PAIRS_TAG, answer)], scope)) {
            Ok(PlanStep::Next(next)) => plan = next.build(&ctx()).unwrap(),
            other => panic!("{:?}", other.map(|_| ())),
        }
    }
    let [Effect::Http { req, .. }] = plan.requests() else {
        panic!("one request")
    };
    assert!(req.url.as_str().ends_with("?page=3&pageSize=100"));
    // Changed on a later page, up or down: refused, nothing asked past it.
    for later in [1, 3, 10_000] {
        let mut second = page_2();
        second["totalPages"] = json!(later);
        let run = run_pages(&[page_1(), second]);
        assert_eq!(run.asked.len(), 2);
        assert_eq!(
            run.result,
            malformed("totalPages: changed between pages"),
            "{later}"
        );
    }
}

#[test]
fn a_page_holds_at_most_100_pairs_and_a_short_page_is_read() {
    let over = malformed("tradingPairs: more pairs than the page holds");
    // A short page 1 of 2 (a pair delisted while the list was read, 0183 item 4): its pairs and
    // page 2's are read, though fewer than the stated total.
    let mut first = page_1();
    rows(&mut first).retain(|p| p["marketType"] == "MARGIN");
    assert_eq!(rows(&mut first).len(), 6);
    let run = run_pages(&[first, page_2()]);
    assert_eq!(run.asked.len(), 2);
    assert_eq!(run.result.unwrap().len(), 8);
    // The last page empty, as a list, null or left out: the pairs before it read.
    for pairs in [Some(json!([])), Some(Value::Null), None] {
        let mut second = page_2();
        match pairs {
            Some(pairs) => second["tradingPairs"] = pairs,
            None => {
                second.as_object_mut().unwrap().remove("tradingPairs");
            }
        }
        assert_eq!(decode(&[page_1(), second]).unwrap().len(), 6);
    }
    // A page holding more than the 100 asked for: page 1 of 2, the last of 2, or a single page.
    let extra = |n: u64| {
        spot_page(1, 900, n, 2)["tradingPairs"]
            .as_array()
            .unwrap()
            .clone()
    };
    let mut first = page_1();
    rows(&mut first).extend(extra(1));
    assert_eq!(decode(&[first]), over);
    let mut second = page_2();
    rows(&mut second).extend(extra(98));
    assert_eq!(decode(&[page_1(), second]), over);
    assert_eq!(decode(&[spot_page(1, 1, 101, 1)]), over);
    // A full single page is read.
    assert_eq!(decode(&[spot_page(1, 1, 100, 1)]), Ok(Vec::new()));
    // An answer of no pairs: totalPages 0 and page 1 empty, the list empty, null or left out.
    for pairs in [Some(json!([])), Some(Value::Null), None] {
        let mut empty = json!({ "page": 1, "pageSize": 100, "total": 0, "totalPages": 0 });
        if let Some(pairs) = pairs {
            empty["tradingPairs"] = pairs;
        }
        assert_eq!(decode(&[empty]), Ok(Vec::new()));
    }
    // But pairs past totalPages 0 are refused.
    let mut lying = page_2();
    lying["totalPages"] = json!(0);
    lying["page"] = json!(1);
    assert_eq!(decode(&[lying]), over);
}

#[test]
fn a_page_size_other_than_100_or_a_capped_total_refuses_the_answer() {
    for (page, n) in [(page_1 as fn() -> Value, 1), (page_2, 2)] {
        for value in [json!(50), json!(101), json!(0), json!("100"), json!(-100)] {
            let mut pages = vec![page_1(), page_2()];
            pages[n - 1]["pageSize"] = value.clone();
            assert_eq!(decode(&pages), malformed("pageSize"), "page {n}: {value}");
        }
        for value in [json!(true), json!("true"), json!(1)] {
            let mut pages = vec![page_1(), page_2()];
            pages[n - 1]["totalCapped"] = value.clone();
            assert_eq!(
                decode(&pages),
                malformed("totalCapped"),
                "page {n}: {value}"
            );
        }
        // `pageSize` absent or null, and `totalCapped` false, absent or null, are read.
        for value in [None, Some(Value::Null)] {
            let mut stated = page();
            match &value {
                None => stated.as_object_mut().unwrap().remove("pageSize"),
                Some(v) => stated
                    .as_object_mut()
                    .unwrap()
                    .insert("pageSize".into(), v.clone()),
            };
            let mut pages = vec![page_1(), page_2()];
            pages[n - 1] = stated;
            assert_eq!(decode(&pages).unwrap().len(), 8, "page {n}: {value:?}");
        }
        for value in [json!(false), Value::Null] {
            let mut pages = vec![page_1(), page_2()];
            pages[n - 1]["totalCapped"] = value.clone();
            assert_eq!(decode(&pages).unwrap().len(), 8, "page {n}: {value}");
        }
    }
}

#[test]
fn a_stated_page_must_be_the_one_asked_for_and_a_stated_total_must_not_change() {
    // A server that answers page 1 again for page 2: its stated page is wrong.
    let mut again = page_1();
    again["page"] = json!(1);
    assert_eq!(decode(&[page_1(), again]), malformed("page"));
    for value in [json!("2"), json!(-2), json!(2.0)] {
        let mut second = page_2();
        second["page"] = value.clone();
        assert_eq!(decode(&[page_1(), second]), malformed("page"), "{value}");
    }
    // `page` and `total` absent or null are not checked.
    let mut first = page_1();
    let mut second = page_2();
    for page in [&mut first, &mut second] {
        let page = page.as_object_mut().unwrap();
        page.remove("page");
        page.insert("total".into(), Value::Null);
    }
    assert_eq!(decode(&[first, second]).unwrap().len(), 8);
    // A total above the pairs read is read (0183 item 4: a pair delisted while it was read).
    for total in [104, 200] {
        let mut first = page_1();
        let mut second = page_2();
        first["total"] = json!(total);
        second["total"] = json!(total);
        assert_eq!(decode(&[first, second]).unwrap().len(), 8, "{total}");
    }
    // A total that changes between pages: refused, whichever page first stated it.
    let mut second = page_2();
    second["total"] = json!(104);
    assert_eq!(
        decode(&[page_1(), second]),
        malformed("total: changed between pages")
    );
    let pages = spot_page(1, 1, 100, 3);
    let mut first = pages;
    first.as_object_mut().unwrap().remove("total");
    let mut second = spot_page(2, 101, 100, 3);
    second["total"] = json!(250);
    let mut third = spot_page(3, 201, 10, 3);
    third["total"] = json!(251);
    assert_eq!(
        decode(&[first, second, third]),
        malformed("total: changed between pages")
    );
    // A total stated on one page only is read.
    let mut second = page_2();
    second.as_object_mut().unwrap().remove("total");
    assert_eq!(decode(&[page_1(), second]).unwrap().len(), 8);
    let mut first = page_1();
    first.as_object_mut().unwrap().remove("total");
    assert_eq!(decode(&[first, page_2()]).unwrap().len(), 8);
    // A total that is not a whole number.
    let mut first = page_1();
    first["total"] = json!("103");
    assert_eq!(decode(&[first]), malformed("total"));
}

#[test]
fn an_answer_that_is_not_a_page_is_refused() {
    for (body, part) in [
        ("not json", "pairs answer is not JSON"),
        ("[]", "pairs answer is not an object"),
        ("null", "pairs answer is not an object"),
        (r#"{"totalPages":1,"tradingPairs":{}}"#, "tradingPairs"),
        (r#"{"totalPages":1,"tradingPairs":"x"}"#, "tradingPairs"),
        (
            r#"{"totalPages":1,"tradingPairs":[1]}"#,
            "tradingPairs: a pair is not an object",
        ),
        (
            r#"{"totalPages":1,"tradingPairs":[null]}"#,
            "tradingPairs: a pair is not an object",
        ),
    ] {
        let run = run_with(&cfg(), &[ok(body.as_bytes())]);
        assert_eq!(run.result, malformed(part), "{body}");
        assert!(decode_pairs_page(body.as_bytes()).is_err(), "{body}");
    }
    // The page reader on its own: the paging fields as stated.
    let page = decode_pairs_page(PAGE_2.as_bytes()).unwrap();
    assert_eq!(
        (page.total_pages, page.page, page.total, page.pairs.len()),
        (2, Some(2), Some(103), 3)
    );
    // A refused or failed page ends the plan before its parser runs, so no later page is
    // built: Monaco's 403 to a request without a User-Agent, or its 429.
    for status in [403, 429, 500] {
        let answer = Ok(HttpResponse {
            status,
            headers: &[],
            body: b"{}",
        });
        let run = run_with(&cfg(), &[ok(PAGE_1.as_bytes()), answer]);
        assert_eq!(run.asked.len(), 2);
        assert_eq!(
            run.result,
            Err(PlanError::Status {
                tag: PAIRS_TAG,
                status
            })
        );
    }
    let run = run_with(&cfg(), &[Err(HttpFailure::NotSent)]);
    assert_eq!(
        run.result,
        Err(PlanError::Http {
            tag: PAIRS_TAG,
            failure: HttpFailure::NotSent
        })
    );
}
