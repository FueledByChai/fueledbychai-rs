//! GRVT's instrument discovery and its Java-era ticker rule (decisions 0003, 0004, 0035, 0125
//! and 0194).
//!
//! Discovery (the factory's `discover`) is one public `POST /full/v1/all_instruments`
//! ([`INSTRUMENTS_PATH`]) on the market-data REST origin
//! ([`KEY_DATA_REST_URL`](crate::KEY_DATA_REST_URL)), with no credential: the full-name variant
//! ([API] Encoding), whose one answer lists every instrument, unpaged ([MD] Get All
//! Instruments). Its body, [`INSTRUMENTS_BODY`], asks for perpetuals and sends no `is_active`.
//! [MD] says of that filter only "Fetch only active instruments", with `false` its default, and
//! not which statuses count as active, so it could hide a market that still takes a reducing
//! order or a cancel. Each row is judged on what it states, its own `status` included.
//!
//! # Which rows are listed
//!
//! A row is an instrument here when its `kind` is `PERPETUAL`, its `venues` name `ORDERBOOK` and
//! its `status` is any but `DELISTED`. It is read in that order, and one left out is read no
//! further:
//!
//! - Any other `kind` is left out: futures, options, `STABLE_PERP`, and any GRVT adds later.
//! - A perpetual whose `venues` do not name `ORDERBOOK` is left out.
//! - A `DELISTED` one, "permanently removed" ([MD]), is left out.
//!
//! One that is not `ACTIVE` is listed, since whoever holds a position or an order on it needs its
//! spec to exit or to cancel, and a restart over a weekend must not lose the equities. The draft's
//! [`TradingStatus`] says what [MD] says it takes as discovery runs:
//!
//! | `status` | What [MD] says | Draft |
//! | --- | --- | --- |
//! | `ACTIVE` | "Instrument is fully tradable" | `Trading` |
//! | `REDUCE_ONLY` | "Only position-reducing orders are accepted" | `ReduceOnly` |
//! | `MAINTENANCE` | paused for scheduled maintenance, "cancel-only" | `CancelOnly` |
//! | `CLOSED` | "Outside trading window", "cancel-only" | `CancelOnly` |
//! | `HALTED` | "Underlying halted at its primary market" | `Halted` |
//! | `PENDING` | "created but not yet open for trading" | `Halted` |
//!
//! `HALTED` and `PENDING` as `Halted` is a cautious reading: [MD] says nothing of which orders
//! either takes.
//!
//! A row whose `status` is absent, `null` or a string [MD] does not list is listed as `Halted`
//! too, and one line at WARN says so for each answer that holds any (`unread.rs`). [MD] marks
//! `status` as not required, and refusing the answer over one new status would cost a consumer
//! the specs it needs to exit every other market. A `status` that is no string refuses the
//! answer as malformed, as a missing `kind` or `venues` refuses it as missing.
//!
//! A `DELISTED` row is left out on purpose: the market is gone for good, and its row could clash
//! with a later listing of the same name. Nothing here resolves such a market.
//!
//! The unfiltered public answer of 2026-12-26 held 194 perpetuals, 184 of them `ACTIVE` and 10
//! `DELISTED`, and every row listed from it states every field required below.
//!
//! # What a listed row must state
//!
//! Besides `status`, a field read that is absent or `null` refuses the whole answer as missing
//! ([`PlanError::Missing`]), and one not as documented as malformed, each by the field's name.
//! One answer is one result (0035), so a listed row is never dropped quietly. That holds for every
//! status, `PENDING` included: [MD] requires each of these fields of every row but
//! `max_position_size`, and says of no status that its rows lack one. A decimal is a
//! string of ASCII digits with at most one decimal point and a digit on each side of it, so a
//! JSON number, a sign, an exponent or a space is malformed.
//!
//! - `instrument` is the venue symbol, `<base>_<quote>_Perp` ([MD]: "Perpetual: ETH_USDT_Perp"),
//!   and otherwise malformed. `base` and `quote` make the asset key, a linear perpetual's, whose
//!   settlement currency is the quote. Two listed rows naming one instrument refuse the answer.
//! - `instrument_hash`, "The asset ID used for instrument signing", is the native id
//!   ([`VenueNativeId::Text`]), kept as written: `0x` and 1 to 64 hexadecimal digits, not all
//!   zero. Two listed rows with one hash refuse the answer, since an order signed for one would
//!   be signed for the other.
//! - `base_decimals` and `quote_decimals` are the signing parameters
//!   ([`SigningParams::AssetDecimals`]). GRVT's signature takes the first; the second is stated
//!   beside it, and the shape holds both. Each is a whole number from 0 to 255. Zero is a value
//!   ("0 represents 1"). [MD] also allows a negative one, which the shape cannot hold and which
//!   is refused as malformed.
//! - `tick_size` is the price grid, greater than zero.
//! - `min_size`, greater than zero, is both the smallest order and the size step, so the smallest
//!   order is one step. No field states a step: this is an assumption, and GRVT's order error
//!   2065, "Order size too granular" ([TRADE]), is what would show it wrong.
//! - `min_notional`, greater than zero and exact in nanos, is the smallest order value, in the
//!   quote currency. It can be worth more than the smallest size is.
//! - `max_position_size`, where stated, is the position limit, rounded down to whole steps, since the
//!   step is assumed. Zero is a value, a limit of no position; absent or `null` states no limit.
//!
//! # What is left unset
//!
//! - The resting-order cap is the lowest tier's, 20 ([RATE] Max Open Orders): a higher tier has
//!   more, and no field says which tier an account has. [RATE] says "Total orders are checked
//!   against account/instrument"; that it counts each instrument apart is a reading.
//! - Funding is [`FundingSpec::Unknown`]. A row states `funding_interval_hours` and a cap on the
//!   rate, but no page gives the cap's unit, and [`FundingSpec::Known`] with no cap would say
//!   GRVT sets none. The unit settled for the rate itself (`md/ticker.rs`) says nothing of the
//!   cap's.
//! - No session calendar: a row states no trading hours, and none is guessed from `asset_class`.
//! - No largest order, quote grid, price band, fee schedule or order shapes: no field states one.
//!
//! A member beside `result` is passed over and named once at WARN; one inside a row is passed
//! over unnamed (decision 0186).
//!
//! # Tickers
//!
//! `parse_fbc_common_symbol` is the Java library's rule for GRVT: `X/USDT`, trimmed and
//! uppercased, is `X_USDT_Perp` ([JAVA] `commonSymbolToExchangeSymbol`). [JAVA] writes any other
//! quote the same way, but each of the 184 active perpetuals in GRVT's public answer of
//! 2026-12-26 is quoted in USDT, and under the seeded aliases
//! `X/USDC` would resolve to `X_USDT_Perp`, so another quote is
//! [`SymbolError::Unmapped`]. [JAVA] also reads a bare `X` as `X/USDT`; that is not the common
//! form, and is refused as such.
//!
//! Sources, each read 2026-12-26:
//! [API] <https://api-docs.grvt.io/>;
//! [MD] <https://api-docs.grvt.io/market_data_api/>;
//! [TRADE] <https://api-docs.grvt.io/trading_api/>;
//! [RATE] <https://help.grvt.io/en/articles/9636566>;
//! [JAVA] <https://github.com/FueledByChai/FueledByChaiTrading/blob/79c2411fe2249307db7bf8bc4abdd8cc5c3e8a9e/commons/grvt-common-api/src/main/java/com/fueledbychai/grvt/common/GrvtTickerRegistry.java>.

use std::collections::BTreeSet;

use fbc_core::{
    AssetKey, AssetSym, DecodeError, DecodeScope, Effect, Effects, FundingSpec, Header, HttpMethod,
    HttpPlan, HttpRequest, HttpTag, InstrumentKind, InstrumentSpecDraft, Lots, Money, OpKind,
    PlanError, PriceGrid, RateCharge, SigningParams, SizeStep, SymbolError, TradingStatus,
    TrafficClass, VenueConfig, VenueError, VenueNativeId, WireSlice, WireUrl, common_symbol_parts,
};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use serde_json::{Map, Value};

use crate::config::Settings;
use crate::unread::{note_others, note_statuses};

/// The tag of discovery's one request.
pub const INSTRUMENTS_TAG: HttpTag = HttpTag(1);

/// The all-instruments path on the market-data REST origin [MD].
pub const INSTRUMENTS_PATH: &str = "/full/v1/all_instruments";

/// The request's body: perpetuals of every status [MD].
pub const INSTRUMENTS_BODY: &str = r#"{"kinds":["PERPETUAL"]}"#;

/// The resting orders an account may have at GRVT's lowest tier [RATE], read as counted for each
/// instrument apart (the module docs).
const MAX_OPEN_ORDERS_LOWEST_TIER: u32 = 20;

/// Nanos in one unit of an asset.
const NANOS: i64 = 1_000_000_000;

/// Discovery's plan under `cfg`: one request, its answer read by [`decode_instruments`].
pub(crate) fn plan(cfg: &VenueConfig) -> Result<HttpPlan<Vec<InstrumentSpecDraft>>, VenueError> {
    let settings = Settings::read(cfg)?;
    let mut fx = Effects::new();
    fx.push(Effect::Http {
        tag: INSTRUMENTS_TAG,
        req: HttpRequest {
            method: HttpMethod::Post,
            url: WireUrl::plain(format!("{}{INSTRUMENTS_PATH}", settings.data_rest_origin)),
            headers: vec![Header {
                name: "Content-Type",
                value: "application/json".to_owned(),
                redact: false,
            }],
            body: WireSlice::plain(INSTRUMENTS_BODY.as_bytes().to_vec()),
        },
        rpc: None,
        timeout: settings.rest_timeout,
        class: TrafficClass::Normal,
        charge: RateCharge::one(OpKind::Rest, None),
    });
    let plan = HttpPlan::new(fx, |responses, scope| {
        // The plan holds one request, so its parser is handed one response.
        let answer = responses.first().ok_or(PlanError::Answers)?;
        decode_instruments(answer.body, scope)
    });
    Ok(plan.expect("one HTTP request makes a valid plan"))
}

/// The all-instruments answer as one draft per listed row, in the answer's order (the module
/// docs).
pub fn decode_instruments(
    body: &[u8],
    scope: &DecodeScope<'_>,
) -> Result<Vec<InstrumentSpecDraft>, PlanError> {
    let doc: Value =
        serde_json::from_slice(body).map_err(|_| malformed("instruments answer is not JSON"))?;
    let doc = doc
        .as_object()
        .ok_or(malformed("instruments answer is not an object"))?;
    note_others("the instruments answer", doc, &["result"]);
    let rows = required(doc, "result")?
        .as_array()
        .ok_or(malformed("result"))?;

    let mut names = BTreeSet::new();
    let mut hashes = BTreeSet::new();
    let mut drafts = Vec::new();
    let mut not_known = Vec::new();
    for row in rows {
        let row = row
            .as_object()
            .ok_or(malformed("result: a row is not an object"))?;
        if !on_book(row)? {
            continue;
        }
        let status = match status(row)? {
            Status::Listed(status) => status,
            Status::Delisted => continue,
            Status::NotKnown(stated) => {
                not_known.push(stated);
                TradingStatus::Halted
            }
        };
        let hash = instrument_hash(row)?;
        let draft = perpetual(row, hash, status, scope)?;
        if !names.insert(draft.venue_symbol.as_wire().to_owned()) {
            return Err(malformed("instrument: listed twice"));
        }
        // The id is a number, so its leading zeros and its digits' case do not tell two apart.
        let id = hash[2..].trim_start_matches('0').to_ascii_lowercase();
        if !hashes.insert(id) {
            return Err(malformed("instrument_hash: two instruments share it"));
        }
        drafts.push(draft);
    }
    note_statuses(&not_known);
    Ok(drafts)
}

/// Whether a row is a perpetual on the order book (the module docs).
fn on_book(m: &Map<String, Value>) -> Result<bool, PlanError> {
    if text(m, "kind")? != "PERPETUAL" {
        return Ok(false);
    }
    let venues = required(m, "venues")?
        .as_array()
        .ok_or(malformed("venues"))?;
    let mut on_book = false;
    for venue in venues {
        on_book |= venue.as_str().ok_or(malformed("venues"))? == "ORDERBOOK";
    }
    Ok(on_book)
}

/// What a row's `status` says.
enum Status<'a> {
    /// A status [MD] lists, of a market that still exists.
    Listed(TradingStatus),
    /// Permanently removed.
    Delisted,
    /// None stated, or the string stated, which [MD] does not list.
    NotKnown(Option<&'a str>),
}

/// The `status` of a perpetual on the order book (the module docs' table).
fn status(m: &Map<String, Value>) -> Result<Status<'_>, PlanError> {
    if optional(m, "status").is_none() {
        return Ok(Status::NotKnown(None));
    }
    Ok(match text(m, "status")? {
        "DELISTED" => Status::Delisted,
        other => match trading_status(other) {
            Some(status) => Status::Listed(status),
            None => Status::NotKnown(Some(other)),
        },
    })
}

/// What an `InstrumentStatus` GRVT lists means for trading, a delisted market halted, or `None` for
/// one it does not list. The market-data ticker states the same values ([`crate::md`]).
pub(crate) fn trading_status(stated: &str) -> Option<TradingStatus> {
    Some(match stated {
        "ACTIVE" => TradingStatus::Trading,
        "REDUCE_ONLY" => TradingStatus::ReduceOnly,
        "MAINTENANCE" | "CLOSED" => TradingStatus::CancelOnly,
        "HALTED" | "PENDING" | "DELISTED" => TradingStatus::Halted,
        _ => return None,
    })
}

/// A listed row as a draft; `hash` is its checked `instrument_hash` and `status` what its own
/// is read as.
fn perpetual(
    m: &Map<String, Value>,
    hash: &str,
    status: TradingStatus,
    scope: &DecodeScope<'_>,
) -> Result<InstrumentSpecDraft, PlanError> {
    let base = asset(m, "base")?;
    let quote = asset(m, "quote")?;
    let name = text(m, "instrument")?;
    if name != format!("{}_{}_Perp", base.as_str(), quote.as_str()) {
        return Err(malformed("instrument"));
    }
    let venue_symbol = scope.venue_symbol(name)?;

    let price_grid = PriceGrid::fixed(positive(m, "tick_size")?)
        .ok()
        .ok_or(malformed("tick_size"))?;
    // The smallest order is taken as the step, so it is one step.
    let step = positive(m, "min_size")?;
    let size_step = SizeStep::new(step).ok_or(malformed("min_size"))?;
    let min_size = Lots::new(1).ok_or(malformed("min_size"))?;
    let min_notional =
        money(positive(m, "min_notional")?, quote).ok_or(malformed("min_notional"))?;
    let position_limit = match optional(m, "max_position_size") {
        None => None,
        Some(_) => Some(
            plain_decimal(text(m, "max_position_size")?)
                .and_then(|size| steps_within(size, step))
                .ok_or(malformed("max_position_size"))?,
        ),
    };
    let signing = SigningParams::AssetDecimals {
        underlying: decimals(m, "base_decimals")?,
        settlement: decimals(m, "quote_decimals")?,
    };

    Ok(InstrumentSpecDraft {
        asset: AssetKey {
            base,
            quote,
            kind: InstrumentKind::Perpetual,
        },
        venue_symbol,
        native_id: Some(VenueNativeId::Text(hash.into())),
        price_grid,
        quote_grid: None,
        size_step,
        min_size,
        min_notional: Some(min_notional),
        max_order_size: None,
        position_limit,
        price_band: None,
        max_open_orders: Some(MAX_OPEN_ORDERS_LOWEST_TIER),
        multiplier: Decimal::ONE,
        settle_ccy: quote,
        funding: FundingSpec::Unknown,
        public_fees: None,
        status,
        sessions: None,
        signing: Some(signing),
        order_shapes: None,
    })
}

/// The Java library's ticker rule (the module docs' Tickers).
pub(crate) fn parse_fbc_common_symbol(s: &str) -> Result<AssetKey, SymbolError> {
    let normalized = s.trim().to_ascii_uppercase();
    let (base, quote) = common_symbol_parts(&normalized)?;
    if quote.as_str() != "USDT" {
        return Err(SymbolError::Unmapped);
    }
    Ok(AssetKey {
        base,
        quote,
        kind: InstrumentKind::Perpetual,
    })
}

fn malformed(part: &'static str) -> PlanError {
    PlanError::Decode(DecodeError::Malformed(part))
}

/// A field that is stated: neither absent nor `null`.
fn optional<'a>(m: &'a Map<String, Value>, key: &str) -> Option<&'a Value> {
    m.get(key).filter(|v| !v.is_null())
}

/// A field that must be stated: absent or `null` refuses the answer, naming it.
fn required<'a>(m: &'a Map<String, Value>, key: &'static str) -> Result<&'a Value, PlanError> {
    optional(m, key).ok_or(PlanError::Missing(key))
}

/// A required string field.
fn text<'a>(m: &'a Map<String, Value>, key: &'static str) -> Result<&'a str, PlanError> {
    required(m, key)?.as_str().ok_or(malformed(key))
}

/// A required asset.
fn asset(m: &Map<String, Value>, key: &'static str) -> Result<AssetSym, PlanError> {
    AssetSym::new(text(m, key)?).ok_or(malformed(key))
}

/// A row's `instrument_hash`, as written: `0x` and 1 to 64 hexadecimal digits, not all zero.
fn instrument_hash(m: &Map<String, Value>) -> Result<&str, PlanError> {
    let hash = text(m, "instrument_hash")?;
    hash.strip_prefix("0x")
        .filter(|digits| (1..=64).contains(&digits.len()))
        .filter(|digits| digits.bytes().all(|b| b.is_ascii_hexdigit()))
        .filter(|digits| digits.bytes().any(|b| b != b'0'))
        .map(|_| hash)
        .ok_or(malformed("instrument_hash"))
}

/// A required count of decimal places, 0 to 255.
fn decimals(m: &Map<String, Value>, key: &'static str) -> Result<u8, PlanError> {
    required(m, key)?
        .as_u64()
        .and_then(|n| u8::try_from(n).ok())
        .ok_or(malformed(key))
}

/// A required decimal string greater than zero, exactly as written.
fn positive(m: &Map<String, Value>, key: &'static str) -> Result<Decimal, PlanError> {
    plain_decimal(text(m, key)?)
        .filter(|d| *d > Decimal::ZERO)
        .ok_or(malformed(key))
}

/// `s` read exactly when it is plain decimal digits with at most one decimal point and a digit on
/// each side of it; `None` for anything else, though `Decimal`'s own parser reads some of it.
pub(crate) fn plain_decimal(s: &str) -> Option<Decimal> {
    let digits = |part: &str| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit());
    let plain = match s.split_once('.') {
        Some((whole, fraction)) => digits(whole) && digits(fraction),
        None => digits(s),
    };
    plain.then(|| Decimal::from_str_exact(s).ok()).flatten()
}

/// The most whole steps of `step` within `qty`, or `None` past what a [`Lots`] holds.
pub(crate) fn steps_within(qty: Decimal, step: Decimal) -> Option<Lots> {
    let whole = qty.checked_sub(qty.checked_rem(step)?)?;
    whole.checked_div(step)?.to_i64().and_then(Lots::new)
}

/// `qty` as a whole number of steps of `step`, or `None` when it is off the step grid. That many
/// steps must be `qty` exactly: a quotient past `Decimal`'s 28 digits rounds, so one off the grid
/// by less than that would otherwise read as whole.
pub(crate) fn whole_steps(qty: Decimal, step: Decimal) -> Option<Lots> {
    let count = qty.checked_div(step)?;
    let whole = count.fract().is_zero() && count.checked_mul(step) == Some(qty);
    whole.then(|| count.to_i64()).flatten().and_then(Lots::new)
}

/// An amount of `asset`, exact in nanos.
pub(crate) fn money(amount: Decimal, asset: AssetSym) -> Option<Money> {
    let nanos = amount.checked_mul(Decimal::from(NANOS))?;
    let nanos = nanos.fract().is_zero().then(|| nanos.to_i128()).flatten()?;
    Some(Money::new(nanos, asset))
}
