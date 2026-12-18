//! Monaco's instrument discovery (decisions 0003, 0004, 0035, 0048 and 0183).
//!
//! Discovery (the factory's `discover`) reads `GET /api/v1/market/pairs` ([`PAIRS_PATH`]) on
//! the REST origin ([`KEY_REST_URL`](crate::KEY_REST_URL)) a page at a time, `pageSize`
//! [`PAGE_SIZE`] from page 1, each page a round of the plan that names the next (0048's rounds,
//! read as 0183 says), built only once the page before it was read. Monaco's market-data page
//! says to ask for the next page while it is below `totalPages`, and that this endpoint pages by
//! number, not by cursor ([MD], [REST] Conventions, Pagination). Every request is public,
//! carries no credential and no filter, and carries the one header Monaco requires of every
//! request, a non-empty `User-Agent` ([`USER_AGENT`], a fixed name of this crate; [REST] Required
//! headers: a request without one "is rejected with `403`"). No name is taken from the consumer
//! for it. Each is one request of the REST kind; Monaco lists no budget for public market data
//! ([RATE]).
//!
//! Each round's parser reads its page's paging fields and pairs with [`decode_pairs_page`], then
//! its perpetuals inside the [`DecodeScope`] the plan's runner lends. The answer's shape is the
//! OpenAPI document's `ListTradingPairsResponse` and `TradingPairData` ([SPEC]
//! `list_trading_pairs`), whose names the TypeScript SDK's `TradingPair` table repeats ([SDK]).
//! [SPEC] makes every property nullable and lists none as required.
//!
//! # Paging (0183)
//!
//! Page 1 fixes how many pages are read: its `totalPages` is required (absent or `null` refuses
//! the answer as missing), a whole number no larger than 10000, the largest `page` Monaco takes
//! ([SPEC]), and the plan asks for that many pages and no more. Its `total`, when stated, is fixed
//! too. The answer is refused, and nothing of it kept, when a later page states another
//! `totalPages` or another `total`, a page states a `page` other than the one asked for or a
//! `pageSize` other than [`PAGE_SIZE`], a page holds more than [`PAGE_SIZE`] pairs (the last
//! included), a page past `totalPages` (page 1 of an answer stating 0) holds any, or a perpetual's
//! `id` is one an earlier perpetual of the answer stated, in any case (0183 item 3). A page
//! stating `totalCapped` `true` is refused too: [REST] Conventions, Pagination, says some
//! listings' counts are capped and marked so by `totalCapped`, a property the pairs answer does
//! not document ([SPEC]), and a capped count fixes no number of pages; `false`, absent or `null`
//! is read. `tradingPairs` absent or `null` is a page of no pairs (a JSON
//! encoding that leaves an empty list out).
//!
//! A short page, or fewer pairs than the stated `total`, is read (0183 item 4). A list that
//! changes between two pages ([MD]: "Pairs are listed, delisted and reconfigured while you run"),
//! or comes back in another order (no page states one), can move a pair onto a page already read,
//! which this discovery misses and a later one may find. A perpetual moved the other way is read
//! twice and refuses the answer, and the caller runs discovery again; a row of another type read
//! twice is never looked at. Each instrument comes from one row, and none is listed twice.
//!
//! # Pairs
//!
//! Only a row whose `marketType` is exactly `MARGIN` is read ([SPEC] and [SDK]: `MARGIN` is the
//! perpetual, `SPOT` the spot pair). Every other row (`SPOT`, a type Monaco adds later, one in
//! another case, or none) is left out before anything else on it is read, so a spot pair sharing a
//! perpetual's symbol ([MD]) is never read as it, and a row of a new type never refuses the list.
//! Of each perpetual:
//!
//! - `id` is required, a UUID ([SPEC] `format: uuid`) in its 8-4-4-4-12 form, kept as written as
//!   the native id ([`VenueNativeId::Text`]): the trading pair id Monaco's other calls and its
//!   WebSocket channels take ([SDK]; [WS]: "Parameters are trading pair IDs (UUIDs), never
//!   symbols"). Absent or `null` refuses the answer as missing; another shape, as malformed.
//! - `symbol`, `<base>/<quote>` (`BTC/USDC`, [SPEC] and [SDK]), is the venue symbol, and the
//!   asset key is (`<base>`, `<quote>`, perpetual) as the symbol spells them, as Hibachi's key is
//!   its contract's spelling (0035). A symbol that is not two assets around one `/` refuses the
//!   answer as malformed. The settlement currency is the quote: a linear perpetual's margin, which
//!   no field states apart. Where perpetuals share a symbol, the one whose `isActive` is `true` is
//!   the instrument; two or more so refuse the answer, and with none so all of them are left out.
//! - `tickSize` is the fixed price grid and `quantityStepSize` the size step, each exactly as
//!   written; `minOrderSize` the smallest order and `maxOrderSize` the largest, each a whole
//!   number of steps. All four are decimal strings ([REST] Numbers; [SPEC] examples `"0.01"`,
//!   `"0.00001"`, `"0.0001"`, `"100.0"`). A decimal string here is ASCII digits with at most one
//!   decimal point and a digit on each side of it, so a sign, an exponent or a space is
//!   malformed. A tick, step or smallest order that is absent or `null` refuses the answer as
//!   missing, naming the field; one that is not such a string, or is zero (no string is
//!   negative), as malformed, naming it; so does a size off the step grid, a count of steps past
//!   what a [`Lots`] holds, or a largest order below the smallest. `maxOrderSize` absent or
//!   `null` states no largest order.
//! - `isActive` ("Pair active", [SPEC]; "Whether the pair is active", [SDK]) `true` is
//!   [`TradingStatus::Trading`]; `false` is [`TradingStatus::Halted`], and so is absent or
//!   `null`, which no page defines: only a pair stated active is read as trading. A value that
//!   is not a boolean is malformed. An active pair may still be halted: the perpetual summary
//!   and the `market_stats` stream carry a `marketStatus` of their own that can be `HALTED`,
//!   which the market-data codec reads (FBC-e25h), not discovery.
//! - Not stated by a pair, so left unset: the smallest notional (Monaco states none; the
//!   consumer supplies it, FBC-0b29), the quote grid (the pair names no coarser book), the
//!   position limit (margin and leverage, per account), the price band, the fee schedule, the
//!   signing parameters (left unset until order entry decides whether its signer needs the
//!   pair's decimals, 0180 item 7) and the order shapes. The resting-order cap is [RATE]'s
//!   current default, 500 per market per account, which is set per deployment and which no
//!   endpoint reports. The multiplier is 1, a linear perpetual's.
//! - Funding is [`FundingSpec::Unknown`]: no field of the pair states it, and no record has yet
//!   read Monaco's funding pages into a schedule.
//! - No session calendar: Monaco lists crypto, equities, commodities and fx pairs (`category`),
//!   and a pair states no trading hours ([SPEC]); none is guessed from its category.
//! - `category`, `isolatedOnly`, the leverage bounds, the asset names, ids, decimals, contracts
//!   and icons are not read.
//!
//! The factory's `parse_fbc_common_symbol` has no rule
//! ([`SymbolError::NoRule`](fbc_core::SymbolError)): the Java library never traded Monaco.
//!
//! Sources, each read 2026-12-17:
//! [SPEC] <https://docs.0xmonaco.com/proto-openapi/api/openapi.yaml>, operation
//! `list_trading_pairs`;
//! [MD] <https://docs.0xmonaco.com/build/market-data.md>;
//! [REST] <https://docs.0xmonaco.com/api-reference.md>;
//! [SDK] <https://docs.0xmonaco.com/sdk/typescript/market.md>;
//! [WS] <https://docs.0xmonaco.com/reference/websockets.md>;
//! [RATE] <https://docs.0xmonaco.com/developers/rate-limits.md>.

use std::collections::{BTreeMap, BTreeSet};

use fbc_core::{
    AssetKey, AssetSym, DecodeError, DecodeScope, Effect, Effects, FundingSpec, Header, HttpMethod,
    HttpPlan, HttpRequest, HttpTag, InstrumentKind, InstrumentSpecDraft, Lots, NextRound, OpKind,
    PlanError, PlanStep, PriceGrid, RateCharge, SizeStep, TradingStatus, TrafficClass, VenueConfig,
    VenueError, VenueNativeId, WireSlice, WireUrl,
};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use serde_json::{Map, Value};

use crate::config::Settings;

/// The tag of each page's request.
pub const PAIRS_TAG: HttpTag = HttpTag(1);

/// The trading pairs' path on the REST origin [SPEC].
pub const PAIRS_PATH: &str = "/api/v1/market/pairs";

/// The pairs asked for per page: the most Monaco serves ([SPEC] `pageSize` 1 to 100; [REST]
/// Conventions, Pagination: for the pairs, "`pageSize` is at most 100").
pub const PAGE_SIZE: usize = 100;

/// The largest page Monaco takes ([SPEC] `page` 1 to 10000), so the most pages discovery reads.
pub const MAX_PAGES: u64 = 10_000;

/// The `User-Agent` every request carries: Monaco refuses a request without a non-empty one
/// ([REST] Required headers). A fixed name of this crate, never the consumer's.
pub const USER_AGENT: &str = "fbc-venue-monaco";

/// The most pairs Monaco caps a page at, as `u64`.
const PAGE_ROWS: u64 = PAGE_SIZE as u64;

/// The resting-order cap per market and account: [RATE]'s current default (Resting-order caps),
/// which is set per deployment and which no endpoint reports.
const MAX_RESTING_PER_MARKET: u32 = 500;

/// Discovery's plan under `cfg`: page 1 of [`PAIRS_PATH`], each later page a round of its own.
/// Only the REST origin and timeout are read.
pub(crate) fn plan(cfg: &VenueConfig) -> Result<HttpPlan<Vec<InstrumentSpecDraft>>, VenueError> {
    let settings = Settings::read(cfg)?;
    Ok(round(Paging::new(settings)))
}

/// What discovery has read so far, and the page it asks for next.
struct Paging {
    settings: Settings,
    /// The page this round asks for, from 1.
    page: u64,
    /// Page 1's `totalPages`, once read.
    total_pages: u64,
    /// The first `total` a page stated, if any has.
    total: Option<u64>,
    /// Every perpetual's id read so far, lowercased.
    ids: BTreeSet<String>,
    /// Each symbol's place in `perps`.
    symbols: BTreeMap<String, usize>,
    /// The perpetuals read so far, grouped by symbol in the order each symbol was first read.
    perps: Vec<Vec<InstrumentSpecDraft>>,
}

impl Paging {
    fn new(settings: Settings) -> Paging {
        Paging {
            settings,
            page: 1,
            total_pages: 0,
            total: None,
            ids: BTreeSet::new(),
            symbols: BTreeMap::new(),
            perps: Vec::new(),
        }
    }

    /// The round asking for `self.page`.
    fn request(&self) -> Effect {
        let url = format!(
            "{}{PAIRS_PATH}?page={}&pageSize={PAGE_SIZE}",
            self.settings.rest_origin, self.page
        );
        Effect::Http {
            tag: PAIRS_TAG,
            req: HttpRequest {
                method: HttpMethod::Get,
                url: WireUrl::plain(url),
                headers: vec![Header {
                    name: "User-Agent",
                    value: USER_AGENT.to_owned(),
                    redact: false,
                }],
                body: WireSlice::plain(Vec::new()),
            },
            rpc: None,
            timeout: self.settings.rest_timeout,
            class: TrafficClass::Normal,
            charge: RateCharge::one(OpKind::Rest, None),
        }
    }

    /// Reads one page (the module docs' Paging and Pairs).
    fn read(&mut self, body: &[u8], scope: &DecodeScope<'_>) -> Result<(), PlanError> {
        let page = decode_pairs_page(body)?;
        if self.page == 1 {
            self.total_pages = page.total_pages;
        } else if page.total_pages != self.total_pages {
            return Err(malformed("totalPages: changed between pages"));
        }
        match (self.total, page.total) {
            (Some(fixed), Some(stated)) if fixed != stated => {
                return Err(malformed("total: changed between pages"));
            }
            (None, stated) => self.total = stated,
            _ => {}
        }
        if page.page.is_some_and(|stated| stated != self.page) {
            return Err(malformed("page"));
        }
        // A short page is read (0183 item 4); one past the size asked for, or any pair on a page
        // past `totalPages`, is not.
        let count = page.pairs.len() as u64;
        let room = if self.page > self.total_pages {
            0
        } else {
            PAGE_ROWS
        };
        if count > room {
            return Err(malformed("tradingPairs: more pairs than the page holds"));
        }
        for pair in page.pairs {
            self.pair(&pair, scope)?;
        }
        Ok(())
    }

    /// One pair: a row of any type but `MARGIN` left out unread, and a perpetual read into a
    /// draft beside any other of its symbol.
    fn pair(&mut self, m: &Map<String, Value>, scope: &DecodeScope<'_>) -> Result<(), PlanError> {
        if optional(m, "marketType").and_then(Value::as_str) != Some("MARGIN") {
            return Ok(());
        }
        let id = uuid(m)?;
        if !self.ids.insert(id.to_ascii_lowercase()) {
            return Err(malformed("id: a perpetual is listed twice"));
        }
        let draft = perpetual(m, id, scope)?;
        let symbol = draft.venue_symbol.as_wire().to_owned();
        let next = self.perps.len();
        let place = *self.symbols.entry(symbol).or_insert(next);
        if place == next {
            self.perps.push(Vec::new());
        }
        let group = &mut self.perps[place];
        if live(&draft) && group.iter().any(live) {
            return Err(malformed("symbol: two live perpetuals share it"));
        }
        group.push(draft);
        Ok(())
    }

    /// The next round, or the drafts once the last page is read.
    fn next(mut self) -> Result<PlanStep<Vec<InstrumentSpecDraft>>, PlanError> {
        if self.page < self.total_pages {
            self.page += 1;
            return Ok(PlanStep::Next(NextRound::new(0, move |_ctx| {
                Ok(round(self))
            })));
        }
        // A symbol one perpetual states is that perpetual, live or not; one several state is
        // the live one among them, and none when none is live.
        let drafts = self
            .perps
            .into_iter()
            .filter_map(|mut group| match group.len() {
                1 => group.pop(),
                _ => group.into_iter().find(live),
            })
            .collect();
        Ok(PlanStep::Done(drafts))
    }
}

/// Whether a perpetual's draft is stated live (`isActive` `true`).
fn live(draft: &InstrumentSpecDraft) -> bool {
    draft.status == TradingStatus::Trading
}

/// The round asking for `paging.page`, whose parser reads that page and names the next.
fn round(paging: Paging) -> HttpPlan<Vec<InstrumentSpecDraft>> {
    let mut fx = Effects::new();
    fx.push(paging.request());
    let plan = HttpPlan::then(fx, move |responses, scope| {
        // The plan holds one request, so its parser is handed one response.
        let answer = responses.first().ok_or(PlanError::Answers)?;
        let mut paging = paging;
        paging.read(answer.body, scope)?;
        paging.next()
    });
    plan.expect("one HTTP request makes a valid plan")
}

/// One page of the pairs answer, its paging fields read and its pairs not yet.
pub struct PairsPage {
    /// `totalPages`: a whole number no larger than [`MAX_PAGES`].
    pub total_pages: u64,
    /// `page`, where stated.
    pub page: Option<u64>,
    /// `total`, where stated.
    pub total: Option<u64>,
    /// `tradingPairs`, each an object; none when absent or `null`.
    pub pairs: Vec<Map<String, Value>>,
}

/// A page of the pairs answer: refused when the body is not a JSON object, `totalPages` is
/// missing or not a whole number up to [`MAX_PAGES`], `page` or `total` is stated but not a whole
/// number, `pageSize` is stated but not [`PAGE_SIZE`], `totalCapped` is stated but not `false`,
/// or `tradingPairs` is stated but not a list of objects.
pub fn decode_pairs_page(body: &[u8]) -> Result<PairsPage, PlanError> {
    let doc: Value =
        serde_json::from_slice(body).map_err(|_| malformed("pairs answer is not JSON"))?;
    let Value::Object(mut doc) = doc else {
        return Err(malformed("pairs answer is not an object"));
    };
    let total_pages = required(&doc, "totalPages")?
        .as_u64()
        .filter(|n| *n <= MAX_PAGES)
        .ok_or(malformed("totalPages"))?;
    let page = optional_whole(&doc, "page")?;
    let total = optional_whole(&doc, "total")?;
    if optional_whole(&doc, "pageSize")?.is_some_and(|size| size != PAGE_ROWS) {
        return Err(malformed("pageSize"));
    }
    match optional(&doc, "totalCapped") {
        None | Some(Value::Bool(false)) => {}
        Some(_) => return Err(malformed("totalCapped")),
    }
    let pairs = match doc.remove("tradingPairs") {
        None | Some(Value::Null) => Vec::new(),
        Some(Value::Array(list)) => list
            .into_iter()
            .map(|pair| match pair {
                Value::Object(pair) => Ok(pair),
                _ => Err(malformed("tradingPairs: a pair is not an object")),
            })
            .collect::<Result<_, _>>()?,
        Some(_) => return Err(malformed("tradingPairs")),
    };
    Ok(PairsPage {
        total_pages,
        page,
        total,
        pairs,
    })
}

/// A perpetual pair as a draft (the module docs' Pairs); `id` is its checked `id`.
fn perpetual(
    m: &Map<String, Value>,
    id: &str,
    scope: &DecodeScope<'_>,
) -> Result<InstrumentSpecDraft, PlanError> {
    let symbol = text(m, "symbol")?;
    let (base, quote) = assets_of(symbol).ok_or(malformed("symbol"))?;
    let venue_symbol = scope.venue_symbol(symbol)?;

    let tick = positive(m, "tickSize")?;
    let price_grid = PriceGrid::fixed(tick).ok().ok_or(malformed("tickSize"))?;
    let step = positive(m, "quantityStepSize")?;
    let size_step = SizeStep::new(step).ok_or(malformed("quantityStepSize"))?;
    let min_size =
        whole_steps(positive(m, "minOrderSize")?, step).ok_or(malformed("minOrderSize"))?;
    let max_order_size = match optional(m, "maxOrderSize") {
        None => None,
        Some(_) => {
            let max = whole_steps(positive(m, "maxOrderSize")?, step);
            Some(
                max.filter(|max| *max >= min_size)
                    .ok_or(malformed("maxOrderSize"))?,
            )
        }
    };
    let status = match optional(m, "isActive") {
        None | Some(Value::Bool(false)) => TradingStatus::Halted,
        Some(Value::Bool(true)) => TradingStatus::Trading,
        Some(_) => return Err(malformed("isActive")),
    };

    Ok(InstrumentSpecDraft {
        asset: AssetKey {
            base,
            quote,
            kind: InstrumentKind::Perpetual,
        },
        venue_symbol,
        native_id: Some(VenueNativeId::Text(id.into())),
        price_grid,
        quote_grid: None,
        size_step,
        min_size,
        min_notional: None,
        max_order_size,
        position_limit: None,
        price_band: None,
        max_open_orders: Some(MAX_RESTING_PER_MARKET),
        multiplier: Decimal::ONE,
        settle_ccy: quote,
        funding: FundingSpec::Unknown,
        public_fees: None,
        status,
        sessions: None,
        signing: None,
        order_shapes: None,
    })
}

/// The base and quote of `symbol` when it is `<base>/<quote>`, each an asset an [`AssetSym`]
/// holds (non-empty, at most sixteen bytes of printable ASCII) with no further `/`.
fn assets_of(symbol: &str) -> Option<(AssetSym, AssetSym)> {
    let (base, quote) = symbol.split_once('/')?;
    if quote.contains('/') {
        return None;
    }
    Some((AssetSym::new(base)?, AssetSym::new(quote)?))
}

/// A pair's `id`, required: a UUID in its 8-4-4-4-12 hexadecimal form, as written.
fn uuid(m: &Map<String, Value>) -> Result<&str, PlanError> {
    let id = text(m, "id")?;
    let shaped = id.len() == 36
        && id.bytes().enumerate().all(|(i, b)| match i {
            8 | 13 | 18 | 23 => b == b'-',
            _ => b.is_ascii_hexdigit(),
        });
    if shaped { Ok(id) } else { Err(malformed("id")) }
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

/// A whole number that may be stated, or `None`.
fn optional_whole(m: &Map<String, Value>, key: &'static str) -> Result<Option<u64>, PlanError> {
    optional(m, key)
        .map(|v| v.as_u64().ok_or(malformed(key)))
        .transpose()
}

/// A required string field.
fn text<'a>(m: &'a Map<String, Value>, key: &'static str) -> Result<&'a str, PlanError> {
    required(m, key)?.as_str().ok_or(malformed(key))
}

/// A required decimal string greater than zero, exactly as written.
fn positive(m: &Map<String, Value>, key: &'static str) -> Result<Decimal, PlanError> {
    plain_decimal(text(m, key)?)
        .filter(|d| *d > Decimal::ZERO)
        .ok_or(malformed(key))
}

/// `s` read exactly when it is plain decimal digits with at most one decimal point and a digit on
/// each side of it; `None` for anything else, a sign, an exponent, a digit separator, a space or
/// a bare leading or trailing point included, though `Decimal`'s own parser reads some of them.
pub(crate) fn plain_decimal(s: &str) -> Option<Decimal> {
    let digits = |part: &str| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit());
    let plain = match s.split_once('.') {
        Some((whole, fraction)) => digits(whole) && digits(fraction),
        None => digits(s),
    };
    plain.then(|| Decimal::from_str_exact(s).ok()).flatten()
}

/// `qty` as a whole number of steps of `step`, or `None` when it is off the step grid. That many
/// steps must be `qty` exactly: a quotient past `Decimal`'s 28 digits rounds, so one off the grid
/// by less than that would otherwise read as whole.
pub(crate) fn whole_steps(qty: Decimal, step: Decimal) -> Option<Lots> {
    let count = qty.checked_div(step)?;
    let whole = count.fract().is_zero() && count.checked_mul(step) == Some(qty);
    whole.then(|| count.to_i64()).flatten().and_then(Lots::new)
}
