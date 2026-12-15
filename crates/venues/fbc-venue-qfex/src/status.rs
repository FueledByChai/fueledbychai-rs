//! The status poll (decision 0178): each subscribed market's trading status, read again after
//! discovery from `GET /refdata?ticker=<symbol>` and reported as [`MdEvent::Status`] each time it
//! changes (decision 0130). Off unless the consumer sets both [`KEY_STATUS_INTERVAL`] and
//! [`KEY_STATUS_MAX_AGE`].
//!
//! [`plan_md`](crate::Qfex) plans it as a poll endpoint (decision 0027) beside the MDS socket, with
//! the same subscriptions: every instrument one of them names is a market it reads. Each market
//! has its own number, the tag of its timer and of its read, and its own age. A number is never
//! used again, so a timer or an answer of a market removed since finds none and does nothing.
//!
//! The codec owns no clock: it uses only the instant each timer is fired at.

use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;

use fbc_core::{
    ConfigError, ConfigScope, DecodeError, DecodeScope, Effect, Effects, FieldSpec, FieldUnit,
    HttpFailure, HttpResponse, HttpTag, Inbound, InboundSpans, InstrumentId, Keepalive, MdCodec,
    MdEvent, MdSink, MonoNs, RawFrame, SpecTable, StreamId, Subscription, TimerTag, TradingStatus,
    VenueConfig, VenueError, VenueMeta, WallNs, WireUrl,
};
use serde_json::Value;

use crate::discover::{self, REFDATA_PATH};
use crate::{md, probe};

/// The status poll's endpoint; the MDS socket's is `StreamId(0)`.
pub const STATUS_STREAM: StreamId = StreamId(1);

/// The time between two reads of a market, longer than `qfex.rest_timeout`, e.g. `<n>s`.
pub const KEY_STATUS_INTERVAL: &str = "qfex.status_interval";
/// How long ago the last read that showed a market may have been sent before the market is
/// reported halted: at least three intervals.
pub const KEY_STATUS_MAX_AGE: &str = "qfex.status_max_age";

pub(crate) const STATUS_INTERVAL_FIELD: FieldSpec = FieldSpec {
    key: KEY_STATUS_INTERVAL,
    scope: ConfigScope::Process,
    unit: FieldUnit::Duration,
    doc: "optional, with qfex.status_max_age: time between reads of a market's trading status, \
          longer than qfex.rest_timeout, as <n>ms or <n>s",
};
pub(crate) const STATUS_MAX_AGE_FIELD: FieldSpec = FieldSpec {
    key: KEY_STATUS_MAX_AGE,
    scope: ConfigScope::Process,
    unit: FieldUnit::Duration,
    doc: "optional, with qfex.status_interval: a market no read has shown for longer is halted; \
          at least three intervals, as <n>ms or <n>s",
};

/// What the poll reads of a configuration that sets both keys.
pub(crate) struct Settings {
    /// The REST origin discovery reads, without a trailing `/`.
    pub(crate) origin: String,
    timeout: Duration,
    interval: Duration,
    max_age: Duration,
}

/// The poll's settings, `None` with neither key set, when nothing else is read. Refusals name the
/// key, never its value.
pub(crate) fn settings(cfg: &VenueConfig) -> Result<Option<Settings>, ConfigError> {
    if cfg.get(KEY_STATUS_INTERVAL).is_none() && cfg.get(KEY_STATUS_MAX_AGE).is_none() {
        return Ok(None);
    }
    let interval = probe::duration(cfg, KEY_STATUS_INTERVAL)?;
    let max_age = probe::duration(cfg, KEY_STATUS_MAX_AGE)?;
    let timeout = discover::rest_timeout(cfg)?;
    if interval <= timeout {
        return Err(ConfigError::Invalid {
            key: KEY_STATUS_INTERVAL,
            reason: "must be longer than qfex.rest_timeout",
        });
    }
    if max_age < interval.saturating_mul(3) {
        return Err(ConfigError::Invalid {
            key: KEY_STATUS_MAX_AGE,
            reason: "must be at least three times qfex.status_interval",
        });
    }
    Ok(Some(Settings {
        origin: discover::rest_origin(cfg)?.to_owned(),
        timeout,
        interval,
        max_age,
    }))
}

/// One subscribed market.
struct Market {
    /// The tag of its timer and of its read.
    number: u64,
    symbol: String,
    /// The status last reported for it.
    reported: Option<TradingStatus>,
    /// When the last read that showed it was sent; until one has, its first timer.
    shown: Option<MonoNs>,
    /// When its read in flight was sent.
    in_flight: Option<MonoNs>,
    /// Its timer fired with that read in flight, so its next read follows the answer.
    waiting: bool,
}

impl Market {
    /// Reports `status` when it differs from the one last reported.
    fn report(&mut self, inst: InstrumentId, status: TradingStatus, sink: &mut dyn MdSink) {
        if self.reported != Some(status) {
            self.reported = Some(status);
            sink.push(VenueMeta::NONE, MdEvent::Status { inst, status });
        }
    }
}

/// The status poll's codec.
pub(crate) struct QfexStatus {
    /// Its settings, or why every subscription is refused.
    settings: Result<Settings, ConfigError>,
    subs: BTreeSet<Subscription>,
    markets: BTreeMap<InstrumentId, Market>,
    /// The number last given to a market.
    last: u64,
}

impl QfexStatus {
    pub(crate) fn new(cfg: &VenueConfig) -> QfexStatus {
        QfexStatus {
            settings: settings(cfg)
                .and_then(|read| read.ok_or(ConfigError::Missing(KEY_STATUS_INTERVAL))),
            subs: BTreeSet::new(),
            markets: BTreeMap::new(),
            last: 0,
        }
    }
}

/// The market of `number`, unless it was removed.
fn numbered(
    markets: &mut BTreeMap<InstrumentId, Market>,
    number: u64,
) -> Option<(InstrumentId, &mut Market)> {
    let (inst, market) = markets.iter_mut().find(|(_, m)| m.number == number)?;
    Some((*inst, market))
}

/// `GET /refdata?ticker=<symbol>` on `origin`. The symbol is percent-encoded: QFEX lists none that
/// needs it, but discovery admits any printable ASCII asset.
fn read_url(origin: &str, symbol: &str) -> WireUrl {
    let mut url = format!("{origin}{REFDATA_PATH}?ticker=");
    for byte in symbol.bytes() {
        if byte.is_ascii_alphanumeric() || b"-._~".contains(&byte) {
            url.push(char::from(byte));
        } else {
            url.push_str(&format!("%{byte:02X}"));
        }
    }
    WireUrl::plain(url)
}

impl MdCodec for QfexStatus {
    fn on_open(&mut self, _fx: &mut Effects) {}

    /// Asks for each new market's first timer, at once.
    fn subscribe(
        &mut self,
        add: &[Subscription],
        remove: &[Subscription],
        specs: &SpecTable,
        fx: &mut Effects,
    ) -> Result<(), VenueError> {
        if let Err(err) = &self.settings {
            return Err(VenueError::Config(*err));
        }
        // All are checked before any is kept.
        let mut symbols = BTreeMap::new();
        for sub in add {
            symbols.insert(sub.inst, md::channel(specs, *sub)?.1);
        }
        self.subs.retain(|sub| !remove.contains(sub));
        self.subs.extend(add);
        let subs = &self.subs;
        self.markets
            .retain(|inst, _| subs.iter().any(|sub| sub.inst == *inst));
        for (inst, symbol) in symbols {
            if self.markets.contains_key(&inst) {
                continue;
            }
            self.last += 1;
            let market = Market {
                number: self.last,
                symbol,
                reported: None,
                shown: None,
                in_flight: None,
                waiting: false,
            };
            self.markets.insert(inst, market);
            fx.push(Effect::Timer {
                tag: TimerTag(self.last),
                after: Duration::ZERO,
            });
        }
        Ok(())
    }

    fn on_frame(
        &mut self,
        _f: RawFrame<'_>,
        _scope: &DecodeScope<'_>,
        _specs: &SpecTable,
        _sink: &mut dyn MdSink,
        _fx: &mut Effects,
    ) -> Result<(), DecodeError> {
        Err(DecodeError::Malformed("a frame on a poll endpoint"))
    }

    /// What a market's read showed of it (decision 0178 items 3 and 4): nothing without a 2xx
    /// answer, nor in a list that leaves it out. `Err` for an answer that is no refdata list.
    fn on_http(
        &mut self,
        tag: HttpTag,
        resp: Result<HttpResponse<'_>, HttpFailure>,
        _scope: &DecodeScope<'_>,
        _specs: &SpecTable,
        sink: &mut dyn MdSink,
        fx: &mut Effects,
    ) -> Result<(), DecodeError> {
        let Some((inst, market)) = numbered(&mut self.markets, tag.0) else {
            return Ok(());
        };
        let sent = market.in_flight.take();
        if std::mem::take(&mut market.waiting) {
            fx.push(Effect::Timer {
                tag: TimerTag(tag.0),
                after: Duration::ZERO,
            });
        }
        let Some(answer) = resp.ok().filter(|r| (200..300).contains(&r.status)) else {
            return Ok(());
        };
        let listed = discover::listed(answer.body)
            .map_err(|_| DecodeError::Malformed("not a refdata list"))?;
        let named = |entry: &&Value| entry["symbol"].as_str() == Some(&market.symbol);
        if let Some(entry) = listed.iter().find(named) {
            let status = entry["status"].as_str().and_then(discover::symbol_status);
            market.shown = sent;
            market.report(inst, status.unwrap_or(TradingStatus::Halted), sink);
        }
        Ok(())
    }

    /// A market's timer: halts it once its age is past the bound (decision 0178 item 5), then
    /// sends its read. With one still in flight it does both at that read's answer: the runtime may
    /// take this timer before a timeout that was due first.
    fn on_timer(
        &mut self,
        tag: TimerTag,
        now: MonoNs,
        _wall: WallNs,
        sink: &mut dyn MdSink,
        fx: &mut Effects,
    ) {
        let Ok(settings) = &self.settings else {
            return;
        };
        let Some((inst, market)) = numbered(&mut self.markets, tag.0) else {
            return;
        };
        if market.in_flight.is_some() {
            market.waiting = true;
            return;
        }
        fx.push(Effect::Timer {
            tag,
            after: settings.interval,
        });
        let shown = *market.shown.get_or_insert(now);
        let age = Duration::from_nanos(now.0.saturating_sub(shown.0));
        if age > settings.max_age && market.reported != Some(TradingStatus::Delisted) {
            market.report(inst, TradingStatus::Halted, sink);
        }
        market.in_flight = Some(now);
        let url = read_url(&settings.origin, &market.symbol);
        fx.push(discover::request(HttpTag(tag.0), url, settings.timeout));
    }

    fn keepalive(&self) -> Option<Keepalive> {
        None
    }

    fn redact_inbound(&self, _input: Inbound<'_>) -> InboundSpans {
        InboundSpans::NONE
    }
}
