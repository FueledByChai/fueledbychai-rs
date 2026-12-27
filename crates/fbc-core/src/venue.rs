//! A venue as a whole: its factory, its configuration schema, and the gateway traits
//! (decisions 0002, 0003 and 0014, design §4.7, §4.8).
//!
//! A [`VenueFactory`] is the one value a venue crate exports. From the consumer's
//! configuration it states the venue's capabilities, plans market-data connections, and builds
//! the codecs the runtime drives. It also discovers the venue's instruments, as an [`HttpPlan`]
//! (REST requests as effects, and a parser that reads their answers inside a
//! [`DecodeScope`]), and reads the Java-era tickers through its FBC common-symbol rule (design
//! §4.4; the resolution itself is [`resolve`](crate::resolve)). Nothing outside the venue crates
//! and the registry names a venue; everything else reads [`VenueCaps`].
//!
//! Credentials reach a venue only as [`Secrets`] (`src/auth`, 0009): an order-entry codec takes
//! them, and [`VenueFactory::test_connection`] proves them with an [`HttpPlan`] whose result is
//! an [`AccountSummary`] (decision 0043).
//!
//! What submits commands, the gateway traits, lives in `fbc-oms` (decision 0045): an
//! order-affecting command reaches a gateway only with an authorization `fbc-oms` issues, and
//! this crate cannot name that type. [`SubmitHandle`], what a submit gives back, stays here.

use core::fmt;
use std::collections::{BTreeMap, BTreeSet};

use crate::auth::{Handshake, Secrets};
use crate::caps::VenueCaps;
use crate::codec::{
    DecodeError, Effect, Effects, EncodeCtx, EncodeReceipt, ExecCodec, HttpFailure, HttpResponse,
    HttpTag, MdCodec, SignError, SpecTable, Subscription, WireUrl,
};
use crate::command::NotSentReason;
use crate::event::{RpcId, StreamId};
use crate::ids::{AccountKey, IdError, InstrumentId};
use crate::resolve::{AssetKey, InstrumentSpecDraft, SymbolError};
use crate::scope::DecodeScope;
use crate::units::Money;

/// Where a configuration key lives.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum ConfigScope {
    /// One market's settings.
    Market,
    /// Shared by every market on one account (transport knobs, account ids).
    Account,
    /// One process's settings.
    Process,
}

/// The unit of a configuration value. Mechanism parameters are in bps, sigma multiples or
/// dimensionless units, never raw ticks, so one value means the same on every grid.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum FieldUnit {
    Bps,
    SigmaMult,
    Dimensionless,
    PerTick,
    /// A count of ticks.
    InTicks,
    Count,
    Duration,
}

/// One key of a venue's configuration schema.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub struct FieldSpec {
    pub key: &'static str,
    pub scope: ConfigScope,
    pub unit: FieldUnit,
    /// What the key does.
    pub doc: &'static str,
}

/// A venue's configuration, as text values by key; the consumer supplies it. Account- and
/// process-scoped keys hold one value each ([`insert`](VenueConfig::insert)); market-scoped
/// keys ([`ConfigScope::Market`]) hold one value per instrument
/// ([`insert_market`](VenueConfig::insert_market)), so markets sharing a connection keep
/// their own settings.
///
/// Its `Debug` shows each key and its value's length only: a value can be a credential-bearing
/// URL or a private account id (0009).
#[derive(Clone, Eq, PartialEq, Hash, Default)]
pub struct VenueConfig {
    values: BTreeMap<String, String>,
    markets: BTreeMap<InstrumentId, BTreeMap<String, String>>,
}

/// Configuration values by key, each shown by its length only.
struct ShownValues<'a>(&'a BTreeMap<String, String>);

/// A value's length, standing in for the value.
struct Len(usize);

impl fmt::Debug for Len {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "<{} bytes>", self.0)
    }
}

impl fmt::Debug for ShownValues<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map()
            .entries(self.0.iter().map(|(key, value)| (key, Len(value.len()))))
            .finish()
    }
}

impl fmt::Debug for VenueConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let markets: BTreeMap<&InstrumentId, ShownValues<'_>> = self
            .markets
            .iter()
            .map(|(inst, values)| (inst, ShownValues(values)))
            .collect();
        f.debug_struct("VenueConfig")
            .field("values", &ShownValues(&self.values))
            .field("markets", &markets)
            .finish()
    }
}

impl VenueConfig {
    /// No values.
    pub fn new() -> VenueConfig {
        VenueConfig::default()
    }

    /// Sets `key` to `value`, returning the value it replaced.
    pub fn insert(&mut self, key: &str, value: &str) -> Option<String> {
        self.values.insert(key.to_owned(), value.to_owned())
    }

    /// The value of `key`.
    pub fn get(&self, key: &str) -> Option<&str> {
        self.values.get(key).map(String::as_str)
    }

    /// Sets market-scoped `key` to `value` for `inst` alone, returning the value it replaced.
    pub fn insert_market(&mut self, inst: InstrumentId, key: &str, value: &str) -> Option<String> {
        self.markets
            .entry(inst)
            .or_default()
            .insert(key.to_owned(), value.to_owned())
    }

    /// The value of market-scoped `key` for `inst`.
    pub fn get_market(&self, inst: InstrumentId, key: &str) -> Option<&str> {
        self.markets.get(&inst)?.get(key).map(String::as_str)
    }
}

/// Why a venue's configuration was refused.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum ConfigError {
    /// A required key is missing.
    Missing(&'static str),
    /// A key's value is invalid; says why.
    Invalid {
        key: &'static str,
        reason: &'static str,
    },
}

impl fmt::Display for ConfigError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ConfigError::Missing(key) => write!(f, "missing configuration key {key}"),
            ConfigError::Invalid { key, reason } => {
                write!(f, "invalid configuration key {key}: {reason}")
            }
        }
    }
}

impl std::error::Error for ConfigError {}

/// Why a venue could not plan connections, subscribe or build a codec.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum VenueError {
    /// The configuration was refused.
    Config(ConfigError),
    /// The instrument is missing from the spec table, so the venue cannot spell it.
    UnknownInstrument(InstrumentId),
    /// The venue does not offer this feed ([`MdCaps`](crate::MdCaps) says so): nothing is
    /// planned or sent for it.
    UnsupportedFeed(Subscription),
    /// The adapter discovers no instruments: the consumer states them.
    NoDiscovery,
}

impl fmt::Display for VenueError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            VenueError::Config(err) => write!(f, "venue configuration refused: {err}"),
            VenueError::UnknownInstrument(inst) => {
                write!(f, "instrument {} is not in the spec table", inst.get())
            }
            VenueError::UnsupportedFeed(sub) => write!(
                f,
                "instrument {} has no {:?} feed on this venue",
                sub.inst.get(),
                sub.feed
            ),
            VenueError::NoDiscovery => f.write_str("the venue adapter discovers no instruments"),
        }
    }
}

impl std::error::Error for VenueError {}

impl From<ConfigError> for VenueError {
    fn from(err: ConfigError) -> VenueError {
        VenueError::Config(err)
    }
}

/// One market-data endpoint: its stream, how its data arrives, and what it carries. The runtime
/// builds one [`MdCodec`] per endpoint (per connection epoch for a socket), calls its `on_open`
/// once the endpoint is ready, then `subscribe` with `subs`.
#[derive(Clone, Eq, PartialEq, Hash, Debug)]
pub struct EndpointPlan {
    /// Names the endpoint in effects, the journal and the codec's timers and requests.
    pub stream: StreamId,
    pub transport: MdTransport,
    pub subs: Vec<Subscription>,
}

/// How a market-data endpoint's data arrives.
#[derive(Clone, Eq, PartialEq, Hash, Debug)]
pub enum MdTransport {
    /// A streaming connection the runtime opens at `url`; `on_open` is called when it is open.
    Socket { url: WireUrl },
    /// No connection: a venue that publishes these feeds only over REST
    /// ([`FeedSource::Poll`](crate::FeedSource::Poll)). The runtime opens nothing and calls
    /// `on_open` as soon as the codec is built; the codec gets its data only through the
    /// [`Effect::Http`](crate::Effect::Http) requests it asks for under `base_url`, paced by its
    /// own [`Effect::Timer`](crate::Effect::Timer)s. Its `keepalive` is `None`, and an
    /// [`Effect::Send`](crate::Effect::Send) or [`Effect::Reconnect`](crate::Effect::Reconnect)
    /// naming its stream is a codec defect the runtime refuses.
    Poll { base_url: WireUrl },
}

/// One order-entry connection the runtime opens for an account session; when it is open the
/// runtime calls [`ExecCodec::on_open`] with its stream. An account session drives every one
/// [`VenueFactory::plan_exec`] plans, each on its own epochs (decision 0115).
#[derive(Clone, Eq, PartialEq, Hash, Debug)]
pub struct ExecEndpoint {
    pub stream: StreamId,
    pub url: WireUrl,
    /// The headers whose values are credentials, which the runtime adds to every opening
    /// handshake of this connection (decision 0116), and where their values come from: the
    /// consumer's credentials, or a login before each opening (decision 0195).
    /// [`Handshake::NONE`] for a connection that authenticates in its frames (Paradex), or takes
    /// none.
    pub handshake: Handshake,
}

/// What a venue says about the account a set of credentials reaches, for the consumer's Test
/// Connection. Both fields are private account data (0009): its `Debug` shows the account by
/// length and the equity only by whether the venue reported one, so a log of it shows that the
/// credentials work and nothing of whose they are or what the account holds.
#[derive(Clone, Eq, PartialEq, Hash)]
pub struct AccountSummary {
    /// The account as the venue names it (an address, an account id).
    pub account: String,
    /// The account's equity, where the venue reports one.
    pub equity: Option<Money>,
}

impl fmt::Debug for AccountSummary {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let equity = self.equity.as_ref().map(|_| format_args!("<redacted>"));
        f.debug_struct("AccountSummary")
            .field("account", &Len(self.account.len()))
            .field("equity", &equity)
            .finish()
    }
}

/// Why an [`HttpPlan`] was refused, or its answers could not be read.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub enum PlanError {
    /// A plan's effect is not an HTTP request: a plan asks for requests and nothing else.
    NotHttp,
    /// Two of a plan's requests carry this tag, so their answers could not be told apart.
    DuplicateTag(HttpTag),
    /// The answers are not one per request, in the plan's order, under the requests' tags.
    Answers,
    /// The request tagged `tag` got no response.
    Http { tag: HttpTag, failure: HttpFailure },
    /// The request tagged `tag` was answered with a status other than 2xx.
    Status { tag: HttpTag, status: u16 },
    /// An answer is not what the venue documents; names the part.
    Decode(DecodeError),
    /// An answer leaves out a field the result requires, named here: the whole answer is
    /// refused, and nothing is guessed in its place.
    Missing(&'static str),
    /// A later round's request could not be signed (decision 0048); it carries no key
    /// material, as no [`SignError`] does.
    Sign(SignError),
    /// The codec plans no login for the stream asked about (decision 0195).
    NoLogin,
}

impl fmt::Display for PlanError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PlanError::NotHttp => f.write_str("a plan's effect is not an HTTP request"),
            PlanError::DuplicateTag(tag) => write!(f, "two requests carry tag {}", tag.0),
            PlanError::Answers => f.write_str("the answers do not match the plan's requests"),
            PlanError::Http { tag, failure } => {
                write!(f, "request {} got no response: {failure:?}", tag.0)
            }
            PlanError::Status { tag, status } => {
                write!(f, "request {} was answered with status {status}", tag.0)
            }
            PlanError::Decode(err) => write!(f, "answer refused: {err}"),
            PlanError::Missing(field) => {
                write!(f, "answer refused: required field {field} is missing")
            }
            PlanError::Sign(err) => write!(f, "a request could not be signed: {err}"),
            PlanError::NoLogin => f.write_str("the codec plans no login for this stream"),
        }
    }
}

impl std::error::Error for PlanError {}

impl From<DecodeError> for PlanError {
    fn from(err: DecodeError) -> PlanError {
        PlanError::Decode(err)
    }
}

impl From<SignError> for PlanError {
    fn from(err: SignError) -> PlanError {
        PlanError::Sign(err)
    }
}

impl From<IdError> for PlanError {
    fn from(err: IdError) -> PlanError {
        PlanError::Decode(err.into())
    }
}

/// The answer the runtime got for one request of an [`HttpPlan`]: the response, or why none
/// came.
pub type HttpAnswer<'a> = (HttpTag, Result<HttpResponse<'a>, HttpFailure>);

/// Reads the 2xx responses to a plan's requests, in the plan's order, inside a decode scope,
/// into the plan's result or the round that follows.
type Parser<T> =
    Box<dyn FnOnce(&[HttpResponse<'_>], &DecodeScope<'_>) -> Result<PlanStep<T>, PlanError> + Send>;

/// Builds a round of a plan from the [`EncodeCtx`] the runtime fills when it is about to send
/// it.
type Build<T> = Box<dyn FnOnce(&EncodeCtx) -> Result<HttpPlan<T>, PlanError> + Send>;

/// A factory call that needs REST answers, as data (decision 0002): the requests, as
/// [`Effect::Http`]s the runtime makes through the consumer's proxy, and the parser that reads
/// their answers. The parser runs inside a [`DecodeScope`], the only builder of a
/// [`VenueSymbol`](crate::VenueSymbol), and does no IO and reads no clock.
///
/// A plan is a round of requests (decision 0035). Its parser ends it with the result, or with
/// a [`NextRound`] that builds the next round from an [`EncodeCtx`] (decision 0048): a request
/// that signs a timestamp, or one that carries what an earlier answer gave (a login's token),
/// is built only when the runtime is about to send it, from the time and nonces it reserves
/// then, never before the answer that decides whether it is sent.
pub struct HttpPlan<T> {
    requests: Vec<Effect>,
    parser: Parser<T>,
}

impl<T> fmt::Debug for HttpPlan<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpPlan")
            .field("requests", &self.requests)
            .finish_non_exhaustive()
    }
}

/// What a round of a plan ended in: the result, or the round that follows.
pub enum PlanStep<T> {
    /// The plan's result.
    Done(T),
    /// Another round, to build from an [`EncodeCtx`] and send.
    Next(NextRound<T>),
}

impl<T> PlanStep<T> {
    /// The result, or `None` when another round follows.
    pub fn done(self) -> Option<T> {
        match self {
            PlanStep::Done(result) => Some(result),
            PlanStep::Next(_) => None,
        }
    }

    /// The next round, or `None` when this is the result.
    pub fn next(self) -> Option<NextRound<T>> {
        match self {
            PlanStep::Done(_) => None,
            PlanStep::Next(next) => Some(next),
        }
    }
}

impl<T: fmt::Debug> fmt::Debug for PlanStep<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PlanStep::Done(result) => f.debug_tuple("Done").field(result).finish(),
            PlanStep::Next(next) => f.debug_tuple("Next").field(next).finish(),
        }
    }
}

/// A plan's next round, not yet built: it states how many nonces its requests sign with, and
/// the runtime reserves exactly that many into the [`EncodeCtx`] it builds the round from, when
/// it is about to send it (decision 0048). Its `Debug` shows that count only: what it was built
/// from (a token an earlier answer gave) stays inside.
pub struct NextRound<T> {
    nonces: u16,
    build: Build<T>,
}

impl<T> fmt::Debug for NextRound<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NextRound")
            .field("nonces", &self.nonces)
            .finish_non_exhaustive()
    }
}

impl<T> NextRound<T> {
    /// A round built by `build` from a context holding `nonces` nonces.
    pub fn new(
        nonces: u16,
        build: impl FnOnce(&EncodeCtx) -> Result<HttpPlan<T>, PlanError> + Send + 'static,
    ) -> NextRound<T> {
        NextRound {
            nonces,
            build: Box::new(build),
        }
    }

    /// How many nonces the context it is built from must hold.
    pub fn nonces(&self) -> u16 {
        self.nonces
    }

    /// The round, built from `ctx`: its wall time, and the nonces reserved for it.
    pub fn build(self, ctx: &EncodeCtx) -> Result<HttpPlan<T>, PlanError> {
        (self.build)(ctx)
    }
}

impl<T> HttpPlan<T> {
    /// A plan of one round, `requests` read by `parser` into the result. Refused when an
    /// effect is not an [`Effect::Http`] ([`PlanError::NotHttp`]) or two share a tag.
    pub fn new(
        requests: Effects,
        parser: impl FnOnce(&[HttpResponse<'_>], &DecodeScope<'_>) -> Result<T, PlanError>
        + Send
        + 'static,
    ) -> Result<HttpPlan<T>, PlanError> {
        HttpPlan::then(requests, move |responses, scope| {
            parser(responses, scope).map(PlanStep::Done)
        })
    }

    /// A round of `requests` whose `parser` ends the plan or names the next round
    /// ([`PlanStep`]). Refused as [`new`](HttpPlan::new) is.
    pub fn then(
        mut requests: Effects,
        parser: impl FnOnce(&[HttpResponse<'_>], &DecodeScope<'_>) -> Result<PlanStep<T>, PlanError>
        + Send
        + 'static,
    ) -> Result<HttpPlan<T>, PlanError> {
        let requests = requests.take();
        let mut tags = BTreeSet::new();
        for effect in &requests {
            let Effect::Http { tag, .. } = effect else {
                return Err(PlanError::NotHttp);
            };
            if !tags.insert(tag.0) {
                return Err(PlanError::DuplicateTag(*tag));
            }
        }
        Ok(HttpPlan {
            requests,
            parser: Box::new(parser),
        })
    }

    /// A plan whose first round needs an [`EncodeCtx`] (a signed timestamp): it asks for no
    /// request, and its [`parse`](HttpPlan::parse) of no answers gives that round as a
    /// [`NextRound`] of `nonces` nonces built by `build`.
    pub fn later(
        nonces: u16,
        build: impl FnOnce(&EncodeCtx) -> Result<HttpPlan<T>, PlanError> + Send + 'static,
    ) -> HttpPlan<T>
    where
        T: 'static,
    {
        let next = NextRound::new(nonces, build);
        HttpPlan {
            requests: Vec::new(),
            parser: Box::new(move |_, _| Ok(PlanStep::Next(next))),
        }
    }

    /// The requests to make, every one an [`Effect::Http`].
    pub fn requests(&self) -> &[Effect] {
        &self.requests
    }

    /// Reads `answers`, one per request in the plan's order, inside `scope`. Refused before the
    /// parser runs when the answers do not match the requests, a request got no response, or a
    /// response's status is not 2xx; otherwise the parser's result, or the next round.
    pub fn parse(
        self,
        answers: &[HttpAnswer<'_>],
        scope: &DecodeScope<'_>,
    ) -> Result<PlanStep<T>, PlanError> {
        let success = |status| (200..300).contains(&status);
        self.parse_where(success, answers, scope)
    }

    /// [`parse`](HttpPlan::parse), each response handed to the parser whatever its status: how a
    /// login's answers are read, so the codec classes a refusal (decision 0195 item 6).
    pub fn parse_any_status(
        self,
        answers: &[HttpAnswer<'_>],
        scope: &DecodeScope<'_>,
    ) -> Result<PlanStep<T>, PlanError> {
        self.parse_where(|_| true, answers, scope)
    }

    fn parse_where(
        self,
        taken: impl Fn(u16) -> bool,
        answers: &[HttpAnswer<'_>],
        scope: &DecodeScope<'_>,
    ) -> Result<PlanStep<T>, PlanError> {
        if answers.len() != self.requests.len() {
            return Err(PlanError::Answers);
        }
        let mut responses = Vec::with_capacity(answers.len());
        for (effect, (tag, answer)) in self.requests.iter().zip(answers) {
            if !matches!(effect, Effect::Http { tag: asked, .. } if asked == tag) {
                return Err(PlanError::Answers);
            }
            let resp = answer.map_err(|failure| PlanError::Http { tag: *tag, failure })?;
            if !taken(resp.status) {
                let status = resp.status;
                return Err(PlanError::Status { tag: *tag, status });
            }
            responses.push(resp);
        }
        (self.parser)(&responses, scope)
    }
}

/// The one value a venue crate exports.
pub trait VenueFactory: Sync + 'static {
    /// The venue's name as FBC spells it ("PARADEX").
    fn id(&self) -> &'static str;
    /// Every configuration key the venue reads, with its scope and unit.
    fn config_schema(&self) -> &'static [FieldSpec];
    /// What the venue can do under `cfg`.
    fn caps(&self, cfg: &VenueConfig) -> Result<VenueCaps, ConfigError>;
    /// The consumer's account key explicitly bound to this venue configuration, when the
    /// adapter requires one. `None` preserves existing venues' contract. A returned key is
    /// compared with the execution session's account before any endpoint is planned or opened;
    /// it is a caller-attested mapping, not proof of provider account ownership.
    fn exec_account_key(&self, _cfg: &VenueConfig) -> Result<Option<AccountKey>, ConfigError> {
        Ok(None)
    }
    /// The asset key of the instrument a Java-era ticker names on this venue, by FBC's rule for
    /// it (Paradex `X/USDT` is `X-USD-PERP`, Hibachi `X/USDT` is `X/USDT-P`, Binance `X/USDT` is
    /// `XUSDT`): the key the venue's discovery states for that instrument, which the consumer's
    /// legacy reader then resolves (design §4.4). [`SymbolError::NoRule`] for a venue the Java
    /// library never traded.
    fn parse_fbc_common_symbol(&self, s: &str) -> Result<AssetKey, SymbolError>;
    /// The venue's instruments: REST requests as effects, and a parser that reads their answers
    /// into one [`InstrumentSpecDraft`] per instrument inside a [`DecodeScope`], refusing an
    /// answer that leaves out a required field ([`PlanError::Missing`]). `Err` when the
    /// configuration is refused, or [`VenueError::NoDiscovery`] for an adapter that discovers
    /// nothing.
    fn discover(&self, cfg: &VenueConfig)
    -> Result<HttpPlan<Vec<InstrumentSpecDraft>>, VenueError>;
    /// How `subs` spread over endpoints: connections, and for feeds the venue offers only over
    /// REST, connectionless poll endpoints ([`MdTransport`]). Each instrument is spelled as
    /// `specs` says (a venue may put its symbols in the URL). `Err` names an instrument missing
    /// from `specs`, or the configuration refused.
    fn plan_md(
        &self,
        cfg: &VenueConfig,
        specs: &SpecTable,
        subs: &BTreeSet<Subscription>,
    ) -> Result<Vec<EndpointPlan>, VenueError>;
    /// A market-data codec for `ep`: for a socket, one connection epoch of it.
    fn md_codec(&self, cfg: &VenueConfig, ep: &EndpointPlan) -> Box<dyn MdCodec>;
    /// The order-entry connections to open under `cfg`; empty for a venue whose order entry is
    /// HTTP only, or that has none. The first carries the orders (commands, the
    /// cancel-on-disconnect arm or the dead-man refreshes, the resync); any others carry what the
    /// venue sends apart, such as an account stream, each on a stream of its own (decision 0115).
    fn plan_exec(&self, cfg: &VenueConfig) -> Result<Vec<ExecEndpoint>, VenueError>;
    /// An order-entry codec for the account `creds` reach, or `None` for a market-data-only
    /// venue, which drops them unread. It writes client ids in the format its capabilities
    /// declare ([`OrderCaps::client_id`](crate::OrderCaps)), the one source the runtime also
    /// decodes with. `Err` names a credential key missing from `creds`, or the configuration
    /// refused ([`ConfigError`]); it never carries a credential's value.
    fn exec_codec(
        &self,
        cfg: &VenueConfig,
        creds: Secrets,
    ) -> Option<Result<Box<dyn ExecCodec>, VenueError>>;
    /// A plan that proves `creds` against the venue and ends in an [`AccountSummary`], for the
    /// consumer's Test Connection: one round of requests, built here and carrying the
    /// credentials they need, and a parser that reads the account from their 2xx answers inside
    /// a [`DecodeScope`]. A refused request ends it with [`PlanError::Status`] before the parser
    /// runs. `None` for a venue that takes no credentials, which drops them unread. `Err` as
    /// for [`exec_codec`](VenueFactory::exec_codec).
    fn test_connection(
        &self,
        cfg: &VenueConfig,
        creds: Secrets,
    ) -> Option<Result<HttpPlan<AccountSummary>, VenueError>>;
}

/// What submitting a command gave: its request id, and the nonces it used or why it was not
/// sent.
#[derive(Clone, Eq, PartialEq, Hash, Debug)]
pub struct SubmitHandle {
    pub rpc: RpcId,
    pub receipt: Result<EncodeReceipt, NotSentReason>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_venue_config_holds_text_values_by_key() {
        let mut cfg = VenueConfig::new();
        assert_eq!(cfg.get("a"), None);
        assert_eq!(cfg.insert("a", "1"), None);
        assert_eq!(cfg.insert("a", "2"), Some("1".to_owned()));
        assert_eq!(cfg.get("a"), Some("2"));
    }

    #[test]
    fn market_scoped_values_are_kept_per_instrument() {
        let (btc, eth) = (InstrumentId::new(1), InstrumentId::new(2));
        let mut cfg = VenueConfig::new();
        assert_eq!(cfg.insert_market(btc, "book", "deltas"), None);
        assert_eq!(cfg.insert_market(eth, "book", "interactive_deltas"), None);
        // The second market's value does not overwrite the first's.
        assert_eq!(cfg.get_market(btc, "book"), Some("deltas"));
        assert_eq!(cfg.get_market(eth, "book"), Some("interactive_deltas"));
        assert_eq!(
            cfg.insert_market(btc, "book", "snapshots"),
            Some("deltas".to_owned())
        );
        assert_eq!(cfg.get_market(btc, "book"), Some("snapshots"));
        // A market value is not an account value, and a market without one has none.
        assert_eq!(cfg.get("book"), None);
        assert_eq!(cfg.get_market(InstrumentId::new(3), "book"), None);
        assert_eq!(cfg.get_market(btc, "other"), None);
    }

    #[test]
    fn config_and_venue_errors_name_the_key() {
        let missing = ConfigError::Missing("url");
        assert_eq!(missing.to_string(), "missing configuration key url");
        let invalid = ConfigError::Invalid {
            key: "ttl",
            reason: "not a duration",
        };
        assert_eq!(
            invalid.to_string(),
            "invalid configuration key ttl: not a duration"
        );
        let venue: VenueError = invalid.into();
        assert_eq!(
            venue.to_string(),
            "venue configuration refused: invalid configuration key ttl: not a duration"
        );
        assert_eq!(
            VenueError::UnknownInstrument(InstrumentId::new(9)).to_string(),
            "instrument 9 is not in the spec table"
        );
    }

    #[test]
    fn a_venue_config_debug_shows_keys_and_value_lengths_only() {
        // A consumer's configuration can hold a credential-bearing URL or an account address;
        // a diagnostic that formats it shows which keys are set, not what they hold.
        let secret = "SYNTHETIC-CONFIG-SECRET";
        let mut cfg = VenueConfig::new();
        cfg.insert("x.url", &format!("https://{secret}@venue.invalid"));
        cfg.insert_market(InstrumentId::new(7), "x.account", secret);
        let shown = format!("{cfg:?}");
        assert!(!shown.contains(secret), "{shown}");
        assert!(
            shown.contains("x.url") && shown.contains("x.account"),
            "{shown}"
        );
        assert!(
            shown.contains(&format!("<{} bytes>", secret.len())),
            "{shown}"
        );
    }

    #[test]
    fn endpoint_plans_never_show_a_credential_in_their_urls() {
        let secret = "SYNTHETIC-URL-TOKEN";
        let plain = WireUrl::plain(format!("https://u:{secret}@venue.invalid/x?key={secret}"));
        let start = u32::try_from("wss://venue.invalid/".len()).unwrap();
        let span = start..start + u32::try_from(secret.len()).unwrap();
        let text = format!("wss://venue.invalid/{secret}");
        let spanned = WireUrl::redacted(text, vec![span]).unwrap();
        let exec = ExecEndpoint {
            stream: StreamId(1),
            url: spanned.clone(),
            handshake: Handshake::NONE,
        };
        let md = EndpointPlan {
            stream: StreamId(0),
            transport: MdTransport::Socket { url: plain },
            subs: vec![],
        };
        let poll = MdTransport::Poll { base_url: spanned };
        for shown in [format!("{exec:?}"), format!("{md:?}"), format!("{poll:?}")] {
            assert!(!shown.contains(secret), "{shown}");
            assert!(shown.contains("venue.invalid"), "{shown}");
        }
    }

    #[test]
    fn an_unsupported_feed_names_the_instrument_and_the_feed() {
        let sub = Subscription {
            inst: InstrumentId::new(7),
            feed: crate::codec::Feed::Index,
        };
        let shown = VenueError::UnsupportedFeed(sub).to_string();
        assert_eq!(shown, "instrument 7 has no Index feed on this venue");
    }

    fn get(tag: u64) -> Effect {
        Effect::Http {
            tag: HttpTag(tag),
            req: crate::codec::HttpRequest {
                method: crate::codec::HttpMethod::Get,
                url: WireUrl::plain("https://venue.invalid/list?key=SYNTHETIC-PLAN-KEY"),
                headers: vec![],
                body: crate::codec::WireSlice::plain(vec![]),
            },
            rpc: None,
            timeout: core::time::Duration::from_secs(1),
            class: crate::codec::TrafficClass::Normal,
            charge: crate::caps::RateCharge::one(crate::caps::OpKind::Rest, None),
        }
    }

    /// A plan of `tags` whose parser gives the bodies it was handed, in order.
    fn plan(tags: &[u64]) -> Result<HttpPlan<Vec<Vec<u8>>>, PlanError> {
        let mut fx = Effects::new();
        tags.iter().for_each(|tag| fx.push(get(*tag)));
        HttpPlan::new(fx, |responses, _scope| {
            Ok(responses.iter().map(|r| r.body.to_vec()).collect())
        })
    }

    fn ok(body: &[u8]) -> Result<HttpResponse<'_>, HttpFailure> {
        Ok(HttpResponse {
            status: 200,
            headers: &[],
            body,
        })
    }

    fn parse(
        plan: HttpPlan<Vec<Vec<u8>>>,
        answers: &[HttpAnswer<'_>],
    ) -> Result<Vec<Vec<u8>>, PlanError> {
        crate::scope::dispatch_market_data(&crate::caps::testing::caps(), |scope| {
            plan.parse(answers, scope)
        })
        .map(|step| step.done().expect("a one-round plan ends in its result"))
    }

    #[test]
    fn a_plan_holds_only_http_requests_each_under_its_own_tag() {
        let timer = Effect::Timer {
            tag: crate::codec::TimerTag(1),
            after: core::time::Duration::from_secs(1),
        };
        let mut fx = Effects::new();
        fx.push(get(1));
        fx.push(timer);
        let refused = HttpPlan::<()>::new(fx, |_, _| Ok(()));
        assert_eq!(refused.err(), Some(PlanError::NotHttp));
        let duplicate = plan(&[1, 2, 1]).err();
        assert_eq!(duplicate, Some(PlanError::DuplicateTag(HttpTag(1))));
        assert_eq!(plan(&[]).unwrap().requests(), []);
        assert_eq!(plan(&[1, 2]).unwrap().requests(), [get(1), get(2)]);
    }

    #[test]
    fn a_plan_parses_only_one_2xx_answer_per_request_in_its_order() {
        let both = [(HttpTag(1), ok(b"a")), (HttpTag(2), ok(b"b"))];
        let parsed = parse(plan(&[1, 2]).unwrap(), &both);
        assert_eq!(parsed, Ok(vec![b"a".to_vec(), b"b".to_vec()]));
        let swapped = [both[1], both[0]];
        for answers in [&both[..1], &swapped[..], &[both[0], both[1], both[1]][..]] {
            let refused = parse(plan(&[1, 2]).unwrap(), answers);
            assert_eq!(refused, Err(PlanError::Answers));
        }
        let lost = [(HttpTag(1), ok(b"a")), (HttpTag(2), Err(HttpFailure::Lost))];
        let (tag, failure) = (HttpTag(2), HttpFailure::Lost);
        assert_eq!(
            parse(plan(&[1, 2]).unwrap(), &lost),
            Err(PlanError::Http { tag, failure })
        );
        for status in [199, 301, 404] {
            let resp = Ok(HttpResponse {
                status,
                headers: &[],
                body: b"",
            });
            let refused = parse(plan(&[1]).unwrap(), &[(HttpTag(1), resp)]);
            let tag = HttpTag(1);
            assert_eq!(refused, Err(PlanError::Status { tag, status }), "{status}");
        }
    }

    #[test]
    fn a_login_s_answer_reaches_its_parser_whatever_its_status_and_only_one_per_request() {
        // Decision 0195 item 6: the codec classes a refusal, so its parser sees one.
        let login = || {
            let mut fx = Effects::new();
            fx.push(get(1));
            HttpPlan::new(fx, |responses, _| Ok(responses[0].status)).unwrap()
        };
        let read = |answers: &[HttpAnswer<'_>]| {
            crate::scope::dispatch_market_data(&crate::caps::testing::caps(), |scope| {
                login().parse_any_status(answers, scope)
            })
            .map(|step| step.done().unwrap())
        };
        for status in [200, 302, 403, 451, 503] {
            let resp = Ok(HttpResponse {
                status,
                headers: &[],
                body: b"",
            });
            assert_eq!(read(&[(HttpTag(1), resp)]), Ok(status));
        }
        assert_eq!(read(&[]), Err(PlanError::Answers));
        let (tag, failure) = (HttpTag(1), HttpFailure::TimedOut);
        let refused = Err(PlanError::Http { tag, failure });
        assert_eq!(read(&[(tag, Err(failure))]), refused);
    }

    fn ctx(wall: i64, nonces: Vec<u64>) -> EncodeCtx {
        EncodeCtx {
            wall: crate::time::WallNs(wall),
            mono: crate::time::MonoNs(0),
            nonces: crate::codec::NonceBlock::new(nonces),
        }
    }

    /// Runs one round of `plan` with `answers`.
    fn step<T>(plan: HttpPlan<T>, answers: &[HttpAnswer<'_>]) -> Result<PlanStep<T>, PlanError> {
        crate::scope::dispatch_market_data(&crate::caps::testing::caps(), |scope| {
            plan.parse(answers, scope)
        })
    }

    /// A request tagged `tag` whose URL ends in `path`.
    fn get_at(tag: u64, path: &str) -> Effect {
        let mut effect = get(tag);
        if let Effect::Http { req, .. } = &mut effect {
            req.url = WireUrl::plain(format!("https://venue.invalid/{path}"));
        }
        effect
    }

    #[test]
    fn a_later_plan_builds_its_first_round_from_the_context_it_is_sent_under() {
        // Decision 0048: a round that signs a timestamp is built from the EncodeCtx the runtime
        // fills when it sends it. A later plan asks for nothing; its parse of no answers names
        // that round, which states its nonces and is built only from the context it is given.
        let plan = HttpPlan::later(2, |ctx: &EncodeCtx| {
            let mut fx = Effects::new();
            let path = format!("t={}&n={:?}", ctx.wall.0, ctx.nonces.as_slice());
            fx.push(get_at(1, &path));
            HttpPlan::new(fx, |responses, _| Ok(responses[0].body.to_vec()))
        });
        assert_eq!(plan.requests(), []);
        let next = step(plan, &[]).ok().and_then(PlanStep::next);
        let next = next.expect("a later plan's first step is its round");
        assert_eq!(next.nonces(), 2);
        assert_eq!(format!("{next:?}"), "NextRound { nonces: 2, .. }");
        let round = next.build(&ctx(7, vec![10, 11])).unwrap();
        assert_eq!(round.requests(), [get_at(1, "t=7&n=[10, 11]")]);
        let done = step(round, &[(HttpTag(1), ok(b"x"))]).unwrap();
        assert_eq!(format!("{done:?}"), "Done([120])");
        assert_eq!(done.done(), Some(b"x".to_vec()));
        // A later plan's step, like any, is refused when answers come for requests it never
        // asked for.
        let plan = HttpPlan::<()>::later(0, |_| unreachable!("never built"));
        assert_eq!(
            step(plan, &[(HttpTag(1), ok(b""))]).err(),
            Some(PlanError::Answers)
        );
    }

    #[test]
    fn a_round_names_the_next_only_after_its_answers_and_a_refusal_builds_nothing() {
        // Codex r4180237818 on FBC-b3b: nothing of a follow-up, nonces included, exists before
        // the answer that decides it. The follow-up is the parser's to name, so a refused or
        // missing answer ends the plan before any later round is built or reserved for.
        let first = || {
            let mut fx = Effects::new();
            fx.push(get(1));
            HttpPlan::then(fx, |responses, _| {
                let carried = responses[0].body.to_vec();
                Ok(PlanStep::Next(NextRound::new(1, move |ctx: &EncodeCtx| {
                    let mut fx = Effects::new();
                    let nonce = ctx.nonce(0).ok_or(PlanError::Missing("nonce"))?;
                    let path = format!("{}-{nonce}", String::from_utf8_lossy(&carried));
                    fx.push(get_at(2, &path));
                    HttpPlan::new(fx, |responses, _| Ok(responses[0].status))
                })))
            })
            .unwrap()
        };
        let named = || step(first(), &[(HttpTag(1), ok(b"tok"))]).unwrap();
        let next = named().next().expect("the first round names the second");
        assert_eq!(next.nonces(), 1);
        assert!(named().done().is_none());
        // Its Debug shows the count, not what the round carries from the answer.
        assert_eq!(
            format!("{:?}", named()),
            "Next(NextRound { nonces: 1, .. })"
        );
        let second = next.build(&ctx(0, vec![99])).unwrap();
        assert_eq!(second.requests(), [get_at(2, "tok-99")]);
        let done = step(second, &[(HttpTag(2), ok(b""))]).unwrap();
        assert_eq!(format!("{done:?}"), "Done(200)");
        assert!(done.next().is_none());
        // A round built from a context without the nonces it asked for is the builder's to
        // refuse.
        let next = named().next().expect("the first round names the second");
        assert_eq!(
            next.build(&ctx(0, vec![])).err(),
            Some(PlanError::Missing("nonce"))
        );
        // A refusal is decided before the parser runs, so no next round exists to build.
        let refused = Ok(HttpResponse {
            status: 401,
            headers: &[],
            body: b"",
        });
        let tag = HttpTag(1);
        let ended = step(first(), &[(tag, refused)]).err();
        assert_eq!(ended, Some(PlanError::Status { tag, status: 401 }));
        let failure = HttpFailure::Lost;
        let ended = step(first(), &[(tag, Err(failure))]).err();
        assert_eq!(ended, Some(PlanError::Http { tag, failure }));
        // `then` refuses what `new` refuses.
        let mut fx = Effects::new();
        fx.push(get(1));
        fx.push(get(1));
        let duplicate = HttpPlan::<()>::then(fx, |_, _| unreachable!()).err();
        assert_eq!(duplicate, Some(PlanError::DuplicateTag(HttpTag(1))));
    }

    #[test]
    fn plan_errors_say_what_was_refused_and_a_plan_shows_no_credential() {
        let id: PlanError = IdError::Empty.into();
        assert_eq!(
            id,
            PlanError::Decode(DecodeError::IdRefused(IdError::Empty))
        );
        let (tag, failure) = (HttpTag(4), HttpFailure::TimedOut);
        let cases = [
            (PlanError::NotHttp, "not an HTTP request"),
            (PlanError::DuplicateTag(tag), "two requests carry tag 4"),
            (PlanError::Answers, "do not match"),
            (
                PlanError::Http { tag, failure },
                "request 4 got no response: TimedOut",
            ),
            (PlanError::Status { tag, status: 503 }, "with status 503"),
            (id, "answer refused: venue id refused"),
            (PlanError::Missing("tick"), "required field tick is missing"),
            (
                SignError::Unsignable("timestamp").into(),
                "a request could not be signed: cannot sign: timestamp",
            ),
        ];
        for (err, text) in cases {
            assert!(err.to_string().contains(text), "{err}");
        }
        assert_eq!(
            VenueError::NoDiscovery.to_string(),
            "the venue adapter discovers no instruments"
        );
        let shown = format!("{:?}", plan(&[1]).unwrap());
        assert!(shown.starts_with("HttpPlan { requests: ["), "{shown}");
        assert!(!shown.contains("SYNTHETIC-PLAN-KEY"), "{shown}");
    }
}
