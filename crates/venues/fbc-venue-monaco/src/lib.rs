//! The Monaco venue adapter: its configuration, instrument discovery and public market data, and
//! the signer, sign-in and order requests that order entry will use, which the factory does not
//! offer yet (decision 0180).
//!
//! Its capabilities declare `exec: None` (decision 0015) and
//! [`Readiness::Record`](fbc_core::Readiness) (decision 0180 item 7): [`Monaco`] builds no
//! order-entry codec, plans no order-entry connection and reads no credential. What the factory
//! does:
//!
//! - [`caps`](VenueFactory::caps): the matching values Monaco documents, the market-data feeds
//!   its WebSocket carries, and the limits on that connection, each value citing Monaco's pages
//!   (decision 0003; the citations are in `caps.rs`).
//! - [`config_schema`](VenueFactory::config_schema): the REST origin ([`KEY_REST_URL`]), its
//!   timeout ([`KEY_REST_TIMEOUT`]) and the market-data WebSocket origin ([`KEY_WS_URL`]), each
//!   required with no default, so no host is written in code.
//! - [`discover`](VenueFactory::discover): `GET /api/v1/market/pairs`, page by page (decision
//!   0183), read into a draft per perpetual (`marketType` `MARGIN`), the pair's UUID its native
//!   id ([`discover`](crate::discover) says what is read and how).
//! - [`plan_md`](VenueFactory::plan_md): one connection to `/ws` on the WebSocket origin, carrying
//!   every subscription of the set while their channels fit the 1,024 a connection may hold, and
//!   [`md_codec`](VenueFactory::md_codec): [`MonacoMd`], which decodes the book
//!   ([`BOOK_DEPTH`]), the touch ([`TOUCH_BBO`]), trades, mark, index, funding and stats, and
//!   each subscribed market's trading status (decision 0130).
//!
//! # Signing in
//!
//! [`sign`] signs Monaco's requests and its WebSocket's `Authenticate` with a session key, and
//! the sign-in's message with the agent's wallet. [`auth`] runs the delegated agent's sign-in and
//! refreshes as effects, and gives the session that signs as the owner (decision 0184).
//!
//! # Order requests
//!
//! [`exec`] says what Monaco's order entry can do, writes each command as one signed HTTP request
//! and reads what each answer means (decision 0181). The codec that will drive it and the sign-in,
//! with the private stream and the resync, is FBC-rpu3's. Until then the factory offers none of it,
//! so it lists none of the keys [`auth`] and [`exec`] read ([`auth::FIELDS`], [`exec::FIELDS`]),
//! and neither its capabilities, discovery nor market data reads one.
//!
//! # Trading hours
//!
//! Monaco lists crypto, equities, commodities and fx pairs, and a pair states no trading hours,
//! so no draft carries a session calendar: none is guessed from a pair's `category`. A market's
//! hours show in its trading status instead, which the market-data codec reports as it changes.

pub mod auth;
mod caps;
mod config;
pub mod discover;
pub mod exec;
mod md;
pub mod sign;

use std::collections::BTreeSet;

use fbc_core::{
    AccountSummary, AssetKey, BookId, ConfigError, EndpointPlan, ExecCodec, ExecEndpoint,
    FieldSpec, HttpPlan, InstrumentSpecDraft, MdCodec, Secrets, SpecTable, Subscription,
    SymbolError, TouchSourceId, VenueCaps, VenueConfig, VenueError, VenueFactory,
};

pub use config::{KEY_REST_TIMEOUT, KEY_REST_URL, KEY_RESUBSCRIBE_WAIT, KEY_WS_URL};
pub use md::{MonacoMd, MonacoMdCounts};

use crate::config::Settings;

/// The `depth` channel's book: the one book a market has.
pub const BOOK_DEPTH: BookId = BookId(0);

/// The `bbo` channel's touch: the one touch source a market has.
pub const TOUCH_BBO: TouchSourceId = TouchSourceId(0);

/// The Monaco venue: configuration, discovery and public market data. It offers no order entry yet,
/// though [`auth`], [`sign`] and [`exec`] hold the sign-in and the order requests it will use.
#[derive(Copy, Clone, Eq, PartialEq, Debug, Default)]
pub struct Monaco;

impl VenueFactory for Monaco {
    fn id(&self) -> &'static str {
        "MONACO"
    }

    fn config_schema(&self) -> &'static [FieldSpec] {
        config::SCHEMA
    }

    /// Every key is read and checked; the capabilities depend on none of them.
    fn caps(&self, cfg: &VenueConfig) -> Result<VenueCaps, ConfigError> {
        Settings::read(cfg).map(|_| caps::caps())
    }

    /// None: the Java library never traded Monaco, so no Java-era ticker names one of its
    /// instruments.
    fn parse_fbc_common_symbol(&self, _s: &str) -> Result<AssetKey, SymbolError> {
        Err(SymbolError::NoRule)
    }

    /// `GET /api/v1/market/pairs` on the REST origin, a page at a time, read into a draft per
    /// perpetual ([`discover`]).
    fn discover(
        &self,
        cfg: &VenueConfig,
    ) -> Result<HttpPlan<Vec<InstrumentSpecDraft>>, VenueError> {
        discover::plan(cfg)
    }

    /// Connections to `/ws` on the WebSocket origin: one, unless the set's channels pass the
    /// 1,024 a connection may hold, each market's channels kept on one connection (the module
    /// `md` says which channels a subscription takes). Every subscription is checked first: a
    /// feed the codec does not decode is refused as unsupported, and an instrument with no spec,
    /// or one whose native id is no pair UUID, as unknown. An empty set plans nothing.
    fn plan_md(
        &self,
        cfg: &VenueConfig,
        specs: &SpecTable,
        subs: &BTreeSet<Subscription>,
    ) -> Result<Vec<EndpointPlan>, VenueError> {
        md::plan(&Settings::read(cfg)?, specs, subs)
    }

    /// A [`MonacoMd`] writing to the endpoint's stream.
    fn md_codec(&self, cfg: &VenueConfig, ep: &EndpointPlan) -> Box<dyn MdCodec> {
        Box::new(MonacoMd::new(ep.stream, cfg))
    }

    /// None: no order entry (decisions 0015 and 0180 item 7).
    fn plan_exec(&self, _cfg: &VenueConfig) -> Result<Vec<ExecEndpoint>, VenueError> {
        Ok(Vec::new())
    }

    /// None: no order entry (decisions 0015 and 0180 item 7); the credentials are dropped, and
    /// so zeroed, unread. The codec that will drive [`auth::SignInCycle`] and
    /// [`exec::MonacoOrders`] is FBC-rpu3's.
    fn exec_codec(
        &self,
        _cfg: &VenueConfig,
        _creds: Secrets,
    ) -> Option<Result<Box<dyn ExecCodec>, VenueError>> {
        None
    }

    /// None: no connection is tested yet, and the credentials are dropped, and so zeroed, unread.
    fn test_connection(
        &self,
        _cfg: &VenueConfig,
        _creds: Secrets,
    ) -> Option<Result<HttpPlan<AccountSummary>, VenueError>> {
        None
    }
}
