//! The Monaco venue adapter: so far its configuration and instrument discovery, with no market
//! data and no order entry (decision 0180).
//!
//! Its capabilities declare `exec: None` (decision 0015) and
//! [`Readiness::Record`](fbc_core::Readiness) (decision 0180 item 7): [`Monaco`] builds no
//! order-entry codec, plans no order-entry connection and takes no credential. What the factory
//! does:
//!
//! - [`caps`](VenueFactory::caps): the matching values Monaco documents, every feed declared
//!   `None` or empty until the market-data codec decodes it (FBC-e25h), and no rate limit for
//!   discovery's public reads, each value citing Monaco's pages (decision 0003; the citations are
//!   in `caps.rs`).
//! - [`config_schema`](VenueFactory::config_schema): the REST origin ([`KEY_REST_URL`]) and its
//!   timeout ([`KEY_REST_TIMEOUT`]), each required with no default, so no host is written in
//!   code.
//! - [`discover`](VenueFactory::discover): `GET /api/v1/market/pairs`, page by page (decision
//!   0183), read into a draft per perpetual (`marketType` `MARGIN`), the pair's UUID its native
//!   id ([`discover`](crate::discover) says what is read and how).
//! - [`plan_md`](VenueFactory::plan_md) plans nothing and refuses every feed, and
//!   [`md_codec`](VenueFactory::md_codec) gives a codec that decodes nothing, until FBC-e25h.
//!
//! # Sessions
//!
//! Monaco lists crypto, equities, commodities and fx pairs, and a pair states no trading hours,
//! so no draft carries a session calendar: none is guessed from a pair's `category`.

mod caps;
mod config;
pub mod discover;
mod md;

use std::collections::BTreeSet;

use fbc_core::{
    AccountSummary, AssetKey, ConfigError, EndpointPlan, ExecCodec, ExecEndpoint, FieldSpec,
    HttpPlan, InstrumentSpecDraft, MdCodec, Secrets, SpecTable, Subscription, SymbolError,
    VenueCaps, VenueConfig, VenueError, VenueFactory,
};

pub use config::{KEY_REST_TIMEOUT, KEY_REST_URL};

use crate::config::Settings;
use crate::md::NoFeeds;

/// The Monaco venue: configuration and discovery, no market data or order entry yet.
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

    /// No endpoint: no feed is decoded yet (FBC-e25h), so the configuration is checked and every
    /// subscription refused as an unsupported feed. An empty set plans nothing.
    fn plan_md(
        &self,
        cfg: &VenueConfig,
        _specs: &SpecTable,
        subs: &BTreeSet<Subscription>,
    ) -> Result<Vec<EndpointPlan>, VenueError> {
        Settings::read(cfg)?;
        match subs.first() {
            Some(sub) => Err(VenueError::UnsupportedFeed(*sub)),
            None => Ok(Vec::new()),
        }
    }

    /// A codec that refuses every subscription and decodes nothing, until FBC-e25h's.
    fn md_codec(&self, _cfg: &VenueConfig, _ep: &EndpointPlan) -> Box<dyn MdCodec> {
        Box::new(NoFeeds)
    }

    /// None: no order entry (decisions 0015 and 0180 item 7).
    fn plan_exec(&self, _cfg: &VenueConfig) -> Result<Vec<ExecEndpoint>, VenueError> {
        Ok(Vec::new())
    }

    /// None: no order entry (decisions 0015 and 0180 item 7); the credentials are dropped, and
    /// so zeroed, unread.
    fn exec_codec(
        &self,
        _cfg: &VenueConfig,
        _creds: Secrets,
    ) -> Option<Result<Box<dyn ExecCodec>, VenueError>> {
        None
    }

    /// None: it takes no credentials yet.
    fn test_connection(
        &self,
        _cfg: &VenueConfig,
        _creds: Secrets,
    ) -> Option<Result<HttpPlan<AccountSummary>, VenueError>> {
        None
    }
}
