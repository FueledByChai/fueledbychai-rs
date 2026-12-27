//! The GRVT venue adapter: so far its configuration and instrument discovery, with no market
//! data and no order entry (decision 0194).
//!
//! Its capabilities declare `exec: None` (decision 0015) and
//! [`Readiness::Record`](fbc_core::Readiness) (decision 0194 item 9): [`Grvt`] builds no
//! order-entry codec, plans no order-entry connection and takes no credential. What the factory
//! does:
//!
//! - [`caps`](VenueFactory::caps): the matching values and the REST rate limit GRVT documents,
//!   every feed declared `None` or empty until the market-data codec decodes it (FBC-asng), each
//!   value citing GRVT's pages (decision 0003; the citations are in `caps.rs`).
//! - [`config_schema`](VenueFactory::config_schema): the market-data REST origin
//!   ([`KEY_DATA_REST_URL`]) and its timeout ([`KEY_REST_TIMEOUT`]), each required with no
//!   default, so no host is written in code.
//! - [`discover`](VenueFactory::discover): one `POST /full/v1/all_instruments`, read into a draft
//!   per perpetual on the order book that is not delisted, with its trading status and its
//!   `instrument_hash` as native id ([`discover`] says what is read and how).
//! - [`plan_md`](VenueFactory::plan_md) plans nothing and refuses every feed, and
//!   [`md_codec`](VenueFactory::md_codec) gives a codec that decodes nothing, until FBC-asng.
//!
//! # Sessions
//!
//! GRVT lists crypto, equity and commodity perpetuals among others, and closes some outside a
//! trading window, but a row states no trading hours, so no draft carries a session calendar:
//! none is guessed from its `asset_class`.

mod caps;
mod config;
pub mod discover;
mod md;
mod unread;

use std::collections::BTreeSet;

use fbc_core::{
    AccountSummary, AssetKey, ConfigError, EndpointPlan, ExecCodec, ExecEndpoint, FieldSpec,
    HttpPlan, InstrumentSpecDraft, MdCodec, Secrets, SpecTable, Subscription, SymbolError,
    VenueCaps, VenueConfig, VenueError, VenueFactory,
};

pub use config::{KEY_DATA_REST_URL, KEY_REST_TIMEOUT};

use crate::config::Settings;
use crate::md::NoFeeds;

/// The GRVT venue: configuration and discovery, no market data or order entry yet.
#[derive(Copy, Clone, Eq, PartialEq, Debug, Default)]
pub struct Grvt;

impl VenueFactory for Grvt {
    fn id(&self) -> &'static str {
        "GRVT"
    }

    fn config_schema(&self) -> &'static [FieldSpec] {
        config::SCHEMA
    }

    /// Every key is read and checked; the capabilities depend on none of them.
    fn caps(&self, cfg: &VenueConfig) -> Result<VenueCaps, ConfigError> {
        Settings::read(cfg).map(|_| caps::caps())
    }

    /// The Java library's rule: `X/USDT` is `X_USDT_Perp`
    /// ([`discover`]'s Tickers section).
    fn parse_fbc_common_symbol(&self, s: &str) -> Result<AssetKey, SymbolError> {
        discover::parse_fbc_common_symbol(s)
    }

    /// `POST /full/v1/all_instruments` on the market-data REST origin, read into a draft per
    /// perpetual on the order book that is not delisted ([`discover`]).
    fn discover(
        &self,
        cfg: &VenueConfig,
    ) -> Result<HttpPlan<Vec<InstrumentSpecDraft>>, VenueError> {
        discover::plan(cfg)
    }

    /// No endpoint: no feed is decoded yet (FBC-asng), so the configuration is checked and every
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

    /// A codec that refuses every subscription and decodes nothing, until FBC-asng's.
    fn md_codec(&self, _cfg: &VenueConfig, _ep: &EndpointPlan) -> Box<dyn MdCodec> {
        Box::new(NoFeeds)
    }

    /// None: no order entry (decisions 0015 and 0194 item 9).
    fn plan_exec(&self, _cfg: &VenueConfig) -> Result<Vec<ExecEndpoint>, VenueError> {
        Ok(Vec::new())
    }

    /// None: no order entry (decisions 0015 and 0194 item 9); the credentials are dropped, and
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
