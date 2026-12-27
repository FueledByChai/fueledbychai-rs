//! The Monaco venue adapter: its configuration, instrument discovery and public market data, and
//! order entry for a delegated agent, off unless the configuration turns it on (decisions 0180 and
//! 0190).
//!
//! What the factory does:
//!
//! - [`caps`](VenueFactory::caps): the matching values Monaco documents, the market-data feeds
//!   its WebSocket carries, and the limits on that connection, each value citing Monaco's pages
//!   (decision 0003; the citations are in `caps.rs`).
//! - [`config_schema`](VenueFactory::config_schema): the REST origin ([`KEY_REST_URL`]), its
//!   timeout ([`KEY_REST_TIMEOUT`]), the WebSocket origin ([`KEY_WS_URL`]) and the wait for a
//!   resubscribe's snapshot ([`KEY_RESUBSCRIBE_WAIT`]), each required with no default; and order
//!   entry's keys, required only where it is turned on.
//! - [`discover`](VenueFactory::discover): `GET /api/v1/market/pairs`, page by page (decision
//!   0183), read into a draft per perpetual (`marketType` `MARGIN`), the pair's UUID its native
//!   id ([`discover`](crate::discover) says what is read and how).
//! - [`plan_md`](VenueFactory::plan_md): one connection to `/ws` on the WebSocket origin, carrying
//!   every subscription of the set while their channels fit the 1,024 a connection may hold, and
//!   [`md_codec`](VenueFactory::md_codec): [`MonacoMd`], which decodes the book
//!   ([`BOOK_DEPTH`]), the touch ([`TOUCH_BBO`]), trades, mark, index, funding and stats, and
//!   each subscribed market's trading status (decision 0130).
//!
//! # Order entry
//!
//! [`KEY_EXEC_MODE`](exec::KEY_EXEC_MODE) turns it on. `orders` does on Monaco's testnet or a loopback
//! host alone, a production origin refused by its key until the owner's run has measured what the
//! capabilities assume (FBC-u93h). `production_probe`, for that run, does on Monaco's production
//! alone (or loopback hosts), each place at most the pair's smallest order (decision 0193). Without it the capabilities declare `exec: None` (decision
//! 0015), nothing is planned, and no credential and none of its keys is read.
//!
//! - [`sign`] signs Monaco's requests and its WebSocket's `Authenticate` with a session key, and
//!   the sign-in's message with the agent's wallet.
//! - [`auth`] runs the delegated agent's sign-in and keeps the session it gives.
//! - [`exec`] says what order entry can do, writes each command as one signed HTTP request, reads
//!   what each answer means (decision 0181), and joins them with the private stream and the resync
//!   in [`MonacoExec`](exec::MonacoExec), on one connection to `/ws`.
//!
//! The session acts for the owner the configuration names, and the sign-in checks that it does, so
//! the codec is bound to no consumer account of its own (decision 0122).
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
mod unread;

use std::collections::BTreeSet;

use fbc_core::{
    AccountSummary, AssetKey, BookId, ConfigError, EndpointPlan, ExecCodec, ExecEndpoint,
    FieldSpec, Handshake, HttpPlan, InstrumentSpecDraft, MdCodec, Secrets, SpecTable, Subscription,
    SymbolError, TouchSourceId, VenueCaps, VenueConfig, VenueError, VenueFactory, WireUrl,
};

pub use config::{KEY_REST_TIMEOUT, KEY_REST_URL, KEY_RESUBSCRIBE_WAIT, KEY_WS_URL};
pub use md::{MonacoMd, MonacoMdCounts};

use crate::config::{Settings, order_entry};

/// The `depth` channel's book: the one book a market has.
pub const BOOK_DEPTH: BookId = BookId(0);

/// The `bbo` channel's touch: the one touch source a market has.
pub const TOUCH_BBO: TouchSourceId = TouchSourceId(0);

/// The Monaco venue: configuration, discovery, public market data, and order entry where the
/// configuration turns it on.
#[derive(Copy, Clone, Eq, PartialEq, Debug, Default)]
pub struct Monaco;

impl VenueFactory for Monaco {
    fn id(&self) -> &'static str {
        "MONACO"
    }

    fn config_schema(&self) -> &'static [FieldSpec] {
        config::SCHEMA
    }

    /// Every key of market data is read and checked, and where order entry is turned on every key
    /// of it but the sign-in's, which are read with the credentials. Order entry adds
    /// [`exec::caps`] and [`exec::limits`]; the capabilities depend on nothing else.
    fn caps(&self, cfg: &VenueConfig) -> Result<VenueCaps, ConfigError> {
        Settings::read(cfg)?;
        let mut caps = caps::caps();
        if order_entry(cfg)? {
            exec::MonacoOrders::new(cfg)?;
            config::millis(cfg, exec::KEY_RECHECK_WAIT)?;
            caps.exec = Some(exec::caps());
            caps.exec_limits = Some(exec::limits());
        }
        Ok(caps)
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

    /// One connection to `/ws` on the WebSocket origin, on [`exec::ORDER_STREAM`], where order
    /// entry is turned on: the private channels, which the codec signs in to in its frames. Orders
    /// go over HTTP.
    fn plan_exec(&self, cfg: &VenueConfig) -> Result<Vec<ExecEndpoint>, VenueError> {
        if !order_entry(cfg)? {
            return Ok(Vec::new());
        }
        let origin = Settings::read(cfg)?.ws_origin;
        Ok(vec![ExecEndpoint {
            stream: exec::ORDER_STREAM,
            url: WireUrl::plain(format!("{origin}{}", md::WS_PATH)),
            handshake: Handshake::NONE,
        }])
    }

    /// An [`exec::MonacoExec`] where order entry is turned on. Otherwise none, and the credentials
    /// are dropped, and so zeroed, unread, as they are when the configuration is refused.
    fn exec_codec(
        &self,
        cfg: &VenueConfig,
        creds: Secrets,
    ) -> Option<Result<Box<dyn ExecCodec>, VenueError>> {
        let codec = match order_entry(cfg) {
            Ok(false) => return None,
            Ok(true) => exec::MonacoExec::new(cfg, creds),
            Err(err) => Err(err),
        };
        Some(match codec {
            Ok(codec) => Ok(Box::new(codec)),
            Err(err) => Err(err.into()),
        })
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
