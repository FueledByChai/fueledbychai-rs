//! The GRVT venue adapter: its configuration, instrument discovery, public market data and order
//! entry, the last on GRVT's production or a loopback host (decisions 0194, 0200 and 0201).
//!
//! With no [`KEY_EXEC_MODE`] its capabilities declare `exec: None` (decision 0015), and [`Grvt`]
//! builds no order-entry codec, plans no order-entry connection and takes no credential. With
//! [`MODE_ORDERS`] it does all three, on GRVT's four production origins or on four loopback ones, any
//! other and any mix refused by its key; the consumer's caps alone bound an order's size there (decision
//! 0201). With [`MODE_PRODUCTION_PROBE`] it does the same, and the codec refuses unsent every place that is
//! neither a small buy, at most [`exec::probe_fence`], nor a reduce-only IOC sell (decision 0200). The
//! capabilities are the same in both modes: none can say it. In every mode it stands at
//! [`Readiness::Record`](fbc_core::Readiness) (decision 0194 item 9).
//!
//! What a consumer must know of order entry on GRVT (decision 0201):
//!
//! - GRVT does not cancel orders as a connection drops. An order rests, and may fill, until the account's
//!   dead-man timer runs out. Its length is the consumer's, 2 s to 300 s; 90 s alone was seen to work.
//! - A position GRVT states that differs from the consumer's, and still does at one more reading, is a
//!   reason to Stop and place nothing after it.
//! - The settle time given to fbc-oms's Unknown ladder must outlast every order's signed expiry
//!   ([`exec::KEY_ORDER_EXPIRY`]) by a minute: 10 s for GRVT's lag, and the codec's reads. An order GRVT
//!   never received is then ended once that expiry has passed (decision 0198). With a shorter settle time
//!   its absence from GRVT's lists ends it first, as Lost, and its size stays on the inventory cap until a
//!   restart. A lost closing order can then keep the position from being closed (decision 0187).
//!
//! What the factory does:
//!
//! - [`caps`](VenueFactory::caps): the feeds the codec decodes, the matching values and the rate
//!   limits GRVT documents, each value citing GRVT's pages (decision 0003; the citations are in
//!   `caps.rs`).
//! - [`config_schema`](VenueFactory::config_schema): the market-data REST origin
//!   ([`KEY_DATA_REST_URL`]) and its timeout ([`KEY_REST_TIMEOUT`]), and the market-data WebSocket
//!   origin ([`KEY_DATA_WS_URL`]) and how long a stream asked for there has to send its snapshot
//!   ([`KEY_RESUBSCRIBE_WAIT`]), each required with no default. Order
//!   entry's keys follow them, read only where it is turned on: [`KEY_TRADE_WS_URL`],
//!   [`auth::FIELDS`] and [`exec::FIELDS`].
//! - [`discover`](VenueFactory::discover): one `POST /full/v1/all_instruments`, read into a draft
//!   per perpetual on the order book that is not delisted, with its trading status and its
//!   `instrument_hash` as native id ([`discover`] says what is read and how).
//! - [`plan_md`](VenueFactory::plan_md): one connection to `/ws/full` on the WebSocket origin while
//!   the set's streams fit the 150 GRVT allows, and [`md_codec`](VenueFactory::md_codec): a
//!   [`GrvtMd`], which decodes the book ([`BOOK_DELTA`]), the touch ([`TOUCH_MINI`]), trades, mark,
//!   index, funding and stats, and reports each subscribed market's trading status.
//! - [`plan_exec`](VenueFactory::plan_exec) and [`exec_codec`](VenueFactory::exec_codec), where order
//!   entry is on: one connection to `/ws/full` on the trading origin, opened with what a login gives,
//!   and an [`exec::GrvtExec`].
//!
//! # Sessions
//!
//! GRVT lists crypto, equity and commodity perpetuals among others, and closes some outside a
//! trading window, but a row states no trading hours, so no draft carries a session calendar:
//! none is guessed from its `asset_class`.
//!
//! # Signing and the login
//!
//! [`sign`] signs an order, and [`auth`] reads an account's credentials and plans the login that
//! comes before each opening of the trading WebSocket (decision 0195). Market data needs neither.
//!
//! Make the API key in GRVT with the trade permission alone. **This library cannot check that**:
//! nothing it reads from GRVT says what a key may do, and one that may also transfer or withdraw is
//! taken like any other. Nothing here builds a transfer, a withdrawal, a wallet login or a change
//! to a key (decision 0194 item 4).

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

pub use config::{
    KEY_DATA_REST_URL, KEY_DATA_WS_URL, KEY_EXEC_MODE, KEY_REST_TIMEOUT, KEY_RESUBSCRIBE_WAIT,
    KEY_TRADE_WS_URL, MODE_ORDERS, MODE_PRODUCTION_PROBE,
};
pub use md::{GrvtMd, GrvtMdCounts};

use crate::config::{Settings, order_entry};

/// The `v1.book.d` stream's book: the one book a market has.
pub const BOOK_DELTA: BookId = BookId(0);

/// The `v1.mini.d` stream's touch: the one touch source a market has.
pub const TOUCH_MINI: TouchSourceId = TouchSourceId(0);

/// The GRVT venue: configuration, discovery, public market data and, where its mode turns it on, order
/// entry.
#[derive(Copy, Clone, Eq, PartialEq, Debug, Default)]
pub struct Grvt;

impl VenueFactory for Grvt {
    fn id(&self) -> &'static str {
        "GRVT"
    }

    fn config_schema(&self) -> &'static [FieldSpec] {
        config::SCHEMA
    }

    /// Every market-data key is read and checked and, where [`KEY_EXEC_MODE`] turns order entry on,
    /// every key of it but the credentials. Order entry adds [`exec::caps`] and [`exec::limits`]; the
    /// capabilities depend on nothing else.
    fn caps(&self, cfg: &VenueConfig) -> Result<VenueCaps, ConfigError> {
        Settings::read(cfg)?;
        let mut caps = caps::caps();
        if order_entry(cfg)?.is_some() {
            exec::Settings::read(cfg)?;
            caps.exec = Some(exec::caps());
            caps.exec_limits = Some(exec::limits());
        }
        Ok(caps)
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

    /// Connections to `/ws/full` on the WebSocket origin: one, unless the set's streams pass the
    /// 150 GRVT allows, each market's kept on one connection (the module `md` says which streams a
    /// subscription takes). Every subscription is checked first: a feed the codec does not decode
    /// is refused as unsupported, and an instrument with no spec as unknown. An empty set plans
    /// nothing.
    fn plan_md(
        &self,
        cfg: &VenueConfig,
        specs: &SpecTable,
        subs: &BTreeSet<Subscription>,
    ) -> Result<Vec<EndpointPlan>, VenueError> {
        md::plan(&Settings::read(cfg)?, specs, subs)
    }

    /// A [`GrvtMd`] writing to the endpoint's stream.
    fn md_codec(&self, cfg: &VenueConfig, ep: &EndpointPlan) -> Box<dyn MdCodec> {
        Box::new(GrvtMd::new(ep.stream, cfg))
    }

    /// One connection to `/ws/full` on the trading WebSocket origin, on [`exec::ORDER_STREAM`], where
    /// order entry is turned on. Its handshake carries what a login gave (decision 0195).
    fn plan_exec(&self, cfg: &VenueConfig) -> Result<Vec<ExecEndpoint>, VenueError> {
        let endpoint = |origin| ExecEndpoint {
            stream: exec::ORDER_STREAM,
            url: WireUrl::plain(format!("{origin}{}", md::WS_PATH)),
            handshake: Handshake::Login(auth::LOGIN_HEADERS.to_vec()),
        };
        Ok(order_entry(cfg)?.map(endpoint).into_iter().collect())
    }

    /// An [`exec::GrvtExec`] where order entry is turned on. Otherwise none, and the credentials are
    /// dropped, and so zeroed, unread, as they are when the configuration is refused.
    fn exec_codec(
        &self,
        cfg: &VenueConfig,
        creds: Secrets,
    ) -> Option<Result<Box<dyn ExecCodec>, VenueError>> {
        let codec = match order_entry(cfg) {
            Ok(None) => return None,
            Ok(Some(_)) => exec::GrvtExec::new(cfg, creds),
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
