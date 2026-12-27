//! The conformance toy venue (BT-502; decision 0044): one venue that declares order
//! capabilities and exercises each through [`ExecCodec`] alone, so the named suite has a venue
//! that passes it and the runtime's order-entry tests have one toy, used by path, never copied.
//!
//! It uses `fbc_core` only and names no path inside this crate (only `super::` between its own
//! files), so another crate's tests can include it with
//! `#[path = "../../fbc-conformance/src/toy/mod.rs"] mod toy;`.
//!
//! So far it is order entry (FBC-7lx): [`ToyExec`] encodes every [`VenueCommand`] kind, checking
//! the kind, time in force, channel and flags of every order against [`caps`] before it signs
//! anything, and [`ToySigner`] signs places, amends and cancels seeing only the reference the
//! request carries; and the order and fill events (FBC-7ce): [`ToyExec`] decodes order updates,
//! fills, request rejects (through [`REJECT_CODES`]) and venue modes through the
//! [`DecodeScope`] it is lent, and (FBC-xx0) an error naming no request as an
//! `UncorrelatedError`; and the answers (FBC-sal): order queries by venue id or placement
//! nonce answered with the query's rpc, a request's items answered in separate frames held and
//! pushed in one call, a resync answered in frames and pushed whole at its end, and an
//! authentication with [`TOY_TOKEN`] acknowledged; and its books (FBC-u1d): [`ToyMd`] keeps two
//! book channels apart on one connection, [`BOOK`] snapshotted in one frame decoded whole or not
//! at all and [`ANCHORED_BOOK`] anchored on an HTTP snapshot, refuses a book id its caps do not
//! declare with nothing sent, reports a gap on the channel that broke, and declares a keepalive;
//! and (FBC-ja3) its URLs from the configuration with the credential spans it marks
//! (`url.rs`), a resync over REST retried until it is decoded whole ([`ToyExec::rest_resync`])
//! and a ping on its order-entry connection ([`ToyExec::pinging`]), both as its factory builds
//! it; and (FBC-z2s) its other feeds, each on the transport its caps' source names
//! ([`feed_source`]): [`ToyMd`] decodes trades, mark, index and funding on its socket, and
//! [`ToyStats`] polls volume and open interest over HTTP on a poll endpoint of their own under
//! its own timer, until the last stats subscription is removed (`feeds.rs`, `stats.rs`); and
//! (FBC-4nfb) its HTTP form, which carries its orders and its dead-man refreshes as one `POST`
//! each ([`ToyExec::orders_over_http`], its order caps [`http_order_caps`], decision 0181).
//!
//! Protocol: its own, describing no real venue, as `fbc-core`'s toy: one record per line,
//! `kind|key=value|...`. A request's first record names its `rpc`; a batch's first record
//! counts its items (`n`), one record per item following, each numbered (`i`). Prices are
//! ticks, sizes lots, `ts` the signature time in nanoseconds from the encode context. What the
//! venue sends is one record per frame; its fields are listed where it is decoded.

mod decode;
mod exec;
mod factory;
mod feeds;
mod md;
mod session;
mod signer;
mod stats;
mod url;

use core::num::NonZeroU32;
use core::time::Duration;

use fbc_core::{
    AckModel, AmendAck, AmendCaps, AmendQty, AssetSym, Batch, BookCaps, BookId, Cadence,
    CancelBatch, CancelOnDisconnect, Channel, Charset, ClientIdFormat, ConnTopology, Continuity,
    DeadManScope, DecodeScope, Encoding, ExecCaps, Feature, Feed, FeedSource, FillCaps, FillSource,
    FundingCaps, FundingSpec, HttpTag, InstrumentId, InstrumentKind, InstrumentSpec, LimitScope,
    Lots, MatchingCaps, MdCaps, Namespace, NonceScope, OpKind, OrderCaps, OrderKindTag,
    OrderingKey, PriceGrid, QueueModelQuality, RateLimit, Readiness, RefKind, RpcId, SizeStep,
    SnapshotReads, SnapshotSource, SpecTable, StpScope, StreamId, Support, TagSet, TifTag,
    TimerTag, TradeCaps, TradingStatus, UnderlyingId, VenueCaps, VenueFeeSign, VenueId, WallNs,
    dispatch,
};
use rust_decimal::Decimal;

pub use decode::{REJECT_CODES, reject_kind};
pub use exec::ToyExec;
pub use factory::{
    EXEC_URL_KEY, EXEC_URL_REDACT_KEY, MD_STREAM, MD_URL_KEY, MD_URL_REDACT_KEY, REST_URL_KEY,
    REST_URL_REDACT_KEY, STATS_STREAM, STATS_URL_KEY, STATS_URL_REDACT_KEY, ToyFactory,
};
pub use md::ToyMd;
pub use signer::ToySigner;
pub use stats::ToyStats;

/// The order-entry stream every request is written to.
pub const EXEC_STREAM: StreamId = StreamId(1);
/// How long a request waits for its answer before it is `Unknown`.
pub const RPC_TIMEOUT: Duration = Duration::from_secs(5);
/// The namespace the toy's client ids and decode scope are minted under.
pub const OWN_NS: Namespace = Namespace::new(5);
/// The toy's two instruments, so a batch can span them.
pub const INST_A: InstrumentId = InstrumentId::new(7);
pub const INST_B: InstrumentId = InstrumentId::new(8);
/// Their venue symbols.
pub const SYMBOL_A: &str = "TOYA-PERP";
pub const SYMBOL_B: &str = "TOYB-PERP";
/// The longest batch of placements or cancels the toy takes.
pub const MAX_BATCH: u16 = 4;
/// The token the toy authenticates with: synthetic, of no account and no venue. It stands for
/// a session credential, so it goes out in a redaction span and `redact_inbound` names it in
/// the acknowledgement that echoes it (decision 0028).
pub const TOY_TOKEN: &str = "toy-session-token";

/// The book channel whose snapshot comes in one frame.
pub const BOOK: BookId = BookId(0);
/// The book channel anchored on an HTTP snapshot (`BookCaps::rest_anchor`).
pub const ANCHORED_BOOK: BookId = BookId(1);
/// How often the market-data codec's keepalive frame goes out.
pub const KEEPALIVE_EVERY: Duration = Duration::from_secs(20);
/// How long an anchor's request may take.
pub const ANCHOR_TIMEOUT: Duration = Duration::from_secs(2);
/// How long after a failed anchor it is asked for again.
pub const ANCHOR_RETRY: Duration = Duration::from_secs(1);
/// The most deltas an anchored channel holds while its anchor is asked for; one more asks again.
pub const MAX_HELD: usize = 64;
/// The configuration key of the anchors' base URL (`http://` or `https://`): an anchor is
/// asked for at `<base>/book/<sym>`.
pub const ANCHOR_URL_KEY: &str = "toy.md.anchor_url";
/// The configuration key of the credential spans in [`ANCHOR_URL_KEY`]'s URL (`url.rs`).
pub const ANCHOR_URL_REDACT_KEY: &str = "toy.md.anchor_url.redact";
/// How often the stats poll asks for every subscribed instrument's stats ([`ToyStats`]).
pub const STATS_EVERY: Duration = Duration::from_secs(5);
/// How long a stats poll's request may take.
pub const STATS_TIMEOUT: Duration = Duration::from_secs(2);

/// The fewest bytes a credential span in a configured URL may hold (`url.rs`; Codex
/// r4220116602): each codec names a credential wherever a frame or response holds it, and a
/// shorter value would match unrelated bytes, such as prices, sequence numbers and timestamps.
pub const MIN_CREDENTIAL_LEN: usize = 16;

/// How often a pinging order-entry codec sends its ping ([`ToyExec::pinging`]).
pub const PING_EVERY: Duration = Duration::from_secs(15);
/// The timer a pinging order-entry codec sends its ping on [`EXEC_STREAM`] on. A resync over
/// REST's retry timer carries its request's [`HttpTag`](fbc_core::HttpTag), which starts at 1,
/// so the two never meet.
pub const PING_TAG: TimerTag = TimerTag(0);
/// Where the timers a pinging order-entry codec pings any other stream on start: each stream
/// opened keeps a ping of its own ([`ping_tag`]; FBC-tnsf), above every tag a resync over REST
/// gives its retry timer.
pub const PING_TAGS: u64 = 1 << 32;

/// The timer a pinging order-entry codec pings `stream` on: [`PING_TAG`] for [`EXEC_STREAM`],
/// [`PING_TAGS`] plus the stream's number for any other.
pub const fn ping_tag(stream: StreamId) -> TimerTag {
    if stream.0 == EXEC_STREAM.0 {
        PING_TAG
    } else {
        TimerTag(PING_TAGS + stream.0 as u64)
    }
}
/// Where the toy's HTTP form posts each order, under its base URL
/// ([`ToyExec::orders_over_http`]).
pub const ORDER_PATH: &str = "/order";
/// Where the tags of the HTTP form's requests start: each is [`order_tag`], above every tag a
/// resync over REST is asked under.
pub const ORDER_TAGS: u64 = 1 << 63;

/// The tag the HTTP form asks request `rpc` under: [`ORDER_TAGS`] plus its number, so it is read
/// from the command's request id alone, whatever the codec was asked before.
pub const fn order_tag(rpc: RpcId) -> HttpTag {
    HttpTag(ORDER_TAGS + rpc.0)
}

/// How long a resync over REST may take ([`ToyExec::rest_resync`]).
pub const RESYNC_TIMEOUT: Duration = Duration::from_secs(2);
/// How long after a resync over REST that failed, or came back unreadable, it is asked again,
/// on a timer carrying the failed request's tag.
pub const RESYNC_RETRY: Duration = Duration::from_secs(1);

/// Whether the toy's fills carry a venue fill id ([`FillCaps::fill_id`]). Venues differ here,
/// and the flag is one per venue, so the toy is declared either way and its frames keep to the
/// declaration it was built with (Codex r4172835753).
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum FillIds {
    /// Every fill names its venue fill id; [`caps`] declares this.
    Venue,
    /// No fill names one: fills are keyed by order and cumulative quantity.
    Derived,
}

/// What the toy declares, its fills carrying venue fill ids. Of market data it declares its two
/// book channels, trades, mark, index and funding on its socket, and stats polled over REST; it
/// declares no touch channel and no trading status.
pub fn caps() -> VenueCaps {
    caps_for(FillIds::Venue)
}

/// The shortest dead-man timer the toy's dead-man form takes ([`dead_man_caps`]).
pub const DEAD_MAN_MIN_TTL: Duration = Duration::from_secs(5);

/// The longest dead-man timer the toy's dead-man form takes ([`dead_man_caps`]).
pub const DEAD_MAN_MAX_TTL: Duration = Duration::from_secs(900);

/// What the toy declares in its dead-man form, for tests of a session behind a venue's dead-man
/// timers (decision 0182): [`caps`] with a timer for each instrument of
/// [`DEAD_MAN_MIN_TTL`] to [`DEAD_MAN_MAX_TTL`] in place of its protection per connection. A
/// codec built for it ([`ToyExec::dead_man`]) writes each `RefreshDeadMan` as
/// `deadman|rpc=<n>|sym=<symbol>|ttl=<ms>`, answered as any request is, and refuses an arm or a
/// disarm `NotSent(Unsupported)`. The toy's own frames otherwise stay as [`caps`] writes them.
pub fn dead_man_caps() -> VenueCaps {
    let mut caps = caps();
    if let Some(exec) = caps.exec.as_mut() {
        exec.order.cancel_on_disconnect = CancelOnDisconnect::DeadMan {
            scope: DeadManScope::Instrument,
            min_ttl: DEAD_MAN_MIN_TTL,
            max_ttl: DEAD_MAN_MAX_TTL,
        };
    }
    caps
}

/// What the toy declares in its account-wide dead-man form (decision 0196): [`dead_man_caps`]
/// with one timer for the whole account in place of each instrument's, of the same lengths, and
/// nonces that need only differ, since a session refuses such a timer on a venue whose nonces are
/// per account (item 4). A codec built for it ([`ToyExec::account_dead_man`]) writes each
/// `RefreshDeadMan` as `deadman|rpc=<n>|scope=account|ttl=<ms>`; nothing else it writes differs.
pub fn account_dead_man_caps() -> VenueCaps {
    let mut caps = dead_man_caps();
    if let Some(exec) = caps.exec.as_mut() {
        exec.order.nonce_scope = NonceScope::Random;
        exec.order.cancel_on_disconnect = CancelOnDisconnect::DeadMan {
            scope: DeadManScope::Account,
            min_ttl: DEAD_MAN_MIN_TTL,
            max_ttl: DEAD_MAN_MAX_TTL,
        };
    }
    caps
}

/// What the toy declares of its orders in its HTTP form ([`ToyExec::orders_over_http`]), `order`
/// being what the form it is combined with declares ([`caps`], [`dead_man_caps`],
/// [`account_dead_man_caps`]). No request
/// reaches the venue in a known order with another (decision 0181 item 7), so no cancel is to go
/// before its order's acknowledgement: it declares no [`OrderCaps::cancel_before_ack`], and no
/// cancel of it, single or in a batch, names an order by its placement nonce, a reference no
/// acknowledgement is waited for with. Nothing else differs.
pub fn http_order_caps(order: OrderCaps) -> OrderCaps {
    let without_nonce = |refs: TagSet<RefKind>| {
        let kept: Vec<RefKind> = refs
            .iter()
            .filter(|kind| *kind != RefKind::PlacementNonce)
            .collect();
        TagSet::of(&kept)
    };
    OrderCaps {
        cancel_before_ack: false,
        cancel_refs: without_nonce(order.cancel_refs),
        batch_cancel: order.batch_cancel.map(|batch| CancelBatch {
            refs: without_nonce(batch.refs),
            ..batch
        }),
        ..order
    }
}

/// Where the toy's [`caps`] say `feed` comes from: its book channels, trades, mark, index and
/// funding are streamed on its market-data socket, stats polled over REST, and a book id or a
/// touch channel it does not declare come from nowhere. Each of its codecs takes only the feeds
/// of its transport and its factory plans each feed on that one (FBC-z2s; Codex r4172917344,
/// r4172649862).
pub fn feed_source(feed: Feed) -> FeedSource {
    let md = caps().md;
    let declared = |there: bool| match there {
        true => FeedSource::Stream,
        false => FeedSource::None,
    };
    match feed {
        Feed::Touch(touch) => declared(usize::from(touch.0) < md.touch_sources.len()),
        Feed::Book(book) => declared(usize::from(book.0) < md.books.len()),
        Feed::Trades => md.trades.source,
        Feed::Mark => md.mark,
        Feed::Index => md.index,
        Feed::Funding => md.funding.source,
        Feed::Stats => md.stats,
    }
}

/// What the toy declares with fill ids as `fill_ids` says; nothing else differs.
pub fn caps_for(fill_ids: FillIds) -> VenueCaps {
    let by_venue_or_nonce = TagSet::of(&[RefKind::Venue, RefKind::PlacementNonce]);
    VenueCaps {
        exec: Some(ExecCaps {
            order: OrderCaps {
                kinds: TagSet::of(&[OrderKindTag::Limit]),
                tifs: TagSet::of(&[TifTag::Gtc, TifTag::Ioc]),
                channels: TagSet::of(&[Channel::Public]),
                post_only: true,
                reduce_only: true,
                // A post-only order that is also immediate-or-cancel is refused: it could
                // neither rest nor take.
                flag_conflicts: vec![(Feature::PostOnly, Feature::Ioc)],
                // An amend names its order by the venue's id only, and its quantity is what is
                // left to fill.
                amend: Some(AmendCaps {
                    refs: TagSet::of(&[RefKind::Venue]),
                    price: true,
                    qty: true,
                    flags: true,
                    when_partially_filled: true,
                    reject_keeps_original: true,
                    // An amended order gets a new venue id, which the order event reporting
                    // the replaced order names.
                    keeps_venue_id: false,
                    ack: AmendAck::ReplacedEvent,
                    qty_semantics: AmendQty::Remaining,
                    keeps_priority: None,
                }),
                // A cancel names its order by any of its references, tried in that order.
                cancel_refs: TagSet::of(&[
                    RefKind::Venue,
                    RefKind::Client,
                    RefKind::PlacementNonce,
                ]),
                // An order in Unknown with no venue id is queried by its placement nonce.
                query_refs: by_venue_or_nonce,
                cancel_before_ack: true,
                cancel_is_signed: true,
                batch_place: Some(Batch {
                    max_items: MAX_BATCH,
                }),
                // A batch cancel names orders by the venue's id or the placement nonce, never our
                // client id: narrower than a single cancel.
                batch_cancel: Some(CancelBatch {
                    max_items: MAX_BATCH,
                    refs: by_venue_or_nonce,
                }),
                cancel_all_account: Support::Unsupported,
                cancel_all_instrument: Support::Native,
                // Protection per connection, requested again on each (FBC-w19): the order-entry
                // session arms it after every epoch's authentication. An arm covers only the
                // orders placed after it, so the session cancels what a resync shows resting
                // before it places on those markets (FBC-nvxn). It offers a disarm, which its
                // codec writes as `cod|rpc=<n>|on=0` (decisions 0058, 0141).
                cancel_on_disconnect: CancelOnDisconnect::PerConnection {
                    rearm_on_reconnect: true,
                    covers_open_orders: false,
                    offers_disarm: true,
                },
                ack: AckModel::SinglePhase,
                client_id: ClientIdFormat::Alnum {
                    max_len: 32,
                    charset: Charset::Alphanumeric,
                },
                cid_echoed_on_events: true,
                nonce_scope: NonceScope::PerAccountMonotonic,
                ordering_key: OrderingKey::VenueSeq,
                snapshot_source: SnapshotSource::Trustworthy,
                // One answer holds the open orders and the positions, in frames or from one
                // REST request (`<base>/resync`): one read of the account.
                snapshot_reads: SnapshotReads::OneInstant,
                // The toy answers its resync from its own state, in frames or one request: it never lags.
                snapshot_lag_bound: Duration::ZERO,
                // A resync asked mid-epoch, after the connection's first `ResyncEnd`: each call
                // of `ask_resync` and `ask_rest_resync` (`session.rs`) replaces the resync it
                // holds, and a frame answer for another watermark is refused, so no earlier
                // call's answer is taken for a later one. Over REST such a read that fails or
                // comes back with another status pushes `ResyncFailed` and asks no retry
                // (decision 0171 item 2).
                resync_on_demand: Support::Native,
                events_echo_flags: true,
                sign_cost_hint_us: 0,
            },
            fills: FillCaps {
                source: FillSource::Native,
                liquidity_flag: true,
                realized_pnl: true,
                realized_funding: true,
                fee_sign: VenueFeeSign::PositiveIsCost,
                fee_asset_reported: true,
                fill_id: fill_ids == FillIds::Venue,
                replays_fills_on_reconnect: true,
            },
            // The stub closes no connection on a schedule (decision 0160).
            max_conn_lifetime: None,
        }),
        matching: MatchingCaps {
            speed_bump: None,
            stp_scope: StpScope::Account,
        },
        md: MdCaps {
            encoding: Encoding::Text,
            touch_sources: Vec::new(),
            books: vec![book_caps("book", false), book_caps("rpi_book", true)],
            // Every trade names its aggressor and its numeric trade id (`feeds.rs`).
            trades: TradeCaps {
                source: FeedSource::Stream,
                aggressor: true,
                trade_id: true,
            },
            // Every funding rate states its interval and the next funding time.
            funding: FundingCaps {
                source: FeedSource::Stream,
                interval_reported: true,
                next_time_reported: true,
            },
            // Volume and open interest only over REST, polled on an endpoint of their own
            // (`stats.rs`; record 0014 item 9).
            stats: FeedSource::Poll,
            mark: FeedSource::Stream,
            index: FeedSource::Stream,
            // The toy reports no trading status: its market data carries none (decision 0130).
            status: FeedSource::None,
            ts_precision: Duration::from_nanos(1),
            topology: ConnTopology::Shared {
                max_subscriptions: None,
            },
            max_conn_lifetime: None,
        },
        // One account budget counts every request the codecs write (decision 0018), market
        // data's subscriptions and anchors included (Codex r4216139636).
        limits: vec![RateLimit {
            scope: LimitScope::Account,
            ops: TagSet::of(&[
                OpKind::Place,
                OpKind::Amend,
                OpKind::Cancel,
                OpKind::CancelAll,
                OpKind::Query,
                OpKind::Subscribe,
                OpKind::Rest,
                OpKind::Control,
            ]),
            per: Duration::from_secs(1),
            units: 50,
        }],
        exec_limits: None,
        readiness_ceiling: Readiness::Record,
    }
}

/// One of the toy's book channels: realtime, sequenced plus one, unwindowed; `anchored` is
/// [`ANCHORED_BOOK`], which also shows RPI liquidity.
fn book_caps(channel: &'static str, anchored: bool) -> BookCaps {
    let channels: &[Channel] = match anchored {
        true => &[Channel::Public, Channel::Rpi],
        false => &[Channel::Public],
    };
    BookCaps {
        channel,
        max_depth: 50,
        cadence: Cadence::Realtime,
        continuity: Continuity::PlusOne,
        windowed: false,
        rest_anchor: anchored,
        includes_channels: TagSet::of(channels),
        queue_model: QueueModelQuality::BracketOnly,
    }
}

/// Runs `f` in the decode scope the core lends for the toy's caps and namespace.
pub fn with_scope<R>(f: impl for<'s> FnOnce(&'s DecodeScope<'s>) -> R) -> R {
    with_scope_for(FillIds::Venue, f)
}

/// Runs `f` in the decode scope the core lends for the toy declared with `fill_ids`.
pub fn with_scope_for<R>(fill_ids: FillIds, f: impl for<'s> FnOnce(&'s DecodeScope<'s>) -> R) -> R {
    dispatch(&caps_for(fill_ids), OWN_NS, f)
}

/// The toy's instrument specs.
pub fn specs() -> SpecTable {
    let mut table = SpecTable::new();
    for (id, symbol) in [(INST_A, SYMBOL_A), (INST_B, SYMBOL_B)] {
        table.insert(spec(id, symbol));
    }
    table
}

fn spec(id: InstrumentId, symbol: &str) -> InstrumentSpec {
    let usdc = AssetSym::new("USDC").expect("a valid asset symbol");
    let venue_symbol = with_scope(|scope| scope.venue_symbol(symbol));
    InstrumentSpec {
        id,
        venue: VenueId::new(9),
        venue_symbol: venue_symbol.expect("a valid venue symbol"),
        native_id: None,
        underlying: UnderlyingId::new(id.get()),
        kind: InstrumentKind::Perpetual,
        price_grid: PriceGrid::fixed(Decimal::new(5, 1)).expect("a positive tick"),
        quote_grid: None,
        size_step: SizeStep::new(Decimal::new(1, 3)).expect("a positive step"),
        min_size: Lots::new(1).expect("a count"),
        min_notional: None,
        max_order_size: None,
        position_limit: None,
        price_band: None,
        max_open_orders: None,
        multiplier: Decimal::ONE,
        quote_ccy: usdc,
        settle_ccy: usdc,
        funding: FundingSpec::Unknown,
        public_fees: None,
        status: TradingStatus::Trading,
        sessions: None,
        signing: None,
        order_shapes: None,
        version: 1,
        fetched_at: WallNs(0),
    }
}

/// A charge's weight: the number of items a batch carries.
fn weight(items: usize) -> Option<NonZeroU32> {
    u32::try_from(items).ok().and_then(NonZeroU32::new)
}
