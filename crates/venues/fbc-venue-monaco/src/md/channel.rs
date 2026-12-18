//! Monaco's market-data channels and how a subscription maps onto them (Monaco's WebSocket API
//! page, <https://docs.0xmonaco.com/reference/websockets.md>, Subscribing, and its market-data
//! channel reference, <https://docs.0xmonaco.com/reference/details/ws-market.md>).
//!
//! A market is named by its trading pair's UUID, the native id discovery keeps, and a perpetual's
//! mode is `MARGIN`: `depth:{id}:MARGIN`, `bbo:{id}:MARGIN`, `trades:{id}`, `market_stats:{id}`
//! and `instrument:{id}`. The codec writes the UUID in lowercase, the form live frames carry, so
//! the channel a snapshot or an error echoes "exactly as you sent it" reads the same as a live
//! frame's.

use fbc_core::{Feed, InstrumentSpec, Subscription, VenueError, VenueNativeId};

use crate::{BOOK_DEPTH, TOUCH_BBO};

/// The perpetual's trading mode, which `depth` and `bbo` name.
pub(crate) const MODE: &str = "MARGIN";

/// One of the channels the codec subscribes.
#[derive(Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Debug)]
pub(crate) enum Kind {
    Depth,
    Bbo,
    Trades,
    MarketStats,
    Instrument,
}

/// The channels every instrument with a subscription holds, for its trading status.
pub(crate) const STATUS_CHANNELS: [Kind; 2] = [Kind::MarketStats, Kind::Instrument];

impl Kind {
    /// Its name for the market whose UUID is `uuid`.
    pub(crate) fn name(self, uuid: &str) -> String {
        match self {
            Kind::Depth => format!("depth:{uuid}:{MODE}"),
            Kind::Bbo => format!("bbo:{uuid}:{MODE}"),
            Kind::Trades => format!("trades:{uuid}"),
            Kind::MarketStats => format!("market_stats:{uuid}"),
            Kind::Instrument => format!("instrument:{uuid}"),
        }
    }

    /// The channel that carries `feed`, or `None` for a feed the codec does not decode.
    pub(crate) fn of(feed: Feed) -> Option<Kind> {
        match feed {
            Feed::Book(BOOK_DEPTH) => Some(Kind::Depth),
            Feed::Touch(TOUCH_BBO) => Some(Kind::Bbo),
            Feed::Trades => Some(Kind::Trades),
            Feed::Mark | Feed::Index | Feed::Funding | Feed::Stats => Some(Kind::MarketStats),
            Feed::Book(_) | Feed::Touch(_) => None,
        }
    }

    /// The feeds it carries.
    pub(crate) fn feeds(self) -> &'static [Feed] {
        match self {
            Kind::Depth => &[Feed::Book(BOOK_DEPTH)],
            Kind::Bbo => &[Feed::Touch(TOUCH_BBO)],
            Kind::Trades => &[Feed::Trades],
            Kind::MarketStats => &[Feed::Mark, Feed::Index, Feed::Funding, Feed::Stats],
            Kind::Instrument => &[],
        }
    }

    /// Whether it carries a trading status.
    pub(crate) fn reads_status(self) -> bool {
        STATUS_CHANNELS.contains(&self)
    }
}

/// `channel` read: its kind and its market's UUID in lowercase. `None` for a channel the codec
/// never subscribes: another kind, a mode other than `MARGIN` (`*` among them) or a market that
/// is no UUID (`trades:*` among them).
pub(crate) fn parse(channel: &str) -> Option<(Kind, String)> {
    let mut parts = channel.split(':');
    let kind = match parts.next()? {
        "depth" => Kind::Depth,
        "bbo" => Kind::Bbo,
        "trades" => Kind::Trades,
        "market_stats" => Kind::MarketStats,
        "instrument" => Kind::Instrument,
        _ => return None,
    };
    let uuid = canonical_uuid(parts.next()?)?;
    let moded = matches!(kind, Kind::Depth | Kind::Bbo);
    match (moded, parts.next()) {
        (true, Some(MODE)) | (false, None) => {}
        _ => return None,
    }
    parts.next().is_none().then_some((kind, uuid))
}

/// `s` in lowercase when it is a UUID in its 8-4-4-4-12 hexadecimal form.
pub(crate) fn canonical_uuid(s: &str) -> Option<String> {
    let groups: Vec<&str> = s.split('-').collect();
    let shape = [8, 4, 4, 4, 12];
    let ok = groups.len() == shape.len()
        && groups
            .iter()
            .zip(shape)
            .all(|(g, n)| g.len() == n && g.bytes().all(|b| b.is_ascii_hexdigit()));
    ok.then(|| s.to_ascii_lowercase())
}

/// What `sub` subscribes: its channel, and its market's UUID from `spec`, or why it cannot be.
pub(crate) fn check(
    spec: Option<&InstrumentSpec>,
    sub: Subscription,
) -> Result<(Kind, String), VenueError> {
    let kind = Kind::of(sub.feed).ok_or(VenueError::UnsupportedFeed(sub))?;
    let unknown = VenueError::UnknownInstrument(sub.inst);
    let spec = spec.ok_or(unknown)?;
    // The pair's UUID, which discovery keeps as the native id: without it the venue cannot be
    // asked for the market.
    let uuid = match &spec.native_id {
        Some(VenueNativeId::Text(id)) => canonical_uuid(id).ok_or(unknown)?,
        _ => return Err(unknown),
    };
    Ok((kind, uuid))
}

#[cfg(test)]
mod tests {
    use super::*;

    const ID: &str = "5f0e0000-0000-4000-8000-000000000001";

    #[test]
    fn every_kind_names_and_reads_back_its_channel() {
        for kind in [
            Kind::Depth,
            Kind::Bbo,
            Kind::Trades,
            Kind::MarketStats,
            Kind::Instrument,
        ] {
            assert_eq!(
                parse(&kind.name(ID)),
                Some((kind, ID.to_owned())),
                "{kind:?}"
            );
        }
        assert_eq!(Kind::Depth.name(ID), format!("depth:{ID}:MARGIN"));
        assert_eq!(Kind::Trades.name(ID), format!("trades:{ID}"));
    }

    #[test]
    fn a_channel_the_codec_never_subscribes_is_not_read() {
        let upper = ID.to_ascii_uppercase();
        assert_eq!(
            parse(&format!("depth:{upper}:MARGIN")),
            Some((Kind::Depth, ID.to_owned()))
        );
        for bad in [
            format!("depth:{ID}"),
            format!("depth:{ID}:SPOT"),
            format!("depth:{ID}:*"),
            format!("depth:{ID}:MARGIN:x"),
            format!("trades:{ID}:MARGIN"),
            "trades:*".to_owned(),
            "market_stats".to_owned(),
            format!("ohlcv:{ID}"),
            "BTC/USDC".to_owned(),
            String::new(),
        ] {
            assert_eq!(parse(&bad), None, "{bad}");
        }
    }

    #[test]
    fn only_the_uuid_form_is_canonical() {
        assert_eq!(canonical_uuid(ID).as_deref(), Some(ID));
        for bad in [
            "5f0e0000-0000-4000-8000-00000000000",
            "5f0e0000-0000-4000-8000-0000000000001",
            "5f0e0000-0000-4000-8000000000000001",
            "5f0e000g-0000-4000-8000-000000000001",
            "",
        ] {
            assert_eq!(canonical_uuid(bad), None, "{bad}");
        }
    }

    #[test]
    fn each_feed_maps_onto_its_channel() {
        assert_eq!(Kind::of(Feed::Book(BOOK_DEPTH)), Some(Kind::Depth));
        assert_eq!(Kind::of(Feed::Book(fbc_core::BookId(1))), None);
        assert_eq!(Kind::of(Feed::Touch(fbc_core::TouchSourceId(1))), None);
        for kind in [Kind::Depth, Kind::Bbo, Kind::Trades, Kind::MarketStats] {
            for feed in kind.feeds() {
                assert_eq!(Kind::of(*feed), Some(kind));
            }
        }
        assert!(Kind::Instrument.feeds().is_empty());
        assert!(Kind::MarketStats.reads_status() && Kind::Instrument.reads_status());
        assert!(!Kind::Depth.reads_status());
    }
}
