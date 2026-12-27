//! One stream of one market, from the request for it to its end: which of the four streams it is
//! ([`Kind`]), what was asked of GRVT and answered ([`Wire`]), and the sequence its frames are held
//! to ([`Line::step`]).
//!
//! Its sources are GRVT's overview, <https://api-docs.grvt.io/> ([API]), and its market-data
//! streams, <https://api-docs.grvt.io/market_data_streams/> ([STREAMS]), each read 2026-12-26.
//!
//! GRVT was seen that day to answer requests out of the order they were sent in, so a request to
//! end a stream and one to start it again are never both unanswered: the second goes only once the
//! first is answered. Each request names one selector, since a refusal names the request by its id
//! and nothing else.

use fbc_core::{ExchNs, Feed, InstrumentSpec, Subscription, TimerTag, VenueError};

use crate::{BOOK_DELTA, TOUCH_MINI};

/// One of the streams the codec subscribes.
#[derive(Copy, Clone, Eq, PartialEq, Ord, PartialOrd, Hash, Debug)]
pub(crate) enum Kind {
    /// `v1.book.d`: every level, then those that changed.
    Book,
    /// `v1.mini.d`: the touch.
    Mini,
    /// `v1.trade`.
    Trade,
    /// `v1.ticker.d`: mark, index, funding, volume, open interest and the trading status.
    Ticker,
}

impl Kind {
    /// The stream's name.
    pub(crate) fn stream(self) -> &'static str {
        match self {
            Kind::Book => "v1.book.d",
            Kind::Mini => "v1.mini.d",
            Kind::Trade => "v1.trade",
            Kind::Ticker => "v1.ticker.d",
        }
    }

    /// The part of its selector after the instrument: the fastest rate [STREAMS] offers in
    /// milliseconds, 0 being "raw", or for trades the fewest past trades it can send first. The
    /// book's is its rate alone, since a delta book has one depth, every level.
    pub(crate) fn secondary(self) -> &'static str {
        match self {
            Kind::Book | Kind::Trade => "50",
            Kind::Mini => "0",
            Kind::Ticker => "100",
        }
    }

    /// The stream named `stream`, or `None` for one the codec never subscribes.
    pub(crate) fn named(stream: &str) -> Option<Kind> {
        [Kind::Book, Kind::Mini, Kind::Trade, Kind::Ticker]
            .into_iter()
            .find(|k| k.stream() == stream)
    }

    /// Its selector for the market GRVT names `symbol`.
    pub(crate) fn selector(self, symbol: &str) -> String {
        format!("{symbol}@{}", self.secondary())
    }

    /// The stream that carries `feed`, or `None` for a feed the codec does not decode.
    pub(crate) fn of(feed: Feed) -> Option<Kind> {
        match feed {
            Feed::Book(BOOK_DELTA) => Some(Kind::Book),
            Feed::Touch(TOUCH_MINI) => Some(Kind::Mini),
            Feed::Trades => Some(Kind::Trade),
            Feed::Mark | Feed::Index | Feed::Funding | Feed::Stats => Some(Kind::Ticker),
            Feed::Book(_) | Feed::Touch(_) => None,
        }
    }

    /// The feeds it carries.
    pub(crate) fn feeds(self) -> &'static [Feed] {
        match self {
            Kind::Book => &[Feed::Book(BOOK_DELTA)],
            Kind::Mini => &[Feed::Touch(TOUCH_MINI)],
            Kind::Trade => &[Feed::Trades],
            Kind::Ticker => &[Feed::Mark, Feed::Index, Feed::Funding, Feed::Stats],
        }
    }
}

/// What `sub` subscribes: its stream, and its market's name from `spec`; or why it cannot be.
pub(crate) fn check(
    spec: Option<&InstrumentSpec>,
    sub: Subscription,
) -> Result<(Kind, &str), VenueError> {
    let kind = Kind::of(sub.feed).ok_or(VenueError::UnsupportedFeed(sub))?;
    let spec = spec.ok_or(VenueError::UnknownInstrument(sub.inst))?;
    Ok((kind, spec.venue_symbol.as_wire()))
}

/// Where a stream stands with GRVT.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub(crate) enum Wire {
    /// Not subscribed, and nothing asked.
    Idle,
    /// Asked for, under this request id.
    Asked(u32),
    /// Subscribed: GRVT answered so.
    Open,
    /// Its end asked for, under this request id.
    Ending(u32),
}

/// What a frame is to the stream's sequence.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub(crate) enum Step {
    /// Sequence 0: a snapshot, or a past trade.
    Snapshot,
    /// A snapshot older than what the stream already gave: one sent twice.
    Old,
    /// The next one.
    Next(u64),
    /// The one held, sent twice.
    Repeat,
    /// One or more were lost before it, or it has no snapshot to apply to.
    Lost,
}

/// One stream of one market.
#[derive(Copy, Clone, Eq, PartialEq, Debug)]
pub(crate) struct Line {
    pub(crate) wire: Wire,
    /// Whether a subscription of the consumer's needs it.
    pub(crate) wanted: bool,
    /// Whether it was found broken, and is to be ended and asked for again.
    pub(crate) renew: bool,
    /// Whether it was asked for again and has sent no snapshot since: a wait that ends then is not
    /// met by asking once more.
    pub(crate) rebuilding: bool,
    /// Whether nothing more is asked of GRVT for it until its wait ends: it failed, or was found
    /// broken again while it was being rebuilt.
    pub(crate) paused: bool,
    /// The wait running for it, from its request until its snapshot.
    pub(crate) wait: Option<TimerTag>,
    /// The sequence last taken: before any change, the one ahead of the first GRVT said to expect.
    pub(crate) held: u64,
    /// Whether this subscription's snapshot was taken.
    pub(crate) based: bool,
    /// The latest event time taken.
    pub(crate) latest: Option<ExchNs>,
}

impl Line {
    pub(crate) fn new() -> Line {
        Line {
            wire: Wire::Idle,
            wanted: false,
            renew: false,
            rebuilding: false,
            paused: false,
            wait: None,
            held: 0,
            based: false,
            latest: None,
        }
    }

    /// Whether its frames are read: subscribed, and still wanted as it stands.
    pub(crate) fn reading(&self) -> bool {
        self.wire == Wire::Open && self.wanted && !self.renew
    }

    /// GRVT answered the subscription, its first change to be numbered `first`.
    pub(crate) fn opened(&mut self, first: u64) {
        self.wire = Wire::Open;
        self.held = first.saturating_sub(1);
        self.based = false;
        self.latest = None;
    }

    /// It sent what a wait is for: its snapshot, or for trades what its answer announced.
    pub(crate) fn settled(&mut self) {
        self.rebuilding = false;
        self.wait = None;
    }

    /// GRVT failed the subscription: it is asked for again only when its wait ends.
    pub(crate) fn failed(&mut self) {
        self.wire = Wire::Idle;
        self.paused = true;
    }

    /// It is to be ended and asked for again, at once and within a wait of its own. One already
    /// asked for again is left until the wait it runs under ends.
    pub(crate) fn broken(&mut self) {
        self.renew = true;
        self.paused = self.rebuilding;
        if !self.rebuilding {
            self.rebuilding = true;
            self.wait = None;
        }
    }

    /// Judges a frame of `kind` by its sequence `seq`, the one before it `prev`, and its time.
    /// [API]: a snapshot's is 0, each change's one more than the last, one sent twice is to be
    /// ignored, and any other step means frames were lost. A change must also name the last one as
    /// the one before it ([STREAMS] `prev_sequence_number`). Changes nothing.
    pub(crate) fn step(&self, kind: Kind, seq: u64, prev: u64, at: ExchNs) -> Step {
        if seq == 0 {
            // A past trade is never taken, so there is nothing for it to be older than.
            let old = kind != Kind::Trade && self.latest.is_some_and(|latest| at < latest);
            return if old { Step::Old } else { Step::Snapshot };
        }
        match seq {
            _ if seq == self.held => Step::Repeat,
            _ if prev != self.held || self.held.checked_add(1) != Some(seq) => Step::Lost,
            // The snapshot was missed, or is late and may not hold this change.
            _ if kind != Kind::Trade && !self.based => Step::Lost,
            _ => Step::Next(seq),
        }
    }

    /// Takes a frame [`Line::step`] called the next or a snapshot.
    pub(crate) fn take(&mut self, step: Step, at: ExchNs) {
        match step {
            Step::Snapshot => {
                self.based = true;
                self.settled();
            }
            // A change follows its snapshot, so only a trade can be what ends a wait here.
            Step::Next(seq) => {
                self.held = seq;
                self.settled();
            }
            Step::Old | Step::Repeat | Step::Lost => return,
        }
        self.latest = Some(at);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_feed_maps_onto_the_stream_that_lists_it() {
        for kind in [Kind::Book, Kind::Mini, Kind::Trade, Kind::Ticker] {
            assert_eq!(Kind::named(kind.stream()), Some(kind));
            for feed in kind.feeds() {
                assert_eq!(Kind::of(*feed), Some(kind));
            }
        }
        assert_eq!(Kind::named("v1.book.s"), None);
        assert_eq!(Kind::of(Feed::Book(fbc_core::BookId(1))), None);
        assert_eq!(Kind::of(Feed::Touch(fbc_core::TouchSourceId(1))), None);
        assert_eq!(Kind::Book.selector("BTC_USDT_Perp"), "BTC_USDT_Perp@50");
        assert_eq!(Kind::Mini.selector("BTC_USDT_Perp"), "BTC_USDT_Perp@0");
    }

    #[test]
    fn a_frame_is_judged_by_the_sequence_held() {
        let mut line = Line::new();
        line.opened(11);
        let at = ExchNs(5);
        // A change ahead of the snapshot shows that one was missed.
        assert_eq!(line.step(Kind::Book, 11, 10, at), Step::Lost);
        assert_eq!(line.step(Kind::Book, 0, 0, at), Step::Snapshot);
        line.take(Step::Snapshot, at);
        assert_eq!(line.step(Kind::Book, 11, 10, at), Step::Next(11));
        line.take(Step::Next(11), ExchNs(7));
        assert_eq!(line.step(Kind::Book, 11, 10, at), Step::Repeat);
        // One missing, one gone back, and one that names the last yet is numbered before it.
        assert_eq!(line.step(Kind::Book, 13, 12, at), Step::Lost);
        assert_eq!(line.step(Kind::Book, 10, 9, at), Step::Lost);
        assert_eq!(line.step(Kind::Book, 3, 11, at), Step::Lost);
        // A snapshot from before the last change is one sent twice; one no older is taken.
        assert_eq!(line.step(Kind::Book, 0, 0, ExchNs(6)), Step::Old);
        assert_eq!(line.step(Kind::Book, 0, 0, ExchNs(7)), Step::Snapshot);
    }

    #[test]
    fn a_trade_needs_no_snapshot() {
        let mut line = Line::new();
        line.opened(1);
        assert_eq!(line.step(Kind::Trade, 1, 0, ExchNs(1)), Step::Next(1));
        line.take(Step::Next(1), ExchNs(9));
        assert_eq!(line.step(Kind::Trade, 0, 0, ExchNs(1)), Step::Snapshot);
    }
}
