//! What a venue's market-data codec counted, made visible.
//!
//! What a codec counts (a frame it passed over, one it found wrong, a resubscribe of its own)
//! reaches a consumer only through the concrete codec (decision 0129, item 10), while the runtime
//! holds each codec as a `Box<dyn MdCodec>`. So md_watch hands the runtime a [`Counting`], the
//! venue's own factory in every call but `md_codec`, whose socket codec copies its counts into a
//! [`Tally`] md_watch reads after each call.

use std::collections::BTreeSet;
use std::marker::PhantomData;
use std::sync::{Arc, Mutex, MutexGuard};

use fbc_core::{
    AccountSummary, AssetKey, ConfigError, DecodeError, DecodeScope, Effects, EndpointPlan,
    ExecCodec, ExecEndpoint, FieldSpec, HttpFailure, HttpPlan, HttpResponse, HttpTag, Inbound,
    InboundSpans, InstrumentSpecDraft, Keepalive, MdCodec, MdSink, MdTransport, MonoNs, RawFrame,
    Secrets, SpecTable, StreamId, Subscription, SymbolError, TimerTag, VenueCaps, VenueConfig,
    VenueError, VenueFactory, WallNs,
};

/// A market-data codec that counts, and the venue it is of.
pub trait Counts: MdCodec + Sized + 'static {
    /// The venue's own factory.
    const VENUE: &'static dyn VenueFactory;

    /// The codec the venue builds for a socket.
    fn build(stream: StreamId, cfg: &VenueConfig) -> Self;

    /// Every counter by its name, in the codec's order, zeros included.
    fn counters(&self) -> Vec<(&'static str, u64)>;
}

/// Counters by name, only those that are not zero.
pub type Counters = Vec<(&'static str, u64)>;

/// The counts of the current connection's codec, as its last call left them; set back to
/// none when md_watch prints them at the connection's end ([`Tally::take`]), and by the next
/// connection's codec.
#[derive(Clone, Default)]
pub struct Tally(Arc<Mutex<Counters>>);

impl Tally {
    fn lock(&self) -> MutexGuard<'_, Counters> {
        // A poisoned lock still holds a usable count: nothing panics while holding it.
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// The counts now.
    pub fn get(&self) -> Counters {
        self.lock().clone()
    }

    /// The counts now, leaving none.
    pub fn take(&self) -> Counters {
        std::mem::take(&mut *self.lock())
    }

    /// Sets the counts, those at zero left out: the current codec's, after each of its calls.
    pub fn set(&self, counters: impl IntoIterator<Item = (&'static str, u64)>) {
        *self.lock() = counters.into_iter().filter(|(_, n)| *n > 0).collect();
    }
}

/// `<counter> <n> ...`, or `none`.
pub fn text(counters: &[(&'static str, u64)]) -> String {
    if counters.is_empty() {
        return "none".to_owned();
    }
    let parts: Vec<String> = counters
        .iter()
        .map(|(name, n)| format!("{name} {n}"))
        .collect();
    parts.join(" ")
}

/// Whether `now` holds a counter `shown` does not: a kind of thing the codec had not counted
/// before on this connection.
pub fn newly_counted(shown: &[(&'static str, u64)], now: &[(&'static str, u64)]) -> bool {
    now.iter()
        .any(|(name, _)| !shown.iter().any(|(before, _)| before == name))
}

/// The venue of the codec `C`, its socket codecs' counts kept in a [`Tally`].
pub struct Counting<C> {
    pub tally: Tally,
    codec: PhantomData<fn() -> C>,
}

impl<C: Counts> Counting<C> {
    /// A factory the runtime can hold, which takes a `'static` one: leaked, once per run.
    pub fn leaked() -> &'static Counting<C> {
        Box::leak(Box::new(Counting {
            tally: Tally::default(),
            codec: PhantomData,
        }))
    }
}

impl<C: Counts> VenueFactory for Counting<C> {
    fn id(&self) -> &'static str {
        C::VENUE.id()
    }

    fn config_schema(&self) -> &'static [FieldSpec] {
        C::VENUE.config_schema()
    }

    fn caps(&self, cfg: &VenueConfig) -> Result<VenueCaps, ConfigError> {
        C::VENUE.caps(cfg)
    }

    fn parse_fbc_common_symbol(&self, s: &str) -> Result<AssetKey, SymbolError> {
        C::VENUE.parse_fbc_common_symbol(s)
    }

    fn discover(
        &self,
        cfg: &VenueConfig,
    ) -> Result<HttpPlan<Vec<InstrumentSpecDraft>>, VenueError> {
        C::VENUE.discover(cfg)
    }

    fn plan_md(
        &self,
        cfg: &VenueConfig,
        specs: &SpecTable,
        subs: &BTreeSet<Subscription>,
    ) -> Result<Vec<EndpointPlan>, VenueError> {
        C::VENUE.plan_md(cfg, specs, subs)
    }

    /// The venue's codec, as the venue builds it for a poll endpoint, and for a socket with its
    /// counts copied out after every call; a new connection's socket codec starts the tally from
    /// none.
    fn md_codec(&self, cfg: &VenueConfig, ep: &EndpointPlan) -> Box<dyn MdCodec> {
        if let MdTransport::Poll { .. } = ep.transport {
            return C::VENUE.md_codec(cfg, ep);
        }
        self.tally.take();
        Box::new(Counted {
            inner: C::build(ep.stream, cfg),
            tally: self.tally.clone(),
            refused_frames: 0,
        })
    }

    fn plan_exec(&self, cfg: &VenueConfig) -> Result<Vec<ExecEndpoint>, VenueError> {
        C::VENUE.plan_exec(cfg)
    }

    fn exec_codec(
        &self,
        cfg: &VenueConfig,
        creds: Secrets,
    ) -> Option<Result<Box<dyn ExecCodec>, VenueError>> {
        C::VENUE.exec_codec(cfg, creds)
    }

    fn test_connection(
        &self,
        cfg: &VenueConfig,
        creds: Secrets,
    ) -> Option<Result<HttpPlan<AccountSummary>, VenueError>> {
        C::VENUE.test_connection(cfg, creds)
    }
}

/// A codec whose counts are copied into its [`Tally`] after each call, and beside them, as
/// `refused_frames`, the frames it refused, which the runtime counts and hands nobody.
struct Counted<C> {
    inner: C,
    tally: Tally,
    refused_frames: u64,
}

impl<C: Counts> Counted<C> {
    fn copied<R>(&mut self, call: impl FnOnce(&mut C) -> R) -> R {
        let r = call(&mut self.inner);
        let refused = ("refused_frames", self.refused_frames);
        self.tally
            .set(self.inner.counters().into_iter().chain([refused]));
        r
    }
}

impl<C: Counts> MdCodec for Counted<C> {
    fn on_open(&mut self, fx: &mut Effects) {
        self.copied(|c| c.on_open(fx));
    }

    fn subscribe(
        &mut self,
        add: &[Subscription],
        remove: &[Subscription],
        specs: &SpecTable,
        fx: &mut Effects,
    ) -> Result<(), VenueError> {
        self.copied(|c| c.subscribe(add, remove, specs, fx))
    }

    fn on_frame(
        &mut self,
        f: RawFrame<'_>,
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
        sink: &mut dyn MdSink,
        fx: &mut Effects,
    ) -> Result<(), DecodeError> {
        let decoded = self.inner.on_frame(f, scope, specs, sink, fx);
        self.refused_frames += u64::from(decoded.is_err());
        self.copied(|_| decoded)
    }

    fn on_http(
        &mut self,
        tag: HttpTag,
        resp: Result<HttpResponse<'_>, HttpFailure>,
        scope: &DecodeScope<'_>,
        specs: &SpecTable,
        sink: &mut dyn MdSink,
        fx: &mut Effects,
    ) -> Result<(), DecodeError> {
        self.copied(|c| c.on_http(tag, resp, scope, specs, sink, fx))
    }

    fn on_timer(
        &mut self,
        tag: TimerTag,
        now: MonoNs,
        wall: WallNs,
        sink: &mut dyn MdSink,
        fx: &mut Effects,
    ) {
        self.copied(|c| c.on_timer(tag, now, wall, sink, fx));
    }

    fn keepalive(&self) -> Option<Keepalive> {
        self.inner.keepalive()
    }

    fn redact_inbound(&self, input: Inbound<'_>) -> InboundSpans {
        self.inner.redact_inbound(input)
    }
}
