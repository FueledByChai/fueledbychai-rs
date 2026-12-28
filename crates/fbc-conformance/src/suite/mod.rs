//! The named conformance suite (design §6, BT-502): the checks every venue adapter is held to,
//! run from the adapter crate's `tests/conformance.rs` through [`suite!`](crate::suite!), each
//! named check one test.
//!
//! ```ignore
//! fn assumed() -> fbc_conformance::suite::Setup { /* the spec table, configuration and
//!                                                    synthetic credentials the fixtures assume */ }
//!
//! fbc_conformance::suite! {
//!     factory: MyVenueFactory,
//!     fixtures: "../../fixtures/my-venue/conformance",
//!     setup: assumed,
//! }
//! ```
//!
//! Each check is also a public function taking a [`Subject`], so a test can run one check
//! against a venue built to break it and read the [`Failure`] it gives, which names every
//! [`Breach`] by the capability it breaks. A check passes ([`Verdict::Passed`], listing what it
//! probed) or fails; it is skipped ([`Verdict::Skipped`], saying why) only where the venue's
//! caps leave it nothing to check, and the test it becomes prints why.
//!
//! # The fixture directory
//!
//! `fixtures` is a directory, relative to the adapter crate's manifest, that must exist. A
//! check that reads recorded data reads it from a subdirectory named after the check
//! (`<fixtures>/<check>/`), which that check's documentation describes:
//!
//! - `signing_golden/`: one `<name>.golden` file per [`Golden`] command the [`Setup`] lists,
//!   holding the exact bytes of the frame it encodes to, or the one HTTP request in the form
//!   that check documents (decision 0189), and a `SYNTHETIC` file saying where
//!   the credentials and values come from (decision 0009: golden signing vectors live in a
//!   directory marked synthetic). The commands themselves are typed Rust values in the
//!   [`Setup`], as fault scripts are (decision 0025).
//! - `legacy_symbols/tickers.txt`: the Java-era ticker values, one per line; blank lines and
//!   lines starting with `#` are ignored.
//! - `fee_sign/`, `liquidity_reported/` and `position_signed/`: the case files their checks
//!   read, each a `<case>.frames` file of frames the venue sends (the format is
//!   [`frames`]'s): `fee_sign/rebate.frames` and `fee_sign/paid.frames`,
//!   `liquidity_reported/maker.frames` and `liquidity_reported/taker.frames`,
//!   `position_signed/long.frames` and `position_signed/short.frames`.
//! - `decoder_deterministic/`: optional, more `<case>.frames` files for
//!   [`decoder_deterministic`], which also decodes every case of the three directories above.
//! - `ids_roundtrip/java_era.txt`: client ids another system sent the venue (the Java
//!   brokers' ids, for a venue the Java stack traded), one per line; blank lines and lines
//!   starting with `#` are ignored.
//! - `restart_cid/resting.frames`: a case of what the venue shows a restarted process: a
//!   resync's answer (its frames, or for a venue that resyncs over REST its `http` lines) with
//!   orders of ours resting, their client ids the suite's first [`MINTED_BEFORE`] ids in its
//!   namespace, the newest among them ([`restart_cid`]).
//! - `reject_coverage/table.txt`: the venue's reject codes, one per line, each followed by the
//!   `RejectKind` it maps to as the kind's `Debug` spells it ([`reject_coverage`]).
//! - `continuity/`, `no_exch_ts_synthesized/` and `book_channels/`: one market-data case per
//!   book channel the suite drives, `<channel>.frames`, its frames tagged with what the fixture
//!   knows of them, and for a channel anchored on REST its anchors' answers in `http` lines (the
//!   format is [`book_cases`]'s); and, for a venue whose market data is binary,
//!   `continuity/longer_block/<channel>.frames`, frames whose binary block is longer than
//!   expected.
//!
//! [`caps_truthful`], [`commands_selfcontained`], [`encode_deterministic`], [`price_grid`] and
//! [`subscriptions_idempotent`] read no file: they need only the factory and the [`Setup`] the
//! `setup` function gives, called afresh wherever a check builds a codec. Nor do the
//! order-entry checks, [`amend_ack`], [`mixed_batch`], [`unknown_on_timeout`],
//! [`resync_after_reconnect`] and [`two_phase_ack`]: they run fbc-runtime's order-entry session
//! against the [`StubServer`](crate::StubServer), which answers as the setup's
//! [`OrderEntryStub`] says. [`reject_coverage`] does too, refusing a placement under each code
//! its table lists.
//!
//! # A codec built fresh, and the bootstrap
//!
//! Wherever a check builds an order-entry codec from the factory ("a freshly built codec" in
//! the checks' documentation), the suite first takes it through the setup's [`Bootstrap`], when
//! it has one (FBC-648o): a venue whose codec refuses every command until its session has
//! authenticated on the connection (Paradex's answers `NotSent(Disconnected)` until then)
//! states there the replies that bring it to its authenticated state. The codec is opened on
//! [`Setup::exec_stream`] at the suite's fixed encode time, then handed each reply in order: a
//! frame to [`on_frame`](fbc_core::ExecCodec::on_frame) on that stream, an HTTP response to
//! [`on_http`](fbc_core::ExecCodec::on_http) as the answer to an HTTP request the codec asked
//! for and no reply has answered yet (the one its tag names, or the earliest), each in the
//! decode scope the core lends for the venue's caps. After the opening and after each reply, a
//! zero-length timer the codec asked for is fired, at the same encode time, before the next
//! reply, as the runtime fires one: a codec builds there a request that needs an [`EncodeCtx`]
//! (the next round of a sign-in; decision 0190). What the codec pushes and asks for otherwise,
//! a longer timer included, is dropped: only the state it reaches matters. A reply the codec
//! refuses, an HTTP response with no such request to answer, an open or a reply after which the
//! codec reports its connection closed or asks for a reconnect (a refused login it decoded; Codex
//! r4226499484), and one after which it never stops asking for zero-length timers fail the check
//! naming `Setup.bootstrap` and the reply's position, never its bytes.
//! An authenticated session holds no order state, so a bootstrapped codec has still seen
//! nothing of any order. Without a bootstrap the codec is used as built, never opened.
//!
//! # The orders the checks build
//!
//! [`caps_truthful`], [`commands_selfcontained`], [`encode_deterministic`] and the order-entry
//! checks build their orders on the first instrument of the [`Setup`]'s spec table, at one price
//! and size inside its limits (Codex r4189398089): the valid price at or above tick 100 on its
//! grid and its `min_size` (one lot at least), the size raised until the order's notional
//! ([`InstrumentSpec::notional`](fbc_core::InstrumentSpec::notional)) reaches its
//! `min_notional`, never past its `max_order_size`, and the price raised, to the lowest valid
//! one at which the largest order reaches it, where no size within that does at that price. A
//! setup whose first instrument takes no such order fails those checks, naming
//! `InstrumentSpec.max_order_size` (below `min_size`) or `InstrumentSpec.min_notional` (reached
//! at no valid price), rather than send orders a codec may rightly refuse. [`amend_ack`] amends
//! that order inside the same limits (decision 0137, augmenting 0083): one valid price step
//! below, or above where its notional falls short of `min_notional` below, else to a larger size
//! within `max_order_size`, and is skipped where no amend the venue's `AmendCaps` allow fits,
//! naming each limit that ruled one out.
//!
//! [`price_grid`] sizes its own orders, at the many prices it quantizes on every instrument, the
//! same way price by price (FBC-7y5e): the prices around one of the grid's boundaries go at one
//! size, the least inside the instrument's limits at the lowest of them, so two of them encoded
//! alike are still one price sent twice. Where some price it quantizes takes no size inside the
//! limits, it fails naming `InstrumentSpec.max_order_size` or `InstrumentSpec.min_notional` of
//! that instrument, with the prices, and sends nothing on it.
//!
//! An amend, cancel, batch-cancel item or query that [`caps_truthful`],
//! [`commands_selfcontained`] or [`encode_deterministic`] builds names order `i` by our client
//! id, minted under the suite's own lease, or by the venue's id that [`Setup::venue_order_ids`]
//! gives for `i`, made in the venue's decode scope (decision 0004), or by both (FBC-6rfe). The
//! suite cannot know the shape a venue's ids take, and an encoder may hold them to it (QFEX's
//! cancels and queries take only a UUID's 8-4-4-4-12 hex form, Hibachi's signer only decimal
//! digits), so the setup writes them as the venue issues them; [`uuid_venue_order_id`] writes
//! UUIDs. A setup that gives two orders one id, or an id the core refuses (empty, or longer than
//! [`MAX_VENUE_ID_LEN`](fbc_core::MAX_VENUE_ID_LEN) bytes), fails those three checks naming
//! `Setup.venue_order_ids`. No other check reads them: [`price_grid`] only places, under our
//! client id, and an order-entry check that names an order by the venue's id names it by the id
//! the stub answered it with.
//!
//! # The order-entry checks
//!
//! The suite knows no venue's protocol, so a venue that declares order entry states, in
//! [`Setup::order_entry`], how its order entry answers: where its configuration points at the
//! stub, the HTTP routes it reads, the answer to each frame its session writes as an epoch opens
//! (authentication, the cancel-on-disconnect arm, a resync showing the account flat with nothing
//! resting), and its [`Replier`], the venue's answer to a request whose items are each answered
//! as an [`Answer`] says (decision 0083). Each check builds a fresh setup, so a replier keeping state starts
//! clean. The session runs on a paused clock the check moves itself, every order command built
//! and authorized by an fbc-oms registry armed on the first instrument, as a live consumer's are.
//!
//! A venue that takes its orders over HTTP (decision 0181) states how it answers them too
//! ([`Replier::over_http`]): which of the session's HTTP requests are the checks' commands and
//! which its dead-man refreshes, and the answer to each, an [`HttpAnswer`] (a response, or none,
//! withheld until the session gives up at its deadline, and frames sent on the session's socket
//! before it). The stub then answers each command over HTTP in the order the check plans, as it
//! would a frame carrying it, taking each before the check sends the next, and each refresh on
//! its own whenever the session sends one, its frames sent on the connection the stub took it
//! on; the frames the session writes after an epoch's opening are recorded and never answered
//! (decision 0188). The check moves the clock only once every HTTP exchange the stub accepted is
//! over, its request read and its response read by the session, but one whose answer is
//! withheld, and the session holds no request of its current epoch in flight (fbc-runtime's
//! `InFlight`) but those whose answer the stub withholds in that epoch, so no deadline passes
//! while a request or its answer is on its way. A request the setup's routes answer (a resync over
//! REST) takes no place in flight, so a delay before the stub accepts one is not seen. A wait
//! still unmet at the watchdog fails the check naming what the session holds and what the stub
//! has on its way. A venue whose protection is a dead-man timer (decision 0182) states the
//! consumer's settings for it ([`Replier::dead_man`]), which each check hands the session with
//! an authority for the first instrument, or, where its one timer covers the account (decision
//! 0196), for the account, with a lease the suite takes in a directory of its own. One that states
//! none fails each check saying so, and so does one stating no way its session refreshes the
//! timer; and so does any setup, a timer or none, stating both ways its session may carry its
//! requests. One refreshing in frames on its order-entry connection says what each frame
//! carries ([`Replier::in_frames`]; decision 0199): a command, a refresh, or neither, a read of
//! the codec's own. The stub answers a refresh, and past the opening a read, as it reads it, on
//! the connection it came on, whatever the check waits for, and counts none among the checks'
//! commands, which it answers in order as it does any venue's; and the check moves the clock only
//! once the stub has answered every frame it answers and the session has read those answers, a
//! frame the session has written and the stub has not read holding the clock too, and so the
//! stub's close of a connection until it reaches the session. An epoch the session ends
//! `ArmFailed` (its first refresh refused, unanswered or not sent) or `DeadManLapsed`, on any
//! connection epoch, fails the check naming that epoch; a later refresh refused or unanswered
//! fails nothing while one accepted after it keeps the protection from running out. A first
//! refresh the stub withheld before its epoch took places fails the check: at once where the
//! check waits to place, and as the check ends on a reconnect, naming the connection. Settings
//! stated for a venue with no timer are refused by the session as it is built.
//! [`caps_truthful`] probes a dead-man venue's refreshes as it probes every other command.
//! These checks take the venue for the program's life, as fbc-runtime's session does
//! ([`Subject<'static>`](Subject), which the macro's factory, a constant, gives), build a
//! runtime of their own, and so are not called from inside one.
//!
//! # The checks so far
//!
//! - [`caps_truthful`]: every operation, order kind, flag, time in force, channel and
//!   reference the caps declare absent is refused `NotSent(Unsupported)` with no effect, every
//!   declared flag conflict `NotSent(FlagConflict)`, and an instrument cancel-all is never
//!   widened to the account (decision 0003).
//! - [`commands_selfcontained`]: every amend, cancel and query encodes from the command and
//!   the spec table alone, with a freshly built codec (decisions 0005, 0014 item 5), taken
//!   through the setup's [`Bootstrap`] where it has one.
//! - [`signing_golden`]: every [`Golden`] command, encoded with its own [`EncodeCtx`] by a
//!   freshly built codec, is one frame or one HTTP request equal to its committed golden,
//!   signatures included; a request's credentials by their place and length (decision 0189).
//! - [`legacy_symbols`]: every Java-era ticker in the fixtures parses through the factory's
//!   [`parse_fbc_common_symbol`](VenueFactory::parse_fbc_common_symbol) (design §4.4).
//! - [`fee_sign`]: a rebate fill decodes to a fee below zero and a fill we paid for to one
//!   above zero (decision 0004).
//! - [`liquidity_reported`]: fills carry the liquidity their frames state.
//! - [`position_signed`]: positions are signed, positive long.
//! - [`decoder_deterministic`]: the same frames decode to identical events on two runs, each
//!   with a freshly built codec (decision 0006).
//! - [`encode_deterministic`]: the same command under the same [`EncodeCtx`] encodes to the
//!   same bytes at two real times, each with a freshly built codec (decision 0006).
//! - [`ids_roundtrip`]: our ids round-trip through the core's client-id codec under the
//!   venue's wire format, and the fixtures' Java-era ids read as `Unparseable` (decision 0004).
//! - [`restart_cid`]: a mint restarted while our orders rest, its high-water mark lost, issues
//!   no live or recent id again, held above them by the venue's resync answer (decision 0004).
//! - [`price_grid`]: every price quantized at the venue's grid boundaries is valid and
//!   maker-safe, and each is sent as a post-only order at the price it was given.
//! - [`continuity`]: the fixture's sequence breaks are detected as each book channel's
//!   `BookCaps.continuity` declares, and nothing else is taken for one; a binary venue's longer
//!   blocks are read, never taken for a break (decision 0022).
//! - [`subscriptions_idempotent`]: subscribing the same set twice through the runtime's
//!   reconciler sends nothing the second time, before and after a reconnect (decision 0002).
//! - [`no_exch_ts_synthesized`]: a market-data event carries the venue's timestamp only when
//!   its frame does, or, for a book delta, the frame it was held from until a later line
//!   released it, which that line names (`held=`), once; a book snapshot is never released so.
//! - [`book_channels`]: a book's frames show the order channels its `BookCaps.includes_channels`
//!   declares, and decode onto that book.
//! - [`amend_ack`]: an accepted amend surfaces as an `OrderUpdate` in state `Amended`, from the
//!   venue's event where `AmendCaps.ack` is `ReplacedEvent` and synthesized from the reply where
//!   it is `RpcReplyOnly`, naming the new venue id where the venue issues one.
//! - [`mixed_batch`]: a batch with an item accepted, one rejected and one unanswered gives each
//!   item its outcome, and the unanswered one is marked `Unknown` (decision 0014): the refused
//!   item `Rejected` or `Unknown`, the unanswered one at the timeout or with the reply, as the
//!   setup's [`BatchFailures`] declares the venue reports them (FBC-3pv6).
//! - [`unknown_on_timeout`]: an unanswered request becomes `Unknown` once at its deadline and is
//!   never written a second time (decision 0005).
//! - [`resync_after_reconnect`]: once the stub closes the connection an accepted placement rests
//!   on, the session's reconnect leads to a resync, and the order is never written again
//!   (decisions 0005, 0013).
//! - [`two_phase_ack`]: on a `TwoPhase` venue a provisional acceptance is followed by a final one
//!   or an asynchronous reject within the risk window; on a `SinglePhase` venue no provisional
//!   acceptance appears.
//! - [`reject_coverage`]: every code in the fixture's reject table maps to the `RejectKind` the
//!   table gives it, `Other` only where the table says so (design §6 step 9).
//!
//! The four market-data checks drive every book channel the caps declare, one anchored on REST
//! among them, its anchors' answers handed to the codec from its cases' `http` lines (FBC-fhk4);
//! a check's sub-case skipped (a text venue's longer blocks) is listed by name among what it
//! probed.

pub mod book_cases;
mod book_channels;
mod caps_truthful;
mod carried;
mod continuity;
mod decoded;
mod deterministic;
mod encode;
mod exch_ts;
pub mod frames;
mod golden;
mod grid;
mod harness;
mod idempotent;
mod ids;
mod legacy;
mod live;
mod orders;
mod reconnect;
mod rejects;
mod selfcontained;
mod stub;
mod two_phase;

use core::fmt;
use std::path::{Path, PathBuf};

use fbc_core::{
    EncodeCtx, HttpTag, RpcId, Secrets, SpecTable, StreamId, VenueCommand, VenueConfig,
    VenueFactory,
};

pub use book_channels::book_channels;
pub use caps_truthful::caps_truthful;
pub use continuity::continuity;
pub use decoded::{fee_sign, liquidity_reported, position_signed};
pub use deterministic::decoder_deterministic;
pub use encode::{APART, encode_deterministic};
pub use exch_ts::no_exch_ts_synthesized;
pub use golden::signing_golden;
pub use grid::price_grid;
pub use idempotent::subscriptions_idempotent;
pub use ids::{MINTED_BEFORE, ids_roundtrip, restart_cid};
pub use legacy::legacy_symbols;
pub use live::{WATCHDOG, with_watchdog};
pub use orders::{amend_ack, mixed_batch, unknown_on_timeout};
pub use reconnect::resync_after_reconnect;
pub use rejects::reject_coverage;
pub use selfcontained::commands_selfcontained;
pub use stub::{
    Answer, BatchFailures, Carried, HttpAnswer, OrderEntryStub, RefusedItem, Replier,
    UnansweredItem,
};
pub use two_phase::two_phase_ack;

/// What the fixtures assume: the instruments, the configuration and the credentials the
/// factory is given. Credentials here are synthetic, never a real account's (decision 0009).
#[derive(Debug)]
pub struct Setup {
    /// The instruments; the checks place, amend, cancel and query on the first by id.
    pub specs: SpecTable,
    /// The venue's configuration.
    pub cfg: VenueConfig,
    /// Synthetic credentials for `exec_codec`; empty for a venue that takes none.
    pub creds: Secrets,
    /// The commands [`signing_golden`] encodes, each against its golden bytes; empty for a
    /// venue that declares no order entry.
    pub goldens: Vec<Golden>,
    /// The stream the fixture frames are handed to the order-entry codec on: the order-entry
    /// connection's, as the venue's [`plan_exec`](VenueFactory::plan_exec) numbers it.
    pub exec_stream: StreamId,
    /// How the venue's order entry answers over the stub server, for the order-entry checks
    /// ([`amend_ack`], [`mixed_batch`], [`unknown_on_timeout`], [`resync_after_reconnect`],
    /// [`two_phase_ack`], [`reject_coverage`]); `None` for a venue that declares no order entry
    /// (those checks then fail a venue that declares one).
    pub order_entry: Option<OrderEntryStub>,
    /// What brings each order-entry codec the suite builds to the state its encoding checks
    /// assume, its session authenticated; `None` for a venue whose codec encodes as built
    /// (the module documentation says how it is applied).
    pub bootstrap: Option<Bootstrap>,
    /// Order `i`'s id as the venue writes one, which the commands [`caps_truthful`],
    /// [`commands_selfcontained`] and [`encode_deterministic`] build name it by where they name
    /// it by the venue's id: a different id for each `i`, in the shape the venue issues, since
    /// its encoder may refuse any other (the module documentation says how they are used).
    /// [`uuid_venue_order_id`] writes UUIDs.
    pub venue_order_ids: fn(usize) -> String,
}

/// Order `i`'s venue id written as a UUID, for [`Setup::venue_order_ids`] where a venue's
/// order ids are UUIDs: the 8-4-4-4-12 form in lowercase hex digits, version 4 (its third group
/// starting `4`) and RFC 9562's variant (its fourth starting `8`), with `i`'s low 48 bits in the
/// last group and the rest in the first, so each `i` has its own.
pub fn uuid_venue_order_id(i: usize) -> String {
    let i = i as u64;
    format!(
        "{:08x}-0000-4000-8000-{:012x}",
        i >> 48,
        i & 0xffff_ffff_ffff
    )
}

/// The venue's recorded replies that take a freshly built order-entry codec, opened on
/// [`Setup::exec_stream`], to its authenticated state, in the order the venue sends them
/// (the module documentation says how the suite applies it). Typed Rust values, as the
/// [`Golden`] commands are; they may echo a credential, so it is synthetic (decision 0009) and
/// never shown.
#[derive(Clone, Default)]
pub struct Bootstrap {
    /// The replies, each handed to the codec in turn.
    pub replies: Vec<BootReply>,
}

/// One reply a [`Bootstrap`] hands the codec.
#[derive(Clone)]
pub enum BootReply {
    /// A text frame on the order-entry stream.
    Text(String),
    /// A binary frame on the order-entry stream.
    Binary(Vec<u8>),
    /// The response to an HTTP request the codec asked for that no reply has answered yet (a
    /// login): the one `tag` names, or, for `None`, the earliest (Codex r4226499486).
    Http {
        tag: Option<HttpTag>,
        status: u16,
        headers: Vec<(String, String)>,
        body: Vec<u8>,
    },
}

impl BootReply {
    /// What the reply is, never its bytes: `text frame`, `binary frame` or `HTTP response`.
    pub(crate) fn kind(&self) -> &'static str {
        match self {
            BootReply::Text(_) => "text frame",
            BootReply::Binary(_) => "binary frame",
            BootReply::Http { .. } => "HTTP response",
        }
    }
}

impl fmt::Debug for BootReply {
    /// The kind only: a reply may echo a credential.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.kind())
    }
}

impl fmt::Debug for Bootstrap {
    /// The replies by kind only: a reply may echo a credential.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Bootstrap")
            .field("replies", &self.replies)
            .finish()
    }
}

/// A command whose encoding is committed as golden bytes: [`signing_golden`] encodes it as
/// request `rpc` under `ctx` with a freshly built codec, and the one frame it writes, or the one
/// HTTP request in its golden form (decision 0189), must equal
/// `<fixtures>/signing_golden/<name>.golden` byte for byte.
#[derive(Clone, Debug)]
pub struct Golden {
    /// The golden file's name without `.golden`: letters, digits, `-` and `_` only.
    pub name: &'static str,
    /// The request id it is encoded as.
    pub rpc: RpcId,
    /// The time and nonces it is encoded with.
    pub ctx: EncodeCtx,
    /// The command.
    pub cmd: VenueCommand,
}

/// The venue a check runs against: its factory, its fixture directory and the [`Setup`] its
/// fixtures assume.
pub struct Subject<'a> {
    factory: &'a dyn VenueFactory,
    fixtures: PathBuf,
    setup: fn() -> Setup,
}

impl<'a> Subject<'a> {
    /// The venue `factory` builds under what `setup` gives, its fixtures in `fixtures`;
    /// refused when `fixtures` is not a directory, so a mistyped path fails rather than
    /// leaving a later check nothing to read.
    pub fn new(
        factory: &'a dyn VenueFactory,
        fixtures: impl Into<PathBuf>,
        setup: fn() -> Setup,
    ) -> Result<Subject<'a>, Failure> {
        let fixtures = fixtures.into();
        if !fixtures.is_dir() {
            let what = format!("{} is not a directory", fixtures.display());
            return Err(Failure::one("suite", "fixture directory", what));
        }
        Ok(Subject {
            factory,
            fixtures,
            setup,
        })
    }

    /// The venue's factory.
    pub fn factory(&self) -> &'a dyn VenueFactory {
        self.factory
    }

    /// The fixture directory.
    pub fn fixtures(&self) -> &Path {
        &self.fixtures
    }

    /// What the fixtures assume, built afresh.
    pub fn setup(&self) -> Setup {
        (self.setup)()
    }
}

impl fmt::Debug for Subject<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Subject")
            .field("factory", &self.factory.id())
            .field("fixtures", &self.fixtures)
            .finish_non_exhaustive()
    }
}

/// A check that did not fail.
#[derive(Clone, Eq, PartialEq, Debug)]
pub enum Verdict {
    /// It held for everything it probed, each named.
    Passed {
        check: &'static str,
        probed: Vec<String>,
    },
    /// The venue's caps leave it nothing to check, for the reason given.
    Skipped {
        check: &'static str,
        why: &'static str,
    },
}

/// One way a venue broke a check: the capability (or the setup step) and what happened.
#[derive(Clone, Eq, PartialEq, Debug)]
pub struct Breach {
    /// The capability broken, as the caps spell it (`OrderCaps.post_only is false`), or the
    /// setup step that failed (`VenueFactory::caps`).
    pub capability: String,
    /// What the venue did.
    pub what: String,
}

/// A check that failed, with every breach it found.
#[derive(Clone, Eq, PartialEq, Debug)]
pub struct Failure {
    /// The check.
    pub check: &'static str,
    /// What broke it, in the order found; never empty.
    pub breaches: Vec<Breach>,
}

impl Breach {
    /// A breach of `capability`.
    fn new(capability: &str, what: impl Into<String>) -> Breach {
        Breach {
            capability: capability.to_owned(),
            what: what.into(),
        }
    }
}

impl Failure {
    /// A failure with the one breach of `capability`.
    fn one(check: &'static str, capability: &str, what: impl Into<String>) -> Failure {
        Failure {
            check,
            breaches: vec![Breach::new(capability, what)],
        }
    }

    /// Whether a breach names `capability`.
    pub fn names(&self, capability: &str) -> bool {
        self.breaches.iter().any(|b| b.capability == capability)
    }
}

impl fmt::Display for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} failed:", self.check)?;
        for b in &self.breaches {
            write!(f, "\n  {}: {}", b.capability, b.what)?;
        }
        Ok(())
    }
}

impl std::error::Error for Failure {}

/// What a check gave, as a test: a failure panics with every breach, a skip prints its
/// reason, and a pass returns, printing any part of it skipped by name.
pub fn expect(outcome: Result<Verdict, Failure>) {
    match outcome {
        Ok(Verdict::Passed { check, probed }) => {
            for skipped in probed.iter().filter(|p| p.contains(": skipped: ")) {
                eprintln!("{check}: {skipped}");
            }
        }
        Ok(Verdict::Skipped { check, why }) => eprintln!("{check}: skipped: {why}"),
        Err(failure) => panic!("{failure}"),
    }
}

/// Runs `check` against the venue `factory` builds, its fixtures in `fixtures`, as a test
/// ([`expect`]). The body of each test [`suite!`](crate::suite!) writes.
pub fn run(
    check: fn(&Subject<'_>) -> Result<Verdict, Failure>,
    factory: &dyn VenueFactory,
    fixtures: &str,
    setup: fn() -> Setup,
) {
    expect(Subject::new(factory, fixtures, setup).and_then(|subject| check(&subject)));
}

/// Runs `check`, one of the order-entry checks, against the venue `factory` builds, as [`run`]
/// does: the factory lives for the program, as fbc-runtime's session takes it. The body of the
/// tests [`suite!`](crate::suite!) writes for [`amend_ack`], [`mixed_batch`],
/// [`unknown_on_timeout`], [`resync_after_reconnect`], [`two_phase_ack`] and
/// [`reject_coverage`].
pub fn run_live(
    check: fn(&Subject<'static>) -> Result<Verdict, Failure>,
    factory: &'static dyn VenueFactory,
    fixtures: &str,
    setup: fn() -> Setup,
) {
    expect(Subject::new(factory, fixtures, setup).and_then(|subject| check(&subject)));
}

/// The named suite, one test per check, for the venue `factory` builds: `fixtures` is the
/// fixture directory relative to the invoking crate's manifest (a string literal), and
/// `setup` a `fn() -> Setup` giving what the fixtures assume. The factory is a constant
/// expression (a unit struct, or a `static`), since the order-entry checks take it for the
/// program's life.
///
/// ```ignore
/// fbc_conformance::suite! {
///     factory: ToyFactory,
///     fixtures: "../../fixtures/conformance-toy",
///     setup: assumed,
/// }
/// ```
#[macro_export]
macro_rules! suite {
    (factory: $factory:expr, fixtures: $fixtures:literal, setup: $setup:expr $(,)?) => {
        #[test]
        fn caps_truthful() {
            $crate::suite::run(
                $crate::suite::caps_truthful,
                &$factory,
                concat!(env!("CARGO_MANIFEST_DIR"), "/", $fixtures),
                $setup,
            );
        }

        #[test]
        fn commands_selfcontained() {
            $crate::suite::run(
                $crate::suite::commands_selfcontained,
                &$factory,
                concat!(env!("CARGO_MANIFEST_DIR"), "/", $fixtures),
                $setup,
            );
        }

        #[test]
        fn signing_golden() {
            $crate::suite::run(
                $crate::suite::signing_golden,
                &$factory,
                concat!(env!("CARGO_MANIFEST_DIR"), "/", $fixtures),
                $setup,
            );
        }

        #[test]
        fn legacy_symbols() {
            $crate::suite::run(
                $crate::suite::legacy_symbols,
                &$factory,
                concat!(env!("CARGO_MANIFEST_DIR"), "/", $fixtures),
                $setup,
            );
        }

        #[test]
        fn fee_sign() {
            $crate::suite::run(
                $crate::suite::fee_sign,
                &$factory,
                concat!(env!("CARGO_MANIFEST_DIR"), "/", $fixtures),
                $setup,
            );
        }

        #[test]
        fn liquidity_reported() {
            $crate::suite::run(
                $crate::suite::liquidity_reported,
                &$factory,
                concat!(env!("CARGO_MANIFEST_DIR"), "/", $fixtures),
                $setup,
            );
        }

        #[test]
        fn position_signed() {
            $crate::suite::run(
                $crate::suite::position_signed,
                &$factory,
                concat!(env!("CARGO_MANIFEST_DIR"), "/", $fixtures),
                $setup,
            );
        }

        #[test]
        fn decoder_deterministic() {
            $crate::suite::run(
                $crate::suite::decoder_deterministic,
                &$factory,
                concat!(env!("CARGO_MANIFEST_DIR"), "/", $fixtures),
                $setup,
            );
        }

        #[test]
        fn encode_deterministic() {
            $crate::suite::run(
                $crate::suite::encode_deterministic,
                &$factory,
                concat!(env!("CARGO_MANIFEST_DIR"), "/", $fixtures),
                $setup,
            );
        }

        #[test]
        fn ids_roundtrip() {
            $crate::suite::run(
                $crate::suite::ids_roundtrip,
                &$factory,
                concat!(env!("CARGO_MANIFEST_DIR"), "/", $fixtures),
                $setup,
            );
        }

        #[test]
        fn restart_cid() {
            $crate::suite::run(
                $crate::suite::restart_cid,
                &$factory,
                concat!(env!("CARGO_MANIFEST_DIR"), "/", $fixtures),
                $setup,
            );
        }

        #[test]
        fn price_grid() {
            $crate::suite::run(
                $crate::suite::price_grid,
                &$factory,
                concat!(env!("CARGO_MANIFEST_DIR"), "/", $fixtures),
                $setup,
            );
        }

        #[test]
        fn continuity() {
            $crate::suite::run(
                $crate::suite::continuity,
                &$factory,
                concat!(env!("CARGO_MANIFEST_DIR"), "/", $fixtures),
                $setup,
            );
        }

        #[test]
        fn subscriptions_idempotent() {
            $crate::suite::run(
                $crate::suite::subscriptions_idempotent,
                &$factory,
                concat!(env!("CARGO_MANIFEST_DIR"), "/", $fixtures),
                $setup,
            );
        }

        #[test]
        fn no_exch_ts_synthesized() {
            $crate::suite::run(
                $crate::suite::no_exch_ts_synthesized,
                &$factory,
                concat!(env!("CARGO_MANIFEST_DIR"), "/", $fixtures),
                $setup,
            );
        }

        #[test]
        fn book_channels() {
            $crate::suite::run(
                $crate::suite::book_channels,
                &$factory,
                concat!(env!("CARGO_MANIFEST_DIR"), "/", $fixtures),
                $setup,
            );
        }

        #[test]
        fn amend_ack() {
            $crate::suite::run_live(
                $crate::suite::amend_ack,
                &$factory,
                concat!(env!("CARGO_MANIFEST_DIR"), "/", $fixtures),
                $setup,
            );
        }

        #[test]
        fn mixed_batch() {
            $crate::suite::run_live(
                $crate::suite::mixed_batch,
                &$factory,
                concat!(env!("CARGO_MANIFEST_DIR"), "/", $fixtures),
                $setup,
            );
        }

        #[test]
        fn unknown_on_timeout() {
            $crate::suite::run_live(
                $crate::suite::unknown_on_timeout,
                &$factory,
                concat!(env!("CARGO_MANIFEST_DIR"), "/", $fixtures),
                $setup,
            );
        }

        #[test]
        fn resync_after_reconnect() {
            $crate::suite::run_live(
                $crate::suite::resync_after_reconnect,
                &$factory,
                concat!(env!("CARGO_MANIFEST_DIR"), "/", $fixtures),
                $setup,
            );
        }

        #[test]
        fn two_phase_ack() {
            $crate::suite::run_live(
                $crate::suite::two_phase_ack,
                &$factory,
                concat!(env!("CARGO_MANIFEST_DIR"), "/", $fixtures),
                $setup,
            );
        }

        #[test]
        fn reject_coverage() {
            $crate::suite::run_live(
                $crate::suite::reject_coverage,
                &$factory,
                concat!(env!("CARGO_MANIFEST_DIR"), "/", $fixtures),
                $setup,
            );
        }
    };
}
