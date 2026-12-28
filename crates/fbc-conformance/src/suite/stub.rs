//! How a venue's order entry answers over the stub server, for the checks that run
//! fbc-runtime's order-entry session against it ([`amend_ack`](super::amend_ack),
//! [`mixed_batch`](super::mixed_batch), [`unknown_on_timeout`](super::unknown_on_timeout),
//! [`resync_after_reconnect`](super::resync_after_reconnect),
//! [`two_phase_ack`](super::two_phase_ack), [`reject_coverage`](super::reject_coverage)).
//!
//! The suite knows no venue's protocol, so the adapter states its replies as typed Rust
//! functions (decisions 0025, 0047): what its order entry is pointed at, the HTTP routes it reads
//! (a login, a resync over REST), the answer to each frame the session writes as an epoch opens,
//! the venue's answer to a request, each of its items answered as the check asks, and how its
//! codec reports a batch's items refused or left unanswered ([`BatchFailures`]). A venue that
//! takes its orders over HTTP states the answer to a request carried so too, and, behind a
//! dead-man timer, the consumer's settings the session refreshes it by ([`Replier::over_http`],
//! [`Replier::dead_man`]; decision 0188), and what each frame carries where it sends its refreshes
//! on its order-entry connection ([`Replier::in_frames`]; decision 0199).

use core::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use fbc_core::VenueConfig;
use fbc_runtime::DeadManSettings;

use crate::routes::{HttpReply, HttpRequest, HttpRouter};
use crate::script::{Frame, Responded, Responder};
use crate::server::{StubServer, panic_text};

/// How the stub answers one item of a request (an order of a batch; the one item of a single
/// command).
#[derive(Clone, Eq, PartialEq, Hash, Debug)]
pub enum Answer {
    /// Accepted, as the venue answers an acceptance: a placement resting under a venue id the
    /// answer assigns; an amend accepted with whatever the venue reports it by, the replaced
    /// order's event where `AmendCaps.ack` is `ReplacedEvent` and the reply alone where it is
    /// `RpcReplyOnly`.
    Accept,
    /// Refused by the venue, under a reject code of its own choosing.
    Reject,
    /// Refused by the venue under the reject code given, as the venue's wire spells it: a code
    /// of the fixture's reject table, which [`reject_coverage`](super::reject_coverage) asks
    /// for one placement at a time.
    RejectCode(String),
    /// Left unanswered: nothing is sent for it.
    Silent,
}

type ReplyFn = dyn Fn(&Frame, &[Answer]) -> Responded + Send + Sync;

type TellFn = dyn Fn(&Frame) -> Option<Carried> + Send + Sync;

type CarriesFn = dyn Fn(&HttpRequest) -> Option<Carried> + Send + Sync;

type HttpReplyFn = dyn Fn(&HttpRequest, &[Answer]) -> Result<HttpAnswer, String> + Send + Sync;

/// The venue's answer to an order-entry request frame, its items answered as the [`Answer`]s
/// say, in the order the request named them: the frames to send (none where every item is
/// [`Answer::Silent`]), or why the frame cannot be answered (a frame that is no request, or a
/// count of answers that is not its count of items). A function that needs state across
/// requests (the venue ids it assigned) keeps it itself (decision 0047).
///
/// A venue whose session carries its order-affecting commands and its dead-man refreshes over
/// HTTP (decision 0181) answers them as [`Replier::over_http`] says, and a venue whose
/// protection is a dead-man timer states the consumer's settings for it with
/// [`Replier::dead_man`] (decision 0182), and, where its session refreshes the timer in frames,
/// what each frame carries with [`Replier::in_frames`] (decision 0199).
#[derive(Clone)]
pub struct Replier {
    frame: Arc<ReplyFn>,
    tell: Option<Arc<TellFn>>,
    http: Option<OverHttp>,
    dead_man: Option<DeadManSettings>,
}

/// What a [`Replier`] answers over HTTP: which requests are the session's commands and
/// refreshes, and the answer to each.
#[derive(Clone)]
pub(crate) struct OverHttp {
    carries: Arc<CarriesFn>,
    reply: Arc<HttpReplyFn>,
}

impl OverHttp {
    /// What `request` carries, `None` for one the setup's [`HttpRouter`] answers.
    pub(crate) fn carries(&self, request: &HttpRequest) -> Option<Carried> {
        (self.carries)(request)
    }

    /// The answer to `request`, its items answered as `answers` says.
    pub(crate) fn reply(
        &self,
        request: &HttpRequest,
        answers: &[Answer],
    ) -> Result<HttpAnswer, String> {
        (self.reply)(request, answers)
    }
}

/// What a request the session makes of the stub carries, as a [`Replier`] reads it: an HTTP one
/// ([`Replier::over_http`]) or a frame ([`Replier::in_frames`]).
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum Carried {
    /// An order-affecting command a check sends (a placement, a batch, an amend), answered as
    /// the check asks, as a frame carrying it would be.
    Command,
    /// A dead-man refresh, which the session sends on its own timer (decision 0182): answered
    /// on its own whenever it comes, its one item [`Answer::Accept`] (decision 0188).
    Refresh,
}

/// The venue's answer to a request carried over HTTP.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HttpAnswer {
    /// The response; `None` withholds it: the stub writes nothing and holds the connection open
    /// until the session gives up on it, at its deadline. A first refresh on an epoch withheld
    /// before the epoch takes places fails the check at once.
    pub reply: Option<HttpReply>,
    /// Frames the venue sends on the session's open order-entry connection with the answer (an
    /// order's event), in order, each before the response: a refresh's on the connection the
    /// stub took it on, whatever connection the session is on by then, and none once the stub
    /// has closed that connection.
    pub push: Vec<Frame>,
}

impl Replier {
    pub fn new(reply: impl Fn(&Frame, &[Answer]) -> Responded + Send + Sync + 'static) -> Replier {
        Replier {
            frame: Arc::new(reply),
            tell: None,
            http: None,
            dead_man: None,
        }
    }

    /// This replier, answering the requests the session carries over HTTP as well (decision
    /// 0181): `carries` says what each HTTP request made of the stub carries, `None` leaving it
    /// to [`OrderEntryStub::http`]; `reply` answers a command and a refresh, its items answered
    /// as the [`Answer`]s say, or says why it cannot (a request that is no command, a count of
    /// answers that is not its count of items). A check's requests are then each answered over
    /// HTTP, as the frame carrying it would be by [`Replier::new`]'s function, each taken by the
    /// stub before the check sends the next (decision 0188), and the frames the session writes
    /// on its order-entry connection after the opening are none of them: they are recorded,
    /// never answered.
    pub fn over_http(
        self,
        carries: impl Fn(&HttpRequest) -> Option<Carried> + Send + Sync + 'static,
        reply: impl Fn(&HttpRequest, &[Answer]) -> Result<HttpAnswer, String> + Send + Sync + 'static,
    ) -> Replier {
        let http = Some(OverHttp {
            carries: Arc::new(carries),
            reply: Arc::new(reply),
        });
        Replier { http, ..self }
    }

    /// This replier, telling what each frame the session writes on its order-entry connection
    /// carries, for a session that writes its dead-man refreshes there beside its commands
    /// (decision 0199). The first frames of a connection that are no refresh are its opening's,
    /// answered by [`OrderEntryStub::opening`] whatever `carries` says of them. After them a
    /// [`Carried::Command`] is one of the check's, answered in order as without this, and a
    /// [`Carried::Refresh`], at any time, and a frame carrying neither, `None` (a read of the
    /// codec's own, a keepalive), come when the session decides: [`Replier::new`]'s function
    /// answers each as the stub reads it, on the connection it came on, whatever the check
    /// waits for, and none counts among the check's requests. It is asked to
    /// [`Answer::Accept`] a refresh's one item, and given no [`Answer`] for a frame carrying
    /// neither. An answer of no frame withholds it: a keepalive is answered so, and a refresh too,
    /// where a connection's first refresh withheld fails the check, since its epoch waits for
    /// that answer before it takes places. Not beside [`Replier::over_http`], on a venue with a
    /// dead-man timer or none: a setup stating both fails each order-entry check.
    ///
    /// Whatever `carries` says of it, a frame naming a placement's client id as the venue's wire
    /// spells it counts as that placement written, so that a placement written again is found
    /// however it is told. A codec that by itself writes a frame naming the client id of a
    /// placement a check watches (a query of it, say) therefore fails
    /// [`mixed_batch`](super::mixed_batch), [`unknown_on_timeout`](super::unknown_on_timeout) or
    /// [`resync_after_reconnect`](super::resync_after_reconnect).
    pub fn in_frames(
        self,
        carries: impl Fn(&Frame) -> Option<Carried> + Send + Sync + 'static,
    ) -> Replier {
        let tell: Option<Arc<TellFn>> = Some(Arc::new(carries));
        Replier { tell, ..self }
    }

    /// This replier, behind a dead-man timer the session refreshes by `settings`, the
    /// consumer's length, refresh interval and margin (decision 0182 item 3), for the
    /// instrument the checks trade, the setup's first (decision 0188).
    pub fn dead_man(self, settings: DeadManSettings) -> Replier {
        let dead_man = Some(settings);
        Replier { dead_man, ..self }
    }

    /// The frames answering `frame`, its items answered as `answers` says.
    pub fn reply(&self, frame: &Frame, answers: &[Answer]) -> Responded {
        (self.frame)(frame, answers)
    }

    /// A responder answering the frame it reads as `answers` says.
    pub(crate) fn responder(&self, answers: Vec<Answer>) -> Responder {
        let replier = self.clone();
        Responder::new(move |frame| replier.reply(frame, &answers))
    }

    /// Whether it tells what the session's frames carry.
    pub(crate) fn tells_frames(&self) -> bool {
        self.tell.is_some()
    }

    /// What `frame` carries, a command where it tells none; or how telling it panicked.
    pub(crate) fn told(&self, frame: &Frame) -> Result<Option<Carried>, String> {
        let Some(tell) = &self.tell else {
            return Ok(Some(Carried::Command));
        };
        let told = catch_unwind(AssertUnwindSafe(|| tell(frame)));
        told.map_err(|panic| {
            let text = panic_text(&*panic);
            format!("telling what a frame carries panicked: {text}")
        })
    }

    /// What it answers over HTTP, if anything.
    pub(crate) fn http(&self) -> Option<&OverHttp> {
        self.http.as_ref()
    }

    /// The dead-man settings it states, if any.
    pub(crate) fn dead_man_settings(&self) -> Option<DeadManSettings> {
        self.dead_man
    }
}

impl fmt::Debug for Replier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Replier(..)")
    }
}

/// How the venue's order entry answers over the stub server: what the order-entry checks need
/// to run fbc-runtime's session against it. [`Setup::order_entry`](super::Setup) holds it, built
/// afresh with the rest of the setup for every run, so a function keeping state starts clean.
pub struct OrderEntryStub {
    /// Points the venue's configuration (the setup's) at `stub`: its order-entry socket at
    /// [`StubServer::ws_url`], any REST base (the one it posts its orders under, for one taking
    /// them over HTTP) at [`StubServer::http_url`].
    pub point: fn(&mut VenueConfig, &StubServer),
    /// The HTTP routes the venue serves the session: a login, a resync over REST. Empty for a
    /// venue whose order entry reads nothing over HTTP. The requests [`Replier::over_http`] says
    /// carry a command or a refresh are answered by the replier, before these are tried.
    pub http: HttpRouter,
    /// The answer to each frame the session writes on its order-entry connection as an epoch
    /// opens, in the order written, until the epoch takes places: its authentication, the
    /// cancel-on-disconnect arm the session sends, and a resync showing the account flat with
    /// nothing of ours resting. Each answers one frame. Every epoch opens alike, the one after
    /// a reconnect too ([`resync_after_reconnect`](super::resync_after_reconnect)): the stub has
    /// closed the connection, so cancel-on-disconnect has cancelled what rested on it. Behind a
    /// dead-man timer the session sends no arm, and its first refresh is none of these: the
    /// replier answers it.
    pub opening: Vec<Responder>,
    /// The venue's answer to an order-entry request, over HTTP too where it says so, and the
    /// consumer's dead-man settings where it states them.
    pub reply: Replier,
    /// How the venue's codec reports a batch's items the venue refuses or leaves unanswered,
    /// which [`mixed_batch`](super::mixed_batch) judges it by (decision 0089).
    pub batch: BatchFailures,
}

/// How a venue's codec reports the items of a batch the venue refuses or leaves unanswered:
/// what a venue's batch protocol lets it say of them (decision 0014 item 3). The toy refuses an
/// item with a code and answers each item on its own, so it reports a refused item `Rejected`
/// and an unanswered one `Unknown` at the deadline; Paradex gives a refused item an error
/// message with no code and answers a batch in one list, so its codec reports both `Unknown`
/// from the reply (decision 0069).
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub struct BatchFailures {
    /// What a batch item the venue refuses is reported as.
    pub refused: RefusedItem,
    /// When a batch item the venue's reply leaves unanswered is reported `Unknown`.
    pub unanswered: UnansweredItem,
}

/// What a batch item the venue refuses is reported as.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum RefusedItem {
    /// `SubmitOutcome::Rejected`: the venue's refusal says the item was left undone.
    Rejected,
    /// `SubmitOutcome::Unknown`: the venue's refusal does not say the item was left undone (a
    /// message with no code, decision 0069), so the item is resolved as any `Unknown` is.
    Unknown,
}

/// When a batch item the venue's reply leaves unanswered is reported `Unknown`. The item the
/// check leaves unanswered is the batch's last, so a venue answering a batch in one list, in
/// the order of its items, leaves it out of a shorter list.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum UnansweredItem {
    /// At the request's deadline, never before: the venue answers each item on its own, so a
    /// reply to some items says nothing of the others.
    AtDeadline,
    /// With the reply, before the clock moves: the venue answers a batch in one reply, so an
    /// item that reply leaves out is never answered.
    InReply,
}

impl fmt::Debug for OrderEntryStub {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OrderEntryStub")
            .field("opening", &self.opening.len())
            .finish_non_exhaustive()
    }
}
