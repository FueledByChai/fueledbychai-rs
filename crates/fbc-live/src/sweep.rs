//! The sweep of a market's orders of ours (decision 0155 items 2, 5 and 8): what a consumer runs
//! at Start and after each reconnect before it places on the market, and at Stop after the kill
//! switch, so no order of ours rests there unseen.
//!
//! - **What it sends.** [`Sweep::start`] sends fbc-oms's cancel everything of the market
//!   ([`Registry::cancel_everything`](fbc_oms::Registry::cancel_everything), decision 0012): an
//!   instrument cancel-all under 0005's I7 guard, which needs the account's open orders viewed: a
//!   trustworthy resync (decision 0094) requested at least the venue's snapshot lag bound after
//!   the stream was last reported live, which the link reports at each authentication (decision
//!   0165), so on a venue whose bound is not zero no resync the session asks gives one; with it,
//!   the explicit cancels of our orders the venue may not hold yet. When
//!   fbc-oms builds none, or once the link noted a cancel not ours
//!   ([`Link::cancels_not_ours_seen`]: another program may be on the account, and an instrument
//!   cancel-all would cancel its orders too, FBC-aoh5), it sends explicit cancels instead, built
//!   by [`Registry::cancel_many`](fbc_oms::Registry::cancel_many), of each order of ours the link
//!   holds live on the market ([`Link::live_on`], in the order the link learnt them) with no
//!   cancel in flight or awaiting its acknowledgement, or gone Unknown; an amend in flight keeps
//!   no order out, since the order may rest whatever comes of it. It never sends an account
//!   cancel-all (decision 0045). Each [`Sweep::poll`] sends the cancels of the market's orders
//!   that waited for their order's acknowledgement once it landed
//!   ([`Registry::cancels_due`](fbc_oms::Registry::cancels_due), each order's market as the
//!   registry records it); another market's stay due in the registry, for the consumer or that
//!   market's own sweep, since a sweep is of one market (decision 0155 item 5). A round that
//!   stops short at a cancel not handed over ([`Round::failed`]) leaves the requests it sent
//!   before to the consumer: the sweep neither waits on nor lists them ([`Sweep::rpcs`]). What
//!   a cancel not handed over was to end is due again like one not sent, below.
//! - **Refused for its rate.** A cancel of ours on the market that the venue refuses for its rate
//!   makes the cancel of everything due again, whatever its order's state and whoever sent it
//!   (the sweep, the consumer, or the link's Safety cancel of an unprotected order): a poll sends
//!   it once the consumer's [`RateHold`] no longer holds (Codex r4306449947 on PR #158), so what
//!   the sweep waits for is sent again rather than waited out while the orders rest. A cancel on
//!   the market is one of the sweep's own, an explicit cancel or cancel-many naming at least one
//!   order of ours on it, or an instrument cancel-all of it. A place's refusal makes nothing due,
//!   nor does a refusal of a cancel naming no order on the market. The sweep reads from the link
//!   which requests are cancels on its market ([`Link::is_cancel_on`]), and the link forgets a
//!   request once the consumer releases it ([`Link::release`]), or at the consumer's next
//!   [`Link::forget`] after the one that took the last note of a request answered in full
//!   (FBC-mu68), so the consumer hands each note to the sweep before it releases the note's
//!   request and before it forgets notes again. The hold is the consumer's: it records each
//!   refusal for its rate it reads, a place's too, which holds for the venue's retry time or,
//!   when the venue states none, for the consumer's wait ([`RateHold::refused`]).
//! - **Not sent, or refused for another reason.** A cancel of ours on the market, whoever sent it,
//!   that came back [`SubmitOutcome::NotSent`], or that the venue refused for any reason but its
//!   rate, `AlreadyTerminal` or `NotFound`, may have left its order resting, so the cancel of
//!   everything is due again while an order it was to end is still live (FBC-fcf0, FBC-ky8x,
//!   decision 0192). One whose authorization
//!   had gone stale (an instrument cancel-all whose view an epoch's end took away, decision 0161)
//!   is built again at the next poll the hold allows: from the registry's state then, so by name
//!   while the view is lost. Any other (an HTTP connection that failed while opening, decision 0181
//!   item 5, no connection at all, a spent budget, a venue's refusal), and a cancel fbc-oms did not
//!   authorize or the session did not take ([`SendError`]), waits first, from the first poll that
//!   finds it, for the hold's own wait ([`RateHold::wait`]), so a venue that cannot be reached, or
//!   keeps refusing, is not asked in a tight loop. One due at once waits with any that waits: one
//!   cancel of everything covers both. The latest such refusal is [`Sweep::refusal`].
//! - **How it ends** ([`SweepEnd`]). At Start and after a reconnect
//!   ([`SweepEnd::BeforePlaces`]), once every order of ours the link holds live on the market has
//!   ended and the session takes places there ([`ExecOrders::may_place_on`]). That end says
//!   nothing of fbc-oms's own refusals: while an order not ours is shown resting on the market,
//!   fbc-oms may still refuse a place there (decision 0158). A cancel of the
//!   sweep's refused because its order already ended or is not known (`AlreadyTerminal`,
//!   `NotFound`) waits for that end. No refusal fails the sweep (decision 0192 item 4): one the
//!   venue keeps refusing keeps it waiting, and the consumer, which bounds that wait, reads why
//!   from [`Sweep::refusal`]. An order fbc-oms puts on the Unknown ladder, as it does on
//!   any `NotFound`, ends here only once the ladder resolves it: the sweep queries no order, and
//!   the consumer runs the ladder on its timer ([`Link::ladder`], FBC-2cv0). No resync
//!   holds it past the session's resync deadline, which ends the epoch (FBC-nwpr). At Stop
//!   ([`SweepEnd::AtStop`]), once every such order has ended and every request the sweep sent is
//!   answered, `may_place_on` unread: no refusal ends it early, and the consumer judges each
//!   answer ([`Sweep::outcome`]).
//! - **The consumer's part.** While a sweep runs it hands the sweep every note it reads from the
//!   link, and the link with it, before it releases the note's request or forgets notes again
//!   ([`Sweep::observe`]), and polls it at each wake and once the hold has passed
//!   ([`SweepState::Waiting`]). It places nothing on the market before a `BeforePlaces` sweep
//!   ended. The sweep keeps no timeout and reads no clock: each poll takes `now` from its caller,
//!   on the shard's monotonic clock ([`Link::now`], decision 0155 item 3), and the consumer bounds
//!   its wait.
//! - **Stop's order**, which the consumer runs: the kill switch
//!   ([`Registry::kill`](fbc_oms::Registry::kill)), the sweep, the comparison of the venue's
//!   positions with the registry's while the market lease is still held, so no other process
//!   takes the market while the consumer compares against its registry (Codex r4305979062 on PR
//!   #157), and then the disarm ([`Registry::disarm`](fbc_oms::Registry::disarm)), which releases
//!   the market's leases.
//! - **Bounds.** The hold's wait for a venue that states no retry time is the consumer's, refused
//!   zero, with no default (decision 0155 item 8).

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::time::Duration;

use fbc_core::{
    AccountKey, ClientOrderId, InstrumentId, MonoNs, NotSentReason, OrderCaps, Reject, RejectKind,
    RpcId, SubmitOutcome,
};
use fbc_oms::{
    CancelAllRefusal, CancelEverything, Intent, IssueRefusal, OrdState, PermittedCommand,
};
use fbc_runtime::ExecOrders;

use crate::link::{Link, Note};

/// The hold a request of ours refused for its rate puts on the consumer: nothing it sends for
/// the rate's sake, the sweep's cancel of everything sent again included, goes before the hold
/// passes. It reads no clock: each call takes `now` from its caller.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct RateHold {
    /// How long a refusal holds when the venue states no retry time.
    wait: Duration,
    /// When the latest hold ends, once a refusal was recorded.
    until: Option<MonoNs>,
}

/// A [`RateHold`] refused: its wait for a venue that states no retry time is zero, which would
/// send a refused request again at once.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct ZeroWait;

impl fmt::Display for ZeroWait {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the rate hold's wait when the venue states no retry time is zero")
    }
}

impl std::error::Error for ZeroWait {}

impl RateHold {
    /// A hold of `wait` for each refusal for its rate whose venue states no retry time, the
    /// consumer's (decision 0155 item 8). Refused when it is zero.
    pub fn new(wait: Duration) -> Result<RateHold, ZeroWait> {
        if wait.is_zero() {
            return Err(ZeroWait);
        }
        Ok(RateHold { wait, until: None })
    }

    /// The consumer's wait for a venue that states no retry time.
    pub fn wait(&self) -> Duration {
        self.wait
    }

    /// A request was refused for its rate at `now`: the hold lasts until `retry_after` from then,
    /// the venue's retry time, or the consumer's wait when the venue states none, and never ends
    /// sooner than a hold recorded before it. The time it holds from `now`.
    pub fn refused(&mut self, retry_after: Option<Duration>, now: MonoNs) -> Duration {
        let wait = retry_after.unwrap_or(self.wait);
        let ends = MonoNs(now.0.saturating_add(nanos(wait)));
        self.until = Some(self.until.map_or(ends, |at| at.max(ends)));
        wait
    }

    /// Whether the hold holds at `now`.
    pub fn held(&self, now: MonoNs) -> bool {
        self.until.is_some_and(|at| now < at)
    }

    /// When the latest hold ends, `None` before any refusal was recorded.
    pub fn until(&self) -> Option<MonoNs> {
        self.until
    }
}

/// `d` in nanoseconds, the largest count past `u64`'s.
fn nanos(d: Duration) -> u64 {
    u64::try_from(d.as_nanos()).unwrap_or(u64::MAX)
}

/// When a sweep ends (module documentation).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum SweepEnd {
    /// At Start and after a reconnect: once every order of ours on the market ended and the
    /// session takes places there, whatever was refused meanwhile. fbc-oms may still refuse a place
    /// there while an order not ours is shown resting on the market (decision 0158).
    BeforePlaces,
    /// At Stop: once every order of ours on the market ended and every request the sweep sent
    /// is answered, whatever the answers. Its requests are all on its market, so another
    /// market's cancel, answered or not, never holds it.
    AtStop,
}

/// How a cancel of everything cancelled.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum How {
    /// fbc-oms's instrument cancel-all of the market, with the explicit cancels beside it of our
    /// orders the venue may not hold yet.
    CancelAll,
    /// Explicit cancels of our orders on the market, and why no cancel-all was sent.
    Explicit(Why),
}

/// Why a cancel of everything sent no instrument cancel-all.
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub enum Why {
    /// The link noted a cancel not ours ([`Link::cancels_not_ours_seen`]): another program may
    /// be on the account, and an instrument cancel-all would cancel its orders too.
    NotOursSeen,
    /// fbc-oms built none, for this reason.
    Refused(CancelAllRefusal),
}

/// A request the sweep, or the Exit path ([`crate::exit`]), sent: its request id, and the orders
/// it names, in its items' order (none for an instrument cancel-all).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Sent {
    pub rpc: RpcId,
    pub names: Vec<ClientOrderId>,
}

/// Why a cancel fbc-oms built was not handed to the session.
#[derive(Debug)]
pub enum SendError {
    /// fbc-oms did not authorize it for the caller's account.
    Unauthorized(IssueRefusal),
    /// The link did not submit it: the session refused it, or the link models no such command.
    Unsubmitted(String),
}

/// What one cancel of everything sent: the requests, in order, how it cancelled, and why it
/// stopped short when a cancel was not handed over (nothing after it was sent, and the sweep
/// neither waits on nor lists the requests sent before it, and sends the cancel of everything again
/// after the hold's wait).
#[derive(Debug)]
pub struct Round {
    pub sent: Vec<Sent>,
    pub how: How,
    pub failed: Option<SendError>,
}

/// Where a sweep stands after a poll.
#[derive(Clone, Debug, PartialEq)]
pub enum SweepState {
    /// It ended ([`SweepEnd`]).
    Ended,
    /// It waits; with the cancel of everything due again, until `resend_at`: when the hold ends,
    /// and the wait of a cancel that was not sent or was refused.
    Waiting { resend_at: Option<MonoNs> },
}

/// What one poll sent, and where the sweep stands.
#[derive(Debug)]
pub struct Polled {
    /// The cancels of the sweep's market's orders that waited for their order's
    /// acknowledgement, sent, in client id order.
    pub due: Vec<Sent>,
    /// Those of them not handed over.
    pub due_failed: Vec<SendError>,
    /// The cancel of everything sent again, once a cancel refused or not sent made it due and its
    /// wait passed.
    pub resent: Option<Round>,
    pub state: SweepState,
}

/// The answers to one request the sweep sent.
#[derive(Debug)]
struct Answers {
    /// How many items it has (one for an instrument cancel-all).
    items: usize,
    /// The whole request's first answer, a report that it was not sent included.
    whole: Option<SubmitOutcome>,
    /// Each item's first answer.
    by_item: BTreeMap<u16, SubmitOutcome>,
}

impl Answers {
    /// What came of the request once it is answered: the whole request's answer, or, item by
    /// item, the first not accepted, else the first; `None` while an item is unanswered, so a
    /// batch is never judged by its first item alone.
    fn outcome(&self) -> Option<SubmitOutcome> {
        if let Some(whole) = &self.whole {
            return Some(whole.clone());
        }
        if self.by_item.len() < self.items {
            return None;
        }
        let mut answers = self.by_item.values();
        let refused = answers
            .clone()
            .find(|o| !matches!(o, SubmitOutcome::Accepted { .. }));
        refused.or_else(|| answers.next()).cloned()
    }
}

/// What a cancel that came back not sent, or refused, was to end.
#[derive(Debug)]
struct Owed {
    /// The order it names, or `None` for every order on the market (a cancel-all, or a cancel of
    /// the sweep's not handed over).
    order: Option<ClientOrderId>,
    /// Whether it waits before the cancel of everything is sent again: a stale authorization was
    /// not what stopped it.
    paced: bool,
}

/// Whether a cancel not sent for `reason` waits before it is sent again: any but one whose
/// authorization had gone stale, which the next is built without.
fn waits(reason: NotSentReason) -> bool {
    reason != NotSentReason::StaleAuthorization
}

/// One sweep of a market's orders of ours (module documentation).
#[derive(Debug)]
pub struct Sweep {
    inst: InstrumentId,
    acct: AccountKey,
    end: SweepEnd,
    /// The requests it sent, in order, but a round's that stopped short.
    sent: Vec<RpcId>,
    answers: HashMap<RpcId, Answers>,
    /// A cancel on its market was refused for its rate since the last cancel of everything.
    resend_due: bool,
    /// What each cancel that came back not sent, or refused for another reason, since then was to
    /// end. Each poll drops those whose order ended.
    owed: Vec<Owed>,
    /// When the wait of those that wait ends, from the first poll that found one.
    resend_from: Option<MonoNs>,
    /// The latest refusal of a cancel on its market, neither for its rate nor `AlreadyTerminal` or
    /// `NotFound`.
    refusal: Option<Reject>,
}

impl Sweep {
    /// Starts the sweep of `inst` that ends as `end` says: the cancel of everything of ours on
    /// it (module documentation), each cancel authorized by the link's registry for `acct` and
    /// submitted through the link to the session `orders` submits to.
    pub fn start(
        link: &mut Link,
        orders: &ExecOrders,
        acct: AccountKey,
        inst: InstrumentId,
        end: SweepEnd,
    ) -> (Sweep, Round) {
        let mut sweep = Sweep {
            inst,
            acct,
            end,
            sent: Vec::new(),
            answers: HashMap::new(),
            resend_due: false,
            owed: Vec::new(),
            resend_from: None,
            refusal: None,
        };
        let round = sweep.cancel_everything(link, orders);
        (sweep, round)
    }

    /// The requests the sweep sent, in order, but those of a round that stopped short at a
    /// cancel not handed over ([`Round::failed`]), which it leaves to the consumer.
    pub fn rpcs(&self) -> &[RpcId] {
        &self.sent
    }

    /// What came of request `rpc` of the sweep's once every item is answered: the whole
    /// request's answer (a report that it was not sent included), or, item by item, the first
    /// not accepted, else the first. `None` while an item is unanswered, so a batch is never
    /// judged by its first item alone, or for a request the sweep did not send.
    pub fn outcome(&self, rpc: RpcId) -> Option<SubmitOutcome> {
        self.answers.get(&rpc)?.outcome()
    }

    /// The latest refusal by the venue of a cancel on the sweep's market, whoever sent it, that was
    /// not for its rate, `AlreadyTerminal` or `NotFound`: what the consumer that bounds its wait
    /// reads of why the sweep has not ended (decision 0192 item 4). Kept once the cancel is sent
    /// again, once its order ended, and after the sweep ended, so it may not be what a sweep still
    /// waiting waits for: a cancel not answered yet, say.
    pub fn refusal(&self) -> Option<&Reject> {
        self.refusal.as_ref()
    }

    /// Takes `note`, read from `link`, into the sweep: an answer to one of its requests, or a
    /// report that one was not sent, is kept; one of them not sent or refused, or any request the
    /// link says is a cancel on the sweep's market ([`Link::is_cancel_on`]: the consumer's, or a
    /// Safety cancel the link sent), makes the cancel of everything due again: refused for its rate
    /// whatever its order's state, and not sent, or refused for any reason but `AlreadyTerminal`
    /// and `NotFound`, only while an order it was to end is live. A place's answer, or that of a
    /// cancel naming no order on the market, makes nothing due. The note's request must not be
    /// released yet ([`Link::release`]), nor the link's notes forgotten again since the
    /// [`Link::forget`] that handed the note over: the link then no longer says it is a cancel.
    pub fn observe(&mut self, link: &Link, note: &Note) {
        match note {
            Note::Submitted {
                rpc,
                sent: Err(reason),
            } => {
                if let Some(answers) = self.answers.get_mut(rpc) {
                    answers.whole.get_or_insert(SubmitOutcome::NotSent(*reason));
                }
                self.owe(link, *rpc, None, waits(*reason));
            }
            Note::Outcome {
                rpc,
                item,
                outcome,
                ours: true,
            } => self.answered(link, *rpc, *item, outcome),
            _ => {}
        }
    }

    /// Request `rpc`, submitted through `link`, was answered `outcome` for item `item` (`None`:
    /// the whole request).
    fn answered(&mut self, link: &Link, rpc: RpcId, item: Option<u16>, outcome: &SubmitOutcome) {
        if let Some(answers) = self.answers.get_mut(&rpc) {
            match item {
                Some(idx) => answers.by_item.entry(idx).or_insert(outcome.clone()),
                None => answers.whole.get_or_insert(outcome.clone()),
            };
        }
        let reject = match outcome {
            SubmitOutcome::Rejected(reject) => reject,
            SubmitOutcome::NotSent(reason) => return self.owe(link, rpc, item, waits(*reason)),
            _ => return,
        };
        match reject.kind {
            RejectKind::RateLimited { .. } => {
                self.resend_due |= self.on_market(link, rpc);
            }
            RejectKind::AlreadyTerminal(_) | RejectKind::NotFound => {}
            _ if self.on_market(link, rpc) => {
                self.refusal = Some(reject.clone());
                self.owe(link, rpc, item, true);
            }
            _ => {}
        }
    }

    /// Whether request `rpc` is one of the sweep's, or another cancel on its market.
    fn on_market(&self, link: &Link, rpc: RpcId) -> bool {
        self.answers.contains_key(&rpc) || link.is_cancel_on(rpc, self.inst)
    }

    /// Request `rpc`, or its item `item`, ended nothing: when it is a cancel on the market, what it
    /// was to end is due again, after the hold's own wait when `paced` holds.
    fn owe(&mut self, link: &Link, rpc: RpcId, item: Option<u16>, paced: bool) {
        if !self.on_market(link, rpc) {
            return;
        }
        let names = link.cids_of(rpc);
        let orders: Vec<Option<ClientOrderId>> = match item {
            _ if names.is_empty() => vec![None],
            None => names.into_iter().map(Some).collect(),
            Some(idx) => {
                let named = names.get(usize::from(idx));
                named.map(|cid| Some(*cid)).into_iter().collect()
            }
        };
        let owed = orders.into_iter().map(|order| Owed { order, paced });
        self.owed.extend(owed);
    }

    /// A cancel of the sweep's was not handed over: the orders on the market are due again, after
    /// the hold's own wait.
    fn not_handed_over(&mut self) {
        self.owed.push(Owed {
            order: None,
            paced: true,
        });
    }

    /// Whether the cancel of everything is due again at `now`: an order that ended needs none. The
    /// wait of what waits starts here, at the first poll that finds it.
    fn due(&mut self, link: &Link, hold: &RateHold, now: MonoNs) -> bool {
        let live = link.live_on(self.inst);
        self.owed.retain(|owed| match &owed.order {
            Some(cid) => live.contains(cid),
            None => !live.is_empty(),
        });
        if self.owed.iter().any(|owed| owed.paced) {
            let ends = MonoNs(now.0.saturating_add(nanos(hold.wait())));
            self.resend_from.get_or_insert(ends);
        } else {
            self.resend_from = None;
        }
        self.resend_due || !self.owed.is_empty()
    }

    /// The sweep at `now` on the shard's monotonic clock, under the consumer's `hold`: the
    /// cancels of its market's orders due on an acknowledgement sent, another market's left due
    /// in the registry, the cancel of everything sent again when a cancel on its market refused
    /// or not sent made it due, the hold no longer holds and its wait passed (module
    /// documentation), and where it stands.
    pub fn poll(
        &mut self,
        link: &mut Link,
        orders: &ExecOrders,
        hold: &RateHold,
        now: MonoNs,
    ) -> Polled {
        let mut polled = Polled {
            due: Vec::new(),
            due_failed: Vec::new(),
            resent: None,
            state: SweepState::Ended,
        };
        let caps = link.caps().clone();
        // The sweep's market's alone, by the market the registry records for each order: fbc-oms
        // lists every market's, and reading them clears nothing, so another market's stay due
        // for the consumer or that market's own sweep (decision 0155 item 5).
        let inst = self.inst;
        let due: Vec<ClientOrderId> = {
            let reg = link.registry();
            let on_market =
                |cid: &ClientOrderId| reg.get(*cid).is_some_and(|r| r.placed().inst == inst);
            reg.cancels_due(&caps)
                .into_iter()
                .filter(on_market)
                .collect()
        };
        // Each a single cancel, as the order's cancel permit builds it under the venue's caps: a
        // batch cancel of none of them, which fbc-oms would build under a declared batch. fbc-oms
        // lists an order due once its cancel can name it, so its permit builds the cancel; an
        // order it no longer permits a cancel of has ended, and needs none.
        let singles = OrderCaps {
            batch_cancel: None,
            ..caps.clone()
        };
        let plan = link.reg().cancel_many(&due, &singles);
        for cmd in plan.commands {
            match self.send(link, orders, cmd) {
                Ok(sent) => polled.due.push(sent),
                Err(failed) => {
                    self.not_handed_over();
                    polled.due_failed.push(failed);
                }
            }
        }
        let mut due = self.due(link, hold, now);
        let waited = self.resend_from.is_none_or(|at| at <= now);
        if due && waited && !hold.held(now) {
            self.resend_due = false;
            self.owed.clear();
            self.resend_from = None;
            polled.resent = Some(self.cancel_everything(link, orders));
            // Due again at once when the round stopped short.
            due = self.due(link, hold, now);
        }
        let gone = link.live_on(self.inst).is_empty();
        let ended = gone
            && match self.end {
                SweepEnd::BeforePlaces => orders.may_place_on(self.inst),
                SweepEnd::AtStop => self.sent.iter().all(|rpc| self.outcome(*rpc).is_some()),
            };
        if !ended {
            let resend_at = if due {
                hold.until().max(self.resend_from)
            } else {
                None
            };
            polled.state = SweepState::Waiting { resend_at };
        }
        polled
    }

    /// The cancel of everything of ours on the market (module documentation), sent.
    fn cancel_everything(&mut self, link: &mut Link, orders: &ExecOrders) -> Round {
        let caps = link.caps().clone();
        let not_ours = link.cancels_not_ours_seen();
        let everything = (!not_ours).then(|| link.reg().cancel_everything(self.inst, &caps));
        let (cmds, how) = match everything {
            Some(CancelEverything::CancelAll {
                command,
                unanswered,
            }) => {
                let mut cmds = vec![command];
                cmds.extend(unanswered.commands);
                (cmds, How::CancelAll)
            }
            // fbc-oms's own explicit cancels are dropped: building them cleared the wait of
            // each order whose acknowledgement landed, so that order is among the sweep's.
            Some(CancelEverything::Explicit { why, .. }) => {
                (self.explicit(link, &caps), How::Explicit(Why::Refused(why)))
            }
            None => (self.explicit(link, &caps), How::Explicit(Why::NotOursSeen)),
        };
        let mut round = Round {
            sent: Vec::new(),
            how,
            failed: None,
        };
        for cmd in cmds {
            match self.send(link, orders, cmd) {
                Ok(sent) => round.sent.push(sent),
                Err(failed) => {
                    round.failed = Some(failed);
                    break;
                }
            }
        }
        if round.failed.is_some() {
            self.not_handed_over();
            // Left to the consumer, which handles the round's failure (module documentation).
            for sent in &round.sent {
                self.sent.retain(|rpc| *rpc != sent.rpc);
                self.answers.remove(&sent.rpc);
            }
        }
        round
    }

    /// The explicit cancels of each order of ours the link holds live on the market with no
    /// cancel in flight or awaiting its acknowledgement, or gone Unknown (a cancel answered so is
    /// sent again), an amend in flight or not, in the order the link learnt them, as fbc-oms builds
    /// them. fbc-oms refuses a
    /// cancel's permit only for an order it does not hold or that ended, and each order here is
    /// one it holds that has not ended, so none is refused.
    fn explicit(&self, link: &mut Link, caps: &OrderCaps) -> Vec<PermittedCommand> {
        let open: Vec<ClientOrderId> = {
            let reg = link.registry();
            let free = |cid: &ClientOrderId| {
                reg.get(*cid).is_some_and(|r| {
                    let unknown = r.state() == OrdState::Unknown || r.unknown_since().is_some();
                    let cancelling = matches!(r.intent(), Intent::PendingCancel { .. });
                    !r.cancel_awaits_ack() && (!cancelling || unknown)
                })
            };
            link.live_on(self.inst).into_iter().filter(free).collect()
        };
        link.reg().cancel_many(&open, caps).commands
    }

    /// Sends `cmd` for the sweep's account ([`send_cancel`]) and waits on its answers: what was
    /// sent.
    fn send(
        &mut self,
        link: &mut Link,
        orders: &ExecOrders,
        cmd: PermittedCommand,
    ) -> Result<Sent, SendError> {
        let sent = send_cancel(link, orders, self.acct, cmd)?;
        let answers = Answers {
            items: sent.names.len().max(1),
            whole: None,
            by_item: BTreeMap::new(),
        };
        self.answers.insert(sent.rpc, answers);
        self.sent.push(sent.rpc);
        Ok(sent)
    }
}

/// Authorizes `cmd`, a cancel fbc-oms built, for `acct` and submits it through the link to the
/// session `orders` reaches: what was sent.
pub(crate) fn send_cancel(
    link: &mut Link,
    orders: &ExecOrders,
    acct: AccountKey,
    cmd: PermittedCommand,
) -> Result<Sent, SendError> {
    let auth = link
        .reg()
        .authorize(acct, cmd)
        .map_err(SendError::Unauthorized)?;
    let rpc = link.submit(orders, auth).map_err(SendError::Unsubmitted)?;
    let names = link.cids_of(rpc);
    Ok(Sent { rpc, names })
}
