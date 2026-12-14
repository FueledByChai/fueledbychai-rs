//! The Exit path (FBC-aaeu, decision 0172): on a market in Exit, it cancels each order of ours
//! the consumer's planner does not hold that Exit's admission refuses as it rests. fbc-oms's
//! [`ExecutionPlanner`] cancels the ones it holds (decision 0168) and never changes another; this
//! path ends the others, so an owner's Flatten or Wind-down is not stalled by an order the
//! consumer placed itself, one an earlier run left, or an orphan. An order Exit admits as it
//! rests is left, and an order not ours is never named (decision 0158).
//!
//! - **Two forms that judge alike** (decision 0172 item 3). [`build_unheld`] builds and
//!   authorizes the cancels and submits nothing, for a consumer on fbc-runtime's shard host to
//!   push on its `Ladder`; [`cancel_unheld`] submits each through [`Link::submit`], for a
//!   consumer off it.
//! - **What each call does.** It lists the orders of ours on the market that Exit refuses
//!   ([`Registry::exit_refused_on`](fbc_oms::Registry::exit_refused_on)) less those the planner
//!   holds ([`ExecutionPlanner::holds`]). While the session does not place
//!   ([`ExecOrders::may_place`]) it does nothing more: the epoch's resync may not be applied yet,
//!   and on a venue whose cancel-on-disconnect arm does not cover the orders already open the
//!   link's Safety cancels go out only in the session call that lets the epoch place (decision
//!   0080). Otherwise it leaves out each order whose cancel is in flight, in the registry or in
//!   the link ([`Link::cancel_in_flight`]); in [`ExitCall::skip`]; whose place the session has not
//!   reported sent, so no cancel reaches the venue before its place; that no cancel can name yet
//!   ([`Registry::cancel_can_name`](fbc_oms::Registry::cancel_can_name)), which marks nothing; and,
//!   while the consumer's [`RateHold`] holds, whose cancel would be a resend. It builds explicit
//!   cancels of the rest by [`Registry::cancel_many`](fbc_oms::Registry::cancel_many), batched as
//!   the venue's cancel-many declares, never a cancel-all. At the first cancel not authorized, or
//!   not submitted, it stops and says why; what it built after that one is dropped, and built
//!   again at the next call. Each list it gives says which orders went where.
//! - **What blocks a cancel** (item 4): no cap and no kill switch, and it needs no lease. The hold
//!   delays only a resend, never an order's first cancel.
//! - **When the consumer runs it** (items 5 and 8): from its own turn (a `Decide::decide` on the
//!   shard host, a round of its own loop off it), never inside a session's handler call or the
//!   wake [`LinkHandler`](crate::link::LinkHandler) calls: a path run in the call that lets an
//!   epoch place would cancel an order the link's Safety cancel then cancels again. On each
//!   market in Exit: at the owner's Flatten or Wind-down, in the turn of each planner pass, after
//!   each `ExecutionPlanner::on_fill` (from one [`Link::take_markets_filled`]; one run in a wake
//!   has the path run at the next turn), and after each resync applied
//!   ([`Note::Resynced`](crate::link::Note::Resynced)). Within a turn it runs last: after the
//!   sweep ([`crate::sweep`]) when there is one, the cancels `Registry::cancels_due` names,
//!   fbc-oms's `cancel_orphans`, and the pass's or `on_fill`'s own commands. Off the shard host
//!   their cancels are in flight in the link by then; on it, where they still wait on the ladder,
//!   the orders they name, or every order of ours on the market for an instrument cancel-all, go
//!   in [`ExitCall::skip`], and the path's authorizations go on the ladder with the pass's
//!   commands, each recorded through [`Link::host_submitted`] from `Decide::submitted`.
//! - **One planner a market and account.** The path and the planner never name the same order when
//!   the path is given the planner that plans the market for the account, whichever runs first in
//!   a turn; an order another planner holds is judged unheld. Once an order the path cancelled has
//!   ended, the planner's next pass places again each level that Exit then admits (item 6).
//! - It keeps no state between calls, reads no clock, waits on nothing and has no end: its answers
//!   are the consumer's to read, as notes, as any request's are, and the consumer records in its
//!   hold each refusal for its rate it reads (item 7).

use fbc_core::{AccountKey, ClientOrderId, InstrumentId, MonoNs};
use fbc_oms::{
    Authorization, ExecutionPlanner, ExitRefusal, Intent, OrdState, OrderRecord, PermittedCommand,
};
use fbc_runtime::ExecOrders;

use crate::link::Link;
use crate::sweep::{RateHold, SendError, Sent, send_cancel};

/// What one call of the path judges by ([`build_unheld`], [`cancel_unheld`]).
#[derive(Clone, Copy, Debug)]
pub struct ExitCall<'a> {
    /// The account, the one the link's registry and the session trade.
    pub acct: AccountKey,
    /// The market.
    pub inst: InstrumentId,
    /// The consumer's hold after refusals for its rate, as the sweep reads it: it delays only a
    /// resend here.
    pub hold: RateHold,
    /// Now, on the shard's monotonic clock ([`Link::now`]).
    pub now: MonoNs,
    /// The orders the consumer's other cancels of this turn name or, an instrument cancel-all,
    /// cover, that the link does not yet hold: on the shard host, those waiting on its ladder.
    pub skip: &'a [ClientOrderId],
}

/// An order of ours the planner does not hold that Exit's admission refuses as it rests, and why.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExitJudged {
    pub cid: ClientOrderId,
    pub refusal: ExitRefusal,
}

/// What [`build_unheld`] judged and built. Each order of [`ExitBuild::refused`], while the session
/// places, is named by an authorization, left out in one of the lists, the first that fits it in
/// their order here, named by the cancel that [`ExitBuild::failed`], or by one built after that.
#[derive(Debug)]
pub struct ExitBuild {
    /// Whether the session placed: nothing is built, nor any list but `refused` filled, while it
    /// does not.
    pub placed: bool,
    /// Every order to end now, in client id order, whatever the hold and whether or not the
    /// session placed.
    pub refused: Vec<ExitJudged>,
    /// The cancels built, each authorized for the account, for the consumer to submit: dropped,
    /// one holds nothing, and its orders are cancelled by the next call.
    pub auths: Vec<Authorization>,
    /// Left out: a cancel of ours may still end it.
    pub in_flight: Vec<ClientOrderId>,
    /// Left out: in [`ExitCall::skip`].
    pub skipped: Vec<ClientOrderId>,
    /// Left out: its place was not reported sent.
    pub unsent: Vec<ClientOrderId>,
    /// Left out: no cancel can name it yet.
    pub unnamed: Vec<ClientOrderId>,
    /// Left out: its cancel would be a resend while the hold holds.
    pub held: Vec<ClientOrderId>,
    /// When the hold ends, while `held` names an order.
    pub held_until: Option<MonoNs>,
    /// The first cancel not authorized: the orders it names, and why. Nothing after it was.
    pub failed: Option<(Vec<ClientOrderId>, SendError)>,
}

/// What [`cancel_unheld`] judged and sent, its lists as [`ExitBuild`]'s.
#[derive(Debug)]
pub struct ExitRound {
    /// Whether the session placed: nothing is sent, nor any list but `refused` filled, while it
    /// does not.
    pub placed: bool,
    /// Every order to end now, in client id order, whatever the hold and whether or not the
    /// session placed.
    pub refused: Vec<ExitJudged>,
    /// The requests sent, in order, with the orders each names.
    pub sent: Vec<Sent>,
    /// Left out: a cancel of ours may still end it.
    pub in_flight: Vec<ClientOrderId>,
    /// Left out: in [`ExitCall::skip`].
    pub skipped: Vec<ClientOrderId>,
    /// Left out: its place was not reported sent.
    pub unsent: Vec<ClientOrderId>,
    /// Left out: no cancel can name it yet.
    pub unnamed: Vec<ClientOrderId>,
    /// Left out: its cancel would be a resend while the hold holds.
    pub held: Vec<ClientOrderId>,
    /// When the hold ends, while `held` names an order.
    pub held_until: Option<MonoNs>,
    /// The first cancel not authorized or not submitted: the orders it names, and why. Nothing
    /// after it was.
    pub failed: Option<(Vec<ClientOrderId>, SendError)>,
}

/// Builds and authorizes a cancel of each order of ours on the call's market that `planner`, the
/// one that plans the market for the account (`None` where none does), does not hold and Exit
/// refuses as it rests, but those the module documentation leaves out, and submits nothing: the
/// consumer pushes each authorization on its shard host's ladder with its pass's commands.
/// `orders` is the account's session that carries its orders.
pub fn build_unheld(
    link: &mut Link,
    orders: &ExecOrders,
    planner: Option<&ExecutionPlanner>,
    call: &ExitCall<'_>,
) -> ExitBuild {
    let (judged, commands) = judge(link, orders, planner, call);
    let (auths, failed) = hand_over(link, commands, |link, cmd| {
        let auth = link.reg().authorize(call.acct, cmd);
        auth.map_err(SendError::Unauthorized)
    });
    ExitBuild {
        placed: judged.placed,
        refused: judged.refused,
        auths,
        in_flight: judged.in_flight,
        skipped: judged.skipped,
        unsent: judged.unsent,
        unnamed: judged.unnamed,
        held: judged.held,
        held_until: judged.held_until,
        failed,
    }
}

/// Builds the cancels [`build_unheld`] builds and submits each through the link to the session
/// `orders` reaches: for a consumer off the shard host, once its pass's or `on_fill`'s commands
/// are submitted.
pub fn cancel_unheld(
    link: &mut Link,
    orders: &ExecOrders,
    planner: Option<&ExecutionPlanner>,
    call: &ExitCall<'_>,
) -> ExitRound {
    let (judged, commands) = judge(link, orders, planner, call);
    let (sent, failed) = hand_over(link, commands, |link, cmd| {
        send_cancel(link, orders, call.acct, cmd)
    });
    ExitRound {
        placed: judged.placed,
        refused: judged.refused,
        sent,
        in_flight: judged.in_flight,
        skipped: judged.skipped,
        unsent: judged.unsent,
        unnamed: judged.unnamed,
        held: judged.held,
        held_until: judged.held_until,
        failed,
    }
}

/// What both forms judge before either hands a cancel over.
#[derive(Default)]
struct Judged {
    placed: bool,
    refused: Vec<ExitJudged>,
    in_flight: Vec<ClientOrderId>,
    skipped: Vec<ClientOrderId>,
    unsent: Vec<ClientOrderId>,
    unnamed: Vec<ClientOrderId>,
    held: Vec<ClientOrderId>,
    held_until: Option<MonoNs>,
}

/// The orders to end now, where each left out went, and the cancels of the rest, none authorized
/// (decision 0172 item 3 (a) to (d)).
fn judge(
    link: &mut Link,
    orders: &ExecOrders,
    planner: Option<&ExecutionPlanner>,
    call: &ExitCall<'_>,
) -> (Judged, Vec<PermittedCommand>) {
    let mut judged = Judged {
        placed: orders.may_place(),
        ..Judged::default()
    };
    let held = |cid| planner.is_some_and(|p| p.holds(call.acct, call.inst, cid));
    let refused = link.reg().exit_refused_on(call.inst).into_iter();
    judged.refused = refused
        .filter(|(cid, _)| !held(*cid))
        .map(|(cid, refusal)| ExitJudged { cid, refusal })
        .collect();
    if !judged.placed {
        return (judged, Vec::new());
    }
    let caps = link.caps().clone();
    let reg = link.registry();
    let is = |cid, what: fn(&OrderRecord) -> bool| reg.get(cid).is_some_and(what);
    let mut free = Vec::new();
    for &ExitJudged { cid, .. } in &judged.refused {
        let pending = is(cid, |r| matches!(r.intent(), Intent::PendingCancel { .. }));
        let unsent = is(cid, |r| {
            r.state() == OrdState::PendingNew && r.sent_at().is_none()
        });
        let list = if pending || link.cancel_in_flight(cid, call.now) {
            &mut judged.in_flight
        } else if call.skip.contains(&cid) {
            &mut judged.skipped
        } else if unsent {
            &mut judged.unsent
        } else if !reg.cancel_can_name(cid, &caps) {
            &mut judged.unnamed
        } else if call.hold.held(call.now) && is(cid, |r| r.cancels_sent() > 0) {
            judged.held_until = call.hold.until();
            &mut judged.held
        } else {
            &mut free
        };
        list.push(cid);
    }
    let commands = link.reg().cancel_many(&free, &caps).commands;
    (judged, commands)
}

/// Hands each of `commands` over as `one` does, in order, up to the first it does not: what it
/// gave for each, and that one's orders with why. Those after it drop, holding nothing (decision
/// 0152), and are built again at the next call.
fn hand_over<T>(
    link: &mut Link,
    commands: Vec<PermittedCommand>,
    one: impl Fn(&mut Link, PermittedCommand) -> Result<T, SendError>,
) -> (Vec<T>, Option<(Vec<ClientOrderId>, SendError)>) {
    let mut handed = Vec::new();
    for cmd in commands {
        let names = link.names_in(cmd.command());
        match one(link, cmd) {
            Ok(over) => handed.push(over),
            Err(why) => return (handed, Some((names, why))),
        }
    }
    (handed, None)
}
