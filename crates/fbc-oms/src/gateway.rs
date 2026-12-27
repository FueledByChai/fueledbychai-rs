//! The gateway traits (design §4.8, as decision 0045 refines it): what submits commands to a
//! venue, whether the live gateway (runtime, exec codec and signer), the simulated venue, or a
//! [`ManagedGateway`] for a venue reachable only through a vendor SDK that owns its own socket
//! (journaled at the event level; using one needs a decision record first, 0002).
//!
//! An order-affecting command reaches a gateway only as an [`Authorization`] this crate issued
//! after its caps and the kill switch (0013 rule 2, 0012), which [`OrderGateway::submit`]
//! consumes. The gateway takes it over ([`Authorization::hand_over`]) before it checks it at
//! submit, encodes it or reports anything of it: dropped before then, it releases its orders
//! (decision 0152). A command that affects no order (a query, a fee query, a dead-man refresh,
//! turning cancel-on-disconnect on) goes through [`OrderGateway::submit_control`] as a
//! [`ControlCommand`], which cannot carry an order-affecting one. The traits live here, not in
//! `fbc-core`, because `fbc-core` cannot name this crate's types; a gateway's crate depends on
//! `fbc-oms`, never the reverse.

use core::time::Duration;

use fbc_core::{
    AccountKey, DeadManTimer, EncodeCtx, PathStamps, QueryOrder, SubmitHandle, VenueCommand,
};

use crate::Authorization;

/// A command that affects no order, which a gateway takes without an authorization.
///
/// There is no variant for turning cancel-on-disconnect off: that removes the protection every
/// resting order relies on, and no record yet says who may ask for it (decision 0045).
#[derive(Clone, Eq, PartialEq, Hash, Debug)]
pub enum ControlCommand {
    /// Query one order, as the Unknown ladder does (0005).
    Query(QueryOrder),
    /// Ask for the account's fee rates.
    FeeQuery,
    /// Start or restart the venue's dead-man timer `timer` for `ttl`
    /// ([`VenueCommand::RefreshDeadMan`]). An order-entry session refreshes the timers it is
    /// given authority for from its own turn, and reports one a consumer submits
    /// `NotSent(Unsupported)` (decision 0182 item 7); a gateway of another kind may take it.
    RefreshDeadMan {
        /// The timer it sets: an instrument's, or the account's.
        timer: DeadManTimer,
        /// The timer's length.
        ttl: Duration,
    },
    /// Turn the venue's cancel-on-disconnect protection on.
    ArmCancelOnDisconnect,
}

impl ControlCommand {
    /// The venue command a codec encodes for it.
    pub fn into_command(self) -> VenueCommand {
        match self {
            ControlCommand::Query(query) => VenueCommand::Query(query),
            ControlCommand::FeeQuery => VenueCommand::FeeQuery,
            ControlCommand::RefreshDeadMan { timer, ttl } => {
                VenueCommand::RefreshDeadMan { timer, ttl }
            }
            ControlCommand::ArmCancelOnDisconnect => VenueCommand::ArmCancelOnDisconnect(true),
        }
    }
}

/// Submits commands for accounts: the live gateway, the simulated venue, a managed gateway.
///
/// `t` carries the command's path marks (0034): a live gateway marks
/// [`PathStage::Encode`](fbc_core::PathStage::Encode) around its call to
/// [`ExecCodec::encode`](fbc_core::ExecCodec::encode), which it hands `t` to mark its signer
/// calls, and its runtime marks [`PathStage::Write`](fbc_core::PathStage::Write) around the
/// socket write.
pub trait OrderGateway {
    /// Submits the order-affecting command `fbc-oms` authorized, for the account and market the
    /// authorization names. The authorization is spent: it is never submitted twice. The
    /// gateway takes it over ([`Authorization::hand_over`]) before it runs the check at submit
    /// ([`Handed::check_at_submit`](crate::Handed::check_at_submit)), encodes the command or
    /// reports anything of it, and reports what became of it (decision 0152). Its caller
    /// records the report of an amend, a cancel or a tombstone
    /// ([`Registry::amend_sent`](crate::Registry::amend_sent),
    /// [`Registry::cancel_sent`](crate::Registry::cancel_sent),
    /// [`Registry::tombstone_sent`](crate::Registry::tombstone_sent), or the not-sent outcome)
    /// right after the call returns, before the registry's next
    /// [`Registry::retain_ended`](crate::Registry::retain_ended): the authorization's handle
    /// keeps the orders it names only until it is dropped (decision 0157 item 3d).
    fn submit(
        &mut self,
        auth: Authorization,
        ctx: &EncodeCtx,
        t: &mut PathStamps<'_>,
    ) -> SubmitHandle;

    /// Submits a command that affects no order.
    fn submit_control(
        &mut self,
        acct: AccountKey,
        cmd: ControlCommand,
        ctx: &EncodeCtx,
        t: &mut PathStamps<'_>,
    ) -> SubmitHandle;
}

/// A gateway for a venue reachable only through a vendor SDK that owns its own socket. It emits
/// the same execution events and is journaled at the event level, so its replay is event-level,
/// not frame-level. Using one needs its own decision record first (0002).
pub trait ManagedGateway: OrderGateway + Send {}

#[cfg(test)]
mod tests {
    use super::*;
    use fbc_core::{InstrumentId, OrderRef};

    use crate::common;

    #[test]
    fn a_control_command_encodes_as_the_venue_command_it_names() {
        let query = QueryOrder {
            target: OrderRef::Client(common::cid()),
            inst: InstrumentId::new(1),
            placement_nonce: Some(4),
        };
        let cases = [
            (
                ControlCommand::Query(query.clone()),
                VenueCommand::Query(query),
            ),
            (ControlCommand::FeeQuery, VenueCommand::FeeQuery),
            (
                ControlCommand::RefreshDeadMan {
                    timer: DeadManTimer::Instrument(InstrumentId::new(3)),
                    ttl: Duration::from_secs(30),
                },
                VenueCommand::RefreshDeadMan {
                    timer: DeadManTimer::Instrument(InstrumentId::new(3)),
                    ttl: Duration::from_secs(30),
                },
            ),
            (
                ControlCommand::ArmCancelOnDisconnect,
                VenueCommand::ArmCancelOnDisconnect(true),
            ),
        ];
        for (control, venue) in cases {
            assert_eq!(control.into_command(), venue);
        }
    }
}
