//! What the consumer gives an order-entry session behind a venue's dead-man timer (decision
//! 0182): the timer's length, the refresh interval and the margin ([`DeadManSettings`], item 3),
//! and its explicit authority for the markets whose timers the session sets
//! ([`DeadManAuthority`], item 12). A session on a venue whose protection is
//! [`CancelOnDisconnect::DeadMan`] requires both, with no default, and refuses them, before
//! anything is planned or opened, as [`DeadManRefusal`] says; a session on any other venue
//! refuses either, since nothing would read it.

use core::fmt;
use core::time::Duration;

use fbc_core::{AccountKey, CancelOnDisconnect, InstrumentId};

use crate::exec_gate::DeadManPlan;

/// The consumer's numbers for a session behind a venue's dead-man timer (decision 0182 item 3).
/// No `Default`: each is the consumer's choice (0009).
///
/// The session wakes for a refresh, and for a protection's end, on the monotonic clock, which a
/// host that sleeps may stop. After such a sleep one due on the wall clock alone is acted on at
/// the session's next input or timer, whatever it is; until then nothing is placed past a
/// margin, since each place, batch and amend is judged on both clocks as it is encoded (item 5).
#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash)]
pub struct DeadManSettings {
    /// The timer's length each refresh asks for: within the venue's declared `min_ttl` to
    /// `max_ttl`, and one the venue's frame can state exactly, since a codec refuses any other
    /// `Unencodable` rather than round it, which fails every epoch's first refresh. After a
    /// crash, a hang or a lost network the orders rest this long after the last refresh (item
    /// 11).
    pub length: Duration,
    /// How long after a refresh's start the session writes the market's next one. Each refresh's
    /// own request deadline must not be longer, or the session ends with
    /// [`ExecSessionError::RefreshOutlastsInterval`](crate::ExecSessionError::RefreshOutlastsInterval).
    pub interval: Duration,
    /// How long before a market's protection ends it takes no place, batch or amend (item 5): a
    /// command whose own request deadline is longer is `NotSent(Unencodable)`, and so is one the
    /// venue may hold before it rests, where that deadline and the caps' `speed_bump.delay`
    /// together are longer (decision 0190). Such a refusal is in no count of the session's.
    pub margin: Duration,
}

/// The consumer's explicit authority for a dead-man timer to cancel every order the account
/// rests on each market it names, whoever placed it (decision 0182 item 12), as
/// [`AccountWideCodAuthority`](crate::AccountWideCodAuthority) is for an account-wide arm
/// (0121). The consumer obtains it from the account's owner; nothing infers it from a lease. Each
/// market must be one the session's spec table holds, or the session is refused
/// ([`DeadManRefusal::UnlistedMarket`]). The session sets a timer on these markets alone: a
/// place, a batch or an amend on any other is `NotSent(Unencodable)`, and an order of ours
/// resting on another is covered by none and told as unprotected
/// ([`ExecHandler::on_unprotected`](crate::ExecHandler::on_unprotected)).
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DeadManAuthority {
    account: AccountKey,
    markets: Vec<InstrumentId>,
}

impl DeadManAuthority {
    /// Records the owner's authority for `account` on `markets`, each once, in the order first
    /// named: the order the session refreshes them in.
    pub fn new(account: AccountKey, markets: impl IntoIterator<Item = InstrumentId>) -> Self {
        let mut named = Vec::new();
        for inst in markets {
            if !named.contains(&inst) {
                named.push(inst);
            }
        }
        DeadManAuthority {
            account,
            markets: named,
        }
    }

    /// The account it is for.
    pub fn account(&self) -> AccountKey {
        self.account
    }

    /// The markets it names, each once, in the order first named.
    pub fn markets(&self) -> &[InstrumentId] {
        &self.markets
    }
}

/// Why a session behind a venue's dead-man timer was refused at construction, with nothing
/// planned or opened (decision 0182 items 3 and 12).
#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash)]
pub enum DeadManRefusal {
    /// The venue's protection is a dead-man timer and the consumer gave no settings.
    NoSettings,
    /// The venue's protection is a dead-man timer and the consumer gave no authority.
    NoAuthority,
    /// Settings or an authority were given for a venue whose protection is no dead-man timer,
    /// which nothing would read.
    NotDeadMan,
    /// The timer's length is zero.
    ZeroLength,
    /// The refresh interval is zero.
    ZeroInterval,
    /// The margin is zero.
    ZeroMargin,
    /// The authority is for another account than the session's (as 0121 refuses one).
    OtherAccount,
    /// The authority names no market.
    NoMarket,
    /// The authority names `inst`, which the session's spec table does not hold, so no codec
    /// could name it in a refresh and no epoch would ever place.
    UnlistedMarket { inst: InstrumentId },
    /// The length is outside the venue's declared range, both ends included.
    LengthOutOfRange {
        min_ttl: Duration,
        max_ttl: Duration,
    },
    /// Twice the interval plus the margin is more than the length, which would leave one failed
    /// refresh no time to be made good.
    NoRoom,
}

impl fmt::Display for DeadManRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DeadManRefusal::NoSettings => {
                f.write_str("a dead-man timer needs the consumer's length, interval and margin")
            }
            DeadManRefusal::NoAuthority => f.write_str(
                "a dead-man timer needs the consumer's explicit authority for its markets",
            ),
            DeadManRefusal::NotDeadMan => f.write_str(
                "dead-man settings or authority were given for a venue with no dead-man timer",
            ),
            DeadManRefusal::ZeroLength => f.write_str("the dead-man timer's length is zero"),
            DeadManRefusal::ZeroInterval => f.write_str("the dead-man refresh interval is zero"),
            DeadManRefusal::ZeroMargin => f.write_str("the dead-man margin is zero"),
            DeadManRefusal::OtherAccount => {
                f.write_str("the dead-man authority is for another account")
            }
            DeadManRefusal::NoMarket => f.write_str("the dead-man authority names no market"),
            DeadManRefusal::UnlistedMarket { inst } => write!(
                f,
                "the dead-man authority names instrument {}, which the spec table does not hold",
                inst.get()
            ),
            DeadManRefusal::LengthOutOfRange { min_ttl, max_ttl } => write!(
                f,
                "the dead-man timer's length is outside the venue's range of {min_ttl:?} to \
                 {max_ttl:?}"
            ),
            DeadManRefusal::NoRoom => f.write_str(
                "twice the dead-man refresh interval plus the margin is more than the length",
            ),
        }
    }
}

/// The plan a session behind `cod` refreshes by, from the consumer's `settings` and `authority`
/// for the session's account `acct` (`None` for a decoder replay, which names no account),
/// `listed` saying whether its spec table holds an instrument: `None` for a venue with no
/// dead-man timer, given neither; otherwise refused as [`DeadManRefusal`] says, checked in its
/// order.
pub(crate) fn plan(
    cod: CancelOnDisconnect,
    settings: Option<DeadManSettings>,
    authority: Option<&DeadManAuthority>,
    acct: Option<AccountKey>,
    listed: impl Fn(InstrumentId) -> bool,
) -> Result<Option<DeadManPlan>, DeadManRefusal> {
    let CancelOnDisconnect::DeadMan { min_ttl, max_ttl } = cod else {
        return match settings.is_some() || authority.is_some() {
            true => Err(DeadManRefusal::NotDeadMan),
            false => Ok(None),
        };
    };
    let settings = settings.ok_or(DeadManRefusal::NoSettings)?;
    let authority = authority.ok_or(DeadManRefusal::NoAuthority)?;
    let DeadManSettings {
        length,
        interval,
        margin,
    } = settings;
    if length.is_zero() {
        return Err(DeadManRefusal::ZeroLength);
    }
    if interval.is_zero() {
        return Err(DeadManRefusal::ZeroInterval);
    }
    if margin.is_zero() {
        return Err(DeadManRefusal::ZeroMargin);
    }
    if acct.is_some_and(|acct| acct != authority.account) {
        return Err(DeadManRefusal::OtherAccount);
    }
    if authority.markets.is_empty() {
        return Err(DeadManRefusal::NoMarket);
    }
    if let Some(&inst) = authority.markets.iter().find(|inst| !listed(**inst)) {
        return Err(DeadManRefusal::UnlistedMarket { inst });
    }
    if !(min_ttl..=max_ttl).contains(&length) {
        return Err(DeadManRefusal::LengthOutOfRange { min_ttl, max_ttl });
    }
    let needed = interval
        .checked_mul(2)
        .and_then(|twice| twice.checked_add(margin));
    if needed.is_none_or(|needed| needed > length) {
        return Err(DeadManRefusal::NoRoom);
    }
    Ok(Some(DeadManPlan {
        markets: authority.markets.clone(),
        length,
        interval,
        margin,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    const ACCT: AccountKey = AccountKey::new(1);
    const A: InstrumentId = InstrumentId::new(7);
    const B: InstrumentId = InstrumentId::new(8);

    /// The markets of the session's spec table.
    fn listed(inst: InstrumentId) -> bool {
        inst == A || inst == B
    }

    fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    fn timer() -> CancelOnDisconnect {
        CancelOnDisconnect::DeadMan {
            min_ttl: secs(5),
            max_ttl: secs(900),
        }
    }

    fn settings(length: u64, interval: u64, margin: u64) -> DeadManSettings {
        DeadManSettings {
            length: secs(length),
            interval: secs(interval),
            margin: secs(margin),
        }
    }

    fn check(
        cod: CancelOnDisconnect,
        settings: Option<DeadManSettings>,
        authority: Option<DeadManAuthority>,
    ) -> Result<Option<DeadManPlan>, DeadManRefusal> {
        plan(cod, settings, authority.as_ref(), Some(ACCT), listed)
    }

    #[test]
    fn an_authority_names_each_market_once_in_the_order_first_named() {
        let authority = DeadManAuthority::new(ACCT, [B, A, B]);
        assert_eq!(authority.account(), ACCT);
        assert_eq!(authority.markets(), &[B, A]);
    }

    #[test]
    fn a_dead_man_venue_takes_settings_and_authority_that_leave_room_for_a_failed_refresh() {
        let authority = Some(DeadManAuthority::new(ACCT, [A, B]));
        // Twice the interval plus the margin is exactly the length: room for one failure.
        let plan = check(timer(), Some(settings(30, 10, 10)), authority).unwrap();
        let plan = plan.unwrap();
        assert_eq!(plan.markets, vec![A, B]);
        assert_eq!(
            (plan.length, plan.interval, plan.margin),
            (secs(30), secs(10), secs(10))
        );
        // Both ends of the venue's range are lengths it takes.
        for length in [5, 900] {
            let authority = Some(DeadManAuthority::new(ACCT, [A]));
            let fits = settings(length, 1, 1);
            assert!(check(timer(), Some(fits), authority).unwrap().is_some());
        }
        // A replay names no account, so the authority's is not checked.
        let other = DeadManAuthority::new(AccountKey::new(2), [A]);
        let replayed = plan_for_replay(Some(settings(30, 10, 10)), &other);
        assert!(replayed.unwrap().is_some());
    }

    fn plan_for_replay(
        settings: Option<DeadManSettings>,
        authority: &DeadManAuthority,
    ) -> Result<Option<DeadManPlan>, DeadManRefusal> {
        plan(timer(), settings, Some(authority), None, listed)
    }

    #[test]
    fn each_refusal_is_checked_in_its_order() {
        let ok = || Some(DeadManAuthority::new(ACCT, [A]));
        let fits = Some(settings(30, 10, 10));
        assert_eq!(check(timer(), None, ok()), Err(DeadManRefusal::NoSettings));
        assert_eq!(check(timer(), None, None), Err(DeadManRefusal::NoSettings));
        assert_eq!(check(timer(), fits, None), Err(DeadManRefusal::NoAuthority));
        let zero = [
            (settings(0, 10, 10), DeadManRefusal::ZeroLength),
            (settings(30, 0, 10), DeadManRefusal::ZeroInterval),
            (settings(30, 10, 0), DeadManRefusal::ZeroMargin),
        ];
        for (settings, refusal) in zero {
            assert_eq!(check(timer(), Some(settings), ok()), Err(refusal));
        }
        let other = Some(DeadManAuthority::new(AccountKey::new(2), [A]));
        assert_eq!(
            check(timer(), fits, other),
            Err(DeadManRefusal::OtherAccount)
        );
        let none = Some(DeadManAuthority::new(ACCT, []));
        assert_eq!(check(timer(), fits, none), Err(DeadManRefusal::NoMarket));
        // Checked before the length: the settings of the second are out of the venue's range.
        let unlisted = DeadManRefusal::UnlistedMarket {
            inst: InstrumentId::new(9),
        };
        for settings in [fits, Some(settings(4, 1, 1))] {
            let named = DeadManAuthority::new(ACCT, [A, InstrumentId::new(9), B]);
            assert_eq!(check(timer(), settings, Some(named)), Err(unlisted));
        }
        let range = DeadManRefusal::LengthOutOfRange {
            min_ttl: secs(5),
            max_ttl: secs(900),
        };
        for length in [4, 901] {
            let out = Some(settings(length, 1, 1));
            assert_eq!(check(timer(), out, ok()), Err(range));
        }
        // One second short of room for a failed refresh, and an interval whose double overflows.
        let tight = Some(settings(30, 10, 11));
        assert_eq!(check(timer(), tight, ok()), Err(DeadManRefusal::NoRoom));
        let huge = DeadManSettings {
            length: secs(30),
            interval: Duration::MAX,
            margin: secs(1),
        };
        assert_eq!(
            check(timer(), Some(huge), ok()),
            Err(DeadManRefusal::NoRoom)
        );
    }

    #[test]
    fn a_venue_with_no_dead_man_timer_takes_neither_settings_nor_authority() {
        let others = [
            CancelOnDisconnect::None,
            CancelOnDisconnect::PerConnection {
                rearm_on_reconnect: true,
                covers_open_orders: false,
                offers_disarm: true,
            },
            CancelOnDisconnect::AccountWide {
                offers_disarm: false,
            },
        ];
        for cod in others {
            assert_eq!(check(cod, None, None), Ok(None));
            let given = Some(settings(30, 10, 10));
            assert_eq!(check(cod, given, None), Err(DeadManRefusal::NotDeadMan));
            let authority = Some(DeadManAuthority::new(ACCT, [A]));
            assert_eq!(check(cod, None, authority), Err(DeadManRefusal::NotDeadMan));
        }
    }

    #[test]
    fn each_refusal_reads_as_its_cause() {
        let range = DeadManRefusal::LengthOutOfRange {
            min_ttl: secs(5),
            max_ttl: secs(900),
        };
        let all = [
            (DeadManRefusal::NoSettings, "length, interval and margin"),
            (DeadManRefusal::NoAuthority, "explicit authority"),
            (DeadManRefusal::NotDeadMan, "no dead-man timer"),
            (DeadManRefusal::ZeroLength, "length is zero"),
            (DeadManRefusal::ZeroInterval, "interval is zero"),
            (DeadManRefusal::ZeroMargin, "margin is zero"),
            (DeadManRefusal::OtherAccount, "another account"),
            (DeadManRefusal::NoMarket, "no market"),
            (
                DeadManRefusal::UnlistedMarket { inst: A },
                "instrument 7, which the spec table does not hold",
            ),
            (range, "range of 5s to 900s"),
            (
                DeadManRefusal::NoRoom,
                "plus the margin is more than the length",
            ),
        ];
        for (refusal, said) in all {
            assert!(refusal.to_string().contains(said), "{refusal}");
        }
    }
}
