//! What the consumer gives an order-entry session behind a venue's dead-man timer (decision
//! 0182): the timer's length, the refresh interval and the margin ([`DeadManSettings`], item 3),
//! and its explicit authority for the markets whose timers the session sets
//! ([`DeadManAuthority`], item 12), or for the whole account where the venue's one timer covers it
//! (decision 0196), which takes the account's [`AccountLease`] too. A session on a venue whose
//! protection is [`CancelOnDisconnect::DeadMan`] requires them, with no default, and refuses them,
//! before anything is planned or opened, as [`DeadManRefusal`] says; a session on any other venue
//! refuses any of them, since nothing would read it.

use core::fmt;
use core::time::Duration;

use fbc_core::{
    AccountKey, AccountLease, CancelOnDisconnect, DeadManScope, InstrumentId, NonceScope,
};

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
    /// How long after a refresh's start the session writes the timer's next one. Each refresh's
    /// own request deadline must not be longer, or the session ends with
    /// [`ExecSessionError::RefreshOutlastsInterval`](crate::ExecSessionError::RefreshOutlastsInterval).
    pub interval: Duration,
    /// How long before its protection ends a market takes no place, batch or amend (item 5): a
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
///
/// A venue whose one timer covers the whole account takes an authority for the account instead
/// ([`DeadManAuthority::for_account`], decision 0196), and refuses one for markets, as a venue
/// with a timer for each instrument refuses one for an account.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct DeadManAuthority {
    account: AccountKey,
    markets: Vec<InstrumentId>,
    /// The account's names, in an authority for the whole of it.
    whole: Option<AccountNames>,
}

/// The names an [`AccountLease`] is taken under.
#[derive(Clone, Debug, Eq, PartialEq)]
struct AccountNames {
    venue: String,
    account: String,
}

/// `named`, each once, in the order first named.
fn once(named: impl IntoIterator<Item = InstrumentId>) -> Vec<InstrumentId> {
    let mut markets = Vec::new();
    for inst in named {
        if !markets.contains(&inst) {
            markets.push(inst);
        }
    }
    markets
}

impl DeadManAuthority {
    /// Records the owner's authority for `account` on `markets`, each once, in the order first
    /// named: the order the session refreshes them in.
    pub fn new(account: AccountKey, markets: impl IntoIterator<Item = InstrumentId>) -> Self {
        DeadManAuthority {
            account,
            markets: once(markets),
            whole: None,
        }
    }

    /// Records the owner's authority for a venue whose one dead-man timer covers the whole of
    /// `account`, `name` on `venue` as its [`AccountLease`] names them (decision 0196 items 4 and
    /// 5). The owner accepts that:
    ///
    /// - the timer may cancel every order of the account, whoever placed it, on every market, up
    ///   to its length after the session's last refresh, a Stop included;
    /// - each refresh keeps every order of the account resting, whoever placed it;
    /// - nothing else sets this timer: no other session, process, host or client, and nobody by
    ///   hand. The lease is a file lock: it keeps out another holder only on this machine, under
    ///   the same name in the same lease directory. So every process trading the account must use
    ///   one directory; two with different directories would both get the lease, and both refresh
    ///   the timer.
    ///
    /// `markets` are the ones the session trades, each once, and limit the session, not the timer
    /// (item 6): a place, a batch or an amend on any other is `NotSent(Unencodable)`, and an order
    /// of ours a resync shows on another market of the session's spec table is told as unprotected
    /// ([`ExecHandler::on_unprotected`](crate::ExecHandler::on_unprotected)), since each refresh
    /// keeps it resting with no session working it. One on a market the table does not hold cannot
    /// be told, and each refresh keeps it resting too, so the table must hold every market the
    /// account may have orders of ours on.
    ///
    /// After a crash, a consumer that restarts under another client-id namespace sees the orders
    /// it had placed as not ours: fbc-oms cancels none of them by name, they are not told as
    /// unprotected, and each refresh of the new session keeps them resting. So it lets the timer
    /// run out first: it builds no session for the account until the timer's length, and the time
    /// the venue takes to cancel, have passed since the crash.
    pub fn for_account(
        account: AccountKey,
        venue: &str,
        name: &str,
        markets: impl IntoIterator<Item = InstrumentId>,
    ) -> Self {
        DeadManAuthority {
            account,
            markets: once(markets),
            whole: Some(AccountNames {
                venue: venue.to_owned(),
                account: name.to_owned(),
            }),
        }
    }

    /// The account it is for.
    pub fn account(&self) -> AccountKey {
        self.account
    }

    /// The markets the session trades by it, each once, in the order first named.
    pub fn markets(&self) -> &[InstrumentId] {
        &self.markets
    }
}

/// Why a session behind a venue's dead-man timer was refused at construction, with nothing
/// planned or opened (decisions 0182 items 3 and 12, and 0196 items 4 and 5).
#[derive(Copy, Clone, Debug, Eq, PartialEq, Hash)]
pub enum DeadManRefusal {
    /// The venue's one timer covers the whole account and its nonces are per account, so arming
    /// its markets needs the lease the session would hold (decision 0196 item 4).
    AccountNonces,
    /// The venue's protection is a dead-man timer and the consumer gave no settings.
    NoSettings,
    /// The venue's protection is a dead-man timer and the consumer gave no authority.
    NoAuthority,
    /// Settings, an authority or an account lease were given for a venue whose protection is no
    /// dead-man timer, which nothing would read.
    NotDeadMan,
    /// The venue's one timer covers the whole account, and the authority is for the markets it
    /// names alone ([`DeadManAuthority::new`]).
    NamesMarkets,
    /// The venue keeps a timer for each instrument, and the authority is for the whole account
    /// ([`DeadManAuthority::for_account`]).
    NamesAccount,
    /// An account lease was given for a venue that keeps a timer for each instrument, whose
    /// session holds none.
    LeaseNotTaken,
    /// The timer's length is zero.
    ZeroLength,
    /// The refresh interval is zero.
    ZeroInterval,
    /// The margin is zero.
    ZeroMargin,
    /// The authority is for another account than the session's (as 0121 refuses one).
    OtherAccount,
    /// The authority names an account on another venue than the session's.
    OtherVenue,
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
    /// The venue's one timer covers the whole account and the consumer gave no lease on it. One
    /// another session holds on this machine, under the same name in the same lease directory,
    /// cannot be taken (decision 0196 item 4).
    NoLease,
    /// The lease is not on the venue and account the authority names.
    OtherLease,
}

impl fmt::Display for DeadManRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DeadManRefusal::AccountNonces => f.write_str(
                "a dead-man timer for the whole account is not taken on a venue whose nonces are \
                 per account",
            ),
            DeadManRefusal::NoSettings => {
                f.write_str("a dead-man timer needs the consumer's length, interval and margin")
            }
            DeadManRefusal::NoAuthority => f.write_str(
                "a dead-man timer needs the consumer's explicit authority for its markets, or \
                 for the account",
            ),
            DeadManRefusal::NotDeadMan => f.write_str(
                "dead-man settings, authority or lease were given for a venue with no dead-man \
                 timer",
            ),
            DeadManRefusal::NamesMarkets => f.write_str(
                "the venue's dead-man timer covers the whole account, and the authority is for \
                 named markets alone",
            ),
            DeadManRefusal::NamesAccount => f.write_str(
                "the venue keeps a dead-man timer for each instrument, and the authority is for \
                 the whole account",
            ),
            DeadManRefusal::LeaseNotTaken => f.write_str(
                "an account lease was given for a venue with a dead-man timer for each instrument",
            ),
            DeadManRefusal::ZeroLength => f.write_str("the dead-man timer's length is zero"),
            DeadManRefusal::ZeroInterval => f.write_str("the dead-man refresh interval is zero"),
            DeadManRefusal::ZeroMargin => f.write_str("the dead-man margin is zero"),
            DeadManRefusal::OtherAccount => {
                f.write_str("the dead-man authority is for another account")
            }
            DeadManRefusal::OtherVenue => {
                f.write_str("the dead-man authority names an account on another venue")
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
            DeadManRefusal::NoLease => f.write_str(
                "a dead-man timer for the whole account needs the account's lease, which one \
                 session holds at a time on this machine, under the same name in the same lease \
                 directory",
            ),
            DeadManRefusal::OtherLease => f.write_str(
                "the account lease is not on the venue and account the dead-man authority names",
            ),
        }
    }
}

/// The live session a dead-man plan is for: its account, and the account lease it was given.
pub(crate) struct Live<'a> {
    pub(crate) acct: AccountKey,
    pub(crate) lease: Option<&'a AccountLease>,
}

/// The plan a session on `venue`, behind `cod` and with nonces of scope `nonces`, refreshes by,
/// from the consumer's `settings` and `authority` for the `live` session (`None` for a decoder
/// replay, which names no account and takes no lease), `listed` saying whether its spec table
/// holds an instrument: `None` for a venue with no dead-man timer, given none of them; otherwise
/// refused as [`DeadManRefusal`] says, checked in its order.
pub(crate) fn plan(
    venue: &str,
    cod: CancelOnDisconnect,
    nonces: NonceScope,
    settings: Option<DeadManSettings>,
    authority: Option<&DeadManAuthority>,
    live: Option<Live<'_>>,
    listed: impl Fn(InstrumentId) -> bool,
) -> Result<Option<DeadManPlan>, DeadManRefusal> {
    let lease = live.as_ref().and_then(|live| live.lease);
    let CancelOnDisconnect::DeadMan {
        scope,
        min_ttl,
        max_ttl,
    } = cod
    else {
        return match settings.is_some() || authority.is_some() || lease.is_some() {
            true => Err(DeadManRefusal::NotDeadMan),
            false => Ok(None),
        };
    };
    let whole = scope == DeadManScope::Account;
    if whole && nonces == NonceScope::PerAccountMonotonic {
        return Err(DeadManRefusal::AccountNonces);
    }
    let settings = settings.ok_or(DeadManRefusal::NoSettings)?;
    let authority = authority.ok_or(DeadManRefusal::NoAuthority)?;
    match (whole, &authority.whole) {
        (true, None) => return Err(DeadManRefusal::NamesMarkets),
        (false, Some(_)) => return Err(DeadManRefusal::NamesAccount),
        _ => {}
    }
    if !whole && lease.is_some() {
        return Err(DeadManRefusal::LeaseNotTaken);
    }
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
    if live.as_ref().is_some_and(|l| l.acct != authority.account) {
        return Err(DeadManRefusal::OtherAccount);
    }
    if authority.whole.as_ref().is_some_and(|n| n.venue != venue) {
        return Err(DeadManRefusal::OtherVenue);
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
    if let (Some(names), Some(_)) = (&authority.whole, &live) {
        let lease = lease.ok_or(DeadManRefusal::NoLease)?;
        if lease.venue() != names.venue || lease.account() != names.account {
            return Err(DeadManRefusal::OtherLease);
        }
    }
    Ok(Some(DeadManPlan {
        scope,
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
    const VENUE: &str = "TOY";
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
            scope: DeadManScope::Instrument,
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
        let live = Some(Live {
            acct: ACCT,
            lease: None,
        });
        let nonces = NonceScope::PerAccountMonotonic;
        plan(
            VENUE,
            cod,
            nonces,
            settings,
            authority.as_ref(),
            live,
            listed,
        )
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
        let nonces = NonceScope::PerAccountMonotonic;
        plan(
            VENUE,
            timer(),
            nonces,
            settings,
            Some(authority),
            None,
            listed,
        )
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

    /// One timer for the whole account, as [`timer`]'s otherwise.
    fn account_timer() -> CancelOnDisconnect {
        CancelOnDisconnect::DeadMan {
            scope: DeadManScope::Account,
            min_ttl: secs(5),
            max_ttl: secs(900),
        }
    }

    /// A lease on `account` on `venue`, taken in a directory of the test's own.
    fn lease(venue: &str, account: &str) -> AccountLease {
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let k = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = format!("fbc-dead-man-plan-{}-{k}", std::process::id());
        let dir = std::env::temp_dir().join(dir);
        std::fs::create_dir_all(&dir).unwrap();
        let lease = AccountLease::acquire(&dir, venue, account).unwrap();
        // The lock is on the open file, which outlives its directory entry.
        std::fs::remove_dir_all(&dir).unwrap();
        lease
    }

    /// Decision 0196 items 4 and 5, each refusal by its name and in its order.
    #[test]
    fn an_account_wide_timer_takes_the_accounts_authority_and_its_lease() {
        let fits = Some(settings(30, 10, 10));
        let whole = |markets: &[InstrumentId]| {
            let named = markets.iter().copied();
            DeadManAuthority::for_account(ACCT, VENUE, "desk", named)
        };
        let judge = |cod, nonces, authority: &DeadManAuthority, lease: Option<&AccountLease>| {
            let live = Some(Live { acct: ACCT, lease });
            plan(VENUE, cod, nonces, fits, Some(authority), live, listed)
        };
        let (each, account, any) = (timer(), account_timer(), NonceScope::Random);
        let held = lease(VENUE, "desk");
        let given = Some(&held);
        assert_eq!(whole(&[B, A, B]).markets(), &[B, A]);

        for nonces in [NonceScope::Random, NonceScope::PerSigner, NonceScope::None] {
            let plan = judge(account, nonces, &whole(&[A, B]), given);
            let plan = plan.unwrap().unwrap();
            assert_eq!(plan.scope, DeadManScope::Account);
            assert_eq!(plan.markets, vec![A, B]);
        }
        let per_account = NonceScope::PerAccountMonotonic;
        let refused = |cod, nonces, authority: DeadManAuthority, lease, refusal| {
            assert_eq!(judge(cod, nonces, &authority, lease), Err(refusal));
        };
        use DeadManRefusal as R;
        refused(account, per_account, whole(&[A]), given, R::AccountNonces);
        let named = DeadManAuthority::new(ACCT, [A]);
        refused(account, any, named.clone(), given, R::NamesMarkets);
        refused(each, any, whole(&[A]), None, R::NamesAccount);
        refused(each, any, named, given, R::LeaseNotTaken);
        let other = DeadManAuthority::for_account(AccountKey::new(2), VENUE, "desk", [A]);
        refused(account, any, other, given, R::OtherAccount);
        let elsewhere = DeadManAuthority::for_account(ACCT, "ELSEWHERE", "desk", [A]);
        refused(account, any, elsewhere, given, R::OtherVenue);
        refused(account, any, whole(&[]), given, R::NoMarket);
        let inst = InstrumentId::new(9);
        refused(
            account,
            any,
            whole(&[A, inst]),
            given,
            R::UnlistedMarket { inst },
        );
        refused(account, any, whole(&[A]), None, R::NoLease);
        for (venue, name) in [("ELSEWHERE", "desk"), (VENUE, "another")] {
            let other = lease(venue, name);
            let got = judge(account, any, &whole(&[A]), Some(&other));
            assert_eq!(got, Err(R::OtherLease));
        }
        // Nothing would read a lease where there is no dead-man timer.
        let none = plan(
            VENUE,
            CancelOnDisconnect::None,
            any,
            None,
            None,
            Some(Live {
                acct: ACCT,
                lease: given,
            }),
            listed,
        );
        assert_eq!(none, Err(R::NotDeadMan));
        // A replay takes no lease, and is refused for its caps and authority alike.
        let replay = |authority: &DeadManAuthority| {
            plan(VENUE, account, any, fits, Some(authority), None, listed)
        };
        assert!(replay(&whole(&[A])).unwrap().is_some());
        let named = DeadManAuthority::new(ACCT, [A]);
        assert_eq!(replay(&named), Err(R::NamesMarkets));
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
            (DeadManRefusal::AccountNonces, "nonces are per account"),
            (DeadManRefusal::NamesMarkets, "for named markets alone"),
            (DeadManRefusal::NamesAccount, "is for the whole account"),
            (DeadManRefusal::LeaseNotTaken, "an account lease was given"),
            (DeadManRefusal::OtherVenue, "another venue"),
            (DeadManRefusal::NoLease, "needs the account's lease"),
            (DeadManRefusal::OtherLease, "lease is not on the venue"),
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
