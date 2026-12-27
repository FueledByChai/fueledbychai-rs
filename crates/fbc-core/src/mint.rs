//! Restart-safe client-id minting under a namespace lease (decisions 0004, 0010 and 0197,
//! design §4.3).
//!
//! A [`NamespaceLease`] is an exclusive file lock on one (account, namespace) pair, in a
//! directory the caller supplies; the library names no path. [`CidMint`] is the only minter
//! of [`ClientOrderId`]s, and it takes the lease by value, so minting without a held lease
//! does not compile and the lease stays held for as long as the mint lives. The lease prevents
//! client-id collisions between processes; it does not by itself stop two quoters on one
//! market (that is the [`MarketLease`](crate::MarketLease), decision 0013).

use core::fmt;
use std::path::{Path, PathBuf};

use crate::cid::ClientIdFormat;
use crate::ids::{AccountKey, ClientOrderId, IdError, Namespace};
use crate::lease::{HeldLock, try_lock};
use crate::time::WallNs;

/// An exclusive lock on one (account, namespace) pair, held until it is dropped.
///
/// The lock is an advisory file lock (`flock` on Unix) on `account-<a>-ns-<n>.lock` in the
/// directory given to [`NamespaceLease::acquire`]. Dropping it unlocks the lock before closing
/// the file, so a child process spawned while it was held never keeps it from a retake. A
/// process that exits without dropping it, however it exits, leaves the release to the
/// operating system, which releases it once no child process still shares the lock file: a
/// child shares it from its fork until its `exec` or its end. Both are as the
/// [`lease`](crate::lease) module documents under "Release, and child processes". The file
/// itself is left in place: deleting a lock file while another process opens it would let two
/// holders lock two different files.
#[derive(Debug)]
pub struct NamespaceLease {
    account: AccountKey,
    ns: Namespace,
    _file: HeldLock,
}

impl NamespaceLease {
    /// Takes the lease on (`account`, `ns`) in `dir`, without waiting.
    ///
    /// Fails with [`LeaseError::Held`] while any holder, in this process or another, has it,
    /// and with [`LeaseError::Io`] when the lock file cannot be opened (for example when `dir`
    /// does not exist; the caller creates it). A lease this process dropped is never refused
    /// because a child process it spawned meanwhile still shares the old descriptor.
    pub fn acquire(
        dir: &Path,
        account: AccountKey,
        ns: Namespace,
    ) -> Result<NamespaceLease, LeaseError> {
        let path = dir.join(format!("account-{}-ns-{}.lock", account.get(), ns.get()));
        match try_lock(&path) {
            Ok(Some(file)) => Ok(NamespaceLease {
                account,
                ns,
                _file: file,
            }),
            Ok(None) => Err(LeaseError::Held),
            Err(source) => Err(LeaseError::Io(LeaseIo { path, source })),
        }
    }

    /// The account it covers.
    pub fn account(&self) -> AccountKey {
        self.account
    }

    /// The namespace it covers.
    pub fn namespace(&self) -> Namespace {
        self.ns
    }
}

/// Why a namespace lease was not taken.
#[derive(Debug)]
pub enum LeaseError {
    /// Another holder has the lease.
    Held,
    /// The lock file could not be opened or locked.
    Io(LeaseIo),
}

/// The I/O failure behind [`LeaseError::Io`], with the lock file's path.
#[derive(Debug)]
pub struct LeaseIo {
    /// The lock file.
    pub path: PathBuf,
    /// What the operating system said.
    pub source: std::io::Error,
}

impl fmt::Display for LeaseError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            LeaseError::Held => f.write_str("the namespace lease is held by another holder"),
            LeaseError::Io(io) => {
                write!(
                    f,
                    "cannot take the namespace lease {}: {}",
                    io.path.display(),
                    io.source
                )
            }
        }
    }
}

impl std::error::Error for LeaseError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            LeaseError::Held => None,
            LeaseError::Io(io) => Some(&io.source),
        }
    }
}

/// The only minter of [`ClientOrderId`]s, for the namespace of the lease it holds and the
/// client-id format of the venue its ids go to (`OrderCaps::client_id`).
///
/// Its seq floor survives restarts: the first id it mints is one above the maximum of
///
/// - the persisted high-water mark for (account, namespace) — the caller persists
///   [`CidMint::high_water`] and, on reload, passes the stored value plus whatever margin covers
///   the mints since the last write;
/// - the highest own-namespace seq in the startup venue snapshot; and
/// - `wall_ms(start) << 12`, which keeps the floor monotone across restarts even when the
///   high-water file is lost; or, for [`ClientIdFormat::U64`], the seconds from 2026-01-01 00:00
///   UTC to `start`, times 256, which lasts until 2060 (decision 0197).
///
/// It refuses to mint past the last seq its format carries ([`ClientIdFormat::last_seq`]), so an
/// id that cannot be written is never made.
///
/// # A lost high-water mark under `U64`
///
/// Under [`ClientIdFormat::U64`] a start that has lost the mark repeats ids whenever its floor is
/// not above every seq the namespace has already minted. That happens within the same second,
/// after a clock set back, or after any earlier run, not only the last, minted faster than 256 a
/// second and the clock has not yet caught up. A late event of an ended order could then be read
/// as the new one's. A consumer that loses the mark waits, or takes another namespace.
///
/// # One format per namespace
///
/// A namespace stays with one format. A mark written under another format is too large for `U64`,
/// and the mint then refuses every id.
#[derive(Debug)]
pub struct CidMint {
    lease: NamespaceLease,
    /// The last seq issued, or the floor before the first mint.
    last: u64,
    /// The last seq the format carries.
    end: u64,
}

impl CidMint {
    /// A mint for the lease's namespace and the venue's client-id format `fmt`, holding the
    /// lease until it is dropped.
    pub fn new(
        lease: NamespaceLease,
        fmt: ClientIdFormat,
        persisted_hwm: u64,
        snapshot_max: u64,
        start: WallNs,
    ) -> CidMint {
        let last = persisted_hwm.max(snapshot_max).max(wall_floor(fmt, start));
        CidMint {
            lease,
            last,
            end: fmt.last_seq(),
        }
    }

    /// The next client id, or [`IdError::Exhausted`] once the format's last seq has been issued
    /// or the floor is at or past it; never a wrapped or repeated seq.
    pub fn mint(&mut self) -> Result<ClientOrderId, IdError> {
        if self.last >= self.end {
            return Err(IdError::Exhausted);
        }
        let seq = self.last + 1;
        self.last = seq;
        Ok(ClientOrderId::new(self.lease.ns, seq))
    }

    /// The highest seq issued so far (the floor, before the first mint): the value to persist.
    pub fn high_water(&self) -> u64 {
        self.last
    }

    /// The namespace it mints in.
    pub fn namespace(&self) -> Namespace {
        self.lease.ns
    }

    /// The lease it holds.
    pub fn lease(&self) -> &NamespaceLease {
        &self.lease
    }
}

/// 2026-01-01 00:00 UTC in Unix seconds, where the 64-bit format's floor starts.
const U64_FLOOR_EPOCH_SECS: u64 = 1_767_225_600;

/// The floor `start` gives under `fmt`: `wall_ms(start) << 12`, zero before 1970; for
/// [`ClientIdFormat::U64`] the whole seconds since 2026-01-01 00:00 UTC times 256, zero before
/// it. An `i64` of nanoseconds is under 2^44 milliseconds, so neither shift can overflow.
fn wall_floor(fmt: ClientIdFormat, start: WallNs) -> u64 {
    let ns = u64::try_from(start.0).unwrap_or(0);
    match fmt {
        ClientIdFormat::U64 => (ns / 1_000_000_000).saturating_sub(U64_FLOOR_EPOCH_SECS) << 8,
        ClientIdFormat::Alnum { .. }
        | ClientIdFormat::Uuid
        | ClientIdFormat::Numeric { .. }
        | ClientIdFormat::Hex { .. } => (ns / 1_000_000) << 12,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_wall_floor_is_milliseconds_shifted_by_twelve() {
        let floor = |ns| wall_floor(ClientIdFormat::Uuid, WallNs(ns));
        assert_eq!(floor(i64::MIN), 0);
        assert_eq!(floor(999_999), 0);
        assert_eq!(floor(1_000_000), 4_096);
        assert_eq!(floor(i64::MAX), (i64::MAX as u64 / 1_000_000) << 12);
    }

    #[test]
    fn the_64_bit_wall_floor_is_seconds_since_2026_times_256() {
        const SEC: i64 = 1_000_000_000;
        /// 2026-01-01T00:00:00Z.
        const Y2026: i64 = 1_767_225_600 * SEC;
        let floor = |ns| wall_floor(ClientIdFormat::U64, WallNs(ns));
        assert_eq!(floor(i64::MIN), 0);
        assert_eq!(floor(Y2026 - 1), 0);
        assert_eq!(floor(Y2026 + SEC - 1), 0);
        assert_eq!(floor(Y2026 + SEC), 256);
        assert_eq!(floor(Y2026 + 3_600 * SEC), 3_600 * 256);
        assert_eq!(
            floor(i64::MAX),
            (i64::MAX / SEC - 1_767_225_600) as u64 * 256
        );
    }
}
