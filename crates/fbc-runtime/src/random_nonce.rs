//! The production nonce source for a venue whose nonce is a random 32-bit number and not a
//! sequence (FBC-fxrw, decision 0194): [`RandomNonces`].
//!
//! Each nonce is one draw from the operating system's randomness. A draw that fails refuses the
//! whole reservation, [`NonceRefused::RandomnessFailed`], and the order-entry session ends with
//! that refusal as its error (decision 0114's item 4). There is no other source to fall back to:
//! no clock and no counter.
//!
//! **How long a nonce is remembered.** For the source's life, so it never issues one twice. The
//! source reads no clock and is not told when a signature expires, so it cannot know that an
//! earlier nonce is out of force. GRVT lets one stay in force for up to 30 days
//! (<https://api-docs.grvt.io/trading_api/>). Memory therefore grows with every nonce, over a
//! fixed 1.5 MiB: by about 2 to 4 bytes each once some hundreds of thousands are issued, and by
//! more before then, up to 8 for the first of a list. The runtime reserves one for each item of
//! every command, cancels and queries included. At 10 a second that is 864,000 a day, about 4 MB
//! after the first, and 26 million in 30 days, about 69 MB. These are the lists' own capacity:
//! the allocator adds to it, and about 92 MB was resident at 26 million on a Mac. A lookup then
//! reads about 400 numbers of 2 bytes, and no single reservation ever rebuilds the whole memory.
//!
//! **What a restart does.** Nothing is persisted: a new source, in a new process or beside
//! another, knows nothing of the nonces an earlier one issued, and may draw one of them. The odds
//! are one in 2^32 for each earlier nonce, for each nonce drawn, which at a steady rate makes
//! repeats routine. At 10 a second, the day after a restart that followed one day's issue repeats
//! about 174 of that day's nonces, and after 26 million issued a day repeats about 5,200. If
//! they are harmless, it is by the venue's rule, not by the odds.
//!
//! GRVT's trading page says that the same payload under the same nonce has the same signature,
//! and that it takes such a payload as a duplicate and ignores it. No page read says what it does
//! with an order of a different payload under a used nonce. The one rule they state against reuse
//! is for another signed message: a wallet login's address and nonce pair "can only be used once"
//! (the same page's Authentication section, and <https://api-docs.grvt.io/>). That login is not
//! used here (decision 0194) and the rule is not said of an order, but it is a reason for doubt.
//! That a repeat changes nothing for an order is therefore a reading of the duplicate rule, not
//! yet shown on the venue. It rests on two things a codec must keep:
//!
//! - The expiry it signs is the encode's wall time plus a fixed length, to the nanosecond and
//!   never rounded, so an order signed again after a restart is a different payload. That an
//!   order's signed fields include its expiry is itself inferred: the page lists it in the
//!   signature, but shows no signed struct for an order.
//! - It does not count on the client id to tell two orders apart. GRVT carries that in the
//!   order's metadata, which is not signed.
//!
//! Were the venue to refuse a used nonce whatever the payload, the new order would be refused or
//! ignored, and that would be the sign that a restart needs a rule. Either way the venue takes no
//! order twice: one it ignores without an answer goes Unknown at its deadline and is never resent
//! (decision 0005). So no lease is kept, as decision 0133 keeps one for a nonce that is a
//! sequence.
//!
//! The session journals every nonce it reserves, and replay reads them back from the contexts it
//! gave its codec, drawing nothing. The source names no [`high_water`](NonceSource::high_water):
//! random nonces have no order to resume above.

use std::fmt;

use fbc_core::{NonceBlock, NonceRefused, NonceSource};

/// Where a [`RandomNonces`] draws its nonces: the operating system in production
/// ([`OsRandomness`]); a test brings its own.
pub trait Randomness: Send {
    /// 32 random bits, or that there were none to give.
    fn draw(&mut self) -> Result<u32, RandomnessFailed>;
}

/// The source of randomness could not give a draw.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub struct RandomnessFailed;

/// The operating system's cryptographically secure randomness, through getrandom. A draw is
/// normally one system call. On Linux, getrandom probes the call on its first use, and reads
/// `/dev/urandom` where the kernel does not offer it. A draw waits only where the system has not
/// yet gathered its first randomness, early in its boot.
#[derive(Copy, Clone, Debug, Default)]
pub struct OsRandomness;

impl Randomness for OsRandomness {
    fn draw(&mut self) -> Result<u32, RandomnessFailed> {
        draw_from(getrandom::fill)
    }
}

/// The 32 bits `fill` gives, or that it failed: nothing is drawn from a fill that did.
fn draw_from<E>(fill: impl FnOnce(&mut [u8]) -> Result<(), E>) -> Result<u32, RandomnessFailed> {
    let mut bytes = [0; 4];
    fill(&mut bytes).map_err(|_| RandomnessFailed)?;
    Ok(u32::from_ne_bytes(bytes))
}

/// Random 32-bit nonces, each drawn independently and none issued twice in the source's life. A
/// block is issued whole or refused with nothing reserved. The module docs say what it
/// remembers, and what a repeat after a restart would do.
pub struct RandomNonces<R = OsRandomness> {
    randomness: R,
    issued: Issued,
}

impl RandomNonces<OsRandomness> {
    /// The production source, over the operating system's randomness.
    pub fn os() -> RandomNonces<OsRandomness> {
        RandomNonces::new(OsRandomness)
    }
}

impl<R> RandomNonces<R> {
    /// How many times one nonce is drawn before the randomness is taken to be broken. Sound
    /// randomness repeats an issued nonce with odds of the number issued in 2^32: with 26
    /// million issued, sixteen times in a row about once in 10^35.
    pub const DRAWS: u32 = 16;

    /// A source over `randomness` that has issued nothing.
    pub fn new(randomness: R) -> RandomNonces<R> {
        RandomNonces {
            randomness,
            issued: Issued::new(),
        }
    }

    /// How many nonces it has issued, and remembers.
    pub fn issued(&self) -> usize {
        self.issued.len
    }
}

impl<R: Randomness> RandomNonces<R> {
    /// One nonce never issued, now remembered as issued.
    fn issue(&mut self) -> Result<u32, NonceRefused> {
        for _ in 0..Self::DRAWS {
            let drawn = self.randomness.draw();
            let nonce = drawn.map_err(|RandomnessFailed| NonceRefused::RandomnessFailed)?;
            if self.issued.add(nonce) {
                return Ok(nonce);
            }
        }
        Err(NonceRefused::RandomnessRepeats)
    }
}

impl<R: Randomness> NonceSource for RandomNonces<R> {
    /// [`try_reserve`](NonceSource::try_reserve)'s nonces, or an empty block when it refuses.
    fn reserve(&mut self, len: u16) -> NonceBlock {
        self.try_reserve(len).unwrap_or(NonceBlock::EMPTY)
    }

    fn try_reserve(&mut self, len: u16) -> Result<NonceBlock, NonceRefused> {
        let mut nonces = Vec::with_capacity(usize::from(len));
        for _ in 0..len {
            match self.issue() {
                Ok(nonce) => nonces.push(nonce),
                Err(refused) => {
                    // None of the block is reserved: those drawn for it were never issued.
                    self.issued.take_back(&nonces);
                    return Err(refused);
                }
            }
        }
        Ok(NonceBlock::new(nonces.into_iter().map(u64::from).collect()))
    }
}

impl<R> fmt::Debug for RandomNonces<R> {
    /// How many were issued, and none of them.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RandomNonces")
            .field("issued", &self.issued.len)
            .finish_non_exhaustive()
    }
}

/// The nonces issued: the low 16 bits of each, in a list for each value of its high 16 bits.
/// Random nonces spread evenly over the lists, so each stays short, and growing one copies that
/// one alone. A single hash set would copy every nonce whenever it grew, on the turn of the
/// command that made it grow.
struct Issued {
    by_high: Vec<Vec<u16>>,
    len: usize,
}

impl Issued {
    fn new() -> Issued {
        Issued {
            by_high: vec![Vec::new(); 1 << 16],
            len: 0,
        }
    }

    /// Remembers `nonce`, or says it was already there.
    fn add(&mut self, nonce: u32) -> bool {
        let (high, low) = split(nonce);
        let list = &mut self.by_high[high];
        if list.contains(&low) {
            return false;
        }
        list.push(low);
        self.len += 1;
        true
    }

    /// Forgets `nonces`, the last ones added, in the order they were.
    fn take_back(&mut self, nonces: &[u32]) {
        for nonce in nonces.iter().rev() {
            let (high, low) = split(*nonce);
            let last = self.by_high[high].pop();
            debug_assert_eq!(last, Some(low), "only the last ones added are taken back");
            self.len -= 1;
        }
    }
}

/// `nonce`'s high 16 bits, as the index of its list, and its low 16.
fn split(nonce: u32) -> (usize, u16) {
    let [a, b, c, d] = nonce.to_be_bytes();
    (
        usize::from(u16::from_be_bytes([a, b])),
        u16::from_be_bytes([c, d]),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_draw_is_the_bytes_filled_and_a_failed_fill_gives_none() {
        let filled = draw_from(|bytes| {
            bytes.copy_from_slice(&0xF00D_0001_u32.to_ne_bytes());
            Ok::<(), ()>(())
        });
        assert_eq!(filled, Ok(0xF00D_0001));
        let failed = draw_from(|bytes| {
            bytes[0] = 7;
            Err(())
        });
        assert_eq!(failed, Err(RandomnessFailed));
    }
}
