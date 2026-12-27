//! FBC-fxrw's done line, the source's half: `RandomNonces`, the production `NonceSource` for a
//! venue whose nonce is a random 32-bit number and not a sequence, over a source of randomness
//! the test injects. Every nonce lies in 32 bits; a block is issued whole or not at all; a draw
//! already issued, in this block or an earlier one, is drawn again; and a draw that fails, or
//! that only ever repeats what was issued, refuses the block with nothing reserved. The
//! session's half (`ExecSession` ending with `ExecSessionError::NonceRefused`, nothing written)
//! is in `exec_journal.rs`.
//!
//! One test, which says so, draws from the operating system; none reads a clock.

use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Mutex};

use fbc_core::{NonceBlock, NonceRefused, NonceSource};
use fbc_runtime::{OsRandomness, RandomNonces, Randomness, RandomnessFailed};

/// Randomness that gives the draws the test scripts, in order, then panics.
#[derive(Clone, Default)]
struct Script(Arc<Mutex<VecDeque<Result<u32, RandomnessFailed>>>>);

impl Script {
    fn of(draws: &[u32]) -> Script {
        let script = Script::default();
        script.then(draws);
        script
    }

    /// Adds `draws` after those not yet taken.
    fn then(&self, draws: &[u32]) {
        self.0.lock().unwrap().extend(draws.iter().map(|d| Ok(*d)));
    }

    /// Adds one draw that fails.
    fn then_fails(&self) {
        self.0.lock().unwrap().push_back(Err(RandomnessFailed));
    }

    /// The draws not yet taken.
    fn left(&self) -> usize {
        self.0.lock().unwrap().len()
    }
}

impl Randomness for Script {
    fn draw(&mut self) -> Result<u32, RandomnessFailed> {
        let next = self.0.lock().unwrap().pop_front();
        next.expect("more was drawn than the test scripts")
    }
}

/// A block's nonces.
fn ok(block: Result<NonceBlock, NonceRefused>) -> Vec<u64> {
    block.unwrap().as_slice().to_vec()
}

#[test]
fn every_nonce_is_the_32_bits_drawn_the_first_and_the_last_included() {
    let mut nonces = RandomNonces::new(Script::of(&[0, u32::MAX, 0x8000_0000, 7]));
    assert_eq!(ok(nonces.try_reserve(3)), [0, 4_294_967_295, 0x8000_0000]);
    assert_eq!(ok(nonces.try_reserve(1)), [7]);
    assert_eq!(nonces.issued(), 4);
}

#[test]
fn a_block_holds_one_nonce_per_item_in_the_order_drawn() {
    let draws: Vec<u32> = (0..500u32).rev().map(|i| i * 65_537).collect();
    let script = Script::of(&draws);
    let mut nonces = RandomNonces::new(script.clone());
    let expected: Vec<u64> = draws.iter().copied().map(u64::from).collect();
    assert_eq!(ok(nonces.try_reserve(500)), expected);
    assert_eq!(script.left(), 0);
}

#[test]
fn a_draw_already_issued_is_drawn_again() {
    // 5 again within the block; then 9 and 5 again in the next one, and 65,541 within it.
    // 65,541 has 5 as its low 16 bits, 327,680 has 5 as its high ones, and 261 has 5 as its low
    // 8: none is 5.
    let script = Script::of(&[5, 5, 9]);
    let mut nonces = RandomNonces::new(script.clone());
    assert_eq!(ok(nonces.try_reserve(2)), [5, 9]);
    script.then(&[9, 5, 65_541, 65_541, 327_680, 261]);
    assert_eq!(ok(nonces.try_reserve(3)), [65_541, 327_680, 261]);
    assert_eq!((script.left(), nonces.issued()), (0, 5));
}

/// However many nonces issued share their high 16 bits, the first of them is still remembered.
#[test]
fn a_nonce_is_remembered_however_many_share_its_high_bits() {
    let draws: Vec<u32> = (0..1_000).collect();
    let script = Script::of(&draws);
    let mut nonces = RandomNonces::new(script.clone());
    nonces.try_reserve(1_000).unwrap();
    script.then(&[0, 1_000]);
    assert_eq!(ok(nonces.try_reserve(1)), [1_000]);
    assert_eq!(script.left(), 0);
}

/// However many it has issued, it issues none again: 200,000 nonces from a source with only
/// 2^20 values to give, about a tenth of whose draws repeat one.
#[test]
fn no_nonce_is_issued_twice_in_the_sources_life() {
    /// xorshift64*, its top 20 bits spread over 32 by an odd multiplier, which keeps them
    /// distinct.
    struct Narrow(u64);
    impl Randomness for Narrow {
        fn draw(&mut self) -> Result<u32, RandomnessFailed> {
            self.0 ^= self.0 >> 12;
            self.0 ^= self.0 << 25;
            self.0 ^= self.0 >> 27;
            let top = self.0.wrapping_mul(0x2545_F491_4F6C_DD1D) >> 44;
            Ok(u32::try_from(top).unwrap().wrapping_mul(0x9E37_79B1))
        }
    }
    let mut nonces = RandomNonces::new(Narrow(0x1234_5678_9ABC_DEF1));
    let mut seen = HashSet::new();
    for _ in 0..20_000 {
        for nonce in ok(nonces.try_reserve(10)) {
            assert!(seen.insert(nonce), "issued twice");
        }
    }
    assert_eq!((seen.len(), nonces.issued()), (200_000, 200_000));
}

#[test]
fn a_failed_draw_refuses_the_block_with_nothing_reserved() {
    let script = Script::of(&[1, 2, 3]);
    let mut nonces = RandomNonces::new(script.clone());
    assert_eq!(ok(nonces.try_reserve(1)), [1]);
    script.then_fails();
    // 2 and 3 were drawn before the draw that failed: neither is issued.
    assert_eq!(nonces.try_reserve(3), Err(NonceRefused::RandomnessFailed));
    assert_eq!((script.left(), nonces.issued()), (0, 1));
    // So both may still be issued, and 1 may not.
    script.then(&[1, 3, 2]);
    assert_eq!(ok(nonces.try_reserve(2)), [3, 2]);
    assert_eq!(nonces.issued(), 3);
}

/// Randomness that gives nothing but nonces already issued is refused after a fixed number of
/// draws, never waited on and never replaced by anything else.
#[test]
fn randomness_that_only_repeats_refuses_the_block_with_nothing_reserved() {
    let draws = usize::try_from(RandomNonces::<Script>::DRAWS).unwrap();
    let script = Script::of(&[4, 8]);
    let mut nonces = RandomNonces::new(script.clone());
    assert_eq!(ok(nonces.try_reserve(1)), [4]);
    script.then(&vec![4; draws]);
    assert_eq!(nonces.try_reserve(2), Err(NonceRefused::RandomnessRepeats));
    assert_eq!((script.left(), nonces.issued()), (0, 1));
    // 8, drawn for the refused block, was not issued; and the last draw allowed is taken.
    script.then(&vec![4; draws - 1]);
    script.then(&[8]);
    assert_eq!(ok(nonces.try_reserve(1)), [8]);
}

#[test]
fn reserve_gives_the_same_nonces_and_an_empty_block_on_a_refusal() {
    let script = Script::of(&[6, 5]);
    let mut nonces = RandomNonces::new(script.clone());
    assert_eq!(nonces.reserve(2).as_slice(), [6, 5]);
    script.then_fails();
    assert_eq!(nonces.reserve(1), NonceBlock::EMPTY);
}

#[test]
fn an_empty_reservation_draws_nothing() {
    let mut nonces = RandomNonces::new(Script::default());
    assert_eq!(nonces.try_reserve(0), Ok(NonceBlock::EMPTY));
    assert_eq!(nonces.issued(), 0);
}

/// Random nonces have no order, so the source names none a restart could resume above.
#[test]
fn the_source_names_no_high_water() {
    let mut nonces = RandomNonces::new(Script::of(&[3]));
    assert_eq!(ok(nonces.try_reserve(1)), [3]);
    assert_eq!(nonces.high_water(), None);
}

#[test]
fn a_refusal_says_what_was_wrong_and_debug_shows_no_nonce() {
    assert_eq!(
        NonceRefused::RandomnessFailed.to_string(),
        "the source of randomness failed"
    );
    assert_eq!(
        NonceRefused::RandomnessRepeats.to_string(),
        "the source of randomness gave only nonces already issued"
    );
    let mut nonces = RandomNonces::new(OsRandomness);
    let nonce = ok(nonces.try_reserve(1))[0];
    let shown = format!("{nonces:?}");
    assert_eq!(
        shown, "RandomNonces { issued: 1, .. }",
        "{nonce} is not shown"
    );
}

/// The production source, drawing from the operating system: that its draws spread and differ. A
/// failed draw's refusal is held by the unit test in `src/random_nonce.rs`. Two sources' first 1,000 nonces
/// share more than two with odds under one in ten million, and are never the same run of draws.
#[test]
fn the_production_source_draws_from_the_operating_system() {
    let (mut one, mut other) = (RandomNonces::os(), RandomNonces::os());
    let (a, b) = (ok(one.try_reserve(1_000)), ok(other.try_reserve(1_000)));
    for block in [&a, &b] {
        assert!(block.iter().all(|n| *n <= u64::from(u32::MAX)));
        assert_eq!(block.iter().collect::<HashSet<_>>().len(), 1_000);
        // Both halves of the range, so the top bit is drawn too.
        assert!(block.iter().any(|n| *n >= 1 << 31) && block.iter().any(|n| *n < 1 << 31));
    }
    let shared: HashSet<_> = a.iter().collect();
    assert!(b.iter().filter(|n| shared.contains(n)).count() <= 2);
}
