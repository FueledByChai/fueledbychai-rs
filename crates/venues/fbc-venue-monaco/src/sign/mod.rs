//! Monaco's signer (decision 0009: a review path; the owner reviews every change here).
//!
//! Two kinds of key sign for Monaco, and this module holds both. It is pure: it reads no
//! configuration, asks for nothing and knows no time but what it is given.
//!
//! - A **session key** ([`SessionKey`]) is an ed25519 key (RFC 8032) that signs every request and
//!   the WebSocket's `Authenticate`. Each sign-in derives its two from the owner's one secret
//!   ([`SessionSeed`]) and the instant it starts at (decision 0184), so no randomness is drawn
//!   here and a replay signs as the live session did.
//! - The **agent wallet's key** ([`WalletKey`]) is a secp256k1 key that signs one thing, the
//!   message of a sign-in's challenge, as an Ethereum wallet's `personal_sign` does (EIP-191).
//!
//! What a session key signs is built here too: a request's four lines ([`request_text`]) and the
//! `WS-AUTH` text ([`ws_auth_text`]). A request is signed under Monaco's default scheme; its
//! second, RFC 9421, is not used, since a request that mixes the two is refused
//! (<https://docs.0xmonaco.com/reference/http-message-signatures.md>).
//!
//! `fixtures/monaco/signing/` holds the vectors the tests hold this to: Monaco's own worked
//! example, RFC 8032's, a public EIP-191 signature, EIP-55's addresses, and the derivation as an
//! independent script computes it.
//!
//! The `auth` module reads both credentials and calls this one (0043). No type here that holds a
//! key is `Clone` or `Copy`, and the `Debug` of a key, a signature or an address shows nothing of
//! it.
//!
//! # Key copies
//!
//! What is wiped. The seed is read from its hex digits straight into a 32-byte heap buffer, held
//! there, and overwritten with zeros (`zeroize`, volatile writes) when it drops. The wallet key's
//! digits and each derived private half pass through such a buffer, wiped before the function
//! that fills it returns, a refused key's included. The keys themselves are held on the heap for
//! their whole life: ed25519-dalek 3.0.0's `SigningKey`, whose `Drop` zeroizes its 32 secret
//! bytes with the `zeroize` feature this workspace turns on (`signing.rs` L718-L723), and k256's,
//! whose `Drop` in ecdsa 0.16.9 zeroizes its scalar (`signing.rs` L380-L389). A unit test here
//! does not compile unless both types say they do.
//!
//! What is not, as their sources show. These crates are pinned exactly or held by `Cargo.lock`,
//! so a move of any re-reads this:
//!
//! - hmac 0.12.1 keeps the seed only as the two SHA-256 states it starts from, made from a copy
//!   of the seed padded to a block; neither that copy nor the states are wiped (`optim.rs`
//!   `new_from_slice`; hmac and sha2 0.10.9 have no `zeroize` feature). Whoever reads the states
//!   can derive as the seed does, without learning the seed itself from them.
//! - ed25519-dalek's `SigningKey::from_bytes` builds the key by value on the stack before it is
//!   boxed here (`signing.rs` L115-L121). It expands the private half to find the public one, and
//!   each signature expands it again (L607). The expanded key is wiped when it drops (`hazmat.rs`
//!   L67-L73). These are stack values nothing wipes, and each can give the key away, some only
//!   beside a signature it made:
//!   - the SHA-512 output the expanded key is cut from (`signing.rs` L866);
//!   - the copies of that output's two halves (`hazmat.rs` L86-L89);
//!   - the states of the hashes that took in the private half (`signing.rs` L866) or its second
//!     expanded half (L919-L921), since sha2 0.11.3 wipes a dropped state only with a `zeroize`
//!     feature of its own (`block_api.rs` L217-L226), which nothing in this workspace turns on;
//!   - the secret scalar's base-16 digits, which the multiplication that finds the public key
//!     reads (curve25519-dalek 5.1.0, `scalar.rs` L1021-L1053);
//!   - each signature's nonce scalar (`signing.rs` L924) and the 64 bytes it is reduced from
//!     (`scalar.rs` L669-L671), and its base-16 digits likewise.
//! - k256's copies are those the Hibachi signer's module documentation lists: the key built on the
//!   stack before it is boxed, and what RFC 6979's nonce and the signature's arithmetic leave.
//!   [`WalletKey::is_seed`] adds one, the key's bytes as k256 hands them over by value.
//!
//! Beyond those, a moved value can leave a copy in a stack slot or register that no code can
//! name. The text a key is read from is the caller's to wipe (`Secret` wipes its own).

mod session;
mod text;
mod wallet;

use core::fmt;

use zeroize::Zeroize;

pub use session::{SessionKey, SessionRole, SessionSeed, SessionSig};
pub use text::{request_text, timestamp_ms, ws_auth_text};
pub use wallet::{Address, WalletKey, WalletSig};

/// Why text is not a key; never carries the text.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum KeyError {
    /// A seed that is not exactly 64 hex digits.
    SeedNotHex,
    /// A seed whose bytes are all zero, which no random draw gives.
    SeedZero,
    /// A wallet key that is not `0x` followed by exactly 64 hex digits.
    WalletNotHex,
    /// A wallet key of zero, or not below the curve order.
    WalletOutOfRange,
}

impl KeyError {
    /// Why, in words that fit a refused configuration.
    pub const fn reason(self) -> &'static str {
        match self {
            KeyError::SeedNotHex => "not 64 hex digits",
            KeyError::SeedZero => "all zeros",
            KeyError::WalletNotHex => "not 0x and 64 hex digits",
            KeyError::WalletOutOfRange => "not a secp256k1 key in range",
        }
    }
}

impl fmt::Display for KeyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.reason())
    }
}

impl std::error::Error for KeyError {}

/// 32 secret bytes on the heap, overwritten with zeros when dropped.
struct KeyBytes(Box<[u8; 32]>);

impl KeyBytes {
    /// Zeros, to be filled.
    fn empty() -> KeyBytes {
        KeyBytes(Box::new([0u8; 32]))
    }

    /// The bytes `digits` writes: exactly 64 hex digits, either case, read straight into the
    /// buffer.
    fn from_hex(digits: &str) -> Option<KeyBytes> {
        let digits = digits.as_bytes();
        if digits.len() != 64 || !digits.iter().all(u8::is_ascii_hexdigit) {
            return None;
        }
        let mut bytes = KeyBytes::empty();
        for (i, &digit) in digits.iter().enumerate() {
            let nibble = match digit {
                b'0'..=b'9' => digit - b'0',
                _ => (digit | 0x20) - b'a' + 10,
            };
            bytes.0[i / 2] |= nibble << (4 * (1 - i % 2));
        }
        Some(bytes)
    }
}

impl Drop for KeyBytes {
    fn drop(&mut self) {
        self.0.zeroize();
        #[cfg(test)]
        wipe_probe::record(&self.0);
    }
}

/// The test-only hook: what each dropped key buffer held once its `Drop` had run, per thread.
#[cfg(test)]
mod wipe_probe {
    use std::cell::RefCell;

    thread_local! {
        static WIPED: RefCell<Vec<[u8; 32]>> = const { RefCell::new(Vec::new()) };
    }

    pub(super) fn record(bytes: &[u8; 32]) {
        WIPED.with(|w| w.borrow_mut().push(*bytes));
    }

    /// The buffers dropped on this thread since the last take.
    pub(super) fn take() -> Vec<[u8; 32]> {
        WIPED.with(|w| core::mem::take(&mut *w.borrow_mut()))
    }
}

/// `bytes` in lowercase hex. For public values only: the text is an ordinary `String`.
fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    let mut text = String::with_capacity(2 * bytes.len());
    for byte in bytes {
        text.push(char::from(DIGITS[usize::from(byte >> 4)]));
        text.push(char::from(DIGITS[usize::from(byte & 0x0f)]));
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn key_bytes_read_big_endian_in_either_case_and_nothing_but_64_digits() {
        let text = format!("{}0aF1", "0".repeat(60));
        let bytes = KeyBytes::from_hex(&text).unwrap();
        assert_eq!(bytes.0[..30], [0u8; 30]);
        assert_eq!(bytes.0[30..], [0x0a, 0xf1]);
        assert_eq!(hex(&bytes.0[30..]), "0af1");
        for bad in [
            "0".repeat(63),
            "0".repeat(65),
            format!("0x{}", "0".repeat(62)),
            format!("{}g", "0".repeat(63)),
            format!(" {}", "0".repeat(63)),
            String::new(),
        ] {
            assert!(KeyBytes::from_hex(&bad).is_none(), "{bad:?}");
        }
    }

    #[test]
    fn every_buffer_a_key_passes_through_is_wiped() {
        let digits = |last: &str| format!("{}{last}", "0".repeat(64 - last.len()));
        let _ = wipe_probe::take();
        let seed = SessionSeed::from_hex(&digits("2a")).unwrap();
        assert_eq!(
            wipe_probe::take(),
            Vec::<[u8; 32]>::new(),
            "held while it lives"
        );
        let _session = seed.derive(SessionRole::Agent, fbc_core::WallNs(1));
        assert_eq!(
            wipe_probe::take(),
            [[0u8; 32]],
            "the derived private half's"
        );
        drop(seed);
        assert_eq!(wipe_probe::take(), [[0u8; 32]], "the seed's");
        let refused = SessionSeed::from_hex(&digits("0"));
        assert_eq!(refused.map(|_| ()).unwrap_err(), KeyError::SeedZero);
        assert_eq!(wipe_probe::take(), [[0u8; 32]], "and one refused");

        let wallet = WalletKey::from_hex(&format!("0x{}", digits("2a"))).unwrap();
        assert_eq!(wipe_probe::take(), [[0u8; 32]], "a wallet key taken");
        let refused = WalletKey::from_hex(&format!("0x{}", digits("0")));
        assert_eq!(refused.map(|_| ()).unwrap_err(), KeyError::WalletOutOfRange);
        assert_eq!(wipe_probe::take(), [[0u8; 32]], "and one refused");

        let seed = SessionSeed::from_hex(&digits("2a")).unwrap();
        assert!(wallet.is_seed(&seed));
        assert_eq!(
            wipe_probe::take(),
            [[0u8; 32]],
            "the wallet key's, compared"
        );
    }

    /// Both crates wipe a key that drops: this compiles only while their types say so.
    #[test]
    fn the_signing_keys_wipe_themselves_when_dropped() {
        fn wiped<T: zeroize::ZeroizeOnDrop>() {}
        wiped::<ed25519_dalek::SigningKey>();
        wiped::<k256::ecdsa::SigningKey>();
    }

    #[test]
    fn a_refusal_says_why_and_shows_no_text() {
        for (err, reason) in [
            (KeyError::SeedNotHex, "not 64 hex digits"),
            (KeyError::SeedZero, "all zeros"),
            (KeyError::WalletNotHex, "not 0x and 64 hex digits"),
            (KeyError::WalletOutOfRange, "not a secp256k1 key in range"),
        ] {
            assert_eq!(err.reason(), reason);
            assert_eq!(err.to_string(), reason);
        }
    }
}
