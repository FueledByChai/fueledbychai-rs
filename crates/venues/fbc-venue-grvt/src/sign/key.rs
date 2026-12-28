//! The secp256k1 key that signs orders: how it is read, its address, and its signature.

use core::fmt;

use fbc_core::{SignError, WallNs};
use k256::FieldBytes;
use k256::ecdsa::{RecoveryId, SigningKey, VerifyingKey};
use zeroize::Zeroize;

use super::order::{Order, digest, domain_separator, keccak};

/// Why text is not a signing key; never carries the text.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum KeyError {
    /// Not exactly 64 hex digits, with or without `0x` before them.
    NotHex,
    /// Zero, or not below the curve order.
    OutOfRange,
}

impl KeyError {
    /// Why, in words that fit a refused configuration.
    pub const fn reason(self) -> &'static str {
        match self {
            KeyError::NotHex => "not 64 hex digits",
            KeyError::OutOfRange => "not a secp256k1 key in range",
        }
    }
}

impl fmt::Display for KeyError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.reason())
    }
}

impl std::error::Error for KeyError {}

/// A key's 32 bytes on the heap, overwritten with zeros when dropped.
struct KeyBytes(Box<[u8; 32]>);

impl KeyBytes {
    /// The bytes `digits` writes: exactly 64 hex digits, either case, read straight into the
    /// buffer.
    fn from_hex(digits: &str) -> Option<KeyBytes> {
        let digits = digits.as_bytes();
        if digits.len() != 64 || !digits.iter().all(u8::is_ascii_hexdigit) {
            return None;
        }
        let mut bytes = KeyBytes(Box::new([0u8; 32]));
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
        tests::WIPED.with(|wiped| wiped.borrow_mut().push(*self.0));
    }
}

/// An Ethereum address in EIP-55's mixed-case form. It names an account, so its `Debug` shows
/// nothing of it.
#[derive(Clone, Eq, PartialEq, Hash)]
pub struct Address(String);

impl Address {
    /// The address of a public key: the last 20 bytes of the Keccak-256 of its two coordinates, a
    /// letter in upper case where the same digit of the Keccak-256 of the lowercase digits is 8
    /// or more (<https://eips.ethereum.org/EIPS/eip-55>).
    fn of(key: &VerifyingKey) -> Address {
        // SEC1's uncompressed form: one tag byte, then x and y.
        let point = key.to_encoded_point(false);
        let digits = hex(&keccak(&[&point.as_bytes()[1..]])[12..]);
        let case = hex(&keccak(&[digits.as_bytes()]));
        let mixed = digits.chars().zip(case.chars()).map(|(digit, case)| {
            if case >= '8' {
                digit.to_ascii_uppercase()
            } else {
                digit
            }
        });
        Address("0x".chars().chain(mixed).collect())
    }

    /// The text a request carries as its signature's `signer`.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Address {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Address(..)")
    }
}

/// The key of an account's orders, for one chain. It is never printed: `Debug` shows only that a
/// key is there, and no error carries any part of it. It is not `Clone`. What is wiped when it
/// drops, and what is not, is in the module's [key copies](super#key-copies).
pub struct GrvtSigner {
    key: Box<SigningKey>,
    address: Address,
    domain: [u8; 32],
}

impl GrvtSigner {
    /// The signer for `chain_id` ([`PRODUCTION_CHAIN_ID`](super::PRODUCTION_CHAIN_ID) in
    /// production) whose key `text` writes in 64 hex digits, either case, with or without `0x`.
    /// `text` itself is the caller's to wipe.
    pub fn from_hex(text: &str, chain_id: u64) -> Result<GrvtSigner, KeyError> {
        let digits = text.strip_prefix("0x").unwrap_or(text);
        let bytes = KeyBytes::from_hex(digits).ok_or(KeyError::NotHex)?;
        // Refuses zero and any value at or past the curve order.
        let key = SigningKey::from_bytes(FieldBytes::from_slice(&bytes.0[..]))
            .map_err(|_| KeyError::OutOfRange)?;
        let address = Address::of(key.verifying_key());
        Ok(GrvtSigner {
            key: Box::new(key),
            address,
            domain: domain_separator(chain_id),
        })
    }

    /// The key's address, which an order names as its signer.
    pub fn address(&self) -> &Address {
        &self.address
    }

    /// The signature of `order` at `wall`, the time its encode was given. Refused, with nothing
    /// signed, when the expiry is not after `wall` or is more than 30 days after it, or when
    /// [`Order::struct_hash`] refuses. The nonce of the ECDSA is RFC 6979's and s is low, so the
    /// same order signs the same.
    pub fn sign(&self, order: &Order, wall: WallNs) -> Result<OrderSig, SignError> {
        order.check_expiry(wall)?;
        let digest = digest(&self.domain, &order.struct_hash()?);
        let (sig, id) = self
            .key
            .sign_prehash_recoverable(&digest)
            .map_err(|_| SignError::Backend("secp256k1 signature"))?;
        Ok(OrderSig {
            rs: sig.to_bytes().into(),
            v: recovery_byte(id)?,
        })
    }
}

impl fmt::Debug for GrvtSigner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("GrvtSigner(..)")
    }
}

/// The recovery id as `v`: 27 or 28, as GRVT takes it. An id of 2 or 3 (r reduced modulo the curve
/// order, with probability about 2^-128) has no such value and is refused.
fn recovery_byte(id: RecoveryId) -> Result<u8, SignError> {
    match id.to_byte() {
        v @ (0 | 1) => Ok(27 + v),
        _ => Err(SignError::Backend("recovery id past 1")),
    }
}

/// An order's signature. Its `Debug` shows nothing of it.
#[derive(Copy, Clone, Eq, PartialEq, Hash)]
pub struct OrderSig {
    rs: [u8; 64],
    v: u8,
}

impl OrderSig {
    /// r, `0x` and 64 lowercase hex digits.
    pub fn r_hex(&self) -> String {
        format!("0x{}", hex(&self.rs[..32]))
    }

    /// s, `0x` and 64 lowercase hex digits.
    pub fn s_hex(&self) -> String {
        format!("0x{}", hex(&self.rs[32..]))
    }

    /// 27 or 28.
    pub fn v(&self) -> u8 {
        self.v
    }
}

impl fmt::Debug for OrderSig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("OrderSig(..)")
    }
}

/// `bytes` in lowercase hex. For values a request carries only: the text is an ordinary `String`.
fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use super::*;

    thread_local! {
        /// What each key buffer dropped on this thread held once its `Drop` had run.
        pub(super) static WIPED: RefCell<Vec<[u8; 32]>> = const { RefCell::new(Vec::new()) };
    }

    #[test]
    fn the_buffer_a_key_is_read_into_is_wiped_a_refused_ones_included() {
        let take = || WIPED.with(|wiped| core::mem::take(&mut *wiped.borrow_mut()));
        let bytes = KeyBytes::from_hex(&format!("{}0aF1", "0".repeat(60))).unwrap();
        assert_eq!(
            (&bytes.0[..30], &bytes.0[30..]),
            (&[0; 30][..], &[0x0a, 0xf1][..])
        );
        assert_eq!(take(), [[0u8; 32]; 0], "held while it lives");
        drop(bytes);
        assert_eq!(take(), [[0u8; 32]]);

        let key = |last: &str| GrvtSigner::from_hex(&format!("{last:0>64}"), 1).map(|_| ());
        assert_eq!(key("2a"), Ok(()));
        assert_eq!(take(), [[0u8; 32]], "a key taken");
        assert_eq!(key("0"), Err(KeyError::OutOfRange));
        assert_eq!(take(), [[0u8; 32]], "and one refused");
    }

    /// The crate wipes a key that drops: this compiles only while its type says so.
    #[test]
    fn the_signing_key_wipes_itself_when_dropped() {
        fn wiped<T: zeroize::ZeroizeOnDrop>() {}
        wiped::<SigningKey>();
    }

    #[test]
    fn v_is_27_or_28_and_an_x_reduced_id_is_refused() {
        assert_eq!(recovery_byte(RecoveryId::new(false, false)), Ok(27));
        assert_eq!(recovery_byte(RecoveryId::new(true, false)), Ok(28));
        for reduced in [RecoveryId::new(false, true), RecoveryId::new(true, true)] {
            let refused = Err(SignError::Backend("recovery id past 1"));
            assert_eq!(recovery_byte(reduced), refused);
        }
    }
}
