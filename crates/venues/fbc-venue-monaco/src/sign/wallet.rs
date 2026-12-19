//! The agent wallet's secp256k1 key: its address, and the one signature a sign-in asks of it.

use core::fmt;

use fbc_core::SignError;
use k256::FieldBytes;
use k256::ecdsa::{RecoveryId, SigningKey, VerifyingKey};
use sha3::{Digest, Keccak256};

use super::{KeyBytes, KeyError, SessionSeed, hex};

/// An Ethereum address in EIP-55's mixed-case form. It names an account, so its `Debug` shows
/// nothing of it.
#[derive(Clone, Eq, PartialEq, Hash)]
pub struct Address(String);

impl Address {
    /// The address whose 20 bytes are `raw`: `0x` and 40 hex digits, a letter in upper case where
    /// the same digit of the keccak-256 of the lowercase digits is 8 or more (EIP-55).
    pub fn new(raw: [u8; 20]) -> Address {
        let digits = hex(&raw);
        let case = hex(&Keccak256::digest(digits.as_bytes()));
        let mixed = digits.chars().zip(case.chars()).map(|(digit, case)| {
            if case >= '8' {
                digit.to_ascii_uppercase()
            } else {
                digit
            }
        });
        Address("0x".chars().chain(mixed).collect())
    }

    /// The text a request carries.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for Address {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Address(..)")
    }
}

/// The address of a public key: the last 20 bytes of the keccak-256 of its two coordinates.
fn address_of(key: &VerifyingKey) -> Address {
    // SEC1's uncompressed form: one tag byte, then x and y.
    let point = key.to_encoded_point(false);
    let hash = Keccak256::digest(&point.as_bytes()[1..]);
    let mut raw = [0u8; 20];
    raw.copy_from_slice(&hash[12..]);
    Address::new(raw)
}

/// The agent wallet's signing key. It is never printed: `Debug` shows only that a key is there,
/// and no error carries any part of it. It is not `Clone`. What is wiped when it drops, and what
/// is not, is in the module's [key copies](super#key-copies).
pub struct WalletKey {
    key: Box<SigningKey>,
    address: Address,
    /// How many messages it has signed.
    signatures: u64,
}

impl WalletKey {
    /// The key written as `0x` and exactly 64 hex digits, either case, as a wallet exports it.
    /// `text` itself is the caller's to wipe.
    pub fn from_hex(text: &str) -> Result<WalletKey, KeyError> {
        let digits = text.strip_prefix("0x").ok_or(KeyError::WalletNotHex)?;
        let bytes = KeyBytes::from_hex(digits).ok_or(KeyError::WalletNotHex)?;
        // Refuses zero and any value at or past the curve order.
        let key = SigningKey::from_bytes(FieldBytes::from_slice(&bytes.0[..]))
            .map_err(|_| KeyError::WalletOutOfRange)?;
        let address = address_of(key.verifying_key());
        Ok(WalletKey {
            key: Box::new(key),
            address,
            signatures: 0,
        })
    }

    /// The wallet's address.
    pub fn address(&self) -> &Address {
        &self.address
    }

    /// How many messages it has been asked to sign.
    pub fn signatures(&self) -> u64 {
        self.signatures
    }

    /// Whether `seed` is this same key, which decision 0184 item 4 refuses.
    pub fn is_seed(&self, seed: &SessionSeed) -> bool {
        let mut own = KeyBytes::empty();
        own.0.copy_from_slice(&self.key.to_bytes());
        *own.0 == *seed.bytes()
    }

    /// EIP-191's `personal_sign` of `message`: ECDSA over secp256k1 of the keccak-256 of
    /// `0x19`, `Ethereum Signed Message:`, a newline, the message's length in bytes in decimal,
    /// and the message. Its nonce is RFC 6979's and its s is low. Each call is counted.
    pub fn personal_sign(&mut self, message: &[u8]) -> Result<WalletSig, SignError> {
        self.signatures += 1;
        let hash = Keccak256::new()
            .chain_update(b"\x19Ethereum Signed Message:\n")
            .chain_update(message.len().to_string())
            .chain_update(message)
            .finalize();
        let (sig, id) = self
            .key
            .sign_prehash_recoverable(&hash)
            .map_err(|_| SignError::Backend("secp256k1 signature"))?;
        let mut out = [0u8; 65];
        out[..64].copy_from_slice(&sig.to_bytes());
        out[64] = recovery_byte(id)?;
        Ok(WalletSig(out))
    }
}

impl fmt::Debug for WalletKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("WalletKey(..)")
    }
}

/// The recovery id as the signature's last byte: 27 or 28, as Monaco takes it. An id of 2 or 3 (r
/// reduced modulo the curve order, with probability about 2^-128) has no such byte and is refused.
fn recovery_byte(id: RecoveryId) -> Result<u8, SignError> {
    match id.to_byte() {
        v @ (0 | 1) => Ok(27 + v),
        _ => Err(SignError::Backend("recovery id past 1")),
    }
}

/// A wallet's signature: r (32 bytes) || s (32 bytes) || v (27 or 28). Its `Debug` shows nothing
/// of it.
#[derive(Copy, Clone, Eq, PartialEq, Hash)]
pub struct WalletSig([u8; 65]);

impl WalletSig {
    /// `0x` and the 130 lowercase hex digits the request carries.
    pub fn to_hex(&self) -> String {
        format!("0x{}", hex(&self.0))
    }
}

impl fmt::Debug for WalletSig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("WalletSig(..)")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_recovery_byte_is_27_or_28_and_an_x_reduced_id_is_refused() {
        assert_eq!(recovery_byte(RecoveryId::new(false, false)), Ok(27));
        assert_eq!(recovery_byte(RecoveryId::new(true, false)), Ok(28));
        for reduced in [RecoveryId::new(false, true), RecoveryId::new(true, true)] {
            assert_eq!(
                recovery_byte(reduced),
                Err(SignError::Backend("recovery id past 1"))
            );
        }
    }
}
