//! A session's ed25519 key, and how a sign-in derives it from the seed (decision 0184).

use core::fmt;

use ed25519_dalek::{Signer, SigningKey};
use fbc_core::WallNs;
use hmac::digest::FixedOutput;
use hmac::{Hmac, Mac};
use sha2::Sha256;

use super::{KeyBytes, KeyError, hex};

/// What the derivation's message starts with: this use, and its version. Another layout takes
/// another label, so no two layouts can derive one key.
const LABEL: &[u8; 31] = b"fbc-venue-monaco session key v1";

/// Which of a sign-in's two session keys.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum SessionRole {
    /// The agent's own session, which the wallet signs in.
    Agent,
    /// The session that acts for the owner, which the agent's opens.
    Owner,
}

impl SessionRole {
    /// The byte that names the role in the derivation's message.
    const fn byte(self) -> u8 {
        match self {
            SessionRole::Agent => 1,
            SessionRole::Owner => 2,
        }
    }
}

/// The owner's one secret for an agent's sessions: 32 random bytes, of the same rank as the
/// agent wallet's key (decision 0184 item 4). Wiped when dropped; its `Debug` shows that a seed
/// is there. What is wiped and what is not is in the module's [key copies](super#key-copies).
pub struct SessionSeed(KeyBytes);

impl SessionSeed {
    /// The seed written as exactly 64 hex digits, either case, with no `0x`. A seed of zeros is
    /// refused (decision 0184 item 4). `text` itself is the caller's to wipe.
    pub fn from_hex(text: &str) -> Result<SessionSeed, KeyError> {
        let bytes = KeyBytes::from_hex(text).ok_or(KeyError::SeedNotHex)?;
        if *bytes.0 == [0u8; 32] {
            return Err(KeyError::SeedZero);
        }
        Ok(SessionSeed(bytes))
    }

    /// The seed's bytes, for the one comparison that needs them.
    pub(super) fn bytes(&self) -> &[u8; 32] {
        &self.0.0
    }

    /// The session key of `role` in the sign-in that started at `started` (decision 0184 item 2).
    /// Its private half is HMAC-SHA-256 under the seed of exactly 40 bytes, so no two inputs
    /// share a message:
    ///
    /// | Bytes | Holds |
    /// | - | - |
    /// | 0 to 30 | the ASCII text `fbc-venue-monaco session key v1`, with no terminator |
    /// | 31 | the role: `0x01` the agent's own, `0x02` the one acting for the owner |
    /// | 32 to 39 | `started`, nanoseconds since the Unix epoch, as a signed 64-bit big-endian integer |
    pub fn derive(&self, role: SessionRole, started: WallNs) -> SessionKey {
        let mut mac =
            Hmac::<Sha256>::new_from_slice(self.bytes()).expect("HMAC takes a key of any length");
        mac.update(LABEL);
        mac.update(&[role.byte()]);
        mac.update(&started.0.to_be_bytes());
        // Written straight into a buffer that is wiped before this returns.
        let mut private = KeyBytes::empty();
        mac.finalize_into((&mut *private.0).into());
        SessionKey::from_private_half(&private.0)
    }
}

impl fmt::Debug for SessionSeed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SessionSeed(..)")
    }
}

/// A session's ed25519 key: whoever holds its private half acts as the session until it ends.
/// It is never printed, its public half included: `Debug` shows only that a key is there. It is
/// not `Clone`, and its private half is wiped when it drops.
pub struct SessionKey {
    key: Box<SigningKey>,
    public: String,
}

impl SessionKey {
    /// The key whose private half (RFC 8032's 32-byte secret key) is `private`, which stays the
    /// caller's to wipe. A sign-in derives its keys ([`SessionSeed::derive`]); this is public for
    /// the published vectors, which state their private halves.
    pub fn from_private_half(private: &[u8; 32]) -> SessionKey {
        let key = Box::new(SigningKey::from_bytes(private));
        let public = hex(key.verifying_key().as_bytes());
        SessionKey { key, public }
    }

    /// The public half as Monaco takes it: 64 lowercase hex digits.
    pub fn public_hex(&self) -> &str {
        &self.public
    }

    /// The ed25519 signature of `message`.
    pub fn sign(&self, message: &[u8]) -> SessionSig {
        SessionSig(self.key.sign(message).to_bytes())
    }
}

impl fmt::Debug for SessionKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SessionKey(..)")
    }
}

/// An ed25519 signature. Its `Debug` shows nothing of it: Monaco takes a signed request again for
/// 30 seconds.
#[derive(Copy, Clone, Eq, PartialEq, Hash)]
pub struct SessionSig([u8; 64]);

impl SessionSig {
    /// The 128 lowercase hex digits the request or frame carries.
    pub fn to_hex(&self) -> String {
        hex(&self.0)
    }
}

impl fmt::Debug for SessionSig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SessionSig(..)")
    }
}
