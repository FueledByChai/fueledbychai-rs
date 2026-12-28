//! GRVT's order signer (decision 0009: a review path; the owner reviews every change here).
//!
//! GRVT takes an order only with an EIP-712 signature by a key registered for the account: ECDSA
//! over secp256k1 of the Keccak-256 of `0x19 0x01`, a domain and the order as typed data
//! (<https://eips.ethereum.org/EIPS/eip-712>). [`Order`] is what is signed, [`digest`] what the
//! key signs, and [`GrvtSigner`] holds the key. The module is pure: it reads no configuration,
//! asks for nothing and knows no time but what it is given.
//!
//! No page of GRVT's gives the typed data. Its form is its own Python SDK's:
//! `EIP712_ORDER_MESSAGE_TYPE` and `get_EIP712_domain_data` in `grvt_raw_signing.py`, at commit
//! bb77839e of <https://github.com/gravity-technologies/grvt-pysdk>. The SDK rounds a size and a
//! price down to what the message can hold; here one that is not exact is refused.
//!
//! Only an order is signed. A transfer, a withdrawal, a wallet login and a change to a key are
//! typed data of other kinds, and nothing here builds one (decision 0194 item 4).
//!
//! `fixtures/grvt/signing/` holds the vectors the tests hold this to: the orders GRVT publishes
//! with their hashes and signatures, and those an independent script signed.
//!
//! The `auth` module reads the key from the consumer's credentials and hands over an initialized
//! [`GrvtSigner`] (decision 0043). It does not implement fbc-core's `OrderSigner`: an order signs
//! its expiry, which `PlaceWire` does not carry, and the signer reads no clock.
//!
//! # Key copies
//!
//! What is wiped. The key's hex digits are read straight into a 32-byte heap buffer, overwritten
//! with zeros (`zeroize`, volatile writes) before the function that fills it returns, a refused
//! key's included. The key itself is k256's `SigningKey`, on the heap for its whole life; ecdsa
//! 0.16.9's `Drop` for it zeroizes its scalar (`signing.rs` L380-L389).
//!
//! What is not. k256 0.13.4 (pinned exactly) and the crates under it (held by `Cargo.lock`) leave
//! copies we cannot reach: the key built by value on the stack before it is boxed, and for each
//! signature the copy of the key RFC 6979 draws the nonce from, the state it draws it with, and
//! the nonce and products of the signature's arithmetic. The Hibachi signer's module documentation
//! cites each. Beyond those, a moved value can leave a copy in a stack slot or register that no
//! code can name. The text a key is read from is the caller's to wipe (`Secret` wipes its own).

mod key;
mod order;

pub use key::{Address, GrvtSigner, KeyError, OrderSig};
pub use order::{AssetId, Order, SubAccountId, TimeInForce, digest, domain_separator};

/// The chain id GRVT's production signs under (<https://api-docs.grvt.io/>). The signer takes its
/// chain id as an argument, so nothing here chooses between this one and a test environment's.
pub const PRODUCTION_CHAIN_ID: u64 = 325;
