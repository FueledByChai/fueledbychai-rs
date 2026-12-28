//! An order as GRVT signs it: its fields, how each is scaled and checked, and its EIP-712 hash.

use core::fmt;

use fbc_core::{Side, SignError, WallNs};
use rust_decimal::Decimal;
use sha3::{Digest, Keccak256};

/// EIP-712's `encodeType` of each struct. An order's is followed by the leg's, which it refers to.
const DOMAIN_TYPE: &str = "EIP712Domain(string name,string version,uint256 chainId)";
const ORDER_TYPE: &str = "Order(uint64 subAccountID,bool isMarket,uint8 timeInForce,bool postOnly,\
                          bool reduceOnly,OrderLeg[] legs,uint32 nonce,int64 expiration)";
const LEG_TYPE: &str =
    "OrderLeg(uint256 assetID,uint64 contractSize,uint64 limitPrice,bool isBuyingContract)";

const DOMAIN_NAME: &str = "GRVT Exchange";
const DOMAIN_VERSION: &str = "0";

/// A price is signed in billionths on every market, whatever its quote decimals (`PRICE_MULTIPLIER`
/// in GRVT's SDK).
const PRICE_DECIMALS: u8 = 9;

/// The furthest expiry GRVT takes: 30 days (<https://api-docs.grvt.io/trading_api/>, Signature).
const MAX_EXPIRY_NS: i64 = 30 * 86_400 * 1_000_000_000;

/// The sub-account an order is for. It names an account, so its `Debug` shows nothing of it.
#[derive(Copy, Clone, Eq, PartialEq, Hash)]
pub struct SubAccountId(u64);

impl SubAccountId {
    /// The id as GRVT writes it: the digits of a 64-bit number above zero, with no zero before
    /// them. `None` for anything else.
    pub fn parse(text: &str) -> Option<SubAccountId> {
        let digits = text.bytes().all(|b| b.is_ascii_digit()) && !text.starts_with('0');
        // An empty text is no number to `parse`.
        text.parse().ok().filter(|_| digits).map(SubAccountId)
    }

    /// The number, for the request that names it. Never log it.
    pub fn get(self) -> u64 {
        self.0
    }
}

impl fmt::Debug for SubAccountId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SubAccountId(..)")
    }
}

/// A market as an order signs it: its `instrument_hash`, the spec's native id, as a 256-bit number.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub struct AssetId([u8; 32]);

impl AssetId {
    /// The number `text` writes as `0x` and 1 to 64 hex digits, not zero.
    pub fn from_hex(text: &str) -> Result<AssetId, SignError> {
        let refused = SignError::Unsignable("instrument hash not 0x and up to 64 hex digits");
        let digits = text.strip_prefix("0x").ok_or(refused)?;
        if digits.len() > 64 {
            return Err(refused);
        }
        let mut bytes = [0u8; 32];
        for (i, digit) in digits.chars().rev().enumerate() {
            let value = digit.to_digit(16).ok_or(refused)? as u8;
            bytes[31 - i / 2] |= value << (4 * (i % 2));
        }
        if bytes == [0u8; 32] {
            return Err(refused);
        }
        Ok(AssetId(bytes))
    }
}

/// How long an order stands, by the number GRVT signs. It has two more, all-or-none and
/// fill-or-kill, which fbc-core has no order for.
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub enum TimeInForce {
    /// Until its expiry.
    GoodTillTime = 1,
    ImmediateOrCancel = 3,
}

/// Everything an order's signature covers. What the request carries beside it is not signed, the
/// client order id above all: two orders alike here are one payload to GRVT, whatever their client
/// ids, so the nonce and the expiry are what tells them apart.
///
/// It is always a limit order with one leg: `isMarket` is signed false (decision 0194 item 2).
#[derive(Copy, Clone, Eq, PartialEq, Hash, Debug)]
pub struct Order {
    pub sub_account: SubAccountId,
    pub time_in_force: TimeInForce,
    pub post_only: bool,
    pub reduce_only: bool,
    pub asset: AssetId,
    /// The market's `base_decimals`, which scale its size.
    pub base_decimals: u8,
    pub side: Side,
    pub size: Decimal,
    pub limit_price: Decimal,
    pub nonce: u32,
    /// When the signature ends, to the nanosecond, and never rounded: the nonce is random, so two
    /// orders may share one, and only the expiry then keeps them apart.
    pub expires: WallNs,
}

impl Order {
    /// EIP-712's `hashStruct` of the order. Refused when a part cannot be signed exactly: a size
    /// or price that is not a whole number once scaled, not above zero or past 64 bits, or an
    /// expiry before 1970.
    pub fn struct_hash(&self) -> Result<[u8; 32], SignError> {
        let expires = u64::try_from(self.expires.0)
            .map_err(|_| SignError::Unsignable("expiry before 1970"))?;
        let size = scaled(self.size, self.base_decimals, &SIZE)?;
        let price = scaled(self.limit_price, PRICE_DECIMALS, &PRICE)?;
        let leg = keccak(&[
            &keccak(&[LEG_TYPE.as_bytes()]),
            &self.asset.0,
            &word(size),
            &word(price),
            &word(u64::from(self.side == Side::Buy)),
        ]);
        let is_market = false;
        Ok(keccak(&[
            &keccak(&[ORDER_TYPE.as_bytes(), LEG_TYPE.as_bytes()]),
            &word(self.sub_account.0),
            &word(u64::from(is_market)),
            &word(self.time_in_force as u64),
            &word(u64::from(self.post_only)),
            &word(u64::from(self.reduce_only)),
            // The hash of the array: of its one leg's hash.
            &keccak(&[&leg]),
            &word(u64::from(self.nonce)),
            &word(expires),
        ]))
    }

    /// Refuses an expiry that is not after `wall`, or is more than 30 days after it.
    pub(super) fn check_expiry(&self, wall: WallNs) -> Result<(), SignError> {
        if self.expires <= wall {
            return Err(SignError::Unsignable("expiry not after now"));
        }
        if self.expires.0 > wall.0.saturating_add(MAX_EXPIRY_NS) {
            return Err(SignError::Unsignable("expiry more than 30 days away"));
        }
        Ok(())
    }
}

/// EIP-712's domain separator for GRVT on `chain_id`.
pub fn domain_separator(chain_id: u64) -> [u8; 32] {
    keccak(&[
        &keccak(&[DOMAIN_TYPE.as_bytes()]),
        &keccak(&[DOMAIN_NAME.as_bytes()]),
        &keccak(&[DOMAIN_VERSION.as_bytes()]),
        &word(chain_id),
    ])
}

/// What the key signs, from [`domain_separator`] and [`Order::struct_hash`].
pub fn digest(domain: &[u8; 32], struct_hash: &[u8; 32]) -> [u8; 32] {
    keccak(&[b"\x19\x01", domain, struct_hash])
}

/// Why a size or price is refused.
struct Refusals {
    finer: &'static str,
    not_positive: &'static str,
    past: &'static str,
}

const SIZE: Refusals = Refusals {
    finer: "size finer than the base decimals",
    not_positive: "size not above zero",
    past: "size past 64 bits",
};

const PRICE: Refusals = Refusals {
    finer: "price finer than a billionth",
    not_positive: "price not above zero",
    past: "price past 64 bits",
};

/// `value` x 10^`decimals`, exactly.
fn scaled(value: Decimal, decimals: u8, refusals: &Refusals) -> Result<u64, SignError> {
    if value <= Decimal::ZERO {
        return Err(SignError::Unsignable(refusals.not_positive));
    }
    // The fewest digits after the point that hold the value.
    let value = value.normalize();
    let zeros = u32::from(decimals)
        .checked_sub(value.scale())
        .ok_or(SignError::Unsignable(refusals.finer))?;
    10i128
        .checked_pow(zeros)
        .and_then(|power| value.mantissa().checked_mul(power))
        .and_then(|whole| u64::try_from(whole).ok())
        .ok_or(SignError::Unsignable(refusals.past))
}

/// A number, or a flag as 0 or 1, as EIP-712 encodes it: 32 bytes, big-endian. Every number here
/// is unsigned or checked not to be negative.
fn word(value: u64) -> [u8; 32] {
    let mut word = [0u8; 32];
    word[24..].copy_from_slice(&value.to_be_bytes());
    word
}

/// The Keccak-256 of `parts`, one after another.
pub(super) fn keccak(parts: &[&[u8]]) -> [u8; 32] {
    let mut hash = Keccak256::new();
    for part in parts {
        hash.update(part);
    }
    hash.finalize().into()
}
