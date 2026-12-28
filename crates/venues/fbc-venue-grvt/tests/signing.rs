//! FBC-z0mi: GRVT's order signature, held to two proofs of its own (`fixtures/grvt/signing`): the
//! orders GRVT publishes with their hashes and signatures, and those an independent script signed
//! with a synthetic key. Then what is refused rather than signed: a size or price that is not whole
//! once scaled, one past its field, and an expiry that is past or more than 30 days away.

mod signing_vectors;

use fbc_core::{SignError, WallNs};
use fbc_venue_grvt::sign::{
    AssetId, GrvtSigner, KeyError, Order, PRODUCTION_CHAIN_ID, SubAccountId, digest,
    domain_separator,
};
use rust_decimal::Decimal;
use signing_vectors::{Row, header, hex, order, orders, published};

const DAY: i64 = 86_400_000_000_000;

fn signer(row: &Row) -> GrvtSigner {
    GrvtSigner::from_hex(&row["private_key"], row["chain_id"].parse().unwrap()).unwrap()
}

/// The first order of the script's, and an instant just before its expiry.
fn plain() -> (Row, Order, WallNs) {
    let row = orders().remove(0);
    let order = order(&row);
    (row, order, WallNs(order.expires.0 - 1))
}

#[test]
fn every_order_hashes_and_signs_as_the_vectors_do() {
    let (theirs, ours) = (published(), orders());
    assert_eq!((theirs.len(), ours.len()), (4, 23));
    for row in theirs.iter().chain(&ours) {
        let name = &row["name"];
        let is = |column: &str, value: String| {
            // GRVT publishes the hashes and the address with one of its two keys only.
            let wanted = &row[column];
            assert!(wanted == "-" || *wanted == value, "{name}: {column}");
        };
        let order = order(row);
        let domain = domain_separator(row["chain_id"].parse().unwrap());
        let hash = order.struct_hash().unwrap();
        is("domain", hex(&domain));
        is("struct_hash", hex(&hash));
        is("digest", hex(&digest(&domain, &hash)));

        let signer = signer(row);
        is("address", signer.address().as_str().to_owned());
        let sig = signer.sign(&order, WallNs(order.expires.0 - 1)).unwrap();
        is("r", sig.r_hex());
        is("s", sig.s_hex());
        is("v", sig.v().to_string());
    }
}

/// Every column of the script's orders that is signed takes more than one value, so a field left
/// out of the hash, or in another's place, cannot pass for one that is there.
#[test]
fn the_vectors_vary_every_field_that_is_signed() {
    let rows = orders();
    for column in [
        "chain_id",
        "sub_account",
        "time_in_force",
        "post_only",
        "reduce_only",
        "asset_id",
        "base_decimals",
        "contract_size",
        "limit_price_signed",
        "buy",
        "nonce",
        "expiration",
        "v",
    ] {
        assert!(
            rows.iter().any(|r| r[column] != rows[0][column]),
            "{column}"
        );
    }
}

#[test]
fn production_is_chain_325() {
    assert_eq!(PRODUCTION_CHAIN_ID, 325);
    let row = &orders()[0];
    assert_eq!(row["chain_id"], "325");
    assert_eq!(hex(&domain_separator(PRODUCTION_CHAIN_ID)), row["domain"]);
}

#[test]
fn the_key_is_taken_with_or_without_0x_and_in_either_case() {
    let (row, order, wall) = plain();
    let key = &row["private_key"];
    for text in [format!("0x{key}"), key.to_uppercase()] {
        let signer = GrvtSigner::from_hex(&text, 325).unwrap();
        assert_eq!(signer.address().as_str(), row["address"]);
        assert_eq!(signer.sign(&order, wall).unwrap().r_hex(), row["r"]);
    }
    for (bad, why) in [
        (String::new(), KeyError::NotHex),
        (key[1..].to_owned(), KeyError::NotHex),
        (format!("{key}0"), KeyError::NotHex),
        (format!("0x0x{}", &key[2..]), KeyError::NotHex),
        (format!(" {key}"), KeyError::NotHex),
        (format!("{}g", &key[1..]), KeyError::NotHex),
        ("0".repeat(64), KeyError::OutOfRange),
        ("f".repeat(64), KeyError::OutOfRange),
    ] {
        assert_eq!(GrvtSigner::from_hex(&bad, 325).map(|_| ()), Err(why));
    }
}

/// `field` set to `value` under `decimals` base decimals, hashed and signed alike.
fn with(value: &str, decimals: u8, field: fn(&mut Order) -> &mut Decimal) -> Result<(), SignError> {
    let (row, mut order, wall) = plain();
    order.base_decimals = decimals;
    *field(&mut order) = Decimal::from_str_exact(value).unwrap();
    let signed = signer(&row).sign(&order, wall).map(|_| ());
    assert_eq!(order.struct_hash().map(|_| ()), signed, "{value}");
    signed
}

#[test]
fn a_size_not_whole_at_the_base_decimals_is_refused() {
    let size = |value, decimals| with(value, decimals, |o| &mut o.size);
    let inexact = Err(SignError::Unsignable("size finer than the base decimals"));
    // The two sizes GRVT's own SDK rounds down.
    assert_eq!(size("1.1231231234", 9), inexact);
    assert_eq!(size("1.1231231239", 9), inexact);
    assert_eq!(size("1.123123123", 9), Ok(()));
    assert_eq!(size("0.5", 0), inexact);
    assert_eq!(size("0.0000001", 6), inexact);
    assert_eq!(size("0.000001", 6), Ok(()));
    // Zeros at the end are no finer.
    assert_eq!(size("1.500000000000", 1), Ok(()));

    let sign = Err(SignError::Unsignable("size not above zero"));
    assert_eq!(size("0", 9), sign);
    assert_eq!(size("0.000", 9), sign);
    assert_eq!(size("-0.25", 9), sign);

    let past = Err(SignError::Unsignable("size past 64 bits"));
    assert_eq!(size("18446744073709551615", 0), Ok(()));
    assert_eq!(size("18446744073709551616", 0), past);
    assert_eq!(size("18446744073.709551616", 9), past);
    // A power of ten past 128 bits, and a product past them.
    assert_eq!(size("1", u8::MAX), past);
    assert_eq!(size("18446744073709551615", 38), past);
}

#[test]
fn a_price_not_whole_in_billionths_is_refused_whatever_the_base_decimals() {
    let price = |value, decimals| with(value, decimals, |o| &mut o.limit_price);
    let inexact = Err(SignError::Unsignable("price finer than a billionth"));
    for decimals in [9, 18] {
        // The two prices GRVT's own SDK rounds down.
        assert_eq!(price("68900.7771234794", decimals), inexact);
        assert_eq!(price("68900.7771234799", decimals), inexact);
        assert_eq!(price("68900.777123479", decimals), Ok(()));
        let sign = Err(SignError::Unsignable("price not above zero"));
        assert_eq!(price("0", decimals), sign);
        assert_eq!(price("-1", decimals), sign);
        assert_eq!(price("18446744073.709551615", decimals), Ok(()));
        let past = Err(SignError::Unsignable("price past 64 bits"));
        assert_eq!(price("18446744073.709551616", decimals), past);
    }
}

#[test]
fn an_expiry_past_or_more_than_30_days_away_is_refused_to_the_nanosecond() {
    let (row, mut order, _) = plain();
    let signer = signer(&row);
    let wall = 1_790_000_000_000_000_001;
    let mut at = |expires: i64, wall: i64| {
        order.expires = WallNs(expires);
        signer.sign(&order, WallNs(wall)).map(|_| ())
    };
    let past = Err(SignError::Unsignable("expiry not after now"));
    assert_eq!(at(wall - 1, wall), past);
    assert_eq!(at(wall, wall), past);
    assert_eq!(at(wall + 1, wall), Ok(()));
    let far = Err(SignError::Unsignable("expiry more than 30 days away"));
    assert_eq!(at(wall + 30 * DAY, wall), Ok(()));
    assert_eq!(at(wall + 30 * DAY + 1, wall), far);
    // A clock near either end of its range neither overflows nor admits what it should not.
    assert_eq!(at(i64::MAX, i64::MAX - 1), Ok(()));
    assert_eq!(at(i64::MAX, i64::MIN), far);
    // An expiry before 1970 is after an earlier clock, and still no expiry.
    let none = Err(SignError::Unsignable("expiry before 1970"));
    assert_eq!(at(-1, -2), none);
}

#[test]
fn a_sub_account_is_the_digits_of_a_64_bit_number_and_nothing_else() {
    for (text, id) in [("1", 1), ("18446744073709551615", u64::MAX)] {
        assert_eq!(SubAccountId::parse(text).unwrap().get(), id);
    }
    for bad in [
        "",
        "0",
        "01",
        "+1",
        "-1",
        " 1",
        "1 ",
        "1.0",
        "0x1",
        "a",
        "18446744073709551616",
    ] {
        assert_eq!(SubAccountId::parse(bad), None, "{bad:?}");
    }
}

#[test]
fn an_asset_is_a_hex_number_of_up_to_32_bytes() {
    // The same number, however it is written.
    let short = AssetId::from_hex("0xa1").unwrap();
    assert_eq!(AssetId::from_hex("0xA1"), Ok(short));
    assert_eq!(AssetId::from_hex(&format!("0x{:0>64}", "a1")), Ok(short));
    assert_ne!(AssetId::from_hex("0xa10"), Ok(short));
    let refused = Err(SignError::Unsignable(
        "instrument hash not 0x and up to 64 hex digits",
    ));
    let long = format!("0x{:0>65}", "a1");
    for bad in ["", "0x", "a1", "0Xa1", "0xg", "0x a1", "0x0", "0x+1", &long] {
        assert_eq!(AssetId::from_hex(bad), refused, "{bad:?}");
    }
}

#[test]
fn no_printed_form_shows_the_key_the_account_or_the_signature() {
    let (row, order, wall) = plain();
    let signer = signer(&row);
    assert_eq!(format!("{signer:?}"), "GrvtSigner(..)");
    assert_eq!(format!("{:?}", signer.address()), "Address(..)");
    assert_eq!(
        format!("{:?}", signer.sign(&order, wall).unwrap()),
        "OrderSig(..)"
    );
    assert_eq!(format!("{:?}", order.sub_account), "SubAccountId(..)");
    assert_eq!(KeyError::NotHex.to_string(), "not 64 hex digits");
    assert_eq!(
        KeyError::OutOfRange.to_string(),
        "not a secp256k1 key in range"
    );
    assert_eq!(header("address"), signer.address().as_str());
}
