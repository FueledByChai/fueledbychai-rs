//! FBC-z72t: the signer reproduces `fixtures/monaco/signing/` byte for byte: Monaco's published
//! worked example, RFC 8032 section 7.1's ed25519 vectors, a public EIP-191 signature, EIP-55's
//! addresses, and decision 0184's derivation as an independent script computes it; and it refuses
//! a malformed key or seed. The fixtures' README says where each value comes from.

mod signing_vectors;

use ed25519_dalek::{Signature, Verifier, VerifyingKey};
use fbc_core::{HttpMethod, WallNs};
use fbc_venue_monaco::sign::{
    Address, KeyError, SessionKey, SessionRole, SessionSeed, WalletKey, request_text, timestamp_ms,
    ws_auth_text,
};
use sha2::{Digest, Sha256};
use signing_vectors::{Derived, array, hex, rows, unhex};

/// Whether `signature` verifies under `public_key` by ed25519's own rule, not by comparison.
fn verifies(public_key: &str, message: &[u8], signature: &str) -> bool {
    let key = VerifyingKey::from_bytes(&array(public_key)).unwrap();
    key.verify(message, &Signature::from_bytes(&array(signature)))
        .is_ok()
}

#[test]
fn rfc_8032s_ed25519_vectors() {
    let rows = rows("ed25519.tsv");
    let names: Vec<_> = rows.iter().map(|r| r["name"].as_str()).collect();
    assert_eq!(names, ["1", "2", "3", "1024", "SHA(abc)"]);
    for row in rows {
        let key = SessionKey::from_private_half(&array(&row["private_key"]));
        assert_eq!(key.public_hex(), row["public_key"], "{}", row["name"]);
        let message = unhex(&row["message_hex"]);
        let signature = key.sign(&message).to_hex();
        assert_eq!(signature, row["signature"], "{}", row["name"]);
        assert!(verifies(key.public_hex(), &message, &signature));
    }
}

#[test]
fn monacos_published_signature() {
    let rows = rows("request.tsv");
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    let key = SessionKey::from_private_half(&array(&row["private_key"]));
    assert_eq!(key.public_hex(), row["public_key"]);
    assert_eq!(row["method"], "POST");
    let body = row["body"].as_bytes();
    let at = timestamp_ms(WallNs(1_788_868_800_000_000_000));
    assert_eq!(at.to_string(), row["timestamp_ms"]);
    let text = request_text(HttpMethod::Post, &row["path"], at, body);
    assert_eq!(
        text,
        format!(
            "POST\n/api/v1/orders/cancel\n1788868800000\n{}",
            row["body_sha256"]
        )
    );
    assert_eq!(key.sign(text.as_bytes()).to_hex(), row["signature"]);
}

#[test]
fn a_public_eip_191_signature_and_its_wallets_address() {
    let rows = rows("eip191.tsv");
    assert_eq!(rows.len(), 1);
    let row = &rows[0];
    let mut key = WalletKey::from_hex(&row["private_key"]).unwrap();
    assert_eq!(key.address().as_str(), row["address"]);
    let signature = key.personal_sign(row["message"].as_bytes()).unwrap();
    assert_eq!(signature.to_hex(), row["signature"]);
    assert_eq!(key.signatures(), 1);
    // An upper-case key is the same key.
    let upper = format!("0x{}", row["private_key"][2..].to_uppercase());
    let same = WalletKey::from_hex(&upper).unwrap();
    assert_eq!(same.address(), key.address());
}

#[test]
fn eip_55s_addresses() {
    let rows = rows("eip55.tsv");
    assert_eq!(rows.len(), 8);
    for row in rows {
        let raw = array(&row["address"][2..]);
        assert_eq!(
            Address::new(raw).as_str(),
            row["address"],
            "{}",
            row["name"]
        );
    }
}

/// Decision 0184's derivation, and what each derived key signs, as `oracle.py` computed them.
#[test]
fn the_derivation_and_its_keys_signatures_agree_with_the_oracle() {
    let derived = Derived::read();
    // The fixture's secrets are what its SYNTHETIC file says: hashes of made-up phrases.
    for (phrase, value) in [
        (derived.header("seed_phrase"), derived.seed()),
        (derived.header("wallet_phrase"), &derived.wallet_key()[2..]),
    ] {
        assert_eq!(hex(&Sha256::digest(phrase.as_bytes())), value);
    }
    let seed = SessionSeed::from_hex(derived.seed()).unwrap();
    assert_eq!(derived.rows.len(), 14);
    for row in &derived.rows {
        let role = match row["role"].as_str() {
            "agent" => SessionRole::Agent,
            _ => SessionRole::Owner,
        };
        let started = WallNs(row["started_ns"].parse().unwrap());
        let key = seed.derive(role, started);
        assert_eq!(key.public_hex(), row["public_key"], "{role:?} {started:?}");
        // The same private half: an ed25519 signature is a pure function of it.
        let expected = SessionKey::from_private_half(&array(&row["private_key"]));
        assert_eq!(key.sign(b"x"), expected.sign(b"x"));

        let at = timestamp_ms(started);
        assert_eq!(at.to_string(), row["timestamp_ms"]);
        let text = ws_auth_text(key.public_hex(), at);
        assert_eq!(text, format!("WS-AUTH\n{}\n{at}", row["public_key"]));
        assert_eq!(key.sign(text.as_bytes()).to_hex(), row["ws_auth_signature"]);
        // A request with a query and no body.
        let text = request_text(HttpMethod::Get, &row["get_path"], at, b"");
        assert_eq!(key.sign(text.as_bytes()).to_hex(), row["get_signature"]);
    }
    let mut keys: Vec<_> = derived.rows.iter().map(|r| &r["public_key"]).collect();
    keys.sort();
    keys.dedup();
    assert_eq!(keys.len(), 14, "each role and instant has its own key");
}

#[test]
fn a_malformed_key_or_seed_is_refused() {
    let derived = Derived::read();
    let (seed, wallet) = (derived.seed(), derived.wallet_key());
    let refused = |text: &str| SessionSeed::from_hex(text).map(|_| ()).unwrap_err();
    for bad in [
        &seed[1..],
        &format!("{seed}0"),
        &format!("0x{seed}"),
        &format!("{}g", &seed[1..]),
        &format!("{seed}\n"),
        "",
    ] {
        assert_eq!(refused(bad), KeyError::SeedNotHex);
    }
    let refused = |text: &str| WalletKey::from_hex(text).map(|_| ()).unwrap_err();
    for bad in [
        &wallet[2..],
        &wallet[..65],
        &format!("{wallet}0"),
        &wallet.replace("0x", "0X"),
        &format!("{}g", &wallet[..65]),
        "0x",
        "",
    ] {
        assert_eq!(refused(bad), KeyError::WalletNotHex);
    }
    for out_of_range in ["0", "f"] {
        assert_eq!(
            refused(&format!("0x{}", out_of_range.repeat(64))),
            KeyError::WalletOutOfRange
        );
    }
    // The wallet key's digits make a seed, which the sign-in's construction refuses by this.
    let wallet = WalletKey::from_hex(wallet).unwrap();
    let same = SessionSeed::from_hex(&derived.wallet_key()[2..]).unwrap();
    assert!(wallet.is_seed(&same));
    assert!(!wallet.is_seed(&SessionSeed::from_hex(seed).unwrap()));
}
