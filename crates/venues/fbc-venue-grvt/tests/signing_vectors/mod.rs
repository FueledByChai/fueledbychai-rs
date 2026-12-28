//! Reading `fixtures/grvt/signing/`, for the signer's tests and the login's, so that no key- or
//! address-shaped value sits in this crate (decision 0009).

#![allow(dead_code)]

use std::collections::BTreeMap;
use std::path::PathBuf;

use fbc_core::{Side, WallNs};
use fbc_venue_grvt::sign::{AssetId, Order, SubAccountId, TimeInForce};

pub type Row = BTreeMap<String, String>;

fn text(name: &str) -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../fixtures/grvt/signing")
        .join(name);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{path:?}: {e}"))
}

/// The rows of a tab-separated file by column name; `#` starts a comment line.
fn rows(name: &str) -> Vec<Row> {
    let text = text(name);
    let mut lines = text.lines().filter(|l| !l.starts_with('#'));
    let columns: Vec<&str> = lines.next().expect("a header").split('\t').collect();
    lines
        .map(|line| {
            let values: Vec<&str> = line.split('\t').collect();
            assert_eq!(values.len(), columns.len(), "{name}: {line}");
            let cells = columns.iter().zip(values);
            cells.map(|(c, v)| (c.to_string(), v.to_owned())).collect()
        })
        .collect()
}

/// GRVT's published orders, each with the key it was signed with.
pub fn published() -> Vec<Row> {
    rows("published.tsv")
}

/// The orders `oracle.py` signed, each given the synthetic key and address of the file's header.
pub fn orders() -> Vec<Row> {
    let mut rows = rows("orders.tsv");
    for row in &mut rows {
        row.insert("private_key".into(), header("private_key"));
        row.insert("address".into(), header("address"));
    }
    rows
}

/// A value of the header of `orders.tsv`: the synthetic `private_key`, 64 hex digits, or its
/// EIP-55 `address`.
pub fn header(name: &str) -> String {
    let text = text("orders.tsv");
    let mut lines = text.lines().filter_map(|l| l.strip_prefix("# "));
    let value = lines.find_map(|l| l.strip_prefix(name)?.strip_prefix(": "));
    value.unwrap_or_else(|| panic!("no {name}")).to_owned()
}

/// The order a row states, as the signer takes it.
pub fn order(row: &Row) -> Order {
    let flag = |column: &str| row[column].parse::<bool>().unwrap();
    Order {
        sub_account: SubAccountId::parse(&row["sub_account"]).unwrap(),
        time_in_force: match row["time_in_force"].as_str() {
            "GOOD_TILL_TIME" => TimeInForce::GoodTillTime,
            "IMMEDIATE_OR_CANCEL" => TimeInForce::ImmediateOrCancel,
            other => panic!("{other}"),
        },
        post_only: flag("post_only"),
        reduce_only: flag("reduce_only"),
        asset: AssetId::from_hex(&row["asset_id"]).unwrap(),
        base_decimals: row["base_decimals"].parse().unwrap(),
        side: if flag("buy") { Side::Buy } else { Side::Sell },
        size: row["size"].parse().unwrap(),
        limit_price: row["limit_price"].parse().unwrap(),
        nonce: row["nonce"].parse().unwrap(),
        expires: WallNs(row["expiration"].parse().unwrap()),
    }
}

pub fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

pub fn unhex(text: &str) -> Vec<u8> {
    assert!(text.len().is_multiple_of(2), "whole bytes");
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).expect("hex digits"))
        .collect()
}
