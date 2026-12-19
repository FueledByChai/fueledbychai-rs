//! Reading `fixtures/monaco/signing/`, for the signer's tests and the sign-in's, so that no key-
//! or address-shaped value sits in this crate (decision 0009).

#![allow(dead_code)]

use std::collections::BTreeMap;
use std::path::PathBuf;

pub type Row = BTreeMap<String, String>;

fn text(name: &str) -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../fixtures/monaco/signing")
        .join(name);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{path:?}: {e}"))
}

/// The rows of a tab-separated file by column name; `#` starts a comment line.
pub fn rows(name: &str) -> Vec<Row> {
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

/// `derived.tsv`: the synthetic seed and wallet key in its header, and the session keys
/// `oracle.py` derived.
pub struct Derived {
    header: BTreeMap<String, String>,
    pub rows: Vec<Row>,
}

impl Derived {
    pub fn read() -> Derived {
        let header = text("derived.tsv")
            .lines()
            .filter_map(|l| l.strip_prefix("# ")?.split_once(": "))
            .map(|(k, v)| (k.to_owned(), v.to_owned()))
            .collect();
        Derived {
            header,
            rows: rows("derived.tsv"),
        }
    }

    pub fn header(&self, name: &str) -> &str {
        &self.header[name]
    }

    /// The session seed, 64 hex digits.
    pub fn seed(&self) -> &str {
        self.header("seed")
    }

    /// The agent wallet's key, `0x` and 64 hex digits.
    pub fn wallet_key(&self) -> &str {
        self.header("wallet_key")
    }

    /// The agent wallet's EIP-55 address.
    pub fn wallet_address(&self) -> &str {
        self.header("wallet_address")
    }

    /// The row of `role` (`agent` or `owner`) in the sign-in started at `started`.
    pub fn row(&self, role: &str, started: i64) -> &Row {
        let started = started.to_string();
        self.rows
            .iter()
            .find(|r| r["role"] == role && r["started_ns"] == started)
            .unwrap_or_else(|| panic!("no {role} key at {started}"))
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

pub fn array<const N: usize>(text: &str) -> [u8; N] {
    unhex(text).try_into().expect("the bytes the field holds")
}
