//! Decision 0004, design §4.3: client ids are minted only under a held namespace lease, survive
//! a restart without re-issuing a sequence, and round-trip through the canonical codec in every
//! wire format, while ids minted by any other system decode as `Unparseable`. Decision 0197: the
//! 64-bit layout, its floor, and a mint that makes no id its format cannot carry; its properties
//! run on proptest with a fixed seed (decision 0037).

use std::collections::HashSet;
use std::fs;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};

mod common;

use common::{exec_caps, market_data_only_caps, uuid_caps};
use fbc_core::{
    AccountKey, Charset, CidMatch, CidMint, ClientIdFormat, ClientOrderId, IdError, LeaseError,
    Namespace, NamespaceLease, VenueFeeSign, WallNs, decode_cid, dispatch, dispatch_market_data,
    encode_cid,
};
use proptest::prelude::*;
use proptest::test_runner::RngSeed;

/// A fresh lock directory per test, removed when dropped. The library names no path; the caller
/// supplies one, as the consumer does in production.
struct LockDir(PathBuf);

impl LockDir {
    fn new() -> LockDir {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!("fbc-core-ids-{}-{n}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        LockDir(dir)
    }
}

impl Drop for LockDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

const ACCOUNT: AccountKey = AccountKey::new(7);
const OWN: Namespace = Namespace::new(12);
const OTHER: Namespace = Namespace::new(40_001);

/// 2026-10-02T00:00:00Z in nanoseconds.
const START: WallNs = WallNs(1_759_363_200_000_000_000);

fn formats() -> Vec<ClientIdFormat> {
    vec![
        ClientIdFormat::Alnum {
            max_len: 32,
            charset: Charset::Alphanumeric,
        },
        ClientIdFormat::Alnum {
            max_len: 32,
            charset: Charset::LowerAlphanumeric,
        },
        ClientIdFormat::Uuid,
        ClientIdFormat::Numeric { max_digits: 36 },
        ClientIdFormat::Hex { len: 30 },
        ClientIdFormat::Hex { len: 32 },
    ]
}

/// [`formats`], which carry every seq, and the 64-bit format, which does not.
fn formats_and_u64() -> Vec<ClientIdFormat> {
    let mut all = formats();
    all.push(ClientIdFormat::U64);
    all
}

fn mint_all(
    dir: &LockDir,
    ns: Namespace,
    hwm: u64,
    snapshot_max: u64,
    n: usize,
) -> Vec<ClientOrderId> {
    let lease = NamespaceLease::acquire(&dir.0, ACCOUNT, ns).unwrap();
    let mut mint = CidMint::new(lease, ClientIdFormat::Uuid, hwm, snapshot_max, START);
    (0..n).map(|_| mint.mint().unwrap()).collect()
}

#[test]
fn every_minted_id_round_trips_in_every_format() {
    let dir = LockDir::new();
    let mut ids = mint_all(&dir, OWN, 0, 0, 5_000);
    // The top of the sequence space too, up to the last id a mint can issue.
    ids.extend(mint_all(&dir, OWN, u64::MAX - 100, 0, 100));
    ids.extend(mint_all(&dir, Namespace::new(0), 0, 0, 10));
    ids.extend(mint_all(&dir, Namespace::new(u16::MAX), u64::MAX - 1, 0, 1));

    for fmt in formats() {
        let mut seen = HashSet::new();
        for &cid in &ids {
            let wire = encode_cid(&fmt, cid).unwrap();
            assert!(seen.insert(wire), "{fmt:?} encoded two ids as {wire}");
            assert_eq!(
                decode_cid(&fmt, cid.namespace(), &wire),
                CidMatch::Ours(cid),
                "{fmt:?} {wire}"
            );
        }
    }
}

#[test]
fn wire_ids_fit_their_format() {
    let dir = LockDir::new();
    let cid = mint_all(&dir, OWN, u64::MAX - 1, 0, 1)[0];
    for fmt in formats() {
        let wire = encode_cid(&fmt, cid).unwrap();
        match fmt {
            ClientIdFormat::Alnum { max_len, charset } => {
                assert!(wire.len() <= usize::from(max_len));
                let ok = |c: char| match charset {
                    Charset::Alphanumeric => c.is_ascii_alphanumeric(),
                    Charset::LowerAlphanumeric => c.is_ascii_digit() || c.is_ascii_lowercase(),
                };
                assert!(wire.chars().all(ok), "{wire}");
            }
            ClientIdFormat::Uuid => {
                assert_eq!(wire.len(), 36);
                assert_eq!(&wire[14..15], "8", "a version 8 UUID: {wire}");
            }
            ClientIdFormat::Numeric { max_digits } => {
                assert!(wire.len() <= usize::from(max_digits));
                assert!(wire.bytes().all(|b| b.is_ascii_digit()), "{wire}");
            }
            ClientIdFormat::Hex { len } => {
                assert_eq!(wire.len(), usize::from(len));
                assert!(wire.bytes().all(|b| b.is_ascii_hexdigit()), "{wire}");
            }
            ClientIdFormat::U64 => unreachable!("not among the formats that carry every seq"),
        }
    }
}

#[test]
fn another_namespace_decodes_as_foreign() {
    let dir = LockDir::new();
    let theirs = mint_all(&dir, OTHER, 0, 0, 50);
    for fmt in formats() {
        for &cid in &theirs {
            let wire = encode_cid(&fmt, cid).unwrap();
            assert_eq!(
                decode_cid(&fmt, OWN, &wire),
                CidMatch::Foreign(OTHER),
                "{fmt:?} {wire}"
            );
        }
    }
}

#[test]
fn ids_minted_by_other_systems_decode_as_unparseable() {
    // The Java brokers seed an AtomicLong with System.currentTimeMillis() and count up from it.
    let java_ms: Vec<String> = (0..1_000u64)
        .map(|i| (1_759_363_200_000 + i).to_string())
        .collect();
    let foreign = [
        "f47ac10b-58cc-4372-a567-0e02b2c3d479", // a random (version 4) UUID
        "F47AC10B-58CC-4372-A567-0E02B2C3D479",
        "0193a7b2-6f1e-7c3d-9a4b-5e6f7a8b9c0d", // a version 7 UUID
        "MY_ORDER_1759363200000",
        "1759363200000-4821",
        "",
        "9",
        "0",
        "00000000000000000000000000000000",
        "ffffffffffffffffffffffffffffff",
        // Multi-byte text whose byte length matches a layout must not split a character.
        "ééééééééééééééé",
        "éééééééééééééééé",
        "0éééééééééééééé0",
        "0ééééééééééééééé0",
        "9010001272063516672000012é",
    ];
    for fmt in formats_and_u64() {
        for wire in java_ms.iter().map(String::as_str).chain(foreign) {
            assert_eq!(
                decode_cid(&fmt, OWN, wire),
                CidMatch::Unparseable,
                "{fmt:?} {wire:?}"
            );
        }
    }
}

#[test]
fn a_corrupted_id_decodes_as_unparseable() {
    let dir = LockDir::new();
    let ids = mint_all(&dir, OWN, 0, 0, 20);
    for fmt in formats() {
        for &cid in &ids {
            let wire = encode_cid(&fmt, cid).unwrap();
            let bytes = wire.as_bytes();
            for i in 0..bytes.len() {
                if bytes[i] == b'-' {
                    continue;
                }
                for replacement in *b"05afZ" {
                    if replacement.eq_ignore_ascii_case(&bytes[i]) {
                        continue;
                    }
                    let mut changed = bytes.to_vec();
                    changed[i] = replacement;
                    let changed = String::from_utf8(changed).unwrap();
                    assert_eq!(
                        decode_cid(&fmt, OWN, &changed),
                        CidMatch::Unparseable,
                        "{fmt:?} {wire} -> {changed}"
                    );
                }
            }
            // Truncated or extended ids are not ours either.
            assert_eq!(decode_cid(&fmt, OWN, &wire[1..]), CidMatch::Unparseable);
            assert_eq!(
                decode_cid(&fmt, OWN, &format!("{wire}0")),
                CidMatch::Unparseable
            );
        }
    }
}

#[test]
fn a_format_too_small_for_the_canonical_payload_refuses_to_encode() {
    let dir = LockDir::new();
    let cid = mint_all(&dir, OWN, 0, 0, 1)[0];
    let small = [
        ClientIdFormat::Alnum {
            max_len: 20,
            charset: Charset::Alphanumeric,
        },
        ClientIdFormat::Alnum {
            max_len: 23,
            charset: Charset::LowerAlphanumeric,
        },
        ClientIdFormat::Numeric { max_digits: 19 },
        ClientIdFormat::Hex { len: 29 },
        ClientIdFormat::Hex { len: 49 },
    ];
    for fmt in small {
        assert!(
            matches!(encode_cid(&fmt, cid), Err(IdError::DoesNotFit { .. })),
            "{fmt:?}"
        );
    }
}

/// Design §4.3: the seq floor is the maximum of the persisted high-water mark, the highest
/// own-namespace seq in the startup snapshot, and `wall_ms(start) << 12`.
#[test]
fn a_restarted_mint_never_reissues_a_seq_at_or_below_the_high_water_or_snapshot() {
    let dir = LockDir::new();
    let wall_floor = (START.0 as u64 / 1_000_000) << 12;

    // First process life: mint, persist the high-water mark, die (the lease is released).
    let lease = NamespaceLease::acquire(&dir.0, ACCOUNT, OWN).unwrap();
    let mut first = CidMint::new(lease, ClientIdFormat::Uuid, 0, 0, START);
    let before: Vec<u64> = (0..1_000).map(|_| first.mint().unwrap().seq()).collect();
    let persisted = first.high_water();
    assert_eq!(persisted, *before.last().unwrap());
    assert!(before.iter().all(|&s| s > wall_floor));
    drop(first);

    // A clock that stepped back an hour cannot pull the floor below what was issued.
    let earlier = WallNs(START.0 - 3_600_000_000_000);
    let cases = [
        // (persisted high-water, snapshot max)
        (persisted, 0),
        (persisted, persisted - 10),
        (0, persisted), // the high-water file was lost; the snapshot still shows ours
        (persisted, persisted + 5_000), // orders minted after the last persisted mark still rest
        (persisted + 1_000, persisted), // the +1k reload margin
    ];
    for (hwm, snapshot_max) in cases {
        let lease = NamespaceLease::acquire(&dir.0, ACCOUNT, OWN).unwrap();
        let mut again = CidMint::new(lease, ClientIdFormat::Uuid, hwm, snapshot_max, earlier);
        for _ in 0..1_000 {
            let seq = again.mint().unwrap().seq();
            assert!(
                seq > hwm && seq > snapshot_max,
                "re-issued {seq} (hwm {hwm}, snap {snapshot_max})"
            );
            assert!(seq > persisted && !before.contains(&seq));
        }
    }
}

#[test]
fn the_wall_clock_floor_applies_when_nothing_was_persisted() {
    let dir = LockDir::new();
    let lease = NamespaceLease::acquire(&dir.0, ACCOUNT, OWN).unwrap();
    let mut mint = CidMint::new(lease, ClientIdFormat::Uuid, 0, 0, START);
    let wall_floor = (START.0 as u64 / 1_000_000) << 12;
    assert_eq!(mint.high_water(), wall_floor);
    assert_eq!(mint.mint().unwrap().seq(), wall_floor + 1);
    assert_eq!(mint.high_water(), wall_floor + 1);
    assert_eq!(mint.namespace(), OWN);
    assert_eq!(mint.lease().namespace(), OWN);
    assert_eq!(mint.lease().account(), ACCOUNT);
}

#[test]
fn a_wall_time_before_the_epoch_gives_no_floor() {
    let dir = LockDir::new();
    let lease = NamespaceLease::acquire(&dir.0, ACCOUNT, OWN).unwrap();
    let mut mint = CidMint::new(lease, ClientIdFormat::Uuid, 0, 0, WallNs(-5));
    assert_eq!(mint.mint().unwrap().seq(), 1);
}

#[test]
fn an_exhausted_mint_refuses_rather_than_wraps() {
    let dir = LockDir::new();
    let lease = NamespaceLease::acquire(&dir.0, ACCOUNT, OWN).unwrap();
    let mut mint = CidMint::new(lease, ClientIdFormat::Uuid, u64::MAX - 1, 0, START);
    assert_eq!(mint.mint().unwrap().seq(), u64::MAX);
    assert_eq!(mint.mint(), Err(IdError::Exhausted));
    assert_eq!(mint.high_water(), u64::MAX);
}

#[test]
fn a_namespace_lease_is_exclusive_while_held() {
    let dir = LockDir::new();
    let held = NamespaceLease::acquire(&dir.0, ACCOUNT, OWN).unwrap();
    assert!(matches!(
        NamespaceLease::acquire(&dir.0, ACCOUNT, OWN),
        Err(LeaseError::Held)
    ));
    // Other namespaces and other accounts are separate leases.
    let _other_ns = NamespaceLease::acquire(&dir.0, ACCOUNT, OTHER).unwrap();
    let _other_account = NamespaceLease::acquire(&dir.0, AccountKey::new(8), OWN).unwrap();
    // A mint keeps its lease held for as long as it lives.
    let mint = CidMint::new(held, ClientIdFormat::Uuid, 0, 0, START);
    assert!(matches!(
        NamespaceLease::acquire(&dir.0, ACCOUNT, OWN),
        Err(LeaseError::Held)
    ));
    drop(mint);
    NamespaceLease::acquire(&dir.0, ACCOUNT, OWN).unwrap();
}

#[test]
fn a_lease_in_a_missing_directory_is_an_io_error() {
    let dir = LockDir::new();
    let missing = dir.0.join("not-there");
    let err = NamespaceLease::acquire(&missing, ACCOUNT, OWN).unwrap_err();
    assert!(matches!(err, LeaseError::Io(_)));
    assert!(err.to_string().contains("namespace lease"), "{err}");
    assert!(std::error::Error::source(&err).is_some());
    assert_eq!(
        LeaseError::Held.to_string(),
        "the namespace lease is held by another holder"
    );
    assert!(std::error::Error::source(&LeaseError::Held).is_none());
}

#[test]
fn the_decode_scope_tells_ours_from_foreign() {
    let dir = LockDir::new();
    let ours = mint_all(&dir, OWN, 0, 0, 1)[0];
    let theirs = mint_all(&dir, OTHER, 0, 0, 1)[0];
    let fmt = ClientIdFormat::Uuid;
    let (ours_wire, theirs_wire) = (
        encode_cid(&fmt, ours).unwrap(),
        encode_cid(&fmt, theirs).unwrap(),
    );
    dispatch(&uuid_caps(), OWN, |scope| {
        assert_eq!(scope.client_order_id(&ours_wire), CidMatch::Ours(ours));
        assert_eq!(
            scope.client_order_id(&theirs_wire),
            CidMatch::Foreign(OTHER)
        );
        // Venues may echo a UUID in upper case.
        assert_eq!(
            scope.client_order_id(&ours_wire.to_uppercase()),
            CidMatch::Ours(ours)
        );
    });
}

#[test]
fn the_decode_scope_reads_client_ids_in_the_format_the_caps_declare() {
    // FBC-75u: the format comes from caps.exec.order.client_id, so an id is ours only in the
    // format the venue declares; the same id spelled in any other format is not.
    let dir = LockDir::new();
    let ours = mint_all(&dir, OWN, 0, 0, 1)[0];
    for declared in formats() {
        let caps = exec_caps(declared, VenueFeeSign::PositiveIsCost);
        for spelled in formats() {
            let wire = encode_cid(&spelled, ours).unwrap();
            let read = dispatch(&caps, OWN, |scope| scope.client_order_id(&wire));
            let expected = if spelled == declared {
                CidMatch::Ours(ours)
            } else {
                CidMatch::Unparseable
            };
            assert_eq!(read, expected, "declared {declared:?}, spelled {spelled:?}");
        }
    }
}

#[test]
fn without_an_exec_block_or_a_namespace_no_client_id_is_read() {
    // FBC-75u: a market-data-only venue (exec: None) declares no client-id format, so even an
    // id that is canonical in every format reads as Unparseable; and market-data dispatch holds
    // no namespace, so it reads none of an exec venue's ids as ours either.
    let dir = LockDir::new();
    let ours = mint_all(&dir, OWN, 0, 0, 1)[0];
    let md_only = market_data_only_caps();
    for fmt in formats() {
        let wire = encode_cid(&fmt, ours).unwrap();
        let exec = exec_caps(fmt, VenueFeeSign::PositiveIsCost);
        assert_eq!(
            dispatch(&md_only, OWN, |scope| scope.client_order_id(&wire)),
            CidMatch::Unparseable,
            "{fmt:?}"
        );
        for caps in [&md_only, &exec] {
            assert_eq!(
                dispatch_market_data(caps, |scope| scope.client_order_id(&wire)),
                CidMatch::Unparseable,
                "{fmt:?}"
            );
        }
    }
}

/// Wire text comes from the venue: no input may panic the decoder, whatever its length or
/// characters.
#[test]
fn arbitrary_wire_text_never_panics_the_decoder() {
    const ALPHABET: &[char] = &['0', '1', '9', 'a', 'f', 'Z', '-', 'é', '€', '😀'];
    let mut state: u64 = 0x2545_f491_4f6c_dd1d;
    let mut next = move || {
        state ^= state << 13;
        state ^= state >> 7;
        state ^= state << 17;
        state
    };
    for _ in 0..20_000 {
        let len = (next() % 50) as usize;
        let wire: String = (0..len).map(|_| ALPHABET[(next() % 10) as usize]).collect();
        for fmt in formats_and_u64() {
            assert_eq!(
                decode_cid(&fmt, OWN, &wire),
                CidMatch::Unparseable,
                "{fmt:?} {wire:?}"
            );
        }
    }
}

/// One id of every format, written as the code before the 64-bit format wrote it, and the floor
/// each mint started from (decision 0197 item 3: the other formats keep theirs).
#[test]
fn a_golden_pins_an_id_of_every_format() {
    let golden = |cid: ClientOrderId, wires: [&str; 6]| {
        for (fmt, wire) in formats().into_iter().zip(wires) {
            assert_eq!(encode_cid(&fmt, cid).unwrap().as_str(), wire, "{fmt:?}");
            assert_eq!(decode_cid(&fmt, cid.namespace(), wire), CidMatch::Ours(cid));
        }
    };
    let dir = LockDir::new();
    for fmt in formats() {
        assert_eq!(mint_at(&dir, OWN, fmt, 0, START).high_water(), START_FLOOR);
    }
    golden(
        mint_all(&dir, OWN, 0, 0, 1)[0],
        [
            "00SL28wMbNzcZfEVzrNaS",
            "00ashxo8axm3nvz9l2q0b81k",
            "01000c00-199a-8237-bd00-0006f3949979",
            "9010001272063516672000012481",
            "01000c00199a237f400001e86ecc88",
            "0001000c00199a237f400001e86ecc88",
        ],
    );
    golden(
        mint_all(&dir, Namespace::new(u16::MAX), u64::MAX - 1, 0, 1)[0],
        [
            "00ufQOqmiBqKW7ejDXnEo",
            "00lkuqzlrdzmjgd3fmisnvgi",
            "01ffffff-ffff-8fff-bfff-fffff3f29c22",
            "90165535184467440737095516150349",
            "01ffffffffffffffffffffdbe31947",
            "0001ffffffffffffffffffffdbe31947",
        ],
    );
    // The 64-bit layout, computed apart from this code: 1 | namespace | seq | check.
    for (ns, seq, wire) in [
        (0, 1, "9223372036854776741"),
        (0, U64_LAST, "9223512774343130956"),
        (12, 1, "9225060886715040420"),
        (12, 6_060_441_601, "9225063989661139636"),
        (u16::MAX, 1, "18446603336221196828"),
        (u16::MAX, U64_LAST, "18446744073709551371"),
    ] {
        let cid = u64_cid(&dir, ns, seq);
        assert_eq!((cid.namespace().get(), cid.seq()), (ns, seq));
        let written = encode_cid(&ClientIdFormat::U64, cid).unwrap();
        assert_eq!(written.as_str(), wire);
        assert_eq!(decode_u64(Namespace::new(ns), wire), CidMatch::Ours(cid));
    }
}

/// `wall_ms(START) << 12`, the floor of every format but the 64-bit one.
const START_FLOOR: u64 = 7_206_351_667_200_000;

/// The last seq the 64-bit layout carries: 2^38 - 1.
const U64_LAST: u64 = 274_877_906_943;

const SEC: i64 = 1_000_000_000;

/// 2026-01-01T00:00:00Z, where the 64-bit format's floor starts.
const Y2026: i64 = 1_767_225_600 * SEC;

/// A mint of `fmt` on `ns`, seeded with the high-water mark `hwm` and the start `start`.
fn mint_at(dir: &LockDir, ns: Namespace, fmt: ClientIdFormat, hwm: u64, start: WallNs) -> CidMint {
    let lease = NamespaceLease::acquire(&dir.0, ACCOUNT, ns).unwrap();
    CidMint::new(lease, fmt, hwm, 0, start)
}

/// The id of `seq` in namespace `ns`, minted for the 64-bit format.
fn u64_cid(dir: &LockDir, ns: u16, seq: u64) -> ClientOrderId {
    let (ns, fmt) = (Namespace::new(ns), ClientIdFormat::U64);
    mint_at(dir, ns, fmt, seq - 1, WallNs(0)).mint().unwrap()
}

fn decode_u64(own: Namespace, wire: &str) -> CidMatch {
    decode_cid(&ClientIdFormat::U64, own, wire)
}

/// Fixed cases and seed, no failure file (decision 0037).
fn config(cases: u32, seed: u64) -> ProptestConfig {
    ProptestConfig {
        cases,
        rng_seed: RngSeed::Fixed(seed),
        failure_persistence: None,
        ..ProptestConfig::default()
    }
}

/// Any seq the 64-bit layout carries, its two ends often.
fn u64_seq() -> impl Strategy<Value = u64> {
    prop_oneof![1..=U64_LAST, 1..=3u64, U64_LAST - 3..=U64_LAST]
}

fn any_ns() -> impl Strategy<Value = u16> {
    prop_oneof![any::<u16>(), Just(0), Just(u16::MAX)]
}

proptest! {
    #![proptest_config(config(4_096, 0x0197_0001))]

    /// Decision 0197 items 1 and 5: each id is at least 2^63, reads back as the one it was made
    /// from, and is another engine's in any other namespace.
    #[test]
    fn a_64_bit_id_reads_back_as_the_one_it_was_made_from(ns in any_ns(), seq in u64_seq()) {
        let cid = u64_cid(&LockDir::new(), ns, seq);
        let wire = encode_cid(&ClientIdFormat::U64, cid).unwrap();
        prop_assert!(wire.parse::<u64>().unwrap() >= 1 << 63, "{}", wire);
        prop_assert!(!wire.starts_with('0'));
        prop_assert_eq!(decode_u64(cid.namespace(), &wire), CidMatch::Ours(cid));
        let other = Namespace::new(ns.wrapping_add(1));
        prop_assert_eq!(decode_u64(other, &wire), CidMatch::Foreign(cid.namespace()));
    }

    /// Decision 0197 item 5: nothing else decodes. The same number below 2^63, past 2^64 - 1,
    /// spelled another way, or with any other check value is not an id.
    #[test]
    fn no_other_spelling_of_a_64_bit_id_decodes(
        ns in any_ns(),
        seq in u64_seq(),
        flip in 1..512u64,
        below in 0..1u64 << 63,
        past in 1u128 << 64..=u128::MAX,
    ) {
        let cid = u64_cid(&LockDir::new(), ns, seq);
        let wire = encode_cid(&ClientIdFormat::U64, cid).unwrap();
        let id: u64 = wire.parse().unwrap();
        for wrong in [
            (id ^ flip).to_string(),
            (id & !(1 << 63)).to_string(),
            below.to_string(),
            (u128::from(id) + (1 << 64)).to_string(),
            past.to_string(),
            format!("0{wire}"),
            format!("+{wire}"),
            format!("-{wire}"),
            format!(" {wire}"),
            format!("{wire} "),
            format!("{wire}.0"),
            format!("{id:x}"),
        ] {
            prop_assert_eq!(
                decode_u64(cid.namespace(), &wrong), CidMatch::Unparseable, "{}", wrong
            );
        }
    }
}

proptest! {
    #![proptest_config(config(512, 0x0197_0002))]

    /// Decision 0197 item 3: whatever the clock does between restarts, a mint handed the mark the
    /// one before it kept, or the snapshot's highest when that is above it, issues only ids above
    /// every earlier one.
    #[test]
    fn a_restarted_64_bit_mint_with_its_mark_stays_above_every_earlier_id(
        lives in prop::collection::vec((-SEC * 100..SEC * 100_000_000, 0..40usize, any::<bool>()), 1..8),
    ) {
        let dir = LockDir::new();
        let (mut mark, mut highest) = (0, 0);
        for (after, n, marked) in lives {
            let lease = NamespaceLease::acquire(&dir.0, ACCOUNT, OWN).unwrap();
            let (hwm, snapshot) = if marked { (mark, 0) } else { (0, mark) };
            let start = WallNs(Y2026 + after);
            let mut mint = CidMint::new(lease, ClientIdFormat::U64, hwm, snapshot, start);
            for _ in 0..n {
                let cid = mint.mint().unwrap();
                prop_assert!(cid.seq() > highest);
                highest = cid.seq();
                let wire = encode_cid(&ClientIdFormat::U64, cid).unwrap();
                prop_assert_eq!(decode_u64(OWN, &wire), CidMatch::Ours(cid));
            }
            mark = mint.high_water();
            prop_assert!(mark >= highest);
        }
    }
}

#[test]
fn the_ends_of_the_64_bit_range_decode_as_unparseable() {
    let max = u64::MAX;
    for wire in [
        (1u64 << 63).to_string(),
        ((1u64 << 63) - 1).to_string(),
        max.to_string(),
        (u128::from(max) + 1).to_string(),
        "0".to_owned(),
        String::new(),
        "9".repeat(20),
        "9".repeat(60),
    ] {
        for ns in [0, u16::MAX] {
            let read = decode_u64(Namespace::new(ns), &wire);
            assert_eq!(read, CidMatch::Unparseable, "{wire:?}");
        }
    }
}

/// Decision 0197 item 3: seconds since 2026-01-01 00:00 UTC times 256, for this format alone.
#[test]
fn the_64_bit_floor_counts_from_2026() {
    let dir = LockDir::new();
    let floor = |ns| mint_at(&dir, OWN, ClientIdFormat::U64, 0, WallNs(ns)).high_water();
    assert_eq!(floor(-5), 0);
    assert_eq!(floor(START.0), 0, "before 2026");
    assert_eq!(floor(Y2026), 0);
    assert_eq!(floor(Y2026 + SEC), 256);
    assert_eq!(floor(Y2026 + 86_400 * SEC), 86_400 * 256);
    // A mark or a snapshot above the clock's floor wins.
    let lease = NamespaceLease::acquire(&dir.0, ACCOUNT, OWN).unwrap();
    let mint = CidMint::new(lease, ClientIdFormat::U64, 300, 400, WallNs(Y2026 + SEC));
    assert_eq!(mint.high_water(), 400);
}

/// Decision 0197 item 4 and its Consequences: past 2^38 - 1, by minting, by the clock from 2060
/// or by a mark another format wrote, the mint refuses, again and again, and moves no mark.
#[test]
fn a_64_bit_mint_refuses_past_its_formats_end() {
    let dir = LockDir::new();
    let fmt = ClientIdFormat::U64;
    let mut mint = mint_at(&dir, OWN, fmt, U64_LAST - 1, WallNs(0));
    assert_eq!(mint.mint().unwrap().seq(), U64_LAST);
    assert_eq!(mint.mint(), Err(IdError::Exhausted));
    assert_eq!(mint.high_water(), U64_LAST);
    drop(mint);

    // 2060-01-10T13:37:04Z, 2^30 seconds after the floor's start, and the second before it.
    let end = Y2026 + (1 << 30) * SEC;
    let mut last = mint_at(&dir, OWN, fmt, 0, WallNs(end - 1));
    for _ in 0..255 {
        last.mint().unwrap();
    }
    assert_eq!(last.mint(), Err(IdError::Exhausted));
    drop(last);
    for (hwm, start) in [
        (0, end),
        (0, i64::MAX),
        (U64_LAST, 0),
        (START_FLOOR, Y2026),
        (u64::MAX, Y2026),
    ] {
        let mut mint = mint_at(&dir, OWN, fmt, hwm, WallNs(start));
        let before = mint.high_water();
        assert_eq!(mint.mint(), Err(IdError::Exhausted), "{hwm} {start}");
        assert_eq!(mint.mint(), Err(IdError::Exhausted));
        assert_eq!(mint.high_water(), before);
    }
}

/// What [`CidMint`]'s documentation says of a lost mark: a start in the same second repeats ids,
/// and one a second later does not.
#[test]
fn a_64_bit_mint_that_lost_its_mark_repeats_ids_within_the_second() {
    let dir = LockDir::new();
    let first = |ns| {
        let mut mint = mint_at(&dir, OWN, ClientIdFormat::U64, 0, WallNs(ns));
        mint.mint().unwrap()
    };
    let start = Y2026 + 1_000 * SEC;
    assert_eq!(first(start), first(start + SEC - 1));
    assert!(first(start + SEC).seq() > first(start).seq() + 254);
}

/// Decision 0197 item 4: `last_seq` is the last one `encode_cid` writes, so a mint makes none it
/// cannot.
#[test]
fn a_mint_makes_no_id_its_format_cannot_write() {
    let dir = LockDir::new();
    let alnum = |max_len, charset| ClientIdFormat::Alnum { max_len, charset };
    let numeric = |max_digits| ClientIdFormat::Numeric { max_digits };
    let last = [
        (alnum(20, Charset::Alphanumeric), 0),
        (alnum(21, Charset::Alphanumeric), u64::MAX),
        (alnum(23, Charset::LowerAlphanumeric), 0),
        (alnum(24, Charset::LowerAlphanumeric), u64::MAX),
        (ClientIdFormat::Uuid, u64::MAX),
        (ClientIdFormat::Hex { len: 29 }, 0),
        (ClientIdFormat::Hex { len: 30 }, u64::MAX),
        (ClientIdFormat::Hex { len: 48 }, u64::MAX),
        (ClientIdFormat::Hex { len: 49 }, 0),
        (numeric(0), 0),
        (numeric(12), 0),
        (numeric(13), 9),
        (numeric(20), 99_999_999),
        (numeric(31), 9_999_999_999_999_999_999),
        (numeric(32), u64::MAX),
        (numeric(u8::MAX), u64::MAX),
        (ClientIdFormat::U64, U64_LAST),
    ];
    for (fmt, last) in last {
        assert_eq!(fmt.last_seq(), last, "{fmt:?}");
        if last > 0 {
            let mut mint = mint_at(&dir, OWN, fmt, last - 1, WallNs(0));
            let cid = mint.mint().unwrap();
            assert_eq!(cid.seq(), last);
            assert!(encode_cid(&fmt, cid).is_ok(), "{fmt:?}");
            assert_eq!(mint.mint(), Err(IdError::Exhausted), "{fmt:?}");
        }
        if last < u64::MAX {
            // The next id, made for a format that carries it, is refused by this one.
            let mut next = mint_at(&dir, OWN, ClientIdFormat::Uuid, last, WallNs(0));
            let refused = encode_cid(&fmt, next.mint().unwrap()).unwrap_err();
            let expected = matches!(refused, IdError::DoesNotFit { .. });
            assert_eq!(expected, fmt != ClientIdFormat::U64, "{fmt:?} {refused:?}");
            drop(next);
            let mut mint = mint_at(&dir, OWN, fmt, last, WallNs(0));
            assert_eq!(mint.mint(), Err(IdError::Exhausted), "{fmt:?}");
        }
    }
}

#[test]
fn the_decode_scope_reads_a_64_bit_id_where_the_caps_declare_one() {
    let dir = LockDir::new();
    let ours = u64_cid(&dir, OWN.get(), 1);
    let theirs = u64_cid(&dir, OTHER.get(), 1);
    let wire = |cid| encode_cid(&ClientIdFormat::U64, cid).unwrap();
    let caps = exec_caps(ClientIdFormat::U64, VenueFeeSign::PositiveIsCost);
    dispatch(&caps, OWN, |scope| {
        assert_eq!(scope.client_order_id(&wire(ours)), CidMatch::Ours(ours));
        assert_eq!(
            scope.client_order_id(&wire(theirs)),
            CidMatch::Foreign(OTHER)
        );
    });
    // A 64-bit id is no other format's, and no other format's is a 64-bit id.
    for fmt in formats() {
        assert_eq!(decode_cid(&fmt, OWN, &wire(ours)), CidMatch::Unparseable);
        let spelled = encode_cid(&fmt, ours).unwrap();
        assert_eq!(decode_u64(OWN, &spelled), CidMatch::Unparseable, "{fmt:?}");
    }
}
