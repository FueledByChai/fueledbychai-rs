//! FBC-olg (decisions 0003, 0015, 0054): Paradex's order entry declares `ExecCaps` with every
//! field, each value cited in `src/exec/caps.rs`, and the VenueCaps built with them decode a
//! fill's fee under Paradex's sign and our client id in Paradex's UUID format through the
//! core's `DecodeScope`. Batch cancels name venue ids only, amends name the venue id and send
//! the order's total size, and the order socket negotiates SBE schema 1:2 while market data
//! stays on 1:1. The decision record cites a Paradex page for every order method and lists
//! every value no Paradex document states, with the conservative value chosen.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use fbc_core::{
    AccountKey, AckModel, AmendAck, AmendQty, AssetSym, CancelOnDisconnect, CancelOrder, Channel,
    ChosenRef, CidMatch, CidMint, ClientIdFormat, ClientOrderId, Feature, FillSource, InstrumentId,
    LimitScope, Money, Namespace, NamespaceLease, NonceScope, OpKind, OrderKindTag, OrderRef,
    OrderingKey, RateCharge, RefKind, Side, SnapshotReads, SnapshotSource, Support, TagSet, TifTag,
    VenueCaps, VenueFeeSign, Via, WallNs, dispatch,
};
use fbc_venue_paradex::exec::{self, ORDER_SBE_SCHEMA_VERSION};
use fbc_venue_paradex::factory::{caps, market_data_caps};
use fbc_venue_paradex::md::sbe;

const OWN: Namespace = Namespace::new(7);
const ACCOUNT: AccountKey = AccountKey::new(3);
/// 2026-10-05T00:00:00Z in nanoseconds.
const START: WallNs = WallNs(1_759_622_400_000_000_000);
const BTC: InstrumentId = InstrumentId::new(1);

/// A directory of its own for the namespace lease the client ids are minted under.
struct LockDir(PathBuf);

impl LockDir {
    fn new() -> LockDir {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let dir =
            std::env::temp_dir().join(format!("fbc-paradex-exec-caps-{}-{n}", std::process::id()));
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

fn mint(n: usize) -> Vec<ClientOrderId> {
    let dir = LockDir::new();
    let lease = NamespaceLease::acquire(&dir.0, ACCOUNT, OWN).unwrap();
    let mut mint = CidMint::new(
        lease,
        fbc_venue_paradex::exec::exec_caps().order.client_id,
        0,
        0,
        START,
    );
    (0..n).map(|_| mint.mint().unwrap()).collect()
}

fn usdc() -> AssetSym {
    AssetSym::new("USDC").unwrap()
}

/// A FillEvent `fee` as the schema carries it (`Value8`: an int64 mantissa at exponent -8),
/// in the nanos `DecodeScope::fee` takes.
fn value8_nanos(mantissa: i64) -> i128 {
    i128::from(mantissa) * 10
}

#[test]
fn paradex_exec_caps_build_venue_caps_that_decode_fees_and_client_ids_as_paradex_sends_them() {
    let caps: VenueCaps = caps();
    let exec = caps.exec.as_ref().expect("Paradex declares order entry");
    assert_eq!(exec, &exec::exec_caps());
    // FillEvent.fee: "Fee charged (positive = paid, negative = rebate)".
    assert_eq!(exec.fills.fee_sign, VenueFeeSign::PositiveIsCost);
    assert_eq!(exec.order.client_id, ClientIdFormat::Uuid);
    let cids = mint(2);
    dispatch(&caps, OWN, |scope| {
        // A taker fee of 0.0003 USDC (mantissa 30_000) is a cost to us.
        let paid = scope.fee(value8_nanos(30_000), usdc()).unwrap();
        assert_eq!(paid.cost(), Money::new(300_000, usdc()));
        // A maker rebate, sent negative, costs us less than nothing.
        let rebate = scope.fee(value8_nanos(-12_000), usdc()).unwrap();
        assert_eq!(rebate.cost(), Money::new(-120_000, usdc()));
        for cid in &cids {
            // Our client id, as the codec writes it on order.create and Paradex echoes it in
            // OrderEvent.clientOrderId and FillEvent.clientOrderId.
            let wire = fbc_core::encode_cid(&exec.order.client_id, *cid).unwrap();
            // order.create's client_id is "max 64 chars"; a UUID is 36.
            assert_eq!(wire.len(), 36, "{wire}");
            assert_eq!(wire.matches('-').count(), 4, "{wire}");
            assert_eq!(scope.client_order_id(&wire), CidMatch::Ours(*cid));
        }
        // A random (version 4) UUID, as another client of the account would send, is not ours.
        let foreign = "3f2504e0-4f89-41d3-9a0c-0305e82c3301";
        assert_eq!(scope.client_order_id(foreign), CidMatch::Unparseable);
    });
}

#[test]
fn batch_cancels_name_venue_ids_only_and_amends_send_the_total_size_by_venue_id() {
    let exec = exec::exec_caps();
    let order = &exec.order;
    // order.cancel takes the order id, or client_id with the market.
    assert_eq!(
        order.cancel_refs,
        TagSet::of(&[RefKind::Venue, RefKind::Client])
    );
    // order.cancel_batch takes order_ids only.
    let batch = order.batch_cancel.expect("Paradex cancels in batches");
    assert_eq!(batch.refs, TagSet::of(&[RefKind::Venue]));
    // An order not yet acknowledged has no venue id: a batch cancel cannot name it (0032), a
    // single cancel names it by client id.
    let cid = mint(1)[0];
    let unacked = CancelOrder {
        target: OrderRef::Client(cid),
        inst: BTC,
        side: Side::Buy,
        placement_nonce: None,
    };
    assert_eq!(unacked.reference(batch.refs), None);
    assert_eq!(
        unacked.reference(order.cancel_refs),
        Some(ChosenRef::Client(cid))
    );
    // order.modify names the order by id, and its size is the "new (or unchanged) size".
    let amend = order.amend.expect("Paradex amends");
    assert_eq!(amend.refs, TagSet::of(&[RefKind::Venue]));
    assert_eq!(amend.qty_semantics, AmendQty::TotalIncludingFilled);
    assert!(amend.price && amend.qty && !amend.flags);
    // The amend is final on the order event reporting it, and its queue priority is measured
    // in calibration, never assumed.
    assert_eq!(amend.ack, AmendAck::ReplacedEvent);
    assert_eq!(amend.keeps_priority, None);
    // "The modified order maintains its original order ID."
    assert!(amend.keeps_venue_id);
    // Undocumented, so declared conservatively (0054): no amend of a partly filled order, a
    // rejected amend leaves the original as its order event shows.
    assert!(!amend.when_partially_filled);
    assert!(amend.reject_keeps_original);
}

#[test]
fn every_order_and_fill_capability_is_the_value_the_record_states() {
    let exec = exec::exec_caps();
    let o = &exec.order;
    assert_eq!(
        o.kinds,
        TagSet::of(&[OrderKindTag::Limit, OrderKindTag::Market])
    );
    assert_eq!(o.tifs, TagSet::of(&[TifTag::Gtc, TifTag::Ioc]));
    assert_eq!(o.channels, TagSet::of(&[Channel::Public, Channel::Rpi]));
    assert!(o.post_only && o.reduce_only);
    assert_eq!(
        o.flag_conflicts,
        [
            (Feature::PostOnly, Feature::Ioc),
            (Feature::Ioc, Feature::Rpi),
            (Feature::Rpi, Feature::ReduceOnly),
        ]
    );
    assert_eq!(o.query_refs, TagSet::of(&[RefKind::Client]));
    assert!(!o.cancel_before_ack);
    assert!(!o.cancel_is_signed);
    assert_eq!(o.batch_place.map(|b| b.max_items), Some(10));
    assert_eq!(o.batch_cancel.map(|b| b.max_items), Some(10));
    assert_eq!(o.cancel_all_account, Support::Native);
    assert_eq!(o.cancel_all_instrument, Support::Native);
    assert_eq!(
        o.cancel_on_disconnect,
        CancelOnDisconnect::PerConnection {
            rearm_on_reconnect: true,
            covers_open_orders: false,
            offers_disarm: true,
        }
    );
    assert_eq!(
        o.ack,
        AckModel::TwoPhase {
            risk_reject_window: Duration::from_secs(5)
        }
    );
    assert!(o.cid_echoed_on_events && o.events_echo_flags);
    assert_eq!(o.nonce_scope, NonceScope::None);
    assert_eq!(o.ordering_key, OrderingKey::VenueSeq);
    assert_eq!(o.snapshot_source, SnapshotSource::Trustworthy);
    assert_eq!(o.snapshot_reads, SnapshotReads::Separate);
    assert_eq!(o.resync_on_demand, Support::Native);
    assert_eq!(o.sign_cost_hint_us, 200);
    let f = &exec.fills;
    assert_eq!(f.source, FillSource::Native);
    assert!(f.liquidity_flag && f.realized_pnl && f.realized_funding);
    // FillEvent.feeCurrency exists only at schema version 2, which the order socket negotiates.
    assert!(f.fee_asset_reported && f.fill_id);
    assert!(!f.replays_fills_on_reconnect);
    // The WebSocket introduction states no maximum lifetime: no rotation (decision 0160).
    assert_eq!(exec.max_conn_lifetime, None);
}

/// Decision 0171 item 2: Paradex serves an on-demand resync, its value citing the record and the
/// codec that meets the contract.
#[test]
fn an_on_demand_resync_is_declared_native_citing_the_record_and_the_codec() {
    assert_eq!(exec::exec_caps().order.resync_on_demand, Support::Native);
    let source =
        fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("src/exec/caps.rs")).unwrap();
    let declared = source
        .split("resync_on_demand:")
        .next()
        .and_then(|before| before.rsplit("snapshot_lag_bound:").next())
        .expect("the declaration follows snapshot_lag_bound");
    assert!(declared.contains("decision 0171 item 2"), "{declared}");
    assert!(declared.contains("read_only.rs"), "{declared}");
}

#[test]
fn order_entry_adds_its_rate_limits_and_counts_order_methods_against_the_ip_limit() {
    let md = market_data_caps();
    let full = caps();
    // Order entry changes nothing about market data or matching.
    assert_eq!(md.exec, None);
    assert_eq!((&full.md, full.matching), (&md.md, md.matching));
    assert_eq!(full.readiness_ceiling, md.readiness_ceiling);
    let place = RateCharge::one(OpKind::Place, Some(BTC));
    let order_ops = [
        OpKind::Place,
        OpKind::Amend,
        OpKind::Cancel,
        OpKind::CancelAll,
    ];
    // "POST, DELETE, PUT /orders | 800 req/s OR 17250 req/m | Account", shared by the WebSocket
    // methods ("same Redis counters").
    let account: Vec<_> = full
        .limits
        .iter()
        .filter(|l| l.scope == LimitScope::Account && l.counts(&place, Via::Frame))
        .map(|l| (l.per, l.units))
        .collect();
    assert_eq!(
        account,
        [
            (Duration::from_secs(1), 800),
            (Duration::from_secs(60), 17_250)
        ]
    );
    for l in full.limits.iter().filter(|l| l.counts(&place, Via::Frame)) {
        assert!(order_ops.iter().all(|&op| l.ops.contains(op)), "{l:?}");
    }
    // One per-IP bucket of 1500 req/m counts REST, queries and, conservatively, order methods.
    let ip: Vec<_> = full
        .limits
        .iter()
        .filter(|l| l.scope == LimitScope::Ip && l.per == Duration::from_secs(60))
        .filter(|l| l.ops.contains(OpKind::Query))
        .collect();
    assert_eq!(ip.len(), 1);
    assert_eq!(ip[0].units, 1500);
    assert!(order_ops.iter().all(|&op| ip[0].ops.contains(op)));
    assert!(ip[0].ops.contains(OpKind::Rest));
    // Market data alone counts no order method against any limit.
    assert!(!md.limits.iter().any(|l| l.counts(&place, Via::Frame)));
    // Every market-data limit is still declared, the IP one widened.
    assert_eq!(full.limits.len(), md.limits.len() + 2);
}

#[test]
fn the_order_socket_negotiates_schema_1_2_and_market_data_stays_on_1_1() {
    assert_eq!(sbe::SCHEMA_ID, 1);
    assert_eq!(sbe::SCHEMA_VERSION, 1);
    assert_eq!(ORDER_SBE_SCHEMA_VERSION, 2);
}

/// The decision record FBC-olg added: the one whose title names Paradex's order entry.
fn record() -> String {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../docs/decisions");
    let mut found = fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.contains("paradex-s-order-entry-declares"))
        })
        .collect::<Vec<_>>();
    assert_eq!(found.len(), 1, "{found:?}");
    fs::read_to_string(found.pop().unwrap()).unwrap()
}

#[test]
fn the_record_cites_a_paradex_page_for_every_order_method_and_lists_each_undocumented_value() {
    let text = record();
    for (method, page) in [
        ("order.create", "order-create/order-create"),
        (
            "order.create_batch",
            "order-create-batch/order-create-batch",
        ),
        ("order.modify", "order-modify/order-modify"),
        ("order.cancel", "order-cancel/order-cancel"),
        (
            "order.cancel_batch",
            "order-cancel-batch/order-cancel-batch",
        ),
        ("order.cancel_all", "order-cancel-all/order-cancel-all"),
        (
            "order.cancel_on_disconnect",
            "order-cancel-on-disconnect/order-cancel-on-disconnect",
        ),
    ] {
        let url = format!("https://docs.paradex.trade/ws/web-socket-channels/{page}");
        let line = text
            .lines()
            .find(|l| l.contains(&format!("`{method}`")) && l.contains(&url));
        assert!(line.is_some(), "{method} is not cited with {url}");
    }
    // Each undocumented value is listed with the field it sets and the run that confirms it.
    let undocumented = text
        .split("### Values no Paradex document states")
        .nth(1)
        .expect("the record lists the undocumented values");
    for field in [
        "when_partially_filled",
        "reject_keeps_original",
        "cancel_before_ack",
        "replays_fills_on_reconnect",
        "batch_place",
        "batch_cancel",
        "cancel_on_disconnect",
        "risk_reject_window",
        "snapshot_source",
        "keeps_priority",
        "LimitScope::Ip",
        "RateCharge::weight",
        "qty_semantics",
    ] {
        assert!(
            undocumented.contains(&format!("`{field}`")),
            "{field} is not listed"
        );
    }
    assert!(undocumented.contains("FBC-8xr"));
}

/// The section of the undocumented-values list that declares `field`, up to the next item.
fn undocumented_item<'a>(text: &'a str, field: &str) -> &'a str {
    let list = text
        .split("### Values no Paradex document states")
        .nth(1)
        .expect("the record lists the undocumented values");
    let start = list
        .find(&format!("- `{field}`"))
        .unwrap_or_else(|| panic!("{field} has no item of its own"));
    let item = &list[start + 1..];
    let end = item.find("\n- ").unwrap_or(item.len());
    &item[..end]
}

#[test]
fn the_record_states_the_owners_choice_for_the_snapshot_and_that_it_governs_lost_and_the_seed() {
    // 0054's item stays as written (records are never edited in place): it named the evidence
    // that would flip the value and the record that would.
    let text = record();
    let item = undocumented_item(&text, "snapshot_source");
    // One field decides both an order's Lost on absence and a resync's seed.
    assert!(item.contains("Lost"), "{item}");
    assert!(item.contains("seeds"), "{item}");
    assert!(item.contains("option C"), "{item}");
    assert!(item.contains("`GET /orders`"), "{item}");
    assert!(item.contains("`GET /positions`"), "{item}");
    assert!(item.contains("before any live Paradex session"), "{item}");
}

/// FBC-2f7w's record: the one whose slug says Paradex's open-order snapshot is trustworthy.
fn trust_record() -> String {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../docs/decisions");
    let mut found = fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.contains("paradex-s-open-order-snapshot-is-trustworthy"))
        })
        .collect::<Vec<_>>();
    assert_eq!(found.len(), 1, "{found:?}");
    fs::read_to_string(found.pop().unwrap()).unwrap()
}

/// The text of `text`'s section headed `heading`, up to the next `## ` heading.
fn section<'a>(text: &'a str, heading: &str) -> &'a str {
    let start = text
        .find(&format!("\n{heading}\n"))
        .unwrap_or_else(|| panic!("no section {heading}"));
    let body = &text[start + heading.len() + 2..];
    &body[..body.find("\n## ").unwrap_or(body.len())]
}

#[test]
fn the_snapshot_is_declared_trustworthy_on_the_record_that_cites_each_testnet_run_and_answer() {
    // FBC-2f7w: the owner's answer C to RB-olg-3 held the value Untrustworthy until a new record
    // flipped it on FBC-8xr's evidence; this is that record, and the value follows it.
    assert_eq!(
        exec::exec_caps().order.snapshot_source,
        SnapshotSource::Trustworthy
    );
    let text = trust_record();
    assert!(
        text.contains("amending 0054"),
        "the title names the record it amends"
    );
    let evidence = fs::read_dir(
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../fixtures/paradex/exec-recorded"),
    )
    .unwrap()
    .map(|e| e.unwrap().file_name().into_string().unwrap())
    .filter(|n| n.starts_with("20"))
    .collect::<Vec<_>>();
    assert_eq!(evidence.len(), 3, "{evidence:?}");
    let context = section(&text, "## Context");
    for run in &evidence {
        // Each committed run is cited by its report.
        let report = format!("fixtures/paradex/exec-recorded/{run}/report.md");
        assert!(context.contains(&report), "{report} is not cited");
    }
    // Each of FBC-2f7w's questions is answered from the runs.
    for (question, answer) in [
        ("(a)", "24 of 24"),
        ("(b)", "3480 ms"),
        ("(c)", "not exercised"),
        ("(d)", "no cursor"),
        ("(e)", "2429 ms"),
    ] {
        let line = context
            .lines()
            .find(|l| l.contains(&format!("| {question}")))
            .unwrap_or_else(|| panic!("{question} is not answered"));
        assert!(line.contains(answer), "{question}: {line}");
    }
}

#[test]
fn the_trust_record_quotes_the_owner_and_holds_his_condition_with_the_stop_rule() {
    let text = trust_record();
    // The owner's answer, quoted exactly, in its own block (its lines joined).
    let owner = section(&text, "### OWNER")
        .lines()
        .map(|l| l.trim_start_matches('>').trim())
        .collect::<Vec<_>>()
        .join(" ");
    for quote in [
        "\"Decide on current evidence\"",
        "\"Write the trust decision (FBC-2f7w) on the orders evidence collected so far, and \
         record 'positions follow fills' as a condition to verify in the first mainnet sessions \
         that get fills, with the kill switch ready if REST and the stream disagree.\"",
    ] {
        assert!(owner.contains(quote), "{quote} not quoted: {owner}");
    }
    // The condition, and the rule that stops a session on any disagreement.
    let decision = section(&text, "## Decision");
    for needle in [
        "`GET /positions`",
        "first mainnet sessions",
        "kill switch",
        "cancel all",
        "PositionCheck::Desync",
        "resync_disagreements",
    ] {
        assert!(decision.contains(needle), "{needle} not in the Decision");
    }
    // What it enables, and what still guards mainnet.
    let consequences = section(&text, "## Consequences");
    for needle in [
        "mainnet",
        "trustworthy resync",
        "$11",
        "$50",
        "cancel-on-disconnect",
        "FBC-tyft",
        "TestnetRun::owner_assisted()",
        "cancel-all",
    ] {
        assert!(
            consequences.contains(needle),
            "{needle} not in the Consequences"
        );
    }
}

#[test]
fn the_record_does_not_call_the_amend_size_the_do_less_value_and_bounds_its_failure() {
    assert_eq!(
        exec::exec_caps().order.amend.map(|a| a.qty_semantics),
        Some(AmendQty::TotalIncludingFilled)
    );
    let text = record();
    let item = undocumented_item(&text, "qty_semantics");
    assert!(
        item.contains("not the one under which the OMS does less"),
        "{item}"
    );
    assert!(item.contains("`AmendQty::Remaining`"), "{item}");
    assert!(item.contains("one in-flight fill"), "{item}");
    assert!(item.contains("before any\n  live Paradex amend"), "{item}");
    assert!(!text.contains("no amend depends on it"));
}

/// FBC-k7t7's record: the one whose slug says a venue declares how its resync reads the account.
fn reads_record() -> String {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../docs/decisions");
    let mut found = fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.contains("a-venue-declares-whether-its-resync-reads"))
        })
        .collect::<Vec<_>>();
    assert_eq!(found.len(), 1, "{found:?}");
    fs::read_to_string(found.pop().unwrap()).unwrap()
}

/// FBC-k7t7: Paradex's resync is `GET /orders` and `GET /positions`, two requests sent in one
/// round (`resync_requests`), so it declares two reads, and the record that adds the
/// declaration says so: a fill landing between them is placed only by its arrival or time.
#[test]
fn the_resync_is_declared_two_reads_on_the_record_that_adds_the_declaration() {
    assert_eq!(
        exec::exec_caps().order.snapshot_reads,
        SnapshotReads::Separate
    );
    let fx = exec::resync_requests(
        "https://api.testnet.paradex.trade/v1",
        &[],
        Duration::from_secs(5),
        exec::ResyncTags {
            orders: fbc_core::HttpTag(1),
            positions: fbc_core::HttpTag(2),
        },
    );
    assert_eq!(fx.len(), 2, "two requests, not one read");
    let text = reads_record();
    assert!(
        text.contains("augmenting 0055"),
        "the title names the record it augments"
    );
    let decision = section(&text, "## Decision");
    for needle in [
        "Paradex",
        "`GET /orders`",
        "`GET /positions`",
        "`SnapshotReads::Separate`",
    ] {
        assert!(decision.contains(needle), "{needle} is not in the decision");
    }
}

/// FBC-i8lp's record: the one whose slug says a venue declares how long its open-order snapshot
/// may lag, and its number as cited.
fn lag_record() -> (String, String) {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../docs/decisions");
    let mut found = fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().path())
        .filter(|p| {
            p.file_name()
                .and_then(|n| n.to_str())
                .is_some_and(|n| n.contains("open-order-snapshot-may-lag"))
        })
        .collect::<Vec<_>>();
    assert_eq!(found.len(), 1, "{found:?}");
    let path = found.pop().unwrap();
    let name = path.file_name().unwrap().to_str().unwrap().to_owned();
    (name[..4].to_owned(), fs::read_to_string(path).unwrap())
}

/// The REST lag behind the stream each committed testnet run measured, in milliseconds: the
/// "(b) REST lag behind the stream | at most N ms" line of its `report.md`.
fn recorded_lags() -> Vec<(String, u64)> {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../fixtures/paradex/exec-recorded");
    let mut runs = fs::read_dir(&dir)
        .unwrap()
        .map(|e| e.unwrap().file_name().into_string().unwrap())
        .filter(|n| n.starts_with("20"))
        .collect::<Vec<_>>();
    runs.sort();
    runs.into_iter()
        .map(|run| {
            let report = fs::read_to_string(dir.join(&run).join("report.md")).unwrap();
            let line = report
                .lines()
                .find(|l| l.starts_with("| (b) REST lag behind the stream |"))
                .unwrap_or_else(|| panic!("{run} states no REST lag"));
            let ms = line
                .split("at most ")
                .nth(1)
                .and_then(|rest| rest.split(" ms").next())
                .and_then(|n| n.trim().parse().ok())
                .unwrap_or_else(|| panic!("{run}: {line}"));
            (run, ms)
        })
        .collect()
}

#[test]
fn paradex_declares_its_snapshot_lag_bound_with_margin_over_every_recorded_lag_and_below_the_samples_settle()
 {
    // FBC-i8lp: Paradex's GET /orders lagged the stream by at most 3480 ms over FBC-8xr's three
    // testnet runs (decision 0094's answer (b)); the bound the venue declares is that, with
    // margin, so no order on the Unknown ladder is Lost while GET /orders may not yet show it.
    let bound = exec::exec_caps().order.snapshot_lag_bound;
    let lags = recorded_lags();
    assert_eq!(lags.len(), 3, "{lags:?}");
    let max = lags.iter().map(|(_, ms)| *ms).max().unwrap();
    assert_eq!(max, 3_480, "{lags:?}");
    assert_eq!(bound, Duration::from_secs(6));
    // At least half again the largest lag seen, for the send's own latency and the runs' few
    // samples.
    assert!(bound >= Duration::from_millis(max * 3 / 2), "{bound:?}");
    // Below the samples' `testnet::SNAPSHOT_SETTLE` (10 s), so their settle still decides.
    assert!(bound < Duration::from_secs(10), "{bound:?}");

    // The value cites the recorded runs and the record that declares it.
    let (number, text) = lag_record();
    let source =
        fs::read_to_string(Path::new(env!("CARGO_MANIFEST_DIR")).join("src/exec/caps.rs")).unwrap();
    let declared = source
        .split("snapshot_lag_bound:")
        .next()
        .and_then(|before| before.rsplit("snapshot_reads:").next())
        .expect("the declaration follows snapshot_reads");
    assert!(
        declared.contains("fixtures/paradex/exec-recorded/"),
        "{declared}"
    );
    assert!(
        declared.contains(&format!("decision {number}")),
        "{declared}"
    );
    assert!(declared.contains("3480 ms"), "{declared}");
    let context = section(&text, "## Context");
    for (run, ms) in &lags {
        let report = format!("fixtures/paradex/exec-recorded/{run}/report.md");
        assert!(context.contains(&report), "{report} is not cited");
        assert!(context.contains(&format!("{ms} ms")), "{run}: {ms} ms");
    }
    let decision = section(&text, "## Decision");
    assert!(decision.contains("6 s"), "{decision}");
    assert!(decision.contains("`snapshot_lag_bound`"), "{decision}");
}
