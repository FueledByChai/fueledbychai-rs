//! FBC-jdj7: every file QFEX production sent that `fixtures/qfex/exec-recorded/` holds decodes to
//! the expected events and outcomes, live and from the redacted journal (`probe_harness`'s
//! `run_twice`), under the run's mode (`production_probe` with `qfex.exec.production_places`,
//! decision 0148 item 4) and again under `preprod_probe`, alike in both (decision 0143 item 4).
//!
//! - **What is read.** Every file under the directory is accounted for: each frame of a
//!   session's trade socket (`<account>-<session>-<n>-<when>.json`) is handed to a codec in a
//!   script of its session, in order, and each page of stage three's pager
//!   (`<account>-the-pager-<n>.json`) is read by `account_reads::orders_page`. Beside them a
//!   directory holds only its `README.md`, `report.md` and `evidence.json`, and
//!   `hold-production/` its `first-run/` too; it holds no frame. Any other file fails.
//! - **The scrub, undone where the decoder needs it (decision 0148 item 10, 0151 item 7).** The
//!   scrub blanked every id to `2`s and zeroed every number, so the decoder rightly refuses an
//!   order, a fill and a page row as they stand (a UUID is required, a price and a quantity are
//!   positive). The test puts made-up values back in exactly those places, and nowhere else: our
//!   client id, a venue UUID, a trade UUID and a `request_id` of the same length where the scrub
//!   blanked one, a price, a quantity and what is left of it where it zeroed one; each fee stays
//!   its kept sign.
//!   Each frame so filled in, scrubbed again by the README's rules (ids blanked at their length,
//!   numbers zeroed, a fee its sign, each symbol the placeholder), is the committed file byte for
//!   byte, so every member name, string value, order and nesting is QFEX's. Every other frame
//!   (the authentication, the confirmations, the arm's ack, the empty pages and the positions)
//!   decodes as committed.
//! - **The `request_id`s are made up to decision 0177's evidence, not read from here.** The scrub
//!   left every one the same placeholder, so as committed an order's `ACK` and any `CANCELLED` of
//!   it carry one id, which would read each of our cancels as its place's refusal. The test gives
//!   each order's frames an id of their own and a `CANCELLED` our cancel asked for another, as the
//!   record says QFEX does. These captures cannot show it.
//! - **The scripts.** Each session is a codec of its own on the account it ran on: opened, the
//!   captured frames in order, and the commands the slice's README restates (the arm after the
//!   third confirmation, the resync with a flat `GET /user/positions` answer of the private
//!   fixtures', each place after its `ResyncEnd`, stage three's cancels before their
//!   `CANCELLED`s). Its orders are at the minimum size of a spec holding the placeholder symbol
//!   the scrub left, so every `position_response` there is the traded instrument's, and every
//!   one reads 0: the scrub zeroed them, and merged the primary account's other markets into the
//!   placeholder. Those are artifacts of the scrub, not of QFEX.
//! - **What it shows (decision 0132 item 8).** An `ACK` echoing a place's client id and symbol
//!   exactly accepts it provisionally with its `order_id`, and the next position of its
//!   instrument makes it final; a `FILLED` after an `ACK` makes it final at once; the crossing
//!   post-only's `CANCELLED`, with nothing filled and its `ACK`'s `request_id`, refuses it
//!   (`PostOnlyWouldCross`, before the update); a `CANCELLED` naming a cancel of ours accepts the
//!   cancel; a `fill_response` is a fill keyed by its `trade_id`, its fee a cost; and an `ACK`
//!   echoing anything else settles nothing. The taker session's events, applied to an fbc-oms
//!   registry, end the IOC `Filled` before its fill, which then moves the inventory once
//!   (FBC-tfxk).
//!
//! Every id and value put back is made up; the frames are QFEX's as the README of each slice
//! says.

#[allow(dead_code)]
mod probe_harness;

use std::fs;
use std::path::{Path, PathBuf};
use std::time::Duration;

use fbc_core::{
    AccountLease, CancelOrder, CancelReason, Channel, CidMatch, ExecEvent, FillEvent, FillIdent,
    FillOrigin, InstrumentId, ItemRef, Liquidity3, Lots, MarketLease, MonoNs, NewOrder, OpKind,
    OrderCaps, OrderKind, OrderRef, OrderUpdate, RawFrame, Reject, RejectKind, RpcId, Side,
    SignedLots, SnapshotSource, SpecTable, SubmitOutcome, Ticks, Tif, VenueCommand, VenueConfig,
    VenueFactory, VenueOrderState, WallNs, dispatch,
};
use fbc_oms::{
    Admission, FillLedger, LadderConfig, LeaseKeys, Leases, LedgerConfig, MarketCapsConfig,
    OrdState, OrderKey, OrderOp, PreTradeCaps, Registry, ResyncSnapshot,
};
use fbc_venue_qfex::Qfex;
use fbc_venue_qfex::account_reads::{self, PageAsk};
use fbc_venue_qfex::auth::{AccountSelection, ReadAuth};
use fbc_venue_qfex::probe::{KEY_PRODUCTION_PLACES, PROBE_PLACE_STAGES};
use probe_harness::*;
use serde_json::Value;

/// The placeholder the scrub gave every symbol, and the instrument a spec holding it is.
const PLACEHOLDER: &str = "22222222";
const PLACED: InstrumentId = InstrumentId::new(8);
/// Every order's made-up price and quantity: 200.50, and one lot, the minimum.
const PX: &str = "200.5";
const QTY: &str = "0.01";

fn recorded() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../fixtures/qfex/exec-recorded")
}

/// The spec table the scripts read against: the placeholder alone.
fn table() -> SpecTable {
    let mut specs = SpecTable::new();
    specs.insert(spec_for(PLACEHOLDER, PLACED));
    specs
}

/// The run's mode on loopback, and `preprod_probe`, for `account`.
fn modes(account: &str) -> [VenueConfig; 2] {
    let run = with(
        production_loopback(account),
        KEY_PRODUCTION_PLACES,
        PROBE_PLACE_STAGES,
    );
    [run, loopback(account)]
}

/// The harness's account name for the slice's `account`.
fn account_of(prefix: &str) -> &'static str {
    match prefix {
        "primary" => "primary",
        _ => SUB,
    }
}

// ----- The files -----

/// Whether `name` is a frame of a session's trade socket, or a page of the pager.
fn is_frame(name: &str) -> bool {
    let Some(rest) = name
        .strip_prefix("primary-")
        .or_else(|| name.strip_prefix("subaccount-"))
    else {
        return false;
    };
    let Some(stem) = rest.strip_suffix(".json") else {
        return false;
    };
    if let Some(n) = stem.strip_prefix("the-pager-") {
        return n.len() == 2 && n.bytes().all(|b| b.is_ascii_digit());
    }
    let whens = ["-before-arm", "-in-window", "-after-window", "-partial"];
    let Some(head) = whens.iter().find_map(|when| stem.strip_suffix(when)) else {
        return false;
    };
    // Stage one's frames name no session: `<account>-<n>-<when>.json`.
    let n = head.rsplit_once('-').map_or(head, |(_, n)| n);
    n.len() == 3 && n.bytes().all(|b| b.is_ascii_digit())
}

/// Every frame file under the directory, by its slice and name; failing on any other file but
/// the ones each slice keeps beside its frames.
fn frame_files() -> Vec<(String, String)> {
    let mut found = Vec::new();
    for slice in fs::read_dir(recorded()).unwrap() {
        let slice = slice.unwrap();
        assert!(slice.file_type().unwrap().is_dir(), "{:?}", slice.path());
        let dir = slice.file_name().into_string().unwrap();
        for file in fs::read_dir(slice.path()).unwrap() {
            let file = file.unwrap();
            let name = file.file_name().into_string().unwrap();
            if dir == "hold-production" && name == "first-run" {
                let mut inside: Vec<String> = fs::read_dir(file.path())
                    .unwrap()
                    .map(|f| f.unwrap().file_name().into_string().unwrap())
                    .collect();
                inside.sort();
                assert_eq!(inside, ["evidence.json", "report.md"], "{dir}/{name}");
                continue;
            }
            if ["README.md", "report.md", "evidence.json"].contains(&name.as_str()) {
                continue;
            }
            assert!(is_frame(&name), "a file nothing reads: {dir}/{name}");
            assert_ne!(dir, "hold-production", "the hold kept a frame: {name}");
            found.push((dir.clone(), name));
        }
    }
    found.sort();
    found
}

/// The committed text of `dir`/`name`.
fn read(dir: &str, name: &str) -> String {
    fs::read_to_string(recorded().join(dir).join(name)).unwrap()
}

/// The envelope a frame's one top-level member names.
fn envelope(text: &str) -> String {
    let v: Value = serde_json::from_str(text).unwrap();
    let object = v.as_object().unwrap();
    assert_eq!(object.len(), 1, "{text}");
    object.keys().next().unwrap().clone()
}

// ----- Undoing the scrub, and doing it again -----

/// Where the value starting at `text[at..]` ends: past a string's closing quote, or at the
/// first `,`, `}` or `]` after a number or literal; at `at` itself for an object or an array,
/// whose members are scanned on their own.
fn value_end(text: &str, at: usize) -> usize {
    let rest = &text[at..];
    match rest.as_bytes()[0] {
        b'"' => at + 2 + rest[1..].find('"').unwrap(),
        b'{' | b'[' => at,
        _ => at + rest.find([',', '}', ']']).unwrap(),
    }
}

/// `text` with the value of its first member `key` written as `value`.
fn set(text: &str, key: &str, value: &str) -> String {
    let needle = format!("\"{key}\":");
    let at = text
        .find(&needle)
        .unwrap_or_else(|| panic!("{key} in {text}"))
        + needle.len();
    let end = value_end(text, at);
    format!("{}{value}{}", &text[..at], &text[end..])
}

/// The scrub the slices' README states for a frame that echoes no request: each `symbol` the
/// placeholder, each `id` and `*_id` string blanked to `2`s at its length, each `fee` its sign,
/// and every other number zero. Literals, objects and arrays are kept.
fn scrub(text: &str) -> String {
    let mut out = String::new();
    let mut rest = text;
    while let Some(quote) = rest.find('"') {
        out.push_str(&rest[..quote]);
        let after = &rest[quote + 1..];
        let close = after.find('"').unwrap();
        let word = &after[..close];
        out.push('"');
        out.push_str(word);
        out.push('"');
        let tail = &after[close + 1..];
        let Some(value) = tail.strip_prefix(':') else {
            rest = tail;
            continue;
        };
        out.push(':');
        let end = value_end(value, 0);
        out.push_str(&scrubbed(word, &value[..end]));
        rest = &value[end..];
    }
    out.push_str(rest);
    out
}

fn scrubbed(key: &str, value: &str) -> String {
    match value.as_bytes().first() {
        Some(b'"') if key == "symbol" => format!("\"{PLACEHOLDER}\""),
        Some(b'"') if key == "id" || key.ends_with("_id") => {
            format!("\"{}\"", "2".repeat(value.len() - 2))
        }
        Some(b'-' | b'0'..=b'9') if key == "fee" => {
            let n: rust_decimal::Decimal = value.parse().unwrap();
            let sign = match n {
                n if n.is_zero() => "0",
                n if n.is_sign_negative() => "-1",
                _ => "1",
            };
            sign.to_owned()
        }
        Some(b'-' | b'0'..=b'9') => "0".to_owned(),
        _ => value.to_owned(),
    }
}

/// One order of ours a session placed, as the test restates it from its slice's README: the
/// harness's `n`th client id, a made-up venue id and trade id, its side and whether it is
/// post-only.
#[derive(Clone)]
struct Ours {
    n: usize,
    k: u32,
    side: Side,
    alo: bool,
}

impl Ours {
    fn vid(&self) -> String {
        format!("{:08x}-5eed-4000-8000-{:012x}", self.k, self.k)
    }

    fn trade(&self) -> String {
        format!("{:08x}-7ade-4000-8000-{:012x}", self.k, self.k)
    }

    /// The made-up `request_id` of its place's frames.
    fn request(&self) -> String {
        format!("{:08x}-4e57-4000-8000-{:012x}", self.k, self.k)
    }

    /// The made-up `request_id` of our cancel of it.
    fn cancel_request(&self) -> String {
        format!("{:08x}-ce57-4000-8000-{:012x}", self.k, self.k)
    }

    fn cid(&self) -> fbc_core::ClientOrderId {
        cids()[self.n]
    }

    /// Its place, at 200.50 for one lot: a post-only GTC or a limit IOC, the place stages' two
    /// shapes (decision 0148 item 4).
    fn place(&self) -> NewOrder {
        NewOrder {
            cid: self.cid(),
            inst: PLACED,
            side: self.side,
            qty: Lots::new(1).unwrap(),
            kind: OrderKind::Limit { px: Ticks(20_050) },
            tif: if self.alo { Tif::Gtc } else { Tif::Ioc },
            channel: Channel::Public,
            post_only: self.alo,
            reduce_only: false,
            reducing: self.side == Side::Sell,
        }
    }

    /// Its cancel by the venue's id.
    fn cancel(&self) -> VenueCommand {
        VenueCommand::Cancel(CancelOrder {
            target: OrderRef::Venue(venue_id(&self.vid())),
            inst: PLACED,
            side: self.side,
            placement_nonce: None,
        })
    }

    /// `text`, an `order_response`, a `fill_response` or a page holding one order row of it,
    /// with the scrubbed ids and numbers put back: ours, at 200.50 for one lot, nothing left
    /// once `FILLED`, an `order_response` carrying its place's `request_id`.
    fn put_back(&self, text: &str) -> String {
        let mut text = set(text, "order_id", &quoted(&self.vid()));
        if text.contains("\"order_response\"") {
            text = set(&text, "request_id", &quoted(&self.request()));
        }
        text = set(&text, "client_order_id", &quoted(&wire_cid(self.n)));
        text = set(&text, "price", PX);
        text = set(&text, "quantity", QTY);
        if text.contains("\"fill_response\"") {
            return set(&text, "trade_id", &quoted(&self.trade()));
        }
        let filled = text.contains("\"status\":\"FILLED\"");
        text = set(&text, "quantity_remaining", if filled { "0" } else { QTY });
        if filled {
            text = set(&text, "trade_id", &quoted(&self.trade()));
        }
        text
    }

    fn item(&self) -> ItemRef {
        ItemRef {
            idx: 0,
            cid: Some(self.cid()),
            vid: Some(venue_id(&self.vid())),
        }
    }

    fn placed(&self, rpc: u64, ack: fbc_core::AckLevel) -> ExecEvent {
        ExecEvent::Outcome {
            rpc: RpcId(rpc),
            item: Some(self.item()),
            outcome: SubmitOutcome::Accepted { ack },
        }
    }

    fn update(&self, state: VenueOrderState, cum: i64) -> ExecEvent {
        ExecEvent::Order(OrderUpdate {
            cid: Some(CidMatch::Ours(self.cid())),
            vid: Some(venue_id(&self.vid())),
            inst: PLACED,
            side: self.side,
            state,
            cum_filled: Lots::new(cum).unwrap(),
            px: Some(Ticks(20_050)),
            qty: Some(Lots::new(1).unwrap()),
            post_only: Some(self.alo),
            reduce_only: Some(false),
        })
    }

    /// Its fill of one lot at 200.50, keyed by its trade id, the kept fee of `1` a cost of one
    /// dollar (decision 0004).
    fn fill(&self) -> ExecEvent {
        let fee = dispatch(&caps(), NS, |scope| {
            scope.fee(1_000_000_000, fbc_core::AssetSym::new("USD").unwrap())
        })
        .unwrap();
        let trade = dispatch(&caps(), NS, |scope| scope.fill_id(&self.trade())).unwrap();
        ExecEvent::Fill(FillEvent {
            ident: FillIdent::Venue {
                fill: trade,
                vid: Some(venue_id(&self.vid())),
                cum_after: None,
            },
            origin: FillOrigin::Order {
                cid: Some(CidMatch::Ours(self.cid())),
                px: Ticks(20_050),
            },
            inst: PLACED,
            side: self.side,
            qty: Lots::new(1).unwrap(),
            liquidity: Liquidity3::Unknown,
            fee,
            realized_pnl: None,
            realized_funding: None,
            replay: false,
        })
    }

    /// Our cancel of it, request `rpc`, accepted by the `CANCELLED` naming it.
    fn cancelled(&self, rpc: u64) -> ExecEvent {
        ExecEvent::Outcome {
            rpc: RpcId(rpc),
            item: Some(ItemRef {
                idx: 0,
                cid: None,
                vid: Some(venue_id(&self.vid())),
            }),
            outcome: SubmitOutcome::Accepted {
                ack: fbc_core::AckLevel::Final,
            },
        }
    }

    /// Its place refused after its ACK, as a crossing post-only's `CANCELLED` refuses it.
    fn crossed(&self) -> ExecEvent {
        ExecEvent::AsyncReject {
            target: OrderRef::Both(self.cid(), venue_id(&self.vid())),
            op: OpKind::Place,
            reject: Reject {
                kind: RejectKind::PostOnlyWouldCross,
                venue_code: None,
                raw: "CANCELLED".into(),
            },
        }
    }
}

fn provisional() -> fbc_core::AckLevel {
    fbc_core::AckLevel::Provisional
}

fn final_() -> fbc_core::AckLevel {
    fbc_core::AckLevel::Final
}

fn flat_position() -> ExecEvent {
    ExecEvent::Position {
        inst: PLACED,
        qty: SignedLots(0),
        avg_entry: None,
    }
}

// ----- A session's script -----

/// What one step must give.
enum Want {
    /// Exactly these events, each with no venue time.
    Events(Vec<ExecEvent>),
    /// One request sent.
    Sent,
    /// The resync's three effects.
    Resynced,
}

/// One session's captured frames, read in order, and the script built from them.
struct Session {
    dir: &'static str,
    frames: Vec<(String, String)>,
    next: usize,
    steps: Vec<Step>,
    wants: Vec<Want>,
}

impl Session {
    /// The session `name` (`primary-drop-session-one`) of the slice `dir`.
    fn new(dir: &'static str, name: &str) -> Session {
        let prefix = format!("{name}-");
        let mut frames: Vec<(String, String)> = fs::read_dir(recorded().join(dir))
            .unwrap()
            .map(|f| f.unwrap().file_name().into_string().unwrap())
            .filter(|f| {
                f.strip_prefix(&prefix)
                    .is_some_and(|rest| rest.as_bytes().first().is_some_and(u8::is_ascii_digit))
            })
            .map(|f| (f.clone(), read(dir, &f)))
            .collect();
        frames.sort();
        assert!(!frames.is_empty(), "{dir}/{name}");
        Session {
            dir,
            frames,
            next: 0,
            steps: Vec::new(),
            wants: Vec::new(),
        }
    }

    fn peek(&self) -> Option<String> {
        self.frames.get(self.next).map(|(_, text)| envelope(text))
    }

    /// The next frame as committed, which must name `kind`.
    fn take(&mut self, kind: &str) -> String {
        let (name, text) = self.frames[self.next].clone();
        assert_eq!(envelope(&text), kind, "{}/{name}", self.dir);
        self.next += 1;
        text
    }

    fn frame(&mut self, kind: &str, want: Vec<ExecEvent>) {
        let text = self.take(kind);
        self.steps.push(Step::Frame(text));
        self.wants.push(Want::Events(want));
    }

    /// The next frame, of `kind`, put back for `ours`: scrubbed again, it is the committed file.
    fn ours(&mut self, kind: &str, ours: &Ours, want: Vec<ExecEvent>) {
        self.put(kind, want, |text| ours.put_back(text));
    }

    /// The next frame, the `CANCELLED` our cancel of `ours` asked for, put back as
    /// [`Self::ours`] does but for that request's own `request_id`.
    fn ended(&mut self, ours: &Ours, want: Vec<ExecEvent>) {
        self.put("order_response", want, |text| {
            set(
                &ours.put_back(text),
                "request_id",
                &quoted(&ours.cancel_request()),
            )
        });
    }

    fn put(&mut self, kind: &str, want: Vec<ExecEvent>, fill: impl Fn(&str) -> String) {
        let committed = self.take(kind);
        let filled = fill(&committed);
        assert_eq!(scrub(&filled), committed, "{}: {filled}", self.dir);
        self.steps.push(Step::Frame(filled));
        self.wants.push(Want::Events(want));
    }

    fn send(&mut self, cmd: VenueCommand, rpc: u64) {
        self.steps.push(Step::Encode(cmd, rpc));
        self.wants.push(Want::Sent);
    }

    /// Every position frame next: the first giving `finals` before its position.
    fn positions(&mut self, finals: Vec<ExecEvent>) {
        let mut first = Some(finals);
        while self.peek().as_deref() == Some("position_response") {
            let mut want = first.take().unwrap_or_default();
            want.push(flat_position());
            self.frame("position_response", want);
        }
        assert!(first.is_none(), "{}: no position", self.dir);
    }

    /// The opening: the authentication reply and three confirmations, the last reporting the
    /// stream; the arm on rpc 1; with `resync`, the resync at `ctx(2)` and its positions read
    /// answered flat; then every position up to the arm's ack, which accepts it; and with
    /// `resync`, its page, which ends it.
    fn open(&mut self, resync: bool) {
        self.steps.push(Step::Open(1));
        self.wants.push(Want::Events(Vec::new()));
        self.frame("authenticated", Vec::new());
        self.frame("subscribed", Vec::new());
        self.frame("subscribed", Vec::new());
        self.frame("subscribed", vec![authenticated()]);
        self.send(ARM_ON, 1);
        if resync {
            self.steps.push(Step::Resync(2));
            self.wants.push(Want::Resynced);
            self.steps.push(Step::Http {
                nth: 0,
                status: 200,
                body: fixture("positions_flat.json"),
            });
            self.wants.push(Want::Events(Vec::new()));
        }
        while self.peek().as_deref() == Some("position_response") {
            self.frame("position_response", vec![flat_position()]);
        }
        self.frame("ack", vec![accepted(1)]);
        if resync {
            let begin = ExecEvent::ResyncBegin {
                watermark: ctx(2).wall,
            };
            self.frame("all_orders_response", vec![begin, ExecEvent::ResyncEnd]);
        }
    }

    /// Runs the script live and from its journal in each mode on `account`, holding every step
    /// to what it must give; the outputs of the run's mode.
    fn run(self, account: &str) -> Vec<Out> {
        assert_eq!(self.next, self.frames.len(), "{}: frames left", self.dir);
        let specs = table();
        let mut first = None;
        for cfg in modes(account) {
            let (_, outs, _) = run_twice_on(&specs, || probe_on(&cfg), &self.steps);
            for (at, (out, want)) in outs.iter().zip(&self.wants).enumerate() {
                let step = &self.steps[at];
                assert_eq!(out.result, Ok(()), "{}: step {at} {step:?}", self.dir);
                match want {
                    // The events alone: the opening and the authentication reply ask for the
                    // authentication and the subscriptions, which tests/probe_mode.rs holds.
                    Want::Events(events) => {
                        let want = Out::events(events.clone()).events;
                        assert_eq!(out.events, want, "{}: {step:?}", self.dir);
                    }
                    Want::Sent => {
                        assert!(out.events.is_empty() && out.effects.len() == 1, "{out:?}");
                    }
                    Want::Resynced => assert_eq!(out.effects.len(), 3, "{out:?}"),
                }
            }
            first.get_or_insert(outs);
        }
        first.unwrap()
    }

    /// The files it read.
    fn files(&self) -> Vec<(String, String)> {
        let dir = self.dir.to_owned();
        self.frames
            .iter()
            .map(|(name, _)| (dir.clone(), name.clone()))
            .collect()
    }
}

/// Stage one's arm-only session on `prefix` (FBC-291a): its positions, then the arm's ack.
fn arm_session(prefix: &str) -> Session {
    let mut s = Session::new("arm-production", prefix);
    s.open(false);
    s
}

/// A drop test session: X or Y, one post-only GTC; its ACK, then a position.
fn drop_session(prefix: &str, which: &str) -> Session {
    let mut s = Session::new("drop-production", &format!("{prefix}-drop-session-{which}"));
    s.open(true);
    let x = Ours {
        n: 0,
        k: 1,
        side: Side::Buy,
        alo: true,
    };
    s.send(VenueCommand::Place(x.place()), 3);
    s.ours(
        "order_response",
        &x,
        vec![
            x.placed(3, provisional()),
            x.update(VenueOrderState::Open, 0),
        ],
    );
    s.positions(vec![x.placed(3, final_())]);
    s
}

/// The crossing session: one post-only GTC, its ACK, its CANCELLED with no fill, a position.
fn crossing_session(prefix: &str) -> Session {
    let mut s = Session::new(
        "places-production",
        &format!("{prefix}-the-crossing-session"),
    );
    s.open(true);
    let c = Ours {
        n: 0,
        k: 2,
        side: Side::Buy,
        alo: true,
    };
    s.send(VenueCommand::Place(c.place()), 3);
    s.ours(
        "order_response",
        &c,
        vec![
            c.placed(3, provisional()),
            c.update(VenueOrderState::Open, 0),
        ],
    );
    s.ours(
        "order_response",
        &c,
        vec![
            c.crossed(),
            c.update(VenueOrderState::Canceled(CancelReason::Venue), 0),
        ],
    );
    s.positions(Vec::new());
    s
}

/// The taker IOC and its flatten IOC: each ACK, FILLED, fill, then a position.
fn taker_session(prefix: &str) -> Session {
    let mut s = Session::new(
        "places-production",
        &format!("{prefix}-the-taker-IOC-session"),
    );
    s.open(true);
    let taker = Ours {
        n: 0,
        k: 3,
        side: Side::Buy,
        alo: false,
    };
    let flatten = Ours {
        n: 1,
        k: 4,
        side: Side::Sell,
        alo: false,
    };
    for (ioc, rpc) in [(&taker, 3), (&flatten, 4)] {
        s.send(VenueCommand::Place(ioc.place()), rpc);
        s.ours(
            "order_response",
            ioc,
            vec![
                ioc.placed(rpc, provisional()),
                ioc.update(VenueOrderState::Open, 0),
            ],
        );
        s.ours(
            "order_response",
            ioc,
            vec![
                ioc.placed(rpc, final_()),
                ioc.update(VenueOrderState::Filled, 1),
            ],
        );
        s.ours("fill_response", ioc, vec![ioc.fill()]);
        s.positions(Vec::new());
    }
    s
}

/// Stage three's three resting orders, each command sent where the run sent it (`pager::PLAN`,
/// `pages-production/README.md`): each place once the one before was answered, P1, P2 and P3,
/// each ACK then its positions; then each cancel once the order before it ended, P1's, P2's and
/// P3's, each CANCELLED then its positions.
fn pages_session(prefix: &str) -> (Session, [Ours; 3]) {
    let mut s = Session::new(
        "pages-production",
        &format!("{prefix}-the-stage-three-session"),
    );
    s.open(true);
    let p: [Ours; 3] = [5, 6, 7].map(|k| Ours {
        n: (k - 5) as usize,
        k,
        side: Side::Buy,
        alo: true,
    });
    for (at, rpc) in [(0, 3), (1, 4), (2, 5)] {
        s.send(VenueCommand::Place(p[at].place()), rpc);
        s.ours(
            "order_response",
            &p[at],
            vec![
                p[at].placed(rpc, provisional()),
                p[at].update(VenueOrderState::Open, 0),
            ],
        );
        s.positions(vec![p[at].placed(rpc, final_())]);
    }
    for (at, rpc) in [(0, 6), (1, 7), (2, 8)] {
        s.send(p[at].cancel(), rpc);
        s.ended(
            &p[at],
            vec![
                p[at].cancelled(rpc),
                p[at].update(VenueOrderState::Canceled(CancelReason::Venue), 0),
            ],
        );
        s.positions(Vec::new());
    }
    (s, p)
}

// ----- The tests -----

#[test]
fn every_captured_frame_decodes_to_its_events_and_outcomes_and_no_file_is_left_unread() {
    let mut read = Vec::new();
    for prefix in ["primary", "subaccount"] {
        let account = account_of(prefix);
        let mut sessions = vec![
            arm_session(prefix),
            drop_session(prefix, "one"),
            drop_session(prefix, "two"),
            crossing_session(prefix),
            taker_session(prefix),
        ];
        let (pages, p) = pages_session(prefix);
        sessions.push(pages);
        for session in sessions {
            read.extend(session.files());
            session.run(account);
        }
        read.extend(pager(prefix, &p[1]));
    }
    read.sort();
    assert_eq!(read, frame_files());
}

/// Stage three's pager pages on `prefix`, read as the pager asked them, at a page size of 1:
/// page 0 and page 1 list P2 alone, ours, and are full; pages 2 and 3 and the walk's page 0
/// are empty and short (`pages-production/README.md`). The files read.
fn pager(prefix: &str, p2: &Ours) -> Vec<(String, String)> {
    let selection = match prefix {
        "primary" => AccountSelection::Primary,
        _ => AccountSelection::Subaccount(SUB),
    };
    let reader = ReadAuth::new(selection, secrets()).unwrap();
    let mut files = Vec::new();
    for (n, offset, listed) in [
        (1, 0, true),
        (2, 1, true),
        (3, 2, false),
        (4, 3, false),
        (5, 0, false),
    ] {
        let name = format!("{prefix}-the-pager-0{n}.json");
        let committed = read("pages-production", &name);
        let text = if listed {
            let filled = p2.put_back(&committed);
            assert_eq!(scrub(&filled), committed, "{name}");
            filled
        } else {
            committed
        };
        let ask = PageAsk::new(1, offset).unwrap();
        let page = dispatch(&caps(), NS, |scope| {
            account_reads::orders_page(&reader, RawFrame::Text(&text), ask, scope)
        })
        .unwrap_or_else(|e| panic!("{name}: {e:?}"));
        assert_eq!(page.twaps(), 0, "{name}");
        match page.orders() {
            [order] if listed => {
                assert_eq!(order.order, venue_id(&p2.vid()), "{name}");
                assert_eq!(order.client, CidMatch::Ours(p2.cid()), "{name}");
                assert_eq!(order.side, Side::Buy);
                assert_eq!(order.quantity, QTY.parse().unwrap());
                assert_eq!(order.remaining, QTY.parse().unwrap());
            }
            [] if !listed => {}
            other => panic!("{name}: {other:?}"),
        }
        files.push(("pages-production".to_owned(), name));
    }
    files
}

#[test]
fn the_scrub_of_a_frame_put_back_is_the_committed_frame_and_nothing_else_changed() {
    // The scrub rules, each on its own: an id blanked at its length, a number zeroed, a fee
    // kept as its sign, a symbol the placeholder; a literal, the ack's echo and an empty
    // array kept.
    let text = r#"{"order_response":{"order_id":"abc","client_order_id":"x-1","symbol":"XMPL-USD","price":1.5,"fee":-0.25,"trade_id":null,"reduce_only":false,"twaps":[]}}"#;
    assert_eq!(
        scrub(text),
        r#"{"order_response":{"order_id":"222","client_order_id":"222","symbol":"22222222","price":0,"fee":-1,"trade_id":null,"reduce_only":false,"twaps":[]}}"#
    );
    assert_eq!(scrub(r#"{"fee":0.5}"#), r#"{"fee":1}"#);
    assert_eq!(scrub(r#"{"fee":0}"#), r#"{"fee":0}"#);
    let arm = read("arm-production", "primary-016-in-window.json");
    assert_eq!(scrub(&arm), arm);
    // A frame put back differing anywhere but where the scrub blanked or zeroed it would not
    // scrub back: a member renamed, a string changed, or an id of another length.
    let committed = read(
        "drop-production",
        "primary-drop-session-one-019-in-window.json",
    );
    let x = Ours {
        n: 0,
        k: 1,
        side: Side::Buy,
        alo: true,
    };
    let filled = x.put_back(&committed);
    assert_eq!(scrub(&filled), committed);
    for wrong in [
        filled.replace("\"ALO\"", "\"LIMIT\""),
        filled.replace("\"order_origin\"", "\"origin\""),
        filled.replace(&x.vid(), &x.vid()[1..]),
    ] {
        assert_ne!(scrub(&wrong), committed, "{wrong}");
    }
}

/// Decision 0177 reads an order's refusal off its frames' `request_id`s, and no committed capture
/// can show it: every `order_response` carries one, each the same placeholder.
#[test]
fn every_captured_order_response_carries_the_one_placeholder_for_its_request_id() {
    let mut held = 0;
    for (dir, name) in frame_files() {
        let text = read(&dir, &name);
        if envelope(&text) != "order_response" {
            continue;
        }
        let blank = format!(r#""request_id":"{}""#, "2".repeat(36));
        assert!(text.contains(&blank), "{dir}/{name}");
        held += 1;
    }
    assert_eq!(held, 28);
}

/// The drop test's X, as session one on the primary account captured its ACK, under a client
/// id or symbol that is not the place's exactly: none settles it, each is an order update, and
/// the place ends Unknown at its deadline.
#[test]
fn a_captured_ack_echoing_anything_but_the_place_exactly_settles_nothing() {
    let committed = read(
        "drop-production",
        "primary-drop-session-one-019-in-window.json",
    );
    let x = Ours {
        n: 0,
        k: 1,
        side: Side::Buy,
        alo: true,
    };
    let ack = x.put_back(&committed);
    let wire = wire_cid(0);
    let escaped = format!("\\u00{:x}{}", wire.as_bytes()[0], &wire[1..]);
    let other = InstrumentId::new(9);
    let mut two = table();
    two.insert(spec_for("XMPL-USD", other));
    let variants = [
        ack.replace(&wire, &wire.to_uppercase()),
        ack.replace(&wire, &escaped),
        ack.replace(&wire, &wire_cid(1)),
        ack.replace(&format!("\"{PLACEHOLDER}\""), "\"XMPL-USD\""),
    ];
    for cfg in modes("primary") {
        for variant in &variants {
            let mut steps = epoch(1);
            steps.push(Step::Encode(VenueCommand::Place(x.place()), 3));
            steps.push(Step::frame(variant));
            steps.push(Step::Deadline(3));
            let (_, outs, _) = run_twice_on(&two, || probe_on(&cfg), &steps);
            let n = outs.len();
            assert!(outs[n - 2].outcomes().is_empty(), "{variant}");
            assert!(
                matches!(outs[n - 2].events.as_slice(), [(_, ExecEvent::Order(_))]),
                "{variant}: {:?}",
                outs[n - 2]
            );
            assert_eq!(outs[n - 1], Out::events(vec![unknown(3)]), "{variant}");
        }
        // The exact ACK after the place's deadline answers nothing: the update alone.
        let mut steps = epoch(1);
        steps.push(Step::Encode(VenueCommand::Place(x.place()), 3));
        steps.push(Step::Deadline(3));
        steps.push(Step::frame(&ack));
        let (_, outs, _) = run_twice_on(&two, || probe_on(&cfg), &steps);
        assert_eq!(
            *outs.last().unwrap(),
            Out::events(vec![x.update(VenueOrderState::Open, 0)])
        );
    }
}

/// The crossing post-only's `CANCELLED` refuses it whatever its `quantity_remaining` was: the
/// scrub zeroed it, and no page says whether a cancelled order's is what was left of it or zero.
/// Put back as zero, the order update states the whole quantity filled, and the place is still
/// refused, since no `fill_response` named the order (a reviewer's finding, FBC-jdj7).
#[test]
fn the_crossing_post_onlys_cancelled_refuses_it_whatever_its_quantity_remaining() {
    for prefix in ["primary", "subaccount"] {
        let mut s = crossing_session(prefix);
        let c = Ours {
            n: 0,
            k: 2,
            side: Side::Buy,
            alo: true,
        };
        let at = s
            .steps
            .iter()
            .position(
                |step| matches!(step, Step::Frame(t) if t.contains(r#""status":"CANCELLED""#)),
            )
            .unwrap();
        let Step::Frame(text) = &s.steps[at] else {
            unreachable!()
        };
        let zeroed = set(text, "quantity_remaining", "0");
        assert_eq!(scrub(&zeroed), scrub(text), "{prefix}");
        s.steps[at] = Step::Frame(zeroed);
        s.wants[at] = Want::Events(vec![
            c.crossed(),
            c.update(VenueOrderState::Canceled(CancelReason::Venue), 1),
        ]);
        s.run(account_of(prefix));
    }
}

/// FBC-tfxk: the taker IOC's final `order_response` came before its `fill_response` on each
/// account. Applied to an fbc-oms registry in the order decoded, the IOC ends `Filled` before
/// its fill, and the fill then moves the inventory once: filled is the venue's count or the
/// fills', never their sum (decision 0005).
#[test]
fn the_taker_iocs_events_end_it_filled_before_its_fill_which_moves_the_inventory_once() {
    for prefix in ["primary", "subaccount"] {
        let outs = taker_session(prefix).run(account_of(prefix));
        let taker = Ours {
            n: 0,
            k: 3,
            side: Side::Buy,
            alo: false,
        };
        let (mut reg, _dir) = registry();
        let cmd = reg.place(taker.place()).unwrap();
        let auth = reg.authorize(fbc_core::AccountKey::new(4), cmd).unwrap();
        let _handed = auth.hand_over();
        let mut ledger = FillLedger::new(
            LedgerConfig {
                max_age: Duration::from_secs(3_600),
                max_entries: 100,
            },
            WallNs(0),
        )
        .unwrap();
        // The taker's three frames: its ACK, its FILLED, its fill.
        let first = outs
            .iter()
            .position(|out| {
                out.events
                    .iter()
                    .any(|(_, e)| *e == taker.placed(3, provisional()))
            })
            .unwrap();
        let mut ingest = 10;
        for (k, out) in outs[first..first + 3].iter().enumerate() {
            for (_, event) in &out.events {
                ingest += 1;
                let now = MonoNs(ingest);
                match event {
                    ExecEvent::Outcome { item, outcome, .. } => {
                        let item = item.as_ref().unwrap();
                        let op = OrderOp::Place;
                        reg.on_outcome(taker.cid(), op, item, outcome, now).unwrap();
                    }
                    ExecEvent::Order(update) => {
                        let key = OrderKey {
                            venue: None,
                            ingest,
                        };
                        reg.apply_update(update, key);
                    }
                    ExecEvent::Fill(fill) => {
                        let Admission::Apply(accepted) = ledger.admit(fill, None, now) else {
                            panic!("{prefix}: the live fill is applied");
                        };
                        reg.apply_fill(accepted).unwrap();
                    }
                    other => panic!("{prefix}: {other:?}"),
                }
            }
            let order = reg.get(taker.cid()).unwrap();
            let position = reg.position(PLACED);
            match k {
                // The ACK: open, nothing moved.
                0 => assert_eq!(order.state(), OrdState::Open, "{prefix}"),
                // The FILLED: ended, the inventory not yet moved.
                1 => {
                    assert!(matches!(order.state(), OrdState::Terminal(_)), "{prefix}");
                    assert_eq!(order.filled(), Lots::new(1).unwrap());
                    assert_eq!(position, Some(SignedLots(0)), "{prefix}");
                }
                // The fill: the inventory moved by one lot, once.
                _ => {
                    assert_eq!(order.filled(), Lots::new(1).unwrap());
                    assert_eq!(order.cum_fills(), Lots::new(1).unwrap());
                    assert_eq!(position, Some(SignedLots(1)), "{prefix}");
                }
            }
        }
    }
}

/// A lease directory, removed when dropped.
struct Dir(PathBuf);

impl Drop for Dir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// An fbc-oms registry for the harness's primary account, seeded flat on the placeholder's
/// market by a snapshot of the test's own, as the conformance suite seeds its own (decision
/// 0087), and Started there under its leases.
fn registry() -> (Registry, Dir) {
    let dir = Dir(std::env::temp_dir().join(format!(
        "fbc-qfex-jdj7-oms-{}-{:?}",
        std::process::id(),
        std::thread::current().id()
    )));
    let _ = fs::remove_dir_all(&dir.0);
    fs::create_dir_all(&dir.0).unwrap();
    let cfg = modes("primary")[0].clone();
    let order: OrderCaps = Qfex.caps(&cfg).unwrap().exec.unwrap().order;
    let symbol = spec_for(PLACEHOLDER, PLACED).venue_symbol;
    let keys = LeaseKeys::new(Qfex.id(), "jdj7", &order).with_market(PLACED, symbol.clone());
    let cap = Some(Lots::new(100).unwrap());
    let limits = MarketCapsConfig {
        inventory: cap,
        resting: cap,
    };
    let pre = PreTradeCaps::new().with_market(PLACED, limits).unwrap();
    let mut reg = Registry::with_caps(pre).with_lease_keys(keys);
    reg.bind_account(fbc_core::AccountKey::new(4)).unwrap();
    let snap = ResyncSnapshot {
        watermark: WallNs(1_000),
        requested_at: MonoNs(1_000),
        orders: Vec::new(),
        positions: vec![(PLACED, SignedLots(0))],
    };
    let second = Duration::from_secs(1);
    let ladder = LadderConfig::new(second, Duration::ZERO, 10 * second, 1).unwrap();
    let ours = OrderCaps {
        snapshot_source: SnapshotSource::Trustworthy,
        ..order
    };
    let key = OrderKey {
        venue: None,
        ingest: 1,
    };
    reg.resync(&ladder, &ours, &snap, key).unwrap();
    let market = MarketLease::acquire(&dir.0, Qfex.id(), "jdj7", &symbol).unwrap();
    let account = AccountLease::acquire(&dir.0, Qfex.id(), "jdj7").unwrap();
    reg.start(PLACED, Leases::market(market).with_account(account))
        .unwrap();
    (reg, dir)
}
