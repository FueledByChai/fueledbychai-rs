//! What `fixtures/grvt/conformance` assumes: the spec table discovery reads from
//! `fixtures/grvt/rest/all_instruments.json` (BTC, ETH and DOGE against USDT), the tests' configuration
//! with order entry on and every origin a loopback host's, the synthetic credentials of
//! `fixtures/grvt/signing/`, a codec whose private streams the bootstrap brings up, and venue order ids in
//! the form GRVT's pages show.
//!
//! Over the stub server every frame of the session's comes on one connection, a command, a refresh of the
//! timer and a read of the codec's own alike, so the replier tells which each is (decision 0199), and
//! `tests/stub/mod.rs` answers it as the account behind it would.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use fbc_conformance::suite::{
    Answer, BatchFailures, BootReply, Bootstrap, Carried, Golden, OrderEntryStub, RefusedItem,
    Replier, Setup, UnansweredItem,
};
use fbc_conformance::{Frame, Responder, StubServer};
use fbc_core::{EncodeCtx, MonoNs, NewOrder, OrderKind, RpcId, Side, StreamId};
use fbc_core::{VenueCommand, VenueConfig, WallNs};
use fbc_runtime::DeadManSettings;
use fbc_venue_grvt::{KEY_TRADE_WS_URL, auth};
use serde_json::Value;

use crate::common::{btc_px, btc_qty};
use crate::orders::{self, START, both, cancel, ours, query};
use crate::stub::{self, Grvt, Kind, Place};
use crate::wire::{self, Asked};

/// The fixture directory, as the suite reads it.
pub const FIXTURES: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../../fixtures/grvt/conformance"
);

/// The timer the session runs behind: no place goes in its last ten seconds.
pub const DEAD_MAN: DeadManSettings = DeadManSettings {
    length: Duration::from_secs(60),
    interval: Duration::from_secs(20),
    margin: Duration::from_secs(10),
};

/// What the fixtures assume.
pub fn assumed() -> Setup {
    Setup {
        specs: super::common::specs(),
        cfg: wire::config(),
        creds: wire::secrets(),
        goldens: goldens(),
        exec_stream: StreamId(0),
        order_entry: Some(order_entry()),
        bootstrap: Some(bootstrap()),
        venue_order_ids,
    }
}

/// Order `i`'s venue id as GRVT writes one, a hexadecimal number
/// (<https://api-docs.grvt.io/trading_api/>, `order_id`).
pub fn venue_order_ids(i: usize) -> String {
    stub::vid(1_000_000 + i)
}

/// The commands `signing_golden/` holds the frames of, each the request `fixtures/grvt/exec/requests/`
/// numbers 41.
fn goldens() -> Vec<Golden> {
    let reduce = NewOrder {
        side: Side::Sell,
        qty: btc_qty("0.002"),
        kind: OrderKind::Limit {
            px: btc_px("61000"),
        },
        reduce_only: true,
        reducing: true,
        ..orders::ioc()
    };
    let commands = [
        ("place", VenueCommand::Place(orders::order())),
        ("place-ioc", VenueCommand::Place(orders::ioc())),
        ("place-reduce-only-ioc", VenueCommand::Place(reduce)),
        ("cancel", cancel(both())),
        ("cancel-by-client", cancel(ours())),
        ("query", query(both())),
        ("dead-man", orders::dead_man(30_000)),
    ];
    let golden = |(name, cmd)| Golden {
        name,
        rpc: RpcId(41),
        ctx: EncodeCtx {
            wall: WallNs(START),
            mono: MonoNs(1_000),
            nonces: orders::ctx(0).nonces,
        },
        cmd,
    };
    commands.into_iter().map(golden).collect()
}

/// The answers that bring the three private streams up, each numbered from 1.
fn bootstrap() -> Bootstrap {
    let streams = ["v1.order", "v1.fill", "v1.position"];
    let answer = |(i, stream): (u64, &str)| {
        let asked = Asked {
            id: 0xf000_0000 + i,
            method: "subscribe".into(),
            params: serde_json::json!({"stream": stream}),
            charge: wire::list_charge(),
        };
        BootReply::Text(wire::subscribed(&asked, 1, 0).to_string())
    };
    Bootstrap {
        replies: (0..).zip(streams).map(answer).collect(),
    }
}

/// Points the login and the socket at the stub.
pub fn point(cfg: &mut VenueConfig, stub: &StubServer) {
    cfg.insert(auth::EDGE_URL, &stub.http_url(""));
    cfg.insert(KEY_TRADE_WS_URL, &stub.ws_url(""));
}

fn frames(answers: Vec<Value>) -> Vec<Frame> {
    let text = |answer: Value| Frame::Text(answer.to_string());
    answers.into_iter().map(text).collect()
}

/// What a frame carries. One GRVT is never sent is taken for a command, whose answer then fails the check.
fn carries(frame: &Frame) -> Option<Carried> {
    let kind = stub::read(frame).and_then(|asked| stub::kind(&asked));
    match kind.unwrap_or(Kind::Command) {
        Kind::Command => Some(Carried::Command),
        Kind::Refresh => Some(Carried::Refresh),
        Kind::Read => None,
    }
}

fn order_entry() -> OrderEntryStub {
    let grvt = Arc::new(Mutex::new(Grvt::default()));
    let opening = || {
        let grvt = Arc::clone(&grvt);
        Responder::new(move |frame| {
            let asked = stub::read(frame)?;
            match stub::kind(&asked)? {
                Kind::Read => Ok(frames(grvt.lock().unwrap().take(&asked)?)),
                kind => Err(format!("{kind:?} as the epoch opens")),
            }
        })
    };
    // Three subscriptions, then the resync's four reads.
    let opening = (0..7).map(|_| opening()).collect();
    let reply = Replier::new(move |frame, answers| {
        let asked = stub::read(frame)?;
        let mut grvt = grvt.lock().unwrap();
        if stub::kind(&asked)? == Kind::Command {
            let [answer] = answers else {
                return Err(format!("{} answers to one item", answers.len()));
            };
            // Of the two ways GRVT accepts a place, the one with a second phase: `PENDING`, then the
            // stream shows it open.
            if *answer == Answer::Accept && stub::places(&asked) {
                grvt.places.push_back(Place::Pending);
                let mut said = grvt.take(&asked)?;
                let n = grvt.placed();
                said.push(grvt.opens(n));
                return Ok(frames(said));
            }
            grvt.places.push_back(Place::As(answer.clone()));
        }
        Ok(frames(grvt.take(&asked)?))
    });
    OrderEntryStub {
        point,
        http: stub::router(),
        opening,
        reply: reply.in_frames(carries).dead_man(DEAD_MAN),
        // GRVT's bulk orders are not sent, so nothing is judged by these.
        batch: BatchFailures {
            refused: RefusedItem::Rejected,
            unanswered: UnansweredItem::InReply,
        },
    }
}
