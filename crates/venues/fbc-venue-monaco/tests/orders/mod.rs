//! Driving a [`MonacoOrders`] as the order-entry codec will (FBC-7pvr): a live session from the
//! sign-in's harness, the fixture pairs' specs, the client ids the fixtures of
//! `fixtures/monaco/exec/` name, and a sink that keeps what an answer pushes. Shared by
//! `tests/exec_encode.rs` and `tests/exec_replies.rs`.

#![allow(dead_code)]

use std::path::PathBuf;
use std::sync::OnceLock;

use fbc_core::{
    AccountKey, CancelOrder, Channel, CidMint, ClientOrderId, Effect, Effects, EncodeCtx,
    ExecEvent, ExecSink, HttpFailure, HttpRequest, HttpResponse, HttpTag, InstrumentId, Lots,
    Namespace, NamespaceLease, NewOrder, NotSentReason, OrderKind, OrderRef, PathStamps,
    QueryOrder, RpcId, Side, SpecTable, Ticks, Tif, VenueCaps, VenueCommand, VenueConfig,
    VenueFactory, VenueMeta, VenueOrderId, WallNs, dispatch,
};
use fbc_venue_monaco::Monaco;
use fbc_venue_monaco::auth::SessionNumber;
use fbc_venue_monaco::exec::{self, KEY_LEVERAGE, KEY_MARGIN_MODE, MonacoOrders};
use serde_json::Value;

use crate::common::{self, BTC};
use crate::sign_in::{self, Rig, START};

/// The namespace our client ids are minted in.
pub const OWN: Namespace = Namespace::new(7);
/// The order id the fixtures name, and another one.
pub const OID: &str = "0d0e0000-0000-4000-8000-000000000001";
pub const OTHER: &str = "0d0e0000-0000-4000-8000-000000000002";

/// The sign-in's configuration and the two order settings.
pub fn config() -> VenueConfig {
    let mut cfg = sign_in::config();
    cfg.insert(KEY_LEVERAGE, "10");
    cfg.insert(KEY_MARGIN_MODE, "isolated");
    cfg
}

/// Monaco's capabilities with order entry's beside them, as the factory declares them where it is on.
pub fn caps() -> VenueCaps {
    let mut caps = Monaco.caps(&common::config()).unwrap();
    caps.exec = Some(exec::caps());
    caps.exec_limits = Some(exec::limits());
    caps
}

/// The first two client ids of [`OWN`] minted at [`START`], the first being the one the fixtures
/// name.
pub fn cid(n: usize) -> ClientOrderId {
    static MINTED: OnceLock<Vec<ClientOrderId>> = OnceLock::new();
    MINTED.get_or_init(|| {
        let dir = std::env::temp_dir().join(format!("fbc-monaco-orders-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let lease = NamespaceLease::acquire(&dir, AccountKey::new(3), OWN).unwrap();
        let mut mint = CidMint::new(lease, exec::caps().order.client_id, 0, 0, WallNs(START));
        let ids = (0..2).map(|_| mint.mint().unwrap()).collect();
        drop(mint);
        std::fs::remove_dir_all(&dir).unwrap();
        ids
    })[n]
}

pub fn vid(wire: &str) -> VenueOrderId {
    dispatch(&caps(), OWN, |scope| scope.venue_order_id(wire)).unwrap()
}

/// A post-only buy of 0.0015 BTC at 62000.5, as `place_post_only.http` asks.
pub fn order() -> NewOrder {
    NewOrder {
        cid: cid(0),
        inst: BTC,
        side: Side::Buy,
        qty: Lots::new(150).unwrap(),
        kind: OrderKind::Limit {
            px: Ticks(6_200_050),
        },
        tif: Tif::Gtc,
        channel: Channel::Public,
        post_only: true,
        reduce_only: false,
        reducing: false,
    }
}

/// The same as an IOC that may take.
pub fn ioc() -> NewOrder {
    NewOrder {
        tif: Tif::Ioc,
        post_only: false,
        ..order()
    }
}

pub fn cancel(target: OrderRef) -> CancelOrder {
    CancelOrder {
        target,
        inst: BTC,
        side: Side::Buy,
        placement_nonce: None,
    }
}

pub fn query(target: OrderRef) -> QueryOrder {
    QueryOrder {
        target,
        inst: BTC,
        placement_nonce: None,
    }
}

/// Our order under the id the fixtures name.
pub fn both() -> OrderRef {
    OrderRef::Both(cid(0), vid(OID))
}

/// One command of each kind this venue takes, on the order the fixtures name.
pub fn each_command() -> [VenueCommand; 4] {
    [
        VenueCommand::Place(order()),
        VenueCommand::Cancel(cancel(both())),
        dead_man(BTC, 30_000),
        VenueCommand::Query(query(both())),
    ]
}

pub fn dead_man(inst: InstrumentId, ms: u64) -> VenueCommand {
    VenueCommand::RefreshDeadMan {
        timer: fbc_core::DeadManTimer::Instrument(inst),
        ttl: std::time::Duration::from_millis(ms),
    }
}

/// `fixtures/monaco/exec/<path>`.
pub fn fixture(path: &str) -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../fixtures/monaco/exec")
        .join(path);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{path:?}: {e}"))
}

/// The answer `replies/<name>.json`.
pub fn reply(name: &str) -> String {
    fixture(&format!("replies/{name}.json"))
}

/// The same with some of its values changed.
pub fn changed(name: &str, change: impl FnOnce(&mut Value)) -> String {
    let mut value = serde_json::from_str(&reply(name)).unwrap();
    change(&mut value);
    value.to_string()
}

/// Every event an answer pushes, with what it states of time and sequence.
#[derive(Default)]
pub struct Sink(pub Vec<(VenueMeta, ExecEvent)>);

impl ExecSink for Sink {
    fn push(&mut self, meta: VenueMeta, ev: ExecEvent) {
        self.0.push((meta, ev));
    }
}

/// What an answer did: its events, the effects it asked for, and the session it says was refused.
#[derive(Debug)]
pub struct Read {
    pub metas: Vec<VenueMeta>,
    pub events: Vec<ExecEvent>,
    pub effects: Vec<Effect>,
    pub refused: Option<SessionNumber>,
}

/// The order requests and answers of one codec, over a live session.
pub struct Desk {
    pub rig: Rig,
    pub orders: MonacoOrders,
    pub specs: SpecTable,
    pub caps: VenueCaps,
}

impl Desk {
    pub fn new() -> Desk {
        Desk::of(&config())
    }

    pub fn of(cfg: &VenueConfig) -> Desk {
        Desk {
            rig: Rig::live(),
            orders: MonacoOrders::new(cfg).unwrap(),
            specs: common::specs(),
            caps: caps(),
        }
    }

    /// `cmd` as request `rpc`: the effect it asked for, or why it was not sent.
    pub fn try_send(&mut self, rpc: u64, cmd: &VenueCommand) -> Result<Effect, NotSentReason> {
        self.send_at(rpc, cmd, &self.rig.ctx())
    }

    fn send_at(
        &mut self,
        rpc: u64,
        cmd: &VenueCommand,
        ctx: &EncodeCtx,
    ) -> Result<Effect, NotSentReason> {
        let Desk {
            rig, orders, specs, ..
        } = self;
        let session = rig.cycle.session(ctx.wall).expect("a live session");
        let mut fx = Effects::new();
        let sent = orders.encode(
            session,
            cmd,
            RpcId(rpc),
            specs,
            ctx,
            &mut PathStamps::off(),
            &mut fx,
        );
        let carried = fx.carry_request(RpcId(rpc), cmd.traffic_class());
        let mut effects: Vec<Effect> = fx.take();
        match sent {
            Ok(receipt) => {
                assert_eq!(receipt, fbc_core::EncodeReceipt::new(), "no nonce is used");
                assert!(carried, "the one effect carries the request");
                assert_eq!(effects.len(), 1);
                Ok(effects.remove(0))
            }
            Err(why) => {
                assert!(effects.is_empty(), "{why:?} and still sent {effects:?}");
                Err(why)
            }
        }
    }

    /// `cmd` sent as request `rpc`: its tag and its request.
    pub fn send(&mut self, rpc: u64, cmd: &VenueCommand) -> (HttpTag, HttpRequest) {
        match self.try_send(rpc, cmd) {
            Ok(Effect::Http { tag, req, .. }) => (tag, req),
            other => panic!("{cmd:?}: {other:?}"),
        }
    }

    /// What the answer to `tag` did.
    pub fn take(&mut self, tag: HttpTag, resp: Result<HttpResponse<'_>, HttpFailure>) -> Read {
        let Desk {
            orders,
            specs,
            caps,
            ..
        } = self;
        let mut sink = Sink::default();
        let mut fx = Effects::new();
        let refused = dispatch(caps, OWN, |scope| {
            orders.on_http(tag, resp, scope, specs, &mut sink, &mut fx)
        });
        let (metas, events) = sink.0.into_iter().unzip();
        Read {
            metas,
            events,
            effects: fx.take(),
            refused,
        }
    }

    /// `cmd` sent as request `rpc` and answered.
    pub fn ask(&mut self, rpc: u64, cmd: &VenueCommand, status: u16, body: &str) -> Read {
        let (tag, _) = self.send(rpc, cmd);
        self.take(tag, answer(status, body.as_bytes()))
    }
}

/// An answer with no headers.
pub fn answer(status: u16, body: &[u8]) -> Result<HttpResponse<'_>, HttpFailure> {
    Ok(HttpResponse {
        status,
        headers: &[],
        body,
    })
}
