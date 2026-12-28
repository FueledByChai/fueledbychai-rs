//! Driving a [`GrvtOrders`] as the order-entry codec will (FBC-llua): the synthetic signer of
//! `fixtures/grvt/signing/`, the fixture markets' specs, the client ids the fixtures of
//! `fixtures/grvt/exec/` name, and a sink that keeps what an answer pushes. Shared by
//! `tests/exec_encode.rs` and `tests/exec_replies.rs`.

#![allow(dead_code)]

use std::path::PathBuf;
use std::sync::OnceLock;
use std::time::Duration;

use fbc_core::{
    AccountKey, CancelOrder, Channel, CidMint, ClientOrderId, DeadManTimer, Effect, Effects,
    EncodeCtx, EncodeReceipt, ExecEvent, ExecSink, Lots, MonoNs, Namespace, NamespaceLease,
    NewOrder, NonceBlock, NotSentReason, OrderKind, OrderRef, PathStamps, QueryOrder, RpcId, Side,
    SpecTable, Ticks, Tif, VenueCaps, VenueCommand, VenueConfig, VenueFactory, VenueMeta,
    VenueOrderId, WallNs, dispatch, encode_cid,
};
use fbc_venue_grvt::Grvt;
use fbc_venue_grvt::exec::{self, GrvtOrders, KEY_ORDER_EXPIRY, KEY_RPC_TIMEOUT};
use fbc_venue_grvt::sign::{GrvtSigner, PRODUCTION_CHAIN_ID, SubAccountId};
use serde_json::Value;

use crate::common::{self, BTC, ETH, ETH_NAME, btc_px, btc_qty};
use crate::signing_vectors::header;

/// The namespace our client ids are minted in.
pub const OWN: Namespace = Namespace::new(7);
/// The order id the fixtures name, and another one.
pub const OID: &str = "0x0d0e00000000000000000000000000a1";
pub const OTHER: &str = "0x0d0e00000000000000000000000000a2";
/// The account the fixtures name.
pub const SUB_ACCOUNT: &str = "1234567890123456";
/// When each command is encoded, and the nonce its context reserves.
pub const START: i64 = 1_790_000_000_123_456_789;
pub const NONCE: u64 = 305_419_896;
/// [`config`]'s timeout.
pub const TIMEOUT: Duration = Duration::from_millis(5_000);

/// The market data's configuration and the two order settings.
pub fn config() -> VenueConfig {
    let mut cfg = common::config();
    cfg.insert(KEY_ORDER_EXPIRY, "3600000ms");
    cfg.insert(KEY_RPC_TIMEOUT, "5000ms");
    cfg
}

/// GRVT's capabilities with order entry's beside them, as the factory declares them where it is on.
pub fn caps() -> VenueCaps {
    let mut caps = Grvt.caps(&common::config()).unwrap();
    caps.exec = Some(exec::caps());
    caps.exec_limits = Some(exec::limits());
    caps
}

/// The first client ids of [`OWN`] minted at [`START`], the first being the one the fixtures
/// name.
pub fn cid(n: usize) -> ClientOrderId {
    static MINTED: OnceLock<Vec<ClientOrderId>> = OnceLock::new();
    MINTED.get_or_init(|| {
        let dir = std::env::temp_dir().join(format!("fbc-grvt-orders-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let lease = NamespaceLease::acquire(&dir, AccountKey::new(3), OWN).unwrap();
        let mut mint = CidMint::new(lease, exec::caps().order.client_id, 0, 0, WallNs(START));
        let ids = (0..40).map(|_| mint.mint().unwrap()).collect();
        drop(mint);
        std::fs::remove_dir_all(&dir).unwrap();
        ids
    })[n]
}

pub fn vid(wire: &str) -> VenueOrderId {
    dispatch(&caps(), OWN, |scope| scope.venue_order_id(wire)).unwrap()
}

/// A post-only buy of 0.25 BTC at 62000.4, as `place_post_only.json` asks.
pub fn order() -> NewOrder {
    NewOrder {
        cid: cid(0),
        inst: BTC,
        side: Side::Buy,
        qty: btc_qty("0.25"),
        kind: OrderKind::Limit {
            px: btc_px("62000.4"),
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

pub fn cancel(target: OrderRef) -> VenueCommand {
    VenueCommand::Cancel(CancelOrder {
        target,
        inst: BTC,
        side: Side::Buy,
        placement_nonce: None,
    })
}

pub fn query(target: OrderRef) -> VenueCommand {
    VenueCommand::Query(QueryOrder {
        target,
        inst: BTC,
        placement_nonce: None,
    })
}

/// A sell of 0.3 ETH at 2800.05, immediate or cancel, under our second client id: every value of it
/// another than [`order`]'s.
pub fn sale() -> NewOrder {
    NewOrder {
        cid: cid(1),
        inst: ETH,
        side: Side::Sell,
        qty: Lots::new(30).unwrap(),
        kind: OrderKind::Limit { px: Ticks(56_001) },
        ..ioc()
    }
}

/// `answer`, a create's or a query's, as the one about [`sale`].
pub fn of_sale(answer: &Value) -> Value {
    let mut answer = answer.clone();
    let order = &mut answer["result"];
    let wire = encode_cid(&exec::caps().order.client_id, cid(1)).unwrap();
    order["metadata"]["client_order_id"] = wire.to_string().into();
    order["order_id"] = OTHER.into();
    let leg = &mut order["legs"][0];
    leg["instrument"] = ETH_NAME.into();
    leg["size"] = "0.30".into();
    leg["limit_price"] = "2800.05".into();
    leg["is_buying_asset"] = false.into();
    answer
}

/// Our order under the id the fixtures name, and by our id alone.
pub fn both() -> OrderRef {
    OrderRef::Both(cid(0), vid(OID))
}

pub fn ours() -> OrderRef {
    OrderRef::Client(cid(0))
}

pub fn dead_man(ms: u64) -> VenueCommand {
    VenueCommand::RefreshDeadMan {
        timer: DeadManTimer::Account,
        ttl: Duration::from_millis(ms),
    }
}

/// One command of each kind this venue takes, on the order the fixtures name.
pub fn each_command() -> [VenueCommand; 4] {
    [
        VenueCommand::Place(order()),
        cancel(both()),
        dead_man(30_000),
        query(both()),
    ]
}

/// `fixtures/grvt/exec/<path>`.
pub fn fixture(path: &str) -> String {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../../fixtures/grvt/exec")
        .join(path);
    std::fs::read_to_string(&path).unwrap_or_else(|e| panic!("{path:?}: {e}"))
}

/// The answer `replies/<name>.json`.
pub fn reply(name: &str) -> Value {
    serde_json::from_str(&fixture(&format!("replies/{name}.json"))).unwrap()
}

/// The same with some of its values changed.
pub fn changed(name: &str, change: impl FnOnce(&mut Value)) -> Value {
    let mut value = reply(name);
    change(&mut value);
    value
}

/// Every event an answer pushes, with what it states of time and sequence.
#[derive(Default)]
pub struct Sink(pub Vec<(VenueMeta, ExecEvent)>);

impl ExecSink for Sink {
    fn push(&mut self, meta: VenueMeta, ev: ExecEvent) {
        self.0.push((meta, ev));
    }
}

/// What an answer did: whether it was one to a request held, its events, and the effects it asked
/// for.
#[derive(Debug)]
pub struct Read {
    pub held: bool,
    pub metas: Vec<VenueMeta>,
    pub events: Vec<ExecEvent>,
    pub effects: Vec<Effect>,
}

pub fn signer() -> GrvtSigner {
    GrvtSigner::from_hex(&header("private_key"), PRODUCTION_CHAIN_ID).unwrap()
}

/// `secs` after [`START`], with one nonce reserved.
pub fn ctx(secs: i64) -> EncodeCtx {
    EncodeCtx {
        wall: WallNs(START + secs * 1_000_000_000),
        mono: MonoNs(secs as u64 * 1_000_000_000),
        nonces: NonceBlock::new(vec![NONCE]),
    }
}

/// The order requests and answers of one codec.
pub struct Desk {
    pub orders: GrvtOrders,
    pub specs: SpecTable,
    pub caps: VenueCaps,
}

impl Desk {
    pub fn new() -> Desk {
        Desk::of(&config())
    }

    pub fn of(cfg: &VenueConfig) -> Desk {
        let account = SubAccountId::parse(SUB_ACCOUNT).unwrap();
        Desk {
            orders: GrvtOrders::new(cfg, signer(), account).unwrap(),
            specs: common::specs(),
            caps: caps(),
        }
    }

    /// `cmd` as request `rpc` under `ctx`: the effect it asked for, or why it was not sent.
    pub fn try_at(
        &mut self,
        rpc: u64,
        cmd: &VenueCommand,
        ctx: &EncodeCtx,
    ) -> Result<(Effect, EncodeReceipt), NotSentReason> {
        let mut fx = Effects::new();
        let (rpc, mut off) = (RpcId(rpc), PathStamps::off());
        let sent = self
            .orders
            .encode(cmd, rpc, &self.specs, ctx, &mut off, &mut fx);
        let carried = fx.carry_request(rpc, cmd.traffic_class());
        let mut effects: Vec<Effect> = fx.take();
        match sent {
            Ok(receipt) => {
                assert!(carried, "the one effect carries the request");
                assert_eq!(effects.len(), 1);
                Ok((effects.remove(0), receipt))
            }
            Err(why) => {
                assert!(effects.is_empty(), "{why:?} and still sent {effects:?}");
                Err(why)
            }
        }
    }

    pub fn try_send(&mut self, rpc: u64, cmd: &VenueCommand) -> Result<Effect, NotSentReason> {
        self.try_at(rpc, cmd, &ctx(0)).map(|(effect, _)| effect)
    }

    /// `cmd` sent as request `rpc`: its frame.
    pub fn send(&mut self, rpc: u64, cmd: &VenueCommand) -> String {
        match self.try_send(rpc, cmd) {
            Ok(effect) => text(&effect),
            other => panic!("{cmd:?}: {other:?}"),
        }
    }

    /// What `frame` did.
    pub fn take(&mut self, frame: &str) -> Read {
        let Desk {
            orders,
            specs,
            caps,
        } = self;
        let mut sink = Sink::default();
        let mut fx = Effects::new();
        let held = dispatch(caps, OWN, |scope| {
            orders.on_answer(frame, scope, specs, &mut sink, &mut fx)
        });
        let (metas, events) = sink.0.into_iter().unzip();
        Read {
            held,
            metas,
            events,
            effects: fx.take(),
        }
    }

    /// `cmd` sent as request `rpc` and answered with `answer`, made to answer it.
    pub fn ask(&mut self, rpc: u64, cmd: &VenueCommand, answer: &Value) -> Read {
        self.send(rpc, cmd);
        self.take(&to(rpc, answer))
    }

    /// What the timeout of request `rpc` did.
    pub fn expire(&mut self, rpc: u64) -> Vec<ExecEvent> {
        let mut sink = Sink::default();
        self.orders.on_rpc_timeout(RpcId(rpc), &mut sink);
        sink.0.into_iter().map(|(_, ev)| ev).collect()
    }
}

/// `answer` as the one to request `rpc`.
pub fn to(rpc: u64, answer: &Value) -> String {
    let mut answer = answer.clone();
    answer["id"] = rpc.into();
    answer.to_string()
}

/// The frame an effect sends.
pub fn text(effect: &Effect) -> String {
    match effect {
        Effect::Send { frame, .. } => String::from_utf8(frame.bytes().to_vec()).unwrap(),
        other => panic!("not a frame: {other:?}"),
    }
}

/// `qty` of BTC in lots, zero included.
pub fn lots(qty: &str) -> Lots {
    btc_qty(qty)
}
