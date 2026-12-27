use std::time::Duration;

use fbc_core::{
    AckModel, CancelOnDisconnect, Channel, ClientIdFormat, DeadManScope, NonceScope, OrderCaps,
    OrderKindTag, OrderingKey, SnapshotReads, SnapshotSource, Support, TagSet, TifTag,
};

fn main() {
    // Order capabilities that do not say whether the venue's codec serves a resync asked
    // mid-epoch do not compile: the session asks one only of a codec that meets
    // `ExecCodec::resync`'s contract for it, and refuses it before any codec call otherwise
    // (decision 0171 item 2).
    let _ = OrderCaps {
        kinds: TagSet::of(&[OrderKindTag::Limit]),
        tifs: TagSet::of(&[TifTag::Gtc]),
        channels: TagSet::of(&[Channel::Public]),
        post_only: true,
        reduce_only: true,
        flag_conflicts: Vec::new(),
        amend: None,
        cancel_refs: TagSet::none(),
        query_refs: TagSet::none(),
        cancel_before_ack: false,
        cancel_is_signed: false,
        batch_place: None,
        batch_cancel: None,
        cancel_all_account: Support::Unsupported,
        cancel_all_instrument: Support::Unsupported,
        cancel_on_disconnect: CancelOnDisconnect::DeadMan {
            scope: DeadManScope::Instrument,
            min_ttl: Duration::from_secs(5),
            max_ttl: Duration::from_secs(10),
        },
        ack: AckModel::SinglePhase,
        client_id: ClientIdFormat::Uuid,
        cid_echoed_on_events: true,
        nonce_scope: NonceScope::None,
        ordering_key: OrderingKey::VenueSeq,
        snapshot_source: SnapshotSource::Trustworthy,
        snapshot_reads: SnapshotReads::OneInstant,
        snapshot_lag_bound: Duration::ZERO,
        events_echo_flags: true,
        sign_cost_hint_us: 0,
    };
}
