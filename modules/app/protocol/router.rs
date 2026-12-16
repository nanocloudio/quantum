//! router — per-connection protocol classification.
//!
//! Classifies each new client connection from its first byte and pins the
//! verdict for the connection's lifetime. One byte is enough, and a first
//! segment may hold no more: a CONNECT's type and flags are 0x10, AMQP's
//! header starts `A`, and a Kafka request starts with the high byte of a
//! length under 16 MiB. The codec validates the rest. A connection that
//! starts with anything else speaks no protocol the broker does, and the
//! caller closes it.
//!
//! ## Per-step bound
//!
//! `route` classifies ONE record per call and never blocks; the
//! composite's dispatch table owns the per-step record budget.

use super::wire;

/// Connection-classification slots. Must stay at or above
/// `peer_router`'s `MAX_CONNS` and the per-protocol connection tables
/// this router feeds, or it becomes the silent ceiling on concurrent
/// clients. Bounded above by `u16::MAX` because `slot_by_conn`
/// stores `slot + 1` as a `u16`.
const MAX_CONNS: usize = 16384;
/// Every value a [`wire::ConnId`] can take, so `slot_by_conn` needs no
/// bounds check on the id itself.
const CONN_ID_SPACE: usize = 1 << 16;
/// Sized to the wire-channel per-message cap
/// (`fluxor-abi::CHANNEL_BUFFER_SIZE`), because this ONE buffer serves
/// both directions and the two have different largest messages.
///
/// Undersizing it is not a soft cap: `channel_read_msg` DISCARDS
/// oversize envelopes wholesale, and the loss is silent at both ends —
/// inbound, a TCP segment larger than the buffer takes a whole
/// pipelined produce burst with it; outbound, the same buffer drains
/// `responses_in`, where `session_processor` builds Fetch responses up
/// to its `budget_end` of 7600 bytes, and a discarded response leaves
/// the consumer to time out with nothing to show for it.
///
/// Sizing it to either direction's traffic is therefore a guess that
/// silently costs data when it is wrong. Sizing it to the channel's own
/// ceiling is not a guess: a message that can arrive cannot be too
/// large to read.
pub const READ_BUF: usize = 8192;

pub const PROTO_UNKNOWN: u8 = 0;
pub const PROTO_MQTT: u8 = 1;
pub const PROTO_KAFKA: u8 = 2;
pub const PROTO_AMQP: u8 = 3;
pub const PROTO_UNSUPPORTED: u8 = 0xFF;

#[repr(C)]
#[derive(Clone, Copy)]
struct ConnState {
    protocol: u8,
    active: u8,
}

impl ConnState {
    const fn zero() -> Self {
        Self {
            protocol: PROTO_UNKNOWN,
            active: 0,
        }
    }
}

#[repr(C)]
pub struct Router {
    conns: [ConnState; MAX_CONNS],
    /// Direct index from conn id to its `conns` slot: `0` = no slot,
    /// otherwise `slot + 1`. Maintained on create and close so a
    /// record's lookup is one load rather than a scan of `MAX_CONNS`.
    slot_by_conn: [u16; CONN_ID_SPACE],

    classified_mqtt: u32,
    classified_kafka: u32,
    classified_amqp: u32,
    unclassified: u32,
    /// Connections turned away because every slot was taken. Steady state
    /// 0; anything else means `MAX_CONNS` is the ceiling.
    table_full: u32,
}

impl Router {
    /// Release `conn_id`'s slot, returning the protocol it was pinned to.
    fn release(&mut self, conn_id: wire::ConnId) -> u8 {
        let hit = self.slot_by_conn[conn_id as usize];
        if hit == 0 {
            return PROTO_UNKNOWN;
        }
        let i = (hit - 1) as usize;
        let proto = self.conns[i].protocol;
        self.conns[i] = ConnState::zero();
        self.slot_by_conn[conn_id as usize] = 0;
        proto
    }
}

/// The protocol whose connections start with `first`.
fn classify(first: u8) -> u8 {
    match first {
        0x10 => PROTO_MQTT,
        b'A' => PROTO_AMQP,
        0x00 => PROTO_KAFKA,
        _ => PROTO_UNSUPPORTED,
    }
}

/// Component defaults. Channel handles are assigned by the
/// composite after this returns.
pub fn init(s: &mut Router) {
    for i in 0..MAX_CONNS {
        s.conns[i] = ConnState::zero();
    }
    s.slot_by_conn = [0; CONN_ID_SPACE];
    s.table_full = 0;
}

/// Name the protocol that owns a client record, classifying its connection
/// when this is the first one.
///
/// `MSG_CONN_CLOSED` returns the protocol the connection had been pinned
/// to (and releases the slot) so the dispatch table can forward the close
/// to that codec. [`PROTO_UNSUPPORTED`] is a connection the caller closes.
pub fn route(s: &mut Router, conn_id: wire::ConnId, mtype: u8, data: &[u8]) -> u8 {
    if mtype == wire::MSG_CONN_CLOSED {
        return s.release(conn_id);
    }
    let Some(&first) = data.first() else {
        return PROTO_UNKNOWN;
    };
    if let Some(i) = usize::from(s.slot_by_conn[usize::from(conn_id)]).checked_sub(1) {
        return s.conns[i].protocol;
    }
    let Some(i) = s.conns.iter().position(|c| c.active == 0) else {
        s.table_full = s.table_full.wrapping_add(1);
        return PROTO_UNSUPPORTED;
    };
    let protocol = classify(first);
    s.conns[i] = ConnState {
        protocol,
        active: 1,
    };
    s.slot_by_conn[usize::from(conn_id)] = (i as u16) + 1;
    let seen = match protocol {
        PROTO_MQTT => &mut s.classified_mqtt,
        PROTO_KAFKA => &mut s.classified_kafka,
        PROTO_AMQP => &mut s.classified_amqp,
        _ => &mut s.unclassified,
    };
    *seen = seen.wrapping_add(1);
    protocol
}

/// What this component reports on the telemetry ring. The manifest lists
/// these names, in this order.
pub fn samples(s: &Router) -> [super::ring_metrics::Sample; 5] {
    use super::ring_metrics;
    [
        ring_metrics::counter("classified_mqtt", i64::from(s.classified_mqtt)),
        ring_metrics::counter("classified_kafka", i64::from(s.classified_kafka)),
        ring_metrics::counter("classified_amqp", i64::from(s.classified_amqp)),
        ring_metrics::counter("unclassified", i64::from(s.unclassified)),
        ring_metrics::counter("connection_table_full", i64::from(s.table_full)),
    ]
}
