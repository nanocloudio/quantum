//! Protocol — client protocol classification, wire codecs and response
//! multiplexing.
//!
//! One graph module composed of up to four components (standards
//! `fluxor-modules.md` §8):
//!
//!   - [`router`] — per-connection protocol classification from the
//!     first bytes, pinned for the connection's lifetime.
//!   - [`mqtt`]   — MQTT 3.1 / 3.1.1 / 5.0 codec.
//!   - [`kafka`]  — Kafka binary-protocol codec.
//!   - [`amqp`]   — AMQP 0-9-1 codec.
//!
//! HTTP is deliberately absent: the diagnostic/admin surface is wave's
//! `http` module (`app` variant) on its own listener, feeding
//! `operations` — a graph-composition decision, not a codec here. A
//! graph with no admin/debug surface carries no HTTP at all.
//!
//! Unlike this project's other composites, these components genuinely
//! interact: the router names the protocol that owns each inbound record
//! and the dispatch table hands the record to that codec's `on_frame` —
//! one message-shaped call, so a client's first byte reaches its codec
//! in the same step rather than a tick later.
//!
//! Response multiplexing is structural rather than a component: every
//! codec encodes onto the same `frames_out` handle.
//!
//! ## Variants
//!
//!   - `full` (default) — every codec; ALPN/first-byte classification
//!     picks between them per connection.
//!   - `mqtt` / `kafka` / `amqp` — a single codec. The router still
//!     classifies (so a mismatched client is closed rather than
//!     misparsed), but the other codecs are compiled out along with
//!     their state and their share of the module arena.
//!
//! The MQTT-over-QUIC graph uses the `mqtt` variant behind the standalone
//! `mqtt_quic_adapter`, which bridges the QUIC transport to the same
//! `raw_in` / `frames_out` framing the TCP path uses.
//!
//! ## Dispatch table
//!
//! One drain of `raw_in` per step, at most [`RX_BUDGET`] records:
//!
//!   1. `router::route` — classify the record's connection. The verdict
//!      is the protocol that owns it; MSG_CONN_CLOSED returns the
//!      protocol the connection had been pinned to so the close reaches
//!      that codec. A connection that speaks nothing this variant carries
//!      is closed.
//!   2. Hand the record to the owning codec's `on_frame`.
//!   3. One drain of the shared `responses_in` bus — each record is
//!      dispatched to its codec on the session proto tag, and encoded
//!      onto `frames_out`.
//!   4. Metrics on the kernel's telemetry ring, while something reads it.
//!
//! Step effects are reported per component at their original sites; the
//! module step itself always returns 0.

#![no_std]

use core::ffi::c_void;

use abi::SyscallTable;
use fluxor_abi as abi;

use fluxor_rt::*;

#[path = "../../../target/fluxor/clustor-common/ring_metrics.rs"]
pub mod ring_metrics;
#[path = "../../common/wire.rs"]
pub mod wire;

/// What a Metadata response says about the cluster — which brokers
/// exist and who leads a partition. Shared with the host test bed so
/// the decision has one definition and can be tested without a broker.
#[cfg(feature = "kafka")]
#[path = "../../common/cores/kafka_metadata_core.rs"]
pub mod kafka_metadata;

/// The order a Kafka connection's responses leave in: its requests' —
/// what the protocol requires, whichever component answers each.
#[cfg(feature = "kafka")]
#[path = "../../common/cores/kafka_order_core.rs"]
pub mod kafka_order;

/// The transport anchor is `quantum_mqtt_anchor`'s, mounted here so the
/// multi-protocol front door and the MQTT anchor are one implementation
/// (docs/architecture/mqtt_anchor.md).
#[path = "../quantum_mqtt_anchor/anchor.rs"]
pub mod anchor;
mod router;

#[cfg(feature = "amqp")]
mod amqp;
#[cfg(feature = "kafka")]
pub mod kafka;
#[cfg(feature = "mqtt")]
pub mod mqtt;

#[cfg(feature = "amqp")]
use router::PROTO_AMQP;
#[cfg(feature = "kafka")]
use router::PROTO_KAFKA;
#[cfg(feature = "mqtt")]
use router::PROTO_MQTT;

// The cluster's addresses, each named once as `host[:port]` — the same
// core the broker's own connectors take their peer from.
#[path = "../../common/authority.rs"]
pub mod authority;
use authority::{Authority, PORT_QUANTUM_BROKER};

/// Peers this module can be told about. Three is what the parameter
/// space allocates (`peer0`..`peer2`); the Kafka codec's own table is at
/// least this wide, and a peer past it has no parameter to arrive on.
const ADVERTISED_PEERS: usize = 3;

fluxor_rt::define_params! {
    ModuleState;

    // Tags 1, 2 and 6 to 11 are retired; the next allocation is 28.
    //
    // This broker as Kafka Metadata advertises it: `host[:port]`, port
    // 9090 when it names none. It must be the address CLIENTS can reach
    // (the rig DUT's address, say), not the bind address, and it is one
    // value because it is one fact.
    19, advertised, str, 0
        => |s, d, len| {
            s.advertised.set(core::slice::from_raw_parts(d, len));
        };

    // Partition count advertised per topic (clamped to 1..=16 so a full
    // 8-topic Metadata response always fits the encode buffer). Each
    // `(topic, partition)` is its own routing key, its own log and its
    // own offset sequence, so the count is real placement and not just
    // client-side batching.
    3, partitions, u16, 1
        => |s, d, len| {
            #[cfg(feature = "kafka")]
            { s.kafka.partitions = p_u16(d, len, 0, 1).clamp(1, 16); }
        };

    // This node's id, mixed into the high bits of every producer id it
    // issues. Producer ids are otherwise a per-node counter starting at
    // 1, so two nodes hand out the SAME id — and idempotence state is
    // keyed by `(producer_id, partition)`, so two unrelated producers
    // would read each other's sequence numbers and be told their
    // batches are duplicates or out of order. Distinct ids per node are
    // the minimum for that keying to mean anything in a cluster.
    4, node_id, u16, 0
        => |s, d, len| {
            #[cfg(feature = "kafka")]
            { s.kafka.node_id = p_u16(d, len, 0, 0); }
        };

    // Cluster shape for Metadata. Without these a client is told the
    // cluster is ONE machine — this node — and cannot distribute load
    // however well the substrate partitions underneath.
    5, peer_count, u16, 1
        => |s, d, len| {
            #[cfg(feature = "kafka")]
            { s.kafka.peer_count = p_u16(d, len, 0, 1) as u8; }
        };
    // Each peer as Metadata advertises it: `host[:port]`, port 9090 when
    // it names none. A peer left unnamed falls back to this node's own
    // address, which is right only for a co-located peer — across
    // machines, advertising a wrong host sends the client somewhere that
    // does not serve the partition.
    20, peer0, str, 0
        => |s, d, len| { s.peers[0].set(core::slice::from_raw_parts(d, len)); };
    21, peer1, str, 0
        => |s, d, len| { s.peers[1].set(core::slice::from_raw_parts(d, len)); };
    22, peer2, str, 0
        => |s, d, len| { s.peers[2].set(core::slice::from_raw_parts(d, len)); };

    // ── Transport anchor (docs/architecture/session_continuity.md) ──
    //
    // Eight bytes naming this anchor on every session id it mints and
    // every MON_SESSION line it emits.
    12, anchor_id, str, 0
        => |s, d, len| { anchor::set_anchor_id(&mut s.anchor, core::slice::from_raw_parts(d, len)); };
    // Swap every attached session to the other worker every N
    // forwarded envelopes (0 = never). The gates' trigger; a
    // deployment drives swaps from its control plane.
    13, handoff_after_records, u32, 0
        => |s, d, len| { s.anchor.handoff_after_records = p_u32(d, len, 0, 0); };
    // The swap window: the deadline every DRAIN carries and the time a
    // handoff may take before it is refused. Must sit below the
    // shortest client keep-alive the deployment admits.
    14, session_drain_ms, u32, 500
        => |s, d, len| { s.anchor.session_drain_ms = p_u32(d, len, 0, 500).max(1); };
    // The rebinding hold: bytes of decoded envelopes held while an
    // attachment is not live, and what an overflow does — 0 closes the
    // connection (a publish we cannot hold is one the client must
    // resend), 1 drops the envelope and counts it.
    15, hold_bytes, u32, 65536
        => |s, d, len| {
            s.anchor.hold_bytes = p_u32(d, len, 0, 65536).min(anchor::HOLD_MAX as u32);
        };
    16, hold_overflow, u8, 0
        => |s, d, len| { s.anchor.hold_overflow = p_u8(d, len, 0, 0); };
    // Worker new connections attach to (0 or 1).
    17, default_worker, u8, 0
        => |s, d, len| { s.anchor.default_worker = p_u8(d, len, 0, 0) & 1; };
    // Swaps the record trigger may start (0 = unlimited).
    18, handoff_max_swaps, u32, 0
        => |s, d, len| { s.anchor.handoff_max_swaps = p_u32(d, len, 0, 0); };
    // Route policy: 1 admits liveness-only mode — while no worker is
    // authoritative the anchor answers a PINGREQ itself (and never
    // PUBLISH, SUBSCRIBE, UNSUBSCRIBE or AUTH). 0 owes the PINGRESP
    // until a worker is.
    23, liveness_only, u8, 0
        => |s, d, len| { s.anchor.liveness_only = p_u8(d, len, 0, 0); };
    // Hold fill, in percent, at which raw bytes stop being read (0 =
    // never): the stream contract's only backpressure, so the client's
    // TCP window closes before the hold can overflow.
    24, hold_high_water_pct, u8, 75
        => |s, d, len| { s.anchor.hold_high_water_pct = p_u8(d, len, 0, 75).min(100); };
    // Worker liveness and loss recovery, as on `quantum_mqtt_anchor`
    // (docs/architecture/mqtt_anchor.md, "Worker loss").
    25, worker_probe_ms, u32, 0
        => |s, d, len| { s.anchor.worker_probe_ms = p_u32(d, len, 0, 0); };
    26, worker_loss_ms, u32, 0
        => |s, d, len| { s.anchor.worker_loss_ms = p_u32(d, len, 0, 0); };
    27, replay_bytes, u32, 0
        => |s, d, len| {
            s.anchor.replay_bytes = p_u32(d, len, 0, 0).min(anchor::REPLAY_MAX as u32);
        };
}

/// Records drained from `raw_in` per step. Sized to stay ahead of a full
/// peer_router ingest burst so classification never becomes the
/// pipeline's rate limiter.
const RX_BUDGET: usize = 64;

/// Records drained from `responses_in` per step.
const RESP_BUDGET: usize = 64;

/// Session-side protocol discriminator at `payload[2]` of a
/// MSG_SESSION_RESPONSE, right after the `u16 LE` conn id. Distinct
/// from the router's PROTO_* vocabulary: these are the values
/// session_processor stamps (see its `emit_kafka_response` /
/// `emit_amqp_response`).
#[cfg(feature = "mqtt")]
const SESSION_PROTO_MQTT: u8 = 0;
#[cfg(feature = "kafka")]
const SESSION_PROTO_KAFKA: u8 = 1;
#[cfg(feature = "amqp")]
const SESSION_PROTO_AMQP: u8 = 2;

/// First position of each component's readings in the manifest's `metrics`
/// list.
const RING_ROUTER: usize = 0;
const RING_ANCHOR: usize = 5;
#[cfg(feature = "mqtt")]
const RING_MQTT: usize = 11;
#[cfg(feature = "kafka")]
const RING_KAFKA: usize = 17;
#[cfg(feature = "amqp")]
const RING_AMQP: usize = 23;

#[repr(C)]
struct ModuleState {
    syscalls: *const SyscallTable,
    in_raw: i32,
    in_responses: i32,
    out_frames: i32,
    ring: ring_metrics::RingClock,

    /// This broker as Metadata advertises it, and each peer the same
    /// way: one `host[:port]` each, parsed at construction and handed to
    /// the Kafka codec as the host and port it encodes.
    advertised: Authority,
    peers: [Authority; ADVERTISED_PEERS],

    router: router::Router,
    /// Transport-anchor role (`anchor.rs`).
    anchor: anchor::Anchor,
    #[cfg(feature = "mqtt")]
    mqtt: mqtt::Mqtt,
    #[cfg(feature = "kafka")]
    kafka: kafka::Kafka,
    #[cfg(feature = "amqp")]
    amqp: amqp::Amqp,

    /// Module-owned read buffer. Each record is read once here and
    /// dispatched to the owning codec as a borrowed payload.
    buf: [u8; router::READ_BUF],
    /// A session response its codec could not write (the frame edge
    /// refused it), kept whole and offered again ahead of the next
    /// drain. Length 0 = none. Responses are consumed from the channel
    /// before a codec sees them, so this is what keeps a refusal from
    /// becoming a lost PUBACK.
    resp_held_len: u16,
    /// Worker slot the held response came from.
    resp_held_w: u8,
    /// The held response is a coordinator answer (`MSG_COORD_RESPONSE`):
    /// relayed, but counted in no delivery cursor.
    resp_held_coord: bool,
    /// A closed connection whose session has not been told: the proposal
    /// edge had no room (`tell_closed`).
    #[cfg(any(feature = "kafka", feature = "amqp"))]
    owed_close: Option<wire::ConnId>,
    resp_held: [u8; router::READ_BUF],
    /// Per-second accounting for the `[proto] hb` line: raw records
    /// taken off `raw_in` and responses taken off `responses_in` since
    /// the line last went out.
    hb_raw: u32,
    hb_resp: u32,
    last_hb_ms: u64,
}

/// Write `v` in decimal at `out[pos..]`; returns the new position.
fn fmt_u32(out: &mut [u8], mut pos: usize, mut v: u32) -> usize {
    let mut digits = [0u8; 10];
    let mut n = 0usize;
    loop {
        digits[n] = b'0' + (v % 10) as u8;
        n += 1;
        v /= 10;
        if v == 0 {
            break;
        }
    }
    while n > 0 && pos < out.len() {
        n -= 1;
        out[pos] = digits[n];
        pos += 1;
    }
    pos
}

/// Hand the response in `s.buf[..n]` to the codec its proto tag names.
/// `false` means the codec could not write its frame and the response
/// must be offered again unchanged.
///
/// # Safety
///
/// `sys` must point at a live kernel syscall table.
unsafe fn dispatch_response(s: &mut ModuleState, sys: &SyscallTable, n: usize) -> bool {
    match s.buf[2] {
        #[cfg(feature = "mqtt")]
        SESSION_PROTO_MQTT => mqtt::on_response(&mut s.mqtt, sys, &s.buf[..n]),
        #[cfg(feature = "kafka")]
        SESSION_PROTO_KAFKA => kafka::on_response(&mut s.kafka, sys, &s.buf[..n]),
        #[cfg(feature = "amqp")]
        SESSION_PROTO_AMQP => {
            amqp::on_response(&mut s.amqp, sys, &s.buf[..n]);
            true
        }
        _ => true,
    }
}

fluxor_rt::module_facts! {
    state: ModuleState,
    records: [out 1 FRAMES_OUT_MAX_RECORD = abi::CHANNEL_BUFFER_SIZE],
}

/// Connection `conn`, which spoke Kafka or AMQP, closed: tell the session
/// module, which drops the group memberships and consumers it keeps by
/// connection id. An anchor that binds connections to workers has told them
/// already (`anchor::conn_closed`). `false` when the proposal edge had no
/// room: it is owed, and no raw record is taken until it is told, since the
/// next client on this id must not inherit what the last one left.
///
/// # Safety
/// `sys` must point at a live kernel syscall table.
#[cfg(any(feature = "kafka", feature = "amqp"))]
unsafe fn tell_closed(s: &mut ModuleState, sys: &SyscallTable, conn: wire::ConnId) -> bool {
    let edge = s.anchor.prop_out[0];
    let told = anchor::enabled(&s.anchor)
        || edge < 0
        || wire::channel_write_msg(sys, edge, wire::MSG_CONN_CLOSED, &conn.to_le_bytes()) > 0;
    s.owed_close = if told { None } else { Some(conn) };
    told
}

/// Adopt the advertised addresses into the tables the Kafka codec
/// encodes from. `false` when one was given and is not `host[:port]` —
/// a broker that advertises an address nobody can parse sends every
/// client somewhere that does not answer.
///
/// # Safety
/// `s` is this module's state.
unsafe fn adopt_addresses(s: &mut ModuleState) -> bool {
    if s.advertised.offered() && !s.advertised.adopt(PORT_QUANTUM_BROKER) {
        return false;
    }
    let mut i = 0;
    while i < ADVERTISED_PEERS {
        if s.peers[i].offered() && !s.peers[i].adopt(PORT_QUANTUM_BROKER) {
            return false;
        }
        i += 1;
    }
    #[cfg(feature = "kafka")]
    {
        if s.advertised.is_set() {
            let host = s.advertised.host();
            kafka::set_advertised_host(&mut s.kafka, host);
            s.kafka.advertised_port = s.advertised.port();
        }
        let mut i = 0;
        while i < ADVERTISED_PEERS {
            if s.peers[i].is_set() {
                let host = s.peers[i].host();
                kafka::set_peer_host(&mut s.kafka, i, host);
                s.kafka.peer_ports[i] = s.peers[i].port();
            }
            i += 1;
        }
    }
    true
}

/// PIC module ABI entry: construct module state in `state` (kernel-allocated
/// from the manifest-declared `state_size`).
///
/// # Safety
/// `state` / `params` / `syscalls` are kernel-owned buffers passed across the
/// module ABI. The kernel guarantees `state` is at least `state_size` bytes,
/// `params` is at least `params_len` bytes, and `state` is zero-initialised.
#[no_mangle]
#[link_section = ".text.module_new"]
pub unsafe extern "C" fn module_new(
    in_chan: i32,
    out_chan: i32,
    _ctrl_chan: i32,
    _params: *const u8,
    _params_len: usize,
    state: *mut u8,
    state_size: usize,
    syscalls: *const c_void,
) -> i32 {
    // SAFETY: per the module ABI (`fluxor_abi`),
    // the kernel passes a valid, exclusively-borrowed `state` of at least
    // `MODULE_STATE_BYTES` bytes, and a `syscalls` table whose function
    // pointers reach live kernel routines. The dereferences and syscall
    // invocations below rely on those guarantees.
    unsafe {
        if syscalls.is_null() || state.is_null() {
            return -1;
        }
        if state_size < core::mem::size_of::<ModuleState>() {
            return -2;
        }
        let s = &mut *(state as *mut ModuleState);
        let sys = &*(syscalls as *const SyscallTable);
        s.syscalls = sys;
        s.in_raw = in_chan;
        s.ring = ring_metrics::RingClock::new();
        s.advertised = Authority::empty();
        s.peers = [Authority::empty(), Authority::empty(), Authority::empty()];

        // out[0] proposals_out, out[1] frames_out, out[2] metrics.
        // Every codec shares the proposal and frame handles; the
        // consumer demuxes by the PROTO_* tag each codec stamps,
        // exactly as it did across the separate edges.
        let out_frames = dev_channel_port(sys, 1, 1);
        s.out_frames = out_frames;
        s.in_responses = dev_channel_port(sys, 0, 1);
        s.resp_held_len = 0;
        s.hb_raw = 0;
        s.hb_resp = 0;
        s.last_hb_ms = 0;
        // Input 2: raft leader hints, so Metadata can name the real
        // leader instead of always naming this node.
        #[cfg(feature = "kafka")]
        {
            s.kafka.in_leader_state = dev_channel_port(sys, 0, 2);
        }

        router::init(&mut s.router);
        anchor::init(&mut s.anchor);
        s.anchor.prop_out[0] = out_chan;
        s.anchor.resp_in[0] = s.in_responses;
        s.anchor.out_frames = out_frames;
        // Continuity ports, declared last in the manifest.
        s.anchor.ctrl_in[0] = dev_channel_port(sys, 0, 3);
        s.anchor.ctrl_in[1] = dev_channel_port(sys, 0, 4);
        s.anchor.resp_in[1] = dev_channel_port(sys, 0, 5);
        s.anchor.ctrl_out[0] = dev_channel_port(sys, 1, 2);
        s.anchor.ctrl_out[1] = dev_channel_port(sys, 1, 3);
        s.anchor.prop_out[1] = dev_channel_port(sys, 1, 4);
        s.anchor.dir_in = dev_channel_port(sys, 0, 6);
        s.anchor.dir_out = dev_channel_port(sys, 1, 5);
        s.resp_held_w = 0;
        s.resp_held_coord = false;
        #[cfg(any(feature = "kafka", feature = "amqp"))]
        {
            s.owed_close = None;
        }
        let anchor_ptr: *mut anchor::Anchor = &mut s.anchor;

        #[cfg(feature = "mqtt")]
        {
            mqtt::init(&mut s.mqtt);
            s.mqtt.anchor = anchor_ptr;
            s.mqtt.out_frames = out_frames;
            dev_log(sys, 3, b"[mqtt] init".as_ptr(), 11);
        }
        #[cfg(feature = "kafka")]
        {
            kafka::init(&mut s.kafka);
            s.kafka.anchor = anchor_ptr;
            s.kafka.out_frames = out_frames;
            dev_log(sys, 3, b"[kfk] init".as_ptr(), 10);
        }
        #[cfg(feature = "amqp")]
        {
            amqp::init(&mut s.amqp);
            s.amqp.anchor = anchor_ptr;
            s.amqp.out_frames = out_frames;
            dev_log(sys, 3, b"[amqp] init".as_ptr(), 11);
        }

        set_defaults(s);
        if !_params.is_null() && _params_len >= 4 {
            parse_tlv(s, _params, _params_len);
        }
        if !adopt_addresses(s) {
            let m = b"[prot] refusing to construct: an advertised address is not host[:port]";
            dev_log(sys, 1, m.as_ptr(), m.len());
            return -22;
        }
        #[cfg(feature = "kafka")]
        kafka::finish_init(&mut s.kafka);

        dev_log(sys, 3, b"[prot] init".as_ptr(), 11);
        0
    }
}

/// PIC module ABI entry: run one scheduler step against this instance.
///
/// # Safety
/// `state` is the kernel-owned buffer a prior `module_new` initialised, and is
/// exclusively borrowed for the duration of the call.
#[no_mangle]
#[link_section = ".text.module_step"]
pub unsafe extern "C" fn module_step(state: *mut u8) -> StepReturn {
    // SAFETY: per the module ABI (`fluxor_abi`),
    // the kernel passes a valid, exclusively-borrowed `state` of at least
    // `MODULE_STATE_BYTES` bytes, and a `syscalls` table whose function
    // pointers reach live kernel routines. The dereferences and syscall
    // invocations below rely on those guarantees.
    unsafe {
        let s = &mut *(state as *mut ModuleState);
        let sys = &*s.syscalls;
        let now = dev_millis(sys);
        let mut worked = 0u32;

        // ── 1-2: classify each record, hand it to the owning codec ───
        if s.in_raw >= 0 {
            // Leader hints first, so a Metadata answer built this step
            // names the leader as of this step rather than the last.
            #[cfg(feature = "kafka")]
            kafka::drain_leader_state(&mut s.kafka, sys);

            // A packet the proposal edge refused goes first; no raw
            // bytes are taken while it is held (see `mqtt::flush_held`).
            #[cfg(feature = "mqtt")]
            let rx_open = mqtt::flush_held(&mut s.mqtt, sys);
            #[cfg(not(feature = "mqtt"))]
            let rx_open = true;
            // Kafka answers whose turn came, requests that waited for
            // room, and a raw record held for a connection that had none
            // (`kafka::step`): none is taken while it is held.
            #[cfg(feature = "kafka")]
            let rx_open = kafka::step(&mut s.kafka, sys) && rx_open;
            // A close the session has still to be told goes ahead of
            // whatever comes next on that connection id.
            #[cfg(any(feature = "kafka", feature = "amqp"))]
            let rx_open = s.owed_close.is_none_or(|conn| tell_closed(s, sys, conn)) && rx_open;
            // A hold at its high-water mark stops the read: not reading
            // is the backpressure (anchor::read_paused).
            let rx_open = rx_open && !anchor::read_paused(&mut s.anchor);
            let rx_budget = if rx_open { RX_BUDGET } else { 0 };
            for _ in 0..rx_budget {
                let poll = (sys.channel_poll)(s.in_raw, 0x01);
                if poll <= 0 || (poll as u32 & 0x01) == 0 {
                    break;
                }
                let (mtype, plen) = wire::channel_read_msg(sys, s.in_raw, &mut s.buf);
                let n = plen as usize;
                if n < 2 || n > s.buf.len() {
                    continue;
                }
                worked += 1;
                s.hb_raw = s.hb_raw.wrapping_add(1);
                let conn_id = u16::from_le_bytes([s.buf[0], s.buf[1]]);
                let proto = router::route(&mut s.router, conn_id, mtype, &s.buf[2..n]);
                if mtype == wire::MSG_CONN_CLOSED {
                    anchor::conn_closed(&mut s.anchor, sys, conn_id);
                }

                match proto {
                    #[cfg(feature = "mqtt")]
                    PROTO_MQTT => {
                        if mqtt::on_frame(&mut s.mqtt, sys, mtype, &s.buf[..n]) {
                            break;
                        }
                    }
                    #[cfg(feature = "kafka")]
                    PROTO_KAFKA => {
                        if kafka::on_frame(&mut s.kafka, sys, mtype, &s.buf[..n]) {
                            break;
                        }
                        if mtype == wire::MSG_CONN_CLOSED && !tell_closed(s, sys, conn_id) {
                            break;
                        }
                    }
                    #[cfg(feature = "amqp")]
                    PROTO_AMQP => {
                        amqp::on_frame(&mut s.amqp, sys, mtype, &s.buf[..n]);
                        if mtype == wire::MSG_CONN_CLOSED && !tell_closed(s, sys, conn_id) {
                            break;
                        }
                    }
                    // Nothing to route (an empty record).
                    router::PROTO_UNKNOWN => {}
                    // It speaks nothing this variant carries. A close the
                    // edge refuses is asked again by its next record.
                    _ if mtype != wire::MSG_CONN_CLOSED => {
                        let id = conn_id.to_le_bytes();
                        wire::channel_write_msg(
                            sys,
                            s.out_frames,
                            wire::MSG_CONN_CLOSE_REQUEST,
                            &id,
                        );
                    }
                    _ => {}
                }
            }
        }

        // ── 3: one drain of each worker's response bus, demuxed ──────
        //
        // Every codec shares this handle, so a per-codec drain would
        // CONSUME the other codecs' records. The demux lives here
        // instead: read once, dispatch on the session proto tag at
        // payload[2]. Both workers' buses are drained before their
        // control channels (session_continuity.md, "Delivery cursors":
        // what a worker emitted before DRAINED must be counted before
        // its export is read). A response held for room does not stop the
        // control channels: only an EXPORT_BEGIN waits for it.
        {
            // The held response goes first, and nothing else is drained
            // until its edge takes it.
            let mut resp_open = true;
            let held = s.resp_held_len as usize;
            if held > 0 {
                s.buf[..held].copy_from_slice(&s.resp_held[..held]);
                if dispatch_response(s, sys, held) {
                    let conn = u16::from_le_bytes([s.buf[0], s.buf[1]]);
                    let w = usize::from(s.resp_held_w);
                    if !s.resp_held_coord {
                        anchor::note_relayed(
                            &mut s.anchor,
                            w,
                            conn,
                            wire::ENVELOPE_HDR + held,
                            now,
                        );
                    }
                    s.resp_held_len = 0;
                } else {
                    resp_open = false;
                }
            }
            for w in 0..2 {
                let chan = s.anchor.resp_in[w];
                if chan < 0 || !resp_open {
                    continue;
                }
                for _ in 0..RESP_BUDGET {
                    let poll = (sys.channel_poll)(chan, 0x01);
                    if poll <= 0 || (poll as u32 & 0x01) == 0 {
                        break;
                    }
                    let (mtype, plen) = wire::channel_read_msg(sys, chan, &mut s.buf);
                    let n = plen as usize;
                    let coord = mtype == wire::MSG_COORD_RESPONSE;
                    if !(coord || mtype == wire::MSG_SESSION_RESPONSE) || n < 3 || n > s.buf.len() {
                        continue;
                    }
                    worked += 1;
                    s.hb_resp = s.hb_resp.wrapping_add(1);
                    let conn = u16::from_le_bytes([s.buf[0], s.buf[1]]);
                    // Only the worker the connection is bound to may emit
                    // for it, and only the coordinator answers a
                    // coordinator call; a stale emitter is fenced here.
                    let admitted = if coord {
                        anchor::coord_admitted(&mut s.anchor, w)
                    } else {
                        anchor::response_admitted(&mut s.anchor, w, conn)
                    };
                    if !admitted {
                        continue;
                    }
                    if dispatch_response(s, sys, n) {
                        // A coordinator answer is in no session's cursor.
                        if !coord {
                            anchor::note_relayed(
                                &mut s.anchor,
                                w,
                                conn,
                                wire::ENVELOPE_HDR + n,
                                now,
                            );
                        }
                    } else {
                        s.resp_held[..n].copy_from_slice(&s.buf[..n]);
                        s.resp_held_len = n as u16;
                        s.resp_held_w = w as u8;
                        s.resp_held_coord = coord;
                        resp_open = false;
                        break;
                    }
                }
            }
        }

        // ── 3b: SessionCtrlV1 from each worker, then the anchor's own
        // step (handshake, deadlines, hold release, swap trigger).
        for w in 0..2 {
            let held = (s.resp_held_len != 0).then(|| (usize::from(s.resp_held_w), &[][..]));
            worked += anchor::handle_ctrl(&mut s.anchor, sys, w, held, now);
        }
        worked += anchor::handle_dir(&mut s.anchor, sys);
        anchor::step(&mut s.anchor, sys, now);

        // One accounting line per second: records in, packets decoded
        // and written to the session, packets held, responses in,
        // frames out, frames refused. Cumulative where the counter is
        // cumulative (`dec`, `held`, `enc`, `refused`). The anchor's own
        // `[anchor] hb` line follows it.
        if now.wrapping_sub(s.last_hb_ms) >= 1000 {
            s.last_hb_ms = now;
            #[cfg(feature = "mqtt")]
            let (dec, held, enc, refused) = mqtt::hb_counters(&s.mqtt);
            #[cfg(not(feature = "mqtt"))]
            let (dec, held, enc, refused) = (0u32, 0u32, 0u32, 0u32);
            let mut line = [0u8; 128];
            let mut pos = 0usize;
            for (label, v) in [
                (&b"[proto] hb raw="[..], s.hb_raw),
                (&b" dec="[..], dec),
                (&b" held="[..], held),
                (&b" resp="[..], s.hb_resp),
                (&b" enc="[..], enc),
                (&b" refused="[..], refused),
            ] {
                for &b in label {
                    line[pos] = b;
                    pos += 1;
                }
                pos = fmt_u32(&mut line, pos, v);
            }
            dev_log(sys, 3, line.as_ptr(), pos);
            anchor::log_hb(&s.anchor, sys);
            s.hb_raw = 0;
            s.hb_resp = 0;
        }

        // ── 4: telemetry ring ────────────────────────────────────────
        // A codec left out of the build leaves its positions silent; the
        // others keep theirs.
        if let Some(report) = s.ring.due(sys, now, 1) {
            let node = ring_metrics::NODE;
            report.run(sys, RING_ROUTER, node, &router::samples(&s.router));
            report.run(sys, RING_ANCHOR, node, &anchor::samples(&s.anchor));
            #[cfg(feature = "mqtt")]
            report.run(sys, RING_MQTT, node, &mqtt::samples(&s.mqtt));
            #[cfg(feature = "kafka")]
            report.run(sys, RING_KAFKA, node, &kafka::samples(&s.kafka));
            #[cfg(feature = "amqp")]
            report.run(sys, RING_AMQP, node, &amqp::samples(&s.amqp));
        }

        // Returning Burst re-runs the domain's exec rotation within the same
        // tick (up to the kernel's pass cap), so a record that arrives here
        // reaches its consumer in this tick instead of the next. We burst only
        // when a record was actually consumed: an idle graph reports no burst
        // and the tick costs exactly one pass.
        if worked > 0 {
            StepReturn::Burst
        } else {
            StepReturn::Continue
        }
    }
}
