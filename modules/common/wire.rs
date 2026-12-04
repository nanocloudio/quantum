//! Wire format helpers for Quantum module channels.
//!
//! Reuses Clustor's 3-byte envelope format:
//!   [msg_type: u8] [len: u16 LE] [payload: len bytes]
//!
//! Quantum-specific message types occupy the 0x90-0xF0 range, leaving
//! 0x00-0x8F for Clustor substrate types (shared with clustor/modules/common/wire.rs).
//! The `MSG_CLIENT_*` connection types in that range are Clustor
//! `peer_router`'s, mirrored here.

// ── Clustor substrate types (duplicated for consistency) ────────────────────

pub const MSG_CLIENT_PROPOSAL: u8 = 0x10;
pub const MSG_CLIENT_RESPONSE: u8 = 0x11;
pub const MSG_ADMIN_COMMAND: u8 = 0x12;
pub const MSG_ADMIN_RESPONSE: u8 = 0x13;
pub const MSG_PROPOSAL_ASSIGNED: u8 = 0x14;
/// Client proposal carrying a proposer-chosen virtual-shard id, for
/// `partition_router`'s keyed placement path. Payload is
/// `[shard_id:u32 LE]` followed by exactly what an untagged or tagged
/// `MSG_CLIENT_PROPOSAL` would carry; the router strips the prefix and
/// forwards the remainder under [`MSG_CLIENT_PROPOSAL`], so `consensus`
/// never sees this type. Mirrors clustor's value.
pub const MSG_CLIENT_PROPOSAL_KEYED: u8 = 0x1C;

pub const MSG_WAL_ENTRY: u8 = 0x20;
pub const MSG_DURABILITY_PROOF: u8 = 0x22;
pub const MSG_COMMITTED_BATCH: u8 = 0x23;
/// Per-entry body stream from `consensus.committed_entries`.
/// Body: `[term:u64 LE][index:u64 LE][entry_body...]`. Quantum's
/// session_processor consumes this on `entries_in` to drive the
/// apply-side state machine (P0 of `docs/partitioning.md`).
pub const MSG_COMMITTED_ENTRY: u8 = 0x24;

/// Control-plane shard map: `[epoch:u64][count:u16]` then `count`
/// entries of `[shard:u32][prg:u16]`. Mirrors clustor's value; it names
/// the PRG that SERVES a shard, NOT a raft partition — PRG count comes
/// from the node count, partition count is a graph parameter, and the
/// two are separate namespaces.
pub const MSG_SHARD_MAP_UPDATE: u8 = 0x81;

/// Prefix on a `MSG_COMMITTED_ENTRY` body, as clustor's `consensus`
/// writes it: `[partition_id:u16 LE][term:u64 LE][index:u64 LE]`, then
/// the entry body.
///
/// The partition id is load-bearing. One engine hosts K raft groups
/// whose logs each number from 1 and all feed this one stream, so a
/// consumer keeping a single apply cursor sees partition 1's index 1
/// after partition 0's and drops it as a duplicate — or reads a
/// partition running ahead as a GAP and wipes its apply-derived state.
/// Measured at K=4 as only ~1/4 of topics delivering, the same ones
/// every run. Key any apply cursor on `(partition_id, index)`.
pub const COMMITTED_ENTRY_HDR: usize = 18;

/// Apply-pipeline reset notice (mirrors Clustor's value). Emitted by
/// the substrate when the apply index has rewound — snapshot install,
/// leader-driven log truncation, or any other event that invalidates
/// already-applied state. Body: `[term:u64 LE][index:u64 LE]`.
///
/// Every Quantum module that derives state from `MSG_COMMITTED_ENTRY`
/// must honour this signal by discarding state above the reset index;
/// see clustor's `docs/architecture/substrate_capability_surface.md`
/// for the contract and `docs/architecture/apply_path.md`
/// §Apply-pipeline reset for per-module policy.
pub const MSG_APPLY_PIPELINE_RESET: u8 = 0x2B;

pub const MSG_CP_PROOF: u8 = 0x30;
pub const MSG_CACHE_STATE: u8 = 0x31;

pub const MSG_THROTTLE_CREDITS: u8 = 0x40;
pub const MSG_THROTTLE_ENVELOPE: u8 = 0x41;
pub const MSG_LAG_SIGNAL: u8 = 0x42;

pub const MSG_METRICS: u8 = 0x70;
/// Raft leader hint from `consensus.leader_state`. Body:
/// `[leader_id:u8][term:u64 LE]`; `0xFF` means unknown. Mirrors
/// clustor's `MSG_LEADER_HINT` — the same id, because it is the same
/// frame crossing the graph.
/// WAL entry read-back, mirrored from clustor's `wire.rs` — the two
/// sides must agree byte for byte or a cold read decodes the wrong
/// entry. Request: `[request_id:u32][wal_index:u64]`. Reply:
/// `[request_id:u32][term:u64][index:u64][prev_term:u64][body...]`,
/// with an empty body meaning NOT FOUND.
/// Partitioned envelope: `[partition_id:u16 LE][msg_type:u8][len:u16 LE]`.
/// clustor's substrate writes replies on partitioned channels; this is
/// the matching read, mirrored from its `wire_channels.rs`. Reading a
/// partitioned frame with the plain 3-byte `channel_read_msg` silently
/// takes the low byte of `partition_id` as the message type — the frame
/// is not corrupt, it is simply never recognised, which presents as a
/// reply that never arrives.
pub const PARTITIONED_HDR: usize = 5;

/// `MSG_COMPACTION_FLOOR`: `[kpg_id:u16][floor_revision:u64]` on a
/// PARTITIONED channel. Tells `durability` the highest raft index it is
/// safe to snapshot — and therefore compact — at.
///
/// MUST equal clustor's `wire::MSG_COMPACTION_FLOOR`. It is restated
/// here because the repos share no crate, and a mismatch is SILENT:
/// `drain_retention_floors` compares the type and drops anything else,
/// so the frame arrives, is discarded, and compaction proceeds as if no
/// consumer had asked for retention. Verified against clustor's value
/// rather than chosen — an invented 0x2E cost a debugging round here.
pub const MSG_COMPACTION_FLOOR: u8 = 0xE1;

/// Write one partitioned envelope: `[partition_id:u16][msg_type:u8]
/// [len:u16]` then the payload, in ONE write so the frame cannot tear.
///
/// # Safety
/// Caller must supply a valid `&SyscallTable` per the module ABI.
pub unsafe fn channel_write_partitioned(
    sys: &crate::abi::SyscallTable,
    chan: i32,
    partition_id: u16,
    msg_type: u8,
    payload: &[u8],
) -> i32 {
    // One buffer, one write. Writing the header and payload separately
    // would let a full channel accept the header and refuse the body,
    // desyncing the reader for every frame after it.
    let mut frame = [0u8; PARTITIONED_HDR + 64];
    let total = PARTITIONED_HDR + payload.len();
    if total > frame.len() {
        return -1;
    }
    frame[0..2].copy_from_slice(&partition_id.to_le_bytes());
    frame[2] = msg_type;
    frame[3..5].copy_from_slice(&(payload.len() as u16).to_le_bytes());
    frame[PARTITIONED_HDR..total].copy_from_slice(payload);
    (sys.channel_write)(chan, frame.as_ptr(), total)
}

/// Read one partitioned envelope. Returns `(partition_id, msg_type,
/// payload_len)`; the payload is placed at `buf[0..payload_len]`.
///
/// # Safety
/// Caller must supply a valid `&SyscallTable` per the module ABI.
pub unsafe fn channel_read_partitioned(
    sys: &crate::abi::SyscallTable,
    chan: i32,
    buf: &mut [u8],
) -> (u16, u8, u16) {
    let mut hdr = [0u8; PARTITIONED_HDR];
    let n = (sys.channel_read)(chan, hdr.as_mut_ptr(), PARTITIONED_HDR);
    if n < PARTITIONED_HDR as i32 {
        return (0, 0, 0);
    }
    let partition_id = u16::from_le_bytes([hdr[0], hdr[1]]);
    let msg_type = hdr[2];
    let payload_len = u16::from_le_bytes([hdr[3], hdr[4]]);
    let plen = payload_len as usize;
    if plen == 0 {
        return (partition_id, msg_type, 0);
    }
    if plen > buf.len() {
        // Drain and discard, exactly as `channel_read_msg` does: a
        // partial read would desynchronise every later frame.
        let mut discard = [0u8; 256];
        let mut remaining = plen;
        while remaining > 0 {
            let chunk = remaining.min(256);
            let r = (sys.channel_read)(chan, discard.as_mut_ptr(), chunk);
            if r <= 0 {
                break;
            }
            remaining -= r as usize;
        }
        return (0, 0, 0);
    }
    let n2 = (sys.channel_read)(chan, buf.as_mut_ptr(), plen);
    if (n2 as usize) < plen {
        return (0, 0, 0);
    }
    (partition_id, msg_type, payload_len)
}

pub const MSG_WAL_ENTRY_REQUEST: u8 = 0x29;
pub const MSG_WAL_ENTRY_REPLY: u8 = 0x2A;
pub const WAL_ENTRY_REQUEST_LEN: usize = 12;
pub const WAL_ENTRY_REPLY_HDR: usize = 28;

#[inline]
pub fn encode_wal_entry_request(
    buf: &mut [u8; WAL_ENTRY_REQUEST_LEN],
    request_id: u32,
    wal_index: u64,
) {
    buf[0..4].copy_from_slice(&request_id.to_le_bytes());
    buf[4..12].copy_from_slice(&wal_index.to_le_bytes());
}

/// Returns `(request_id, term, index, prev_term)`, or `None` when the
/// buffer is too short to be a reply header.
#[inline]
pub fn decode_wal_entry_reply(buf: &[u8]) -> Option<(u32, u64, u64, u64)> {
    if buf.len() < WAL_ENTRY_REPLY_HDR {
        return None;
    }
    let request_id = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]);
    let mut u = [0u8; 8];
    u.copy_from_slice(&buf[4..12]);
    let term = u64::from_le_bytes(u);
    u.copy_from_slice(&buf[12..20]);
    let index = u64::from_le_bytes(u);
    u.copy_from_slice(&buf[20..28]);
    let prev_term = u64::from_le_bytes(u);
    Some((request_id, term, index, prev_term))
}

pub const MSG_LEADER_HINT: u8 = 0x09;

pub const MSG_PLACEMENT_UPDATE: u8 = 0x80;

// ── Quantum-specific message types ──────────────────────────────────────────

// Protocol transport
pub const MSG_PROTOCOL_MQTT: u8 = 0x90;
pub const MSG_PROTOCOL_KAFKA: u8 = 0x91;
pub const MSG_PROTOCOL_AMQP: u8 = 0x92;

// Codec-to-session. Every message on `codec_in` / `codec_out` carries the
// session envelope `[conn_id:u16 LE][proto:u8][pkt_type:u8][flags:u8][body]`
// (5-byte header); `conn_id` is the [`ConnId`] of the client connection
// the packet belongs to. Kafka and AMQP replace the `[pkt_type][flags]`
// pair with their own per-protocol fields after the same
// `[conn_id:u16 LE][proto:u8]` prefix (see the codecs).
pub const MSG_SESSION_PROPOSAL: u8 = 0x98;
pub const MSG_SESSION_RESPONSE: u8 = 0x99;
pub const MSG_SESSION_CONNECT: u8 = 0x9A;
pub const MSG_SESSION_DISCONNECT: u8 = 0x9B;

/// The `api_key` of a Kafka `MSG_SESSION_RESPONSE` that answers nothing:
/// `[conn_id:u16 LE][proto=1][api_key=-1:i16 LE][api_ver:i16 LE]
/// [corr:i32 LE]`, no body. `session_processor` sends it for a request it
/// will never answer (malformed, or failed where no response shape fits).
/// The Kafka codec answers a connection's requests in the order they
/// arrived (`kafka_order_core.rs`), so a request left unanswered would
/// hold every later answer for ever; the codec closes the connection when
/// this one's turn comes instead, behind the answers ahead of it.
pub const KAFKA_API_CLOSE: i16 = -1;

// Dedupe
//
// MSG_DEDUP_CHECK   `[dedup_key(20)]` or `[dedup_key(20)][phase:u8]`
// MSG_DEDUP_RESULT  `[dedup_key(20)][duplicate:u8][phase:u8]`
//
// The phase byte carries the QoS 2 protocol state the durable entry
// holds (`DEDUP_PHASE_NONE` for flows that have none, otherwise a
// `QOS2_*` value). It is a trailing field: a check written without it
// is read as `DEDUP_PHASE_NONE` and leaves the stored phase untouched,
// so entries recorded by either shape stay readable.
// MSG_DEDUP_PHASE   `[dedup_key(20)][phase:u8]`
//
// Record-only: it advances the phase of an entry the apply path has
// already checked in, and emits no result. Recording is separate from
// MSG_DEDUP_CHECK because a check is also the duplicate verdict that
// gates fan-out; a phase transition must never be able to answer one.
pub const MSG_DEDUP_CHECK: u8 = 0xA0;
pub const MSG_DEDUP_RESULT: u8 = 0xA1;
pub const MSG_DEDUP_PHASE: u8 = 0xA2;
/// MSG_DEDUP_FORGET  `[tenant:u32 LE][stream_hash:u64 LE]`
///
/// Record-only: drops every entry the stream holds. The apply path sends
/// it when a session starts afresh (its generation restarts at 1), on
/// every node and in log order, ahead of the new session's first check.
/// A new session's packet identifiers are a new namespace (MQTT 3.1.1
/// §3.1.2.4, 5.0 §3.1.2.4), but its keys repeat the last incarnation's
/// `(stream, generation, packet_id)`: without this, the first QoS 1+
/// PUBLISH of each later connection with the same client id was read as
/// a duplicate and acknowledged without being delivered.
pub const MSG_DEDUP_FORGET: u8 = 0xA3;
/// Length of a MSG_DEDUP_FORGET payload.
pub const DEDUP_FORGET_LEN: usize = 12;

/// Length of the bare dedupe key, and the offset of the trailing phase
/// byte in a check payload that carries one.
pub const DEDUP_KEY_LEN: usize = 20;

/// "This flow has no QoS 2 phase" — the value a check without a phase
/// byte decodes to, and the value a result reports for an entry whose
/// phase was never recorded. Distinct from every `QOS2_*` state.
pub const DEDUP_PHASE_NONE: u8 = 0xFF;

// Topic routing
pub const MSG_TOPIC_PUBLISH: u8 = 0xA8;
pub const MSG_TOPIC_SUBSCRIBE: u8 = 0xA9;
pub const MSG_TOPIC_UNSUBSCRIBE: u8 = 0xAC;
pub const MSG_TOPIC_DELIVER: u8 = 0xAA;
/// The largest `MSG_TOPIC_DELIVER` envelope: a MAX_PACKET-class publish
/// (4096-byte body) behind its delivery header. Every hop that holds one —
/// a worker's park, `messaging`'s offline queue — holds this much.
pub const DELIVERY_ENVELOPE_MAX: usize = 4112;
pub const MSG_TOPIC_FORWARD: u8 = 0xAB;
/// Session teardown notice. Body: `[session_slot:u32 LE]`. Sent by
/// session_processor on DISCONNECT so topic_engine can purge any
/// subscriptions still keyed to the now-defunct slot; otherwise a future
/// client reusing the slot would inherit them.
pub const MSG_SESSION_DROP: u8 = 0xAD;
/// Session moved to another worker on this node. Body:
/// `[session_slot:u32 LE][worker:u8]`. The slot keeps its number across
/// an anchor-preserved handoff; only the worker that delivers to it
/// changes, so topic_engine re-points every subscription anchored to
/// the slot at that worker's delivery port. Emitted by the IMPORTING
/// worker once the record is committed, before it resumes.
pub const MSG_TOPIC_MOVE: u8 = 0xAE;

// Messaging infrastructure
pub const MSG_OFFLINE_ENQUEUE: u8 = 0xB0;
/// One queued envelope drained for a session, `messaging` → worker:
/// `[session_slot:u32 LE][env_len:u16 LE][env]`.
pub const MSG_OFFLINE_DRAIN: u8 = 0xB1;
pub const MSG_RETAINED_WRITE: u8 = 0xB2;
/// Request, worker → `messaging`: `[tenant:u32 LE][session_slot:u32 LE]`
/// `[sub_qos:u8][pattern_len:u16 LE][pattern][from:u32 LE][max:u16 LE]` —
/// at most `max` retained entries matching `pattern`, scanning from entry
/// `from`. Each answer, `messaging` → worker:
/// `[tenant:u32 LE][topic_hash:u64 LE][session_slot:u32 LE][sub_qos:u8]`
/// `[topic_len:u16 LE][topic][payload_len:u32 LE][payload]`; then
/// [`MSG_RETAINED_READ_END`]. `max` is the credit the worker reserved
/// room for, so every answer it is sent has somewhere to go.
pub const MSG_RETAINED_READ: u8 = 0xB3;
/// A retained read's answers are all sent: `[session_slot:u32 LE]`
/// `[next:u32 LE]` — the entry to resume the scan from, or
/// [`RETAINED_READ_DONE`] when every entry has been matched.
pub const MSG_RETAINED_READ_END: u8 = 0xBD;
/// `next` of a retained read whose scan is complete.
pub const RETAINED_READ_DONE: u32 = u32::MAX;
/// Drain request, worker → the messaging module's offline component:
/// `[session_slot:u32 LE][max:u16 LE]`. At most `max` of the slot's queued
/// envelopes come back, oldest first, as [`MSG_OFFLINE_DRAIN`], then
/// [`MSG_OFFLINE_DRAINED`]; `max` is the credit the worker reserved room
/// for. Routed on the same messaging bus as the other infrastructure ops;
/// the offline component filters by msg_type.
pub const MSG_OFFLINE_RECONNECT: u8 = 0xB4;
/// A drain's envelopes are all sent: `[session_slot:u32 LE]`
/// `[remaining:u32 LE]` — how many are still queued for the slot.
pub const MSG_OFFLINE_DRAINED: u8 = 0xBC;
/// `[session_slot:u32 LE]` — drop every queued delivery for that slot.
/// Sent when the session owning it is released because its shard moved
/// to another PRG. Slots are recycled, so leaving the queue behind
/// would drain it to whichever session is allocated the slot next.
pub const MSG_OFFLINE_RELEASE: u8 = 0xB6;

/// Version-agnostic CONNACK refusals meaning "this session is not
/// served here". `session_processor` decides placement; the MQTT codec
/// owns how that is spelled on the wire, because the same condition has
/// a different reason code in each version — and `0x03`, the only
/// refusal 3.1.1 can express, means "Malformed Packet" in v5, so a
/// single literal code would be actively wrong for one of them.
///
/// Neither value is a valid MQTT reason code in either version, so
/// these cannot collide with a real one travelling the same field.
pub const MQTT_REASON_MOVED: u8 = 0xFF;
pub const MQTT_REASON_TRY_ELSEWHERE: u8 = 0xFE;

/// MQTT 5 reason code 0x95, Packet too large: what the broker's DISCONNECT
/// says of a packet it will not process for its size (MQTT 5 §3.14.2.1).
/// The codec carries it to an MQTT 5 client as written; an MQTT 3.1.1
/// client, which has no server DISCONNECT, has its connection closed.
pub const MQTT_REASON_PACKET_TOO_LARGE: u8 = 0x95;

/// Apply-pipeline reset fan-out from `session_processor` to every
/// apply-derived module. Body: `[reset_index:u64 LE]`. Fires when the
/// substrate signals a snapshot install or leader-driven log
/// truncation (detected by `session_processor` as a forward jump in
/// the `MSG_COMMITTED_ENTRY` index sequence) — see
/// `docs/architecture/apply_path.md` §Apply-pipeline reset. Downstream
/// handlers (topic_engine, and messaging's dedup / retained / offline
/// components) clear all apply-derived state; snapshot install
/// repopulates it.
pub const MSG_APPLY_RESET_FANOUT: u8 = 0xB5;

// Consumer groups & transactions
pub const MSG_GROUP_OP: u8 = 0xB8;
pub const MSG_GROUP_ASSIGN: u8 = 0xB9;
pub const MSG_TXN_OP: u8 = 0xBA;
pub const MSG_TXN_RESULT: u8 = 0xBB;

// Flow control (Quantum-specific)
pub const MSG_ACK_REGISTER: u8 = 0xC0;
pub const MSG_ACK_EMIT: u8 = 0xC1;
pub const MSG_ACK_REDELIVER: u8 = 0xC2;
pub const MSG_BP_SIGNAL: u8 = 0xC3;
pub const MSG_PREFETCH_CREDIT: u8 = 0xC4;
pub const MSG_DELIVERY_LAG: u8 = 0xC5;
/// Applied term runs, session state machine → `flow` (`ACK_APPLIED_LEN`).
pub const MSG_ACK_APPLIED: u8 = 0xBF;

// ── MQTT anchor seam (docs/architecture/mqtt_anchor.md) ─────────────────────
//
// Quantum's own records on the anchor <-> worker seam, beside the
// SessionCtrlV1 sideband. None is in the SessionCtrlV1 opcode range
// (0x70..0x9F), so the control channel carries both without ambiguity.
// The byte layouts and their codecs are `cores/mqtt_anchor_core.rs`'s,
// which the host test bed exercises; these are the type ids.

/// Data plane, anchor -> worker: a framed request carrying the identity
/// it was decided under. Payload:
/// `[conn_id:u16 LE][session_id:16][session_epoch:u32 LE]
///  [delivery_id:u64 LE][inner_msg_type:u8][inner payload after conn_id]`.
/// The worker rejects an epoch other than the one it is bound at and a
/// delivery id at or below the session's consumed high-water, then
/// consumes the inner envelope as if it had arrived bare. An anchor with
/// no worker attached (the plain seam) sends bare envelopes.
pub const MSG_ANCHOR_DELIVERY: u8 = 0xC6;

/// Bytes `MSG_ANCHOR_DELIVERY` adds to the envelope it wraps.
pub const ANCHOR_DELIVERY_INSERT: usize = 16 + 4 + 8 + 1;

/// Data plane, anchor -> worker: the client sent a PINGREQ the anchor
/// answered. Payload `[conn_id:u16 LE][proto][pkt_type=12][flags=0]`.
/// Carries no work; it is what lets the worker's keep-alive sweep see a
/// client that only pings as alive.
pub const MSG_SESSION_LIVENESS: u8 = 0xC7;

/// Control, operator or worker -> anchor: start a handoff. Payload
/// `[anchor_id:8][mode:u8][seq:u64 LE]` (`SWAP_*` in the core). Accepted
/// on `ctrl_in` / `ctrl2_in` (a worker forwarding a committed
/// [`QA_SWAP_RECORD_MAGIC`] record) and on `cmd_in` (a control plane
/// wired directly).
pub const MSG_ANCHOR_SWAP: u8 = 0xC8;

/// A committed control record asking anchors to swap:
/// `["QASW":4][anchor_id:8][mode:u8]`. Proposed through the log (an
/// operator `POST /propose`), so the command is ordered and durable;
/// every worker that applies it forwards it to its anchor as
/// [`MSG_ANCHOR_SWAP`] with `seq = (partition << 48) | raft index`, which
/// is what lets the anchor execute it once.
pub const QA_SWAP_RECORD_MAGIC: [u8; 4] = *b"QASW";
/// Bytes of a swap record.
pub const QA_SWAP_RECORD_LEN: usize = 4 + 8 + 1;

/// Control, anchor <-> worker: a liveness probe and its answer, payload
/// `[seq:u32 LE]` echoed. A worker that answers no probe for the
/// anchor's `worker_loss_ms` is declared lost.
pub const MSG_ANCHOR_PROBE: u8 = 0xC9;
pub const MSG_ANCHOR_PROBE_ACK: u8 = 0xCA;

/// Control, live worker -> anchor -> standby: a CHECKPOINT of a session
/// the live worker serves, in the same three frames and layouts as
/// `CMD_SC_EXPORT_BEGIN` / `_CHUNK` / `_END` (the record is QSR2). The
/// anchor relays it; the standby keeps it as a non-live shadow and does
/// not import it. Unlike an export, the session is not drained, so the
/// anchor does not compare cursors: what a checkpoint is checked by is
/// its delivery high-water, and replay starts after it.
pub const MSG_ANCHOR_CKPT_BEGIN: u8 = 0xCB;
pub const MSG_ANCHOR_CKPT_CHUNK: u8 = 0xCC;
pub const MSG_ANCHOR_CKPT_END: u8 = 0xCD;

/// Control, standby -> anchor: a checkpoint was kept. Payload
/// `[session_id:16][epoch:u32 LE][status:u8][delivery_hw:u64 LE]`. The
/// anchor trims its replay window to frames above `delivery_hw`.
pub const MSG_ANCHOR_CKPT_ACK: u8 = 0xCE;
/// Bytes of `MSG_ANCHOR_CKPT_ACK`.
pub const ANCHOR_CKPT_ACK_LEN: usize = 16 + 4 + 1 + 8;

/// Control, anchor -> standby: the session's worker was lost; adopt it
/// from its checkpoint at `new_epoch`. Payload
/// `[session_id:16][new_epoch:u32 LE]`, then, for a connection under
/// anchor continuity, where the anchor's production gate stands
/// `[next_production:u64 LE][bytes_written:u64 LE]` (as `CMD_SC_RESUME`
/// carries it too). The standby commits the shadow,
/// redelivers what the log says the session is owed, and answers
/// `MSG_SC_RESUMED` at `new_epoch` (or `MSG_SC_ERROR`).
pub const MSG_ANCHOR_ADOPT: u8 = 0xCF;

// Anchor continuity: the INGRESS host under the anchor is replaced (a
// paired-anchor takeover) while the worker stays. Layouts and codecs are
// `cores/anchor_continuity_core.rs`'s; see
// docs/architecture/anchor_continuity.md. `quantum_mqtt_anchor` runs them
// under `continuity: 1`, `session_processor` seats every session attached
// as `CC_TRANSPORT_MIGRATABLE` (`cores/production_seat_core.rs`).

/// Control, replacement anchor -> worker: rebind the session to this
/// anchor at a higher epoch. Payload `[session_id:16][new_epoch:u32 LE]
/// [anchor_id:8][next_delivery:u64 LE][bytes_held:u64 LE]`.
pub const MSG_ANCHOR_REANCHOR: u8 = 0xD5;
/// Control, worker -> anchor: the answer, with the worker's own cursors.
/// Payload `[session_id:16][new_epoch:u32 LE][status:u8]
/// [delivery_hw:u64 LE][next_production:u64 LE][released:u64 LE]
/// [released_bytes:u64 LE]`.
pub const MSG_ANCHOR_REANCHORED: u8 = 0xD6;
/// Control, anchor -> worker: the transport's mirrored output horizon
/// reached `accepted_through`, whose last byte is `bytes_through`;
/// productions at or below it are given. Payload `[session_id:16]
/// [epoch:u32 LE][accepted_through:u64 LE][bytes_through:u64 LE]`.
pub const MSG_ANCHOR_HORIZON: u8 = 0xD7;
/// Data plane, worker -> anchor: a response numbered for the horizon.
/// Payload `[conn_id:u16 LE][session_id:16][session_epoch:u32 LE]
/// [production_id:u64 LE][inner_msg_type:u8][inner payload after conn_id]`.
pub const MSG_ANCHOR_PRODUCTION: u8 = 0xD8;
/// `state_out` -> the transport's pairing -> the paired host's
/// `state_in`: a connection's `QAC1` record and its client,
/// `[QAC1:88][peer_family:u8][peer_addr:16][peer_port:u16 LE]`, at
/// attachment and whenever its binding changes, so it travels beside the
/// transport's checkpoint and the paired anchor holds it for a takeover.
/// On `cmd_in`, `[session_id:16]` asks for the session's record now (a
/// planned cut).
pub const MSG_ANCHOR_QAC: u8 = 0xDA;
pub const QAC_EXPORT_LEN: usize = 88 + 1 + 16 + 2;
/// On the same path: the connection of `[session_id:16]` closed here; the
/// paired anchor drops its record.
pub const MSG_ANCHOR_QAC_RETIRE: u8 = 0xDB;
/// Control, worker -> anchor: the session consumed every delivery through
/// `delivery_hw`. Payload `[session_id:16][epoch:u32 LE]
/// [delivery_hw:u64 LE]`, sent for a seated session as its high-water
/// moves; the anchor acknowledges to the transport only what it covers.
pub const MSG_ANCHOR_CONSUMED: u8 = 0xDE;
/// Data plane, anchor -> the coordinating worker: a call on state ONE
/// worker owns for the pair whichever worker the connection is bound to
/// — a Kafka group or its committed offsets, an AMQP queue's read cursor
/// or consumers (`cores/mqtt_anchor_core.rs`, "Coordinator calls").
/// Payload `[conn_id:u16 LE][inner_msg_type:u8][inner payload after
/// conn_id]`; the inner envelope is a `MSG_SESSION_PROPOSAL` or the
/// connection's `MSG_CONN_CLOSED`. Not counted in any delivery cursor.
pub const MSG_COORD_CALL: u8 = 0xDF;
/// Data plane, the coordinating worker -> anchor: the answer to a
/// `MSG_COORD_CALL`, a `MSG_SESSION_RESPONSE` payload verbatim. Admitted
/// from the coordinator for any connection, not counted in any delivery
/// cursor.
pub const MSG_COORD_RESPONSE: u8 = 0xBE;
pub const ANCHOR_CONSUMED_LEN: usize = 16 + 4 + 8;
/// Control, -> worker: export a session for a surviving site. Payload
/// `[session_id:16][source_site:u32 LE][export_seq:u64 LE]`.
pub const MSG_SITE_EXPORT: u8 = 0xDC;
/// `site_out`, worker -> the cross-site carrier: one `QSS1` record
/// (`cores/session_site_core.rs`), or `[session_id:16][status:u8]` when
/// the session cannot be exported (no live attachment here, past a bound,
/// or its state not whole here).
pub const MSG_SITE_RECORD: u8 = 0xDD;

/// MSG_ACK_REGISTER body:
/// `[session_slot:u32 LE][message_id:u32 LE][partition_id:u16 LE]
///  [wal_index:u64 LE][session_generation:u32 LE][term:u64 LE]`.
///
/// The generation names the session incarnation the publish was
/// accepted under. It travels back on MSG_ACK_EMIT so a completion arriving
/// after the slot has been reused for a different client is discarded
/// rather than matched on `(session_slot, message_id)` alone — MQTT
/// packet ids are client-chosen and collide freely across sessions.
///
/// The term is the one MSG_PROPOSAL_ASSIGNED says the entry was appended
/// in: an index names an entry only with its term, and `flow` acks only
/// the entry the log committed at `(wal_index, term)`
/// (`cores/ack_term_core.rs`, which encodes and decodes this body).
pub const ACK_REGISTER_LEN: usize = 30;

/// MSG_ACK_EMIT body:
/// `[session_slot:u32 LE][message_id:u32 LE][session_generation:u32 LE]
///  [wal_index:u64 LE][status:u8]`.
///
/// `wal_index` names the registration this completion answers. A QoS 2
/// flow registers twice under one `(session_slot, packet_id)` — its
/// PUBLISH and its PUBREL — and a session that moved between workers
/// may hold a registration made by each; the phase alone cannot tell a
/// late PUBLISH completion from the PUBREL's, and reading one as the
/// other is a PUBCOMP too many. The consumer matches it against the
/// inflight's own `wal_index`.
///
/// `status` is the registration's verdict: `0` committed (PUBACK /
/// PUBREC / PUBCOMP, ProduceResponse, Basic.Ack); otherwise the entry
/// is not the one committed at its index — `0x02` another term's entry
/// took it, `0x07` this node cannot name the term there — and the
/// operation fails as a refusal with that status would
/// (`cores/proposal_refusal_core.rs`).
pub const ACK_EMIT_LEN: usize = 21;

/// MSG_ACK_APPLIED body (`session_processor` → `flow` on the forward
/// bus): `[partition_id:u16 LE][first:u64 LE][last:u64 LE][term:u64 LE]`
/// — the partition's committed entries `first..=last` all carry `term`
/// and have applied on this node. What `flow` resolves a registration's
/// term against when the commit horizon cannot (`cores/ack_term_core.rs`).
pub const ACK_APPLIED_LEN: usize = 26;

// Control plane (Quantum-specific)
pub const MSG_TENANT_RECORD: u8 = 0xD0;
pub const MSG_TENANT_QUOTA: u8 = 0xD1;
pub const MSG_TENANT_DISCONNECT: u8 = 0xD2;
pub const MSG_CAPABILITIES: u8 = 0xD3;
pub const MSG_EPOCH_EVENT: u8 = 0xD4;

// Forward coordination
pub const MSG_FORWARD_ACK: u8 = 0xD9;

// Operations
pub const MSG_AUDIT_EVENT: u8 = 0xE0;
pub const MSG_DR_SNAPSHOT_REQ: u8 = 0xE1;
pub const MSG_DR_SNAPSHOT_RESP: u8 = 0xE2;
pub const MSG_DR_PROMOTE: u8 = 0xE3;
pub const MSG_METRICS_ROLLUP: u8 = 0xE8;

// 0x74 and 0x75 are reserved — clustor's wire vocabulary reserves the
// same pair, and the two id spaces meet on shared edges. Do not
// reassign.

/// Client connection id: `peer_router`'s slot index for the client
/// socket, unique among live connections on this node. Encoded as
/// `u16 LE` everywhere it crosses an edge — the client-frame family
/// below and the session envelope on `codec_in` / `codec_out`.
pub type ConnId = u16;

/// First [`ConnId`] of the in-graph front namespace. `broker_front` opens
/// its broker sessions on ids from here up, and `session_processor` answers
/// a session on this side of the line on `front_out` rather than
/// `codec_out`. Transport connections never reach it: `peer_router`'s slot
/// index stays below its 16384-entry table.
pub const FRONT_CONN_BASE: ConnId = 0xF000;

/// Whether `conn_id` names an in-graph front session rather than a
/// transport connection.
#[inline]
pub const fn is_front_conn(conn_id: ConnId) -> bool {
    conn_id >= FRONT_CONN_BASE
}

/// Client-facing frame on the `codec → protocol → peer_router.client_resp`
/// chain. Payload is `[conn_id:u16 LE][protocol bytes]`. Carries an
/// envelope so back-to-back writes don't coalesce on the merge
/// module's byte FIFO — same rationale as the `codec_in` fan-in fix.
/// `peer_router` ignores the msg_type and just unwraps the conn_id
/// prefix; `protocol` forwards the envelope verbatim.
pub const MSG_CLIENT_FRAME: u8 = 0xEA;

/// Transport-level connection-closed notice on the same
/// `peer_router.cleartext → protocol::router → codec` chain as
/// MSG_CLIENT_FRAME. Payload is `[conn_id:u16 LE]`. An MQTT anchor also
/// hands it to the worker a connection is bound to, inside
/// `MSG_ANCHOR_DELIVERY`, to end that binding in order behind the
/// client's last frames. peer_router emits it when
/// a CLIENT socket closes (NMSG_CLOSED, replica_id < 0); `protocol::router`
/// clears its sniff state and forwards it to the conn's codec, which
/// clears per-conn reassembly and forwards MSG_SESSION_DISCONNECT to
/// session_processor. This is the generic "connection closed" verb that
/// lets every protocol release conn-keyed state (AMQP consumers, Kafka
/// group members) deterministically instead of leaking until a timeout —
/// and closes the conn_id-reuse cross-delivery hazard.
pub const MSG_CONN_CLOSED: u8 = 0xEB;
/// The client at the far end of a connection, on the same
/// `peer_router.cleartext` chain as [`MSG_CLIENT_FRAME`], ahead of its
/// first frame: `[conn_id:u16 LE][family:u8][addr:16][port:u16 LE]`
/// (Fluxor's `MSG_PEER`, relabelled by the router). The MQTT anchor
/// matches a connection the transport moved here to its staged import
/// by it; every other consumer ignores it.
pub const MSG_CLIENT_PEER: u8 = 0xED;
pub const CLIENT_PEER_LEN: usize = 2 + 1 + 16 + 2;
/// `[conn_id:2][bytes_through:u64 LE]`, transport -> anchor (relayed from
/// Fluxor's `net_proto::MSG_HORIZON` by `peer_router`): the connection's
/// mirrored output horizon — how many of the bytes the anchor wrote the
/// standby holds.
pub const MSG_CLIENT_HORIZON: u8 = 0xEE;
pub const CLIENT_HORIZON_LEN: usize = 2 + 8;
/// `[conn_id:2][consumer_cursor:u64 LE][in_bytes:u64 LE]`, anchor ->
/// transport on the response edge (relayed as Fluxor's
/// `net_proto::CMD_DELIVERED`, in order with the connection's sends): the
/// connection's first `in_bytes` clear bytes are consumed, and the next
/// delivery after them takes id `consumer_cursor`.
pub const MSG_CLIENT_DELIVERED: u8 = 0xEF;
pub const CLIENT_DELIVERED_LEN: usize = 2 + 8 + 8;
/// `[conn_id:2][consumer_cursor:u64 LE][in_bytes:u64 LE][out_bytes:u64 LE]`,
/// transport -> anchor (relayed from Fluxor's `net_proto::MSG_RESUMED`):
/// a connection a takeover moved here, after its `MSG_CLIENT_PEER` and
/// before any of its data. The predecessor's last `MSG_CLIENT_DELIVERED`
/// (both 0 if none was mirrored) — the bytes handed from here start at
/// `in_bytes`, their first delivery takes `consumer_cursor` — and the
/// output the standby holds, in `MSG_CLIENT_HORIZON`'s numbering.
pub const MSG_CLIENT_RESUMED: u8 = 0xF0;
pub const CLIENT_RESUMED_LEN: usize = 2 + 8 + 8 + 8;

/// Ask `peer_router` to CLOSE a client connection. Payload `[conn_id:u16 LE]`.
/// The inverse of [`MSG_CONN_CLOSED`], which is a notice; this is a
/// command. MQTT 3.1.1 has no server-initiated DISCONNECT, so closing the
/// socket is the only way to tell a 3.1.1 client its session moved.
pub const MSG_CONN_CLOSE_REQUEST: u8 = 0xEC;

// ── Envelope primitives ─────────────────────────────────────────────────────

pub const ENVELOPE_HDR: usize = 3;
pub const MAX_PAYLOAD: usize = 0xFFFF;

#[inline]
pub fn encode_header(buf: &mut [u8], msg_type: u8, payload_len: u16) -> i32 {
    if buf.len() < ENVELOPE_HDR {
        return -1;
    }
    buf[0] = msg_type;
    let lb = payload_len.to_le_bytes();
    buf[1] = lb[0];
    buf[2] = lb[1];
    ENVELOPE_HDR as i32
}

#[inline]
pub fn decode_header(buf: &[u8]) -> (u8, u16) {
    let msg_type = buf[0];
    let payload_len = u16::from_le_bytes([buf[1], buf[2]]);
    (msg_type, payload_len)
}

/// # Safety
/// `sys` must point to a valid SyscallTable. `chan` must be a valid handle.
///
/// Composes the envelope header and payload into a single stack buffer
/// and emits one `channel_write`, so the channel lock spans the whole
/// message. Two separate writes would release the lock between them and
/// allow a reader (e.g. a fan-in merge bridge on multi-producer ports)
/// to observe a partial message and interleave bytes from another
/// producer. The buffer is sized to `CHANNEL_BUFFER_SIZE` from
/// `fluxor-abi`'s `kernel_abi.rs` so the cap tracks the underlying
/// channel slot size; messages above the cap cannot fit in the channel
/// anyway and are rejected here rather than silently truncated.
#[inline]
pub unsafe fn channel_write_msg(
    sys: &crate::abi::SyscallTable,
    chan: i32,
    msg_type: u8,
    payload: &[u8],
) -> i32 {
    const MAX_MSG: usize = crate::abi::CHANNEL_BUFFER_SIZE;
    let total = ENVELOPE_HDR + payload.len();
    if total > MAX_MSG {
        return -1;
    }
    let mut buf = [0u8; MAX_MSG];
    encode_header(&mut buf[..ENVELOPE_HDR], msg_type, payload.len() as u16);
    if !payload.is_empty() {
        buf[ENVELOPE_HDR..total].copy_from_slice(payload);
    }
    let w = (sys.channel_write)(chan, buf.as_ptr(), total);
    if w < total as i32 {
        return -1;
    }
    total as i32
}

/// # Safety
/// `sys` must point to a valid SyscallTable.
#[inline]
pub unsafe fn channel_read_msg(
    sys: &crate::abi::SyscallTable,
    chan: i32,
    buf: &mut [u8],
) -> (u8, u16) {
    let mut hdr = [0u8; ENVELOPE_HDR];
    let n = (sys.channel_read)(chan, hdr.as_mut_ptr(), ENVELOPE_HDR);
    if n < ENVELOPE_HDR as i32 {
        return (0, 0);
    }
    let (msg_type, payload_len) = decode_header(&hdr);
    let plen = payload_len as usize;
    if plen == 0 {
        return (msg_type, 0);
    }
    if plen > buf.len() {
        let mut discard = [0u8; 256];
        let mut remaining = plen;
        while remaining > 0 {
            let chunk = remaining.min(256);
            let r = (sys.channel_read)(chan, discard.as_mut_ptr(), chunk);
            if r <= 0 {
                break;
            }
            remaining -= r as usize;
        }
        return (0, 0);
    }
    let n2 = (sys.channel_read)(chan, buf.as_mut_ptr(), plen);
    if (n2 as usize) < plen {
        return (0, 0);
    }
    (msg_type, payload_len)
}

// ── Common Quantum payload helpers ──────────────────────────────────────────

/// Tagged proposal envelope header size — 8 bytes for the correlation_id.
pub const TAGGED_PROPOSAL_HDR: usize = 8;

/// Build a tagged proposal payload `[correlation_id:u64 LE][body]` into `dst`.
/// Returns total bytes written or -1 if `dst` is too small.
pub fn encode_tagged_proposal(dst: &mut [u8], correlation_id: u64, body: &[u8]) -> i32 {
    let total = TAGGED_PROPOSAL_HDR + body.len();
    if dst.len() < total {
        return -1;
    }
    dst[0..8].copy_from_slice(&correlation_id.to_le_bytes());
    dst[8..total].copy_from_slice(body);
    total as i32
}

/// MSG_PROPOSAL_ASSIGNED payload size (26 bytes):
///   correlation_id(8 LE) + partition_id(2 LE) + wal_index(8 LE) + term(8 LE)
pub const PROPOSAL_ASSIGNED_LEN: usize = 26;

/// Decode a MSG_PROPOSAL_ASSIGNED payload (26 bytes).
/// Returns `(correlation_id, partition_id, wal_index, term)`. The
/// `partition_id` is needed by `flow::ack` to disambiguate the
/// same `wal_index` arriving from different partitions when QoS 1
/// PUBLISHes are routed through `partition_router`; the `term` is the
/// one the entry was appended in — a leader change can put another
/// entry at the same index, so `flow` acks only `(wal_index, term)`.
pub fn decode_proposal_assigned(buf: &[u8]) -> (u64, u16, u64, u64) {
    let cid = u64::from_le_bytes([
        buf[0], buf[1], buf[2], buf[3], buf[4], buf[5], buf[6], buf[7],
    ]);
    let pid = u16::from_le_bytes([buf[8], buf[9]]);
    let wi = u64::from_le_bytes([
        buf[10], buf[11], buf[12], buf[13], buf[14], buf[15], buf[16], buf[17],
    ]);
    let term = u64::from_le_bytes([
        buf[18], buf[19], buf[20], buf[21], buf[22], buf[23], buf[24], buf[25],
    ]);
    (cid, pid, wi, term)
}

/// Clustor's refusal of a tagged proposal, on the same
/// `consensus.proposal_assigned` port as MSG_PROPOSAL_ASSIGNED: the
/// proposal is in no log (or, for status `OUTCOME_UNKNOWN`, may be in one)
/// and no assignment for it will follow. Payload
/// `[correlation_id:u64 LE][status:u8][leader_id:u8]`
/// ([`PROPOSAL_REFUSED_LEN`]); `status` is a `CLIENT_REJECT_*` code (see
/// `cores/proposal_refusal_core.rs`), `leader_id` 0xFF when none is known.
///
/// Mirrors Clustor's value. Defined here ahead of the Clustor release that
/// carries it: the clustor-common copy this build resolves predates it.
pub const MSG_PROPOSAL_REFUSED: u8 = 0x27;
/// MSG_PROPOSAL_REFUSED payload size; decoded by
/// `proposal_refusal_core::decode_refused`.
pub const PROPOSAL_REFUSED_LEN: usize = 10;

/// MSG_DURABILITY_PROOF payload size (19 bytes):
///   partition_id(2 LE) + term(8 LE) + index(8 LE) + replica_id(1)
pub const DURABILITY_PROOF_LEN: usize = 19;

/// Decode a MSG_DURABILITY_PROOF payload (19 bytes).
/// Returns `(partition_id, term, index, replica)`.
#[inline]
pub fn decode_durability_proof(buf: &[u8]) -> (u16, u64, u64, u8) {
    let partition_id = u16::from_le_bytes([buf[0], buf[1]]);
    let term = u64::from_le_bytes([
        buf[2], buf[3], buf[4], buf[5], buf[6], buf[7], buf[8], buf[9],
    ]);
    let index = u64::from_le_bytes([
        buf[10], buf[11], buf[12], buf[13], buf[14], buf[15], buf[16], buf[17],
    ]);
    let replica = buf[18];
    (partition_id, term, index, replica)
}

/// DedupKey: (tenant_id: u32, stream_hash: u64, session_generation: u32, message_id: u32) = 20 bytes.
#[inline]
pub fn encode_dedup_key(
    buf: &mut [u8],
    tenant: u32,
    stream_hash: u64,
    generation: u32,
    msg_id: u32,
) {
    buf[0..4].copy_from_slice(&tenant.to_le_bytes());
    buf[4..12].copy_from_slice(&stream_hash.to_le_bytes());
    buf[12..16].copy_from_slice(&generation.to_le_bytes());
    buf[16..20].copy_from_slice(&msg_id.to_le_bytes());
}

#[inline]
pub fn decode_dedup_key(buf: &[u8]) -> (u32, u64, u32, u32) {
    let tenant = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]);
    let stream_hash = u64::from_le_bytes([
        buf[4], buf[5], buf[6], buf[7], buf[8], buf[9], buf[10], buf[11],
    ]);
    let epoch = u32::from_le_bytes([buf[12], buf[13], buf[14], buf[15]]);
    let msg_id = u32::from_le_bytes([buf[16], buf[17], buf[18], buf[19]]);
    (tenant, stream_hash, epoch, msg_id)
}

/// Read the trailing QoS 2 phase byte of a MSG_DEDUP_CHECK payload.
/// Payloads written without the field report `DEDUP_PHASE_NONE`.
#[inline]
pub fn decode_dedup_phase(buf: &[u8]) -> u8 {
    if buf.len() > DEDUP_KEY_LEN {
        buf[DEDUP_KEY_LEN]
    } else {
        DEDUP_PHASE_NONE
    }
}

/// TopicKey: (tenant_id: u32, topic_hash: u64) = 12 bytes.
#[inline]
pub fn encode_topic_key(buf: &mut [u8], tenant: u32, topic_hash: u64) {
    buf[0..4].copy_from_slice(&tenant.to_le_bytes());
    buf[4..12].copy_from_slice(&topic_hash.to_le_bytes());
}

#[inline]
pub fn decode_topic_key(buf: &[u8]) -> (u32, u64) {
    let tenant = u32::from_le_bytes([buf[0], buf[1], buf[2], buf[3]]);
    let topic_hash = u64::from_le_bytes([
        buf[4], buf[5], buf[6], buf[7], buf[8], buf[9], buf[10], buf[11],
    ]);
    (tenant, topic_hash)
}

/// FNV-1a 64-bit hash for topic matching and stream IDs.
#[inline]
pub fn fnv1a_64(data: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for &b in data {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    h
}

// ── Virtual-shard routing keys ──────────────────────────────────────────────
//
// `partition_router` places a proposal by the shard id the proposer
// supplies, not by hashing the body. Placement is therefore stable per
// routing key: every publish to one topic reaches one partition
// whatever its payload. Quantum owns the keys because only Quantum
// knows what a key means; the substrate only maps shard -> partition.
//
// Keys are domain-separated so an MQTT topic and a Kafka topic of the
// same name cannot collide, and tenant-separated so two tenants'
// identically-named objects stay independent.

/// Size of the virtual-shard space. Mirrors clustor's `VIRTUAL_SHARDS`;
/// both sides must agree or a shard id means different things at each
/// end. Fixed for the life of a cluster.
pub const VIRTUAL_SHARDS: u32 = 1 << 18;

/// Routing-key domains. The tag is hashed into the key, never sent on
/// the wire — it exists so the domains occupy disjoint key spaces.
pub const RKEY_MQTT_SESSION: u8 = 1;
pub const RKEY_MQTT_TOPIC: u8 = 2;
pub const RKEY_KAFKA: u8 = 3;
pub const RKEY_KAFKA_GROUP: u8 = 4;
pub const RKEY_AMQP_QUEUE: u8 = 5;

/// Reduce a routing-key hash to a virtual-shard id. Mirrors clustor's
/// `shard_for_key`.
#[inline]
pub fn shard_for_key(key_hash: u64) -> u32 {
    (key_hash % VIRTUAL_SHARDS as u64) as u32
}

/// Hash `(domain, tenant, key)` to a virtual shard.
///
/// Hashed incrementally rather than through a staging buffer, so a
/// 256-byte topic costs no copy and there is no length ceiling to
/// overflow.
#[inline]
pub fn shard_for(domain: u8, tenant: u32, key: &[u8]) -> u32 {
    let mut h: u64 = 0xcbf29ce484222325;
    h ^= domain as u64;
    h = h.wrapping_mul(0x100000001b3);
    for &b in &tenant.to_le_bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    for &b in key {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    shard_for_key(h)
}

/// Hash `(domain, tenant, key, ordinal)` to a virtual shard — the
/// four-part form, for keys that carry a numeric tail such as a Kafka
/// partition index.
#[inline]
pub fn shard_for_ordinal(domain: u8, tenant: u32, key: &[u8], ordinal: u32) -> u32 {
    let mut h: u64 = 0xcbf29ce484222325;
    h ^= domain as u64;
    h = h.wrapping_mul(0x100000001b3);
    for &b in &tenant.to_le_bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    for &b in key {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    for &b in &ordinal.to_le_bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    shard_for_key(h)
}

/// Shard owning an MQTT session's state: `(tenant, client_id)`.
///
/// Derived once, at CONNECT, where the client id is in scope, and kept
/// on the session (`session_processor`'s `sessions::shard`), so every
/// later op of the session rides the same shard without the client id
/// being threaded through.
#[inline]
pub fn shard_mqtt_session(tenant: u32, client_id: &[u8]) -> u32 {
    shard_for(RKEY_MQTT_SESSION, tenant, client_id)
}

/// Shard of an MQTT session whose client presented no client id, keyed
/// by its stream hash (which the broker derives from the connection), so
/// it has a key at all. Also the fallback for a malformed op that names
/// no session.
#[inline]
pub fn shard_mqtt_stream(tenant: u32, stream_hash: u64) -> u32 {
    shard_for(RKEY_MQTT_SESSION, tenant, &stream_hash.to_le_bytes())
}

/// Shard owning an MQTT topic's subscriptions and retained message:
/// `(tenant, normalized_topic)`.
#[inline]
pub fn shard_mqtt_topic(tenant: u32, topic: &[u8]) -> u32 {
    shard_for(RKEY_MQTT_TOPIC, tenant, topic)
}

/// Shard owning a Kafka partition's log: `(tenant, topic, partition)`.
/// The Kafka partition is the unit of placement — never re-derived from
/// record contents, so a producer's partitioner alone decides it.
#[inline]
pub fn shard_kafka(tenant: u32, topic: &[u8], partition: u32) -> u32 {
    shard_for_ordinal(RKEY_KAFKA, tenant, topic, partition)
}

/// Shard owning a Kafka consumer group's coordinator state:
/// `(tenant, group_id)`.
#[inline]
pub fn shard_kafka_group(tenant: u32, group_id: &[u8]) -> u32 {
    shard_for(RKEY_KAFKA_GROUP, tenant, group_id)
}

/// Shard owning an AMQP queue: `(tenant, queue_name)`.
#[inline]
pub fn shard_amqp_queue(tenant: u32, queue: &[u8]) -> u32 {
    shard_for(RKEY_AMQP_QUEUE, tenant, queue)
}

/// Size of the keyed-proposal prefix. Mirrors clustor's
/// `KEYED_PROPOSAL_HDR`.
pub const KEYED_PROPOSAL_HDR: usize = 4;

/// Write a keyed proposal: envelope + `[shard_id:u32 LE]` + `payload`,
/// staged into one buffer and issued as a single atomic channel write —
/// the same discipline as [`channel_write_msg`], which this mirrors.
///
/// `payload` is what the router forwards after stripping the prefix: a
/// bare body on the untagged port, or `[correlation_id:u64 LE][body]`
/// on the tagged one. Returns total bytes written, or -1.
///
/// # Safety
/// `sys` must point to a valid SyscallTable.
#[inline]
pub unsafe fn channel_write_keyed_proposal(
    sys: &crate::abi::SyscallTable,
    chan: i32,
    shard_id: u32,
    payload: &[u8],
) -> i32 {
    const MAX_MSG: usize = crate::abi::CHANNEL_BUFFER_SIZE;
    let plen = KEYED_PROPOSAL_HDR + payload.len();
    let total = ENVELOPE_HDR + plen;
    if total > MAX_MSG {
        return -1;
    }
    let mut buf = [0u8; MAX_MSG];
    encode_header(
        &mut buf[..ENVELOPE_HDR],
        MSG_CLIENT_PROPOSAL_KEYED,
        plen as u16,
    );
    buf[ENVELOPE_HDR..ENVELOPE_HDR + KEYED_PROPOSAL_HDR].copy_from_slice(&shard_id.to_le_bytes());
    if !payload.is_empty() {
        buf[ENVELOPE_HDR + KEYED_PROPOSAL_HDR..total].copy_from_slice(payload);
    }
    let w = (sys.channel_write)(chan, buf.as_ptr(), total);
    if w < total as i32 {
        return -1;
    }
    total as i32
}

/// MQTT topic match: supports `+` (single-level) and `#` (multi-level) wildcards.
/// Returns true if `pattern` matches `topic`.
pub fn mqtt_topic_match(pattern: &[u8], topic: &[u8]) -> bool {
    let mut pi = 0usize;
    let mut ti = 0usize;
    while pi < pattern.len() {
        let pc = pattern[pi];
        if pc == b'#' {
            // Matches rest of topic (must be at end of pattern, or after `/`)
            return pi == pattern.len() - 1 && (pi == 0 || pattern[pi - 1] == b'/');
        } else if pc == b'+' {
            // Matches single topic level
            while ti < topic.len() && topic[ti] != b'/' {
                ti += 1;
            }
            pi += 1;
            if pi < pattern.len() && pi < pattern.len() && pattern[pi] == b'/' {
                if ti >= topic.len() || topic[ti] != b'/' {
                    return false;
                }
                ti += 1;
                pi += 1;
            }
        } else {
            if ti >= topic.len() || topic[ti] != pc {
                return false;
            }
            ti += 1;
            pi += 1;
        }
    }
    ti == topic.len()
}

// ── Canonical proposal envelope (Quantum apply-side state machine) ──────────
//
// Every Quantum proposal that mutates durable state goes on the wire
// as a self-describing envelope so that follower replicas and
// post-restart WAL replay can drive the apply-side state machine
// without consulting propose-side context.
//
//   Untagged (fire-and-forget ops) sent on `proposals`:
//     wire body = [canonical envelope]
//
//   Tagged (publisher-ack-gated ops) sent on `proposals_tagged`:
//     wire body = [correlation_id:u64 LE][canonical envelope]
//     Clustor's `decode_tagged_proposal` strips the 8-byte
//     `correlation_id` prefix before storing the entry, so the WAL
//     body — and the `MSG_COMMITTED_ENTRY` body forwarded by
//     the apply path — is byte-identical to the untagged form.
//
//   canonical envelope = [version:u8][op:u8][tenant:u32 LE]
//                        [session_slot:u32 LE][op-body]
//
// Apply-side reads the canonical envelope at the start of every
// `MSG_COMMITTED_ENTRY` body (after stripping the 16-byte
// `[term][index]` prefix). The `correlation_id` for tagged ops is
// not carried through the apply stream; the leader recovers it from
// the matching publisher inflight (`Session.inflight[i].correlation_id`).
//
// See `docs/architecture/apply_path.md` §Canonical proposal format for
// the design rationale and the per-op body shapes; see clustor's
// `docs/architecture/substrate_capability_surface.md` for the substrate
// contract that delivers these bodies on `committed_entries`.

/// Canonical envelope body version. Increment for breaking shape
/// changes; never decrement — replay must understand every shipped
/// version forever.
pub const QPROP_VERSION_V1: u8 = 1;

/// V2 bumps the QOP_PUBLISH body shape to interleave a `user_props`
/// block between `topic` and `payload` (MQTT 5 §3.3.2.3.7 User
/// Property propagation). All other op-bodies are bit-identical
/// between V1 and V2; the version is per-proposal so callers can
/// keep emitting V1 for ops that haven't changed shape. Replay
/// support: apply-side parsers MUST honour both V1 and V2 forever —
/// any new V3 must keep this rule. See
/// `docs/architecture/apply_path.md` §Canonical proposal format.
pub const QPROP_VERSION_V2: u8 = 2;

/// Size of the canonical envelope header
/// (`version + op + tenant + session_slot`) = 10 bytes.
pub const QPROP_HEADER_LEN: usize = 1 + 1 + 4 + 4;

/// Header size of an untagged proposal body. Identical to
/// `QPROP_HEADER_LEN` — kept as a named alias so propose-side call
/// sites read symmetrically with the tagged variant.
pub const QPROP_UNTAGGED_HDR_LEN: usize = QPROP_HEADER_LEN;

/// Header size of a tagged proposal body — 8 bytes for the
/// `correlation_id` prefix that Clustor's tagged-proposal handler
/// strips before storing the entry, plus the canonical envelope
/// header. Used by the propose-side encoder; apply-side reads
/// `QPROP_HEADER_LEN` only.
pub const QPROP_TAGGED_HDR_LEN: usize = TAGGED_PROPOSAL_HDR + QPROP_HEADER_LEN;

// ── Canonical opcodes ───────────────────────────────────────────────────────
//
// Reserved range: `0x01 — 0x0F`. Additions are non-breaking; reuse of
// retired opcodes requires a `QPROP_VERSION` bump.

/// CONNECT: allocate / resurrect / refresh a session slot.
///
/// `stream_hash` is computed propose-side (from `cid` for normal
/// clients, from `conn_id` for anonymous-cid MQTT clients) and shipped
/// verbatim so followers and post-restart replay arrive at the same
/// session identity without needing the leader's transient routing
/// state.
///
/// Op-body: `[clean_start:u8][keep_alive_s:u16 BE][stream_hash:u64 LE]
///           [cid_len:u16 BE][cid bytes][protocol:u8][will_flag:u8]`.
///
/// When `will_flag == 1`, the body continues with:
///   `[will_qos:u8][will_retain:u8][will_delay_s:u32 LE]
///    [will_topic_len:u16 BE][will_topic][will_payload_len:u16 BE][will_payload]`
///
/// After the Will section (or after the bare `will_flag == 0` byte
/// when no Will is present), the trailer continues with the MQTT 5
/// SessionExpiryInterval and ReceiveMaximum:
///   `[session_expiry_s:u32 LE][receive_maximum:u16 LE]`
/// MQTT 3.1.1 connections are normalised propose-side to
/// `session_expiry_s = u32::MAX` for clean_session=0 (treated as
/// "never expire" — the sweep skips them) and `0` for clean_session=1
/// (irrelevant; clean drops the slot at disconnect anyway).
/// `receive_maximum == 0` means "no cap" (also the MQTT 3.1.1
/// default); >0 caps concurrent unacked QoS 1+ deliveries to the
/// subscriber per MQTT 5 §3.3.4.
///
/// Additive: a parser written against the pre-Will / pre-expiry shape
/// stops at the last field it understands and treats the missing
/// fields as defaults (no Will / `session_expiry == 0`). No
/// `QPROP_VERSION` bump per `docs/architecture/apply_path.md` rules
/// (additive only).
pub const QOP_CONNECT: u8 = 0x01;

/// DISCONNECT: clean-disconnect or keep-alive-driven teardown.
///
/// `stream_hash` identifies the durable session record. The
/// `session_slot` field in the canonical envelope header is the
/// leader's local slot index and not portable across nodes; apply-side
/// handlers look up by `(tenant, stream_hash)` instead.
///
/// Op-body: `[reason:u8][stream_hash:u64 LE]` (see `QDISC_REASON_*`).
pub const QOP_DISCONNECT: u8 = 0x02;

/// PUBLISH: protocol-neutral publish. The `stream_hash + session_generation`
/// fields key the apply-side dedup decision without needing the
/// propose-side session table to exist on the follower.
///
/// V1 op-body: `[pub_qos:u8][packet_id:u16 BE][stream_hash:u64 LE]
///              [session_generation:u32 LE][retain:u8][topic_len:u16 BE]
///              [topic][payload]`.
///
/// V2 op-body adds an MQTT 5 User Property block between `topic` and
/// `payload` (the body is parsed left-to-right with `payload`
/// extending to end, so the block must sit before payload):
///
///   `[pub_qos:u8][packet_id:u16 BE][stream_hash:u64 LE]
///    [session_generation:u32 LE][retain:u8][topic_len:u16 BE][topic]
///    [user_props_count:u8]
///    [for each prop: key_len:u16 BE, key, val_len:u16 BE, val]
///    [payload]`
///
/// `user_props_count == 0` represents "no user properties" — the
/// block degenerates to a single zero byte, so V2 is non-zero-cost
/// even for publishers that don't send any. Bounded:
/// `MAX_USER_PROPS_COUNT`, `MAX_USER_PROP_KEY_LEN`,
/// `MAX_USER_PROP_VAL_LEN` (defined in `session_processor`) reject
/// oversized inputs at propose time so apply / topic_engine never
/// see runaway sizes.
pub const QOP_PUBLISH: u8 = 0x03;

/// The largest QOP_PUBLISH op body a QoS 1+ publish may carry: the apply
/// side holds each one, commit-gated, in a stash slot of this size
/// (`session_processor`'s stash), and a publish whose op body passes it is
/// not proposed.
pub const QOS1_OP_MAX: usize = 2048;

/// The largest Raft entry body Clustor stores (`wal_frame::MAX_ENTRY_BODY`):
/// a proposal past it is never committed.
pub const RAFT_ENTRY_MAX: usize = 2048;

/// The fixed part of a QOP_PUBLISH op body with no user properties:
/// `[pub_qos][packet_id][stream_hash][session_generation][retain][topic_len]`
/// and the zero user-property count.
pub const QOP_PUBLISH_FIXED: usize = 1 + 2 + 8 + 4 + 1 + 2 + 1;

/// What a QoS 1+ publish's Raft entry carries besides its topic and
/// payload: the keyed-proposal header, the correlation tag, the QPROP
/// header and the op body's fixed part.
pub const QOS1_ENTRY_FIXED: usize =
    KEYED_PROPOSAL_HDR + TAGGED_PROPOSAL_HDR + QPROP_HEADER_LEN + QOP_PUBLISH_FIXED;

/// The largest payload a QoS 1+ publish without user properties carries on
/// `topic_len` bytes of topic: its Raft entry within [`RAFT_ENTRY_MAX`], and
/// its op body within [`QOS1_OP_MAX`].
pub const fn qos1_payload_room(topic_len: usize) -> usize {
    let entry = RAFT_ENTRY_MAX.saturating_sub(QOS1_ENTRY_FIXED + topic_len);
    let op = QOS1_OP_MAX.saturating_sub(QOP_PUBLISH_FIXED + topic_len);
    if entry < op {
        entry
    } else {
        op
    }
}

/// The Raft entry a PUBLISH of `qos` proposes for `topic_len` bytes of
/// topic, a user-property block of `props_len` bytes (its count byte
/// included: 1 with none) and `payload_len` bytes of payload: the keyed
/// header, the correlation tag of a QoS 1+ publish, the QPROP header, then
/// the op body.
pub const fn publish_entry_len(
    qos: u8,
    topic_len: usize,
    props_len: usize,
    payload_len: usize,
) -> usize {
    let hdr = if qos > 0 {
        QPROP_TAGGED_HDR_LEN
    } else {
        QPROP_UNTAGGED_HDR_LEN
    };
    KEYED_PROPOSAL_HDR + hdr + publish_op_len(topic_len, props_len, payload_len)
}

/// The QOP_PUBLISH op body of the same publish.
pub const fn publish_op_len(topic_len: usize, props_len: usize, payload_len: usize) -> usize {
    (QOP_PUBLISH_FIXED - 1) + topic_len + props_len + payload_len
}

/// Whether the broker can commit that publish: its Raft entry within
/// [`RAFT_ENTRY_MAX`] and, at QoS 1+, its op body within the stash's
/// [`QOS1_OP_MAX`]. One that cannot is refused with
/// [`MQTT_REASON_PACKET_TOO_LARGE`], never proposed: Clustor would never
/// commit it, so the publisher would hear nothing.
pub const fn publish_fits(qos: u8, topic_len: usize, props_len: usize, payload_len: usize) -> bool {
    publish_entry_len(qos, topic_len, props_len, payload_len) <= RAFT_ENTRY_MAX
        && (qos == 0 || publish_op_len(topic_len, props_len, payload_len) <= QOS1_OP_MAX)
}

/// The fewest bytes MQTT 5 frames a QoS 1+ PUBLISH's topic, user properties
/// and payload with: the fixed header's type byte and one remaining-length
/// byte, the topic length, the packet id and one property-length byte. A
/// User Property costs the wire a byte more than the op body's user-property
/// block (its 0x26 identifier), and no other property reaches the entry.
pub const MQTT5_PUBLISH_FRAMING_MIN: usize = 1 + 1 + 2 + 2 + 1;

/// The Maximum Packet Size the broker's MQTT 5 CONNACK advertises
/// (MQTT 5 §3.2.2.3.6): the largest packet whose PUBLISH, at any QoS, the
/// broker can always commit — its entry is at most this plus
/// [`QOS1_ENTRY_FIXED`] less [`MQTT5_PUBLISH_FRAMING_MIN`], which is
/// [`RAFT_ENTRY_MAX`].
pub const MQTT5_MAX_PACKET: usize = RAFT_ENTRY_MAX - QOS1_ENTRY_FIXED + MQTT5_PUBLISH_FRAMING_MIN;

/// SUBSCRIBE: add a subscription for the session identified by
/// `stream_hash` to `topic`. Apply-side handlers look up the local
/// session_slot by `(tenant, stream_hash)`.
///
/// Op-body: `[req_qos:u8][stream_hash:u64 LE][topic_len:u16 BE][topic]`.
pub const QOP_SUBSCRIBE: u8 = 0x04;

/// UNSUBSCRIBE: remove `topic` from the subscriptions of the session
/// identified by `stream_hash`.
///
/// Op-body: `[stream_hash:u64 LE][topic_len:u16 BE][topic]`.
pub const QOP_UNSUBSCRIBE: u8 = 0x05;

/// PUBREL: drive the QoS 2 phase transition for the publisher
/// inflight identified by `(stream_hash, packet_id)`. Tagged so the
/// publisher's PUBCOMP is gated on PUBREL durability.
///
/// Op-body: `[packet_id:u16 BE][stream_hash:u64 LE]`.
pub const QOP_PUBREL: u8 = 0x06;

/// RETAINED_CLEAR: explicit clear of `topic`'s retained payload.
/// Distinct from `QOP_PUBLISH` with empty payload so replay never has
/// to disambiguate "clear" from "empty publish".
///
/// Op-body: `[topic_len:u16 BE][topic]`.
pub const QOP_RETAINED_CLEAR: u8 = 0x07;

/// KAFKA_PRODUCE: one Kafka record batch appended to a topic-partition.
/// Tagged when `acks != 0` so the ProduceResponse is gated on quorum
/// durability; untagged (fire-and-forget) for `acks == 0`.
///
/// Op-body: `[origin:u8][origin_worker:u8][partition:u16 LE]
///           [topic_len:u16 LE][topic]
///           [records: remaining bytes — the verbatim Kafka record
///            batch (magic v2) from the ProduceRequest]`
/// ([`PRODUCE_BODY_HDR`] bytes before the topic,
/// [`encode_produce_body_hdr`] / [`decode_produce_body_hdr`]).
///
/// `origin` is the replica id of the node that ACCEPTED the produce, or
/// [`PRODUCE_ORIGIN_NONE`] when no client is waiting (`acks == 0`), and
/// `origin_worker` the id of the session worker on that node that
/// accepted it (`session_processor`'s `worker_id`;
/// [`PRODUCE_ORIGIN_NONE`] with no client). Every co-located worker
/// applies the entry — the log is every worker's — so the node alone
/// does not name the one inflight slot waiting for it.
///
/// Why it is on the wire: the batch's logical offset and its
/// idempotence verdict are both decided at APPLY, which runs on every
/// replica, but the client waiting for them is parked in an inflight
/// slot that exists only on the accepting node. Clustor strips the
/// tagged correlation before storing the entry, and the replicated slot
/// index alone cannot be matched safely — a follower may hold a live
/// slot at the same index and generation, and would stamp an offset
/// onto an unrelated client's produce. Carrying the origin makes the
/// match structural: a replica that did not originate the proposal
/// skips it outright. The body stays opaque to Clustor, which never
/// inspects it.
pub const QOP_KAFKA_PRODUCE: u8 = 0x08;

/// `origin` value meaning "no client is waiting for this batch"
/// (`acks == 0`). Chosen outside the valid replica-id range so it can
/// never collide with a real node.
pub const PRODUCE_ORIGIN_NONE: u8 = 0xFF;

/// Bytes of a `QOP_KAFKA_PRODUCE` op-body before its topic:
/// `[origin][origin_worker][partition:2][topic_len:2]`.
pub const PRODUCE_BODY_HDR: usize = 6;

/// A `QOP_KAFKA_PRODUCE` op-body's header, decoded.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct ProduceBodyHdr {
    pub origin: u8,
    pub origin_worker: u8,
    pub partition: u16,
    pub topic_len: usize,
    /// Where the records begin: past the topic.
    pub records_at: usize,
}

/// Write a `QOP_KAFKA_PRODUCE` op-body's header and topic into `out`;
/// returns the bytes written (where the records go). The caller sized
/// `out` for `PRODUCE_BODY_HDR + topic.len()` and its records.
pub fn encode_produce_body_hdr(
    out: &mut [u8],
    origin: u8,
    origin_worker: u8,
    partition: u16,
    topic: &[u8],
) -> usize {
    out[0] = origin;
    out[1] = origin_worker;
    out[2..4].copy_from_slice(&partition.to_le_bytes());
    out[4..6].copy_from_slice(&(topic.len() as u16).to_le_bytes());
    out[PRODUCE_BODY_HDR..PRODUCE_BODY_HDR + topic.len()].copy_from_slice(topic);
    PRODUCE_BODY_HDR + topic.len()
}

/// Read a `QOP_KAFKA_PRODUCE` op-body's header; `None` when `body` is
/// shorter than the header and topic it declares.
pub fn decode_produce_body_hdr(body: &[u8]) -> Option<ProduceBodyHdr> {
    if body.len() < PRODUCE_BODY_HDR {
        return None;
    }
    let topic_len = u16::from_le_bytes([body[4], body[5]]) as usize;
    let records_at = PRODUCE_BODY_HDR + topic_len;
    if records_at > body.len() {
        return None;
    }
    Some(ProduceBodyHdr {
        origin: body[0],
        origin_worker: body[1],
        partition: u16::from_le_bytes([body[2], body[3]]),
        topic_len,
        records_at,
    })
}

/// AMQP_PUBLISH: one AMQP 0-9-1 Basic.Publish body appended to the
/// routing key's message log (shared apply-side store with Kafka —
/// entries are flagged raw, so Kafka Fetch skips them and AMQP
/// Basic.Get returns them verbatim). Tagged when the channel is in
/// confirm mode so the Basic.Ack is gated on quorum durability
/// (publisher-confirms == ACK-DURABILITY); untagged otherwise.
///
/// Op-body: `[rk_len:u16 LE][routing_key][payload: remaining bytes]`.
pub const QOP_AMQP_PUBLISH: u8 = 0x09;

/// KAFKA_OFFSET: one consumer-group offset commit. Durable (offset
/// commits survive restart exactly like session records, per
/// docs/architecture/kafka_adapter.md §Consumer groups); the
/// OffsetCommitResponse is NOT gated on durability — a lost commit
/// re-consumes from the previous offset, which the at-least-once
/// contract already admits.
///
/// Op-body: `[group_len:u16 LE][group][topic_len:u16 LE][topic]
///           [partition:u16 LE][offset:i64 LE]`.
pub const QOP_KAFKA_OFFSET: u8 = 0x0A;

/// KAFKA GROUP GENERATION: the highest generation a consumer group has
/// reached. Op-body: `[group_len:u16 LE][group][generation:i32 LE]`.
///
/// Group membership is rebuilt by clients after a coordinator change,
/// which is fine — but the GENERATION must not be rebuilt with it. A
/// new coordinator starting a group again from 1 REUSES generations the
/// old one already issued, and a zombie consumer still holding one of
/// them is then accepted as current and commits offsets under it. That
/// is the failure this record prevents.
///
/// Applied as a maximum, never an assignment: replay, re-delivery and
/// out-of-order arrival all converge on the same value, and a
/// generation can only ever move forward.
pub const QOP_KAFKA_GROUP_GEN: u8 = 0x0B;

/// KAFKA GROUP MEMBER: one member's identity and its current partition
/// assignment. Op-body:
/// `[group_len:u16 LE][group][member_len:u8][member_id]`
/// `[assign_len:u16 LE][assignment]`.
///
/// Emitted only at SyncGroup, when the group has REACHED a stable
/// assignment — a group mid-rebalance is not worth preserving, and
/// replicating every intermediate state would be chatter.
///
/// What this buys: `member_join` returns an already-known member
/// without bumping the generation, so a consumer that reconnects to a
/// NEW coordinator with the same `member.id` keeps its generation and
/// its partitions instead of triggering a group-wide rebalance. Without
/// it every coordinator change costs a stop-the-world rebalance of
/// every group it hosted.
///
/// Restored members come back UNBOUND (`conn_id` is meaningless across
/// a restart); the rejoining client rebinds them.
pub const QOP_KAFKA_GROUP_MEMBER: u8 = 0x0C;

/// DELIVER: a QoS 1/2 PUBLISH the broker handed to a subscriber and is
/// now owed an acknowledgement for. Op-body (`session_replay_core`):
/// `[stream_hash:u64 LE][generation:u32 LE][packet_id:u16 BE][qos:u8]
///  [body_len:u16 LE][body]`, `body` being the encoded PUBLISH body the
/// codec sent (topic, packet id, properties, payload).
///
/// Applied by EVERY worker into its outbound delivery ledger, whatever
/// slot the entry names: the ledger has no side effects, and a worker
/// that adopts the session after its worker is lost, or a node replaying
/// its WAL after a restart, rebuilds from the log alone what the session
/// is still owed and resends it. A clean-start CONNECT forgets it.
pub const QOP_DELIVER: u8 = 0x0D;

/// DELIVER ACK: a logged delivery progressed. Op-body:
/// `[stream_hash:u64 LE][generation:u32 LE][packet_id:u16 BE][stage:u8]`,
/// stage 1 = released (a QoS 2 subscriber's PUBREC arrived and the PUBREL
/// went out), 2 = complete (PUBACK for QoS 1, PUBCOMP for QoS 2). Applies
/// to a delivery logged at its generation or an earlier one.
pub const QOP_DELIVER_ACK: u8 = 0x0E;

// ── Disconnect reasons (QOP_DISCONNECT body) ────────────────────────────────

/// Client closed the session via DISCONNECT packet (MQTT) or equivalent.
pub const QDISC_REASON_CLEAN: u8 = 0;

/// Keep-alive deadline elapsed; the broker tore down the slot.
pub const QDISC_REASON_KEEPALIVE: u8 = 1;

/// Operator / admin-driven forced disconnect.
pub const QDISC_REASON_FORCED: u8 = 2;

// ── Encoders / decoders ─────────────────────────────────────────────────────

/// Write the canonical envelope header (without the discriminator) into `dst`.
/// Returns `QPROP_HEADER_LEN` on success or `-1` if `dst` is too small.
/// Wrapper around `encode_qprop_header_v` that hardcodes V1 for ops
/// whose body shape hasn't bumped.
#[inline]
pub fn encode_qprop_header(dst: &mut [u8], op: u8, tenant: u32, session_slot: u32) -> i32 {
    encode_qprop_header_v(dst, QPROP_VERSION_V1, op, tenant, session_slot)
}

/// Version-aware variant of `encode_qprop_header`. Use this when
/// emitting an op whose body shape requires a non-V1 version
/// (currently only QOP_PUBLISH V2, see `QPROP_VERSION_V2`).
#[inline]
pub fn encode_qprop_header_v(
    dst: &mut [u8],
    version: u8,
    op: u8,
    tenant: u32,
    session_slot: u32,
) -> i32 {
    if dst.len() < QPROP_HEADER_LEN {
        return -1;
    }
    dst[0] = version;
    dst[1] = op;
    dst[2..6].copy_from_slice(&tenant.to_le_bytes());
    dst[6..10].copy_from_slice(&session_slot.to_le_bytes());
    QPROP_HEADER_LEN as i32
}

/// Decode the canonical envelope header. Returns
/// `(version, op, tenant, session_slot)` if `buf` is long enough and
/// the version is recognised; `None` otherwise.
#[inline]
pub fn decode_qprop_header(buf: &[u8]) -> Option<(u8, u8, u32, u32)> {
    if buf.len() < QPROP_HEADER_LEN {
        return None;
    }
    let version = buf[0];
    if version != QPROP_VERSION_V1 && version != QPROP_VERSION_V2 {
        return None;
    }
    let op = buf[1];
    let tenant = u32::from_le_bytes([buf[2], buf[3], buf[4], buf[5]]);
    let session_slot = u32::from_le_bytes([buf[6], buf[7], buf[8], buf[9]]);
    Some((version, op, tenant, session_slot))
}

/// Result of peeling a Quantum proposal body received on
/// `MSG_COMMITTED_ENTRY`. `op_body_offset` points into the original
/// buffer at the first byte of the op-specific body (after the
/// canonical header).
#[derive(Clone, Copy, Debug)]
pub struct PeeledQProp {
    pub version: u8,
    pub op: u8,
    pub tenant: u32,
    pub session_slot: u32,
    pub op_body_offset: usize,
}

/// Peel a Quantum proposal body. Returns `None` if the canonical
/// header is truncated or the version is unsupported. Call this on
/// the body half of a `MSG_COMMITTED_ENTRY` envelope (after the
/// `[term:u64][index:u64]` prefix is stripped) — Clustor's tagged-
/// proposal handler strips any `correlation_id` upstream so the body
/// at this point is the canonical envelope for both tagged and
/// untagged proposals.
pub fn peel_qprop(buf: &[u8]) -> Option<PeeledQProp> {
    let (version, op, tenant, session_slot) = decode_qprop_header(buf)?;
    Some(PeeledQProp {
        version,
        op,
        tenant,
        session_slot,
        op_body_offset: QPROP_HEADER_LEN,
    })
}
