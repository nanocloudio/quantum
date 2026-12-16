// MQTT 3.1.1 PIC Module
//
// Implements a minimal MQTT 3.1.1 client over TCP. QoS 0 only.
// Connects to a broker, subscribes to one topic, publishes events,
// and forwards received messages to an output channel.
//
// # Channels
//
// - in[0]: net_in — from IP module (net_proto TLV frames)
// - in[1]: app_in — from the app (framed messages to PUBLISH)
// - out[0]: net_out — to IP module (net_proto TLV frames)
// - out[1]: app_out — to the app (received PUBLISH payloads)
//
// # Channel Wire Protocol (mqtt <-> app)
//
// Both directions carry one message per channel record:
//
//   [0]        topic_len: u8
//   [1..N]     topic: [u8; topic_len]
//   [N..]      payload (opaque; e.g. a 32-byte EventHeader + event body)
//
// This module does not parse the payload. On app_in, topic_len must be
// non-zero and the payload non-empty; on app_out, the topic is the one the
// message was published on.
//
// # Topic prefix (`topic_prefix`, provisionable)
//
// With `topic_prefix` empty (the default) every topic is absolute and used
// verbatim, as before. With it set, every topic the graph names or sees is
// RELATIVE to it, so the application never knows its namespace:
//
// - the SUBSCRIBE filters are `topic_prefix + subscribe_topic` (and
//   `topic_prefix + subscribe_topic2`); a subscribe topic may hold wildcards
//   but must not start with `/`;
// - an app_in frame's topic is relative: it is published on
//   `topic_prefix + topic`. A relative topic holding `#` or `+`, or starting
//   with `/`, is refused (dropped and logged, throttled);
// - an app_out frame's topic is the received topic with the prefix stripped;
//   a message whose topic is not under the prefix is dropped (and logged,
//   throttled), so the application only ever sees relative topics.
//
// The prefix is concatenated as is: give it its trailing `/`. It must hold
// no `#` or `+`, fit MAX_TOPIC_PREFIX_LEN bytes, and leave the SUBSCRIBE
// packet within the TX buffer; otherwise the module refuses to construct.
//
// `publish_retain` (default 0) sets the RETAIN flag on every PUBLISH. The
// app_in frame has no flag byte, so retain is per instance, not per message.
// Retained messages the broker holds arrive on app_out after SUBSCRIBE like
// any other (the RETAIN bit of a received PUBLISH is not surfaced).
//
// # State Machine
//
//   Init -> Connecting -> WaitConnect -> MqttConnect ->
//   WaitConnack -> Subscribe -> WaitSuback -> Running -> Reconnect
//
// # MQTT Packets (QoS 0 subset)
//
// - CONNECT (0x10): Protocol "MQTT" v4, Clean Session, keepalive, client_id
// - CONNACK (0x20): Verify return code == 0
// - SUBSCRIBE (0x82): Packet ID, one topic filter + QoS 0
// - SUBACK (0x90): Verify granted QoS
// - PUBLISH (0x30): QoS 0, no packet ID, topic + payload
// - PINGREQ (0xC0): 2 bytes, sent every keepalive_s
// - PINGRESP (0xD0): 2 bytes, ignored
// - DISCONNECT (0xE0): 2 bytes (not used — we send CMD_CLOSE)

#![cfg_attr(not(feature = "host-test"), no_std)]

use core::ffi::c_void;

use abi::SyscallTable;
use fluxor_abi as abi;

use fluxor_rt::*;

// ============================================================================
// Constants
// ============================================================================

// Net protocol message types (downstream: IP → consumer)
const NET_MSG_DATA: u8 = 0x02;
const NET_MSG_CLOSED: u8 = 0x03;
const NET_MSG_CONNECTED: u8 = 0x05;
const NET_MSG_ERROR: u8 = 0x06;

// Net protocol command types (upstream: consumer → IP)
const NET_CMD_SEND: u8 = 0x11;
const NET_CMD_CLOSE: u8 = 0x12;

// The dial: the broker's authority travels on the record, and the
// provider resolves a name.
use abi::contracts::net::net_proto::{
    connected_parts, error_parts, CMD_CONNECT_TO as NET_CMD_CONNECT_TO, CONNECT_TO_MAX,
    REQUESTER_TAG_NONE,
};

#[path = "../../common/authority.rs"]
pub mod authority;
use authority::{Authority, PORT_MQTT};

/// `topic_prefix` rules and the SUBSCRIBE / PUBLISH packets on prefixed
/// topics; host-tested (`tests/harness/src/mqtt_topic_tests.rs`).
pub mod mqtt_topic {
    include!("../../common/cores/mqtt_topic_core.rs");
}

// Buffer sizes
/// One outbound MQTT packet. 256 bytes held any app frame (<= CHAN_BUF_SIZE)
/// as a PUBLISH; the extra MAX_TOPIC_PREFIX_LEN keeps that true with the
/// longest topic prefix in front of its topic.
const TX_BUF_SIZE: usize = 256 + MAX_TOPIC_PREFIX_LEN;
/// Reassembly buffer. Sized to hold a full MAX_DATA_FRAGMENT (1460) TCP segment
/// plus headroom, because TCP legitimately coalesces several small MQTT packets
/// into one fragment — failing on those would reconnect on valid traffic.
const RX_BUF_SIZE: usize = 2048;
const CHAN_BUF_SIZE: usize = 192;
const NET_BUF_SIZE: usize = 1600; // > one TCP MSS (~1460) so a full segment fits

// Param layout sizes
const MAX_CLIENT_ID_LEN: usize = 32;
const MAX_TOPIC_LEN: usize = 96;
/// Longest `topic_prefix` (`t/<16 hex>/devices/<name>/` with a 63-byte
/// Kubernetes name is 91 bytes). A provisioned `str` may be up to 255 bytes;
/// a longer prefix than this is refused at construct, not truncated.
const MAX_TOPIC_PREFIX_LEN: usize = 128;

// Timeouts
const CONNECT_TIMEOUT_MS: u64 = 10000;
const CONNACK_TIMEOUT_MS: u64 = 10000;
const SUBACK_TIMEOUT_MS: u64 = 10000;

// Reconnect backoff
const BACKOFF_INIT_MS: u64 = 5000;
const BACKOFF_MAX_MS: u64 = 60000;
/// The redial after a connect answered `RETRY`: the provider is not ready
/// yet (a client identity still being certified) and says to ask again, so
/// the backoff is not grown; the answer that will succeed comes soon after
/// the provider is ready.
const RETRY_REDIAL_MS: u64 = 1000;

// MQTT packet types (high nibble of first byte)
const MQTT_CONNECT: u8 = 0x10;
const MQTT_CONNACK: u8 = 0x20;
const MQTT_SUBACK: u8 = 0x90;
const MQTT_PINGREQ: u8 = 0xC0;
const MQTT_PINGRESP: u8 = 0xD0;

// ============================================================================
// Parameter Definitions
// ============================================================================

mod params_def {
    use super::p_u8;
    use super::ptr_copy;
    use super::MqttState;
    use super::MAX_CLIENT_ID_LEN;
    use super::MAX_TOPIC_LEN;
    use super::MAX_TOPIC_PREFIX_LEN;

    fluxor_rt::define_params! {
        MqttState;

        // Tags 1 and 2 are retired.
        // The broker, `host[:port]`; the port defaults to 1883.
        8, authority, str, 0
            => |s, d, len| {
                if len > 0 {
                    s.authority.set(core::slice::from_raw_parts(d, len));
                }
            };

        3, keepalive_s, u8, 60
            => |s, d, len| { s.keepalive_s = p_u8(d, len, 0, 60); };

        4, client_id, str, 0
            => |s, d, len| {
                let n = if len > MAX_CLIENT_ID_LEN { MAX_CLIENT_ID_LEN } else { len };
                s.client_id_len = n as u8;
                if n > 0 {
                    ptr_copy(s.client_id.as_mut_ptr(), d, n);
                }
            };

        5, subscribe_topic, str, 0
            => |s, d, len| {
                let n = if len > MAX_TOPIC_LEN { MAX_TOPIC_LEN } else { len };
                s.subscribe_topic_len = n as u8;
                if n > 0 {
                    ptr_copy(s.subscribe_topic.as_mut_ptr(), d, n);
                }
            };

        6, publish_topic, str, 0
            => |s, d, len| {
                let n = if len > MAX_TOPIC_LEN { MAX_TOPIC_LEN } else { len };
                s.publish_topic_len = n as u8;
                if n > 0 {
                    ptr_copy(s.publish_topic.as_mut_ptr(), d, n);
                }
            };

        // Optional second subscribe filter, sent in the same SUBSCRIBE packet
        // (MQTT allows many (filter, qos) pairs). Lets one node subscribe to a
        // per-node inbox AND a shared broadcast topic (e.g. sector/presence)
        // without a wildcard that would over-deliver other nodes' traffic.
        7, subscribe_topic2, str, 0
            => |s, d, len| {
                let n = if len > MAX_TOPIC_LEN { MAX_TOPIC_LEN } else { len };
                s.subscribe_topic2_len = n as u8;
                if n > 0 {
                    ptr_copy(s.subscribe_topic2.as_mut_ptr(), d, n);
                }
            };

        // Prefix every topic is relative to (see the module header), e.g.
        // `t/0123456789abcdef/devices/sensor-1/`; per board, so typically
        // `${provision:mqtt.topic_prefix}`. Empty: topics are absolute.
        // Never truncated: an oversize value is flagged and refused at
        // construct.
        9, topic_prefix, str, 0, max MAX_TOPIC_PREFIX_LEN
            => |s, d, len| {
                if len > MAX_TOPIC_PREFIX_LEN {
                    s.topic_prefix_oversize = 1;
                    s.topic_prefix_len = 0;
                } else {
                    s.topic_prefix_oversize = 0;
                    s.topic_prefix_len = len as u8;
                    if len > 0 {
                        ptr_copy(s.topic_prefix.as_mut_ptr(), d, len);
                    }
                }
            };

        // 1: every PUBLISH carries the RETAIN flag (the broker keeps the
        // last message per topic for later subscribers). 0: none does.
        10, publish_retain, u8, 0, range 0..=1
            => |s, d, len| { s.publish_retain = p_u8(d, len, 0, 0); };
    }
}

// ============================================================================
// State Machine
// ============================================================================

/// MQTT 3.1.1 connection lifecycle phases.
#[repr(u8)]
#[derive(Clone, Copy, PartialEq)]
enum MqttPhase {
    Init = 0,
    Connecting = 1,
    WaitConnect = 2,
    MqttConnect = 3,
    WaitConnack = 4,
    Subscribe = 5,
    WaitSuback = 6,
    Running = 7,
    Reconnect = 8,
    Error = 255,
}

// ============================================================================
// State Struct
// ============================================================================

#[repr(C)]
struct MqttState {
    syscalls: *const SyscallTable,
    app_in_chan: i32,
    app_out_chan: i32,
    net_in_chan: i32,
    net_out_chan: i32,

    // Connection params
    authority: Authority,
    keepalive_s: u8,
    client_id_len: u8,
    subscribe_topic_len: u8,
    subscribe_topic2_len: u8,
    publish_topic_len: u8,
    /// Bytes of `topic_prefix`; 0 = topics are absolute.
    topic_prefix_len: u8,
    /// 1 when the `topic_prefix` param exceeded MAX_TOPIC_PREFIX_LEN.
    topic_prefix_oversize: u8,
    /// 1 = PUBLISH with the RETAIN flag.
    publish_retain: u8,
    /// Messages refused for their topic (bad relative topic, not under the
    /// prefix, too large); throttles the log to the 1st and every 256th.
    topic_refusals: u16,
    /// The connection identifier, as the net contract carries it: `u16` little
    /// endian, in both directions. It was a `u8` here, which meant every
    /// `CMD_SEND` wrote a one-byte id where the platform reads two — so the
    /// platform read the id's low byte plus the payload's first byte as the
    /// connection, matched nothing, and dropped the send. The connection
    /// opened, nothing was ever transmitted on it, and the failure looked
    /// exactly like an unresponsive broker.
    conn_id: u16,
    /// 1 once `MSG_CONNECTED` established the TCP connection — connection
    /// PRESENCE tracked separately from `conn_id`'s value because IP may assign
    /// conn_id 0 (keying off `conn_id != 0` would leak the first connection).
    conn_present: u8,

    // State machine
    phase: MqttPhase,
    retry_count: u8,
    /// 1 while connects are answered `RETRY`: said once, not per redial.
    deferred: u8,
    packet_id: u16,

    // Timing
    state_start_ms: u64,
    last_ping_ms: u64,
    last_activity_ms: u64,
    reconnect_at_ms: u64,
    backoff_ms: u64,

    // RX reassembly (MQTT framing over net data)
    rx_have: u16,
    /// Bytes still to pass over of a packet larger than `rx_buf`.
    rx_skip: u32,
    _rx_pad: u16,

    // TX tracking
    tx_len: u16,
    tx_sent: u16,

    // Module-scope telemetry: cumulative byte counters + last emit timestamp
    // (cadence gated on the wallclock since mqtt has no per-step counter).
    tlm: TlmCounters,
    tlm_last_ms: u64,

    // Strings
    client_id: [u8; MAX_CLIENT_ID_LEN],
    subscribe_topic: [u8; MAX_TOPIC_LEN],
    subscribe_topic2: [u8; MAX_TOPIC_LEN],
    publish_topic: [u8; MAX_TOPIC_LEN],
    topic_prefix: [u8; MAX_TOPIC_PREFIX_LEN],

    // Buffers
    tx_buf: [u8; TX_BUF_SIZE],
    rx_buf: [u8; RX_BUF_SIZE],
    chan_buf: [u8; CHAN_BUF_SIZE],
    net_buf: [u8; NET_BUF_SIZE],
}

// ============================================================================
// Helpers
// ============================================================================

#[inline(always)]
unsafe fn millis(s: &MqttState) -> u64 {
    dev_millis(&*s.syscalls)
}

#[inline(always)]
unsafe fn log_msg(s: &MqttState, msg: &[u8]) {
    dev_log(&*s.syscalls, 3, msg.as_ptr(), msg.len());
}

#[inline(always)]
unsafe fn log_err(s: &MqttState, msg: &[u8]) {
    dev_log(&*s.syscalls, 1, msg.as_ptr(), msg.len());
}

/// Encode a u16 value as MQTT remaining length (1-2 bytes for values < 16384).
/// Returns number of bytes written.
#[inline(always)]
unsafe fn encode_remaining_length(buf: *mut u8, mut len: usize) -> usize {
    let mut offset = 0;
    loop {
        let mut byte = (len & 0x7F) as u8;
        len >>= 7;
        if len > 0 {
            byte |= 0x80;
        }
        *buf.add(offset) = byte;
        offset += 1;
        if len == 0 {
            break;
        }
    }
    offset
}

/// Decode MQTT remaining length from buffer.
/// Returns (value, bytes_consumed). Returns (0, 0) if incomplete.
#[inline(always)]
unsafe fn decode_remaining_length(buf: *const u8, available: usize) -> (usize, usize) {
    let mut value: usize = 0;
    let mut multiplier: usize = 1;
    let mut i = 0;
    loop {
        if i >= available || i >= 4 {
            return (0, 0); // incomplete
        }
        let byte = *buf.add(i);
        value += (byte & 0x7F) as usize * multiplier;
        multiplier *= 128;
        i += 1;
        if (byte & 0x80) == 0 {
            return (value, i);
        }
    }
}

/// Copy bytes using pointer arithmetic (no bounds checks).
#[inline(always)]
unsafe fn ptr_copy(dst: *mut u8, src: *const u8, n: usize) {
    let mut i = 0;
    while i < n {
        *dst.add(i) = *src.add(i);
        i += 1;
    }
}

/// Write MQTT UTF-8 string (2-byte length prefix + string bytes).
/// Returns bytes written.
#[inline(always)]
unsafe fn write_mqtt_string(buf: *mut u8, s: *const u8, len: usize) -> usize {
    *buf = (len >> 8) as u8;
    *buf.add(1) = (len & 0xFF) as u8;
    ptr_copy(buf.add(2), s, len);
    2 + len
}

/// Count a message refused for its topic; true when this one should be
/// logged (the first, then every 256th), so a misbehaving peer or
/// application cannot flood the log.
#[inline(always)]
fn note_topic_refusal(s: &mut MqttState) -> bool {
    let log = s.topic_refusals & 0xFF == 0;
    s.topic_refusals = s.topic_refusals.wrapping_add(1);
    log
}

// ============================================================================
// MQTT Packet Builders
// ============================================================================

/// Build CONNECT packet in tx_buf. Returns total packet length.
unsafe fn build_connect(s: &mut MqttState) -> usize {
    let buf = s.tx_buf.as_mut_ptr();

    // Variable header: protocol name + level + flags + keepalive = 10 bytes
    // Payload: client_id string
    let payload_len = 2 + s.client_id_len as usize;
    let remaining = 10 + payload_len;

    let mut offset = 0;
    // Fixed header
    *buf.add(offset) = MQTT_CONNECT;
    offset += 1;
    offset += encode_remaining_length(buf.add(offset), remaining);

    // Protocol name "MQTT"
    offset += write_mqtt_string(buf.add(offset), b"MQTT".as_ptr(), 4);
    // Protocol level (4 = MQTT 3.1.1)
    *buf.add(offset) = 4;
    offset += 1;
    // Connect flags: Clean Session (bit 1)
    *buf.add(offset) = 0x02;
    offset += 1;
    // Keep alive (big-endian)
    *buf.add(offset) = 0;
    *buf.add(offset + 1) = s.keepalive_s;
    offset += 2;

    // Payload: client_id
    offset += write_mqtt_string(
        buf.add(offset),
        s.client_id.as_ptr(),
        s.client_id_len as usize,
    );

    offset
}

/// Build SUBSCRIBE packet in tx_buf: one filter per configured subscribe
/// topic, each `topic_prefix ++ topic` (the prefix is empty unless
/// configured). Returns total packet length; module_new refused a
/// configuration whose packet would not fit tx_buf.
unsafe fn build_subscribe(s: &mut MqttState) -> usize {
    s.packet_id = s.packet_id.wrapping_add(1);
    if s.packet_id == 0 {
        s.packet_id = 1;
    }
    mqtt_topic::write_subscribe(
        &mut s.tx_buf,
        s.packet_id,
        &s.topic_prefix[..s.topic_prefix_len as usize],
        &s.subscribe_topic[..s.subscribe_topic_len as usize],
        &s.subscribe_topic2[..s.subscribe_topic2_len as usize],
    )
}

/// Build a QoS 0 PUBLISH in tx_buf from the app frame in chan_buf
/// (`[topic_len][topic][payload]`, `msg_len` bytes, already validated), on
/// topic `topic_prefix ++ topic`, with RETAIN as `publish_retain` says.
/// Returns total packet length, or 0 if it won't fit.
unsafe fn build_publish(s: &mut MqttState, msg_len: usize) -> usize {
    let topic_len = s.chan_buf[0] as usize;
    mqtt_topic::write_publish(
        &mut s.tx_buf,
        &s.topic_prefix[..s.topic_prefix_len as usize],
        &s.chan_buf[1..1 + topic_len],
        &s.chan_buf[1 + topic_len..msg_len],
        s.publish_retain != 0,
    )
}

/// Build PINGREQ packet (always 2 bytes).
#[inline(always)]
unsafe fn build_pingreq(buf: *mut u8) -> usize {
    *buf = MQTT_PINGREQ;
    *buf.add(1) = 0;
    2
}

// ============================================================================
// Net send helper (CMD_SEND via channel framing)
// ============================================================================

/// Try to send tx_buf[tx_sent..tx_len] via CMD_SEND frames on net_out.
/// Returns true if all sent.
unsafe fn flush_tx(s: &mut MqttState) -> bool {
    if s.tx_sent >= s.tx_len {
        return true;
    }
    if s.net_out_chan < 0 {
        return false;
    }
    let sys = &*s.syscalls;
    let remaining = (s.tx_len - s.tx_sent) as usize;
    // Max data per frame: net_buf - frame_hdr(3) - conn_id(2)
    let max_data = NET_BUF_SIZE - NET_FRAME_HDR - 2;
    let to_send = if remaining < max_data {
        remaining
    } else {
        max_data
    };
    if to_send == 0 {
        return true;
    }

    // Build CMD_SEND payload: [conn_id: u16 LE][data...]
    let scratch = s.net_buf.as_mut_ptr();
    // Assemble payload starting at scratch[NET_FRAME_HDR]
    // net_write_frame will place header at scratch[0..3], payload at scratch[3..]
    // So we build a temporary payload buffer
    let payload_ptr = scratch.add(NET_FRAME_HDR);
    let id = s.conn_id.to_le_bytes();
    *payload_ptr = id[0];
    *payload_ptr.add(1) = id[1];
    let src = s.tx_buf.as_ptr().add(s.tx_sent as usize);
    let mut i = 0;
    while i < to_send {
        *payload_ptr.add(2 + i) = *src.add(i);
        i += 1;
    }
    let payload_len = 2 + to_send;

    // Write frame header manually to keep it in one buffer
    let len_le = (payload_len as u16).to_le_bytes();
    *scratch = NET_CMD_SEND;
    *scratch.add(1) = len_le[0];
    *scratch.add(2) = len_le[1];
    let total = NET_FRAME_HDR + payload_len;

    let written = (sys.channel_write)(s.net_out_chan, scratch, total);
    if written > 0 {
        s.tx_sent += to_send as u16;
        s.tlm.bytes_out = s.tlm.bytes_out.wrapping_add(to_send as u32);
    }
    s.tx_sent >= s.tx_len
}

/// Module-scope telemetry: emit cumulative `bytes_in` / `bytes_out` counters to
/// the `observe` collector when the telemetry port is wired (no-op otherwise),
/// at a ~5s wallclock cadence. Metric ids follow `[observability].metrics`
/// order: 0 = bytes_in, 1 = bytes_out. Counter semantics are monotonic, so the
/// deltas are NOT reset here.
#[inline(never)]
unsafe fn maybe_emit_telemetry(s: &mut MqttState) {
    let sys = &*s.syscalls;
    // Ring-based emission (§5.2): zero-cost when no consumer is subscribed.
    if !dev_telemetry_enabled(sys) {
        return;
    }
    let now = dev_millis(sys);
    if now.wrapping_sub(s.tlm_last_ms) < 5000 {
        return;
    }
    s.tlm_last_ms = now;
    let me = dev_self_index(sys);
    if me < 0 {
        return;
    }
    let midx = me as u16;
    let t = dev_micros(sys);
    let counter = abi::contracts::telemetry::METRIC_COUNTER;
    dev_telemetry_metric(sys, -1, midx, t, counter, 0, s.tlm.bytes_in as u64);
    dev_telemetry_metric(sys, -1, midx, t, counter, 1, s.tlm.bytes_out as u64);
}

/// Start sending: set tx_len and tx_sent=0, attempt initial flush.
#[inline(always)]
unsafe fn start_send(s: &mut MqttState, len: usize) -> bool {
    s.tx_len = len as u16;
    s.tx_sent = 0;
    flush_tx(s)
}

// ============================================================================
// RX Processing
// ============================================================================

/// Process a complete MQTT packet from rx_buf.
/// Returns bytes consumed, or 0 if incomplete — or if the packet ended the
/// connection, which empties rx_buf with it.
unsafe fn process_rx_packet(s: &mut MqttState) -> usize {
    let have = s.rx_have as usize;
    if have < 2 {
        return 0;
    }

    let buf = s.rx_buf.as_ptr();
    let pkt_type = *buf & 0xF0;

    // Decode remaining length
    let (rem_len, rl_bytes) = decode_remaining_length(buf.add(1), have - 1);
    if rl_bytes == 0 {
        return 0; // incomplete remaining length
    }

    let total = 1 + rl_bytes + rem_len;
    if have < total {
        return 0; // incomplete packet
    }

    let var_start = 1 + rl_bytes;

    match pkt_type {
        MQTT_CONNACK => {
            // CONNACK: [session_present, return_code]
            if rem_len >= 2 {
                let rc = *buf.add(var_start + 1);
                if rc == 0 {
                    log_msg(s, b"[mqtt] connack ok");
                    if s.phase == MqttPhase::WaitConnack {
                        s.phase = MqttPhase::Subscribe;
                    }
                } else {
                    log_err(s, b"[mqtt] connack rejected");
                    enter_reconnect(s);
                }
            }
        }
        MQTT_SUBACK => {
            // SUBACK: [packet_id(2), return_code...]
            if rem_len >= 3 {
                let granted_qos = *buf.add(var_start + 2);
                if granted_qos <= 2 {
                    log_msg(s, b"[mqtt] suback ok");
                    if s.phase == MqttPhase::WaitSuback {
                        s.phase = MqttPhase::Running;
                        s.last_ping_ms = millis(s);
                        s.last_activity_ms = s.last_ping_ms;
                        s.backoff_ms = BACKOFF_INIT_MS;
                    }
                } else {
                    log_err(s, b"[mqtt] sub rejected");
                    enter_reconnect(s);
                }
            }
        }
        0x30 => {
            // PUBLISH (QoS 0): [topic_len(2), topic, payload]
            if rem_len >= 2 {
                let topic_len_hi = *buf.add(var_start) as usize;
                let topic_len_lo = *buf.add(var_start + 1) as usize;
                let topic_len = (topic_len_hi << 8) | topic_len_lo;
                let topic_start = var_start + 2;

                if topic_len + 2 <= rem_len {
                    let payload_start = topic_start + topic_len;
                    let payload_len = rem_len - 2 - topic_len;

                    // With a prefix, deliver the topic relative to it; a
                    // topic outside it is not this board's and is dropped.
                    let mut topic_start = topic_start;
                    let mut topic_len = topic_len;
                    let mut deliver = true;
                    let prefix_len = s.topic_prefix_len as usize;
                    if prefix_len > 0 {
                        let t = core::slice::from_raw_parts(buf.add(topic_start), topic_len);
                        if let Some(rel) =
                            mqtt_topic::strip_prefix(t, &s.topic_prefix[..prefix_len])
                        {
                            topic_start += prefix_len;
                            topic_len = rel.len();
                        } else {
                            deliver = false;
                            if note_topic_refusal(s) {
                                log_err(s, b"[mqtt] dropped a message outside topic_prefix");
                            }
                        }
                    }

                    // Write framed message to out_chan:
                    //   [topic_len:u8][topic][payload]
                    if deliver && s.app_out_chan >= 0 && topic_len <= 255 {
                        let total_frame = 1 + topic_len + payload_len;
                        if total_frame <= CHAN_BUF_SIZE {
                            let cb = s.chan_buf.as_mut_ptr();
                            *cb = topic_len as u8;
                            ptr_copy(cb.add(1), buf.add(topic_start), topic_len);
                            ptr_copy(cb.add(1 + topic_len), buf.add(payload_start), payload_len);

                            let sys = &*s.syscalls;
                            let poll = (sys.channel_poll)(s.app_out_chan, POLL_OUT);
                            if poll > 0 && ((poll as u32) & POLL_OUT) != 0 {
                                (sys.channel_write)(s.app_out_chan, cb, total_frame);
                            }
                            // If channel not ready, drop this message (QoS 0)
                        }
                    }
                }
            }
            s.last_activity_ms = millis(s);
        }
        MQTT_PINGRESP => {
            // PINGRESP — just note activity
            s.last_activity_ms = millis(s);
        }
        _ => {
            // Ignore unknown packet types
        }
    }

    // A refused CONNACK or SUBACK left for a redial: the bytes went with the
    // connection, and there is nothing of them to consume.
    if s.conn_present == 0 {
        return 0;
    }
    total
}

/// Process every complete packet in rx_buf.
unsafe fn drain_rx(s: &mut MqttState) {
    loop {
        let consumed = process_rx_packet(s);
        if consumed == 0 {
            return;
        }
        compact_rx(s, consumed);
    }
}

/// Take one segment of the connection's byte stream, processing packets as
/// they complete. A packet larger than rx_buf is passed over whole — this
/// client cannot hold it, and leaving the connection over it would meet it
/// again on every redial (a retained message is sent on each SUBSCRIBE).
unsafe fn take_segment(s: &mut MqttState, mut src: *const u8, mut len: usize) {
    while len > 0 {
        if s.rx_skip > 0 {
            let n = len.min(s.rx_skip as usize);
            s.rx_skip -= n as u32;
            src = src.add(n);
            len -= n;
            continue;
        }
        let have = s.rx_have as usize;
        let n = len.min(RX_BUF_SIZE - have);
        ptr_copy(s.rx_buf.as_mut_ptr().add(have), src, n);
        s.rx_have = (have + n) as u16;
        src = src.add(n);
        len -= n;
        drain_rx(s);
        if s.conn_present == 0 {
            return;
        }
        if (s.rx_have as usize) < RX_BUF_SIZE {
            continue;
        }
        // Full, and no packet in it is complete: the one at the front is
        // larger than the buffer.
        let (rem_len, rl_bytes) =
            decode_remaining_length(s.rx_buf.as_ptr().add(1), RX_BUF_SIZE - 1);
        if rl_bytes == 0 {
            log_err(s, b"[mqtt] malformed packet length; dropping connection");
            enter_reconnect(s);
            return;
        }
        log_err(s, b"[mqtt] skipped a packet larger than the receive buffer");
        s.rx_skip = (1 + rl_bytes + rem_len - RX_BUF_SIZE) as u32;
        s.rx_have = 0;
    }
}

/// Read from net_in channel, extract MSG_DATA payloads into rx_buf, process MQTT packets.
/// Also handles MSG_CLOSED and MSG_ERROR frames.
unsafe fn handle_rx(s: &mut MqttState) {
    if s.net_in_chan < 0 {
        return;
    }
    let sys = &*s.syscalls;

    // Poll net_in for data
    let poll = (sys.channel_poll)(s.net_in_chan, POLL_IN);
    if poll <= 0 || ((poll as u32) & POLL_IN) == 0 {
        return;
    }

    let nbuf = s.net_buf.as_mut_ptr();
    // A frame larger than our scratch is dropped whole, so the channel stays
    // frame-aligned, and its full payload length is reported so a truncated
    // segment is detected rather than parsed.
    let (msg_type, payload_len, full) =
        net_read_frame_sized(sys, s.net_in_chan, nbuf, NET_BUF_SIZE);

    // Established-stream isolation: only act on frames for OUR connection.
    if matches!(msg_type, NET_MSG_DATA | NET_MSG_CLOSED | NET_MSG_ERROR)
        && payload_len >= 2
        && u16::from_le_bytes([*nbuf.add(NET_FRAME_HDR), *nbuf.add(NET_FRAME_HDR + 1)]) != s.conn_id
    {
        return;
    }

    if msg_type == NET_MSG_CLOSED || msg_type == NET_MSG_ERROR {
        log_err(s, b"[mqtt] connection lost");
        enter_reconnect(s); // CMD_CLOSE + state reset + backoff
        return;
    }

    if msg_type == NET_MSG_DATA && payload_len > 2 {
        // Payload: [conn_id: u16 LE][data...]. A net-level truncation
        // (`full > payload_len`, a frame bigger than our scratch) means the
        // byte stream is unrecoverable.
        if full > payload_len {
            log_err(s, b"[mqtt] truncated segment; dropping connection");
            enter_reconnect(s);
            return;
        }
        let data_len = payload_len - 2;

        s.tlm.bytes_in = s.tlm.bytes_in.wrapping_add(data_len as u32);
        s.last_activity_ms = millis(s);
        // Skip the frame header and conn_id.
        take_segment(s, nbuf.add(NET_FRAME_HDR + 2), data_len);
    }
}

/// Compact rx_buf by removing `consumed` bytes from the front.
#[inline(always)]
unsafe fn compact_rx(s: &mut MqttState, consumed: usize) {
    let remaining = s.rx_have as usize - consumed;
    if remaining > 0 {
        let buf = s.rx_buf.as_mut_ptr();
        let mut i = 0;
        while i < remaining {
            *buf.add(i) = *buf.add(consumed + i);
            i += 1;
        }
    }
    s.rx_have = remaining as u16;
}

/// Check app_in_chan for messages to publish.
unsafe fn handle_tx_from_channel(s: &mut MqttState) {
    // Don't read channel if we still have unsent data
    if s.tx_sent < s.tx_len && !flush_tx(s) {
        return;
    }

    let sys = &*s.syscalls;
    if s.app_in_chan < 0 {
        return;
    }

    let poll = (sys.channel_poll)(s.app_in_chan, POLL_IN);
    if poll <= 0 || ((poll as u32) & POLL_IN) == 0 {
        return;
    }

    // Read framed message: [topic_len:u8][topic][EventHeader+payload]
    let rc = (sys.channel_read)(s.app_in_chan, s.chan_buf.as_mut_ptr(), CHAN_BUF_SIZE);
    if rc <= 1 {
        return;
    }
    let msg_len = rc as usize;

    let cb = s.chan_buf.as_ptr();
    let topic_len = *cb as usize;
    if topic_len == 0 || 1 + topic_len >= msg_len {
        return; // Invalid framing
    }

    let topic_ptr = cb.add(1);

    // The topic is `topic_prefix ++ the frame's topic`. Without a prefix the
    // frame's topic is absolute and published as-is; with one it is
    // relative and must not escape or widen the prefix.
    let prefix_len = s.topic_prefix_len as usize;
    if prefix_len > 0
        && !mqtt_topic::relative_publish_topic_ok(core::slice::from_raw_parts(topic_ptr, topic_len))
    {
        if note_topic_refusal(s) {
            log_err(
                s,
                b"[mqtt] refused a publish: relative topic holds # or + or starts with /",
            );
        }
        return;
    }
    let pkt_len = build_publish(s, msg_len);

    if pkt_len > 0 {
        start_send(s, pkt_len);
    } else if note_topic_refusal(s) {
        log_err(s, b"[mqtt] refused a publish: packet exceeds the TX buffer");
    }
}

/// Send PINGREQ if keepalive interval elapsed.
unsafe fn handle_keepalive(s: &mut MqttState) {
    if s.keepalive_s == 0 {
        return;
    }

    let now = millis(s);
    let interval_ms = (s.keepalive_s as u64) * 1000;
    // Send ping at 75% of keepalive interval to stay ahead
    let ping_interval = interval_ms * 3 / 4;

    if now.wrapping_sub(s.last_ping_ms) >= ping_interval {
        // Only send if tx_buf is free
        if s.tx_sent >= s.tx_len {
            let len = build_pingreq(s.tx_buf.as_mut_ptr());
            start_send(s, len);
            s.last_ping_ms = now;
        }
    }

    // Check for broker silence (2x keepalive = dead)
    if now.wrapping_sub(s.last_activity_ms) >= interval_ms * 2 {
        log_err(s, b"[mqtt] broker timeout");
        enter_reconnect(s);
    }
}

/// Check net_in for MSG_CLOSED/MSG_ERROR (connection health).
unsafe fn check_net_health(s: &mut MqttState) {
    if s.net_in_chan < 0 {
        return;
    }
    let sys = &*s.syscalls;
    let poll = (sys.channel_poll)(s.net_in_chan, POLL_IN);
    if poll <= 0 || ((poll as u32) & POLL_IN) == 0 {}
    // Peek: if there's a frame, handle_rx will process it on next tick.
    // We don't consume here to avoid losing data frames.
}

// ============================================================================
// Transition to reconnect
// ============================================================================

unsafe fn enter_reconnect(s: &mut MqttState) {
    enter_reconnect_after(s, None);
}

/// Answers to a dial this client gave up on (timed out, or left for a
/// redial) still arrive while it waits to dial again. Each is taken off
/// `net_in` here, so the next dial reads its own answer and never an
/// earlier one's: a late `MSG_CONNECTED` of this client's is closed — an
/// unclaimed session would hold the provider's slot — and anything else of
/// a connection no longer held is dropped.
unsafe fn drain_abandoned(s: &mut MqttState) {
    if s.net_in_chan < 0 {
        return;
    }
    let sys = &*s.syscalls;
    loop {
        let poll = (sys.channel_poll)(s.net_in_chan, POLL_IN);
        if poll <= 0 || ((poll as u32) & POLL_IN) == 0 {
            return;
        }
        let nbuf = s.net_buf.as_mut_ptr();
        let (msg_type, payload_len) = net_read_frame(sys, s.net_in_chan, nbuf, NET_BUF_SIZE);
        if msg_type == 0 {
            return;
        }
        if msg_type != NET_MSG_CONNECTED || s.net_out_chan < 0 {
            continue;
        }
        let pl = core::slice::from_raw_parts(nbuf.add(NET_FRAME_HDR) as *const u8, payload_len);
        let Some(c) = connected_parts(pl) else {
            continue;
        };
        if c.requester_tag != REQUESTER_TAG_NONE && c.requester_tag != dev_requester_tag(sys) {
            continue;
        }
        let close = c.conn_id.to_le_bytes();
        net_write_frame(
            sys,
            s.net_out_chan,
            NET_CMD_CLOSE,
            close.as_ptr(),
            2,
            s.net_buf.as_mut_ptr(),
            NET_BUF_SIZE,
        );
    }
}

/// Leave the connection and wait to dial again: after `delay`, or the
/// backoff, which then grows.
unsafe fn enter_reconnect_after(s: &mut MqttState, delay: Option<u64>) {
    // Send CMD_CLOSE for current connection (presence, not conn_id != 0).
    if s.conn_present != 0 && s.net_out_chan >= 0 {
        let sys = &*s.syscalls;
        let payload = s.conn_id.to_le_bytes();
        net_write_frame(
            sys,
            s.net_out_chan,
            NET_CMD_CLOSE,
            payload.as_ptr(),
            2,
            s.net_buf.as_mut_ptr(),
            NET_BUF_SIZE,
        );
        s.conn_id = 0;
        s.conn_present = 0;
    }

    // Reset RX/TX state
    s.rx_have = 0;
    s.rx_skip = 0;
    s.tx_len = 0;
    s.tx_sent = 0;

    let now = millis(s);
    if let Some(ms) = delay {
        s.reconnect_at_ms = now.wrapping_add(ms);
        s.phase = MqttPhase::Reconnect;
        return;
    }
    // Calculate backoff
    s.reconnect_at_ms = now.wrapping_add(s.backoff_ms);
    log_msg(s, b"[mqtt] reconnecting");

    // Increase backoff for next time (double, capped)
    s.backoff_ms = (s.backoff_ms * 2).min(BACKOFF_MAX_MS);

    s.phase = MqttPhase::Reconnect;
}

// ============================================================================
// Exported PIC Module Interface
// ============================================================================

fluxor_rt::module_facts! {
    state: MqttState,
    records: [in 0 NET_IN_ACCEPTS_RECORD = NET_BUF_SIZE, out 0 NET_OUT_MAX_RECORD = NET_BUF_SIZE],
}

/// PIC module ABI entry: construct module state in `state` (kernel-allocated
/// from the manifest-declared `state_size`).
///
/// # Safety
/// `state` / `params` / `syscalls` are kernel-owned buffers passed across the
/// module ABI. The kernel guarantees `state` is at least `state_size` bytes,
/// `params` is at least `params_len` bytes, and `state` is zero-initialised.
#[cfg_attr(not(feature = "host-test"), unsafe(no_mangle))]
#[link_section = ".text.module_new"]
pub unsafe extern "C" fn module_new(
    in_chan: i32,
    out_chan: i32,
    _ctrl_chan: i32,
    params: *const u8,
    params_len: usize,
    state: *mut u8,
    state_size: usize,
    syscalls: *const c_void,
) -> i32 {
    unsafe {
        if syscalls.is_null() {
            return -2;
        }
        if state.is_null() {
            return -5;
        }
        if state_size < core::mem::size_of::<MqttState>() {
            return -6;
        }

        let s = &mut *(state as *mut MqttState);
        // Zero-init via memset. The SDK's `__aeabi_memclr` is only compiled for
        // bare-metal/wasm targets (libc provides it on the host), so the
        // host-test build uses the portable `write_bytes` equivalent. Firmware
        // is byte-identical.
        let state_bytes = state_size.min(core::mem::size_of::<MqttState>());
        #[cfg(not(feature = "host-test"))]
        __aeabi_memclr(state, state_bytes);
        #[cfg(feature = "host-test")]
        core::ptr::write_bytes(state, 0, state_bytes);

        s.syscalls = syscalls as *const SyscallTable;
        let sys = &*(syscalls as *const SyscallTable);

        // Port 0 in/out = net channels (from/to IP module)
        s.net_in_chan = in_chan;
        s.net_out_chan = out_chan;

        // Port 1 in/out = app channels (discovered via dev_channel_port)
        s.app_in_chan = dev_channel_port(sys, 0, 1); // in[1]: from the app
        s.app_out_chan = dev_channel_port(sys, 1, 1); // out[1]: to the app
        s.conn_id = 0;
        s.conn_present = 0;

        // Parse params
        let is_tlv =
            !params.is_null() && params_len >= 4 && *params == 0xFE && *params.add(1) == 0x01;

        if is_tlv {
            params_def::parse_tlv(s, params, params_len);
        } else {
            params_def::set_defaults(s);
        }

        s.phase = MqttPhase::Init;
        s.packet_id = 0;
        s.backoff_ms = BACKOFF_INIT_MS;

        log_msg(s, b"[mqtt] init");

        // Validate
        if !s.authority.adopt(PORT_MQTT) {
            log_err(
                s,
                b"[mqtt] refusing to construct: authority (host[:port]) is required",
            );
            return -10;
        }

        if s.topic_prefix_oversize != 0 {
            log_err(
                s,
                b"[mqtt] refusing to construct: topic_prefix exceeds 128 bytes",
            );
            return -11;
        }
        if s.topic_prefix_len > 0 {
            let prefix = &s.topic_prefix[..s.topic_prefix_len as usize];
            if !mqtt_topic::prefix_ok(prefix) {
                log_err(
                    s,
                    b"[mqtt] refusing to construct: topic_prefix holds # or +",
                );
                return -11;
            }
            let t1 = &s.subscribe_topic[..s.subscribe_topic_len as usize];
            let t2 = &s.subscribe_topic2[..s.subscribe_topic2_len as usize];
            if !mqtt_topic::relative_subscribe_topic_ok(t1)
                || !mqtt_topic::relative_subscribe_topic_ok(t2)
            {
                log_err(
                    s,
                    b"[mqtt] refusing to construct: a subscribe topic relative to topic_prefix starts with /",
                );
                return -11;
            }
        }
        if s.subscribe_topic_len > 0 {
            let len = mqtt_topic::subscribe_packet_len(
                s.topic_prefix_len as usize,
                s.subscribe_topic_len as usize,
                s.subscribe_topic2_len as usize,
            );
            if len > TX_BUF_SIZE {
                log_err(
                    s,
                    b"[mqtt] refusing to construct: topic_prefix + subscribe topics exceed the TX buffer",
                );
                return -11;
            }
        }

        0
    }
}

/// PIC module ABI entry: run one scheduler step against this instance.
///
/// # Safety
/// `state` is the kernel-owned buffer a prior `module_new` initialised, and is
/// exclusively borrowed for the duration of the call.
#[cfg_attr(not(feature = "host-test"), unsafe(no_mangle))]
#[link_section = ".text.module_step"]
pub unsafe extern "C" fn module_step(state: *mut u8) -> StepReturn {
    unsafe {
        if state.is_null() {
            return StepReturn::error(-1);
        }
        let s = &mut *(state as *mut MqttState);
        if s.syscalls.is_null() {
            return StepReturn::error(-1);
        }
        // Copy pointer to avoid borrow issues
        let sys_ptr = s.syscalls;
        let sys = &*sys_ptr;

        // Module-scope metrics: cumulative byte counters, ~5s cadence, no-op
        // when the telemetry port is unwired.
        maybe_emit_telemetry(s);

        loop {
            match s.phase {
                MqttPhase::Init => {
                    log_msg(s, b"[mqtt] connecting");
                    s.phase = MqttPhase::Connecting;
                    continue;
                }

                MqttPhase::Connecting => {
                    if s.net_out_chan < 0 {
                        log_err(s, b"[mqtt] no net_out");
                        s.phase = MqttPhase::Error;
                        return StepReturn::error(-1);
                    }
                    // The record carries the authority; our tag (the module
                    // index) lets us claim only our own MSG_CONNECTED on an
                    // ip.net_out fanned to other consumers.
                    let mut payload = [0u8; CONNECT_TO_MAX];
                    let n = s
                        .authority
                        .connect_record(&mut payload, dev_requester_tag(sys));
                    if n == 0 {
                        log_err(s, b"[mqtt] authority does not fit a connect record");
                        s.phase = MqttPhase::Error;
                        return StepReturn::error(-1);
                    }
                    let wrote = net_write_frame(
                        sys,
                        s.net_out_chan,
                        NET_CMD_CONNECT_TO,
                        payload.as_ptr(),
                        n,
                        s.net_buf.as_mut_ptr(),
                        NET_BUF_SIZE,
                    );
                    if wrote == 0 {
                        return StepReturn::Continue;
                    } // channel full, retry next tick
                    s.state_start_ms = dev_millis(sys);
                    s.phase = MqttPhase::WaitConnect;
                    return StepReturn::Continue;
                }

                MqttPhase::WaitConnect => {
                    if s.net_in_chan < 0 {
                        return StepReturn::Continue;
                    }
                    let poll = (sys.channel_poll)(s.net_in_chan, POLL_IN);
                    if poll > 0 && ((poll as u32) & POLL_IN) != 0 {
                        let nbuf = s.net_buf.as_mut_ptr();
                        let (msg_type, payload_len) =
                            net_read_frame(sys, s.net_in_chan, nbuf, NET_BUF_SIZE);
                        let pl = core::slice::from_raw_parts(
                            nbuf.add(NET_FRAME_HDR) as *const u8,
                            payload_len,
                        );
                        if msg_type == NET_MSG_CONNECTED {
                            // Claim only our own outbound connection by tag.
                            let Some(c) = connected_parts(pl) else {
                                return StepReturn::Continue;
                            };
                            if c.requester_tag != REQUESTER_TAG_NONE
                                && c.requester_tag != dev_requester_tag(sys)
                            {
                                return StepReturn::Continue; // another consumer's connection.
                            }
                            s.conn_id = c.conn_id;
                            s.conn_present = 1;
                            s.deferred = 0;
                            log_msg(s, b"[mqtt] tcp connected");
                            s.phase = MqttPhase::MqttConnect;
                            continue;
                        }
                        if msg_type == NET_MSG_ERROR {
                            // A connect failure names its requester; ignore
                            // another consumer's.
                            let ours = error_parts(pl).filter(|&(_, _, etag)| {
                                etag == REQUESTER_TAG_NONE || etag == dev_requester_tag(sys)
                            });
                            if let Some((_, answer, _)) = ours {
                                if i32::from(answer) == abi::answer::RETRY {
                                    if s.deferred == 0 {
                                        s.deferred = 1;
                                        log_msg(s, b"[mqtt] connect deferred: the provider is not ready; redialling each second");
                                    }
                                    enter_reconnect_after(s, Some(RETRY_REDIAL_MS));
                                } else {
                                    s.deferred = 0;
                                    log_err(s, b"[mqtt] connect rejected");
                                    enter_reconnect(s);
                                }
                            }
                            return StepReturn::Continue;
                        }
                        // A MSG_CLOSED here is NOT ours: we have no conn_id yet
                        // (still awaiting MSG_CONNECTED), so any close on the
                        // fanned net_in belongs to another connection — ignore it
                        // rather than treat it as our own rejection.
                    }
                    // Timeout
                    if dev_millis(sys).wrapping_sub(s.state_start_ms) >= CONNECT_TIMEOUT_MS {
                        log_err(s, b"[mqtt] connect timeout");
                        enter_reconnect(s);
                    }
                    return StepReturn::Continue;
                }

                MqttPhase::MqttConnect => {
                    let len = build_connect(s);
                    start_send(s, len);
                    s.state_start_ms = dev_millis(sys);
                    s.rx_have = 0;
                    s.phase = MqttPhase::WaitConnack;
                    return StepReturn::Continue;
                }

                MqttPhase::WaitConnack => {
                    // Flush pending TX
                    if s.tx_sent < s.tx_len {
                        flush_tx(s);
                        if s.tx_sent < s.tx_len {
                            return StepReturn::Continue;
                        }
                    }

                    // Read and process (CONNACK handler changes state)
                    handle_rx(s);

                    // Check timeout
                    if s.phase == MqttPhase::WaitConnack
                        && dev_millis(sys).wrapping_sub(s.state_start_ms) >= CONNACK_TIMEOUT_MS
                    {
                        log_err(s, b"[mqtt] connack timeout");
                        enter_reconnect(s);
                    }
                    return StepReturn::Continue;
                }

                MqttPhase::Subscribe => {
                    if s.subscribe_topic_len == 0 {
                        // No subscription — go straight to running
                        log_msg(s, b"[mqtt] no sub topic, running");
                        s.phase = MqttPhase::Running;
                        s.last_ping_ms = dev_millis(sys);
                        s.last_activity_ms = s.last_ping_ms;
                        s.backoff_ms = BACKOFF_INIT_MS;
                        continue;
                    }
                    let len = build_subscribe(s);
                    start_send(s, len);
                    s.state_start_ms = dev_millis(sys);
                    s.phase = MqttPhase::WaitSuback;
                    return StepReturn::Continue;
                }

                MqttPhase::WaitSuback => {
                    // Flush pending TX
                    if s.tx_sent < s.tx_len {
                        flush_tx(s);
                        if s.tx_sent < s.tx_len {
                            return StepReturn::Continue;
                        }
                    }

                    // Read and process (SUBACK handler changes state)
                    handle_rx(s);

                    // Check timeout
                    if s.phase == MqttPhase::WaitSuback
                        && dev_millis(sys).wrapping_sub(s.state_start_ms) >= SUBACK_TIMEOUT_MS
                    {
                        log_err(s, b"[mqtt] suback timeout");
                        enter_reconnect(s);
                    }
                    return StepReturn::Continue;
                }

                MqttPhase::Running => {
                    // 1. Keepalive
                    handle_keepalive(s);
                    if s.phase != MqttPhase::Running {
                        return StepReturn::Continue;
                    }

                    // 2. RX from broker
                    handle_rx(s);
                    if s.phase != MqttPhase::Running {
                        return StepReturn::Continue;
                    }

                    // 3. TX from channel (app -> publish)
                    handle_tx_from_channel(s);
                    if s.phase != MqttPhase::Running {
                        return StepReturn::Continue;
                    }

                    // 4. Net health (MSG_CLOSED/MSG_ERROR handled in handle_rx)
                    check_net_health(s);

                    return StepReturn::Continue;
                }

                MqttPhase::Reconnect => {
                    drain_abandoned(s);
                    // Wait for backoff to elapse
                    let now = dev_millis(sys);
                    if now.wrapping_sub(s.reconnect_at_ms) < 0x8000_0000_0000_0000 {
                        // Backoff elapsed (wrapping-safe: treat < 2^63 as "past")
                        s.phase = MqttPhase::Connecting;
                        continue;
                    }
                    return StepReturn::Continue;
                }

                MqttPhase::Error => {
                    if s.conn_id != 0 && s.net_out_chan >= 0 {
                        let payload = s.conn_id.to_le_bytes();
                        net_write_frame(
                            sys,
                            s.net_out_chan,
                            NET_CMD_CLOSE,
                            payload.as_ptr(),
                            2,
                            s.net_buf.as_mut_ptr(),
                            NET_BUF_SIZE,
                        );
                        s.conn_id = 0;
                    }
                    return StepReturn::error(-1);
                }
            }
        }
    }
}

// Wasm entry-point wrappers — no-op on non-wasm targets. See
// `modules/sdk/runtime/wasm_entry.rs` for the wasm32 module_init_wasm /
// module_step_wasm definitions.
fluxor_rt::wasm_entry!();
