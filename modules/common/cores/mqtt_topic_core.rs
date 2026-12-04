// Bounded, no_std, no-alloc MQTT 3.1.1 topic handling for `mqtt_client`'s
// `topic_prefix`: the prefix rules, and the SUBSCRIBE / QoS 0 PUBLISH packets
// built on prefixed topics. Like the other `*_core.rs` files it has NO inner
// attributes and NO test module, so it is `include!`d verbatim by the module
// (`modules/app/mqtt_client/mod.rs`) and by the host harness
// (`tests/harness/src/lib.rs`) — one source of truth, host and device.
//
// A prefix is concatenated as is (`t/<ns>/devices/<name>/` carries its own
// trailing `/`), and every topic an application names is relative to it, so
// the application never learns its namespace. An empty prefix means topics
// are absolute and nothing here changes them.

/// MQTT PUBLISH fixed-header type, QoS 0, no DUP.
pub const PUBLISH: u8 = 0x30;
/// The RETAIN bit of a PUBLISH fixed header.
pub const RETAIN: u8 = 0x01;
/// MQTT SUBSCRIBE fixed header (the reserved bits are 0b0010).
pub const SUBSCRIBE: u8 = 0x82;

/// True if `t` holds an MQTT wildcard (`#` or `+`).
pub fn has_wildcard(t: &[u8]) -> bool {
    t.iter().any(|&c| c == b'#' || c == b'+')
}

/// A prefix every topic may be put behind: no wildcard. (An empty prefix is
/// the absolute-topics case and always valid.)
pub fn prefix_ok(prefix: &[u8]) -> bool {
    !has_wildcard(prefix)
}

/// A subscribe topic relative to a non-empty prefix: it may hold wildcards
/// (`cmd/#` is a filter under the prefix) but must not start with `/`, which
/// would put an empty level after the prefix's own.
pub fn relative_subscribe_topic_ok(t: &[u8]) -> bool {
    t.first() != Some(&b'/')
}

/// A relative topic a PUBLISH may go out on behind a non-empty prefix:
/// non-empty, no wildcard (a PUBLISH topic must not hold one, and `#` would
/// widen past the board's own topics), and not starting with `/`.
pub fn relative_publish_topic_ok(t: &[u8]) -> bool {
    !t.is_empty() && t[0] != b'/' && !has_wildcard(t)
}

/// The topic relative to `prefix`, or `None` when `topic` is not under it.
/// An empty prefix returns `topic` unchanged.
pub fn strip_prefix<'a>(topic: &'a [u8], prefix: &[u8]) -> Option<&'a [u8]> {
    topic.strip_prefix(prefix)
}

/// Bytes of an MQTT remaining-length field encoding `len`.
pub fn remaining_length_bytes(len: usize) -> usize {
    if len < 128 {
        1
    } else if len < 16_384 {
        2
    } else if len < 2_097_152 {
        3
    } else {
        4
    }
}

/// Encode `len` as an MQTT remaining length at the front of `out`. Returns
/// the bytes written; `out` must hold `remaining_length_bytes(len)`.
fn put_remaining_length(out: &mut [u8], mut len: usize) -> usize {
    let mut i = 0;
    loop {
        let mut byte = (len & 0x7F) as u8;
        len >>= 7;
        if len > 0 {
            byte |= 0x80;
        }
        out[i] = byte;
        i += 1;
        if len == 0 {
            return i;
        }
    }
}

/// Write the MQTT UTF-8 string `prefix ++ s` (u16 BE length, then bytes).
/// Returns bytes written; `out` must hold `2 + prefix.len() + s.len()`.
fn put_prefixed_string(out: &mut [u8], prefix: &[u8], s: &[u8]) -> usize {
    let n = prefix.len() + s.len();
    out[0] = (n >> 8) as u8;
    out[1] = (n & 0xFF) as u8;
    out[2..2 + prefix.len()].copy_from_slice(prefix);
    out[2 + prefix.len()..2 + n].copy_from_slice(s);
    2 + n
}

/// Total bytes of a SUBSCRIBE for `prefix ++ topic` and, if `topic2_len` is
/// non-zero, `prefix ++ topic2`, each at QoS 0.
pub fn subscribe_packet_len(prefix_len: usize, topic_len: usize, topic2_len: usize) -> usize {
    let mut remaining = 2 + 2 + prefix_len + topic_len + 1;
    if topic2_len > 0 {
        remaining += 2 + prefix_len + topic2_len + 1;
    }
    1 + remaining_length_bytes(remaining) + remaining
}

/// Write a SUBSCRIBE with packet id `packet_id` for the filter
/// `prefix ++ topic` and, if `topic2` is non-empty, `prefix ++ topic2`, each
/// at QoS 0. Returns the packet's length, or 0 if it does not fit `out` or a
/// filter exceeds an MQTT string.
pub fn write_subscribe(
    out: &mut [u8],
    packet_id: u16,
    prefix: &[u8],
    topic: &[u8],
    topic2: &[u8],
) -> usize {
    let total = subscribe_packet_len(prefix.len(), topic.len(), topic2.len());
    if total > out.len() || prefix.len() + topic.len().max(topic2.len()) > u16::MAX as usize {
        return 0;
    }
    let mut remaining = 2 + 2 + prefix.len() + topic.len() + 1;
    if !topic2.is_empty() {
        remaining += 2 + prefix.len() + topic2.len() + 1;
    }
    out[0] = SUBSCRIBE;
    let mut at = 1 + put_remaining_length(&mut out[1..], remaining);
    out[at..at + 2].copy_from_slice(&packet_id.to_be_bytes());
    at += 2;
    at += put_prefixed_string(&mut out[at..], prefix, topic);
    out[at] = 0; // QoS 0
    at += 1;
    if !topic2.is_empty() {
        at += put_prefixed_string(&mut out[at..], prefix, topic2);
        out[at] = 0; // QoS 0
        at += 1;
    }
    at
}

/// Total bytes of a QoS 0 PUBLISH on `prefix ++ topic` with `payload_len`
/// payload bytes.
pub fn publish_packet_len(prefix_len: usize, topic_len: usize, payload_len: usize) -> usize {
    let remaining = 2 + prefix_len + topic_len + payload_len;
    1 + remaining_length_bytes(remaining) + remaining
}

/// Write a QoS 0 PUBLISH of `payload` on `prefix ++ topic`, with the RETAIN
/// flag when `retain`. Returns the packet's length, or 0 if it does not fit
/// `out` or the topic exceeds an MQTT string.
pub fn write_publish(
    out: &mut [u8],
    prefix: &[u8],
    topic: &[u8],
    payload: &[u8],
    retain: bool,
) -> usize {
    let total = publish_packet_len(prefix.len(), topic.len(), payload.len());
    if total > out.len() || prefix.len() + topic.len() > u16::MAX as usize {
        return 0;
    }
    out[0] = if retain { PUBLISH | RETAIN } else { PUBLISH };
    let remaining = 2 + prefix.len() + topic.len() + payload.len();
    let mut at = 1 + put_remaining_length(&mut out[1..], remaining);
    at += put_prefixed_string(&mut out[at..], prefix, topic);
    out[at..at + payload.len()].copy_from_slice(payload);
    at + payload.len()
}
