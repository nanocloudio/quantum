//! retained — MQTT retained-message store.
//!
//! Stores topic + payload inline so the read path can echo them back
//! without a separate content-addressed payload store. An empty payload
//! on `retain=1` clears the entry (MQTT 3.1.1 §3.3.1.3).
//!
//! ## Per-step bound
//!
//! `on_write` handles ONE write per call ([`WRITE_BUDGET`] per step).
//! `on_read` handles ONE subscription filter per call ([`READ_BUDGET`] per
//! step) and emits up to [`MAX_RETAINED`] responses for it — a wildcard
//! SUBSCRIBE matches every retained entry on the filter, which MQTT 3.1.1
//! §3.3.1.6 / MQTT 5 §3.3.1.5 both require. A read answers at most the
//! credit its request carries and says where its scan stopped, so the
//! worker asks again for the rest; one the edge cuts short is owed
//! (`hold::Owed::Read`) and answered on by [`read_from`] before the bus
//! is read again.

use super::abi::SyscallTable;
use super::hold;
use super::wire;

/// Retained messages held per node.
///
/// MQTT retention is per TOPIC, and a real deployment has thousands of
/// topics each carrying a retained last-known-value, so the table has
/// to be sized for topics rather than for a demo. At ~1.3 KiB per entry
/// (topic + payload) 4096 costs ~5.3 MiB against a 100 MiB state arena.
///
/// A static array rather than the per-module heap: a retained value
/// lives as long as its topic, so the arena would be reserved for the
/// worst case anyway and dynamic allocation would buy nothing.
const MAX_RETAINED: usize = 4096;
const MAX_RETAINED_TOPIC: usize = 256;
const MAX_RETAINED_PAYLOAD: usize = 1024;
// A read carries any filter a topic may be stored under, and its end
// says "done" as the wire does.
const _: () =
    assert!(MAX_RETAINED_TOPIC == hold::PATTERN_MAX && hold::READ_DONE == wire::RETAINED_READ_DONE);

/// Scratch buffer cap, sized to hold the largest response envelope this
/// component emits: 23-byte header + topic + payload + partition.
const SCRATCH_BUF: usize = 24 + MAX_RETAINED_TOPIC + MAX_RETAINED_PAYLOAD;

/// Writes admitted per step. Matches the standalone drain bound.
pub const WRITE_BUDGET: u8 = 8;
/// Read filters served per step. Matches the standalone drain bound.
pub const READ_BUDGET: u8 = 8;

#[repr(C)]
#[derive(Clone, Copy)]
struct RetainedEntry {
    tenant: u32,
    topic_hash: u64,
    topic_len: u16,
    topic: [u8; MAX_RETAINED_TOPIC],
    payload_len: u32,
    payload: [u8; MAX_RETAINED_PAYLOAD],
    updated_at_ms: u64,
    active: u8,
    /// The raft partition that carried it, plus one (0 = not said).
    part: u8,
}

impl RetainedEntry {
    const fn zero() -> Self {
        Self {
            tenant: 0,
            topic_hash: 0,
            topic_len: 0,
            topic: [0; MAX_RETAINED_TOPIC],
            payload_len: 0,
            payload: [0; MAX_RETAINED_PAYLOAD],
            updated_at_ms: 0,
            active: 0,
            part: 0,
        }
    }
}

#[repr(C)]
pub struct Retained {
    pub out_read: i32,

    entries: [RetainedEntry; MAX_RETAINED],
    writes: u32,
    reads: u32,
    hits: u32,
    /// Retained messages not kept: too long, or no entry free.
    refused: u32,
    /// Response scratch.
    buf: [u8; SCRATCH_BUF],
}

pub fn init(r: &mut Retained) {
    r.out_read = -1;
    r.writes = 0;
    r.reads = 0;
    r.hits = 0;
    r.refused = 0;
    for i in 0..MAX_RETAINED {
        r.entries[i] = RetainedEntry::zero();
    }
}

/// Drop every entry of `part`: an image of that partition is going in.
pub fn image_begin(r: &mut Retained, part: u8) {
    for e in r.entries.iter_mut() {
        if e.active == 1 && e.part == part {
            *e = RetainedEntry::zero();
        }
    }
}

/// The next retained message of `part` from entry `*at` on, into `out` as a
/// MSG_RETAINED_WRITE body without its partition; its length, or `None`
/// when there are no more. `*at` is left past it.
pub fn image_next(r: &Retained, part: u8, at: &mut usize, out: &mut [u8]) -> Option<usize> {
    while let Some(e) = r.entries.get(*at) {
        *at += 1;
        if e.active == 0 || e.part != part {
            continue;
        }
        let topic = e.topic.get(..usize::from(e.topic_len))?;
        let payload = e.payload.get(..e.payload_len as usize)?;
        let total = 18 + topic.len() + payload.len();
        let out = out.get_mut(..total)?;
        let parts: [&[u8]; 6] = [
            &e.tenant.to_le_bytes(),
            &e.topic_hash.to_le_bytes(),
            &e.topic_len.to_le_bytes(),
            topic,
            &e.payload_len.to_le_bytes(),
            payload,
        ];
        for (d, b) in out.iter_mut().zip(parts.into_iter().flatten()) {
            *d = *b;
        }
        return Some(total);
    }
    None
}

/// Release every retained entry whose shard is no longer this node's,
/// and report how many went.
///
/// A retained entry is keyed by `(tenant, topic)`, which is exactly the
/// routing key, so its shard is derivable from what the entry already
/// stores — no re-indexing of the table by shard is needed, and none is
/// done. `is_local` is supplied by the caller so this component keeps no
/// placement view of its own.
///
/// Retention is the case where keeping foreign state is most visibly
/// wrong: a retained message is what a NEW subscriber is handed on
/// SUBSCRIBE, so a node still holding one for a shard it lost would
/// answer fresh subscribers with a last-known-value the real owner has
/// already superseded.
pub fn release_foreign(r: &mut Retained, is_local: impl Fn(u32) -> bool) -> u32 {
    let mut released = 0u32;
    for i in 0..MAX_RETAINED {
        if r.entries[i].active == 0 {
            continue;
        }
        let tl = r.entries[i].topic_len as usize;
        if tl > MAX_RETAINED_TOPIC {
            continue;
        }
        let shard = super::wire::shard_mqtt_topic(r.entries[i].tenant, &r.entries[i].topic[..tl]);
        if is_local(shard) {
            continue;
        }
        r.entries[i] = RetainedEntry::zero();
        released = released.wrapping_add(1);
    }
    released
}

/// MSG_RETAINED_WRITE: `[tenant:u32 LE][topic_hash:u64 LE]`
/// `[topic_len:u16 LE][topic_bytes][payload_len:u32 LE][payload_bytes]`
/// `[from:u8]`, `from` the raft partition that carried it, plus one.
/// `true` when the message could not be kept: longer than an entry, or a new
/// topic with every entry taken.
pub fn on_write(r: &mut Retained, payload: &[u8], now: u64) -> bool {
    let plen = payload.len();
    // tenant(4) + topic_hash(8) + topic_len(2) + payload_len(4)
    if plen < 18 {
        return false;
    }

    let tenant = u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]);
    let topic_hash = u64::from_le_bytes([
        payload[4],
        payload[5],
        payload[6],
        payload[7],
        payload[8],
        payload[9],
        payload[10],
        payload[11],
    ]);
    let topic_len = u16::from_le_bytes([payload[12], payload[13]]) as usize;
    if 14 + topic_len + 4 > plen {
        return false;
    }
    let payload_len_off = 14 + topic_len;
    let payload_len = u32::from_le_bytes([
        payload[payload_len_off],
        payload[payload_len_off + 1],
        payload[payload_len_off + 2],
        payload[payload_len_off + 3],
    ]) as usize;
    let payload_off = payload_len_off + 4;
    if payload_off + payload_len > plen {
        return false;
    }
    let held = r
        .entries
        .iter()
        .position(|e| e.active == 1 && e.tenant == tenant && e.topic_hash == topic_hash);

    // An empty payload clears the topic's retained message (MQTT 3.1.1
    // §3.3.1.3). So does one that cannot be kept: what the topic held is
    // no longer its last message, and a new subscriber is better told
    // nothing than that.
    let fits = topic_len <= MAX_RETAINED_TOPIC && payload_len <= MAX_RETAINED_PAYLOAD;
    if payload_len == 0 || !fits {
        if let Some(i) = held {
            r.entries[i] = RetainedEntry::zero();
        }
        if fits {
            r.writes = r.writes.wrapping_add(1);
        } else {
            r.refused = r.refused.wrapping_add(1);
        }
        return !fits;
    }
    let Some(i) = held.or_else(|| r.entries.iter().position(|e| e.active == 0)) else {
        r.refused = r.refused.wrapping_add(1);
        return true;
    };

    r.entries[i].tenant = tenant;
    r.entries[i].topic_hash = topic_hash;
    r.entries[i].topic_len = topic_len as u16;
    r.entries[i].payload_len = payload_len as u32;
    // SAFETY: both lengths are bounds-checked against the entry capacities
    // and against `plen` above.
    unsafe {
        core::ptr::copy_nonoverlapping(
            payload.as_ptr().add(14),
            r.entries[i].topic.as_mut_ptr(),
            topic_len,
        );
        core::ptr::copy_nonoverlapping(
            payload.as_ptr().add(payload_off),
            r.entries[i].payload.as_mut_ptr(),
            payload_len,
        );
    }
    r.entries[i].updated_at_ms = now;
    r.entries[i].part = payload.get(payload_off + payload_len).copied().unwrap_or(0);
    r.entries[i].active = 1;
    r.writes = r.writes.wrapping_add(1);
    false
}

/// MSG_RETAINED_READ request: `[tenant:u32 LE][session_slot:u32 LE]`
/// `[sub_qos:u8][pattern_len:u16 LE][pattern_bytes][from:u32 LE]`
/// `[max:u16 LE]`: the read [`read_from`] answers — at most `max` matching
/// entries, scanning from entry `from`, then MSG_RETAINED_READ_END. One
/// that names its session but cannot be read is answered with the end
/// alone, so the credit the worker reserved for it comes back.
pub fn on_read(r: &mut Retained, payload: &[u8]) -> hold::Owed {
    let plen = payload.len();
    if plen < 8 {
        return hold::Owed::None;
    }
    let tenant = u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]);
    let session_slot = u32::from_le_bytes([payload[4], payload[5], payload[6], payload[7]]);
    let done = hold::Owed::Marker(hold::Marker::ReadEnd {
        session: session_slot,
        next: hold::READ_DONE,
    });
    if plen < 11 {
        return done;
    }
    let sub_qos = payload[8];
    let pattern_len = u16::from_le_bytes([payload[9], payload[10]]) as usize;
    let tail = 11 + pattern_len;
    if tail + 6 > plen || pattern_len > MAX_RETAINED_TOPIC {
        return done;
    }
    let from = u32::from_le_bytes([
        payload[tail],
        payload[tail + 1],
        payload[tail + 2],
        payload[tail + 3],
    ]);
    let max = u16::from_le_bytes([payload[tail + 4], payload[tail + 5]]);
    match hold::ReadCursor::new(tenant, session_slot, sub_qos, &payload[11..tail], from, max) {
        Some(mut c) => {
            c.sub_id = payload[..plen]
                .get(tail + 6..)
                .and_then(|b| b.first_chunk::<4>())
                .map_or(0, |b| u32::from_le_bytes(*b));
            r.reads = r.reads.wrapping_add(1);
            hold::Owed::Read(c)
        }
        None => done,
    }
}

/// Answer the read `c` from entry `c.next` on, one MSG_RETAINED_READ per
/// matching entry:
/// `[tenant:u32 LE][topic_hash:u64 LE][session_slot:u32 LE][sub_qos:u8]`
/// `[topic_len:u16 LE][topic_bytes][payload_len:u32 LE][payload_bytes]`
/// `[from:u8][sub_id:u32 LE]`.
/// The echoed `(session_slot, sub_qos, sub_id)` lets the consumer attribute the
/// delivery without a separate in-flight lookup table. `Some(next)` once
/// `c.left` is spent (the entry to resume from) or every entry has been
/// matched (`hold::READ_DONE`); `None` when `out_read` had no room, `c.next`
/// at the answer it refused.
///
/// # Safety
///
/// `sys` must point at a live kernel syscall table.
pub unsafe fn read_from(
    r: &mut Retained,
    sys: &SyscallTable,
    c: &mut hold::ReadCursor,
) -> Option<u32> {
    if r.out_read < 0 {
        return Some(hold::READ_DONE);
    }
    let pattern = c.pattern;
    let pattern = &pattern[..usize::from(c.pattern_len)];
    let mut i = c.next as usize;
    while i < MAX_RETAINED {
        if c.left == 0 {
            return Some(i as u32);
        }
        if r.entries[i].active == 0 || r.entries[i].tenant != c.tenant {
            i += 1;
            continue;
        }
        let entry_topic_len = r.entries[i].topic_len as usize;
        let entry_topic = &r.entries[i].topic[..entry_topic_len];
        if !wire::mqtt_topic_match(pattern, entry_topic) {
            i += 1;
            continue;
        }
        let topic_hash = r.entries[i].topic_hash;
        let topic_len = entry_topic_len;
        let payload_len = r.entries[i].payload_len as usize;
        let total = 17 + 2 + topic_len + 4 + payload_len + 1 + 4;
        if total > r.buf.len() {
            i += 1;
            continue;
        }

        r.buf[0..4].copy_from_slice(&c.tenant.to_le_bytes());
        r.buf[4..12].copy_from_slice(&topic_hash.to_le_bytes());
        r.buf[12..16].copy_from_slice(&c.session_slot.to_le_bytes());
        r.buf[16] = c.sub_qos;
        r.buf[17..19].copy_from_slice(&(topic_len as u16).to_le_bytes());
        let payload_len_off = 19 + topic_len;
        // SAFETY: `total <= r.buf.len()` checked above bounds every write.
        unsafe {
            core::ptr::copy_nonoverlapping(
                r.entries[i].topic.as_ptr(),
                r.buf.as_mut_ptr().add(19),
                topic_len,
            );
        }
        r.buf[payload_len_off..payload_len_off + 4]
            .copy_from_slice(&(payload_len as u32).to_le_bytes());
        // SAFETY: as above.
        unsafe {
            core::ptr::copy_nonoverlapping(
                r.entries[i].payload.as_ptr(),
                r.buf.as_mut_ptr().add(payload_len_off + 4),
                payload_len,
            );
        }
        r.buf[total - 5] = r.entries[i].part;
        r.buf[total - 4..total].copy_from_slice(&c.sub_id.to_le_bytes());

        // SAFETY: caller guarantees `sys` is live.
        let written = unsafe {
            let poll_out = (sys.channel_poll)(r.out_read, 0x02);
            poll_out > 0
                && (poll_out as u32 & 0x02) != 0
                && wire::channel_write_msg(
                    sys,
                    r.out_read,
                    wire::MSG_RETAINED_READ,
                    &r.buf[..total],
                ) > 0
        };
        if !written {
            c.next = i as u32;
            return None;
        }
        r.hits = r.hits.wrapping_add(1);
        c.left -= 1;
        // Keep iterating — a wildcard subscription matches every
        // retained entry on the filter.
        i += 1;
        c.next = i as u32;
    }
    Some(hold::READ_DONE)
}

/// What this component reports on the telemetry ring. The manifest lists
/// these names, in this order.
pub fn samples(r: &Retained) -> [super::ring_metrics::Sample; 5] {
    use super::ring_metrics;
    let live = r.entries.iter().filter(|e| e.active == 1).count() as u32;
    [
        ring_metrics::counter("retained_writes", i64::from(r.writes)),
        ring_metrics::counter("retained_reads", i64::from(r.reads)),
        ring_metrics::counter("retained_hits", i64::from(r.hits)),
        ring_metrics::gauge("retained_live", i64::from(live)),
        ring_metrics::counter("retained_refused", i64::from(r.refused)),
    ]
}
