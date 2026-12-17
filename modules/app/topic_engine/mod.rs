//! Topic Engine — Subscription index + publish routing.
//!
//! Merges subscription management and publish fan-out. Handles:
//! - MQTT wildcard matching (+, #)
//! - Shared subscription hashing (stable versioned seed)
//! - Per-PRG last_emit_index tracking
//!
//! Subscriptions are indexed by pattern class so a publish touches only
//! the slots that can match it: exact patterns hang off hash buckets
//! keyed by (tenant, pattern), wildcard patterns hang off a per-tenant
//! chain. Both use one intrusive link array, so a slot sits on exactly
//! one chain, and a free stack hands out slots without a scan.
//!
//! A subscription names the raft partition it was committed on, which is
//! how the snapshots of that partition find it (`MSG_SNAP_MARK`): its
//! export sends them, and an install drops those its image does not name.

#![no_std]

use core::ffi::c_void;

use abi::SyscallTable;
use fluxor_abi as abi;

use fluxor_rt::*;

#[path = "../../../target/fluxor/clustor-common/ring_metrics.rs"]
pub mod ring_metrics;
#[path = "../../common/wire.rs"]
pub mod wire;

/// Edge routing dispositions — owner resolution, epoch comparison and
/// fence handling. Shared with the host test bed rather than restated
/// here, so the routing decision has exactly one definition.
#[path = "../../common/cores/edge_routing_core.rs"]
pub mod edge;

/// The snapshot image's record kinds.
#[path = "../../common/cores/snapshot_image_core.rs"]
pub mod image;

/// `session_slot` marking a subscription whose session lives on another
/// PRG. Mirrors `session_processor`'s constant; the two must agree.
const SESSION_SLOT_REMOTE: u32 = u32::MAX;

const MAX_SUBS: usize = 16384;
const MAX_TOPIC: usize = 256;
const MAX_SHARED_GROUPS: usize = 64;
/// Hash buckets for exact (wildcard-free) patterns. A power of two at
/// twice `MAX_SUBS`, so the mean chain length stays below one even with
/// every slot occupied.
const EXACT_BUCKETS: usize = MAX_SUBS * 2;
/// Wildcard chains, bucketed by tenant hash. A publish walks only the
/// wildcards of tenants sharing its bucket, and each walk re-checks the
/// tenant, so a bucket collision costs a compare rather than a wrong
/// delivery.
const TENANT_BUCKETS: usize = 64;
/// Read/write buffer cap for topic ops. Sized to the wire-channel
/// per-message capacity (`fluxor-abi::CHANNEL_BUFFER_SIZE` = 8192) so
/// a worst-case MQTT publish (`protocol::mqtt`'s `MAX_PACKET` = 4096) plus
/// `MSG_TOPIC_PUBLISH` framing (tenant + topic_len + topic prefix)
/// can flow without hitting the `channel_read_msg` discard path.
const MAX_TOPIC_MSG: usize = 8192;

/// Chain link: a subscription slot index plus one, so 0 is the end of a
/// chain and an all-zero state is an empty index.
type Link = u16;

const _: () = assert!(MAX_SUBS < Link::MAX as usize, "slot + 1 must fit a Link");
const _: () = assert!(EXACT_BUCKETS.is_power_of_two());
const _: () = assert!(TENANT_BUCKETS.is_power_of_two());

#[repr(C)]
#[derive(Clone, Copy)]
struct Subscription {
    tenant: u32,
    /// Local session index, or `SESSION_SLOT_REMOTE` when the
    /// subscriber's session lives on another PRG. Subscriptions are held
    /// by the TOPIC's owner (that is the node publishes route to), which
    /// at `prg_count > 1` is usually NOT the node holding the session.
    session_slot: u32,
    /// Names the subscriber across nodes. A local slot index means
    /// nothing on the node that must forward to it, so this is what a
    /// cross-PRG delivery is addressed by.
    stream_hash: u64,
    /// The filter as the client wrote it; [`Subscription::filter`] is what
    /// is matched.
    pattern: [u8; MAX_TOPIC],
    pattern_len: u16,
    /// Bytes of `$share/<group>/` at its front.
    strip: u16,
    /// Its Subscription Identifier; 0 for none.
    sub_id: u32,
    shared_group_id: u64, // 0 = not shared
    remote_prg: u16,      // 0 = local, >0 = cross-PRG
    /// Its MQTT 5 options byte (`wire::SUB_*`), QoS included.
    options: u8,
    /// Which session worker on this node delivers to the slot: 0 on
    /// `deliver_out`, 1 on `deliver_out2`. Set from the subscribe
    /// record's worker byte and re-pointed by `MSG_TOPIC_MOVE` when
    /// the session moves in an anchor-preserved handoff.
    worker: u8,
    /// The raft partition it was committed on, plus one (0 = not said),
    /// with [`PART_STALE`] while an image of that partition is going in
    /// and has not named it.
    part: u8,
    active: u8,
}

/// On a subscription's partition: the image going in has not named it.
const PART_STALE: u8 = 0x80;

impl Subscription {
    /// The topic filter, without a shared subscription's prefix.
    fn filter(&self) -> &[u8] {
        &self.pattern[usize::from(self.strip)..usize::from(self.pattern_len)]
    }

    const fn zero() -> Self {
        Self {
            tenant: 0,
            stream_hash: 0,
            session_slot: 0,
            pattern: [0; MAX_TOPIC],
            pattern_len: 0,
            strip: 0,
            options: 0,
            sub_id: 0,
            shared_group_id: 0,
            remote_prg: 0,
            worker: 0,
            part: 0,
            active: 0,
        }
    }
}

#[repr(C)]
#[derive(Clone, Copy)]
struct SharedGroup {
    group_id: u64,
    tenant: u32,
    member_slots: [u32; 16],
    member_count: u8,
    next_round_robin: u8,
    active: u8,
}

impl SharedGroup {
    const fn zero() -> Self {
        Self {
            group_id: 0,
            tenant: 0,
            member_slots: [0; 16],
            member_count: 0,
            next_round_robin: 0,
            active: 0,
        }
    }
}

#[repr(C)]
struct ModuleState {
    syscalls: *const SyscallTable,
    in_op: i32,
    out_deliver: i32,
    /// Deliveries for subscriptions held by session worker 1 (the
    /// standby of a handoff pair). Unwired (-1) on a one-worker node,
    /// where every delivery goes to `deliver_out`.
    out_deliver2: i32,
    /// Subscriptions re-pointed by `MSG_TOPIC_MOVE`.
    moves: u32,

    /// This node's placement: local PRG, epoch, PRG count and the
    /// migration fence. Held as the shared `EdgeMap` rather than as
    /// private fields so that the module deciding "is this mine?" and
    /// the core deciding "whose is it?" cannot drift apart — the
    /// shard->PRG divisor above all, which every routing module must
    /// resolve identically.
    view: edge::EdgeMap,
    /// Publishes refused because their shard was mid-transfer.
    routing_fenced: u32,
    /// Placement updates ignored as stale or re-delivered.
    routing_stale: u32,
    /// Control-plane routing input (optional).
    in_routing: i32,
    shared_hash_seed: u32,

    subs: [Subscription; MAX_SUBS],
    shared: [SharedGroup; MAX_SHARED_GROUPS],

    /// Subscription index. Every active slot is on exactly one chain:
    /// an exact pattern on the bucket for (tenant, pattern hash), a
    /// wildcard pattern on its tenant's chain. Chains are doubly linked
    /// so a slot unlinks in O(1) from any maintenance site.
    exact_head: [Link; EXACT_BUCKETS],
    wild_head: [Link; TENANT_BUCKETS],
    next: [Link; MAX_SUBS],
    prev: [Link; MAX_SUBS],
    /// Inactive slot indices; `free_len` is the stack depth. Filled in
    /// descending order so the lowest slot is handed out first.
    free_stack: [u16; MAX_SUBS],
    free_len: u32,

    subs_count: u32,
    publishes: u32,
    deliveries: u32,
    /// A publish whose fan-out a full deliver edge stopped, resumed at the
    /// subscription it stopped on before anything more is read.
    fanout: Fanout,
    /// A snapshot export the deliver edge has not taken all of, resumed
    /// before anything more is read: the partition it is of, plus one, and
    /// the next slot to look at.
    export_part: u8,
    export_next: usize,
    /// A `MSG_TOPIC_SUBSCRIBED` the deliver edge refused: the bytes of it in
    /// `buf`, written before anything more is read. 0 = none.
    answer_owed: usize,
    /// Filters refused because every subscription slot is taken.
    subs_refused: u32,
    /// Fan-outs a full deliver edge stopped (each counted once).
    fanouts_held: u32,
    shared_deliveries: u32,
    last_emit_index: u64,
    ring: ring_metrics::RingClock,
    // MAX_TOPIC_MSG sized to admit a worst-case MSG_TOPIC_PUBLISH
    // carrying a 4 KiB MQTT packet from `protocol::mqtt`
    // (`protocol::mqtt`'s MAX_PACKET) plus topic + envelope overhead.
    // Anything below this cap silently drops valid MQTT publishes at
    // the channel_read_msg discard path.
    buf: [u8; MAX_TOPIC_MSG],
    out_buf: [u8; MAX_TOPIC_MSG],
    /// Placement frames, read apart from `buf`, which holds a publish
    /// whose fan-out is still owed.
    routing_buf: [u8; MAX_TOPIC_MSG],
}

/// A publish's fan-out, as far as it has gone: the publish is the
/// `MSG_TOPIC_PUBLISH` body in `buf[..plen]`. The exact chain is walked,
/// then the tenant's wildcard chain; `cur` is the next subscription to
/// match. The subscription index cannot change while one is owed — the
/// ops that change it come on the input that is not read meanwhile — so
/// the walk resumes exactly where it stopped.
#[derive(Clone, Copy)]
struct Fanout {
    owed: bool,
    plen: usize,
    tenant: u32,
    pub_qos: u8,
    topic_hash: u64,
    wild: bool,
    cur: Link,
    shared_delivered: [bool; MAX_SHARED_GROUPS],
}

impl Fanout {
    const fn none() -> Self {
        Self {
            owed: false,
            plen: 0,
            tenant: 0,
            pub_qos: 0,
            topic_hash: 0,
            wild: false,
            cur: 0,
            shared_delivered: [false; MAX_SHARED_GROUPS],
        }
    }
}

/// What one matched subscription's delivery came to.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Delivered {
    /// Written, or owed nothing on this node.
    Done,
    /// The deliver edge is full: offer it again.
    Full,
}

// `Subscription` is 296 B, so the 16384 slots are ~4.6 MiB; the index
// (three u16 arrays over the slots plus 32768 exact heads) adds ~160 KiB
// and the two channel buffers 16 KiB, ~4.8 MiB in all. The kernel
// allocates this whole struct per instance, so the bound here is what a
// graph must budget.
const _: () = assert!(core::mem::size_of::<ModuleState>() < 5 * 1024 * 1024);

/// Hash the topic hash + delivery id (publish ordinal) into a member index.
/// Stable versioned seed means the mapping survives restarts.
fn shared_member_index(topic_hash: u64, publish_ordinal: u64, member_count: u8, seed: u32) -> u8 {
    if member_count == 0 {
        return 0;
    }
    // FNV-1a mixing of the three inputs
    let mut h: u64 = 0xcbf29ce484222325;
    for byte in topic_hash
        .to_le_bytes()
        .iter()
        .chain(publish_ordinal.to_le_bytes().iter())
        .chain(seed.to_le_bytes().iter())
    {
        h ^= *byte as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    (h % member_count as u64) as u8
}

/// Detect a shared subscription, `$share/<name>/<filter>` (MQTT 5 §4.8.2).
/// Returns its group and the length of the prefix before the filter; 0 for
/// both when it is not one. The name AND the filter make the group: two
/// filters under one name are two groups, each with its own copy of a
/// message.
fn parse_shared_prefix(pat: &[u8]) -> (u64, usize) {
    const SHARE: &[u8] = b"$share/";
    let Some(at) = pat
        .strip_prefix(SHARE)
        .and_then(|rest| rest.iter().position(|&b| b == b'/'))
        .filter(|&at| at > 0)
    else {
        return (0, 0);
    };
    // Avoid 0 (reserved for "not shared")
    (wire::fnv1a_64(pat).max(1), SHARE.len() + at + 1)
}

fn session_has_shared_subscription(
    subs: &[Subscription; MAX_SUBS],
    tenant: u32,
    group_id: u64,
    session: u32,
) -> bool {
    subs.iter().any(|sub| {
        sub.active == 1
            && sub.tenant == tenant
            && sub.shared_group_id == group_id
            && sub.session_slot == session
    })
}

fn remove_shared_member(
    shared: &mut [SharedGroup; MAX_SHARED_GROUPS],
    tenant: u32,
    group_id: u64,
    session: u32,
) {
    let Some(group) = shared
        .iter_mut()
        .find(|g| g.active == 1 && g.tenant == tenant && g.group_id == group_id)
    else {
        return;
    };

    let mut kept = 0usize;
    for i in 0..group.member_count as usize {
        let member = group.member_slots[i];
        if member != session {
            group.member_slots[kept] = member;
            kept += 1;
        }
    }
    for slot in &mut group.member_slots[kept..] {
        *slot = 0;
    }
    group.member_count = kept as u8;
    if kept == 0 {
        *group = SharedGroup::zero();
    }
}

// ── Subscription index ──────────────────────────────────────────────────────

/// Bucket for an exact pattern: the pattern's FNV-1a hash with the
/// tenant folded in by four more FNV-1a steps, high half folded into
/// the low so the mask sees every input byte.
fn exact_bucket(tenant: u32, pattern_hash: u64) -> usize {
    let mut h = pattern_hash;
    for b in tenant.to_le_bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    ((h ^ (h >> 32)) as usize) & (EXACT_BUCKETS - 1)
}

/// Chain for a tenant's wildcard patterns.
fn wild_bucket(tenant: u32) -> usize {
    let h = wire::fnv1a_64(&tenant.to_le_bytes());
    ((h ^ (h >> 32)) as usize) & (TENANT_BUCKETS - 1)
}

/// The head cell of the chain slot `i` belongs on, derived from the
/// slot's own tenant and pattern. Read the slot BEFORE zeroing it: a
/// zeroed slot resolves to the wrong chain.
fn chain_head(s: &mut ModuleState, i: usize) -> &mut Link {
    let sub = &s.subs[i];
    let pat = sub.filter();
    if is_wildcard(pat) {
        &mut s.wild_head[wild_bucket(sub.tenant)]
    } else {
        &mut s.exact_head[exact_bucket(sub.tenant, wire::fnv1a_64(pat))]
    }
}

/// Push a filled slot onto the front of its chain.
fn index_link(s: &mut ModuleState, i: usize) {
    let link = (i + 1) as Link;
    let old = core::mem::replace(chain_head(s, i), link);
    s.next[i] = old;
    s.prev[i] = 0;
    if old != 0 {
        s.prev[old as usize - 1] = link;
    }
}

/// Take a slot off its chain, leaving its contents untouched.
fn index_unlink(s: &mut ModuleState, i: usize) {
    let nxt = s.next[i];
    let prv = s.prev[i];
    if prv == 0 {
        *chain_head(s, i) = nxt;
    } else {
        s.next[prv as usize - 1] = nxt;
    }
    if nxt != 0 {
        s.prev[nxt as usize - 1] = prv;
    }
    s.next[i] = 0;
    s.prev[i] = 0;
}

/// Empty the index and return every slot to the free stack. The slots
/// themselves are the caller's to zero.
fn index_reset(s: &mut ModuleState) {
    s.exact_head = [0; EXACT_BUCKETS];
    s.wild_head = [0; TENANT_BUCKETS];
    s.next = [0; MAX_SUBS];
    s.prev = [0; MAX_SUBS];
    for k in 0..MAX_SUBS {
        s.free_stack[k] = (MAX_SUBS - 1 - k) as u16;
    }
    s.free_len = MAX_SUBS as u32;
}

/// Claim a free slot, or `None` when every slot is in use. The slot is
/// still zeroed and off every chain; the caller fills it and links it.
fn index_alloc(s: &mut ModuleState) -> Option<usize> {
    if s.free_len == 0 {
        return None;
    }
    s.free_len -= 1;
    Some(s.free_stack[s.free_len as usize] as usize)
}

/// Retire an active slot: off its chain, zeroed, back on the free stack,
/// and out of `subs_count`. The one path by which a subscription ends,
/// so every teardown keeps the index and the free stack in step.
fn retire_subscription(s: &mut ModuleState, i: usize) {
    index_unlink(s, i);
    s.subs[i] = Subscription::zero();
    s.free_stack[s.free_len as usize] = i as u16;
    s.free_len += 1;
    s.subs_count = s.subs_count.saturating_sub(1);
}

/// Retire slot `i` and, when its session has no other subscription in the
/// slot's shared group, the session's membership.
fn end_subscription(s: &mut ModuleState, i: usize) {
    let (tenant, group_id, session) = (
        s.subs[i].tenant,
        s.subs[i].shared_group_id,
        s.subs[i].session_slot,
    );
    retire_subscription(s, i);
    if group_id != 0 && !session_has_shared_subscription(&s.subs, tenant, group_id, session) {
        remove_shared_member(&mut s.shared, tenant, group_id, session);
    }
}

/// The chain a tenant's `filter` lives on, from its head.
fn chain_for(s: &ModuleState, tenant: u32, filter: &[u8]) -> Link {
    if is_wildcard(filter) {
        s.wild_head[wild_bucket(tenant)]
    } else {
        s.exact_head[exact_bucket(tenant, wire::fnv1a_64(filter))]
    }
}

/// Make `session` a member of a shared group, in a free group slot when the
/// group has none.
fn add_shared_member(
    shared: &mut [SharedGroup; MAX_SHARED_GROUPS],
    tenant: u32,
    group_id: u64,
    session: u32,
) {
    let at = shared
        .iter()
        .position(|g| g.active == 1 && g.group_id == group_id && g.tenant == tenant);
    if let Some(g) = at.map(|i| &mut shared[i]) {
        let n = usize::from(g.member_count);
        if !g.member_slots.iter().take(n).any(|&m| m == session) {
            if let Some(m) = g.member_slots.get_mut(n) {
                *m = session;
                g.member_count += 1;
            }
        }
        return;
    }
    if let Some(g) = shared.iter_mut().find(|g| g.active == 0) {
        *g = SharedGroup {
            group_id,
            tenant,
            member_slots: [0; 16],
            member_count: 1,
            next_round_robin: 0,
            active: 1,
        };
        g.member_slots[0] = session;
    }
}

/// `MSG_TOPIC_SUBSCRIBE`, its body in `s.buf[..plen]`: file each filter and
/// write what came of it over its code. `true` when the worker asked to be
/// told.
fn subscribe(s: &mut ModuleState, plen: usize) -> bool {
    let Some(hdr) = s.buf[..plen].first_chunk::<{ wire::TOPIC_SUBSCRIBE_HDR }>() else {
        return false;
    };
    let hdr = *hdr;
    let le32 = |at: usize| u32::from_le_bytes([hdr[at], hdr[at + 1], hdr[at + 2], hdr[at + 3]]);
    let mut who = Subscription::zero();
    who.tenant = le32(0);
    who.session_slot = le32(4);
    who.stream_hash = u64::from(le32(8)) | u64::from(le32(12)) << 32;
    who.worker = hdr[wire::TOPIC_SUBSCRIBE_WORKER];
    who.part = hdr[wire::TOPIC_SUBSCRIBE_FROM];
    who.active = 1;
    let mut at = wire::TOPIC_SUBSCRIBE_HDR;
    while let Some(h) = s.buf[at..plen].first_chunk::<{ wire::TOPIC_FILTER_HDR }>() {
        let h = *h;
        let from = at + wire::TOPIC_FILTER_HDR;
        let to = from + usize::from(u16::from_le_bytes([h[6], h[7]]));
        if to > plen {
            break;
        }
        if h[0] == 0 {
            let mut sub = who;
            sub.options = h[1];
            sub.sub_id = u32::from_le_bytes([h[2], h[3], h[4], h[5]]);
            s.buf[at] = if to - from > MAX_TOPIC {
                wire::MQTT_REASON_BAD_FILTER
            } else {
                for (d, b) in sub.pattern.iter_mut().zip(&s.buf[from..to]) {
                    *d = *b;
                }
                sub.pattern_len = (to - from) as u16;
                file_subscription(s, sub)
            };
        }
        at = to;
    }
    hdr[wire::TOPIC_SUBSCRIBE_ANSWER] != 0
}

/// File `sub`, whole but for what its filter decides. A filter the session
/// is already subscribed to is the same subscription with new options (MQTT
/// 3.1.1 §3.8.4, 5.0 §3.8.4), so a client that subscribes again, and an
/// image that names a subscription this node already holds, leave one.
/// Returns what the worker is told: `SUB_CODE_*`, or why it was refused.
fn file_subscription(s: &mut ModuleState, mut sub: Subscription) -> u8 {
    let (tenant, session) = (sub.tenant, sub.session_slot);
    // Check for MQTT 5 shared subscription prefix
    let (group_id, strip) = parse_shared_prefix(&sub.pattern[..usize::from(sub.pattern_len)]);
    sub.strip = strip as u16;
    sub.shared_group_id = group_id;
    // Subscription ownership. An exact-topic subscription belongs to the
    // PRG that owns that topic's shard, so a publish reaching that PRG can
    // find its subscribers without a broadcast.
    //
    // A WILDCARD subscription cannot belong to one shard — it spans topics
    // that hash to many PRGs — so it stays local to every PRG and each
    // matches it against the topics it owns. `local_prg` records that
    // deliberately, so the field carries the placement rather than a
    // constant.
    sub.remote_prg = if is_wildcard(sub.filter()) {
        s.view.view.local_prg
    } else {
        topic_to_prg(&s.view, tenant, sub.filter())
    };

    let mut cur = chain_for(s, tenant, sub.filter());
    while cur != 0 {
        let i = cur as usize - 1;
        let held = &s.subs[i];
        if held.tenant == tenant
            && held.session_slot == session
            && (session != SESSION_SLOT_REMOTE || held.stream_hash == sub.stream_hash)
            && held.shared_group_id == group_id
            && held.filter() == sub.filter()
        {
            // On the same chain still: only what it says changes.
            s.subs[i] = sub;
            return wire::SUB_CODE_HELD;
        }
        cur = s.next[i];
    }
    let Some(i) = index_alloc(s) else {
        s.subs_refused = s.subs_refused.wrapping_add(1);
        return wire::MQTT_REASON_QUOTA;
    };
    s.subs[i] = sub;
    s.subs_count = s.subs_count.wrapping_add(1);
    index_link(s, i);
    if group_id != 0 {
        add_shared_member(&mut s.shared, tenant, group_id, session);
    }
    wire::SUB_CODE_NEW
}

/// Write the `MSG_TOPIC_SUBSCRIBED` in `s.buf[..s.answer_owed]` to the worker
/// that asked; `false` while its edge has no room.
///
/// # Safety
///
/// Caller must supply a valid `&SyscallTable` per the module ABI.
unsafe fn answer_subscribe(s: &mut ModuleState, sys: &SyscallTable) -> bool {
    let chan = worker_port(s, s.buf[wire::TOPIC_SUBSCRIBE_WORKER]);
    let body = &s.buf[..s.answer_owed];
    if chan >= 0 && wire::channel_write_msg(sys, chan, wire::MSG_TOPIC_SUBSCRIBED, body) <= 0 {
        return false;
    }
    s.answer_owed = 0;
    true
}

/// The port session worker `worker` reads. A second worker's port that is
/// not wired falls back to the first, which is the one-worker graph's
/// behaviour exactly.
fn worker_port(s: &ModuleState, worker: u8) -> i32 {
    if worker != 0 && s.out_deliver2 >= 0 {
        s.out_deliver2
    } else {
        s.out_deliver
    }
}

/// `MSG_SNAP_MARK`: what an image of `partition` going in, or a capture of
/// it, asks of the subscriptions it carries.
fn snap_mark(s: &mut ModuleState, partition: u8, mark: u8) {
    let part = (partition & !PART_STALE).wrapping_add(1);
    match mark {
        wire::SNAP_MARK_BEGIN => {
            for sub in s.subs.iter_mut() {
                if sub.active == 1 && sub.part == part {
                    sub.part |= PART_STALE;
                }
            }
        }
        wire::SNAP_MARK_END => {
            for i in 0..MAX_SUBS {
                if s.subs[i].active == 1 && s.subs[i].part == part | PART_STALE {
                    end_subscription(s, i);
                }
            }
        }
        wire::SNAP_MARK_EXPORT => {
            s.export_part = part;
            s.export_next = 0;
        }
        _ => {}
    }
}

/// Send the subscriptions an export is owed, from where it stopped, and
/// then its end. `true` once all of it has gone.
///
/// # Safety
///
/// Caller must supply a valid `&SyscallTable` per the module ABI.
unsafe fn export(s: &mut ModuleState, sys: &SyscallTable) -> bool {
    if s.out_deliver < 0 {
        s.export_part = 0;
        return true;
    }
    let mut rec = [0u8; 1 + 4 + 8 + 1 + 4 + MAX_TOPIC];
    while s.export_next < MAX_SUBS {
        let sub = &s.subs[s.export_next];
        if sub.active == 1 && sub.part == s.export_part {
            rec[0] = image::IMG_SUBSCRIPTION;
            rec[1..5].copy_from_slice(&sub.tenant.to_le_bytes());
            rec[5..13].copy_from_slice(&sub.stream_hash.to_le_bytes());
            rec[13] = sub.options;
            let mut n = 14;
            if sub.sub_id != 0 {
                rec[13] |= wire::SUB_HAS_ID;
                rec[14..18].copy_from_slice(&sub.sub_id.to_le_bytes());
                n = 18;
            }
            rec[n..n + MAX_TOPIC].copy_from_slice(&sub.pattern);
            n += usize::from(sub.pattern_len);
            if wire::channel_write_msg(sys, s.out_deliver, wire::MSG_SNAP_RECORD, &rec[..n]) <= 0 {
                return false;
            }
        }
        s.export_next += 1;
    }
    let end = [s.export_part - 1];
    if wire::channel_write_msg(sys, s.out_deliver, wire::MSG_SNAP_END, &end) <= 0 {
        return false;
    }
    s.export_part = 0;
    true
}

/// Consume control-plane routing updates: the placement epoch and the
/// partition count this node should place against.
///
/// Monotone in epoch — a stale or re-delivered update is ignored, so an
/// out-of-order arrival cannot rewind the fence that forwarded frames
/// are stamped with.
///
/// # Safety
///
/// Caller must supply a valid `&SyscallTable` per the module ABI.
unsafe fn drain_routing(s: &mut ModuleState, sys: &SyscallTable) {
    if s.in_routing < 0 {
        return;
    }
    for _ in 0..4 {
        let (msg_type, plen) = wire::channel_read_msg(sys, s.in_routing, &mut s.routing_buf);
        if msg_type == 0 && plen == 0 {
            break;
        }
        // Same channel as the placement update on purpose — see the
        // note at `session_processor`'s drain. Both modules resolve
        // ownership, so both must apply the map, and through the SAME
        // core parser rather than a second one that could drift.
        if msg_type == wire::MSG_SHARD_MAP_UPDATE {
            if edge::apply_shard_map_update(&mut s.view.overrides, &s.routing_buf[..plen as usize])
                == edge::PlacementUpdate::Stale
            {
                s.routing_stale = s.routing_stale.wrapping_add(1);
            }
            continue;
        }
        if msg_type != wire::MSG_PLACEMENT_UPDATE {
            continue;
        }
        let pl = plen as usize;
        if pl < 4 {
            continue;
        }
        // Parsing, the monotone epoch gate and the optional tails all
        // live in the core, so `session_processor` reads the same frame
        // the same way rather than growing a second parser.
        match edge::apply_placement_update(&mut s.view.view, &s.routing_buf[..pl]) {
            edge::PlacementUpdate::Applied => {}
            edge::PlacementUpdate::Stale => {
                s.routing_stale = s.routing_stale.wrapping_add(1);
            }
            edge::PlacementUpdate::Malformed => {}
        }
    }
}

/// The PRG owning a topic, through the SAME routing key as everything
/// else (`wire::shard_mqtt_topic`) and the SAME divisor as the core.
///
/// One derivation, one answer. A private hash here — mixing the tenant
/// and the topic differently from `partition_router`, say — lets the
/// router place a publish on one PRG while this module expects it on
/// another, and the subscriber then receives nothing.
fn topic_to_prg(view: &edge::EdgeMap, tenant: u32, topic: &[u8]) -> u16 {
    view.owner_prg(wire::shard_mqtt_topic(tenant, topic))
}

/// True when a subscription pattern contains an MQTT wildcard.
///
/// A wildcard subscription cannot be owned by one topic's shard — it
/// spans topics that hash to many PRGs. So it is kept LOCAL to every
/// PRG, and each PRG matches it against the topics it owns. That is
/// both correct and the cheaper arrangement: no PRG has to ship its
/// topics to a remote matcher.
fn is_wildcard(pattern: &[u8]) -> bool {
    let mut i = 0usize;
    while i < pattern.len() {
        if pattern[i] == b'+' || pattern[i] == b'#' {
            return true;
        }
        i += 1;
    }
    false
}

/// Deliver one publish to the matched subscription in slot `i`.
///
/// The publish is the `MSG_TOPIC_PUBLISH` body in `s.buf[..plen]`,
/// its topic behind the header. Shared-group election
/// runs first: at most one member per group receives a given publish,
/// tracked in `shared_delivered` across every match of that publish, and
/// marked only once the chosen member's delivery is written.
///
/// # Safety
///
/// Caller must supply a valid `&SyscallTable` per the module ABI.
#[expect(
    clippy::too_many_arguments,
    reason = "one publish's decoded header, passed by value"
)]
unsafe fn deliver_match(
    s: &mut ModuleState,
    sys: &SyscallTable,
    i: usize,
    tenant: u32,
    pub_qos: u8,
    plen: usize,
    topic_hash: u64,
    shared_delivered: &mut [bool; MAX_SHARED_GROUPS],
) -> Delivered {
    // Shared subscription: deliver to exactly one member per group
    let mut group = None;
    if s.subs[i].shared_group_id != 0 {
        let mut g_idx: Option<usize> = None;
        for g in 0..MAX_SHARED_GROUPS {
            if s.shared[g].active == 1
                && s.shared[g].group_id == s.subs[i].shared_group_id
                && s.shared[g].tenant == tenant
            {
                g_idx = Some(g);
                break;
            }
        }
        if let Some(g) = g_idx {
            if shared_delivered[g] {
                return Delivered::Done;
            }
            let mc = s.shared[g].member_count;
            if mc == 0 {
                return Delivered::Done;
            }
            let pick = shared_member_index(topic_hash, s.last_emit_index, mc, s.shared_hash_seed);
            let chosen = s.shared[g].member_slots[pick as usize];
            if chosen != s.subs[i].session_slot {
                return Delivered::Done;
            }
            group = Some(g);
        }
    }

    // Local delivery
    // Deliver iff THIS node holds the subscriber's session.
    //
    // The test is session locality, NOT topic ownership. "Do I own the
    // topic?" (`remote_prg == local_prg`) asks the wrong question: the
    // node that must write to the subscriber's socket is the one
    // holding its SESSION, and at `prg_count > 1` that is usually a
    // different node — a subscriber filtered that way receives nothing.
    //
    // Session locality is also the stricter test, which is what makes
    // it safe: exactly ONE node holds a given session, so exactly one
    // delivers and no duplicate can arise. Every node applies every
    // publish from the shared log, so the holder always sees the
    // publish to match against — no forwarding hop is needed.
    //
    // A wildcard subscription still records `local_prg` and a local
    // session, so it is unaffected.
    let sub = &s.subs[i];
    let (slot, options, sub_id) = (sub.session_slot, sub.options, sub.sub_id);
    if slot == SESSION_SLOT_REMOTE {
        return Delivered::Done;
    }
    // No Local (MQTT 5 §3.8.3.1): not what its own client published.
    if options & wire::SUB_NO_LOCAL != 0
        && sub.stream_hash != 0
        && s.buf[8..wire::TOPIC_PUBLISH_HDR] == sub.stream_hash.to_le_bytes()
    {
        return Delivered::Done;
    }
    // Envelope to session_processor:
    //   [session_slot:u32][sub_qos:u8][from:u8][_pad:u8;2]
    //   [tenant:u32][topic_len:u16][topic][user_props][payload]
    // sub_qos = min(pub_qos, granted_sub_qos) per MQTT 3.1.1 §3.8.4, with
    // DELIVERY_RETAIN beside it when the subscription asked for RETAIN as
    // published and it was. A Subscription Identifier goes at the head of
    // the user properties.
    let topic_len = usize::from(u16::from_le_bytes([s.buf[6], s.buf[7]]));
    let props_at = wire::TOPIC_PUBLISH_HDR + topic_len;
    if props_at >= plen {
        return Delivered::Done;
    }
    let id_len = if sub_id != 0 { 4 } else { 0 };
    let total = 14 + (plen - wire::TOPIC_PUBLISH_HDR) + id_len;
    if total > s.out_buf.len() {
        return Delivered::Done;
    }
    let as_published =
        options & wire::SUB_RETAIN_AS_PUBLISHED != 0 && s.buf[4] & wire::TOPIC_PUBLISH_RETAIN != 0;
    s.out_buf[0..4].copy_from_slice(&slot.to_le_bytes());
    s.out_buf[4] = pub_qos.min(options & wire::SUB_QOS)
        | if as_published {
            wire::DELIVERY_RETAIN
        } else {
            0
        };
    // The partition that carried the publish, as it came.
    s.out_buf[wire::DELIVERY_FROM] = s.buf[5];
    s.out_buf[6..8].fill(0);
    s.out_buf[8..12].copy_from_slice(&s.buf[0..4]);
    s.out_buf[12..14].copy_from_slice(&s.buf[6..8]);
    s.out_buf[14..14 + topic_len].copy_from_slice(&s.buf[wire::TOPIC_PUBLISH_HDR..props_at]);
    let mut at = 14 + topic_len;
    s.out_buf[at] = s.buf[props_at];
    if sub_id != 0 {
        s.out_buf[at] |= wire::PROPS_SUB_ID;
        s.out_buf[at + 1..at + 5].copy_from_slice(&sub_id.to_le_bytes());
    }
    at += 1 + id_len;
    s.out_buf[at..total].copy_from_slice(&s.buf[props_at + 1..plen]);
    let out_chan = worker_port(s, s.subs[i].worker);
    if out_chan < 0 {
        return Delivered::Done;
    }
    // A delivery is committed state: the publish was acknowledged when it
    // committed, so a full edge holds the fan-out here, to be offered
    // again, rather than losing the subscriber's copy. The write is all
    // or nothing, so its result is the edge's answer.
    let written =
        wire::channel_write_msg(sys, out_chan, wire::MSG_TOPIC_DELIVER, &s.out_buf[..total]);
    if written != (wire::ENVELOPE_HDR + total) as i32 {
        return Delivered::Full;
    }
    if let Some(g) = group {
        shared_delivered[g] = true;
        s.shared_deliveries = s.shared_deliveries.wrapping_add(1);
    }
    s.deliveries = s.deliveries.wrapping_add(1);
    dev_log(sys, 3, b"[topic] DELIVER".as_ptr(), 15);
    Delivered::Done
}

/// Walk the owed fan-out (`s.fanout`) on from where it stopped. `true`
/// once every matching subscription has its delivery; `false` when the
/// deliver edge filled, the walk kept at the subscription it refused.
///
/// # Safety
///
/// Caller must supply a valid `&SyscallTable` per the module ABI.
unsafe fn fan_out(s: &mut ModuleState, sys: &SyscallTable) -> bool {
    let mut f = s.fanout;
    let topic_at = wire::TOPIC_PUBLISH_HDR;
    let topic_end = topic_at + u16::from_le_bytes([s.buf[6], s.buf[7]]) as usize;
    loop {
        if f.cur == 0 {
            if f.wild {
                s.fanout = Fanout::none();
                return true;
            }
            // Exact subscriptions done: the tenant's wildcard chain.
            f.wild = true;
            f.cur = s.wild_head[wild_bucket(f.tenant)];
            continue;
        }
        let i = f.cur as usize - 1;
        let sub = &s.subs[i];
        let matches = sub.tenant == f.tenant
            && if f.wild {
                wire::mqtt_topic_match(sub.filter(), &s.buf[topic_at..topic_end])
            } else {
                // An exact pattern matches by byte equality and nothing
                // else; the bucket hash is only a hint.
                sub.filter() == &s.buf[topic_at..topic_end]
            };
        if matches
            && deliver_match(
                s,
                sys,
                i,
                f.tenant,
                f.pub_qos,
                f.plen,
                f.topic_hash,
                &mut f.shared_delivered,
            ) == Delivered::Full
        {
            s.fanout = f;
            return false;
        }
        f.cur = s.next[i];
    }
}

fluxor_rt::module_facts! { state: ModuleState }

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
        s.in_op = in_chan;
        s.out_deliver = out_chan;
        s.ring = ring_metrics::RingClock::new();
        // Declared LAST in the manifest so nothing above renumbers.
        s.out_deliver2 = dev_channel_port(sys, 1, 1);
        s.moves = 0;
        s.view = edge::EdgeMap::new(0, 0);
        s.routing_fenced = 0;
        s.routing_stale = 0;
        s.in_routing = dev_channel_port(sys, 0, 1);
        s.shared_hash_seed = 0x51_EC_A5_E1; // versioned
        s.fanout = Fanout::none();
        s.fanouts_held = 0;
        s.export_part = 0;
        s.export_next = 0;
        s.answer_owed = 0;
        s.subs_refused = 0;
        for i in 0..MAX_SUBS {
            s.subs[i] = Subscription::zero();
        }
        index_reset(s);
        for i in 0..MAX_SHARED_GROUPS {
            s.shared[i] = SharedGroup::zero();
        }
        dev_log(sys, 3, b"[topic] init".as_ptr(), 12);
        0
    }
}

/// What this module reports on the telemetry ring. `routing_fenced` moves
/// only while a shard is mid-transfer; `routing_stale` rising steadily means
/// the control plane is republishing an epoch it already sent. The manifest lists
/// these names, in this order.
fn samples(s: &ModuleState) -> [ring_metrics::Sample; 7] {
    [
        ring_metrics::gauge("subscriptions", i64::from(s.subs_count)),
        ring_metrics::counter("publishes_routed", i64::from(s.publishes)),
        ring_metrics::counter("deliveries", i64::from(s.deliveries)),
        ring_metrics::counter("shared_deliveries", i64::from(s.shared_deliveries)),
        ring_metrics::counter("routing_fenced", i64::from(s.routing_fenced)),
        ring_metrics::counter("routing_stale", i64::from(s.routing_stale)),
        ring_metrics::counter("subscriptions_refused", i64::from(s.subs_refused)),
    ]
}

/// PIC module ABI entry: run one scheduler step against this instance.
///
/// # Safety
/// `state` is the kernel-owned buffer a prior `module_new` initialised, and is
/// exclusively borrowed for the duration of the call.
#[no_mangle]
#[link_section = ".text.module_step"]
pub unsafe extern "C" fn module_step(state: *mut u8) -> StepReturn {
    unsafe {
        let s = &mut *(state as *mut ModuleState);
        let sys = &*s.syscalls;
        let mut worked = 0u32;
        let now = dev_millis(sys);

        // Placement first: a publish handled this step must be stamped
        // with the epoch the control plane has already announced, not
        // the previous one.
        drain_routing(s, sys);

        // Drain op channel — SUBSCRIBE, UNSUBSCRIBE and PUBLISH come on the
        // same port, demuxed by msg_type. This matches
        // session_processor.topic_out → topic_engine.op_in.
        // A fan-out the deliver edge stopped goes on first; the op input
        // is read only once it has gone, so publishes reach each
        // subscriber in order and the index it walks stays as it was. So
        // with an export: what it sends is the index as its mark found it.
        // A SUBSCRIBE's answer waits in the same way.
        if s.in_op >= 0
            && (!s.fanout.owed || fan_out(s, sys))
            && (s.export_part == 0 || export(s, sys))
            && (s.answer_owed == 0 || answer_subscribe(s, sys))
        {
            for _ in 0..16 {
                let poll = (sys.channel_poll)(s.in_op, 0x01);
                if poll <= 0 || (poll as u32 & 0x01) == 0 {
                    break;
                }
                let (mt, plen) = {
                    worked += 1;
                    wire::channel_read_msg(sys, s.in_op, &mut s.buf)
                };
                dev_log(sys, 3, b"[topic] op rx".as_ptr(), 13);
                if plen == 0 {
                    continue;
                }

                if mt == wire::MSG_TOPIC_SUBSCRIBE {
                    dev_log(sys, 3, b"[topic] SUB".as_ptr(), 11);
                    if subscribe(s, usize::from(plen)) {
                        s.answer_owed = usize::from(plen);
                        if !answer_subscribe(s, sys) {
                            break;
                        }
                    }
                } else if mt == wire::MSG_TOPIC_UNSUBSCRIBE {
                    if plen < 10 {
                        continue;
                    }
                    let plen = plen as usize;

                    let tenant = u32::from_le_bytes([s.buf[0], s.buf[1], s.buf[2], s.buf[3]]);
                    let session = u32::from_le_bytes([s.buf[4], s.buf[5], s.buf[6], s.buf[7]]);
                    let pat_len = u16::from_le_bytes([s.buf[8], s.buf[9]]) as usize;
                    if 10 + pat_len > plen || pat_len > MAX_TOPIC {
                        continue;
                    }
                    let pattern = &s.buf[10..10 + pat_len];

                    let (group_id, strip_offset) = parse_shared_prefix(pattern);
                    // Copied out of `s.buf` so the chain walk below can
                    // retire slots through `&mut s`.
                    let effective_len = pat_len - strip_offset;
                    let mut pat_copy = [0u8; MAX_TOPIC];
                    pat_copy[..effective_len].copy_from_slice(&pattern[strip_offset..]);
                    let effective_pat = &pat_copy[..effective_len];

                    // Only the chain this pattern lives on can hold it.
                    let mut cur = chain_for(s, tenant, effective_pat);
                    while cur != 0 {
                        let i = cur as usize - 1;
                        cur = s.next[i];
                        let sub = &s.subs[i];
                        if sub.tenant != tenant
                            || sub.session_slot != session
                            || sub.shared_group_id != group_id
                            || sub.filter() != effective_pat
                        {
                            continue;
                        }
                        end_subscription(s, i);
                    }
                } else if mt == wire::MSG_TOPIC_PUBLISH {
                    dev_log(sys, 3, b"[topic] PUB".as_ptr(), 11);
                    if usize::from(plen) < wire::TOPIC_PUBLISH_HDR {
                        continue;
                    }
                    let plen = plen as usize;
                    let tenant = u32::from_le_bytes([s.buf[0], s.buf[1], s.buf[2], s.buf[3]]);
                    let pub_qos = s.buf[4] & 0x03;
                    let topic_len = u16::from_le_bytes([s.buf[6], s.buf[7]]) as usize;
                    let topic_at = wire::TOPIC_PUBLISH_HDR;
                    let topic_end = topic_at + topic_len;
                    if topic_end > plen {
                        continue;
                    }
                    let topic_hash = wire::fnv1a_64(&s.buf[topic_at..topic_end]);
                    s.publishes = s.publishes.wrapping_add(1);
                    s.last_emit_index = s.last_emit_index.wrapping_add(1);

                    // Routing disposition, from the shared edge core so
                    // ownership, epoch and fence are decided in one
                    // place for every listener rather than by a local
                    // `!=` test. Decided BEFORE the fan-out below: a
                    // fenced shard must not be delivered locally either,
                    // or the fence holds only on the forward half and
                    // ownership splits anyway.
                    let egress_prg = topic_to_prg(&s.view, tenant, &s.buf[topic_at..topic_end]);
                    // A locally-originated publish states no epoch, so
                    // the sender-epoch arms never fire here; they carry
                    // the decision once forwarded frames arrive with the
                    // epoch they were routed under.
                    let action = edge::classify(&s.view.view, egress_prg, 0);
                    if action == edge::EdgeAction::Fenced {
                        // Mid-transfer: the losing owner has stopped
                        // accepting and the gaining one has not started.
                        // Refusing is the correct answer — QoS 0 drops,
                        // QoS 1+ goes unacknowledged and the client
                        // retries once the fence lifts.
                        s.routing_fenced = s.routing_fenced.wrapping_add(1);
                        continue;
                    }

                    // Deliver to the matching subscriptions: the exact
                    // bucket for (tenant, topic), then the tenant's
                    // wildcard chain. A full deliver edge holds the
                    // fan-out, and nothing more is read until it goes.
                    s.fanout = Fanout {
                        owed: true,
                        plen,
                        tenant,
                        pub_qos,
                        topic_hash,
                        wild: false,
                        cur: s.exact_head[exact_bucket(tenant, topic_hash)],
                        shared_delivered: [false; MAX_SHARED_GROUPS],
                    };
                    if !fan_out(s, sys) {
                        s.fanouts_held = s.fanouts_held.wrapping_add(1);
                        break;
                    }

                    // end MSG_TOPIC_PUBLISH branch
                } else if mt == wire::MSG_SESSION_DROP {
                    // Body: [session_slot:u32 LE]. Purge every subscription
                    // anchored to this slot so a future client reusing the
                    // numeric slot doesn't inherit the prior client's
                    // delivery routes. A session holds no index of its
                    // own, so this is the one op that sweeps every slot.
                    if plen >= 4 {
                        let slot = u32::from_le_bytes([s.buf[0], s.buf[1], s.buf[2], s.buf[3]]);
                        for i in 0..MAX_SUBS {
                            if s.subs[i].active == 1 && s.subs[i].session_slot == slot {
                                end_subscription(s, i);
                            }
                        }
                    }
                } else if mt == wire::MSG_TOPIC_MOVE {
                    // Body: [session_slot:u32 LE][worker:u8]. The session
                    // kept its slot number and changed worker; every
                    // subscription anchored to the slot now delivers on
                    // that worker's port. Nothing else about the
                    // subscription changes, so a publish matched during
                    // the move is delivered exactly once — to whichever
                    // worker the slot pointed at when it was matched.
                    if plen >= 5 {
                        let slot = u32::from_le_bytes([s.buf[0], s.buf[1], s.buf[2], s.buf[3]]);
                        let worker = s.buf[4];
                        for i in 0..MAX_SUBS {
                            if s.subs[i].active == 1 && s.subs[i].session_slot == slot {
                                s.subs[i].worker = worker;
                                s.moves = s.moves.wrapping_add(1);
                            }
                        }
                    }
                } else if mt == wire::MSG_SNAP_MARK && plen >= 2 {
                    let (partition, mark) = (s.buf[0], s.buf[1]);
                    snap_mark(s, partition, mark);
                    if s.export_part != 0 && !export(s, sys) {
                        break;
                    }
                } // end if mt == MSG_TOPIC_PUBLISH else chain
            } // end for loop
        } // end if s.in_op >= 0

        if let Some(report) = s.ring.due(sys, now, 1) {
            report.run(sys, 0, ring_metrics::NODE, &samples(s));
        }

        // Returning Burst re-runs the domain's exec rotation within the same
        // tick (up to the kernel's pass cap), so a record consumed here
        // reaches its consumer in this tick instead of the next. We burst only
        // when a record was actually consumed: an idle graph reports no burst
        // and the tick costs exactly one pass, as before.
        if worked > 0 {
            StepReturn::Burst
        } else {
            StepReturn::Continue
        }
    }
}
