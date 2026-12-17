//! snap — the committed stream's cursors, and each raft partition's
//! application snapshot: what `durability` captures so the log before it
//! can be trimmed, and what it sends back at boot or when a follower is too
//! far behind for the log to catch it up.
//!
//! The image of a partition is every piece of state its entries left
//! behind, wherever it lives: sessions, logs, offsets, groups and the
//! delivery ledger here; subscriptions in `topic_engine`; retained
//! messages, dedupe entries and queued deliveries in `messaging`. Each
//! piece names the partition it came from, which is how the other modules
//! know what to send (`wire::MSG_SNAP_MARK`) and what an install replaces.
//! The bytes are `image`'s.
//!
//! A capture holds the apply still from before its first record to its
//! last, so the image is the state at one index ([`Phase`]). It leaves as it
//! is written, through a bounded ring; once every record is in the ring,
//! apply goes on while the rest of it leaves.
//!
//! An install marks everything of the partition stale, puts each record in
//! place as it comes, and at the end drops what the image did not name. A
//! session this node serves a client on keeps its connection throughout.
//!
//! ## Per-step bound
//!
//! At most [`CTL_FRAMES`] frames are taken and [`CHUNKS`] chunks written a
//! step; a capture writes records while the ring has room for any one.

use super::abi::SyscallTable;
use super::committed_core::{self, Capture, CommittedCore, Install, Next};
use super::image::{self, Body, Fed};
use super::replica_facade::CommittedEntry;
use super::wire_channels::{self, Read};
use super::*;

const PARTS: usize = MAX_APPLY_PARTITIONS;
const _: () = assert!(PARTS <= 64, "one bit per partition in a u64");
const _: () = assert!(sessions::IMAGE_MAX <= image::IMG_BODY_MAX);
// A queued delivery behind its session and time to live.
const _: () = assert!(OFFLINE_HDR + MAX_PENDING_DLV <= image::IMG_BODY_MAX);

/// Snapshot-control frames taken a step.
const CTL_FRAMES: usize = 8;
/// Chunks of an image written a step.
const CHUNKS: usize = 8;
/// An install that has moved nothing for this long no longer holds back
/// the other partitions' entries.
const INSTALL_STALL_MS: u64 = 5_000;
/// A capture nothing has taken a byte of for this long is given up, so
/// apply goes on.
const CAPTURE_STALL_MS: u64 = 5_000;
/// How long a session an image names only by what it is owed waits for its
/// own partition to say it exists.
const PLACEHOLDER_EXPIRY_S: u32 = 3600;
/// An offline record before its envelope.
const OFFLINE_HDR: usize = 4 + 8 + 1 + 8;
/// A partition byte that names none.
const NO_PARTITION: u8 = 0xFF;

/// Where the capture under way is. Apply is held in every phase but
/// [`Phase::Idle`] and [`Phase::Drain`].
#[derive(Clone, Copy, PartialEq, Eq)]
enum Phase {
    Idle,
    /// Nothing more is applied; the publishes already applied are getting
    /// their dedupe verdicts and leaving for the topic bus.
    Quiesce,
    /// This module's own state is being written.
    Dump(Dump),
    /// `topic_engine` is owed its mark.
    TopicMark,
    /// Its subscriptions are coming; the deliveries it made before the mark
    /// come ahead of them.
    Topic,
    /// `messaging` is sending its part.
    Messaging,
    /// Every record is in the ring.
    Drain,
}

/// What of this module's own state is written next.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(
    not(feature = "kafka"),
    allow(dead_code, reason = "groups and producers are Kafka's")
)]
enum Dump {
    Header,
    Session(usize),
    Control(usize),
    /// A log, then its entries (`k - 1`).
    Log(usize, usize),
    Offset(usize),
    /// A group, then its members (`m - 1`).
    Group(usize, usize),
    Producer(usize),
    /// The deliveries logged after this one.
    Owed(u64),
    Done,
}

pub struct Snap {
    pub in_ctl: i32,
    pub out_export: i32,
    pub out_ack: i32,
    core: CommittedCore<PARTS>,

    // ── Captures ──
    phase: Phase,
    capture: Capture,
    cap_partition: u8,
    cap_term: u64,
    cap_index: u64,
    /// Bytes of the image written to `durability`.
    cap_offset: u64,
    /// When the capture last moved.
    cap_moved_ms: u64,
    /// Given up: what is still coming of it is dropped.
    cap_dropped: bool,
    ring: image::ImageRing,
    /// Captures asked for and not started, and their ids.
    want_local: u64,
    want_portable: u64,
    local_id: [u32; PARTS],
    portable_id: [u32; PARTS],

    // ── Installs ──
    /// The frame being put in place, `frame[at..len]` still to do.
    frame: [u8; wire::APP_SNAPSHOT_FRAME_MAX],
    frame_partition: u8,
    frame_at: usize,
    frame_len: usize,
    frame_live: bool,
    /// It starts an image: the partition's state goes first.
    frame_begins: bool,
    /// It ends one, as of `(term, index)`.
    frame_ends: Option<(u64, u64)>,
    /// What the end has done: the sweep, and the control records passed on
    /// up to this index.
    ended: bool,
    passed_on: u64,
    installing: u64,
    install_moved_ms: u64,
    /// The image is not one of ours: never acknowledged.
    bad: u64,
    record: [image::Assembler; PARTS],
    /// The log the entries coming belong to.
    log_at: [Option<u16>; PARTS],
    /// The cursors the image was captured at, by partition.
    cursors: [[u64; PARTS]; PARTS],
    ack_owed: u64,
    ack_index: [u64; PARTS],

    book: image::ControlBook,

    /// The partitions whose stream has stopped at a gap (said once).
    gapped: u64,
    pub installs: u32,
    pub captures: u32,
    /// State an image could not hold, or this node could not put back.
    pub lost: u32,
}

/// Initialise in place: the ring and the assemblers are too large for the
/// stack.
pub fn init(x: &mut Snap) {
    x.core = CommittedCore::new();
    x.phase = Phase::Idle;
    x.capture = Capture::Local { capture_id: 0 };
    x.cap_dropped = false;
    x.ring.clear();
    x.want_local = 0;
    x.want_portable = 0;
    x.frame_live = false;
    x.installing = 0;
    x.install_moved_ms = 0;
    x.bad = 0;
    for a in x.record.iter_mut() {
        a.next();
    }
    x.log_at = [None; PARTS];
    x.ack_owed = 0;
    for p in 0..PARTS {
        x.book.clear(p as u8);
    }
    x.gapped = 0;
    x.installs = 0;
    x.captures = 0;
    x.lost = 0;
}

// ── The committed stream ────────────────────────────────────────────

/// What to do with the frame at the front of the committed stream.
pub enum Judged {
    /// Apply it: partition, term, index. Then [`applied`].
    Apply((u16, u64, u64)),
    /// Nothing in it for this node: discard it.
    Take,
    /// Not its turn: leave it in the channel.
    Leave,
}

/// Judge the committed entry in `s.in_buf[..len]`.
///
/// # Safety
/// `sys` must be the live kernel syscall table.
pub unsafe fn judge(s: &mut ModuleState, sys: &SyscallTable, len: usize) -> Judged {
    let Some(payload) = s.in_buf.get(..len) else {
        return Judged::Take;
    };
    match s.snap.core.next(payload) {
        // Past the cursors this node keeps, the state has nowhere to say
        // which partition it came from.
        Ok(Next::Apply(e)) if usize::from(e.partition_id) < PARTS => {
            s.snap.gapped &= !(1 << e.partition_id);
            Judged::Apply((e.partition_id, e.term, e.index))
        }
        Ok(Next::Duplicate { .. }) => Judged::Take,
        Ok(Next::Hold { .. }) => Judged::Leave,
        Ok(Next::Gap {
            partition_id,
            expected,
            got,
        }) => {
            // Only a snapshot ends it. One that never comes is a log that
            // lost entries: this node stops here rather than apply past
            // them, and says so once.
            let bit = 1u64 << (partition_id % 64);
            if s.snap.gapped & bit == 0 {
                s.snap.gapped |= bit;
                say(
                    sys,
                    2,
                    b"[sess] apply gap",
                    &[
                        (b" p=", u64::from(partition_id)),
                        (b" next=", expected),
                        (b" got=", got),
                    ],
                );
            }
            Judged::Leave
        }
        Ok(Next::Apply(e)) => {
            say(
                sys,
                1,
                b"[sess] entry of no partition here",
                &[(b" p=", u64::from(e.partition_id))],
            );
            Judged::Take
        }
        Err(_) => {
            dev_log(sys, 1, b"[sess] bad committed entry".as_ptr(), 26);
            Judged::Take
        }
    }
}

/// The entry [`judge`] gave is applied.
pub fn applied(s: &mut ModuleState, partition_id: u16, term: u64, index: u64) {
    let done = s.snap.core.applied(&CommittedEntry {
        partition_id,
        term,
        index,
        command: &[],
    });
    if done.is_ok() {
        s.apply_index[apply_slot(partition_id)] = index;
    }
}

/// Whether nothing may be applied now: a capture is reading the state, or
/// an image is going in. An install holds back every partition, since one
/// partition's publishes go to subscriptions another's image holds.
pub fn apply_held(s: &ModuleState, now: u64) -> bool {
    still(s)
        || (s.snap.installing != 0 && now.wrapping_sub(s.snap.install_moved_ms) < INSTALL_STALL_MS)
}

/// Whether a capture is reading the state: nothing may change it.
pub fn still(s: &ModuleState) -> bool {
    !matches!(s.snap.phase, Phase::Idle | Phase::Drain)
}

/// Whether the next frame from `topic_engine` or `messaging` may be read: a
/// record of a capture needs room in the ring.
pub fn takes_record(s: &ModuleState) -> bool {
    !matches!(s.snap.phase, Phase::Topic | Phase::Messaging)
        || s.snap.cap_dropped
        || s.snap.ring.has_room()
}

// ── Records for other modules ───────────────────────────────────────

/// How many of a control-plane record's first bytes say what it replaces,
/// or `None` for an entry nobody reads the latest of.
fn control_key(b: &[u8]) -> Option<usize> {
    use wire::RecordKind;
    const TAG: usize = wire::RECORD_TAG_LEN;
    let n = if RecordKind::RoutingEpoch.begins(b) {
        TAG
    } else if RecordKind::TenantQuota.begins(b) || RecordKind::ShardMap.begins(b) {
        // The tenant, or the shard.
        TAG + 4
    } else if RecordKind::Migration.begins(b) {
        // The migration. The record that made it active is kept beside its
        // latest: reading it is what moves the shards.
        match b.get(TAG + 8) {
            Some(&wire::MIG_ACTIVE) => TAG + 8 + 1,
            _ => TAG + 8,
        }
    } else if b.starts_with(&wire::QA_SWAP_RECORD_MAGIC) {
        // The anchor.
        4 + 8
    } else {
        return None;
    };
    (b.len() >= n).then_some(n)
}

/// Keep the entry in `s.in_buf`, which is no Quantum operation, for the
/// partition's images when a module that keeps no snapshot reads it.
pub fn note_control(s: &mut ModuleState, partition: u16, term: u64, index: u64, end: usize) {
    if let Some(body) = s.in_buf.get(wire::COMMITTED_ENTRY_HDR..end) {
        if let Some(n) = control_key(body) {
            s.snap.book.note(partition as u8, term, index, n, body);
        }
    }
}

/// A delivery has been queued in `messaging` for session `slot`. One queued
/// after a capture's mark is behind it, so it is written to the image here.
pub fn note_queued(s: &mut ModuleState, slot: u32, env: &[u8]) {
    if s.snap.phase == Phase::Messaging {
        write_queued(s, slot, u64::MAX, env);
    }
}

/// Write one delivery owed to session `slot` to the image, if the image's
/// partition carried it and the session exists.
fn write_queued(s: &mut ModuleState, slot: u32, ttl_ms: u64, env: &[u8]) {
    let si = slot as usize;
    if s.snap.cap_dropped
        || env.get(wire::DELIVERY_FROM) != Some(&(s.snap.cap_partition + 1))
        || !sessions::holds(&s.sessions, si)
    {
        return;
    }
    let partition = sessions::partition(&s.sessions, si).unwrap_or(NO_PARTITION);
    let wrote = s.snap.ring.record(
        image::IMG_OFFLINE,
        &[
            &sessions::tenant(&s.sessions, si).to_le_bytes(),
            &sessions::stream_hash(&s.sessions, si).to_le_bytes(),
            &[partition],
            &ttl_ms.to_le_bytes(),
            env,
        ],
    );
    if !wrote {
        // Unsaid, the image would pass for whole.
        give_up(&mut s.snap);
    }
}

// ── Captures ────────────────────────────────────────────────────────

/// Drop the capture under way. What other modules are still sending of it
/// is read and let go.
fn give_up(x: &mut Snap) {
    x.cap_dropped = true;
    x.lost = x.lost.wrapping_add(1);
    x.ring.clear();
}

/// A frame of another module's export, in `s.in_buf[..len]`.
///
/// # Safety
/// `sys` must be the live kernel syscall table.
pub unsafe fn on_export(
    s: &mut ModuleState,
    sys: &SyscallTable,
    msg_type: u8,
    len: usize,
    from_messaging: bool,
) {
    let want = if from_messaging {
        Phase::Messaging
    } else {
        Phase::Topic
    };
    if s.snap.phase != want {
        return;
    }
    if msg_type == wire::MSG_SNAP_RECORD {
        let mut buf = [0u8; 1 + image::IMG_BODY_MAX];
        let (Some(to), Some(rec)) = (buf.get_mut(..len), s.in_buf.get(..len)) else {
            give_up(&mut s.snap);
            return;
        };
        for (d, b) in to.iter_mut().zip(rec) {
            *d = *b;
        }
        let Some((&kind, body)) = to.split_first() else {
            return;
        };
        if kind != image::IMG_OFFLINE {
            if !s.snap.cap_dropped && !s.snap.ring.record(kind, &[body]) {
                give_up(&mut s.snap);
            }
            return;
        }
        // `[session_slot:u32][ttl_ms:u64][env]`: the slot means nothing
        // anywhere else.
        let mut b = Body::new(body);
        let (slot, ttl) = (b.u32(), b.u64());
        write_queued(s, slot, ttl, b.rest());
        return;
    }
    // MSG_SNAP_END.
    if !from_messaging {
        let mark = [s.snap.cap_partition, wire::SNAP_MARK_EXPORT];
        to_messaging(s, sys, wire::MSG_SNAP_MARK, &mark);
        s.snap.phase = Phase::Messaging;
        if s.out_messaging < 0 {
            s.snap.phase = Phase::Drain;
        }
        return;
    }
    // What is parked here is in no queue yet.
    let mut order = [0usize; PENDING_DLV_SLOTS];
    let parked = correlate::dlv_order(&s.correlate, &mut order);
    let mut buf = [0u8; MAX_PENDING_DLV];
    for &k in order.iter().take(parked) {
        let n = correlate::dlv_len(&s.correlate, k);
        if !correlate::dlv_copy_out(&s.correlate, k, &mut buf) {
            continue;
        }
        if let (Some(env), Some(slot)) = (buf.get(..n), buf.first_chunk::<4>()) {
            write_queued(s, u32::from_le_bytes(*slot), u64::MAX, env);
        }
    }
    s.snap.phase = Phase::Drain;
}

/// Start the next capture asked for, if none is under way and its
/// partition is whole.
fn start(s: &mut ModuleState, now: u64) -> bool {
    let x = &mut s.snap;
    if x.phase != Phase::Idle || x.frame_live {
        return false;
    }
    let mut want = (x.want_local | x.want_portable) & !x.installing;
    while want != 0 {
        let p = want.trailing_zeros() as usize;
        let bit = 1u64 << p;
        want &= want - 1;
        if x.core.holding(p as u16) {
            continue;
        }
        // A peer waits on a portable one.
        x.capture = if x.want_portable & bit != 0 {
            x.want_portable &= !bit;
            Capture::Portable {
                xfer_id: x.portable_id[p],
            }
        } else {
            x.want_local &= !bit;
            Capture::Local {
                capture_id: x.local_id[p],
            }
        };
        if x.book.lost() {
            // A record the control plane needs is in the log alone: without
            // an image, the log stays.
            x.lost = x.lost.wrapping_add(1);
            continue;
        }
        x.cap_partition = p as u8;
        x.cap_offset = 0;
        x.cap_moved_ms = now;
        x.cap_dropped = false;
        x.ring.clear();
        x.phase = Phase::Quiesce;
        return true;
    }
    false
}

/// Take the capture on as far as it goes without another module.
///
/// # Safety
/// `sys` must be the live kernel syscall table.
unsafe fn advance(s: &mut ModuleState, sys: &SyscallTable, now: u64) {
    // Once the capture is answered the log may be trimmed to it, so what
    // must outlive that is said first.
    if s.snap.phase == Phase::Quiesce
        && correlate::stash_free(&s.correlate) == STASH_SLOTS
        && floor_said(s, sys, u16::from(s.snap.cap_partition))
    {
        let p = u16::from(s.snap.cap_partition);
        s.snap.cap_term = s.snap.core.last_term(p);
        s.snap.cap_index = s.snap.core.cursor(p);
        s.snap.phase = Phase::Dump(Dump::Header);
    }
    while let Phase::Dump(at) = s.snap.phase {
        if at == Dump::Done {
            s.snap.phase = Phase::TopicMark;
            break;
        }
        if !s.snap.cap_dropped && !s.snap.ring.has_room() {
            break;
        }
        let next = if s.snap.cap_dropped {
            Dump::Done
        } else {
            dump(s, at, now)
        };
        s.snap.phase = Phase::Dump(next);
    }
    if s.snap.phase == Phase::TopicMark {
        let mark = [s.snap.cap_partition, wire::SNAP_MARK_EXPORT];
        if s.snap.cap_dropped || s.out_topic < 0 {
            s.snap.phase = Phase::Drain;
        } else if try_emit(sys, s.out_topic, wire::MSG_SNAP_MARK, &mark) {
            s.snap.phase = Phase::Topic;
        }
    }
    if s.snap.phase == Phase::Idle {
        return;
    }
    emit(s, sys, now);
    let x = &mut s.snap;
    if !x.cap_dropped && now.wrapping_sub(x.cap_moved_ms) >= CAPTURE_STALL_MS {
        dev_log(sys, 2, b"[sess] snapshot capture stalled".as_ptr(), 31);
        give_up(x);
    }
    if x.cap_dropped && x.phase == Phase::Drain {
        x.phase = Phase::Idle;
    }
}

/// Write what the ring holds to `durability`.
///
/// # Safety
/// `sys` must be the live kernel syscall table.
unsafe fn emit(s: &mut ModuleState, sys: &SyscallTable, now: u64) {
    let x = &mut s.snap;
    let most = match x.capture {
        Capture::Local { .. } => wire::APP_SNAPSHOT_CHUNK_BODY,
        Capture::Portable { .. } => wire::XFER_CHUNK_BODY,
    };
    for _ in 0..CHUNKS {
        let all_in = x.phase == Phase::Drain;
        if x.cap_dropped || (x.ring.len() < most && !all_in) {
            return;
        }
        let mut body = [0u8; wire::APP_SNAPSHOT_CHUNK_BODY];
        let n = x.ring.peek(&mut body[..most]);
        let done = all_in && n == x.ring.len();
        let mut out = [0u8; wire::APP_SNAPSHOT_FRAME_MAX];
        let Some((msg_type, len)) = committed_core::encode_capture_chunk(
            &mut out,
            x.capture,
            x.cap_term,
            x.cap_index,
            x.cap_offset,
            done,
            &body[..n],
        ) else {
            give_up(x);
            return;
        };
        if wire_channels::channel_write_partitioned(
            sys,
            x.out_export,
            u16::from(x.cap_partition),
            msg_type,
            &out[..len],
        ) <= 0
        {
            return;
        }
        x.ring.consume(n);
        x.cap_offset += n as u64;
        x.cap_moved_ms = now;
        if done {
            x.phase = Phase::Idle;
            x.captures = x.captures.wrapping_add(1);
            let (p, index, bytes) = (x.cap_partition, x.cap_index, x.cap_offset);
            say(
                sys,
                3,
                b"[sess] snapshot out",
                &[
                    (b" p=", u64::from(p)),
                    (b" index=", index),
                    (b" bytes=", bytes),
                ],
            );
            return;
        }
    }
}

/// Write the record at `at`, if there is one, and say what is next. The
/// ring has room for any one record.
fn dump(s: &mut ModuleState, at: Dump, now: u64) -> Dump {
    let partition = s.snap.cap_partition;
    let tag = partition + 1;
    let ring = &mut s.snap.ring;
    // A record no image can hold: refused, and the capture with it.
    let mut whole = true;
    let next = match at {
        Dump::Header => {
            let mut b = [0u8; 1 + replay::TAIL_MAX];
            b[0] = image::IMG_VERSION;
            let n = replay::HandoffTail::from_apply(0, &s.apply_index).encode(&mut b[1..]);
            whole = n != 0 && ring.record(image::IMG_HEADER, &[&b[..1 + n]]);
            Dump::Session(0)
        }
        Dump::Session(from) => {
            let mut b = [0u8; sessions::IMAGE_MAX];
            let mut si = from;
            while si < MAX_SESSIONS {
                let n = sessions::image_export(&s.sessions, si, partition, now, &mut b);
                si += 1;
                if n != 0 {
                    whole = ring.record(image::IMG_SESSION, &[&b[..n]]);
                    break;
                }
            }
            if si < MAX_SESSIONS {
                Dump::Session(si)
            } else {
                Dump::Control(0)
            }
        }
        Dump::Control(i) => {
            if let Some(c) = s.snap.book.get(i).filter(|c| c.part == tag) {
                whole = ring.record(
                    image::IMG_CONTROL,
                    &[&c.term.to_le_bytes(), &c.index.to_le_bytes(), c.body()],
                );
            }
            if i + 1 < image::CONTROL_SLOTS {
                Dump::Control(i + 1)
            } else {
                Dump::Log(0, 0)
            }
        }
        Dump::Log(pi, 0) => match store::image_log(&s.store, pi, tag) {
            Some(l) => {
                whole = ring.record(
                    image::IMG_LOG,
                    &[
                        &l.partition.to_le_bytes(),
                        &l.log_start.to_le_bytes(),
                        &l.next_offset.to_le_bytes(),
                        &l.retention_floor.to_le_bytes(),
                        &[l.topic.len() as u8],
                        l.topic,
                        &anchors(&s.store, pi),
                    ],
                );
                Dump::Log(pi, 1)
            }
            None if pi + 1 < KSTORE_PARTS => Dump::Log(pi + 1, 0),
            None => Dump::Offset(0),
        },
        Dump::Log(pi, k) => match store::image_entry(&s.store, pi, k - 1) {
            Some((data, flags, offset, nrec, at_ms)) => {
                whole = ring.record(
                    image::IMG_LOG_ENTRY,
                    &[
                        &[flags],
                        &offset.to_le_bytes(),
                        &nrec.to_le_bytes(),
                        &now.saturating_sub(at_ms).to_le_bytes(),
                        data,
                    ],
                );
                Dump::Log(pi, k + 1)
            }
            None if pi + 1 < KSTORE_PARTS => Dump::Log(pi + 1, 0),
            None => Dump::Offset(0),
        },
        #[cfg(feature = "kafka")]
        Dump::Offset(i) => {
            if let Some((group, topic, part, offset)) =
                consumers::image_offset(&s.consumers, i, tag)
            {
                whole = ring.record(
                    image::IMG_OFFSET,
                    &[
                        &part.to_le_bytes(),
                        &offset.to_le_bytes(),
                        &[group.len() as u8],
                        group,
                        topic,
                    ],
                );
            }
            if i + 1 < KOFFSETS {
                Dump::Offset(i + 1)
            } else {
                Dump::Group(0, 0)
            }
        }
        #[cfg(feature = "kafka")]
        Dump::Group(gi, m) => match consumers::image_group(&s.consumers, gi, tag) {
            Some((name, generation)) => {
                if m == 0 {
                    whole = ring.record(image::IMG_GROUP, &[&generation.to_le_bytes(), name]);
                } else if let Some((id, assign)) = consumers::image_member(&s.consumers, gi, m - 1)
                {
                    whole = ring.record(
                        image::IMG_MEMBER,
                        &[&[name.len() as u8], name, &[id.len() as u8], id, assign],
                    );
                }
                if m < KGROUP_MEMBERS {
                    Dump::Group(gi, m + 1)
                } else if gi + 1 < KGROUPS {
                    Dump::Group(gi + 1, 0)
                } else {
                    Dump::Producer(0)
                }
            }
            None if gi + 1 < KGROUPS => Dump::Group(gi + 1, 0),
            None => Dump::Producer(0),
        },
        #[cfg(feature = "kafka")]
        Dump::Producer(i) => {
            if let Some((id, log, epoch, seq, base)) = s.idem.image_entry(i, tag) {
                whole = ring.record(
                    image::IMG_PRODUCER,
                    &[
                        &id.to_le_bytes(),
                        &log.to_le_bytes(),
                        &epoch.to_le_bytes(),
                        &seq.to_le_bytes(),
                        &base.to_le_bytes(),
                    ],
                );
            }
            if i + 1 < kafka_idem::MAX_PRODUCERS {
                Dump::Producer(i + 1)
            } else {
                Dump::Owed(0)
            }
        }
        #[cfg(not(feature = "kafka"))]
        Dump::Offset(_) | Dump::Group(..) | Dump::Producer(_) => Dump::Owed(0),
        Dump::Owed(after) => match s.ledger.image_next(tag, after) {
            Some(e) => {
                let mut b = [0u8; replay::DELIVER_FIXED + replay::DELIVER_BODY_MAX];
                let n = replay::encode_deliver(
                    &mut b,
                    &replay::Deliver {
                        stream_hash: e.stream_hash,
                        generation: e.generation,
                        packet_id: e.packet_id,
                        qos: e.qos,
                        body: e.body(),
                    },
                );
                whole = n != 0
                    && ring.record(
                        image::IMG_OWED,
                        &[&e.tenant.to_le_bytes(), &[e.released], &b[..n]],
                    );
                Dump::Owed(e.seq)
            }
            None => Dump::Done,
        },
        Dump::Done => Dump::Done,
    };
    if !whole {
        give_up(&mut s.snap);
    }
    next
}

/// Bytes of one offset anchor in a log's record.
#[cfg(feature = "kafka")]
const ANCHOR: usize = 8 + 8 + 2;
#[cfg(feature = "kafka")]
const ANCHORS: usize = ANCHOR * kafka_log::OFFSET_ANCHORS;
#[cfg(not(feature = "kafka"))]
const ANCHORS: usize = 0;

/// Log `pi`'s offset anchors, oldest first; the rest zeros, which name no
/// raft entry.
#[cfg(feature = "kafka")]
fn anchors(st: &store::Store, pi: usize) -> [u8; ANCHORS] {
    let mut b = [0u8; ANCHORS];
    let Some(p) = st.parts.get(pi) else {
        return b;
    };
    for (i, to) in b.chunks_exact_mut(ANCHOR).enumerate() {
        let Some((offset, index, partition)) = p.offset_index.anchor(i) else {
            break;
        };
        to[..8].copy_from_slice(&offset.to_le_bytes());
        to[8..16].copy_from_slice(&index.to_le_bytes());
        to[16..18].copy_from_slice(&partition.to_le_bytes());
    }
    b
}

#[cfg(not(feature = "kafka"))]
fn anchors(_st: &store::Store, _pi: usize) -> [u8; ANCHORS] {
    []
}

// ── Installs ────────────────────────────────────────────────────────

/// Read the next snapshot-control frame. A request is noted; a chunk of an
/// image becomes the frame to put in place. `false` with none to read.
///
/// # Safety
/// `sys` must be the live kernel syscall table.
unsafe fn read_ctl(s: &mut ModuleState, sys: &SyscallTable, now: u64) -> bool {
    let x = &mut s.snap;
    let (pid, msg_type, len) = match wire_channels::read_partitioned(sys, x.in_ctl, &mut x.frame) {
        Read::Frame((pid, mt), n) => (pid, mt, usize::from(n)),
        Read::Empty => return false,
        Read::Oversize(_) => return true,
    };
    let p = usize::from(pid);
    if p >= PARTS {
        dev_log(sys, 1, b"[sess] snapshot of no partition here".as_ptr(), 36);
        return true;
    }
    let bit = 1u64 << p;
    let Some(payload) = x.frame.get(..len) else {
        return true;
    };
    match committed_core::capture_request(msg_type, payload) {
        Some(Capture::Local { capture_id }) => {
            x.want_local |= bit;
            x.local_id[p] = capture_id;
            return true;
        }
        Some(Capture::Portable { xfer_id }) => {
            x.want_portable |= bit;
            x.portable_id[p] = xfer_id;
            return true;
        }
        None => {}
    }
    // Each body is the frame's tail.
    let (body_len, begins, ends) = match x.core.install(pid, msg_type, payload) {
        Ok(Some(Install::Begin { .. })) => (0, true, None),
        Ok(Some(Install::Chunk { body, begins, .. })) => (body.len(), begins, None),
        Ok(Some(Install::Reset {
            base_index,
            base_term,
            body,
            begins,
            ..
        })) => (body.len(), begins, Some((base_term, base_index))),
        Ok(Some(Install::Held { base_index, .. })) => {
            x.ack_owed |= bit;
            x.ack_index[p] = base_index;
            return true;
        }
        Ok(Some(Install::Abandoned { .. })) => {
            x.installing &= !bit;
            say(
                sys,
                2,
                b"[sess] install abandoned",
                &[(b" p=", u64::from(pid))],
            );
            return true;
        }
        Ok(None) => return true,
        Err(_) => {
            say(
                sys,
                1,
                b"[sess] bad snapshot frame",
                &[(b" p=", u64::from(pid))],
            );
            return true;
        }
    };
    x.installing |= bit;
    x.install_moved_ms = now;
    x.frame_partition = p as u8;
    x.frame_at = len - body_len;
    x.frame_len = len;
    x.frame_begins = begins;
    x.frame_ends = ends;
    x.ended = false;
    x.passed_on = 0;
    x.frame_live = true;
    true
}

/// Put the frame in place, as far as the edges its records go out on have
/// room. `true` once it is done with.
///
/// # Safety
/// `sys` must be the live kernel syscall table.
unsafe fn place(s: &mut ModuleState, sys: &SyscallTable, now: u64) -> bool {
    let p = s.snap.frame_partition;
    let bit = 1u64 << p;
    let at = usize::from(p);
    if s.snap.frame_begins {
        if !has_room(sys, s.out_topic, APPLY_TOPIC_ROOM) || !messaging_room(s, APPLY_ROOM) {
            return false;
        }
        begin(s, sys, p);
        s.snap.frame_begins = false;
    }
    while s.snap.bad & bit == 0 {
        let x = &mut s.snap;
        let input = x.frame.get(x.frame_at..x.frame_len).unwrap_or(&[]);
        let (n, fed) = x.record[at].feed(input);
        x.frame_at += n;
        match fed {
            Fed::More => break,
            Fed::Record => {
                if !has_room(sys, s.out_topic, APPLY_TOPIC_ROOM) || !messaging_room(s, APPLY_ROOM) {
                    // The record stays whole in its assembler.
                    return false;
                }
                let whole = restore(s, sys, p, now);
                s.snap.record[at].next();
                if !whole {
                    s.snap.bad |= bit;
                }
            }
            Fed::Bad => x.bad |= bit,
        }
    }
    let Some((term, index)) = s.snap.frame_ends else {
        return true;
    };
    if s.snap.record[at].partial() {
        s.snap.bad |= bit;
    }
    if s.snap.bad & bit != 0 {
        // Never acknowledged: `durability` sends another, or stops here
        // and says so.
        say(
            sys,
            1,
            b"[sess] snapshot unreadable",
            &[(b" p=", u64::from(p))],
        );
        s.snap.installing &= !bit;
        return true;
    }
    end(s, sys, p, term, index)
}

/// An image of `partition` starts: what came from it is stale, and what it
/// holds whole is dropped now.
///
/// # Safety
/// `sys` must be the live kernel syscall table.
unsafe fn begin(s: &mut ModuleState, sys: &SyscallTable, partition: u8) {
    let tag = partition + 1;
    let at = usize::from(partition);
    sessions::image_begin(&mut s.sessions, partition);
    store::image_begin(&mut s.store, tag);
    #[cfg(feature = "kafka")]
    {
        consumers::image_begin(&mut s.consumers, tag);
        s.idem.image_begin(tag);
    }
    s.ledger.image_begin(tag);
    let x = &mut s.snap;
    x.book.clear(partition);
    x.record[at].next();
    x.log_at[at] = None;
    x.cursors[at] = [0; PARTS];
    x.bad &= !(1u64 << partition);
    x.gapped &= !(1u64 << partition);
    let mark = [partition, wire::SNAP_MARK_BEGIN];
    try_emit(sys, s.out_topic, wire::MSG_SNAP_MARK, &mark);
    to_messaging(s, sys, wire::MSG_SNAP_MARK, &mark);
}

/// Put the whole record in `partition`'s assembler in place. `false` when
/// the image is not one this build reads.
///
/// # Safety
/// `sys` must be the live kernel syscall table.
unsafe fn restore(s: &mut ModuleState, sys: &SyscallTable, partition: u8, now: u64) -> bool {
    let tag = partition + 1;
    let at = usize::from(partition);
    let mut buf = [0u8; image::IMG_BODY_MAX];
    let (kind, n) = {
        let (kind, body) = s.snap.record[at].record();
        for (d, b) in buf.iter_mut().zip(body) {
            *d = *b;
        }
        (kind, body.len())
    };
    let body = buf.get(..n).unwrap_or(&[]);
    let mut b = Body::new(body);
    // Whether this node had somewhere to put it.
    let mut kept = true;
    match kind {
        image::IMG_HEADER => {
            if b.u8() != image::IMG_VERSION {
                return false;
            }
            let Some(tail) = replay::HandoffTail::decode(b.rest()) else {
                return false;
            };
            for (p, c) in s.snap.cursors[at].iter_mut().enumerate() {
                *c = tail.cursor(p as u16);
            }
        }
        image::IMG_SESSION => {
            kept = sessions::image_restore(&mut s.sessions, partition, now, body).is_some();
        }
        image::IMG_SUBSCRIPTION => {
            let (tenant, stream, options) = (b.u32(), b.u64(), b.u8());
            let mut filter = b.rest();
            let sub_id = wire::take_sub_id(options, &mut filter);
            let (Some(sub_id), true) = (sub_id, b.ok()) else {
                return false;
            };
            let options = options & !wire::SUB_HAS_ID;
            let slot = match sessions::find_by_stream(&s.sessions, tenant, stream) {
                Some(si) => {
                    let beside = options & !wire::SUB_QOS;
                    let qos = options & wire::SUB_QOS;
                    s.sub_book
                        .subscribe_with(si as u32, qos, beside, sub_id, filter);
                    si as u32
                }
                None => SESSION_SLOT_REMOTE,
            };
            let mut sub = Subscribe::new(s, tenant, slot, stream, 0, tag, false);
            sub.filter(0, options, sub_id, filter);
            sub.send(s, sys);
        }
        image::IMG_RETAINED => {
            let mut w = [0u8; image::IMG_BODY_MAX + 1];
            for (d, b) in w.iter_mut().zip(body.iter().chain(&[tag])) {
                *d = *b;
            }
            to_messaging(
                s,
                sys,
                wire::MSG_RETAINED_WRITE,
                w.get(..n + 1).unwrap_or(&[]),
            );
        }
        image::IMG_DEDUP => {
            let mut w = [0u8; 2 + wire::DEDUP_KEY_LEN + 1 + 8];
            w[0] = image::IMG_DEDUP;
            w[1] = tag;
            for (d, b) in w[2..].iter_mut().zip(body) {
                *d = *b;
            }
            to_messaging(s, sys, wire::MSG_SNAP_RECORD, &w);
        }
        image::IMG_OFFLINE => {
            let (tenant, stream, home, ttl) = (b.u32(), b.u64(), b.u8(), b.u64());
            let env = b.rest();
            if !b.ok() || env.len() < 14 || env.len() > MAX_PENDING_DLV {
                return false;
            }
            let held = match sessions::find_by_stream(&s.sessions, tenant, stream) {
                Some(si) => Some(si),
                // Unknown because its partition has not said so yet, or
                // because it has ended since the image was taken.
                None => {
                    let h = usize::from(home);
                    if h < PARTS && s.apply_index[h] < s.snap.cursors[at][h] {
                        let si = sessions::image_placeholder(
                            &mut s.sessions,
                            tenant,
                            stream,
                            home,
                            PLACEHOLDER_EXPIRY_S,
                            now,
                        );
                        kept = si.is_some();
                        si
                    } else {
                        None
                    }
                }
            };
            if let Some(si) = held {
                let slot = (si as u32).to_le_bytes();
                let mut w = [0u8; 2 + 4 + 8 + MAX_PENDING_DLV];
                let parts: [&[u8]; 5] = [
                    &[image::IMG_OFFLINE, tag],
                    &slot,
                    &ttl.to_le_bytes(),
                    // The envelope names its session by slot too.
                    &slot,
                    env.get(4..).unwrap_or(&[]),
                ];
                let mut len = 0usize;
                for (d, b) in w.iter_mut().zip(parts.into_iter().flatten()) {
                    *d = *b;
                    len += 1;
                }
                to_messaging(s, sys, wire::MSG_SNAP_RECORD, w.get(..len).unwrap_or(&[]));
                if sessions::is_active(&s.sessions, si) {
                    want_drain(s, si as u32);
                }
            }
        }
        image::IMG_LOG => {
            let (partition, log_start, next_offset, retention_floor, tl) =
                (b.u16(), b.u64(), b.u64(), b.u64(), b.u8());
            let topic = b.take(usize::from(tl));
            if !b.ok() {
                return false;
            }
            let pi = store::image_restore_log(
                &mut s.store,
                &store::ImageLog {
                    topic,
                    partition,
                    log_start,
                    next_offset,
                    retention_floor,
                },
                tag,
            );
            s.snap.log_at[at] = pi.map(|pi| pi as u16);
            kept = pi.is_some();
            #[cfg(feature = "kafka")]
            if let Some(p) = pi.and_then(|pi| s.store.parts.get_mut(pi)) {
                loop {
                    let (offset, index, raft) = (b.u64(), b.u64(), b.u16());
                    if !b.ok() || index == 0 {
                        break;
                    }
                    p.offset_index.note_append(offset, index, raft, 1);
                }
            }
        }
        image::IMG_LOG_ENTRY => {
            let (flags, offset, nrec, age) = (b.u8(), b.u64(), b.u32(), b.u64());
            let data = b.rest();
            if !b.ok() {
                return false;
            }
            if let Some(pi) = s.snap.log_at[at] {
                store::image_restore_entry(
                    &mut s.store,
                    usize::from(pi),
                    data,
                    flags,
                    offset,
                    nrec,
                    now.saturating_sub(age),
                );
            }
        }
        #[cfg(feature = "kafka")]
        image::IMG_OFFSET => {
            let (part, offset, gl) = (b.u16(), b.u64() as i64, b.u8());
            let group = b.take(usize::from(gl));
            let topic = b.rest();
            if !b.ok() {
                return false;
            }
            consumers::offset_store(&mut s.consumers, group, topic, part, offset);
            consumers::offset_applied(&mut s.consumers, group, topic, part, tag);
        }
        #[cfg(feature = "kafka")]
        image::IMG_GROUP => {
            let generation = b.u32() as i32;
            let name = b.rest();
            kept = consumers::group_generation_raise(&mut s.consumers, name, generation);
            consumers::group_applied(&mut s.consumers, name, tag);
        }
        #[cfg(feature = "kafka")]
        image::IMG_MEMBER => {
            let gl = b.u8();
            let name = b.take(usize::from(gl));
            let ml = b.u8();
            let id = b.take(usize::from(ml));
            let assign = b.rest();
            if !b.ok() {
                return false;
            }
            kept = consumers::member_restore(&mut s.consumers, name, id, assign);
        }
        #[cfg(feature = "kafka")]
        image::IMG_PRODUCER => {
            let (id, log, epoch, seq, base) = (
                b.u64() as i64,
                b.u64(),
                b.u16() as i16,
                b.u32() as i32,
                b.u64() as i64,
            );
            if !b.ok() {
                return false;
            }
            s.idem.commit(id, epoch, log, seq, base);
            s.idem.applied_from(id, log, tag);
        }
        image::IMG_OWED => {
            let (tenant, released) = (b.u32(), b.u8());
            let Some(d) = replay::decode_deliver(b.rest()) else {
                return false;
            };
            kept = s.ledger.record(tenant, &d);
            s.ledger.logged_by(tenant, d.stream_hash, d.packet_id, tag);
            if released != 0 {
                s.ledger.ack(
                    tenant,
                    &replay::DeliverAck {
                        stream_hash: d.stream_hash,
                        generation: d.generation,
                        packet_id: d.packet_id,
                        stage: replay::ACK_RELEASED,
                    },
                );
            }
        }
        image::IMG_CONTROL => {
            let (term, index) = (b.u64(), b.u64());
            let rec = b.rest();
            let Some(key) = control_key(rec) else {
                return false;
            };
            s.snap.book.note(partition, term, index, key, rec);
        }
        // Of a variant this build leaves out, or a later build's addition.
        _ => {}
    }
    if !kept {
        s.snap.lost = s.snap.lost.wrapping_add(1);
        dev_log(
            sys,
            1,
            b"[sess] snapshot: no room for a record".as_ptr(),
            37,
        );
    }
    true
}

/// The image of `partition`, as of `(term, index)`, is in: drop what it did
/// not name, pass the control-plane records on, and owe the
/// acknowledgement. `false` when an edge has no room for what is left.
///
/// # Safety
/// `sys` must be the live kernel syscall table.
unsafe fn end(
    s: &mut ModuleState,
    sys: &SyscallTable,
    partition: u8,
    term: u64,
    index: u64,
) -> bool {
    let at = usize::from(partition);
    if !s.snap.ended {
        if !has_room(sys, s.out_topic, APPLY_TOPIC_ROOM) || !messaging_room(s, PLACEMENT_ROOM) {
            return false;
        }
        let (mbox, flow, book, owed, out) = (
            &mut s.mbox,
            &mut s.mflow,
            &mut s.sub_book,
            &mut s.disc_owed,
            s.out_messaging,
        );
        sessions::image_end(&mut s.sessions, partition, |si, conn| {
            let slot = si as u32;
            send_messaging(
                mbox,
                sys,
                out,
                wire::MSG_OFFLINE_RELEASE,
                &slot.to_le_bytes(),
            );
            flow.release(slot);
            book.clear(slot);
            // Its session ended while this node was behind.
            if let Some(conn) = conn {
                reply_hold::owe(owed, conn, wire::MQTT_REASON_TRY_ELSEWHERE);
            }
        });
        s.session_count = (0..MAX_SESSIONS)
            .filter(|&i| sessions::is_active(&s.sessions, i))
            .count() as u32;
        // Its subscriptions go with the engine's own sweep.
        try_emit(
            sys,
            s.out_topic,
            wire::MSG_SNAP_MARK,
            &[partition, wire::SNAP_MARK_END],
        );
        s.snap.ended = true;
    }
    // In log order, as their readers would have had them.
    while let Some(c) = (0..image::CONTROL_SLOTS)
        .filter_map(|i| s.snap.book.get(i))
        .filter(|c| c.part == partition + 1 && c.index > s.snap.passed_on)
        .min_by_key(|c| c.index)
        .copied()
    {
        let body = c.body();
        let mut e = [0u8; wire::COMMITTED_ENTRY_HDR + image::CONTROL_BODY];
        let parts: [&[u8]; 4] = [
            &u16::from(partition).to_le_bytes(),
            &c.term.to_le_bytes(),
            &c.index.to_le_bytes(),
            body,
        ];
        for (d, b) in e.iter_mut().zip(parts.into_iter().flatten()) {
            *d = *b;
        }
        let n = wire::COMMITTED_ENTRY_HDR + body.len();
        if s.out_cp >= 0
            && !try_emit(
                sys,
                s.out_cp,
                wire::MSG_COMMITTED_ENTRY,
                e.get(..n).unwrap_or(&[]),
            )
        {
            return false;
        }
        worker::forward_swap_record(&mut s.worker, sys, body, u16::from(partition), c.index);
        s.snap.passed_on = c.index;
    }
    s.apply_index[at] = index;
    note_applied_entry(s, u16::from(partition), index, term);
    replay_release_floors(s);
    let x = &mut s.snap;
    x.installing &= !(1u64 << partition);
    x.ack_owed |= 1u64 << partition;
    x.ack_index[at] = index;
    x.installs = x.installs.wrapping_add(1);
    say(
        sys,
        3,
        b"[sess] snapshot in",
        &[(b" p=", u64::from(partition)), (b" index=", index)],
    );
    true
}

// ── The step ────────────────────────────────────────────────────────

/// Take snapshots as far as they go this step. How many frames moved.
///
/// # Safety
/// `sys` must be the live kernel syscall table.
pub unsafe fn step(s: &mut ModuleState, sys: &SyscallTable, now: u64) -> u32 {
    let mut worked = 0u32;
    for _ in 0..CTL_FRAMES {
        // An image replaces what a capture is reading: it waits.
        if still(s) {
            break;
        }
        if s.snap.frame_live {
            s.snap.install_moved_ms = now;
            if !place(s, sys, now) {
                break;
            }
            s.snap.frame_live = false;
        }
        if s.snap.in_ctl < 0 || !read_ctl(s, sys, now) {
            break;
        }
        worked += 1;
    }
    if start(s, now) {
        worked += 1;
    }
    if s.snap.phase != Phase::Idle {
        advance(s, sys, now);
    }
    let mut owed = s.snap.ack_owed;
    while owed != 0 {
        let p = owed.trailing_zeros();
        owed &= owed - 1;
        if !floor_said(s, sys, p as u16) {
            continue;
        }
        let x = &mut s.snap;
        if x.out_ack < 0
            || wire_channels::channel_write_partitioned(
                sys,
                x.out_ack,
                p as u16,
                wire::MSG_APP_SNAPSHOT_INSTALLED,
                &committed_core::encode_install_ack(x.ack_index[p as usize]),
            ) > 0
        {
            x.ack_owed &= !(1u64 << p);
        }
    }
    worked
}

/// Whether `durability` has been told what of `partition`'s log the Kafka
/// store still reads.
///
/// # Safety
/// `sys` must be the live kernel syscall table.
#[cfg(feature = "kafka")]
unsafe fn floor_said(s: &mut ModuleState, sys: &SyscallTable, partition: u16) -> bool {
    publish_floor(s, sys, partition)
}

/// No Kafka store, nothing to keep.
///
/// # Safety
/// `sys` must be the live kernel syscall table.
#[cfg(not(feature = "kafka"))]
unsafe fn floor_said(_s: &mut ModuleState, _sys: &SyscallTable, _partition: u16) -> bool {
    true
}

/// Log `head` and its numbers.
///
/// # Safety
/// `sys` must be the live kernel syscall table.
unsafe fn say(sys: &SyscallTable, level: u8, head: &[u8], fields: &[(&[u8], u64)]) {
    let mut line = [0u8; 128];
    let mut n = 0usize;
    let mut put = |b: &[u8]| {
        for (d, b) in line.iter_mut().skip(n).zip(b) {
            *d = *b;
            n += 1;
        }
    };
    put(head);
    for &(name, mut v) in fields {
        put(name);
        let mut digits = [0u8; 20];
        let mut first = digits.len();
        for (i, d) in digits.iter_mut().enumerate().rev() {
            *d = b'0' + (v % 10) as u8;
            v /= 10;
            first = i;
            if v == 0 {
                break;
            }
        }
        put(digits.get(first..).unwrap_or(&[]));
    }
    dev_log(sys, level, line.as_ptr(), n);
}
