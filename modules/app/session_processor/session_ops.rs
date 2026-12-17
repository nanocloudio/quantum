//! session_ops — a session's CONNECT, SUBSCRIBE, UNSUBSCRIBE and the end of
//! its connection, proposed and applied.
//!
//! Each is one log entry, and nothing it asks for is true until that entry
//! commits: the client is answered (CONNACK, SUBACK, UNSUBACK) by the apply
//! of it, on the worker that proposed it. The entry carries the tag it was
//! proposed under; the proposer holds the tag (`correlate`) until then, so
//! every other replica applies the same entry and answers nobody.
//!
//! A proposal Clustor refuses, or that has not committed after
//! [`ANSWER_TIMEOUT_MS`], fails its client the way MQTT lets it: a CONNECT
//! with a CONNACK that refuses it, a SUBSCRIBE or UNSUBSCRIBE by ending the
//! connection, so that the client reconnects and asks again.
//!
//! The end of a connection — its DISCONNECT, its socket closing, its
//! keep-alive running out — is owed to the log until it commits
//! (`sessions::owe_end`) and proposed again if it does not. It names the
//! CONNECT it ends, so one that lands after the client has connected again
//! ends nothing.
//!
//! ## Per-step bound
//!
//! Every entry point handles one packet or one entry. An UNSUBSCRIBE entry
//! whose filters the outputs have no room for goes on next step from the
//! filter it reached. [`sweep`] walks the session table once a second.

use super::abi::SyscallTable;
use super::reply_hold::Reply;
use super::*;

/// How long an operation may take to commit before its client is failed.
const ANSWER_TIMEOUT_MS: u64 = 10_000;
/// How long a proposed DISCONNECT is given to commit.
const END_RETRY_MS: u64 = 10_000;
/// How long after it applied a connection this node does not hold, and the
/// log says is this node's, is taken to be one from before a restart.
const ORPHAN_MS: u64 = 5_000;

/// The operations answered when they apply.
const ANSWERED: [u8; 3] = [OP_CONNECT, OP_SUBSCRIBE, OP_UNSUBSCRIBE];

/// Where an op body starts in `out_buf`, behind its tag and header.
const OP_AT: usize = wire::QPROP_TAGGED_HDR_LEN;
/// The largest op body a raft entry carries.
const OP_MAX: usize = wire::RAFT_ENTRY_MAX - wire::KEYED_PROPOSAL_HDR - OP_AT;
const _: () = assert!(OP_AT + OP_MAX <= BUF_SIZE);

/// Whether `op` is held until its entry applies rather than its assignment.
pub(super) fn answered_at_apply(op: u8) -> bool {
    ANSWERED.contains(&op)
}

/// An op body being written into `out_buf`.
struct OpBody {
    len: usize,
    over: bool,
}

impl OpBody {
    const fn new() -> Self {
        Self {
            len: 0,
            over: false,
        }
    }

    fn put(&mut self, out: &mut [u8; BUF_SIZE], b: &[u8]) {
        if self.over || self.len + b.len() > OP_MAX {
            self.over = true;
            return;
        }
        for (d, v) in out[OP_AT + self.len..].iter_mut().zip(b) {
            *d = *v;
        }
        self.len += b.len();
    }
}

/// One filter of a SUBSCRIBE or UNSUBSCRIBE, as the codec and the log carry
/// it: `[options][sub_id:4 LE][len:2 BE][filter]`.
#[derive(Clone, Copy)]
struct Filter<'a> {
    options: u8,
    sub_id: u32,
    filter: &'a [u8],
}

impl Filter<'_> {
    /// The options the worker's book keeps beside the QoS.
    fn book(&self) -> u8 {
        self.options & !(wire::SUB_QOS | wire::SUB_HAS_ID)
    }
}

/// Its filters, to the first that is cut short.
impl<'a> Iterator for Reader<'a> {
    type Item = Filter<'a>;
    fn next(&mut self) -> Option<Filter<'a>> {
        let options = self.u8()?;
        let sub_id = wire::take_sub_id(options, &mut self.b)?;
        Some(Filter {
            options,
            sub_id,
            filter: self.field()?,
        })
    }
}

/// A reader over a packet or an op body: past the end it reads `None`.
#[derive(Clone)]
struct Reader<'a> {
    b: &'a [u8],
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let (h, t) = self.b.split_at_checked(n)?;
        self.b = t;
        Some(h)
    }
    fn u8(&mut self) -> Option<u8> {
        self.take(1).map(|b| b[0])
    }
    fn be16(&mut self) -> Option<u16> {
        self.take(2).map(|b| u16::from_be_bytes([b[0], b[1]]))
    }
    fn le16(&mut self) -> Option<u16> {
        self.take(2).map(|b| u16::from_le_bytes([b[0], b[1]]))
    }
    fn le32(&mut self) -> Option<u32> {
        self.take(4)
            .and_then(|b| b.first_chunk())
            .map(|b| u32::from_le_bytes(*b))
    }
    fn le64(&mut self) -> Option<u64> {
        self.take(8)
            .and_then(|b| b.first_chunk())
            .map(|b| u64::from_le_bytes(*b))
    }
    /// `[len:u16 BE][bytes]`.
    fn field(&mut self) -> Option<&'a [u8]> {
        let n = self.be16()?;
        self.take(usize::from(n))
    }
}

/// Propose the op body in `out_buf` under `cid`. A proposal the edge has no
/// room for is held whole ahead of every later packet when `may_hold`.
/// `false`: it is proposed nowhere.
///
/// # Safety
/// `sys` must point at a live kernel syscall table.
#[expect(clippy::too_many_arguments, reason = "one proposal's fields, by value")]
unsafe fn propose(
    s: &mut ModuleState,
    sys: &SyscallTable,
    cid: u64,
    version: u8,
    op: u8,
    si: usize,
    tenant: TenantId,
    shard: u32,
    body: &OpBody,
    may_hold: bool,
) -> bool {
    if body.over || !s.view.owns_shard(shard) {
        return false;
    }
    let total = OP_AT + body.len;
    s.out_buf[..8].copy_from_slice(&cid.to_le_bytes());
    wire::encode_qprop_header_v(&mut s.out_buf[8..OP_AT], version, op, tenant, si as u32);
    if emit_keyed_unowned(
        sys,
        s.out_proposals_tagged,
        &s.view,
        shard,
        &s.out_buf[..total],
    ) {
        s.proposals_emitted = s.proposals_emitted.wrapping_add(1);
        s.hb_prop = s.hb_prop.wrapping_add(1);
        return true;
    }
    if !may_hold || s.prop_hold_len > 0 {
        return false;
    }
    s.proposals_refused = s.proposals_refused.wrapping_add(1);
    s.proposals_held = s.proposals_held.wrapping_add(1);
    let held = &s.out_buf[..total];
    for (d, v) in s.prop_hold.iter_mut().zip(held) {
        *d = *v;
    }
    s.prop_hold_len = total as u16;
    s.prop_hold_chan = s.out_proposals_tagged;
    s.prop_hold_shard = shard;
    true
}

/// Answer connection `conn`, from an input that cannot wait: an output
/// with no room for the answer ends the connection instead, which is owed
/// per connection and always fits.
///
/// # Safety
/// `sys` must point at a live kernel syscall table.
unsafe fn answer(s: &mut ModuleState, sys: &SyscallTable, conn: u16, pkt: u8, body: &[u8]) {
    if !emit_codec_reply(s, sys, conn, PROTO_MQTT, pkt, 0, body, Reply::Kept) {
        reply_hold::owe(&mut s.disc_owed, conn, refusal::MQTT_REASON_SERVER_BUSY);
    }
}

/// End connection `conn` for `reason`.
///
/// # Safety
/// `sys` must point at a live kernel syscall table.
unsafe fn end_conn(s: &mut ModuleState, sys: &SyscallTable, conn: u16, reason: u8) {
    emit_codec_response(s, sys, conn, PROTO_MQTT, PKT_DISCONNECT, 0, &[reason]);
}

/// Refuse a CONNECT on `conn`; the codec closes the connection behind it.
///
/// # Safety
/// `sys` must point at a live kernel syscall table.
unsafe fn refuse_connect(s: &mut ModuleState, sys: &SyscallTable, conn: u16, reason: u8) {
    s.connects_refused = s.connects_refused.wrapping_add(1);
    answer(s, sys, conn, PKT_CONNACK, &[0, reason]);
}

// ── Proposing ───────────────────────────────────────────────────────

/// A CONNECT, as the codec envelopes it:
///   `[proto_ver][clean_start][keep_alive:2 BE][session_expiry:4 LE]`
///   `[recv_max:2 LE][cid_len:2 BE][cid][un_len:2 BE][un][will_flag]`, and
///   with a Will `[qos][retain][delay_s:4 LE][len:2 BE][topic][len:2 BE][payload]`.
struct Connect<'a> {
    version: u8,
    clean_start: bool,
    keep_alive_s: u16,
    expiry_s: u32,
    receive_maximum: u16,
    client_id: &'a [u8],
    will: Option<Will<'a>>,
}

struct Will<'a> {
    qos: u8,
    retain: u8,
    delay_s: u32,
    topic: &'a [u8],
    payload: &'a [u8],
}

fn read_will<'a>(r: &mut Reader<'a>) -> Option<Will<'a>> {
    Some(Will {
        qos: r.u8()?,
        retain: r.u8()?,
        delay_s: r.le32()?,
        topic: r.field()?,
        payload: r.field()?,
    })
}

fn read_connect(body: &[u8]) -> Option<Connect<'_>> {
    let mut r = Reader { b: body };
    let (version, clean, keep_alive_s) = (r.u8()?, r.u8()?, r.be16()?);
    let (expiry_s, receive_maximum) = (r.le32()?, r.le16()?);
    let client_id = r.field()?;
    let _username = r.field()?;
    let clean_start = clean != 0;
    Some(Connect {
        version,
        clean_start,
        keep_alive_s,
        // MQTT 3.1.1 has no expiry interval: its clean sessions end with
        // the connection and the others never do (§3.1.2.4).
        expiry_s: match (version >= 5, clean_start) {
            (true, _) => expiry_s,
            (false, true) => 0,
            (false, false) => u32::MAX,
        },
        receive_maximum,
        client_id,
        will: if r.u8()? != 0 {
            Some(read_will(&mut r)?)
        } else {
            None
        },
    })
}

/// Take a CONNECT from `conn`: place the session, hold its slot and propose
/// it. The CONNACK is [`apply_connect`]'s, or a refusal from here on.
///
/// # Safety
/// `sys` must point at a live kernel syscall table, and the packet body be
/// the `len` bytes of `in_buf` behind the codec header.
pub(super) unsafe fn connect(
    s: &mut ModuleState,
    sys: &SyscallTable,
    conn: u16,
    proto: u8,
    len: usize,
    now: u64,
) {
    let body = core::slice::from_raw_parts(s.in_buf.as_ptr().add(CODEC_ENV_HDR), len);
    let Some(c) = read_connect(body) else {
        refuse_connect(s, sys, conn, wire::MQTT_REASON_MALFORMED);
        return;
    };
    // TENANCY GAP: CONNECT arrival — no session exists yet, and the codec
    // envelope carries no listener or authenticated identity for the tenant
    // to come from. See `TENANT_UNRESOLVED`.
    let tenant: TenantId = TENANT_UNRESOLVED;
    let stream_hash = if c.client_id.is_empty() {
        // The codec names a client that does not name itself; only an
        // envelope from elsewhere gets here with no id.
        wire::fnv1a_64(&conn.to_le_bytes())
    } else {
        wire::fnv1a_64(c.client_id)
    };
    let shard = session_shard(tenant, c.client_id, stream_hash);

    // A session's state belongs to the PRG owning its shard. A node that is
    // not it redirects the client (MQTT 5 0x9D / 0x9C, MQTT 3.1.1 0x03):
    // version-agnostic here, the codec spells it. A fence or a stale view is
    // transient (come back), a reassignment settled (go and stay).
    let action = edge::classify(&s.view.view, s.view.owner_prg(shard), 0);
    if action != edge::EdgeAction::Local {
        let reason = match action {
            edge::EdgeAction::Fenced | edge::EdgeAction::RefreshThenRetry => {
                wire::MQTT_REASON_TRY_ELSEWHERE
            }
            _ => wire::MQTT_REASON_MOVED,
        };
        s.connects_redirected = s.connects_redirected.wrapping_add(1);
        answer(s, sys, conn, PKT_CONNACK, &[0, reason]);
        return;
    }
    if c.will.as_ref().is_some_and(|w| {
        w.topic.is_empty() || w.topic.len() > MAX_WILL_TOPIC || w.payload.len() > MAX_WILL_PAYLOAD
    }) {
        // Connecting without it would have the client count on a Will that
        // will never be sent.
        refuse_connect(s, sys, conn, wire::MQTT_REASON_PACKET_TOO_LARGE);
        return;
    }

    let prior = sessions::find_by_stream(&s.sessions, tenant, stream_hash);
    let Some(si) = prior.or_else(|| sessions::allocate(&mut s.sessions)) else {
        refuse_connect(s, sys, conn, wire::MQTT_REASON_QUOTA);
        return;
    };
    let Some(cid) = correlate::allocate_for(&mut s.correlate, si as u32, conn, 0, OP_CONNECT, now)
    else {
        if prior.is_none() {
            // Back on the free list.
            sessions::clear(&mut s.sessions, si);
        }
        refuse_connect(s, sys, conn, refusal::MQTT_REASON_SERVER_BUSY);
        return;
    };
    if prior.is_some() {
        // The client is connected, or connecting, already: that connection
        // ends (MQTT 3.1.1 §3.1.4-2, MQTT 5 §3.1.4-3).
        if let Some(old) = sessions::bound_conn(&s.sessions, si).filter(|&old| old != conn) {
            correlate::forget_conn(&mut s.correlate, old, &ANSWERED);
            end_conn(s, sys, old, wire::MQTT_REASON_TAKEN_OVER);
        }
        sessions::hold_for_connect(&mut s.sessions, si, conn, cid);
    } else {
        sessions::open_transient(
            &mut s.sessions,
            si,
            sessions::ConnectParams {
                tenant,
                stream_hash,
                shard,
                protocol: proto,
                clean_start: c.clean_start,
                keep_alive_ms: u32::from(c.keep_alive_s) * 1000,
                origin: s.self_id,
                connect_index: 0,
            },
            conn,
            cid,
            now,
        );
    }
    // One session to a connection: a recycled id still claimed by another
    // session is this client's now.
    let evicted = sessions::unbind_other_conns(&mut s.sessions, si, conn);
    s.conn_bindings_evicted = s.conn_bindings_evicted.wrapping_add(evicted);

    // `wire::QOP_CONNECT`.
    let mut b = OpBody::new();
    let out = &mut s.out_buf;
    b.put(out, &[u8::from(c.clean_start)]);
    b.put(out, &c.keep_alive_s.to_be_bytes());
    b.put(out, &stream_hash.to_le_bytes());
    b.put(out, &(c.client_id.len() as u16).to_be_bytes());
    b.put(out, c.client_id);
    b.put(out, &[proto]);
    match &c.will {
        Some(w) => {
            b.put(out, &[1, w.qos, w.retain]);
            b.put(out, &w.delay_s.to_le_bytes());
            b.put(out, &(w.topic.len() as u16).to_be_bytes());
            b.put(out, w.topic);
            b.put(out, &(w.payload.len() as u16).to_be_bytes());
            b.put(out, w.payload);
        }
        None => b.put(out, &[0]),
    }
    b.put(out, &c.expiry_s.to_le_bytes());
    b.put(out, &c.receive_maximum.to_le_bytes());
    b.put(out, &cid.to_le_bytes());
    b.put(out, &[s.self_id]);
    let _ = c.version;
    if !propose(
        s,
        sys,
        cid,
        wire::QPROP_VERSION_V1,
        wire::QOP_CONNECT,
        si,
        tenant,
        shard,
        &b,
        true,
    ) {
        let reason = if b.over {
            wire::MQTT_REASON_PACKET_TOO_LARGE
        } else {
            wire::MQTT_REASON_TRY_ELSEWHERE
        };
        fail(s, sys, cid, reason);
        return;
    }
    let ev = [AUDIT_CONNECT, proto];
    try_emit(sys, s.out_audit, wire::MSG_AUDIT_EVENT, &ev);
}

/// Take a SUBSCRIBE or UNSUBSCRIBE (`pkt`) from `conn`:
///   `[packet_id:2 BE]` then per filter `[options][sub_id:4 LE]`
///   `[len:2 BE][filter]`, `sub_id` there only with `SUB_HAS_ID` set.
/// Every filter goes in one entry; a filter the broker cannot hold keeps
/// its place as its refusal.
///
/// # Safety
/// As [`connect`].
pub(super) unsafe fn filters(
    s: &mut ModuleState,
    sys: &SyscallTable,
    conn: u16,
    pkt: u8,
    len: usize,
    now: u64,
) {
    let body = core::slice::from_raw_parts(s.in_buf.as_ptr().add(CODEC_ENV_HDR), len);
    let mut r = Reader { b: body };
    let Some(packet_id) = r.be16().filter(|_| !r.b.is_empty()) else {
        end_conn(s, sys, conn, wire::MQTT_REASON_PROTOCOL_ERROR);
        return;
    };
    let Some(si) = sessions::find_by_conn(&s.sessions, conn)
        .filter(|&si| sessions::is_active(&s.sessions, si))
    else {
        // Its session was released or taken over: the connection is ending.
        end_conn(s, sys, conn, refusal::MQTT_REASON_SERVER_BUSY);
        return;
    };
    let (qop, op) = if pkt == PKT_SUBSCRIBE {
        (wire::QOP_SUBSCRIBE, OP_SUBSCRIBE)
    } else {
        (wire::QOP_UNSUBSCRIBE, OP_UNSUBSCRIBE)
    };
    let Some(cid) = correlate::allocate_for(&mut s.correlate, si as u32, conn, packet_id, op, now)
    else {
        end_conn(s, sys, conn, refusal::MQTT_REASON_SERVER_BUSY);
        return;
    };
    let mut b = OpBody::new();
    b.put(
        &mut s.out_buf,
        &sessions::stream_hash(&s.sessions, si).to_le_bytes(),
    );
    b.put(&mut s.out_buf, &cid.to_le_bytes());
    let mut whole = true;
    while whole && !r.b.is_empty() {
        let Some(f) = r.next() else {
            whole = false;
            continue;
        };
        let filter = f.filter;
        if filter.len() <= mflow::FLOW_PATTERN_MAX && wire::mqtt_filter_valid(filter) {
            let options = if op == OP_SUBSCRIBE { f.options } else { 0 };
            b.put(&mut s.out_buf, &[options]);
            if options & wire::SUB_HAS_ID != 0 {
                b.put(&mut s.out_buf, &f.sub_id.to_le_bytes());
            }
            b.put(&mut s.out_buf, &(filter.len() as u16).to_be_bytes());
            b.put(&mut s.out_buf, filter);
        } else {
            b.put(&mut s.out_buf, &[wire::MQTT_REASON_BAD_FILTER, 0, 0]);
        }
    }
    let tenant = sessions::tenant(&s.sessions, si);
    let shard = sessions::shard(&s.sessions, si);
    if !whole
        || !propose(
            s,
            sys,
            cid,
            wire::QPROP_VERSION_V2,
            qop,
            si,
            tenant,
            shard,
            &b,
            true,
        )
    {
        let reason = match (whole, b.over) {
            (false, _) => wire::MQTT_REASON_MALFORMED,
            (true, true) => wire::MQTT_REASON_PACKET_TOO_LARGE,
            (true, false) => wire::MQTT_REASON_TRY_ELSEWHERE,
        };
        fail(s, sys, cid, reason);
    }
}

/// The client on `conn` sent DISCONNECT: `[reason][has_expiry]`
/// `[session_expiry:4 LE]`, or nothing.
///
/// # Safety
/// As [`connect`].
pub(super) unsafe fn disconnect(
    s: &mut ModuleState,
    sys: &SyscallTable,
    conn: u16,
    len: usize,
    now: u64,
) {
    let body = core::slice::from_raw_parts(s.in_buf.as_ptr().add(CODEC_ENV_HDR), len);
    let mut r = Reader { b: body };
    let reason = r.u8().unwrap_or(0);
    let expiry = match (r.u8(), r.le32()) {
        (Some(1), Some(v)) => Some(v),
        _ => None,
    };
    let Some(si) = sessions::find_by_conn(&s.sessions, conn) else {
        return;
    };
    // A session that was to end with its connection still does (MQTT 5
    // §3.14.2.2.2: the client may not say otherwise now).
    if let Some(v) = expiry.filter(|_| sessions::session_expiry_s(&s.sessions, si) != 0) {
        sessions::set_end_expiry(&mut s.sessions, si, v);
    }
    // Any reason but a normal one sends the Will (MQTT 5 §3.14.4).
    let reason = if reason == 0 {
        wire::QDISC_REASON_CLEAN
    } else {
        wire::QDISC_REASON_WITH_WILL
    };
    end_session(s, sys, si, reason, now);
}

/// The connection `conn` closed. Nothing more is written to it: its id is
/// the next client's.
///
/// # Safety
/// `sys` must point at a live kernel syscall table.
pub(super) unsafe fn connection_lost(s: &mut ModuleState, sys: &SyscallTable, conn: u16) {
    if let Some(si) = sessions::find_by_conn(&s.sessions, conn) {
        let now = dev_millis(sys);
        end_session(s, sys, si, wire::QDISC_REASON_LOST, now);
    }
    correlate::forget_conn(&mut s.correlate, conn, &[OP_SUBSCRIBE, OP_UNSUBSCRIBE]);
}

/// Session `si`'s connection is over for `reason`: give it up and propose
/// its end. One whose CONNECT has not committed has nothing to end yet;
/// [`apply_connect`] finds its connection gone.
///
/// # Safety
/// `sys` must point at a live kernel syscall table.
pub(super) unsafe fn end_session(
    s: &mut ModuleState,
    sys: &SyscallTable,
    si: usize,
    reason: u8,
    now: u64,
) {
    s.disconnects = s.disconnects.wrapping_add(1);
    let held = sessions::is_transient(&s.sessions, si);
    sessions::unbind_conn(&mut s.sessions, si);
    let ev = [AUDIT_DISCONNECT, sessions::protocol(&s.sessions, si)];
    try_emit(sys, s.out_audit, wire::MSG_AUDIT_EVENT, &ev);
    if !held && sessions::is_present(&s.sessions, si) {
        sessions::owe_end(&mut s.sessions, si, reason);
        propose_end(s, sys, si, now);
    }
}

/// Propose the DISCONNECT session `si` owes the log; [`sweep`] tries again
/// when it is refused or does not commit.
///
/// # Safety
/// `sys` must point at a live kernel syscall table.
unsafe fn propose_end(s: &mut ModuleState, sys: &SyscallTable, si: usize, now: u64) {
    let Some((reason, _)) = sessions::end_owed(&s.sessions, si) else {
        return;
    };
    // Behind a proposal held for room, which may be the client's own.
    if s.prop_hold_len > 0 {
        s.ends_waiting = true;
        return;
    }
    let Some(cid) = correlate::allocate(&mut s.correlate, si as u32, 0, OP_DISCONNECT, now) else {
        s.ends_waiting = true;
        return;
    };
    let (has, expiry) = match sessions::end_expiry(&s.sessions, si) {
        Some(v) => (1u8, v),
        None => (0, 0),
    };
    let mut b = OpBody::new();
    let out = &mut s.out_buf;
    b.put(out, &[reason]);
    b.put(out, &sessions::stream_hash(&s.sessions, si).to_le_bytes());
    b.put(out, &sessions::connect_index(&s.sessions, si).to_le_bytes());
    b.put(out, &[has]);
    b.put(out, &expiry.to_le_bytes());
    let tenant = sessions::tenant(&s.sessions, si);
    let shard = sessions::shard(&s.sessions, si);
    if propose(
        s,
        sys,
        cid,
        wire::QPROP_VERSION_V1,
        wire::QOP_DISCONNECT,
        si,
        tenant,
        shard,
        &b,
        false,
    ) {
        sessions::note_end_proposed(&mut s.sessions, si, now);
    } else {
        let _ = correlate::take(&mut s.correlate, cid);
        s.ends_waiting = true;
    }
}

/// The operation proposed under `cid` will not commit, or not in time: fail
/// its client with `reason`, an MQTT reason code.
///
/// # Safety
/// `sys` must point at a live kernel syscall table.
pub(super) unsafe fn fail(s: &mut ModuleState, sys: &SyscallTable, cid: u64, reason: u8) {
    let conn = correlate::conn_of(&s.correlate, cid).unwrap_or(0);
    let Some((slot, _, op)) = correlate::take(&mut s.correlate, cid) else {
        return;
    };
    let si = slot as usize;
    match op {
        OP_CONNECT => {
            if sessions::pending_cid(&s.sessions, si) != Some(cid) {
                return;
            }
            let client = sessions::bound_conn(&s.sessions, si);
            sessions::release_hold(&mut s.sessions, si);
            if let Some(conn) = client {
                refuse_connect(s, sys, conn, reason);
            }
            // A connection the attempt took the session from is closed.
            if sessions::is_active(&s.sessions, si) && sessions::end_owed(&s.sessions, si).is_none()
            {
                sessions::owe_end(&mut s.sessions, si, wire::QDISC_REASON_LOST);
                s.ends_waiting = true;
            }
        }
        OP_SUBSCRIBE | OP_UNSUBSCRIBE if sessions::conn_id(&s.sessions, si) == Some(conn) => {
            end_conn(s, sys, conn, reason);
        }
        OP_DISCONNECT => {
            // Owed still: proposed again.
            sessions::retry_end(&mut s.sessions, si);
            s.ends_waiting = true;
        }
        _ => {}
    }
}

/// DISCONNECTs that found no room, tried again a little later.
///
/// # Safety
/// `sys` must point at a live kernel syscall table.
pub(super) unsafe fn retry_ends(s: &mut ModuleState, sys: &SyscallTable, now: u64) {
    const RETRY_MS: u64 = 50;
    if !s.ends_waiting || now.wrapping_sub(s.ends_retried_ms) < RETRY_MS {
        return;
    }
    s.ends_retried_ms = now;
    s.ends_waiting = false;
    for si in 0..MAX_SESSIONS {
        if matches!(sessions::end_owed(&s.sessions, si), Some((_, 0))) {
            propose_end(s, sys, si, now);
            if s.ends_waiting {
                return;
            }
        }
    }
}

/// Tell each partition that has clients connected through another node that
/// this one is there (`presence`), and end the connections the log has
/// through a node this one finds gone. Nothing is proposed while every
/// client the log has is this node's.
///
/// # Safety
/// `sys` must point at a live kernel syscall table.
unsafe fn sweep_presence(s: &mut ModuleState, sys: &SyscallTable, now: u64) {
    if !s.self_id_stated || s.absent_after_ms == 0 {
        return;
    }
    let period = u64::from(s.absent_after_ms) / u64::from(presence::BEATS_GONE);
    let due = now.wrapping_sub(s.presence_ms) >= period;
    // Per partition: a shard of its, and whose clients it has connected.
    let mut shard = [0u32; MAX_APPLY_PARTITIONS];
    let mut own = 0u64;
    let mut others = 0u64;
    for si in 0..MAX_SESSIONS {
        if !sessions::is_connected(&s.sessions, si) {
            continue;
        }
        let Some(p) = sessions::partition(&s.sessions, si).map(usize::from) else {
            continue;
        };
        let Some(key) = shard.get_mut(p) else {
            continue;
        };
        *key = sessions::shard(&s.sessions, si);
        let node = sessions::origin(&s.sessions, si);
        if node == s.self_id {
            own |= 1 << p;
            continue;
        }
        others |= 1 << p;
        if s.presence.ends_for(p, node, s.self_id) && sessions::end_owed(&s.sessions, si).is_none()
        {
            sessions::owe_end(&mut s.sessions, si, wire::QDISC_REASON_LOST);
            s.ends_waiting = true;
        }
    }
    // One worker speaks for the node.
    if !due || s.worker_id != 0 {
        return;
    }
    s.presence_ms = now;
    for (p, &key) in shard.iter().enumerate() {
        let (mine, theirs) = (own >> p & 1 != 0, others >> p & 1 != 0);
        if !s.presence.owes_beat(p, mine, theirs) {
            continue;
        }
        let mut b = [0u8; wire::QPROP_TAGGED_HDR_LEN + 1];
        let cid = correlate::issue(&mut s.correlate);
        b[..wire::TAGGED_PROPOSAL_HDR].copy_from_slice(&cid.to_le_bytes());
        wire::encode_qprop_header(
            &mut b[wire::TAGGED_PROPOSAL_HDR..wire::QPROP_TAGGED_HDR_LEN],
            wire::QOP_NODE_PRESENT,
            0,
            SESSION_SLOT_REMOTE,
        );
        b[wire::QPROP_TAGGED_HDR_LEN] = s.self_id;
        // One refused is made up for by the next.
        if emit_keyed_unowned(sys, s.out_proposals_tagged, &s.view, key, &b) {
            s.proposals_emitted = s.proposals_emitted.wrapping_add(1);
        }
    }
}

/// Once a second: fail the operations that took too long, propose again the
/// ends that did not commit, and end the connections this node held before
/// it restarted — the log has their CONNECT, and nothing else ever will
/// have their end.
///
/// # Safety
/// `sys` must point at a live kernel syscall table.
pub(super) unsafe fn sweep(s: &mut ModuleState, sys: &SyscallTable, now: u64) {
    sweep_presence(s, sys, now);
    while let Some(cid) = correlate::overdue(&s.correlate, &ANSWERED, now, ANSWER_TIMEOUT_MS) {
        fail(s, sys, cid, wire::MQTT_REASON_UNAVAILABLE);
    }
    for si in 0..MAX_SESSIONS {
        match sessions::end_owed(&s.sessions, si) {
            Some((_, at)) => {
                if at != 0 && now.wrapping_sub(at) > END_RETRY_MS {
                    sessions::retry_end(&mut s.sessions, si);
                    s.ends_waiting = true;
                }
            }
            None => {
                let orphan = s.self_id_stated
                    && sessions::orphaned(&s.sessions, si, s.self_id, now, ORPHAN_MS);
                // Or its connection id was another client's by the time
                // this node heard of the close.
                let evicted = sessions::is_active(&s.sessions, si)
                    && sessions::bound_conn(&s.sessions, si).is_none();
                if orphan || evicted {
                    sessions::owe_end(&mut s.sessions, si, wire::QDISC_REASON_LOST);
                    s.ends_waiting = true;
                }
            }
        }
    }
}

// ── Applying ────────────────────────────────────────────────────────

/// Apply `wire::QOP_CONNECT`: every node holds the same session after it.
/// The worker that proposed it has the client connected, and says so.
///
/// Whether the client resumes a session is decided here, from the log's own
/// account of it: `!clean_start`, and a record whose expiry interval let it
/// outlive its last connection — ended or not, since this CONNECT ends it.
///
/// # Safety
/// `sys` must point at a live kernel syscall table, and the op body be
/// `in_buf[start..end]`.
pub(super) unsafe fn apply_connect(
    s: &mut ModuleState,
    sys: &SyscallTable,
    tenant: TenantId,
    start: usize,
    end: usize,
    now: u64,
) {
    let body = core::slice::from_raw_parts(s.in_buf.as_ptr().add(start), end - start);
    let mut r = Reader { b: body };
    let (Some(clean), Some(keep_alive_s), Some(stream_hash), Some(client_id), Some(protocol)) =
        (r.u8(), r.be16(), r.le64(), r.field(), r.u8())
    else {
        return;
    };
    let clean_start = clean != 0;
    // Everything below was added to the body over time: a shorter one has
    // no Will, ends with its connection and caps nothing.
    let will = match r.u8() {
        Some(f) if f != 0 => read_will(&mut r)
            .filter(|w| w.topic.len() <= MAX_WILL_TOPIC && w.payload.len() <= MAX_WILL_PAYLOAD),
        _ => None,
    };
    let expiry_s = r.le32().unwrap_or(0);
    let receive_maximum = r.le16().unwrap_or(0);
    let cid = r.le64().unwrap_or(0);
    let origin = r.u8().unwrap_or(wire::PRODUCE_ORIGIN_NONE);

    s.presence.seen(usize::from(s.applying_partition), origin);
    let prior = sessions::find_by_stream(&s.sessions, tenant, stream_hash);
    if prior.is_none() {
        s.apply_connect_no_prior = s.apply_connect_no_prior.wrapping_add(1);
    }
    let Some(i) = prior.or_else(|| sessions::allocate(&mut s.sessions)) else {
        return;
    };
    let ours = cid != 0 && sessions::pending_cid(&s.sessions, i) == Some(cid);
    if ours {
        let _ = correlate::take(&mut s.correlate, cid);
    }
    let held = sessions::is_transient(&s.sessions, i);
    let was_active = sessions::is_active(&s.sessions, i);
    let had = prior.is_some() && sessions::is_present(&s.sessions, i);
    let resumes = had && !clean_start && sessions::session_expiry_s(&s.sessions, i) != 0;

    if had {
        // The connection this one takes the session from ends with no
        // DISCONNECT, which sends its Will — at once, unless the session
        // goes on and the Will has a delay. One waiting out its delay goes
        // unsent if the session goes on, and is sent if it ends here
        // (MQTT 5 §3.1.2.5, §3.1.3.2.2).
        let waiting = sessions::will_deadline(&s.sessions, i) != 0;
        let delayed = sessions::will_delay_ms(&s.sessions, i) != 0;
        let connected = sessions::is_connected(&s.sessions, i);
        if sessions::will_present(&s.sessions, i)
            && ((waiting && !resumes) || (connected && !(resumes && delayed)))
        {
            fire_will(s, sys, tenant, i);
        }
        sessions::clear_will(&mut s.sessions, i);
        sessions::set_will_deadline(&mut s.sessions, i, 0);
        // It was this node's, and the client connected to another.
        if was_active && !held {
            if let Some(old) = sessions::conn_id(&s.sessions, i) {
                correlate::forget_conn(&mut s.correlate, old, &ANSWERED);
                answer(s, sys, old, PKT_DISCONNECT, &[wire::MQTT_REASON_TAKEN_OVER]);
            }
            sessions::unbind_conn(&mut s.sessions, i);
        }
        if was_active && !ours {
            sessions::mark_inactive(&mut s.sessions, i);
            s.session_count = s.session_count.saturating_sub(1);
        }
        if !resumes {
            end_state(s, sys, tenant, stream_hash, i);
        }
    }

    sessions::commit_connect(
        &mut s.sessions,
        i,
        sessions::ConnectParams {
            tenant,
            stream_hash,
            shard: session_shard(tenant, client_id, stream_hash),
            protocol,
            clean_start,
            keep_alive_ms: u32::from(keep_alive_s) * 1000,
            origin,
            connect_index: s.applying_index,
        },
        now,
    );
    sessions::set_partition(&mut s.sessions, i, s.applying_partition as u8);
    sessions::set_session_expiry(&mut s.sessions, i, expiry_s);
    sessions::set_receive_maximum(&mut s.sessions, i, receive_maximum);
    if let Some(w) = will {
        sessions::set_will(
            &mut s.sessions,
            i,
            w.qos,
            w.retain != 0,
            w.delay_s.saturating_mul(1000),
            w.topic,
            w.payload,
        );
    }

    // A session that starts afresh may number its generations as its last
    // incarnation did: what that one filed would read this one's first
    // QoS 1/2 publishes as duplicates, acknowledged and never delivered. On
    // the same outbox as this session's checks, so ahead of them.
    if !resumes {
        let mut forget = [0u8; wire::DEDUP_FORGET_LEN];
        forget[..4].copy_from_slice(&tenant.to_le_bytes());
        forget[4..].copy_from_slice(&stream_hash.to_le_bytes());
        to_messaging(s, sys, wire::MSG_DEDUP_FORGET, &forget);
    }

    if ours {
        if !was_active {
            s.session_count = s.session_count.wrapping_add(1);
        }
        let client = sessions::bound_conn(&s.sessions, i);
        sessions::mark_active(&mut s.sessions, i);
        sessions::touch(&mut s.sessions, i, now);
        if let Some(conn) = client {
            answer(s, sys, conn, PKT_CONNACK, &[u8::from(resumes), 0]);
        }
        if resumes {
            resume(s, sys, i);
        }
        if client.is_none() {
            // It went away before it was let in.
            sessions::owe_end(&mut s.sessions, i, wire::QDISC_REASON_LOST);
            propose_end(s, sys, i, now);
        }
    } else if expiry_s != 0 {
        sessions::mark_persisted(&mut s.sessions, i, now);
    }
    s.applied = s.applied.wrapping_add(1);
}

/// Session `i`'s client is back: its publishes in flight on the last
/// connection are its to send again, and what it is owed goes out again
/// behind the CONNACK, then what was queued for it.
///
/// # Safety
/// `sys` must point at a live kernel syscall table.
unsafe fn resume(s: &mut ModuleState, sys: &SyscallTable, i: usize) {
    sessions::resume_publishes(&mut s.sessions, i, INFLIGHT_PUB);
    let mut owed = [0usize; MAX_INFLIGHT_PER_SESSION];
    let tenant = sessions::tenant(&s.sessions, i);
    let stream = sessions::stream_hash(&s.sessions, i);
    let n = s.ledger.owed(tenant, stream, &mut owed);
    let mut ids = [0u16; MAX_INFLIGHT_PER_SESSION];
    for (id, &k) in ids.iter_mut().zip(&owed[..n]) {
        *id = s.ledger.entries[k].packet_id;
    }
    // A delivery the log does not say is owed cannot be sent again, and
    // held it would count against the Receive Maximum for good.
    let dropped = sessions::release_sub_inflight(&mut s.sessions, i, INFLIGHT_SUB, &ids[..n]);
    s.sub_inflight_dropped_on_resume = s.sub_inflight_dropped_on_resume.wrapping_add(dropped);
    redeliver_owed(s, sys, i);
    want_drain(s, i as u32);
}

/// The session at `i` is over: drop its subscriptions, what is queued for
/// it, what it is owed and what is in flight. Its record stays the
/// caller's.
///
/// # Safety
/// `sys` must point at a live kernel syscall table.
unsafe fn end_state(
    s: &mut ModuleState,
    sys: &SyscallTable,
    tenant: TenantId,
    stream_hash: StreamHash,
    i: usize,
) {
    try_emit(
        sys,
        s.out_topic,
        wire::MSG_SESSION_DROP,
        &(i as u32).to_le_bytes(),
    );
    s.sub_book.clear(i as u32);
    s.ledger.drop_stream(tenant, stream_hash);
    s.records.drop_session(tenant, stream_hash);
    end_deliveries(s, sys, i);
    sessions::reset_delivery_state(&mut s.sessions, i);
    sessions::clear_flow(&mut s.sessions, i);
}

/// Apply `wire::QOP_DISCONNECT`: the connection of the CONNECT it names is
/// over on every node. Its Will goes out unless the client left cleanly,
/// now or after its delay; the session is dropped or kept for its expiry
/// interval.
///
/// # Safety
/// As [`apply_connect`].
pub(super) unsafe fn apply_disconnect(
    s: &mut ModuleState,
    sys: &SyscallTable,
    tenant: TenantId,
    start: usize,
    end: usize,
    now: u64,
) {
    let body = core::slice::from_raw_parts(s.in_buf.as_ptr().add(start), end - start);
    let mut r = Reader { b: body };
    let (Some(reason), Some(stream_hash)) = (r.u8(), r.le64()) else {
        return;
    };
    let connect_index = r.le64().unwrap_or(0);
    let expiry = match (r.u8(), r.le32()) {
        (Some(1), Some(v)) => Some(v),
        _ => None,
    };
    let Some(i) = sessions::find_by_stream(&s.sessions, tenant, stream_hash)
        .filter(|&i| sessions::is_present(&s.sessions, i))
    else {
        return;
    };
    s.applied = s.applied.wrapping_add(1);
    if connect_index != 0 {
        if connect_index != sessions::connect_index(&s.sessions, i) {
            // The client has connected again since, or this end is in the
            // log twice.
            return;
        }
    } else if sessions::is_transient(&s.sessions, i) {
        return;
    }
    if let Some(v) = expiry {
        sessions::set_session_expiry(&mut s.sessions, i, v);
    }
    let expiry_s = sessions::session_expiry_s(&s.sessions, i);

    // MQTT 5 §3.1.3.2.2: a delayed Will goes out when its delay is over or
    // the session ends, whichever is first.
    let delay = u64::from(sessions::will_delay_ms(&s.sessions, i));
    if reason == wire::QDISC_REASON_CLEAN || !sessions::will_present(&s.sessions, i) {
        sessions::clear_will(&mut s.sessions, i);
        sessions::set_will_deadline(&mut s.sessions, i, 0);
    } else if delay == 0 || expiry_s == 0 {
        fire_will(s, sys, tenant, i);
        sessions::clear_will(&mut s.sessions, i);
        sessions::set_will_deadline(&mut s.sessions, i, 0);
    } else {
        let session_end = if expiry_s == u32::MAX {
            u64::MAX
        } else {
            now.saturating_add(u64::from(expiry_s) * 1000)
        };
        let at = now.saturating_add(delay).min(session_end);
        sessions::set_will_deadline(&mut s.sessions, i, at);
    }

    if sessions::is_active(&s.sessions, i) {
        s.session_count = s.session_count.saturating_sub(1);
        // Ended by another node that thought this one gone: its client
        // connects again.
        if let Some(conn) =
            sessions::conn_id(&s.sessions, i).filter(|_| !sessions::is_transient(&s.sessions, i))
        {
            correlate::forget_conn(&mut s.correlate, conn, &ANSWERED);
            answer(
                s,
                sys,
                conn,
                PKT_DISCONNECT,
                &[wire::MQTT_REASON_UNAVAILABLE],
            );
            sessions::unbind_conn(&mut s.sessions, i);
        }
    }
    if expiry_s == 0 {
        end_state(s, sys, tenant, stream_hash, i);
        sessions::close(&mut s.sessions, i, false, now);
    } else {
        sessions::close(&mut s.sessions, i, true, now);
    }
}

/// Apply `wire::QOP_SUBSCRIBE` or `QOP_UNSUBSCRIBE` (`subscribe`). `false`:
/// an output has no room for the next of it, and the entry is to be applied
/// again, from there.
///
/// # Safety
/// As [`apply_connect`].
pub(super) unsafe fn apply_filters(
    s: &mut ModuleState,
    sys: &SyscallTable,
    p: &wire::PeeledQProp,
    subscribe: bool,
    start: usize,
    end: usize,
) -> bool {
    let body = core::slice::from_raw_parts(s.in_buf.as_ptr().add(start), end - start);
    let mut r = Reader { b: body };
    if p.version != wire::QPROP_VERSION_V2 {
        // One filter, and nobody waiting for an answer.
        let qos = if subscribe { r.u8() } else { Some(0) };
        if let (Some(qos), Some(stream), Some(filter)) = (qos, r.le64(), r.field()) {
            if subscribe {
                let one = Filter {
                    options: qos & wire::SUB_QOS,
                    sub_id: 0,
                    filter,
                };
                if !apply_subscribe(s, sys, p.tenant, stream, 0, core::iter::once(one)) {
                    return false;
                }
            } else {
                apply_unsubscribe(s, sys, p.tenant, stream, filter);
            }
            s.applied = s.applied.wrapping_add(1);
        }
        return true;
    }
    let (Some(stream), Some(cid)) = (r.le64(), r.le64()) else {
        return true;
    };
    if subscribe {
        if !apply_subscribe(s, sys, p.tenant, stream, cid, r) {
            return false;
        }
        s.applied = s.applied.wrapping_add(1);
        return true;
    }

    // Where the last step left this entry.
    let at = (s.applying_partition, s.applying_index);
    let from = if s.filters_at == at {
        s.filters_done
    } else {
        0
    };
    let mut codes = [0u8; OP_MAX / 3];
    let mut done = 0u16;
    for f in r {
        let refused = f.options & wire::SUB_REFUSED != 0;
        if done >= from && !refused {
            if !outputs_ready_for_apply(s, sys) {
                s.filters_at = at;
                s.filters_done = done;
                return false;
            }
            apply_unsubscribe(s, sys, p.tenant, stream, f.filter);
        }
        if let Some(c) = codes.get_mut(usize::from(done)).filter(|_| refused) {
            *c = f.options;
        }
        done += 1;
    }
    s.filters_at = (0, 0);
    s.applied = s.applied.wrapping_add(1);
    let n = usize::from(done).min(codes.len());
    answer_filters(s, sys, cid, OP_UNSUBSCRIBE, &codes[..n]);
    true
}

/// Answer the client whose SUBSCRIBE or UNSUBSCRIBE (`op`) `cid` is, if it
/// is this worker's: `[packet_id:2 BE]` and a reason code per filter, in
/// order. The codec shapes both for the client's version.
///
/// # Safety
/// As [`apply_connect`].
unsafe fn answer_filters(s: &mut ModuleState, sys: &SyscallTable, cid: u64, op: u8, codes: &[u8]) {
    if correlate::op_of(&s.correlate, cid) != Some(op) {
        return;
    }
    let conn = correlate::conn_of(&s.correlate, cid).unwrap_or(0);
    let Some((slot, packet_id, _)) = correlate::take(&mut s.correlate, cid) else {
        return;
    };
    if sessions::conn_id(&s.sessions, slot as usize) != Some(conn) {
        return;
    }
    let mut out = [0u8; 2 + OP_MAX / 3];
    out[..2].copy_from_slice(&packet_id.to_be_bytes());
    let n = 2 + codes.len().min(OP_MAX / 3);
    out[2..n].copy_from_slice(&codes[..n - 2]);
    let pkt = if op == OP_SUBSCRIBE {
        PKT_SUBACK
    } else {
        PKT_UNSUBACK
    };
    answer(s, sys, conn, pkt, &out[..n]);
}

/// File the filters of one SUBSCRIBE of the session `stream` names with
/// topic_engine, which says what came of each ([`subscribed`]): only it
/// knows whether the table has room. `false` when the topic bus has none.
///
/// A subscription is recorded where its topic's publishes arrive and where
/// its session is, and nowhere else: the first matches it, and only the
/// second can write to its client. At `prg_count == 1` they are one node.
/// Where the session is not, the subscriber is known by its stream
/// (`SESSION_SLOT_REMOTE`).
///
/// # Safety
/// `sys` must point at a live kernel syscall table.
unsafe fn apply_subscribe<'a>(
    s: &mut ModuleState,
    sys: &SyscallTable,
    tenant: TenantId,
    stream: StreamHash,
    cid: u64,
    filters: impl Iterator<Item = Filter<'a>> + Clone,
) -> bool {
    let local = sessions::find_by_stream(&s.sessions, tenant, stream)
        .filter(|&i| sessions::is_present(&s.sessions, i));
    let slot = local.map_or(SESSION_SLOT_REMOTE, |i| i as u32);
    let from = s.applying_from();
    let mut sub = Subscribe::new(s, tenant, slot, stream, cid, from, local.is_some());
    let mut any = local.is_some();
    for f in filters.clone() {
        let code = if f.options & wire::SUB_REFUSED != 0 {
            f.options
        } else if local.is_some() || s.view.owns_shard(wire::shard_mqtt_topic(tenant, f.filter)) {
            any = true;
            0
        } else {
            wire::SUB_REFUSED
        };
        sub.filter(code, f.options, f.sub_id, f.filter);
    }
    if s.out_topic >= 0 && any && !sub.send(s, sys) {
        return false;
    }
    if local.is_some() {
        // The worker's own book of the subscriptions, for a site export.
        for f in filters.filter(|f| f.options & wire::SUB_REFUSED == 0) {
            s.sub_book.subscribe_with(
                slot,
                f.options & wire::SUB_QOS,
                f.book(),
                f.sub_id,
                f.filter,
            );
        }
    }
    true
}

/// Go on with the `MSG_TOPIC_SUBSCRIBED` kept (`s.subscribed`): what
/// topic_engine refused leaves the worker's book; for each subscription
/// this worker serves, the retained messages its options ask for are read
/// (filed with `mflow`, asked of `messaging` as the park has credit); then
/// the client is answered. `false` while it waits for a read slot.
///
/// # Safety
/// `sys` must point at a live kernel syscall table.
pub(super) unsafe fn subscribed(s: &mut ModuleState, sys: &SyscallTable) -> bool {
    if s.subscribed_len == 0 {
        return true;
    }
    let body = core::slice::from_raw_parts(s.subscribed.as_ptr(), s.subscribed_len);
    let mut r = Reader { b: body };
    let (Some(tenant), Some(slot), Some(stream), Some(cid)) =
        (r.le32(), r.le32(), r.le64(), r.le64())
    else {
        s.subscribed_len = 0;
        return true;
    };
    let si = slot as usize;
    // Its slot may be another session's by now.
    let here = si < MAX_SESSIONS
        && sessions::is_present(&s.sessions, si)
        && sessions::tenant(&s.sessions, si) == tenant
        && sessions::stream_hash(&s.sessions, si) == stream;
    while let Some(f) = Filed::at(body, s.subscribed_at) {
        if here && f.code & wire::SUB_REFUSED != 0 {
            s.sub_book.unsubscribe(slot, f.filter);
        } else if here && s.out_messaging >= 0 && sessions::is_active(&s.sessions, si) && f.reads()
        {
            if s.mflow.reads_free() == 0 {
                return false;
            }
            let qos = f.options & wire::SUB_QOS;
            if !s
                .mflow
                .read_add(slot, stream, tenant, qos, f.sub_id, f.filter)
            {
                s.retained_reads_refused = s.retained_reads_refused.wrapping_add(1);
            }
        }
        s.subscribed_at = f.next;
    }
    let mut codes = [0u8; OP_MAX / 3];
    let mut n = 0;
    let mut at = wire::TOPIC_SUBSCRIBE_HDR;
    while let (Some(f), Some(c)) = (Filed::at(body, at), codes.get_mut(n)) {
        *c = if f.code & wire::SUB_REFUSED != 0 {
            f.code
        } else {
            f.options & wire::SUB_QOS
        };
        n += 1;
        at = f.next;
    }
    s.subscribed_len = 0;
    answer_filters(s, sys, cid, OP_SUBSCRIBE, &codes[..n]);
    true
}

/// One filter of a `MSG_TOPIC_SUBSCRIBED`.
struct Filed<'a> {
    code: u8,
    options: u8,
    sub_id: u32,
    filter: &'a [u8],
    /// Where the one after it starts.
    next: usize,
}

impl<'a> Filed<'a> {
    fn at(body: &'a [u8], at: usize) -> Option<Self> {
        let (h, rest) = body
            .get(at..)?
            .split_first_chunk::<{ wire::TOPIC_FILTER_HDR }>()?;
        let n = usize::from(u16::from_le_bytes([h[6], h[7]]));
        Some(Self {
            code: h[0],
            options: h[1],
            sub_id: u32::from_le_bytes([h[2], h[3], h[4], h[5]]),
            filter: rest.get(..n)?,
            next: at + wire::TOPIC_FILTER_HDR + n,
        })
    }

    /// Whether the client is sent what is retained on it (MQTT 5 §3.8.3.1):
    /// by its Retain Handling, and never for a shared subscription (§4.8.2).
    fn reads(&self) -> bool {
        let wanted = match self.options & wire::SUB_RETAIN_HANDLING {
            0 => true,
            0x10 => self.code == wire::SUB_CODE_NEW,
            _ => false,
        };
        wanted && !self.filter.starts_with(b"$share/")
    }
}

/// Remove one filter of the session `stream` names.
///
/// # Safety
/// `sys` must point at a live kernel syscall table.
unsafe fn apply_unsubscribe(
    s: &mut ModuleState,
    sys: &SyscallTable,
    tenant: TenantId,
    stream: StreamHash,
    filter: &[u8],
) {
    let Some(i) = sessions::find_by_stream(&s.sessions, tenant, stream)
        .filter(|&i| sessions::is_present(&s.sessions, i))
    else {
        return;
    };
    s.sub_book.unsubscribe(i as u32, filter);
    // MSG_TOPIC_UNSUBSCRIBE:
    //   [tenant:u32 LE][session_slot:u32 LE][topic_len:u16 LE][topic]
    let mut b = [0u8; 10 + mflow::FLOW_PATTERN_MAX];
    let n = 10 + filter.len();
    if n > b.len() {
        return;
    }
    b[..4].copy_from_slice(&tenant.to_le_bytes());
    b[4..8].copy_from_slice(&(i as u32).to_le_bytes());
    b[8..10].copy_from_slice(&(filter.len() as u16).to_le_bytes());
    for (d, v) in b[10..].iter_mut().zip(filter) {
        *d = *v;
    }
    try_emit(sys, s.out_topic, wire::MSG_TOPIC_UNSUBSCRIBE, &b[..n]);
}
