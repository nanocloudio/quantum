//! mqtt — MQTT 3.1 / 3.1.1 / 5.0 wire codec.
//!
//! Decodes client packets into session proposals and encodes session
//! responses back into MQTT frames, holding per-connection decode state
//! (partial packets, MQTT 5 topic aliases).
//!
//! ## A connection's packets
//!
//! Its first packet is CONNECT, and nothing behind it is decoded until the
//! CONNACK is written: the session does not exist before the CONNECT
//! commits. What a client sends meanwhile waits in its reassembly buffer.
//! A packet MQTT does not allow ends the connection ([`end_conn`]), as
//! does every DISCONNECT and refusing CONNACK the broker sends; whatever
//! still arrives on it is dropped until the transport says it closed, which
//! the session is told of.
//!
//! ## Per-step bound
//!
//! `on_frame` handles ONE client record per call; `step` drains at most
//! the response quota from `in_responses`. The composite's dispatch
//! table owns the inbound record budget.

use super::abi::SyscallTable;
use super::{dev_log, dev_millis, wire};

/// MQTT 5 property identifier: Maximum Packet Size (four-byte integer).
const PROP_MAXIMUM_PACKET_SIZE: u8 = 0x27;
/// The CONNACK's properties: Maximum Packet Size, its identifier and value.
const CONNACK_PROPS_LEN: usize = (1 + 4) + (1 + 2);

// MQTT packet types
const PKT_CONNECT: u8 = 1;
const PKT_CONNACK: u8 = 2;
const PKT_PUBLISH: u8 = 3;
const PKT_PUBACK: u8 = 4;
const PKT_PUBREC: u8 = 5;
const PKT_PUBREL: u8 = 6;
const PKT_PUBCOMP: u8 = 7;
const PKT_SUBSCRIBE: u8 = 8;
const PKT_SUBACK: u8 = 9;
const PKT_UNSUBSCRIBE: u8 = 10;
const PKT_UNSUBACK: u8 = 11;
const PKT_PINGREQ: u8 = 12;
const PKT_PINGRESP: u8 = 13;
const PKT_DISCONNECT: u8 = 14;

// Largest MQTT packet this codec frames. Sized for change-data-capture
// egress: a CDC envelope carries up to a 4 KiB row image plus its
// identity framing.
const MAX_PACKET: usize = 8192;
/// Envelope-sized buffer for response messages from session_processor:
/// `[conn_id:u16 LE][proto][pkt_type][flags][body]` where body may be a
/// full MAX_PACKET-sized MQTT publish. Also sized to hold the encoded
/// MQTT frame (`[type][varint up to 4 B][body]`) for the largest body
/// without truncating during encode.
const RESP_BUF: usize = MAX_PACKET + 16;
/// Concurrent MQTT connections per node.
///
/// Each `ConnCtx` is 544 bytes resident (a `REASS_INLINE` reassembly
/// buffer plus counters and pool handles), so the table is
/// `MAX_CONNS * 544 B` = 8.5 MiB. Anything larger a connection needs
/// is lent from a shared pool only while it is in use: a `REASS_PAGE`
/// reassembly page (`BIG_POOL` = 128 pages, 2 MiB) while a packet
/// longer than the inline buffer is partial, and a topic-alias table
/// (`ALIAS_POOL` = 256 tables, 536 KiB) from the first alias an MQTT 5
/// connection binds in either direction. See `kafka.rs`'s `KCONNS`
/// for why these stay static arrays rather than moving to the
/// per-module heap.
const MAX_CONNS: usize = 16384;
/// Every value a [`wire::ConnId`] can take, so `slot_by_conn` needs no
/// bounds check on the id itself.
const CONN_ID_SPACE: usize = 1 << 16;
/// Bytes of conn-id prefix on every client record and session envelope.
const CID: usize = 2;
const MAX_TOPIC_ALIASES_PER_CONN: usize = 16;
const ALIAS_TOPIC_MAX: usize = 128;
/// Reassembly bytes resident in every `ConnCtx`. Covers every control
/// packet and the common small PUBLISH; a partial packet that outgrows
/// it moves the connection onto a pooled `REASS_PAGE` page.
const REASS_INLINE: usize = 512;
/// A pooled reassembly page: a partial packet and the largest record that
/// can arrive behind it, so a connection whose packets are being decoded
/// never outgrows one.
const REASS_PAGE: usize = 2 * MAX_PACKET;
/// Pooled `REASS_PAGE` reassembly pages. A page is held only while a
/// connection has a partial packet longer than `REASS_INLINE`, so this
/// bounds the number of large packets in flight mid-reassembly, not
/// the number of connections.
const BIG_POOL: usize = 128;
/// Pooled topic-alias tables, shared by the inbound and outbound
/// directions. A connection borrows one per direction on the first
/// alias it binds and keeps it until close.
const ALIAS_POOL: usize = 256;

#[repr(C)]
#[derive(Clone, Copy)]
struct TopicAlias {
    alias: u16,
    topic_len: u16,
    topic: [u8; ALIAS_TOPIC_MAX],
    active: u8,
}

impl TopicAlias {
    const fn zero() -> Self {
        Self {
            alias: 0,
            topic_len: 0,
            topic: [0; ALIAS_TOPIC_MAX],
            active: 0,
        }
    }
}

/// One topic-alias table: the unit the alias pool lends out.
type AliasTable = [TopicAlias; MAX_TOPIC_ALIASES_PER_CONN];

/// Nothing decoded yet: the first packet is CONNECT.
const PHASE_NEW: u8 = 0;
/// CONNECT handed on, its CONNACK not written yet.
const PHASE_CONNECTING: u8 = 1;
const PHASE_UP: u8 = 2;
/// The broker is done with the connection, and the transport is asked to
/// close it.
const PHASE_ENDED: u8 = 3;
/// The transport closed it, and the session has still to be told.
const PHASE_GONE: u8 = 4;

/// Longest client id accepted, and longest topic published to.
const CLIENT_ID_MAX: usize = 256;
const TOPIC_MAX: usize = 1024;
/// The client id given to a client that brings none: this, then
/// [`ConnCtx::minted`] in hex.
const MINTED_PREFIX: &[u8; 5] = b"auto-";
const MINTED_LEN: usize = MINTED_PREFIX.len() + 16;

#[repr(C)]
#[derive(Clone, Copy)]
struct ConnCtx {
    /// Reassembly bytes while no pooled page is held (`big == 0`):
    /// partial MQTT packet bytes that arrived split across TCP reads,
    /// or trailing bytes after a coalesced read consumed one packet
    /// but part of the next. `reass_len` counts the bytes in whichever
    /// buffer is current.
    reass_inline: [u8; REASS_INLINE],
    conn_id: wire::ConnId,
    /// `1 + index` of the `alias_pool` table holding this conn's
    /// inbound (publisher → broker) aliases — bound when an MQTT 5
    /// PUBLISH from this conn carries a `TopicAlias` property. 0 =
    /// none borrowed.
    alias_in: u16,
    /// `1 + index` of the `alias_pool` table holding this conn's
    /// outbound (broker → subscriber) aliases; 0 = none borrowed.
    /// Populated when this conn is a subscriber and we deliver an
    /// MQTT 5 PUBLISH on a new topic for the first time. Subsequent
    /// deliveries on the same topic encode an empty topic + the
    /// cached `TopicAlias` property per MQTT 5 §3.3.2.3.4 — a
    /// downstream-bandwidth win on hot topics.
    alias_out: u16,
    /// `TopicAliasMaximum` (CONNECT property 0x22) — the upper bound
    /// on alias values the server is permitted to send to this client.
    /// `0` (the spec default when the client omits the property) means
    /// the server MUST NOT send any `TopicAlias` properties.
    sub_topic_alias_max: u16,
    /// How many alias slots have been issued (1..=sub_topic_alias_max).
    /// Used as the next alias id to assign; we don't reuse retired
    /// slots in this first ship.
    sub_alias_next: u16,
    /// Number of bytes currently held in the reassembly buffer.
    reass_len: u16,
    /// `1 + index` of the `big_pool` page this conn reassembles into;
    /// 0 = the inline buffer.
    big: u16,
    protocol_version: u8,
    active: u8,
    /// The connection's clear bytes received, in the transport's
    /// numbering: where each packet ends, for the anchor's
    /// acknowledgements (anchor continuity).
    in_bytes: u64,
    /// The random number the connection's client id was made from, when
    /// the client brought none and has to be told (0: not so).
    minted: u64,
    /// `PHASE_*`.
    phase: u8,
    /// The session has been handed this connection's CONNECT, so it has to
    /// hear of its close.
    told: u8,
    /// The frame edge refused the close request: asked again.
    close_owed: u8,
}

impl ConnCtx {
    const fn zero() -> Self {
        Self {
            reass_inline: [0u8; REASS_INLINE],
            conn_id: 0,
            alias_in: 0,
            alias_out: 0,
            sub_topic_alias_max: 0,
            sub_alias_next: 0,
            reass_len: 0,
            big: 0,
            protocol_version: 0,
            active: 0,
            in_bytes: 0,
            minted: 0,
            phase: PHASE_NEW,
            told: 0,
            close_owed: 0,
        }
    }
}

#[repr(C)]
pub struct Mqtt {
    /// The composite's anchor: every proposal goes through it
    /// ([`write_proposal`]), which is what binds the connection to a
    /// session worker and holds it across a handoff.
    pub anchor: *mut super::anchor::Anchor,
    pub out_frames: i32,
    /// Placement of the next response against the transport's output
    /// horizon (anchor continuity): when `place_on`, the connection's
    /// output stands at `place_written` bytes and the standby holds
    /// `place_through`; whatever prefix of the encoded frame the standby
    /// already holds is not written again. `placed_len` is the encoded
    /// frame's whole length.
    pub place_on: bool,
    pub place_written: u64,
    pub place_through: u64,
    pub placed_len: usize,

    packets_decoded: u32,
    packets_encoded: u32,
    parse_errors: u32,
    qos2_packets: u32,
    mqtt5_publishes: u32,
    topic_alias_hits: u32,
    /// `1 + index` of the connection whose front packet the proposal
    /// edge refused; 0 = none. While set, `flush_held` must land it
    /// before any further raw bytes are taken, or a later packet
    /// overtakes it and the session sees this connection out of order.
    held_ci: u16,
    /// Connections with something to do that no new record will prompt,
    /// one bit per slot, and how many: packets that came with the CONNECT,
    /// now its CONNACK is out, or a close request to ask again.
    wake: [u64; MAX_CONNS / 64],
    wake_n: u32,
    /// Decoded packets the proposal edge refused and this codec held
    /// (retried, never dropped). Steady state 0.
    proposals_held: u32,
    /// Frames `out_frames` refused where nothing retries them
    /// (PINGRESP, a close request, a server DISCONNECT). Steady state 0.
    frames_refused: u32,
    /// Connections ended for a packet too large to process: past
    /// `MAX_PACKET` here, or a PUBLISH `session_processor` cannot commit
    /// (`wire::publish_fits`) — DISCONNECT with Packet too large to an
    /// MQTT 5 client, then closed.
    packets_too_large: u32,
    /// Connections ended because a partial packet outgrew `REASS_INLINE`
    /// while every `big_pool` page was held. Steady state 0.
    reass_pool_full: u32,
    /// Alias bindings refused because every `alias_pool` table was
    /// held: an inbound one ends the connection, an outbound one
    /// delivers with the full topic. Steady state 0.
    alias_pool_full: u32,

    conns: [ConnCtx; MAX_CONNS],
    /// Direct index from conn id to its `conns` slot: `0` = no slot,
    /// otherwise `slot + 1`. Maintained on create and close.
    slot_by_conn: [u16; CONN_ID_SPACE],
    /// `REASS_PAGE` reassembly pages lent to connections whose partial
    /// packet outgrows the inline buffer. `big_owner[i]` is `1 + conn
    /// slot` while page `i` is held, 0 while free; `big_free` is a
    /// stack of the free page indices, `big_free_len` deep.
    big_pool: [[u8; REASS_PAGE]; BIG_POOL],
    big_owner: [u16; BIG_POOL],
    big_free: [u16; BIG_POOL],
    big_free_len: u16,
    /// Topic-alias tables lent to connections on their first binding
    /// in a direction. Same owner / free-stack shape as `big_pool`.
    alias_pool: [AliasTable; ALIAS_POOL],
    alias_owner: [u16; ALIAS_POOL],
    alias_free: [u16; ALIAS_POOL],
    alias_free_len: u16,
    /// Staging for one client record or one complete packet:
    /// `[conn_id:u16 LE][bytes]`, where bytes may be a full MAX_PACKET.
    in_buf: [u8; CID + MAX_PACKET],
    envelope: [u8; MAX_PACKET],
    /// Response read + frame encode buffer. Sized larger than MAX_PACKET
    /// to fit the session envelope header (5 B) and the MQTT frame
    /// encode header (1 B type + up to 4 B varint) without truncating a
    /// MAX_PACKET-sized body.
    resp_buf: [u8; RESP_BUF],
    frame: [u8; RESP_BUF],
}

impl Mqtt {
    /// `conn_id`'s slot, if it has one.
    fn find_conn(&self, conn_id: wire::ConnId) -> Option<usize> {
        usize::from(self.slot_by_conn[usize::from(conn_id)]).checked_sub(1)
    }

    /// `conn_id`'s slot, taking one for a new connection; `None` when every
    /// slot is another's.
    fn find_or_create_conn(&mut self, conn_id: wire::ConnId) -> Option<usize> {
        if let Some(ci) = self.find_conn(conn_id) {
            return Some(ci);
        }
        let i = self.conns.iter().position(|c| c.active == 0)?;
        self.conns[i] = ConnCtx {
            conn_id,
            active: 1,
            ..ConnCtx::zero()
        };
        self.slot_by_conn[usize::from(conn_id)] = (i as u16) + 1;
        Some(i)
    }

    /// Have [`flush_held`] come back to connection `ci`.
    fn wake_set(&mut self, ci: usize) {
        let bit = 1u64 << (ci % 64);
        if self.wake[ci / 64] & bit == 0 {
            self.wake[ci / 64] |= bit;
            self.wake_n += 1;
        }
    }

    fn wake_clear(&mut self, ci: usize) {
        let bit = 1u64 << (ci % 64);
        if self.wake[ci / 64] & bit != 0 {
            self.wake[ci / 64] &= !bit;
            self.wake_n = self.wake_n.saturating_sub(1);
        }
    }

    /// The next connection to come back to.
    fn wake_take(&mut self) -> Option<usize> {
        if self.wake_n == 0 {
            return None;
        }
        let w = self.wake.iter().position(|&w| w != 0)?;
        let ci = w * 64 + self.wake[w].trailing_zeros() as usize;
        self.wake_clear(ci);
        Some(ci)
    }

    /// Release `conn_id`'s slot, if it has one, returning any pooled
    /// page and alias tables it holds.
    fn release_conn(&mut self, conn_id: wire::ConnId) {
        let hit = self.slot_by_conn[conn_id as usize];
        if hit != 0 {
            let ci = (hit - 1) as usize;
            self.reass_release_page(ci);
            self.alias_release(ci);
            self.wake_clear(ci);
            self.conns[ci] = ConnCtx::zero();
            self.slot_by_conn[conn_id as usize] = 0;
        }
    }

    // ── Reassembly buffer: inline bytes or a pooled page ──────────────

    /// Base pointer and capacity of connection `ci`'s current
    /// reassembly buffer: the inline bytes, or the pooled page while
    /// one is held.
    fn reass_ptr(&mut self, ci: usize) -> (*mut u8, usize) {
        let big = self.conns[ci].big;
        if big == 0 {
            (self.conns[ci].reass_inline.as_mut_ptr(), REASS_INLINE)
        } else {
            (self.big_pool[(big - 1) as usize].as_mut_ptr(), REASS_PAGE)
        }
    }

    /// The bytes held in connection `ci`'s reassembly buffer.
    fn reass_bytes(&self, ci: usize) -> &[u8] {
        let len = self.conns[ci].reass_len as usize;
        let big = self.conns[ci].big;
        if big == 0 {
            &self.conns[ci].reass_inline[..len]
        } else {
            &self.big_pool[(big - 1) as usize][..len]
        }
    }

    /// Make room for `need` bytes in connection `ci`'s reassembly
    /// buffer, moving it onto a pooled page (inline bytes copied
    /// across) when the inline buffer is too small. `false` when
    /// `need` exceeds `REASS_PAGE` or every page is held; the caller
    /// then ends the connection.
    fn reass_reserve(&mut self, ci: usize, need: usize) -> bool {
        if need > REASS_PAGE {
            return false;
        }
        if need <= REASS_INLINE || self.conns[ci].big != 0 {
            return true;
        }
        if self.big_free_len == 0 {
            self.reass_pool_full = self.reass_pool_full.wrapping_add(1);
            return false;
        }
        self.big_free_len -= 1;
        let page = self.big_free[self.big_free_len as usize] as usize;
        self.big_owner[page] = (ci as u16) + 1;
        let len = self.conns[ci].reass_len as usize;
        self.big_pool[page][..len].copy_from_slice(&self.conns[ci].reass_inline[..len]);
        self.conns[ci].big = (page as u16) + 1;
        true
    }

    /// Return connection `ci`'s pooled page, if it holds one. Any bytes
    /// on the page are abandoned, so callers drain or reset first.
    fn reass_release_page(&mut self, ci: usize) {
        let big = self.conns[ci].big;
        if big == 0 {
            return;
        }
        let page = (big - 1) as usize;
        self.conns[ci].big = 0;
        // The owner record is the guard against pushing one page onto
        // the free stack twice: only the recorded holder returns it.
        if self.big_owner[page] != (ci as u16) + 1 {
            return;
        }
        self.big_owner[page] = 0;
        self.big_free[self.big_free_len as usize] = page as u16;
        self.big_free_len += 1;
    }

    /// Return the pooled page once a drain has emptied the buffer, so
    /// a page is held only while a packet is partial.
    fn reass_release_if_empty(&mut self, ci: usize) {
        if self.conns[ci].reass_len == 0 {
            self.reass_release_page(ci);
        }
    }

    /// Discard connection `ci`'s partial bytes and release its page.
    fn reass_reset(&mut self, ci: usize) {
        self.conns[ci].reass_len = 0;
        self.reass_release_page(ci);
    }

    // ── Topic-alias tables: pooled per direction ──────────────────────

    /// Take a free alias table for connection `ci`, returning its
    /// `1 + index` handle, or 0 (counted in `alias_pool_full`) when
    /// every table is held.
    fn alias_borrow(&mut self, ci: usize) -> u16 {
        if self.alias_free_len == 0 {
            self.alias_pool_full = self.alias_pool_full.wrapping_add(1);
            return 0;
        }
        self.alias_free_len -= 1;
        let t = self.alias_free[self.alias_free_len as usize] as usize;
        self.alias_owner[t] = (ci as u16) + 1;
        self.alias_pool[t] = [TopicAlias::zero(); MAX_TOPIC_ALIASES_PER_CONN];
        (t as u16) + 1
    }

    /// Return one of connection `ci`'s table handles (`1 + index`, 0 =
    /// nothing) to the pool. Only the recorded holder may return a
    /// table, so a stale handle cannot push it onto the free stack
    /// twice.
    fn alias_return(&mut self, ci: usize, handle: u16) {
        if handle == 0 {
            return;
        }
        let t = (handle - 1) as usize;
        if self.alias_owner[t] != (ci as u16) + 1 {
            return;
        }
        self.alias_owner[t] = 0;
        self.alias_free[self.alias_free_len as usize] = t as u16;
        self.alias_free_len += 1;
    }

    /// Return both of connection `ci`'s alias tables.
    fn alias_release(&mut self, ci: usize) {
        let (a_in, a_out) = (self.conns[ci].alias_in, self.conns[ci].alias_out);
        self.conns[ci].alias_in = 0;
        self.conns[ci].alias_out = 0;
        self.alias_return(ci, a_in);
        self.alias_return(ci, a_out);
    }

    /// Connection `ci`'s inbound alias table, borrowing one on first
    /// use. `None` when the pool is exhausted.
    fn alias_in_table(&mut self, ci: usize) -> Option<&mut AliasTable> {
        if self.conns[ci].alias_in == 0 {
            self.conns[ci].alias_in = self.alias_borrow(ci);
        }
        let h = self.conns[ci].alias_in;
        if h == 0 {
            None
        } else {
            Some(&mut self.alias_pool[(h - 1) as usize])
        }
    }

    /// Connection `ci`'s inbound alias table for lookup only; `None`
    /// when it has never bound an alias.
    fn alias_in_lookup(&self, ci: usize) -> Option<&AliasTable> {
        let h = self.conns[ci].alias_in;
        if h == 0 {
            None
        } else {
            Some(&self.alias_pool[(h - 1) as usize])
        }
    }

    /// Index into `alias_pool` of connection `ci`'s outbound table.
    /// Borrows one only when a delivery is about to assign an alias
    /// (`sub_alias_next < sub_topic_alias_max`); `None` when there is
    /// no table and none is needed, or the pool is exhausted — the
    /// delivery then goes out with its full topic.
    fn alias_out_index(&mut self, ci: usize) -> Option<usize> {
        let c = &self.conns[ci];
        if c.alias_out == 0 && c.sub_alias_next < c.sub_topic_alias_max {
            self.conns[ci].alias_out = self.alias_borrow(ci);
        }
        let h = self.conns[ci].alias_out;
        if h == 0 {
            None
        } else {
            Some((h - 1) as usize)
        }
    }
}

/// Every pool page and table is lent by `1 + conn slot`, and every
/// conn slot is addressed by `u16`, so both fit their handles.
const _: () = assert!(MAX_CONNS < u16::MAX as usize);
const _: () = assert!(BIG_POOL < u16::MAX as usize);
const _: () = assert!(ALIAS_POOL < u16::MAX as usize);
/// The codec's whole state stays under 12 MiB: ~11.2 MiB as built
/// (conns 8,912,896 + big_pool 2,097,152 + alias_pool 548,864 +
/// slot_by_conn 131,072 + the four staging buffers and counters). The
/// connection table is the only term that scales with `MAX_CONNS`, so
/// the bound makes the next doubling an explicit decision against the
/// state arena.
const _: () = assert!(core::mem::size_of::<Mqtt>() < 12 * 1024 * 1024);

// ── MQTT varint and UTF-8 string helpers ─────────────────────────────────

fn decode_varint(buf: &[u8]) -> (u32, usize) {
    let mut val = 0u32;
    let mut mult = 1u32;
    let mut i = 0;
    while i < buf.len() && i < 4 {
        let b = buf[i];
        val = val.wrapping_add((b & 0x7F) as u32 * mult);
        i += 1;
        if (b & 0x80) == 0 {
            return (val, i);
        }
        mult = mult.wrapping_mul(128);
    }
    (0, 0)
}

fn encode_varint(buf: &mut [u8], mut val: u32) -> usize {
    let mut i = 0;
    loop {
        if i >= buf.len() {
            return 0;
        }
        let mut b = (val & 0x7F) as u8;
        val >>= 7;
        if val > 0 {
            b |= 0x80;
        }
        buf[i] = b;
        i += 1;
        if val == 0 {
            break;
        }
    }
    i
}

// ── MQTT 5 property block ────────────────────────────────────────────────

const PROP_SUBSCRIPTION_ID: u8 = 0x0B;
const PROP_SESSION_EXPIRY_INTERVAL: u8 = 0x11;
const PROP_ASSIGNED_CLIENT_ID: u8 = 0x12;
const PROP_AUTHENTICATION_METHOD: u8 = 0x15;
const PROP_WILL_DELAY_INTERVAL: u8 = 0x18;
const PROP_RECEIVE_MAXIMUM: u8 = 0x21;
const PROP_TOPIC_ALIAS_MAXIMUM: u8 = 0x22;
const PROP_TOPIC_ALIAS: u8 = 0x23;
const PROP_USER_PROPERTY: u8 = 0x26;

#[derive(Clone, Copy, Default)]
struct Mqtt5Props {
    /// The PUBLISH's alias; `Some(0)` is one the client may not use.
    topic_alias: Option<u16>,
    /// CONNECT property 0x22 — upper bound on alias values the server
    /// is permitted to send to this client (MQTT 5 §3.1.2.11.5).
    topic_alias_maximum: u16,
    session_expiry_s: Option<u32>,
    /// `Some(0)` is a protocol error.
    receive_maximum: Option<u16>,
    will_delay_s: u32,
    auth_method: bool,
    /// A SUBSCRIBE's Subscription Identifier; `Some(0)` is a protocol error,
    /// as are two.
    subscription_id: Option<u32>,
}

/// The length of the value of property `id` at the front of `b` (MQTT 5
/// §2.2.2.2); `None` for an identifier that is none, or a value cut short.
fn prop_value_len(id: u8, b: &[u8]) -> Option<usize> {
    let field = |at: usize| -> Option<usize> {
        let n = u16::from_be_bytes([*b.get(at)?, *b.get(at + 1)?]);
        Some(at + 2 + usize::from(n))
    };
    let n = match id {
        0x01 | 0x17 | 0x19 | 0x24 | 0x25 | 0x28 | 0x29 | 0x2A => 1,
        0x13 | PROP_RECEIVE_MAXIMUM | PROP_TOPIC_ALIAS_MAXIMUM | PROP_TOPIC_ALIAS => 2,
        0x02
        | PROP_SESSION_EXPIRY_INTERVAL
        | PROP_WILL_DELAY_INTERVAL
        | PROP_MAXIMUM_PACKET_SIZE => 4,
        PROP_SUBSCRIPTION_ID => match decode_varint(b) {
            (_, 0) => return None,
            (_, n) => n,
        },
        0x03
        | 0x08
        | 0x09
        | PROP_ASSIGNED_CLIENT_ID
        | PROP_AUTHENTICATION_METHOD
        | 0x16
        | 0x1A
        | 0x1C
        | 0x1F => field(0)?,
        PROP_USER_PROPERTY => field(field(0)?)?,
        _ => return None,
    };
    (n <= b.len()).then_some(n)
}

/// Walk the property block at the front of `buf`, giving each property's
/// identifier and value. Returns the block's whole length, or `None` for
/// one that is malformed.
fn walk_properties<'a>(buf: &'a [u8], mut each: impl FnMut(u8, &'a [u8])) -> Option<usize> {
    let (len, vlen) = decode_varint(buf);
    if vlen == 0 {
        return None;
    }
    let end = vlen + len as usize;
    let mut rest = buf.get(vlen..end)?;
    while let Some((&id, after)) = rest.split_first() {
        let n = prop_value_len(id, after)?;
        let (value, next) = after.split_at_checked(n)?;
        each(id, value);
        rest = next;
    }
    Some(end)
}

fn parse_properties(buf: &[u8]) -> Option<(Mqtt5Props, usize)> {
    let mut props = Mqtt5Props::default();
    let end = walk_properties(buf, |id, v| {
        let two = || v.first_chunk().map(|b| u16::from_be_bytes(*b));
        let four = || v.first_chunk().map(|b| u32::from_be_bytes(*b));
        match id {
            PROP_SESSION_EXPIRY_INTERVAL => props.session_expiry_s = four(),
            PROP_WILL_DELAY_INTERVAL => props.will_delay_s = four().unwrap_or(0),
            PROP_RECEIVE_MAXIMUM => props.receive_maximum = two(),
            PROP_TOPIC_ALIAS => props.topic_alias = two(),
            PROP_TOPIC_ALIAS_MAXIMUM => props.topic_alias_maximum = two().unwrap_or(0),
            PROP_AUTHENTICATION_METHOD => props.auth_method = true,
            PROP_SUBSCRIPTION_ID => {
                let again = props.subscription_id.is_some();
                let id = if again { 0 } else { decode_varint(v).0 };
                props.subscription_id = Some(id);
            }
            _ => {}
        }
    })?;
    Some((props, end))
}

/// Caps shared with `session_processor`'s QOP_PUBLISH V2 body
/// limits. Keeping them defined here lets `the mqtt component` reject
/// oversized inputs before they reach the propose-side proposer —
/// matches the existing pattern for Will fields.
const MAX_USER_PROPS_COUNT: usize = 4;
const MAX_USER_PROP_KEY_LEN: usize = 64;
const MAX_USER_PROP_VAL_LEN: usize = 128;

/// Scan an MQTT 5 property block and emit a self-delimiting User Property
/// block into `out`:
///   `[count:u8][per prop: key_len:u16 BE, key, val_len:u16 BE, val]`
///
/// Returns the number of bytes written. Properties beyond
/// `MAX_USER_PROPS_COUNT`, and pairs past the key and value caps or the
/// room in `out`, are left out.
fn extract_user_props_block(buf: &[u8], out: &mut [u8]) -> usize {
    let Some((count, mut room)) = out.split_first_mut() else {
        return 0;
    };
    *count = 0;
    let mut written = 1usize;
    // The wire's `[klen][key][vlen][val]` is the block's own.
    let _ = walk_properties(buf, |id, pair| {
        if id != PROP_USER_PROPERTY || usize::from(*count) >= MAX_USER_PROPS_COUNT {
            return;
        }
        let klen = pair
            .first_chunk()
            .map_or(0, |b| usize::from(u16::from_be_bytes(*b)));
        if klen > MAX_USER_PROP_KEY_LEN
            || pair.len() > 4 + klen + MAX_USER_PROP_VAL_LEN
            || pair.len() > room.len()
        {
            return;
        }
        let (to, left) = core::mem::take(&mut room).split_at_mut(pair.len());
        to.copy_from_slice(pair);
        room = left;
        written += pair.len();
        *count += 1;
    });
    written
}

// ── CONNECT fields ────────────────────────────────────────────────────────

const CONNECT_FLAG_WILL_RETAIN: u8 = 0x20;
const CONNECT_FLAG_WILL_QOS_MASK: u8 = 0x18;
const CONNECT_FLAG_WILL_FLAG: u8 = 0x04;
const CONNECT_FLAG_CLEAN_START: u8 = 0x02;
const CONNECT_FLAG_USERNAME: u8 = 0x80;
const CONNECT_FLAG_PASSWORD: u8 = 0x40;
const CONNECT_FLAG_RESERVED: u8 = 0x01;

#[derive(Clone, Copy, Default)]
struct ConnectInfo<'a> {
    client_id: &'a [u8],
    protocol_version: u8,
    clean_start: bool,
    keep_alive: u16,
    username: &'a [u8],
    will: Option<WillInfo<'a>>,
    props: Mqtt5Props,
}

#[derive(Clone, Copy, Default)]
struct WillInfo<'a> {
    qos: u8,
    retain: u8,
    topic: &'a [u8],
    payload: &'a [u8],
    delay_s: u32,
}

/// Why a CONNECT is not taken: the protocol version its answer is written
/// in (0: none can be), and the MQTT 5 reason.
struct NotConnected {
    version: u8,
    reason: u8,
}

/// Cuts fields off the front of a packet; `None` past its end.
struct Cut<'a> {
    b: &'a [u8],
}

impl<'a> Cut<'a> {
    fn u8(&mut self) -> Option<u8> {
        let (&v, rest) = self.b.split_first()?;
        self.b = rest;
        Some(v)
    }
    fn be16(&mut self) -> Option<u16> {
        let (v, rest) = self.b.split_first_chunk()?;
        self.b = rest;
        Some(u16::from_be_bytes(*v))
    }
    /// `[len:u16 BE][bytes]`.
    fn field(&mut self) -> Option<&'a [u8]> {
        let n = usize::from(self.be16()?);
        let (v, rest) = self.b.split_at_checked(n)?;
        self.b = rest;
        Some(v)
    }
    fn props(&mut self) -> Option<Mqtt5Props> {
        let (p, n) = parse_properties(self.b)?;
        self.b = self.b.get(n..)?;
        Some(p)
    }
}

/// Decode a CONNECT (MQTT 3.1.1 §3.1, MQTT 5 §3.1).
fn parse_connect(body: &[u8]) -> Result<ConnectInfo<'_>, NotConnected> {
    let mut c = Cut { b: body };
    let silent = NotConnected {
        version: 0,
        reason: wire::MQTT_REASON_MALFORMED,
    };
    let (Some(name), Some(version)) = (c.field(), c.u8()) else {
        return Err(silent);
    };
    let known = match version {
        3 => name == b"MQIsdp",
        4 | 5 => name == b"MQTT",
        _ => false,
    };
    if !known {
        if name != b"MQTT" && name != b"MQIsdp" {
            return Err(silent);
        }
        // A bridge asks with the high bit set, and asks again without it
        // when told no.
        return Err(NotConnected {
            version: if (6..0x80).contains(&version) { 5 } else { 4 },
            reason: wire::MQTT_REASON_UNSUPPORTED_VERSION,
        });
    }
    let bad = |reason: u8| NotConnected { version, reason };
    let malformed = || bad(wire::MQTT_REASON_MALFORMED);

    let flags = c.u8().ok_or_else(malformed)?;
    let has_will = flags & CONNECT_FLAG_WILL_FLAG != 0;
    let will_qos = (flags & CONNECT_FLAG_WILL_QOS_MASK) >> 3;
    let will_retain = flags & CONNECT_FLAG_WILL_RETAIN != 0;
    if flags & CONNECT_FLAG_RESERVED != 0
        || will_qos == 3
        || (!has_will && (will_qos != 0 || will_retain))
        || (version == 4
            && flags & (CONNECT_FLAG_USERNAME | CONNECT_FLAG_PASSWORD) == CONNECT_FLAG_PASSWORD)
    {
        return Err(malformed());
    }
    let mut info = ConnectInfo {
        protocol_version: version,
        clean_start: flags & CONNECT_FLAG_CLEAN_START != 0,
        keep_alive: c.be16().ok_or_else(malformed)?,
        ..ConnectInfo::default()
    };
    if version >= 5 {
        info.props = c.props().ok_or_else(malformed)?;
        if info.props.receive_maximum == Some(0) {
            return Err(bad(wire::MQTT_REASON_PROTOCOL_ERROR));
        }
        if info.props.auth_method {
            return Err(bad(wire::MQTT_REASON_BAD_AUTH_METHOD));
        }
    }
    info.client_id = c.field().ok_or_else(malformed)?;
    if info.client_id.len() > CLIENT_ID_MAX
        || (info.client_id.is_empty() && version < 5 && !info.clean_start)
    {
        return Err(bad(wire::MQTT_REASON_BAD_CLIENT_ID));
    }
    if has_will {
        let delay_s = if version >= 5 {
            c.props().ok_or_else(malformed)?.will_delay_s
        } else {
            0
        };
        let topic = c.field().ok_or_else(malformed)?;
        let payload = c.field().ok_or_else(malformed)?;
        if !wire::mqtt_topic_valid(topic) {
            return Err(bad(wire::MQTT_REASON_BAD_TOPIC));
        }
        info.will = Some(WillInfo {
            qos: will_qos,
            retain: u8::from(will_retain),
            topic,
            payload,
            delay_s,
        });
    }
    if flags & CONNECT_FLAG_USERNAME != 0 {
        info.username = c.field().ok_or_else(malformed)?;
    }
    if flags & CONNECT_FLAG_PASSWORD != 0 {
        c.field().ok_or_else(malformed)?;
    }
    Ok(info)
}

/// The client id made from `minted`.
fn minted_id(minted: u64) -> [u8; MINTED_LEN] {
    let mut id = [0u8; MINTED_LEN];
    let (prefix, hex) = id.split_at_mut(MINTED_PREFIX.len());
    prefix.copy_from_slice(MINTED_PREFIX);
    for (i, d) in hex.iter_mut().enumerate() {
        let n = (minted >> (60 - 4 * i)) as u8 & 0x0F;
        *d = if n < 10 { b'0' + n } else { b'a' + n - 10 };
    }
    id
}

// ── Module entrypoints ────────────────────────────────────────────────────

/// Component defaults. Channel handles are assigned by the
/// composite after this returns.
pub fn init(s: &mut Mqtt) {
    for i in 0..MAX_CONNS {
        s.conns[i] = ConnCtx::zero();
    }
    s.slot_by_conn = [0; CONN_ID_SPACE];
    s.wake = [0; MAX_CONNS / 64];
    s.wake_n = 0;
    for i in 0..BIG_POOL {
        s.big_owner[i] = 0;
        s.big_free[i] = i as u16;
    }
    s.big_free_len = BIG_POOL as u16;
    for i in 0..ALIAS_POOL {
        s.alias_owner[i] = 0;
        s.alias_free[i] = i as u16;
    }
    s.alias_free_len = ALIAS_POOL as u16;
}

/// Emit a `[conn_id:u16 LE][bytes]` payload as a `MSG_CLIENT_FRAME`
/// envelope-framed message to protocol. Framing matters because
/// `protocol` is a fan-in merge over the codec writers (mqtt/amqp/
/// kafka) and back-to-back raw writes coalesce on the merge
/// module's byte FIFO, mangling the next frame's `conn_id`. Same
/// pattern as the `codec_in` fan-in.
/// # Safety
unsafe fn write_conn_frame(
    sys: &SyscallTable,
    chan: i32,
    conn_id: wire::ConnId,
    bytes: &[u8],
) -> bool {
    if chan < 0 {
        return false;
    }
    const FRAME_BUF: usize = CID + MAX_PACKET;
    let total = CID + bytes.len();
    if total > FRAME_BUF {
        return false;
    }
    let mut out = [0u8; FRAME_BUF];
    out[..CID].copy_from_slice(&conn_id.to_le_bytes());
    out[CID..total].copy_from_slice(bytes);
    let w = wire::channel_write_msg(sys, chan, wire::MSG_CLIENT_FRAME, &out[..total]);
    w > 0
}

/// Encode an MQTT packet: [type|flags] [varint len] [body].
fn encode_mqtt_frame(out: &mut [u8], pkt_type: u8, flags: u8, body: &[u8]) -> usize {
    if out.is_empty() {
        return 0;
    }
    let mut vbuf = [0u8; 4];
    let vlen = encode_varint(&mut vbuf, body.len() as u32);
    if vlen == 0 {
        return 0;
    }
    let total = 1 + vlen + body.len();
    if total > out.len() {
        return 0;
    }
    out[0] = (pkt_type << 4) | (flags & 0x0F);
    out[1..1 + vlen].copy_from_slice(&vbuf[..vlen]);
    out[1 + vlen..total].copy_from_slice(body);
    total
}

/// A session's answer in the client's version, into `out`. They arrive as
/// CONNACK: `[ack_flags][reason]`, SUBACK and UNSUBACK:
/// `[packet_id][reason code per filter]`, with MQTT 5's reasons. `minted` is
/// the client id this codec gave the client, if it has to be told one.
/// Returns the bytes written to `out`, or 0 on overflow / bad body.
fn shape_ack(out: &mut [u8], pkt_type: u8, version: u8, body: &[u8], minted: u64) -> usize {
    let Some((head, codes)) = body.split_at_checked(2) else {
        return 0;
    };
    let mut n = 0usize;
    let mut put = |b: &[u8]| {
        if let Some(to) = out.get_mut(n..n + b.len()) {
            to.copy_from_slice(b);
        }
        n += b.len();
    };
    match (pkt_type, version >= 5) {
        (PKT_CONNACK, false) => put(&[head[0], connack_code_v3(head[1])]),
        (PKT_CONNACK, true) => {
            let reason = v5_reason(head[1]);
            put(&[head[0], reason]);
            // Maximum Packet Size (0x27, MQTT 5 §3.2.2.3.6) — the largest
            // packet whose PUBLISH the broker can always commit
            // (`wire::MQTT5_MAX_PACKET`); a larger one is answered Packet
            // too large. Receive Maximum (0x21, §3.2.2.3.3): how many QoS
            // 1/2 publishes of the client's the broker tracks at once.
            let assigned = minted != 0 && reason == 0;
            let id_len = if assigned { 3 + MINTED_LEN } else { 0 };
            put(&[(CONNACK_PROPS_LEN + id_len) as u8, PROP_MAXIMUM_PACKET_SIZE]);
            put(&(wire::MQTT5_MAX_PACKET as u32).to_be_bytes());
            put(&[PROP_RECEIVE_MAXIMUM]);
            put(&wire::MQTT5_RECEIVE_MAXIMUM.to_be_bytes());
            if assigned {
                put(&[PROP_ASSIGNED_CLIENT_ID, 0, MINTED_LEN as u8]);
                put(&minted_id(minted));
            }
        }
        // No properties, then the codes.
        (_, true) => {
            put(head);
            put(&[0]);
            put(codes);
        }
        (PKT_SUBACK, false) => {
            put(head);
            for &c in codes {
                put(&[if c >= 0x80 { 0x80 } else { c }]);
            }
        }
        (_, false) => put(head),
    }
    if n > out.len() {
        0
    } else {
        n
    }
}

/// A reason as MQTT 5 writes it: the placement refusals name no code of
/// their own.
fn v5_reason(reason: u8) -> u8 {
    match reason {
        wire::MQTT_REASON_MOVED => 0x9D,         // Server moved
        wire::MQTT_REASON_TRY_ELSEWHERE => 0x9C, // Use another server
        other => other,
    }
}

/// The MQTT 3.1.1 CONNACK return code (§3.2.2.3) for a reason.
fn connack_code_v3(reason: u8) -> u8 {
    match reason {
        0 => 0,
        wire::MQTT_REASON_UNSUPPORTED_VERSION => 1,
        wire::MQTT_REASON_BAD_CLIENT_ID => 2,
        0x86 => 4,
        0x87 => 5,
        _ => 3,
    }
}

/// Encode a PUBLISH frame for an MQTT 5 subscriber, optionally
/// substituting the topic with a cached `TopicAlias` property.
///
/// `body` carries the MQTT-3.1.1-shaped payload that session_processor
/// emits on `MSG_SESSION_RESPONSE`:
///   `[topic_len:u16 BE][topic][packet_id:u16 BE if qos>0][payload]`
///
/// On a fresh topic (no alias yet, slot count below
/// `sub_topic_alias_max`) this assigns the next alias id and writes
/// the full topic + a `TopicAlias` property — the subscriber must
/// remember the mapping. On a known topic it writes a zero-length
/// topic + the same property — the subscriber expands it back via
/// its remembered mapping. When `sub_topic_alias_max == 0` (the
/// MQTT-default no-alias case) the function falls back to a bare
/// MQTT 5 PUBLISH (empty property block). Returns 0 on overflow / bad
/// body — caller then skips the emit.
fn encode_mqtt5_publish_with_alias(
    out: &mut [u8],
    flags: u8,
    body: &[u8],
    sub_aliases: &mut [TopicAlias],
    sub_topic_alias_max: u16,
    sub_alias_next: &mut u16,
) -> usize {
    // Parse out the body components. session_processor's emit_codec_
    // response payload shape (PUBLISH only) is:
    //   `[topic_len BE][topic][packet_id BE if qos>0][user_props_block][payload]`
    if body.len() < 2 {
        return 0;
    }
    let topic_len = u16::from_be_bytes([body[0], body[1]]) as usize;
    if 2 + topic_len > body.len() {
        return 0;
    }
    let topic_off = 2;
    let mut cur = topic_off + topic_len;
    let qos = (flags >> 1) & 0x03;
    let packet_id_bytes: &[u8] = if qos > 0 {
        if cur + 2 > body.len() {
            return 0;
        }
        let s = &body[cur..cur + 2];
        cur += 2;
        s
    } else {
        &[]
    };
    let up_off = cur;
    let up_len = wire::user_props_block_len(&body[up_off..]).unwrap_or(0);
    let payload_off = up_off + up_len;
    if payload_off > body.len() {
        return 0;
    }
    let payload_len = body.len() - payload_off;
    let head = if up_len > 0 { body[up_off] } else { 0 };
    let up_count = usize::from(head & wire::PROPS_COUNT);
    // `[head][sub_id LE]`, then the properties themselves.
    let up_first = up_off + wire::props_head_len(head);
    let mut id_prop = [PROP_SUBSCRIPTION_ID, 0, 0, 0, 0];
    let id_prop: &[u8] = if head & wire::PROPS_SUB_ID != 0 {
        let id = u32::from_le_bytes([
            body[up_off + 1],
            body[up_off + 2],
            body[up_off + 3],
            body[up_off + 4],
        ]);
        let n = encode_varint(&mut id_prop[1..], id);
        &id_prop[..1 + n]
    } else {
        &[]
    };

    // Topic alias decision.
    let (alias_id, send_full_topic) = if sub_topic_alias_max == 0 || topic_len == 0 {
        (0u16, true)
    } else {
        // Existing alias?
        let mut found: Option<u16> = None;
        for a in sub_aliases.iter() {
            if a.active == 1
                && a.topic_len as usize == topic_len
                && a.topic[..topic_len] == body[topic_off..topic_off + topic_len]
            {
                found = Some(a.alias);
                break;
            }
        }
        match found {
            Some(id) => (id, false),
            None => {
                // Allocate a new alias if we can.
                if *sub_alias_next < sub_topic_alias_max && topic_len <= ALIAS_TOPIC_MAX {
                    let id = *sub_alias_next + 1; // alias ids start at 1
                    let mut placed = false;
                    for a in sub_aliases.iter_mut() {
                        if a.active == 0 {
                            a.alias = id;
                            a.topic_len = topic_len as u16;
                            a.topic[..topic_len]
                                .copy_from_slice(&body[topic_off..topic_off + topic_len]);
                            a.active = 1;
                            placed = true;
                            break;
                        }
                    }
                    if placed {
                        *sub_alias_next += 1;
                        (id, true) // first use: full topic + alias property
                    } else {
                        (0, true) // table full: no alias
                    }
                } else {
                    (0, true) // out of allowance: no alias
                }
            }
        }
    };

    // Compute MQTT 5 user_property bytes that we'll emit verbatim
    // (each property block prepended with id=0x26): for each pair the
    // wire bytes are `[0x26][klen BE][k][vlen BE][v]`. The
    // user_props_block layout already has [klen BE][k][vlen BE][v]
    // per pair (count byte at offset 0), so we just need to write
    // 0x26 before each pair while iterating.
    let user_prop_bytes_total: usize = if up_count > 0 {
        // Plus 1 extra id byte (0x26) per pair.
        (payload_off - up_first) + up_count
    } else {
        0
    };

    // Properties block: optional TopicAlias property (id=0x23, u16 BE),
    // optional Subscription Identifier (id=0x0B, varint), zero or more UserProperty entries (id=0x26).
    let alias_bytes_total = if alias_id > 0 { 3 } else { 0 };
    let props_len = alias_bytes_total + id_prop.len() + user_prop_bytes_total;
    let mut props_vbuf = [0u8; 4];
    let props_vlen = encode_varint(&mut props_vbuf, props_len as u32);
    if props_vlen == 0 {
        return 0;
    }

    let emit_topic_len = if send_full_topic { topic_len } else { 0 };
    let body_total = 2                  // topic_len BE
        + emit_topic_len
        + packet_id_bytes.len()
        + props_vlen
        + props_len
        + payload_len;

    let mut fb_vbuf = [0u8; 4];
    let fb_vlen = encode_varint(&mut fb_vbuf, body_total as u32);
    if fb_vlen == 0 {
        return 0;
    }
    let total = 1 + fb_vlen + body_total;
    if total > out.len() {
        return 0;
    }

    let mut p = 0usize;
    out[p] = (PKT_PUBLISH << 4) | (flags & 0x0F);
    p += 1;
    out[p..p + fb_vlen].copy_from_slice(&fb_vbuf[..fb_vlen]);
    p += fb_vlen;
    out[p..p + 2].copy_from_slice(&(emit_topic_len as u16).to_be_bytes());
    p += 2;
    if send_full_topic && topic_len > 0 {
        out[p..p + topic_len].copy_from_slice(&body[topic_off..topic_off + topic_len]);
        p += topic_len;
    }
    if !packet_id_bytes.is_empty() {
        out[p..p + packet_id_bytes.len()].copy_from_slice(packet_id_bytes);
        p += packet_id_bytes.len();
    }
    out[p..p + props_vlen].copy_from_slice(&props_vbuf[..props_vlen]);
    p += props_vlen;
    // TopicAlias property (if any).
    if alias_id > 0 {
        out[p] = 0x23;
        out[p + 1..p + 3].copy_from_slice(&alias_id.to_be_bytes());
        p += 3;
    }
    out[p..p + id_prop.len()].copy_from_slice(id_prop);
    p += id_prop.len();
    // UserProperty entries (each prepended with id=0x26). The
    // user_props_block in `body` already has [klen BE][k][vlen BE][v]
    // per pair, from `up_first`.
    if up_count > 0 {
        let mut up_cur = up_first;
        for _ in 0..up_count {
            // Each pair: klen + key + vlen + val.
            let klen = u16::from_be_bytes([body[up_cur], body[up_cur + 1]]) as usize;
            let vlen_off = up_cur + 2 + klen;
            let vlen = u16::from_be_bytes([body[vlen_off], body[vlen_off + 1]]) as usize;
            let pair_total = 2 + klen + 2 + vlen;
            out[p] = 0x26;
            p += 1;
            out[p..p + pair_total].copy_from_slice(&body[up_cur..up_cur + pair_total]);
            p += pair_total;
            up_cur += pair_total;
        }
    }
    if payload_len > 0 {
        out[p..p + payload_len].copy_from_slice(&body[payload_off..payload_off + payload_len]);
        p += payload_len;
    }
    p
}

/// Strip the inline user_props block from an emit_codec_response
/// PUBLISH body so an MQTT 3.1.1 subscriber's wire stays
/// 3.1.1-shaped. The body shape coming in is
/// `[topic_len BE][topic][packet_id BE if qos>0][user_props_block][payload]`;
/// returns a slice covering `[topic_len BE][topic][packet_id?][payload]`
/// using a caller-provided scratch buffer. Returns 0 on overflow / bad
/// body.
fn strip_user_props_for_v311(out: &mut [u8], flags: u8, body: &[u8]) -> usize {
    if body.len() < 2 {
        return 0;
    }
    let topic_len = u16::from_be_bytes([body[0], body[1]]) as usize;
    if 2 + topic_len > body.len() {
        return 0;
    }
    let mut cur = 2 + topic_len;
    let qos = (flags >> 1) & 0x03;
    let packet_id_bytes: &[u8] = if qos > 0 {
        if cur + 2 > body.len() {
            return 0;
        }
        let s = &body[cur..cur + 2];
        cur += 2;
        s
    } else {
        &[]
    };
    let up_len = wire::user_props_block_len(&body[cur..]).unwrap_or(0);
    let payload_off = cur + up_len;
    if payload_off > body.len() {
        return 0;
    }
    let payload_len = body.len() - payload_off;
    let total = 2 + topic_len + packet_id_bytes.len() + payload_len;
    if total > out.len() {
        return 0;
    }
    out[0..2 + topic_len].copy_from_slice(&body[0..2 + topic_len]);
    let mut p = 2 + topic_len;
    if !packet_id_bytes.is_empty() {
        out[p..p + packet_id_bytes.len()].copy_from_slice(packet_id_bytes);
        p += packet_id_bytes.len();
    }
    if payload_len > 0 {
        out[p..p + payload_len].copy_from_slice(&body[payload_off..payload_off + payload_len]);
        p += payload_len;
    }
    p
}

/// Handle one client record: `[conn_id:u16 LE][tcp chunk]` framed as
/// MSG_CLIENT_FRAME, or MSG_CONN_CLOSED carrying just the conn id.
///
/// TCP delivers byte streams, not packets — a single MQTT frame may
/// arrive across several records, or several frames in one. The
/// per-connection reassembly buffer tracks both cases: every record appends,
/// and an inner loop pops every complete packet, leaving trailing
/// partial bytes parked for the next call. `true` when a packet is held
/// (`flush_held`).
///
/// # Safety
///
/// `sys` must point at a live kernel syscall table.
pub unsafe fn on_frame(s: &mut Mqtt, sys: &SyscallTable, mtype: u8, payload: &[u8]) -> bool {
    // SAFETY: caller guarantees `sys` is live.
    unsafe {
        let Some((id, chunk)) = payload.split_first_chunk::<CID>() else {
            return false;
        };
        let conn_id = u16::from_le_bytes(*id);
        if mtype == wire::MSG_CONN_CLOSED {
            return match s.find_conn(conn_id) {
                Some(ci) => !conn_gone(s, sys, ci),
                None => false,
            };
        }
        if chunk.is_empty() {
            return false;
        }
        let Some(ci) = s.find_or_create_conn(conn_id) else {
            // More connections than the codec has slots for.
            if !request_close(s, sys, conn_id) {
                s.frames_refused = s.frames_refused.wrapping_add(1);
            }
            return false;
        };
        if s.conns[ci].phase >= PHASE_ENDED {
            return false;
        }
        // Counted as the transport counts them, whatever becomes of them.
        s.conns[ci].in_bytes = s.conns[ci].in_bytes.wrapping_add(chunk.len() as u64);

        // Append this chunk to the conn's reassembly buffer, borrowing a
        // pooled page when it outgrows the inline bytes. Past a page is a
        // client that sends on and on without its CONNACK.
        let cur = usize::from(s.conns[ci].reass_len);
        if !s.reass_reserve(ci, cur + chunk.len()) {
            if s.reass_pool_full & 0x1F == 1 {
                dev_log(sys, 2, b"[mqtt] reass pool full".as_ptr(), 22);
            }
            end_conn(s, sys, ci, wire::MQTT_REASON_QUOTA);
            return false;
        }
        let (reass, _) = s.reass_ptr(ci);
        core::ptr::copy_nonoverlapping(chunk.as_ptr(), reass.add(cur), chunk.len());
        s.conns[ci].reass_len = (cur + chunk.len()) as u16;

        // Drain every complete packet from the buffer.
        drain_conn(s, sys, ci)
    }
}

/// The transport closed connection `ci`: tell its session and give the slot
/// up. An anchor that binds connections to workers has told it already
/// (`anchor::conn_closed`). `false` when the proposal edge refused the
/// notice: the slot is held, and no record read, until [`flush_held`] lands
/// it — the next client on this id must not overtake it.
///
/// # Safety
/// `sys` must point at a live kernel syscall table.
unsafe fn conn_gone(s: &mut Mqtt, sys: &SyscallTable, ci: usize) -> bool {
    let conn_id = s.conns[ci].conn_id;
    if s.conns[ci].told != 0 && !s.anchor.is_null() && !super::anchor::enabled(&*s.anchor) {
        let told = super::anchor::forward_env(
            &mut *s.anchor,
            sys,
            dev_millis(sys),
            wire::MSG_CONN_CLOSED,
            &conn_id.to_le_bytes(),
        );
        if !told {
            s.reass_reset(ci);
            s.conns[ci].phase = PHASE_GONE;
            s.held_ci = (ci as u16) + 1;
            return false;
        }
    }
    s.release_conn(conn_id);
    true
}

/// A connection the anchor imported (anchor continuity): its CONNECT was
/// decoded on the host it moved from, so the codec takes its next bytes
/// — from the connection's byte `in_bytes`, a packet boundary — under the
/// protocol version the record carried. Inbound and outbound MQTT 5
/// topic aliases are the old codec's and do not move; a client that
/// relies on one after a takeover gets a protocol error, honestly.
/// `false` when the codec has no slot free for it.
pub fn import_conn(s: &mut Mqtt, conn_id: wire::ConnId, version: u8, in_bytes: u64) -> bool {
    s.release_conn(conn_id);
    let Some(ci) = s.find_or_create_conn(conn_id) else {
        return false;
    };
    s.conns[ci].phase = PHASE_UP;
    s.conns[ci].told = 1;
    s.conns[ci].protocol_version = version;
    s.conns[ci].in_bytes = in_bytes;
    true
}

/// Take up what waits without a new record to prompt it: the packet or the
/// close notice a refused proposal write left (first), then the connections
/// in `wake`. `true` when nothing is held (the caller may take new raw
/// bytes); `false` while the edge still refuses it.
///
/// # Safety
///
/// `sys` must point at a live kernel syscall table.
pub unsafe fn flush_held(s: &mut Mqtt, sys: &SyscallTable) -> bool {
    loop {
        let held = usize::from(core::mem::take(&mut s.held_ci)).checked_sub(1);
        let Some(ci) = held.or_else(|| s.wake_take()) else {
            return true;
        };
        if ci >= MAX_CONNS || s.conns[ci].active == 0 {
            continue;
        }
        if s.conns[ci].close_owed != 0 {
            if !request_close(s, sys, s.conns[ci].conn_id) {
                s.wake_set(ci);
                return true;
            }
            s.conns[ci].close_owed = 0;
        }
        let refused = match s.conns[ci].phase {
            PHASE_GONE => !conn_gone(s, sys, ci),
            _ => drain_conn(s, sys, ci),
        };
        if refused {
            return false;
        }
    }
}

/// Decode and emit every complete packet at the front of connection
/// `ci`'s reassembly buffer, up to a CONNECT, whose CONNACK the rest waits
/// for. Returns `true` when a packet is HELD: the proposal edge refused it,
/// it is still at the front of the buffer, and the caller must stop taking
/// raw bytes until `flush_held` lands it. A packet that is not MQTT's ends
/// the connection.
///
/// # Safety
///
/// `sys` must point at a live kernel syscall table.
unsafe fn drain_conn(s: &mut Mqtt, sys: &SyscallTable, ci: usize) -> bool {
    unsafe {
        let conn_id = s.conns[ci].conn_id;
        loop {
            // A pooled page goes back once the buffer is empty.
            s.reass_release_if_empty(ci);
            let avail = usize::from(s.conns[ci].reass_len);
            if s.conns[ci].phase >= PHASE_ENDED {
                return false;
            }
            // Every packet before what the buffer holds has its delivery
            // id (a refused one is still in the buffer, its id untaken).
            super::anchor::boundary(
                &mut *s.anchor,
                conn_id,
                s.conns[ci].in_bytes.wrapping_sub(avail as u64),
            );
            if avail < 2 || s.conns[ci].phase == PHASE_CONNECTING {
                return false;
            }
            let (rem_len, vlen) = decode_varint(&s.reass_bytes(ci)[1..avail.min(5)]);
            if vlen == 0 {
                // Either malformed (varint > 4 bytes) or incomplete.
                if avail >= 5 {
                    end_conn(s, sys, ci, wire::MQTT_REASON_MALFORMED);
                }
                return false;
            }
            let pkt_size = 1 + vlen + rem_len as usize;
            if pkt_size > MAX_PACKET {
                // A packet this codec will not take whole.
                end_conn(s, sys, ci, wire::MQTT_REASON_PACKET_TOO_LARGE);
                return false;
            }
            if pkt_size > avail {
                return false;
            }
            let (reass, _) = s.reass_ptr(ci);
            core::ptr::copy_nonoverlapping(reass, s.in_buf.as_mut_ptr(), pkt_size);
            let head = s.in_buf[0];
            let body =
                core::slice::from_raw_parts(s.in_buf.as_ptr().add(1 + vlen), pkt_size - 1 - vlen);
            match take_packet(s, sys, ci, head, body) {
                Took::Held => {
                    s.held_ci = (ci as u16) + 1;
                    s.proposals_held = s.proposals_held.wrapping_add(1);
                    if s.proposals_held & 0x1F == 1 {
                        dev_log(sys, 2, b"[mqtt] proposal held".as_ptr(), 20);
                    }
                    return true;
                }
                Took::Bad(reason) => {
                    end_conn(s, sys, ci, reason);
                    return false;
                }
                Took::Ended => {
                    s.reass_reset(ci);
                    return false;
                }
                Took::Done => {
                    let rest = avail - pkt_size;
                    core::ptr::copy(reass.add(pkt_size), reass, rest);
                    s.conns[ci].reass_len = rest as u16;
                }
            }
        }
    }
}

/// What became of a packet.
enum Took {
    Done,
    /// The proposal edge had no room for it.
    Held,
    /// The connection ends, for this reason.
    Bad(u8),
    /// It was the connection's last, and it is closing.
    Ended,
}

/// The envelope being built in `Mqtt::envelope`.
struct Env<'a> {
    buf: &'a mut [u8; MAX_PACKET],
    len: usize,
    over: bool,
}

impl Env<'_> {
    fn put(&mut self, b: &[u8]) {
        match self.buf.get_mut(self.len..self.len + b.len()) {
            Some(to) if !self.over => {
                to.copy_from_slice(b);
                self.len += b.len();
            }
            _ => self.over = true,
        }
    }
    /// `[len:u16 BE][b]`.
    fn field(&mut self, b: &[u8]) {
        self.put(&(b.len() as u16).to_be_bytes());
        self.put(b);
    }
}

/// Decode one packet of connection `ci`, its first byte `head`, and hand it
/// on: `[proto=MQTT=0][pkt_type][flags]` and the packet's fields.
///
/// # Safety
/// `sys` must point at a live kernel syscall table.
unsafe fn take_packet(s: &mut Mqtt, sys: &SyscallTable, ci: usize, head: u8, body: &[u8]) -> Took {
    const MALFORMED: Took = Took::Bad(wire::MQTT_REASON_MALFORMED);
    const PROTOCOL: Took = Took::Bad(wire::MQTT_REASON_PROTOCOL_ERROR);
    let (pkt_type, flags) = (head >> 4, head & 0x0F);
    let version = s.conns[ci].protocol_version;
    if (pkt_type == PKT_CONNECT) != (s.conns[ci].phase == PHASE_NEW) {
        // Its first packet, and only its first, is CONNECT.
        return PROTOCOL;
    }
    // The flags of every packet but PUBLISH are fixed (MQTT 3.1.1 §2.2.2);
    // MQTT 3.1 also marks a resent one.
    let fixed = match pkt_type {
        PKT_PUBLISH => flags,
        PKT_PUBREL | PKT_SUBSCRIBE | PKT_UNSUBSCRIBE => 0x02,
        _ => 0,
    };
    let given = if version == 3 && pkt_type != PKT_PUBLISH {
        flags & !0x08
    } else {
        flags
    };
    if given != fixed {
        return MALFORMED;
    }
    let mut c = Cut { b: body };
    let mut env = Env {
        // SAFETY: nothing called below while `env` lives touches the
        // envelope but through it.
        buf: unsafe { &mut *core::ptr::addr_of_mut!(s.envelope) },
        len: 0,
        over: false,
    };
    env.put(&[0, pkt_type, flags]); // PROTO_MQTT
    let mut msg_type = wire::MSG_SESSION_PROPOSAL;
    match pkt_type {
        PKT_CONNECT => {
            msg_type = wire::MSG_SESSION_CONNECT;
            let mut info = match parse_connect(body) {
                Ok(info) => info,
                Err(e) => {
                    // SAFETY: caller guarantees `sys` is live.
                    unsafe { refuse_connect(s, sys, ci, e) };
                    return Took::Ended;
                }
            };
            // Under anchor continuity a connection's packets and answers
            // must decode and encode alike on any anchor: no client id is
            // made up, the session making do with the connection's own.
            // SAFETY: the composite's anchor lives as long as this does.
            let continuity = !s.anchor.is_null() && unsafe { (*s.anchor).continuity } != 0;
            let minted = if info.client_id.is_empty() && !continuity {
                let mut r = [0u8; 8];
                // SAFETY: caller guarantees `sys` is live.
                if unsafe { super::dev_csprng_fill(sys, r.as_mut_ptr(), r.len()) } < 0 {
                    return Took::Bad(wire::MQTT_REASON_UNAVAILABLE);
                }
                u64::from_le_bytes(r) | 1
            } else {
                0
            };
            let id = minted_id(minted);
            if minted != 0 {
                info.client_id = &id;
            }
            let v5 = info.protocol_version >= 5;
            let conn = &mut s.conns[ci];
            conn.protocol_version = info.protocol_version;
            conn.minted = if v5 { minted } else { 0 };
            // Cap the outbound alias table at both the CONNECT-advertised
            // TopicAliasMaximum and the per-conn table size — we never
            // issue more aliases than the slot count regardless of what
            // the client asked for.
            // Under anchor continuity no outbound alias is used: a
            // production's bytes must be what any anchor encodes from it,
            // so a replacement places it exactly.
            conn.sub_topic_alias_max = if v5 && !continuity {
                info.props
                    .topic_alias_maximum
                    .min(MAX_TOPIC_ALIASES_PER_CONN as u16)
            } else {
                0
            };
            // The anchor owns the connection's identity (version,
            // keep-alive, client-id hash) for as long as it holds the
            // transport open (docs/architecture/mqtt_anchor.md).
            if !s.anchor.is_null() {
                super::anchor::note_connect(
                    // SAFETY: as above.
                    unsafe { &mut *s.anchor },
                    s.conns[ci].conn_id,
                    info.protocol_version,
                    info.keep_alive,
                    info.client_id,
                );
            }
            // [proto_ver][clean_start][keep_alive BE][session_expiry LE]
            // [recv_max LE][cid_len BE][cid][un_len BE][un]
            // [will_flag][if will: qos,retain,delay LE,topic,payload]
            env.put(&[info.protocol_version, u8::from(info.clean_start)]);
            env.put(&info.keep_alive.to_be_bytes());
            env.put(&info.props.session_expiry_s.unwrap_or(0).to_le_bytes());
            env.put(&info.props.receive_maximum.unwrap_or(0).to_le_bytes());
            env.field(info.client_id);
            // Nothing reads it yet.
            env.field(&info.username[..info.username.len().min(256)]);
            match info.will {
                Some(w) => {
                    env.put(&[1, w.qos, w.retain]);
                    env.put(&w.delay_s.to_le_bytes());
                    env.field(w.topic);
                    env.field(w.payload);
                }
                None => env.put(&[0]),
            }
        }

        PKT_PUBLISH => {
            // [topic][if qos>0: packet_id BE][if v5: properties][payload]
            let qos = (flags >> 1) & 0x03;
            if qos == 3 {
                return MALFORMED;
            }
            let Some(given) = c.field() else {
                return MALFORMED;
            };
            let packet_id = if qos > 0 {
                match c.be16() {
                    Some(0) => return PROTOCOL,
                    Some(v) => v,
                    None => return MALFORMED,
                }
            } else {
                0
            };
            // User Property pairs go on as a self-delimiting block:
            // `[count:u8][per prop: key_len BE, key, val_len BE, val]`,
            // empty for MQTT 3.1.1.
            let mut up_buf = [0u8; 1 + MAX_USER_PROPS_COUNT
                * (2 + MAX_USER_PROP_KEY_LEN + 2 + MAX_USER_PROP_VAL_LEN)];
            let mut up_len = 1;
            let mut alias = None;
            if version >= 5 {
                let at = c.b;
                let Some(p) = c.props() else {
                    return MALFORMED;
                };
                if p.subscription_id.is_some() {
                    // A server's to send, never a client's (§3.3.4).
                    return PROTOCOL;
                }
                alias = p.topic_alias;
                up_len = extract_user_props_block(at, &mut up_buf);
            }
            let mut known = [0u8; ALIAS_TOPIC_MAX];
            let topic = match alias {
                Some(a) if given.is_empty() => match resolve_alias(s, ci, a, &mut known) {
                    Some(n) => &known[..n],
                    None => return PROTOCOL,
                },
                Some(a) => {
                    if !bind_alias(s, ci, a, given) {
                        return Took::Bad(wire::MQTT_REASON_BAD_TOPIC_ALIAS);
                    }
                    given
                }
                None => given,
            };
            if topic.len() > TOPIC_MAX || !wire::mqtt_topic_valid(topic) {
                return Took::Bad(wire::MQTT_REASON_BAD_TOPIC);
            }
            // [packet_id BE][topic_len BE][topic][user_props_block][payload]
            env.put(&packet_id.to_be_bytes());
            env.field(topic);
            env.put(&up_buf[..up_len]);
            env.put(c.b);
        }

        PKT_SUBSCRIBE | PKT_UNSUBSCRIBE => {
            // [packet_id BE][if v5: properties] then [filter][options], an
            // UNSUBSCRIBE's without options.
            let packet_id = match c.be16() {
                Some(0) => return PROTOCOL,
                Some(v) => v,
                None => return MALFORMED,
            };
            let mut sub_id = 0;
            if version >= 5 {
                let Some(p) = c.props() else {
                    return MALFORMED;
                };
                if pkt_type == PKT_SUBSCRIBE {
                    match p.subscription_id {
                        Some(0) => return PROTOCOL,
                        Some(id) => sub_id = id,
                        None => {}
                    }
                }
            }
            if c.b.is_empty() {
                return PROTOCOL;
            }
            // [packet_id BE] then [options][sub_id LE][filter_len BE][filter],
            // the identifier only with `SUB_HAS_ID` on the options.
            env.put(&packet_id.to_be_bytes());
            while !c.b.is_empty() {
                let Some(filter) = c.field() else {
                    return MALFORMED;
                };
                let mut options = 0;
                if pkt_type == PKT_SUBSCRIBE {
                    // MQTT 5 has three more options, and two reserved bits.
                    let reserved = if version >= 5 { 0xC0 } else { 0xFC };
                    match c.u8() {
                        Some(o) if o & reserved == 0 && o & 0x03 != 3 && o & 0x30 != 0x30 => {
                            options = o;
                        }
                        _ => return MALFORMED,
                    }
                }
                if options & wire::SUB_NO_LOCAL != 0 && filter.starts_with(b"$share/") {
                    return PROTOCOL; // §3.8.3.1
                }
                if sub_id != 0 {
                    env.put(&[options | wire::SUB_HAS_ID]);
                    env.put(&sub_id.to_le_bytes());
                } else {
                    env.put(&[options]);
                }
                env.field(filter);
            }
        }

        PKT_PUBACK | PKT_PUBREC | PKT_PUBREL | PKT_PUBCOMP => {
            let Some(packet_id) = c.be16() else {
                return MALFORMED;
            };
            env.put(&packet_id.to_be_bytes());
        }

        PKT_PINGREQ => {
            // The anchor decides (`anchor::pingreq`): with a worker
            // authoritative it is answered here and forwarded as a
            // liveness mark, so the worker's keep-alive sweep sees
            // a client that only pings; with none it is answered
            // only under the route's liveness-only policy, and
            // otherwise the PINGRESP is owed until one is.
            let conn_id = s.conns[ci].conn_id;
            // SAFETY: caller guarantees `sys` is live, and the anchor lives
            // as long as this does.
            unsafe {
                let answer = s.anchor.is_null()
                    || super::anchor::pingreq(&mut *s.anchor, sys, dev_millis(sys), conn_id);
                if answer {
                    let ping = [(PKT_PINGRESP << 4), 0u8];
                    if !write_conn_frame(sys, s.out_frames, conn_id, &ping) {
                        s.frames_refused = s.frames_refused.wrapping_add(1);
                    }
                    s.packets_encoded += 1;
                }
            }
            return Took::Done;
        }

        PKT_DISCONNECT => {
            msg_type = wire::MSG_SESSION_DISCONNECT;
            // MQTT 5: [reason][properties], either left out when empty.
            // Handed on as [reason][has_expiry][session_expiry LE].
            let reason = c.u8().unwrap_or(0);
            let expiry = if version >= 5 && !c.b.is_empty() {
                match c.props() {
                    Some(p) => p.session_expiry_s,
                    None => return MALFORMED,
                }
            } else {
                None
            };
            env.put(&[reason, u8::from(expiry.is_some())]);
            env.put(&expiry.unwrap_or(0).to_le_bytes());
        }

        // A server's packet, or AUTH, which no CONNECT here allows.
        _ => return PROTOCOL,
    }
    if env.over {
        return Took::Bad(wire::MQTT_REASON_PACKET_TOO_LARGE);
    }

    let (conn_id, len) = (s.conns[ci].conn_id, env.len);
    // Refused, it stays at the front of the reassembly buffer: a dropped
    // PUBLISH is one the client never hears back about.
    // SAFETY: caller guarantees `sys` is live.
    if !unsafe { write_proposal(s, sys, conn_id, msg_type, len) } {
        return Took::Held;
    }
    s.packets_decoded += 1;
    match pkt_type {
        PKT_CONNECT => {
            s.conns[ci].phase = PHASE_CONNECTING;
            s.conns[ci].told = 1;
        }
        PKT_PUBLISH => {
            if flags & 0x06 == 0x04 {
                s.qos2_packets = s.qos2_packets.wrapping_add(1);
            }
            if version >= 5 {
                s.mqtt5_publishes = s.mqtt5_publishes.wrapping_add(1);
            }
        }
        PKT_DISCONNECT => {
            // The client is done with the connection (MQTT 3.1.1 §3.14.4,
            // MQTT 5 §3.14.4: the server closes it if the client has not).
            // Closing it here, behind the DISCONNECT already handed on,
            // releases the transport's slot now rather than when the
            // client's own close is noticed.
            // SAFETY: caller guarantees `sys` is live.
            unsafe { close_conn(s, sys, ci) };
            return Took::Ended;
        }
        _ => {}
    }
    Took::Done
}

/// Remember `topic` as connection `ci`'s alias `alias` (MQTT 5 §3.3.2.3.4).
/// `false` for one that cannot be: 0, a topic longer than a table holds, or
/// no room.
fn bind_alias(s: &mut Mqtt, ci: usize, alias: u16, topic: &[u8]) -> bool {
    if alias == 0 || topic.len() > ALIAS_TOPIC_MAX {
        return false;
    }
    let Some(table) = s.alias_in_table(ci) else {
        return false;
    };
    let at = table
        .iter()
        .position(|a| a.active == 1 && a.alias == alias)
        .or_else(|| table.iter().position(|a| a.active == 0));
    let Some(a) = at.and_then(|i| table.get_mut(i)) else {
        return false;
    };
    a.alias = alias;
    a.active = 1;
    a.topic_len = topic.len() as u16;
    for (d, v) in a.topic.iter_mut().zip(topic) {
        *d = *v;
    }
    true
}

/// The topic connection `ci` bound to `alias`, into `out`.
fn resolve_alias(
    s: &mut Mqtt,
    ci: usize,
    alias: u16,
    out: &mut [u8; ALIAS_TOPIC_MAX],
) -> Option<usize> {
    let a = s
        .alias_in_lookup(ci)?
        .iter()
        .find(|a| a.active == 1 && a.alias == alias)?;
    *out = a.topic;
    let n = usize::from(a.topic_len).min(ALIAS_TOPIC_MAX);
    s.topic_alias_hits = s.topic_alias_hits.wrapping_add(1);
    Some(n)
}

/// Encode one session response into MQTT frames on `out_frames`.
/// Payload (post-envelope-strip) is
/// `[conn_id:u16 LE][proto][pkt_type][flags][body]`.
/// Returns `false` when the frame edge refused the encoded packet and
/// the response must be offered again; `true` when it was written or
/// there is nothing to write.
///
/// # Safety
///
/// `sys` must point at a live kernel syscall table.
pub unsafe fn on_response(s: &mut Mqtt, sys: &SyscallTable, payload: &[u8]) -> bool {
    // SAFETY: caller guarantees `sys` is live.
    unsafe {
        // Stage the record exactly as the channel read did.
        let plen = payload.len();
        if plen > s.resp_buf.len() {
            return true;
        }
        s.resp_buf[..plen].copy_from_slice(payload);
        dev_log(sys, 3, b"[mqtt] resp rx".as_ptr(), 14);
        if plen < 5 {
            return true;
        }
        let n = plen;
        let conn_id = u16::from_le_bytes([s.resp_buf[0], s.resp_buf[1]]);
        let pkt_type = s.resp_buf[3];
        let flags = s.resp_buf[4];
        let body = core::slice::from_raw_parts(s.resp_buf.as_ptr().add(5), n - 5);

        // PUBLISH delivery routes through one of two encoders:
        //   * MQTT 5 subscriber → alias-aware encoder that
        //     also emits any user_property pairs the publisher
        //     attached (item 6).
        //   * MQTT 3.1.1 subscriber → bare 3.1.1 encoder; the
        //     inline user_props block (always present in the
        //     body since item 6) is stripped first so the
        //     wire stays 3.1.1-shaped (no properties varint).
        // Other packet types (CONNACK, SUBACK, PUBACK, PUBREC,
        // PUBREL, PUBCOMP, UNSUBACK) keep the bare 3.1.1
        // encoder unchanged.
        let Some(ci_resp) = s.find_conn(conn_id) else {
            return true;
        };
        // For a client that went away, or was never let in: nothing more
        // is written on a connection the broker has ended.
        if !matches!(s.conns[ci_resp].phase, PHASE_CONNECTING | PHASE_UP) {
            return true;
        }
        let proto_v = s.conns[ci_resp].protocol_version;

        // The session ends the connection: its client connected again, or
        // its session has moved, or it did what the broker cannot take.
        // MQTT 5 has a DISCONNECT to say why; MQTT 3.1.1 has none, and
        // closing is all it offers. The client reconnects, and where its
        // session is another node's meets the CONNECT redirect.
        if pkt_type == PKT_DISCONNECT {
            let Some(&reason) = body.first() else {
                return true;
            };
            let n = disconnect_frame(s, ci_resp, reason);
            if n != 0 && !write_placed(s, sys, conn_id, n) {
                return false;
            }
            if reason == wire::MQTT_REASON_PACKET_TOO_LARGE {
                note_too_large(s, sys);
            }
            close_conn(s, sys, ci_resp);
            return true;
        }
        let is_ack = matches!(pkt_type, PKT_CONNACK | PKT_SUBACK | PKT_UNSUBACK);
        let frame_len = if pkt_type == PKT_PUBLISH && proto_v >= 5 {
            let alias_max = s.conns[ci_resp].sub_topic_alias_max;
            // With no table (none needed, or the pool exhausted) the
            // encoder sees an empty table and sends the full topic —
            // spec-legal, the subscriber just learns no alias.
            let table: &mut [TopicAlias] = match s.alias_out_index(ci_resp) {
                Some(t) => &mut s.alias_pool[t],
                None => &mut [],
            };
            encode_mqtt5_publish_with_alias(
                &mut s.frame,
                flags,
                body,
                table,
                alias_max,
                &mut s.conns[ci_resp].sub_alias_next,
            )
        } else if pkt_type == PKT_PUBLISH {
            let mut stripped = [0u8; RESP_BUF];
            let n = strip_user_props_for_v311(&mut stripped, flags, body);
            if n == 0 {
                0
            } else {
                encode_mqtt_frame(&mut s.frame, pkt_type, flags, &stripped[..n])
            }
        } else if is_ack {
            let mut shaped = [0u8; RESP_BUF];
            let minted = s.conns[ci_resp].minted;
            let n = shape_ack(&mut shaped, pkt_type, proto_v, body, minted);
            if n == 0 {
                0
            } else {
                encode_mqtt_frame(&mut s.frame, pkt_type, flags, &shaped[..n])
            }
        } else {
            encode_mqtt_frame(&mut s.frame, pkt_type, flags, body)
        };
        if frame_len == 0 {
            return true;
        }

        if !write_placed(s, sys, conn_id, frame_len) {
            return false;
        }
        dev_log(sys, 3, b"[mqtt] resp -> peer".as_ptr(), 19);
        s.packets_encoded += 1;
        if pkt_type == PKT_CONNACK {
            if body.get(1).is_some_and(|&reason| reason != 0) {
                // A CONNACK that refuses the connection is the last thing
                // the server sends on it: MQTT 3.1.1 §3.2.2.3 and MQTT 5
                // §3.2.2.2 both require the server then close it. The
                // close follows the CONNACK on the same edge, and the
                // transport writes queued bytes before closing, so the
                // client reads the refusal first.
                close_conn(s, sys, ci_resp);
            } else {
                s.conns[ci_resp].phase = PHASE_UP;
                if s.conns[ci_resp].reass_len != 0 {
                    // Its packets behind the CONNECT go next step.
                    s.wake_set(ci_resp);
                }
            }
        }
        true
    }
}

/// Write the encoded response `s.frame[..frame_len]` to `conn_id`. Under
/// placement (`place_on`) the prefix the transport's standby already holds
/// is not written again, and `placed_len` records the frame's length. A
/// refused frame is NOT consumed: the caller keeps the response and offers
/// it again next step, so a PUBACK the client is waiting on is never lost
/// to a full edge.
///
/// # Safety
/// `sys` is the kernel's live syscall table.
unsafe fn write_placed(s: &mut Mqtt, sys: &SyscallTable, conn_id: u16, frame_len: usize) -> bool {
    let skip = if s.place_on {
        s.place_through
            .saturating_sub(s.place_written)
            .min(frame_len as u64) as usize
    } else {
        0
    };
    if skip < frame_len && !write_conn_frame(sys, s.out_frames, conn_id, &s.frame[skip..frame_len])
    {
        return false;
    }
    s.placed_len = frame_len;
    true
}

/// Encode the DISCONNECT that tells connection `ci` why it ends into
/// `s.frame`; 0 when it can be sent none: MQTT 3.1.1 has no server
/// DISCONNECT, and before the CONNACK there is nothing to disconnect.
fn disconnect_frame(s: &mut Mqtt, ci: usize, reason: u8) -> usize {
    if s.conns[ci].protocol_version < 5 || s.conns[ci].phase != PHASE_UP {
        return 0;
    }
    encode_mqtt_frame(&mut s.frame, PKT_DISCONNECT, 0, &[v5_reason(reason)])
}

/// End connection `ci` for what its client sent: an MQTT 5 client is sent
/// DISCONNECT with the `reason` first (MQTT 5 §4.13), then the connection is
/// closed (§3.14.4).
///
/// # Safety
/// `sys` must point at a live kernel syscall table.
unsafe fn end_conn(s: &mut Mqtt, sys: &SyscallTable, ci: usize, reason: u8) {
    if reason == wire::MQTT_REASON_PACKET_TOO_LARGE {
        note_too_large(s, sys);
    } else {
        s.parse_errors = s.parse_errors.wrapping_add(1);
        if s.parse_errors & 0x1F == 1 {
            dev_log(
                sys,
                2,
                b"[mqtt] protocol error - connection ended".as_ptr(),
                40,
            );
        }
    }
    let n = disconnect_frame(s, ci, reason);
    if n > 0 && !write_conn_frame(sys, s.out_frames, s.conns[ci].conn_id, &s.frame[..n]) {
        s.frames_refused = s.frames_refused.wrapping_add(1);
    }
    close_conn(s, sys, ci);
}

/// Count a packet too large to process, said at most once per 32.
///
/// # Safety
/// `sys` must point at a live kernel syscall table.
unsafe fn note_too_large(s: &mut Mqtt, sys: &SyscallTable) {
    s.packets_too_large = s.packets_too_large.wrapping_add(1);
    if s.packets_too_large & 0x1F == 1 {
        dev_log(
            sys,
            1,
            b"[mqtt] packet too large - connection ended".as_ptr(),
            42,
        );
    }
}

/// Refuse a CONNECT the codec cannot take: with a CONNACK where its version
/// has a code for the reason (MQTT 3.1.1 §3.2.2.3 has two that apply), and
/// close the connection.
///
/// # Safety
/// `sys` must point at a live kernel syscall table.
unsafe fn refuse_connect(s: &mut Mqtt, sys: &SyscallTable, ci: usize, e: NotConnected) {
    s.parse_errors = s.parse_errors.wrapping_add(1);
    let coded = e.version >= 5
        || matches!(
            e.reason,
            wire::MQTT_REASON_UNSUPPORTED_VERSION | wire::MQTT_REASON_BAD_CLIENT_ID
        );
    if e.version != 0 && coded {
        let mut body = [0u8; 3 + CONNACK_PROPS_LEN];
        let n = shape_ack(&mut body, PKT_CONNACK, e.version, &[0, e.reason], 0);
        let n = encode_mqtt_frame(&mut s.frame, PKT_CONNACK, 0, &body[..n]);
        if n > 0 && !write_conn_frame(sys, s.out_frames, s.conns[ci].conn_id, &s.frame[..n]) {
            s.frames_refused = s.frames_refused.wrapping_add(1);
        }
    }
    close_conn(s, sys, ci);
}

/// The broker is done with connection `ci`: drop what it sent and have the
/// transport close it, behind what is already written.
///
/// # Safety
/// `sys` must point at a live kernel syscall table.
unsafe fn close_conn(s: &mut Mqtt, sys: &SyscallTable, ci: usize) {
    s.reass_reset(ci);
    s.conns[ci].phase = PHASE_ENDED;
    if !request_close(s, sys, s.conns[ci].conn_id) {
        s.conns[ci].close_owed = 1;
        s.wake_set(ci);
    }
}

/// # Safety
/// `sys` must point at a live kernel syscall table.
unsafe fn request_close(s: &Mqtt, sys: &SyscallTable, conn_id: wire::ConnId) -> bool {
    write_conn_frame_with_mtype(
        sys,
        s.out_frames,
        conn_id,
        wire::MSG_CONN_CLOSE_REQUEST,
        &[],
    )
}

/// Hand the proposal envelope staged in `s.envelope[..len]` to the
/// anchor, which forwards it to the worker the connection is bound to
/// or holds it across a handoff. `false` only when the live worker's
/// channel refused it.
///
/// # Safety
unsafe fn write_proposal(
    s: &mut Mqtt,
    sys: &SyscallTable,
    conn_id: wire::ConnId,
    msg_type: u8,
    len: usize,
) -> bool {
    const PAYLOAD_BUF: usize = CID + MAX_PACKET;
    let total = CID + len;
    if total > PAYLOAD_BUF || s.anchor.is_null() {
        return false;
    }
    let mut out = [0u8; PAYLOAD_BUF];
    out[..CID].copy_from_slice(&conn_id.to_le_bytes());
    out[CID..total].copy_from_slice(&s.envelope[..len]);
    super::anchor::forward_env(
        &mut *s.anchor,
        sys,
        dev_millis(sys),
        msg_type,
        &out[..total],
    )
}

/// Write a framed proposal envelope to session_processor.codec_in.
///
/// Format (wire envelope: `[msg_type:u8][len:u16 LE][payload]`):
///   msg_type = `session_msg_type` (e.g. MSG_SESSION_PROPOSAL)
///   payload  = [conn_id:u16 LE][envelope bytes from the per-packet builder]
///
/// Envelope framing matters because codec_in is a fan-in port and the
/// underlying channel is a byte FIFO — without per-message length, two
/// back-to-back writes (e.g. three PUBLISH packets coalesced in one TCP
/// recv) coalesce into one read on the consumer side and the trailing
/// messages are silently mis-parsed as the body of the first.
///
/// # Safety
unsafe fn write_conn_frame_with_mtype(
    sys: &SyscallTable,
    chan: i32,
    conn_id: wire::ConnId,
    msg_type: u8,
    bytes: &[u8],
) -> bool {
    if chan < 0 {
        return false;
    }
    const PAYLOAD_BUF: usize = CID + MAX_PACKET;
    let total = CID + bytes.len();
    if total > PAYLOAD_BUF {
        return false;
    }
    let mut out = [0u8; PAYLOAD_BUF];
    out[..CID].copy_from_slice(&conn_id.to_le_bytes());
    out[CID..total].copy_from_slice(bytes);
    let w = wire::channel_write_msg(sys, chan, msg_type, &out[..total]);
    w > 0
}

/// Counters for the module's per-second accounting line: packets
/// decoded and written to the session, packets held on a refused
/// proposal edge, frames encoded to clients, frames refused where
/// nothing retries them.
pub fn hb_counters(s: &Mqtt) -> (u32, u32, u32, u32) {
    (
        s.packets_decoded,
        s.proposals_held,
        s.packets_encoded,
        s.frames_refused,
    )
}

/// What this component reports on the telemetry ring. The manifest lists
/// these names, in this order.
pub fn samples(s: &Mqtt) -> [super::ring_metrics::Sample; 6] {
    use super::ring_metrics;
    [
        ring_metrics::counter("mqtt_packets_decoded", i64::from(s.packets_decoded)),
        ring_metrics::counter("mqtt_packets_encoded", i64::from(s.packets_encoded)),
        ring_metrics::counter("mqtt_parse_errors", i64::from(s.parse_errors)),
        ring_metrics::counter("mqtt_qos2_packets", i64::from(s.qos2_packets)),
        ring_metrics::counter("mqtt5_publishes", i64::from(s.mqtt5_publishes)),
        ring_metrics::counter("mqtt_topic_alias_hits", i64::from(s.topic_alias_hits)),
    ]
}
