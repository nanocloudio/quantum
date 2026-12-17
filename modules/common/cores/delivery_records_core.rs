// Bounded, no_std, no-alloc DELIVERY RECORDS core — the delivery records a
// worker has still to see in the log. Mounted by `session_processor` and by
// the host test crate; it names nothing outside this file.
//
// What a subscriber is owed is a pair of records: one saying the delivery
// went out, one or two saying how it was answered (`session_replay_core`).
// A record lost on its way to the log is a message not sent again after a
// failover, or one sent twice. So each is proposed on the tagged port and
// kept here until this worker applies it from the committed stream:
//
//   - one refused (it was never appended) is proposed again after a pause;
//   - one that has not applied within `RESEND_MS` is proposed again, because
//     a leader change can discard an entry that was assigned an index;
//   - the deliveries of one session leave in the order they were filed, and
//     a record waits for the one before it under the same packet id to have
//     an index in the log: an acknowledgement ahead of its delivery would end
//     nothing, and leave the delivery owed for good. One proposed again takes
//     those after it under its packet id along, for the same reason.
//
// Applying one twice is harmless: the ledger replaces a delivery under its
// packet id and ignores an acknowledgement of one it does not hold.
//
// The tables are bounded. Full, they give the slot of the oldest record that
// has an index in the log to the next one: that record is lost only if a
// leader change discards its entry. They do not wait for it to apply, for the
// entries ahead of it may themselves be waiting for the delivery that wants
// the slot. With no such record a further delivery is held back
// (`takes_delivery`) until one is assigned; a partition that cannot commit
// assigns none, and past `STALL_MS` deliveries go unrecorded and counted
// rather than stop every session for one partition.

/// Deliveries held at once, each with its whole record.
pub const DELIVERY_SLOTS: usize = 128;
/// Acknowledgements held at once.
pub const ACK_SLOTS: usize = 1024;
/// Records held at once. Deliveries take the first indices.
pub const RECORD_SLOTS: usize = DELIVERY_SLOTS + ACK_SLOTS;
/// Largest delivery record: the op header (10), the fixed fields (17) and
/// the largest body the ledger keeps (1920).
pub const DELIVERY_RECORD_MAX: usize = 10 + 17 + 1920;
/// An acknowledgement record: the op header (10) and its body (15).
pub const ACK_RECORD_MAX: usize = 10 + 15;
/// How long a refused record waits to be proposed again.
pub const RETRY_MS: u64 = 250;
/// How long a proposed record is waited for before it is proposed again.
/// Past the substrate's own hold on a write with no leader (8 s), so one it
/// is still holding is not doubled.
pub const RESEND_MS: u64 = 15_000;
/// How often the proposed records are looked over for one to resend.
const RESEND_SCAN_MS: u64 = 1_000;
/// Records older than this say their partition is not committing.
pub const STALL_MS: u64 = 2_000;

/// Bits of the two filters one sending pass keeps.
const FILTER_WORDS: usize = 128;

/// The session and packet id a record is about.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Key {
    pub tenant: u32,
    pub stream: u64,
    pub packet_id: u16,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum State {
    Free,
    /// To be proposed from `at` on.
    Queued,
    /// Proposed under `cid` at `at`.
    Sent,
}

#[derive(Clone, Copy)]
struct Slot {
    key: Key,
    cid: u64,
    at: u64,
    filed: u64,
    shard: u32,
    len: u16,
    state: State,
    /// Its proposal has an index in the log.
    assigned: bool,
    /// An earlier proposal of it may be in a log.
    maybe: bool,
    /// Its session is over: it is not proposed again.
    dead: bool,
}

const FREE: Slot = Slot {
    key: Key {
        tenant: 0,
        stream: 0,
        packet_id: 0,
    },
    cid: 0,
    at: 0,
    filed: 0,
    shard: 0,
    len: 0,
    state: State::Free,
    assigned: false,
    maybe: false,
    dead: false,
};

pub struct Records {
    slots: [Slot; RECORD_SLOTS],
    /// The slots in use, in the order filed.
    order: [u16; RECORD_SLOTS],
    used: usize,
    deliveries: usize,
    queued: usize,
    /// When the proposed records were last looked over.
    scanned: u64,
    delivery_bytes: [[u8; DELIVERY_RECORD_MAX]; DELIVERY_SLOTS],
    ack_bytes: [[u8; ACK_RECORD_MAX]; ACK_SLOTS],
    /// Records proposed again, after a refusal or unseen too long.
    pub retried: u32,
    /// Records refused for want of a slot, or too large for one.
    pub lost: u32,
    /// Records in the log whose slot was wanted before they applied.
    pub unseen: u32,
}

impl Records {
    pub const fn new() -> Self {
        Self {
            slots: [FREE; RECORD_SLOTS],
            order: [0; RECORD_SLOTS],
            used: 0,
            deliveries: 0,
            queued: 0,
            scanned: 0,
            delivery_bytes: [[0; DELIVERY_RECORD_MAX]; DELIVERY_SLOTS],
            ack_bytes: [[0; ACK_RECORD_MAX]; ACK_SLOTS],
            retried: 0,
            lost: 0,
            unseen: 0,
        }
    }

    /// Empty in place — a module's state is too large to build on the
    /// stack and move.
    pub fn init(&mut self) {
        for s in self.slots.iter_mut() {
            *s = FREE;
        }
        self.used = 0;
        self.deliveries = 0;
        self.queued = 0;
        self.scanned = 0;
        self.retried = 0;
        self.lost = 0;
        self.unseen = 0;
    }

    /// Records held.
    pub fn held(&self) -> usize {
        self.used
    }

    /// Whether a delivery may go out now as far as its record is concerned.
    /// False only while the deliveries' slots are full of records no log has
    /// yet: one that waits will find a slot soon.
    pub fn takes_delivery(&self, now: u64) -> bool {
        self.deliveries < DELIVERY_SLOTS
            || self.spare(0..DELIVERY_SLOTS).is_some()
            || self.stalled(now)
    }

    /// The oldest record in `slots` that has an index in the log.
    fn spare(&self, slots: core::ops::Range<usize>) -> Option<usize> {
        self.order[..self.used]
            .iter()
            .map(|&i| usize::from(i))
            .find(|i| slots.contains(i) && self.slots[*i].assigned)
    }

    /// A slot of `slots` to file a record in: a free one, or else the oldest
    /// whose record is in the log.
    fn room(&mut self, slots: core::ops::Range<usize>) -> Option<usize> {
        if let Some(i) = slots.clone().find(|&i| self.slots[i].state == State::Free) {
            return Some(i);
        }
        let i = self.spare(slots)?;
        let cid = self.slots[i].cid;
        self.retain(|s| !(s.assigned && s.cid == cid));
        self.unseen = self.unseen.wrapping_add(1);
        Some(i)
    }

    /// The oldest record has waited so long that its partition is not
    /// committing.
    pub fn stalled(&self, now: u64) -> bool {
        self.used > 0 && now.wrapping_sub(self.slots[usize::from(self.order[0])].filed) > STALL_MS
    }

    /// Whether any record of this session has still to apply.
    pub fn pending(&self, tenant: u32, stream: u64) -> bool {
        self.live()
            .any(|s| s.key.tenant == tenant && s.key.stream == stream)
    }

    /// File a delivery's record. False when there is no room for it.
    pub fn file_delivery(&mut self, key: Key, shard: u32, record: &[u8], now: u64) -> bool {
        let slot = (record.len() <= DELIVERY_RECORD_MAX)
            .then(|| self.room(0..DELIVERY_SLOTS))
            .flatten();
        let Some((i, to)) =
            slot.and_then(|i| Some((i, self.delivery_bytes[i].get_mut(..record.len())?)))
        else {
            self.lost = self.lost.wrapping_add(1);
            return false;
        };
        to.copy_from_slice(record);
        self.deliveries += 1;
        self.file(i, key, shard, record.len(), now);
        true
    }

    /// File an acknowledgement's record; `completes` when it ends the
    /// delivery. One that ends a delivery no log can hold yet takes that
    /// delivery's record, and its other acknowledgements', with it: nothing
    /// is left to say. False when there is no room for it.
    pub fn file_ack(
        &mut self,
        key: Key,
        shard: u32,
        record: &[u8],
        completes: bool,
        now: u64,
    ) -> bool {
        if completes && self.unsent_delivery(key) {
            self.retain(|s| s.key != key);
            return true;
        }
        let slot = (record.len() <= ACK_RECORD_MAX)
            .then(|| self.room(DELIVERY_SLOTS..RECORD_SLOTS))
            .flatten();
        let Some((i, to)) = slot.and_then(|i| {
            let to = self.ack_bytes.get_mut(i - DELIVERY_SLOTS)?;
            Some((i, to.get_mut(..record.len())?))
        }) else {
            self.lost = self.lost.wrapping_add(1);
            return false;
        };
        to.copy_from_slice(record);
        self.file(i, key, shard, record.len(), now);
        true
    }

    /// Propose what is due, oldest first, up to `budget` records. `send`
    /// takes the shard and the record and answers the id it was proposed
    /// under, or `None` when the port has no room, which ends the pass.
    pub fn pump<F: FnMut(u32, &[u8]) -> Option<u64>>(
        &mut self,
        now: u64,
        budget: usize,
        mut send: F,
    ) -> usize {
        self.resend_unseen(now);
        if self.queued == 0 {
            return 0;
        }
        // The sessions with a delivery still waiting to go, and the packet
        // ids with a record no log has yet. Each is a small filter in
        // front of the exact answer, which only a hit has to look up.
        let mut waiting = [0u64; FILTER_WORDS];
        let mut live = [0u64; FILTER_WORDS];
        let mut sent = 0;
        for k in 0..self.used {
            if sent == budget {
                break;
            }
            let i = usize::from(self.order[k]);
            let s = self.slots[i];
            let session = mix(s.key.stream ^ u64::from(s.key.tenant));
            let packet = mix(session ^ u64::from(s.key.packet_id).wrapping_add(1));
            if s.state == State::Queued {
                let delivery = i < DELIVERY_SLOTS;
                let waits = now < s.at
                    || (has(&live, packet)
                        && self.earlier(k, |_, e| e.key == s.key && !e.assigned))
                    || (delivery
                        && has(&waiting, session)
                        && self.earlier(k, |j, e| {
                            j < DELIVERY_SLOTS
                                && e.state == State::Queued
                                && e.key.tenant == s.key.tenant
                                && e.key.stream == s.key.stream
                        }));
                if !waits {
                    let Some(cid) = send(s.shard, self.bytes(i)) else {
                        break;
                    };
                    let t = &mut self.slots[i];
                    t.state = State::Sent;
                    t.cid = cid;
                    t.at = now;
                    self.queued -= 1;
                    sent += 1;
                } else if delivery {
                    set(&mut waiting, session);
                }
            }
            if !s.assigned {
                set(&mut live, packet);
            }
        }
        sent
    }

    /// The proposal `cid` was given an index in the log. True when it was
    /// one of these.
    pub fn assigned(&mut self, cid: u64) -> bool {
        let Some(i) = self.find(|s| s.state == State::Sent && s.cid == cid) else {
            return false;
        };
        self.slots[i].assigned = true;
        true
    }

    /// The proposal `cid` was refused; `unknown` when it may be in a log all
    /// the same. True when it was one of these.
    pub fn refused(&mut self, cid: u64, unknown: bool, now: u64) -> bool {
        let Some(i) = self.find(|s| s.state == State::Sent && s.cid == cid) else {
            return false;
        };
        self.slots[i].maybe |= unknown;
        self.again(i, now + RETRY_MS);
        self.drop_dead();
        true
    }

    /// `record` was applied from the log: the oldest record it answers is
    /// done. So are those before it under its packet id: they had lower
    /// indices, and a leader change discarded them. But one that was proposed
    /// again may yet follow it there, and then so must this one.
    pub fn applied(&mut self, key: Key, record: &[u8]) {
        let found = (0..self.used).find(|&k| {
            let i = usize::from(self.order[k]);
            let s = &self.slots[i];
            s.key == key && (s.state == State::Sent || s.maybe) && self.bytes(i) == record
        });
        let Some(found) = found else {
            return;
        };
        if self.earlier(found, |_, e| e.key == key && e.maybe) {
            return;
        }
        for k in 0..=found {
            let i = usize::from(self.order[k]);
            if self.slots[i].key != key {
                continue;
            }
            if self.slots[i].state == State::Sent {
                self.slots[i].state = State::Queued;
                self.queued += 1;
            }
            self.slots[i].dead = true;
        }
        self.drop_dead();
    }

    /// The session is over, or starts clean: nothing more of it is proposed.
    /// What is already on its way is waited for, not repeated.
    pub fn drop_session(&mut self, tenant: u32, stream: u64) {
        for k in 0..self.used {
            let s = &mut self.slots[usize::from(self.order[k])];
            if s.key.tenant == tenant && s.key.stream == stream {
                s.dead = true;
            }
        }
        self.drop_dead();
    }

    fn live(&self) -> impl Iterator<Item = &Slot> {
        self.order[..self.used]
            .iter()
            .map(|&i| &self.slots[usize::from(i)])
    }

    fn find(&self, f: impl Fn(&Slot) -> bool) -> Option<usize> {
        self.order[..self.used]
            .iter()
            .map(|&i| usize::from(i))
            .find(|&i| f(&self.slots[i]))
    }

    /// Whether one of the first `k` records filed is one `f` picks.
    fn earlier(&self, k: usize, f: impl Fn(usize, &Slot) -> bool) -> bool {
        self.order[..k]
            .iter()
            .map(|&i| usize::from(i))
            .any(|i| f(i, &self.slots[i]))
    }

    fn bytes(&self, i: usize) -> &[u8] {
        let len = usize::from(self.slots[i].len);
        if i < DELIVERY_SLOTS {
            &self.delivery_bytes[i][..len]
        } else {
            &self.ack_bytes[i - DELIVERY_SLOTS][..len]
        }
    }

    fn file(&mut self, i: usize, key: Key, shard: u32, len: usize, now: u64) {
        self.slots[i] = Slot {
            key,
            filed: now,
            shard,
            len: len as u16,
            state: State::Queued,
            ..FREE
        };
        self.order[self.used] = i as u16;
        self.used += 1;
        self.queued += 1;
    }

    /// The delivery under `key` is here, and nothing under that id is in a
    /// log or on its way to one.
    fn unsent_delivery(&self, key: Key) -> bool {
        let held = self.find(|s| s.key == key);
        held.is_some_and(|i| i < DELIVERY_SLOTS)
            && self
                .live()
                .filter(|s| s.key == key)
                .all(|s| s.state == State::Queued && !s.maybe)
    }

    /// Queue sent record `i` to be proposed again from `at`.
    fn again(&mut self, i: usize, at: u64) {
        let s = &mut self.slots[i];
        s.state = State::Queued;
        s.assigned = false;
        s.at = at;
        self.queued += 1;
        if !s.dead {
            self.retried = self.retried.wrapping_add(1);
        }
    }

    fn resend_unseen(&mut self, now: u64) {
        if now.wrapping_sub(self.scanned) < RESEND_SCAN_MS {
            return;
        }
        self.scanned = now;
        let mut any = false;
        for k in 0..self.used {
            let i = usize::from(self.order[k]);
            let s = self.slots[i];
            if s.state != State::Sent || now.wrapping_sub(s.at) <= RESEND_MS {
                continue;
            }
            any = true;
            for k in k..self.used {
                let i = usize::from(self.order[k]);
                if self.slots[i].key == s.key && self.slots[i].state == State::Sent {
                    self.slots[i].maybe = true;
                    self.again(i, now);
                }
            }
        }
        if any {
            self.drop_dead();
        }
    }

    /// Free the records of ended sessions that are not on their way.
    fn drop_dead(&mut self) {
        self.retain(|s| !(s.dead && s.state == State::Queued));
    }

    fn retain(&mut self, keep: impl Fn(&Slot) -> bool) {
        let mut to = 0;
        for k in 0..self.used {
            let i = self.order[k];
            let at = usize::from(i);
            if keep(&self.slots[at]) {
                self.order[to] = i;
                to += 1;
                continue;
            }
            if self.slots[at].state == State::Queued {
                self.queued -= 1;
            }
            if at < DELIVERY_SLOTS {
                self.deliveries -= 1;
            }
            self.slots[at] = FREE;
        }
        self.used = to;
    }
}

impl Default for Records {
    fn default() -> Self {
        Self::new()
    }
}

fn mix(x: u64) -> u64 {
    let x = (x ^ (x >> 32)).wrapping_mul(0x9E37_79B9_7F4A_7C15);
    x ^ (x >> 29)
}

fn has(f: &[u64; FILTER_WORDS], h: u64) -> bool {
    f[(h >> 6) as usize % FILTER_WORDS] & (1 << (h & 63)) != 0
}

fn set(f: &mut [u64; FILTER_WORDS], h: u64) {
    f[(h >> 6) as usize % FILTER_WORDS] |= 1 << (h & 63);
}
