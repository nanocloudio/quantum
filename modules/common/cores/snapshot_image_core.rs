// Bounded, no_std, no-alloc SNAPSHOT IMAGE core — the bytes of one raft
// partition's application snapshot, and the two ends that carry them.
// `include!`d by `session_processor` and by the host test crate; it names
// nothing outside this file.
//
// An image is a run of records, `[kind:u8][len:u16 LE][body]`, the first an
// `IMG_HEADER`. A record says everything needed to rebuild one piece of
// state, so an image has no directory and no totals, and an unknown kind is
// skipped by its length. The substrate cuts the run into chunks wherever it
// likes: records span chunks.
//
//   - [`ImageRing`] is the producing end: records go in whole, bytes come
//     out in whatever size a chunk takes. The state machine is held still
//     only while its records go in.
//   - [`Assembler`] is the consuming end, one per partition: bytes go in as
//     they come, whole records come out.
//   - [`ControlBook`] holds the latest of each record the log carries for
//     modules that keep no snapshot of their own.

/// `[version:u8]` and the capture's per-partition apply cursors
/// (`session_replay_core::HandoffTail`). Always first.
pub const IMG_HEADER: u8 = 1;
/// A session: `[flags:u8][offline_ms:u64][will_in_ms:u64]` and its record
/// (`sessions::export_record`).
pub const IMG_SESSION: u8 = 2;
/// A subscription: `[tenant:u32][stream_hash:u64][qos:u8]` and the filter as
/// the client wrote it.
pub const IMG_SUBSCRIPTION: u8 = 3;
/// A delivery a session is owed and has not been sent:
/// `[tenant:u32][stream_hash:u64][session_partition:u8][ttl_ms:u64]` and the
/// delivery envelope.
pub const IMG_OFFLINE: u8 = 4;
/// A retained message: a `MSG_RETAINED_WRITE` body without its partition.
pub const IMG_RETAINED: u8 = 5;
/// A dedupe entry: `[key:20][phase:u8][ttl_ms:u64]`.
pub const IMG_DEDUP: u8 = 6;
/// A topic partition's log positions, then its offset anchors.
pub const IMG_LOG: u8 = 7;
/// One entry of a topic partition's log.
pub const IMG_LOG_ENTRY: u8 = 8;
/// A committed consumer offset.
pub const IMG_OFFSET: u8 = 9;
/// A consumer group and its generation.
pub const IMG_GROUP: u8 = 10;
/// A member of a consumer group and its assignment.
pub const IMG_MEMBER: u8 = 11;
/// An idempotent producer's last accepted batch on a topic partition.
pub const IMG_PRODUCER: u8 = 12;
/// A logged delivery that has not been acknowledged.
pub const IMG_OWED: u8 = 13;
/// A committed record for another module, at its log position:
/// `[term:u64][index:u64][body]`.
pub const IMG_CONTROL: u8 = 14;

/// The layout this file describes. An image of another is refused.
pub const IMG_VERSION: u8 = 1;
/// `[kind:u8][len:u16 LE]`.
pub const IMG_RECORD_HDR: usize = 3;
/// The largest record body: the largest delivery envelope and its header.
pub const IMG_BODY_MAX: usize = 4160;

/// Image bytes waiting to leave.
pub const IMG_RING: usize = 1 << 20;

/// The producing end: a byte ring records are written to whole.
pub struct ImageRing {
    buf: [u8; IMG_RING],
    head: usize,
    len: usize,
}

impl ImageRing {
    pub const fn new() -> Self {
        Self {
            buf: [0; IMG_RING],
            head: 0,
            len: 0,
        }
    }

    pub fn clear(&mut self) {
        self.head = 0;
        self.len = 0;
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Whether any one record fits now.
    pub fn has_room(&self) -> bool {
        IMG_RING - self.len >= IMG_RECORD_HDR + IMG_BODY_MAX
    }

    fn put(&mut self, b: &[u8]) {
        let mut at = (self.head + self.len) % IMG_RING;
        for &x in b {
            self.buf[at] = x;
            at += 1;
            if at == IMG_RING {
                at = 0;
            }
        }
        self.len += b.len();
    }

    /// Write one record whose body is `parts` joined. `false`, with nothing
    /// written, when it does not fit.
    pub fn record(&mut self, kind: u8, parts: &[&[u8]]) -> bool {
        let n: usize = parts.iter().map(|p| p.len()).sum();
        if n > IMG_BODY_MAX || IMG_RING - self.len < IMG_RECORD_HDR + n {
            return false;
        }
        let l = (n as u16).to_le_bytes();
        self.put(&[kind, l[0], l[1]]);
        for p in parts {
            self.put(p);
        }
        true
    }

    /// Copy up to `out.len()` of the oldest bytes, leaving them.
    pub fn peek(&self, out: &mut [u8]) -> usize {
        let n = out.len().min(self.len);
        let mut at = self.head;
        for x in out.iter_mut().take(n) {
            *x = self.buf[at];
            at += 1;
            if at == IMG_RING {
                at = 0;
            }
        }
        n
    }

    /// Drop the `n` oldest bytes.
    pub fn consume(&mut self, n: usize) {
        let n = n.min(self.len);
        self.head = (self.head + n) % IMG_RING;
        self.len -= n;
    }
}

impl Default for ImageRing {
    fn default() -> Self {
        Self::new()
    }
}

/// What [`Assembler::feed`] made of the bytes it took.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Fed {
    /// All taken; the record under way needs more.
    More,
    /// A record is whole ([`Assembler::record`]); feed the rest after
    /// [`Assembler::next`].
    Record,
    /// Not an image: a record larger than any.
    Bad,
}

/// The consuming end: one partition's record under way.
#[derive(Clone, Copy)]
pub struct Assembler {
    buf: [u8; IMG_RECORD_HDR + IMG_BODY_MAX],
    len: usize,
}

impl Assembler {
    pub const fn new() -> Self {
        Self {
            buf: [0; IMG_RECORD_HDR + IMG_BODY_MAX],
            len: 0,
        }
    }

    /// Forget the record under way.
    pub fn next(&mut self) {
        self.len = 0;
    }

    /// Whether an image ending now would end inside a record.
    pub fn partial(&self) -> bool {
        self.len != 0
    }

    fn need(&self) -> usize {
        if self.len < IMG_RECORD_HDR {
            IMG_RECORD_HDR
        } else {
            IMG_RECORD_HDR + usize::from(u16::from_le_bytes([self.buf[1], self.buf[2]]))
        }
    }

    /// Take bytes off the front of `input` until a record is whole. How
    /// many were taken, and where that leaves the record.
    pub fn feed(&mut self, input: &[u8]) -> (usize, Fed) {
        let mut at = 0usize;
        loop {
            let need = self.need();
            if need > self.buf.len() {
                return (at, Fed::Bad);
            }
            // With the header in, `need` is the whole record's length.
            if self.len >= IMG_RECORD_HDR && self.len == need {
                return (at, Fed::Record);
            }
            let n = (need - self.len).min(input.len() - at);
            if n == 0 {
                return (at, Fed::More);
            }
            self.buf[self.len..self.len + n].copy_from_slice(&input[at..at + n]);
            self.len += n;
            at += n;
        }
    }

    /// The whole record [`Fed::Record`] reported.
    pub fn record(&self) -> (u8, &[u8]) {
        (
            self.buf[0],
            &self.buf[IMG_RECORD_HDR..self.len.max(IMG_RECORD_HDR)],
        )
    }
}

impl Default for Assembler {
    fn default() -> Self {
        Self::new()
    }
}

// ── Reading a record body ───────────────────────────────────────────────────

/// A cursor over a record body. A read past the end marks it short and
/// yields zeros, so a body is judged once, at the end ([`Body::ok`]).
pub struct Body<'a> {
    b: &'a [u8],
    at: usize,
    short: bool,
}

impl<'a> Body<'a> {
    pub const fn new(b: &'a [u8]) -> Self {
        Self {
            b,
            at: 0,
            short: false,
        }
    }

    pub fn take(&mut self, n: usize) -> &'a [u8] {
        match self.b.get(self.at..self.at.saturating_add(n)) {
            Some(s) => {
                self.at += n;
                s
            }
            None => {
                self.short = true;
                &[]
            }
        }
    }

    fn le(&mut self, n: usize) -> u64 {
        let mut v = 0u64;
        for (i, &x) in self.take(n).iter().enumerate() {
            v |= u64::from(x) << (8 * i);
        }
        v
    }

    pub fn u8(&mut self) -> u8 {
        self.le(1) as u8
    }

    pub fn u16(&mut self) -> u16 {
        self.le(2) as u16
    }

    pub fn u32(&mut self) -> u32 {
        self.le(4) as u32
    }

    pub fn u64(&mut self) -> u64 {
        self.le(8)
    }

    /// Everything not yet read.
    pub fn rest(&mut self) -> &'a [u8] {
        let r = self.b.get(self.at..).unwrap_or(&[]);
        self.at = self.b.len();
        r
    }

    /// Whether every read so far was within the body.
    pub const fn ok(&self) -> bool {
        !self.short
    }
}

// ── Records kept for other modules ──────────────────────────────────────────

/// Records the book holds.
pub const CONTROL_SLOTS: usize = 256;
/// The largest record it holds.
pub const CONTROL_BODY: usize = 96;
/// Leading bytes that name what a record replaces, at most.
pub const CONTROL_KEY_MAX: usize = 12;

#[derive(Clone, Copy)]
pub struct ControlRecord {
    /// The raft partition it came from, plus one; 0 = a free slot.
    pub part: u8,
    key_len: u8,
    len: u8,
    pub term: u64,
    pub index: u64,
    body: [u8; CONTROL_BODY],
}

impl ControlRecord {
    const EMPTY: Self = Self {
        part: 0,
        key_len: 0,
        len: 0,
        term: 0,
        index: 0,
        body: [0; CONTROL_BODY],
    };

    pub fn body(&self) -> &[u8] {
        &self.body[..usize::from(self.len)]
    }
}

/// The latest record per key, for modules fed from this one's apply that
/// keep no snapshot: once the log is trimmed, the image is the only place
/// their records are.
///
/// A record's key is its first `key_len` bytes. One the book cannot hold —
/// too long, or past [`CONTROL_SLOTS`] — is never dropped in silence:
/// `lost` stays set, and an image taken then would not be whole.
pub struct ControlBook {
    slots: [ControlRecord; CONTROL_SLOTS],
    lost: bool,
}

impl ControlBook {
    pub const fn new() -> Self {
        Self {
            slots: [ControlRecord::EMPTY; CONTROL_SLOTS],
            lost: false,
        }
    }

    /// Whether a record was refused: no image can be whole.
    pub const fn lost(&self) -> bool {
        self.lost
    }

    pub fn get(&self, i: usize) -> Option<&ControlRecord> {
        self.slots.get(i).filter(|r| r.part != 0)
    }

    /// Note a committed record, replacing the one with its key.
    pub fn note(&mut self, partition: u8, term: u64, index: u64, key_len: usize, body: &[u8]) {
        let key_len = key_len.min(body.len()).min(CONTROL_KEY_MAX);
        if body.is_empty() || body.len() > CONTROL_BODY {
            self.lost = true;
            return;
        }
        let at = self
            .slots
            .iter()
            .position(|r| {
                r.part != 0
                    && usize::from(r.key_len) == key_len
                    && r.body[..key_len] == body[..key_len]
            })
            .or_else(|| self.slots.iter().position(|r| r.part == 0));
        let Some(at) = at else {
            self.lost = true;
            return;
        };
        let r = &mut self.slots[at];
        r.part = partition + 1;
        r.key_len = key_len as u8;
        r.len = body.len() as u8;
        r.term = term;
        r.index = index;
        r.body[..body.len()].copy_from_slice(body);
    }

    /// Drop everything that came from `partition`.
    pub fn clear(&mut self, partition: u8) {
        for r in self.slots.iter_mut() {
            if r.part == partition + 1 {
                *r = ControlRecord::EMPTY;
            }
        }
    }
}

impl Default for ControlBook {
    fn default() -> Self {
        Self::new()
    }
}
