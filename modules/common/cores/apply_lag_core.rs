// Bounded, no_std, no-alloc APPLY LAG core — how far apply is behind what
// this node has put in the log. `include!`d by `session_processor` and by the
// host test crate; it names nothing outside this file.
//
// Consensus keeps the last few dozen committed entries in memory for apply.
// Once apply is further behind than that, each entry is read back from the
// log one at a time, several times slower than clients can fill it: apply
// then never catches up while they go on. So the worker takes no more
// publishes once it is `LAG_MAX` entries behind, until it is back within
// `LAG_OK`.
//
// Only while apply is moving. A partition that cannot commit applies nothing,
// and waiting for it would stop the clients of every other.

/// Partitions watched.
pub const LAG_PARTITIONS: usize = 64;
/// Entries apply may be behind: what consensus keeps. The channel from it
/// takes what one step more puts in the log.
pub const LAG_MAX: u64 = 64;
/// How far behind it may still be when publishes are taken again.
pub const LAG_OK: u64 = 16;
/// How long after its last entry a partition's apply counts as moving.
pub const MOVING_MS: u64 = 250;

#[derive(Clone, Copy)]
struct Part {
    /// The last entry this node was told the index of.
    term: u64,
    index: u64,
    applied: u64,
    moved: u64,
}

pub struct ApplyLag {
    parts: [Part; LAG_PARTITIONS],
    behind: bool,
}

impl Default for ApplyLag {
    fn default() -> Self {
        Self::new()
    }
}

impl ApplyLag {
    pub const fn new() -> Self {
        Self {
            parts: [Part {
                term: 0,
                index: 0,
                applied: 0,
                moved: 0,
            }; LAG_PARTITIONS],
            behind: false,
        }
    }

    /// A proposal of this node's has `index` in `term`.
    pub fn assigned(&mut self, partition: u16, term: u64, index: u64) {
        if let Some(p) = self.parts.get_mut(usize::from(partition)) {
            if (term, index) > (p.term, p.index) {
                (p.term, p.index) = (term, index);
            }
        }
    }

    /// The entry at `index`, of `term`, was applied. A later term than the
    /// last assignment's may have discarded that one: it is not waited for.
    pub fn applied(&mut self, partition: u16, term: u64, index: u64, now: u64) {
        if let Some(p) = self.parts.get_mut(usize::from(partition)) {
            p.applied = index;
            p.moved = now;
            if term > p.term {
                (p.term, p.index) = (term, index);
            }
        }
    }

    /// Whether apply is too far behind for more publishes, and catching up.
    pub fn behind(&mut self, now: u64) -> bool {
        let most = if self.behind { LAG_OK } else { LAG_MAX };
        self.behind = self.parts.iter().any(|p| {
            p.index > p.applied.saturating_add(most) && now.wrapping_sub(p.moved) < MOVING_MS
        });
        self.behind
    }
}
