// Bounded, no_std, no-alloc NODE PRESENCE core — which of the nodes whose
// clients the log has connected are gone for good. `include!`d by
// `session_processor` and by the host test crate; it names nothing outside
// this file.
//
// A session says which node its client is connected through, and only that
// node can tell the log the connection is over. One that never comes back
// never does, so the others must: while the log has clients connected
// through another node, each node proposes a presence beat to that
// partition at a fixed period (`QOP_NODE_PRESENT`), and a node that has
// logged [`BEATS_GONE`] of its own since it last saw anything of another's
// takes that one to be gone, and ends its sessions' connections.
//
// Absence is counted in the node's own beats as they come back from the log,
// not in time: while a partition commits nothing neither node's beats apply,
// so a stalled partition, or a node cut off from it, finds nobody gone when
// it recovers. The decision needs no agreement: what ends a session is the
// DISCONNECT it leads to, which names the connection it ends and is applied
// by every node alike, the one thought gone included.

/// Partitions kept.
pub const PRESENCE_PARTITIONS: usize = 64;
/// Replica ids kept; a node past them is never taken to be gone.
pub const PRESENCE_NODES: usize = 8;
/// Beats of a node's own with nothing from another, for that other to be
/// gone.
pub const BEATS_GONE: u8 = 10;

/// What this node has seen of the others, by partition.
#[derive(Clone, Copy)]
pub struct Presence {
    /// Own beats applied since each node was last seen.
    missed: [[u8; PRESENCE_NODES]; PRESENCE_PARTITIONS],
    /// Another node beat since this one's last.
    heard: [bool; PRESENCE_PARTITIONS],
}

impl Default for Presence {
    fn default() -> Self {
        Self::new()
    }
}

impl Presence {
    pub const fn new() -> Self {
        Self {
            missed: [[0; PRESENCE_NODES]; PRESENCE_PARTITIONS],
            heard: [false; PRESENCE_PARTITIONS],
        }
    }

    /// A beat of `node`'s was applied on partition `p`; `me` is this node.
    pub fn beat(&mut self, p: usize, node: u8, me: u8) {
        self.seen(p, node);
        let (Some(row), Some(heard)) = (self.missed.get_mut(p), self.heard.get_mut(p)) else {
            return;
        };
        if node != me {
            *heard = true;
            return;
        }
        *heard = false;
        for (n, m) in row.iter_mut().enumerate() {
            if n != usize::from(me) {
                *m = m.saturating_add(1);
            }
        }
    }

    /// Something else of `node`'s was applied on partition `p`.
    pub fn seen(&mut self, p: usize, node: u8) {
        if let Some(m) = self
            .missed
            .get_mut(p)
            .and_then(|r| r.get_mut(usize::from(node)))
        {
            *m = 0;
        }
    }

    /// Whether this node owes partition `p` a beat: the log has clients
    /// connected through another node there (`others`), or through this one
    /// (`own`) and another node is counting. A node alone beats for nobody.
    pub fn owes_beat(&self, p: usize, own: bool, others: bool) -> bool {
        others || (own && self.heard.get(p).is_some_and(|h| *h))
    }

    /// Whether `node` is gone from partition `p` and this node, `me`, is the
    /// one to say so: the lowest of those still there.
    pub fn ends_for(&self, p: usize, node: u8, me: u8) -> bool {
        let Some(row) = self.missed.get(p) else {
            return false;
        };
        node != me
            && row.get(usize::from(node)).is_some_and(|m| *m >= BEATS_GONE)
            && !row
                .iter()
                .take(usize::from(me))
                .any(|m| *m < BEATS_GONE / 2)
    }
}
