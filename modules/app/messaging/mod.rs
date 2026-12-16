//! Messaging — dedup, offline queues and retained messages.
//!
//! One graph module composed of three components (standards
//! `fluxor-modules.md` §8):
//!
//!   - [`dedup`]    — sharded exactly-once dedup with expiry and a
//!     WAL-compaction retention floor.
//!   - [`offline`]  — per-session FIFO holding delivery envelopes while a
//!     subscriber is disconnected, replayed in sequence order on
//!     reconnect.
//!   - [`retained`] — MQTT retained-message store, wildcard-matched on
//!     SUBSCRIBE.
//!
//! Every entry names the raft partition that carried it, which is how that
//! partition's snapshots find it.
//!
//! The components share no state and exchange no messages: each serves a
//! request/response pair on behalf of the session state machine. What
//! they share is the request bus — `op_in` carries all five operation
//! types multiplexed by `msg_type`, and `result_out` carries all three
//! reply types back.
//!
//! A node running an anchor-preserved handoff pair
//! (docs/architecture/session_continuity.md) has two session workers
//! sharing this module, so there is a bus per worker: `op_in2` /
//! `result_out2` for worker 1. A reply always goes back on the port of
//! the bus that carried the request, which is what keeps the two
//! workers from both acting on one answer. Both are unwired on a
//! one-worker node.
//!
//! ## Dispatch table
//!
//! One drain of each worker bus per step, at most [`OP_BUDGET`] records
//! from each, demuxed by frame type. The per-component budgets below
//! are shared across the two buses, so the module's per-step work is
//! bounded whatever the worker split is. Per-component budgets below are the components' own
//! declared per-step bounds; a record whose budget is exhausted is left
//! on the ring for the next step, and the drain stops so ordering within
//! a type is preserved.
//!
//!   1. MSG_SNAP_MARK          → all three. An image of a raft partition
//!      going in drops what came from it, and MSG_SNAP_RECORD puts back
//!      what the image holds (a retained message comes as an ordinary
//!      MSG_RETAINED_WRITE). A capture's mark starts an export: every
//!      entry of the partition as MSG_SNAP_RECORD on the bus the mark came
//!      on, which is not read again until MSG_SNAP_END has gone.
//!   2. MSG_DEDUP_CHECK        → `dedup::on_check`      (≤16/step,
//!      shared with MSG_DEDUP_FORGET → `dedup::on_forget`)
//!   3. MSG_OFFLINE_ENQUEUE    → `offline::on_enqueue`  (≤8/step)
//!   4. MSG_OFFLINE_RECONNECT  → `offline::on_reconnect`(≤4/step)
//!   5. MSG_RETAINED_WRITE     → `retained::on_write`   (≤8/step)
//!   6. MSG_RETAINED_READ      → `retained::on_read`    (≤8/step)
//!   7. `dedup::step`   — periodic expiry sweep.
//!   8. `offline::step` — periodic expiry sweep + retention floor.
//!      `retained` has no periodic work.
//!   9. Metrics on the kernel's telemetry ring, while something reads it.
//!
//! Any other frame type on the bus is ignored — `op_in` is a shared bus
//! and carries traffic addressed to other consumers.
//!
//! Every answer is one a worker waits on and never asks for twice — a
//! dedup verdict resolves a committed publish's stash, a retained read or
//! an offline drain carries deliveries — so none is dropped on a full
//! result edge. What is left of it is held for its bus (`hold`). Verdicts
//! queue, in order, and the bus goes on being read meanwhile: pausing it
//! would back up the op edge the worker files its dedup checks on. A
//! retained read or offline drain answers at most the credit its request
//! carries — room the worker reserved — and ends with a marker saying
//! where it stopped (MSG_RETAINED_READ_END, MSG_OFFLINE_DRAINED); one the
//! edge cuts short is kept as where it stopped, and that bus — like one
//! whose verdict queue is full — is not read again until it has gone.
//!
//! Step effects are reported per component at their original sites; the
//! module step itself always returns 0.

#![no_std]

use core::ffi::c_void;

use abi::SyscallTable;
use fluxor_abi as abi;

use fluxor_rt::*;

#[path = "../../../target/fluxor/clustor-common/ring_metrics.rs"]
pub mod ring_metrics;
#[path = "../../common/wire.rs"]
pub mod wire;

mod dedup;
pub mod offline;
mod retained;

/// What a bus still owes when its result edge had no room for an answer.
#[path = "../../common/cores/messaging_hold_core.rs"]
pub mod hold;

/// The snapshot image's record kinds.
#[path = "../../common/cores/snapshot_image_core.rs"]
pub mod image;

/// Placement: shared with `session_processor` and `topic_engine` so all
/// three resolve a shard to the same owner.
#[path = "../../common/cores/edge_routing_core.rs"]
pub mod edge;

/// Records drained from `op_in` per step. Sized to the sum of the
/// component budgets (16 + 8 + 4 + 8 + 8) so a step can satisfy every
/// component at its bound without one type starving another.
const OP_BUDGET: u8 = 44;

/// Largest record the bus carries: the largest delivery envelope, as a
/// snapshot record holds it. A retained write is smaller.
const READ_BUF: usize = 2 + offline::IMAGE_HDR + offline::MAX_ENVELOPE;
const _: () = assert!(READ_BUF > 24 + 256 + 1024 && READ_BUF >= 6 + offline::MAX_ENVELOPE);

/// What a capture's export still has to send.
#[derive(Clone, Copy)]
struct Export {
    /// The partition, plus one; 0 when no export is under way.
    part: u8,
    /// The bus its mark came on, which its records go back on.
    bus: usize,
    stage: Stage,
    at: usize,
    after: u64,
    /// A record in `export_buf` the edge had no room for.
    held: usize,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stage {
    Retained,
    Dedup,
    Offline,
    End,
}

impl Export {
    const NONE: Self = Self {
        part: 0,
        bus: 0,
        stage: Stage::Retained,
        at: 0,
        after: 0,
        held: 0,
    };
}

#[repr(C)]
struct ModuleState {
    syscalls: *const SyscallTable,
    in_op: i32,
    /// Session worker 1's op bus and its replies (`op_in2` /
    /// `result_out2`). A reply goes back to the worker that asked, so
    /// two workers sharing this module never both act on one. Unwired
    /// on a one-worker node.
    in_op2: i32,
    out_result: i32,
    out_result2: i32,
    ring: ring_metrics::RingClock,

    dedup: dedup::Dedup,
    offline: offline::Offline,
    retained: retained::Retained,
    /// Per bus (worker 0's, worker 1's), the answer its result edge had
    /// no room for: written on before the bus is read again.
    holds: [hold::BusHold; 2],

    export: Export,
    export_buf: [u8; READ_BUF],

    /// Placement, learned over the op bus from `session_processor`.
    view: edge::EdgeMap,
    /// Retained entries dropped because their shard was reassigned.
    retained_released: u32,
    /// Queued deliveries dropped with a released session slot.
    offline_released: u32,

    /// Module-owned read buffer. Each record is read once here and
    /// dispatched as a borrowed payload; components own only their own
    /// output scratch.
    buf: [u8; READ_BUF],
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
    // SAFETY: per the module ABI (`fluxor_abi`),
    // the kernel passes a valid, exclusively-borrowed `state` of at least
    // `MODULE_STATE_BYTES` bytes, and a `syscalls` table whose function
    // pointers reach live kernel routines. The dereferences and syscall
    // invocations below rely on those guarantees.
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
        // Declared last in the manifest: in[1] / out[2].
        s.in_op2 = dev_channel_port(sys, 0, 1);
        s.out_result = out_chan;
        s.out_result2 = dev_channel_port(sys, 1, 1);
        s.ring = ring_metrics::RingClock::new();

        dedup::init(&mut s.dedup);
        offline::init(&mut s.offline);
        retained::init(&mut s.retained);
        // Single PRG, epoch 0, until placement arrives: a module that
        // has heard none owns everything, which is the single-node
        // behaviour and releases nothing.
        s.view = edge::EdgeMap::new(0, 0);
        s.retained_released = 0;
        s.offline_released = 0;
        s.holds = [hold::BusHold::new(); 2];
        s.export = Export::NONE;

        // All three components reply on out[0]; the consumer demuxes by
        // frame type exactly as it did across the three separate edges.
        s.dedup.out_result = out_chan;
        s.offline.out_drain = out_chan;
        s.retained.out_read = out_chan;

        dev_log(sys, 3, b"[dedup] init".as_ptr(), 12);
        dev_log(sys, 3, b"[ofl] init".as_ptr(), 10);
        dev_log(sys, 3, b"[ret] init".as_ptr(), 10);
        0
    }
}

/// A bus's result edge, as the hold writes on what it owes.
struct BusOut<'a> {
    sys: &'a SyscallTable,
    out: i32,
    dedup: &'a dedup::Dedup,
    offline: &'a mut offline::Offline,
    retained: &'a mut retained::Retained,
}

impl hold::Replies for BusOut<'_> {
    fn verdict(&mut self, v: &[u8; hold::VERDICT_LEN]) -> bool {
        // SAFETY: `sys` is the kernel's live syscall table for the step.
        unsafe { dedup::write_verdict(self.dedup, self.sys, v) }
    }

    fn drain(&mut self, session: u32, left: &mut u16) -> Option<u32> {
        // SAFETY: as above.
        unsafe { offline::drain(self.offline, self.sys, session, left) }
    }

    fn read(&mut self, c: &mut hold::ReadCursor) -> Option<u32> {
        // SAFETY: as above.
        unsafe { retained::read_from(self.retained, self.sys, c) }
    }

    fn marker(&mut self, m: &hold::Marker) -> bool {
        let (mt, a, b) = match *m {
            hold::Marker::Drained { session, remaining } => {
                (wire::MSG_OFFLINE_DRAINED, session, remaining)
            }
            hold::Marker::ReadEnd { session, next } => (wire::MSG_RETAINED_READ_END, session, next),
        };
        if self.out < 0 {
            return true;
        }
        let mut p = [0u8; 8];
        p[..4].copy_from_slice(&a.to_le_bytes());
        p[4..].copy_from_slice(&b.to_le_bytes());
        // SAFETY: as above.
        unsafe {
            let poll = (self.sys.channel_poll)(self.out, 0x02);
            poll > 0
                && (poll as u32 & 0x02) != 0
                && wire::channel_write_msg(self.sys, self.out, mt, &p) > 0
        }
    }
}

/// Send on what the export under way still owes, as far as `out` takes it.
/// `true` once its end has gone, or with none under way.
///
/// # Safety
/// `sys` must point at a live kernel syscall table.
unsafe fn export(s: &mut ModuleState, sys: &SyscallTable, out: i32, now: u64) -> bool {
    let x = &mut s.export;
    while x.part != 0 {
        if x.held == 0 {
            let (kind, body) = match s.export_buf.split_first_mut() {
                Some(v) => v,
                None => return true,
            };
            let n = match x.stage {
                Stage::Retained => {
                    *kind = image::IMG_RETAINED;
                    retained::image_next(&s.retained, x.part, &mut x.at, body)
                }
                Stage::Dedup => {
                    *kind = image::IMG_DEDUP;
                    dedup::image_next(&s.dedup, x.part, &mut x.at, now).map(|r| {
                        for (d, b) in body.iter_mut().zip(&r) {
                            *d = *b;
                        }
                        r.len()
                    })
                }
                Stage::Offline => {
                    *kind = image::IMG_OFFLINE;
                    offline::image_next(&s.offline, x.part, &mut x.after, now, body)
                }
                Stage::End => None,
            };
            match (n, x.stage) {
                (Some(n), _) => x.held = 1 + n,
                (None, Stage::Retained) => {
                    x.stage = Stage::Dedup;
                    x.at = 0;
                    continue;
                }
                (None, Stage::Dedup) => {
                    x.stage = Stage::Offline;
                    continue;
                }
                (None, Stage::Offline) => {
                    x.stage = Stage::End;
                    continue;
                }
                (None, Stage::End) => {
                    let end = [x.part - 1];
                    // SAFETY: caller guarantees `sys` is live.
                    if unsafe { wire::channel_write_msg(sys, out, wire::MSG_SNAP_END, &end) } <= 0 {
                        return false;
                    }
                    *x = Export::NONE;
                    return true;
                }
            }
        }
        let rec = s.export_buf.get(..x.held).unwrap_or(&[]);
        // SAFETY: as above.
        if unsafe { wire::channel_write_msg(sys, out, wire::MSG_SNAP_RECORD, rec) } <= 0 {
            return false;
        }
        x.held = 0;
    }
    true
}

/// PIC module ABI entry: run one scheduler step against this instance.
///
/// # Safety
/// `state` is the kernel-owned buffer a prior `module_new` initialised, and is
/// exclusively borrowed for the duration of the call.
#[no_mangle]
#[link_section = ".text.module_step"]
pub unsafe extern "C" fn module_step(state: *mut u8) -> StepReturn {
    // SAFETY: per the module ABI (`fluxor_abi`),
    // the kernel passes a valid, exclusively-borrowed `state` of at least
    // `MODULE_STATE_BYTES` bytes, and a `syscalls` table whose function
    // pointers reach live kernel routines. The dereferences and syscall
    // invocations below rely on those guarantees.
    unsafe {
        let s = &mut *(state as *mut ModuleState);
        let sys = &*s.syscalls;
        let now = dev_millis(sys);

        // ── 1-6: one drain, demuxed to the owning component ──────────
        let mut checks = 0u8;
        let mut enqueues = 0u8;
        let mut reconnects = 0u8;
        let mut writes = 0u8;
        let mut reads = 0u8;
        let mut worked = 0u32;

        // One drain per worker bus. A component answers on the result
        // port of the bus the request came in on, so two workers
        // sharing this module never both act on one reply.
        //
        // The per-type budgets are declared once and spent across both
        // buses, which bounds the module's step rather than each
        // worker's. Worker 0's bus is drained first and can therefore
        // spend the step's budget before worker 1's is polled; the
        // budgets refill every step, so this is an ordering preference
        // under saturation, not starvation. It also matches the shape
        // of a handoff pair, where the busy worker and the standby
        // trade places rather than run hot together.
        for (bus, (in_chan, out_chan)) in [(s.in_op, s.out_result), (s.in_op2, s.out_result2)]
            .into_iter()
            .enumerate()
        {
            if in_chan < 0 || out_chan < 0 {
                continue;
            }
            s.dedup.out_result = out_chan;
            s.offline.out_drain = out_chan;
            s.retained.out_read = out_chan;
            // What the bus still owes goes first: verdicts in order, then
            // a read or drain cut short. The bus is read only while no
            // read or drain is owed and a verdict has room to wait.
            let mut out = BusOut {
                sys,
                out: out_chan,
                dedup: &s.dedup,
                offline: &mut s.offline,
                retained: &mut s.retained,
            };
            if !s.holds[bus].resume(&mut out) {
                continue;
            }
            if s.export.part != 0 && s.export.bus == bus && !export(s, sys, out_chan, now) {
                continue;
            }
            for _ in 0..OP_BUDGET {
                // Every budget decision precedes consumption. A record's
                // type is not known until it is read, so once ANY
                // per-type budget is spent this step, the drain stops
                // rather than take a record it might not be able to
                // handle. Losing a MSG_DEDUP_CHECK this way would leave a
                // committed publish's stash unresolved indefinitely.
                if !s.holds[bus].can_read()
                    || checks >= dedup::CHECK_BUDGET
                    || enqueues >= offline::ENQUEUE_BUDGET
                    || reconnects >= offline::RECONNECT_BUDGET
                    || writes >= retained::WRITE_BUDGET
                    || reads >= retained::READ_BUDGET
                {
                    break;
                }
                let poll = (sys.channel_poll)(in_chan, 0x01);
                if poll <= 0 || (poll as u32 & 0x01) == 0 {
                    break;
                }
                let (mt, plen) = wire::channel_read_msg(sys, in_chan, &mut s.buf);
                let plen = plen as usize;
                if plen > s.buf.len() {
                    continue;
                }

                worked += 1;
                let mut owed = hold::Owed::None;
                match mt {
                    wire::MSG_SNAP_MARK if plen >= 2 => {
                        let part = s.buf[0].wrapping_add(1);
                        match s.buf[1] {
                            wire::SNAP_MARK_BEGIN => {
                                dedup::image_begin(&mut s.dedup, part);
                                retained::image_begin(&mut s.retained, part);
                                s.offline_released = s
                                    .offline_released
                                    .wrapping_add(offline::image_begin(&mut s.offline, part));
                            }
                            wire::SNAP_MARK_EXPORT => {
                                s.export = Export {
                                    part,
                                    bus,
                                    ..Export::NONE
                                };
                                if !export(s, sys, out_chan, now) {
                                    break;
                                }
                            }
                            _ => {}
                        }
                    }
                    // `[kind][partition + 1][body]`.
                    wire::MSG_SNAP_RECORD if plen >= 2 => {
                        writes += 1;
                        let (part, body) = (s.buf[1], &s.buf[2..plen]);
                        match s.buf[0] {
                            image::IMG_DEDUP => {
                                dedup::image_restore(&mut s.dedup, part, body, now);
                            }
                            image::IMG_OFFLINE => {
                                offline::image_restore(&mut s.offline, body, now);
                            }
                            _ => {}
                        }
                    }
                    wire::MSG_DEDUP_CHECK => {
                        checks += 1;
                        if let Some(v) = dedup::on_check(&mut s.dedup, &s.buf[..plen], now) {
                            let mut out = BusOut {
                                sys,
                                out: out_chan,
                                dedup: &s.dedup,
                                offline: &mut s.offline,
                                retained: &mut s.retained,
                            };
                            s.holds[bus].verdict(&mut out, &v);
                        }
                    }
                    wire::MSG_DEDUP_PHASE => {
                        dedup::on_phase(&mut s.dedup, &s.buf[..plen]);
                    }
                    // A whole-table walk: charged to the check budget so
                    // a burst of fresh sessions stays within the step's
                    // bound.
                    wire::MSG_DEDUP_FORGET => {
                        checks += 1;
                        dedup::on_forget(&mut s.dedup, &s.buf[..plen]);
                    }
                    wire::MSG_OFFLINE_ENQUEUE => {
                        enqueues += 1;
                        offline::on_enqueue(&mut s.offline, &s.buf[..plen], now);
                    }
                    wire::MSG_OFFLINE_RECONNECT => {
                        reconnects += 1;
                        owed = offline::on_reconnect(&s.buf[..plen]);
                    }
                    wire::MSG_RETAINED_WRITE => {
                        writes += 1;
                        if retained::on_write(&mut s.retained, &s.buf[..plen], now) {
                            let note = b"[ret] message not retained (retained_refused)";
                            dev_log(sys, 2, note.as_ptr(), note.len());
                        }
                    }
                    wire::MSG_RETAINED_READ => {
                        reads += 1;
                        owed = retained::on_read(&mut s.retained, &s.buf[..plen]);
                    }
                    // Placement, forwarded verbatim by `session_processor`
                    // over this same op bus because this module has no
                    // control-plane port of its own. Parsed with the
                    // shared core, so there is one wire format and one
                    // shard->owner derivation across every module that
                    // reads placement.
                    wire::MSG_PLACEMENT_UPDATE => {
                        if edge::apply_placement_update(&mut s.view.view, &s.buf[..plen])
                            == edge::PlacementUpdate::Applied
                        {
                            let view = &s.view;
                            // `is_local`, not `owns_shard`: a fenced
                            // shard is still ours and must keep its
                            // state, because an aborted migration lifts
                            // the fence and leaves ownership unmoved.
                            s.retained_released = s.retained_released.wrapping_add(
                                retained::release_foreign(&mut s.retained, |sh| view.is_local(sh)),
                            );
                        }
                    }
                    wire::MSG_OFFLINE_RELEASE => {
                        if plen >= 4 {
                            let slot = u32::from_le_bytes([s.buf[0], s.buf[1], s.buf[2], s.buf[3]]);
                            s.offline_released = s
                                .offline_released
                                .wrapping_add(offline::release_slot(&mut s.offline, slot));
                        }
                    }
                    // Shared bus: traffic addressed to other consumers.
                    _ => {}
                }
                if owed != hold::Owed::None {
                    let mut out = BusOut {
                        sys,
                        out: out_chan,
                        dedup: &s.dedup,
                        offline: &mut s.offline,
                        retained: &mut s.retained,
                    };
                    s.holds[bus].start(&mut out, owed);
                }
            }
        }
        // Leave the reply ports on worker 0 rather than on whichever
        // bus drained last. The sweeps below emit nothing, so this
        // costs nothing today and keeps a future emitter outside the
        // loop from inheriting an arbitrary worker's port.
        s.dedup.out_result = s.out_result;
        s.offline.out_drain = s.out_result;
        s.retained.out_read = s.out_result;

        // ── 7-8: periodic sweeps ─────────────────────────────────────
        dedup::step(&mut s.dedup, now);
        offline::step(&mut s.offline, now);

        // ── 9: component-tagged telemetry, one frame per component ───
        if let Some(report) = s.ring.due(sys, now, 1) {
            report.run(sys, 0, ring_metrics::NODE, &dedup::samples(&s.dedup));
            report.run(
                sys,
                dedup::METRICS,
                ring_metrics::NODE,
                &offline::samples(&s.offline),
            );
            report.run(
                sys,
                dedup::METRICS + offline::METRICS,
                ring_metrics::NODE,
                &retained::samples(&s.retained),
            );
        }

        // Returning Burst re-runs the domain's exec rotation within the same
        // tick, so a reply reaches the session state machine in this tick
        // rather than the next. Burst only when a record was consumed, so idle
        // ticks are unchanged.
        if worked > 0 {
            StepReturn::Burst
        } else {
            StepReturn::Continue
        }
    }
}
