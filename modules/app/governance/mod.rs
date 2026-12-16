//! Governance — tenancy, disaster recovery and audit.
//!
//! One graph module composed of three components (standards
//! `fluxor-modules.md` §8):
//!
//!   - [`tenants`]   — per-tenant quota enforcement, noisy-neighbour
//!     control and forced disconnects.
//!   - [`dr`]        — checkpoint/archive scheduling and the controlled
//!     promotion state machine.
//!   - [`audit`]     — sequence-numbered, HMAC-signed audit records.
//!
//! `tenants` and `dr` are the two largest producers of audit events. Those
//! travel through a [`seam`] ring the dispatch table drains.
//!
//! ## Dispatch table
//!
//! Producers run before the consumer so an audit event raised this step is
//! signed in the same step, not the next:
//!
//!   1. `tenants::step` — drains `records_in` and `charge_in`, runs the
//!      quota sweep, and pushes audit events into the outbox.
//!   2. `dr::step` — drains its three inputs, advances the schedule and
//!      promotion state machine, same outbox.
//!   3. Outbox drain to `audit::on_event`. Bounded by the ring capacity.
//!   4. `audit::step` — drains `audit_in` from the external producers
//!      (the session state machine, the operations surface).
//!   5. Metrics on the kernel's telemetry ring, while something reads it.
//!
//! Each component keeps its own input ports: unlike the protocol and
//! messaging composites there is no shared request bus here, so no
//! demux is needed and no component can consume another's records.
//!
//! Step effects are reported per component at their original sites; the
//! module step itself always returns 0.

#![no_std]

use core::ffi::c_void;

use abi::SyscallTable;
use fluxor_abi as abi;

use fluxor_rt::*;

use fluxor_sdk::crypto::sha256;

#[path = "../../../target/fluxor/clustor-common/ring_metrics.rs"]
pub mod ring_metrics;
#[path = "../../common/wire.rs"]
pub mod wire;

mod audit;
mod dr;
mod seam;
mod tenants;

/// Largest seam record, sized to the audit component's event buffer.
const READ_BUF: usize = 512;

/// Seam capacity. `tenants` raises at most one audit event per tenant
/// per sweep; `dr` at most two per step.
const AUDIT_RING: usize = 512;

/// Outbox the producing components write into, drained by the dispatch
/// table into the consuming components. Each ring carries the channel
/// layer's own record framing, so replacing a `push` with a
/// `channel_write_msg` lifts a component back out unchanged.
#[repr(C)]
pub struct Outbox {
    pub audit: seam::SeamRing<AUDIT_RING>,
}

#[repr(C)]
struct ModuleState {
    syscalls: *const SyscallTable,
    tenants: tenants::Tenants,
    dr: dr::Dr,
    audit: audit::Audit,

    outbox: Outbox,
    ring: ring_metrics::RingClock,

    /// Module-owned read buffer. Each record is read once here and
    /// dispatched as a borrowed payload.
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

        tenants::init(&mut s.tenants);
        dr::init(&mut s.dr);
        audit::init(&mut s.audit, sys);
        s.ring = ring_metrics::RingClock::new();

        s.audit.in_event = in_chan;
        s.tenants.in_records = dev_channel_port(sys, 0, 1);
        s.tenants.in_charge = dev_channel_port(sys, 0, 2);
        s.dr.in_wal_signal = dev_channel_port(sys, 0, 3);
        s.dr.in_snapshot_resp = dev_channel_port(sys, 0, 4);
        s.dr.in_promotion_req = dev_channel_port(sys, 0, 5);

        s.audit.out_signed = out_chan;
        s.tenants.out_quota = dev_channel_port(sys, 1, 1);
        s.tenants.out_disconnect = dev_channel_port(sys, 1, 2);
        s.dr.out_snapshot_req = dev_channel_port(sys, 1, 3);
        s.dr.out_promotion = dev_channel_port(sys, 1, 4);

        s.outbox.audit.reset();

        dev_log(sys, 3, b"[tenant] init".as_ptr(), 13);
        dev_log(sys, 3, b"[dr] init".as_ptr(), 9);
        dev_log(sys, 3, b"[audit] init".as_ptr(), 12);
        0
    }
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

        // ── 1-2: producers ───────────────────────────────────────────
        tenants::step(&mut s.tenants, sys, &mut s.outbox);
        dr::step(&mut s.dr, sys, &mut s.outbox);

        // ── 3: outbox → consumers, same step ─────────────────────────
        let mut rec = [0u8; READ_BUF];
        while let Some((_mt, len)) = s.outbox.audit.pop(&mut rec) {
            let n = (len as usize).min(rec.len());
            audit::on_event(&mut s.audit, sys, &rec[..n], now);
        }

        // ── 4-5: external producers, then metrics ────────────────────
        audit::step(&mut s.audit, sys);
        if let Some(report) = s.ring.due(sys, now, 1) {
            let (tenants, dr) = (tenants::samples(&s.tenants), dr::samples(&s.dr));
            report.run(sys, 0, ring_metrics::NODE, &tenants);
            report.run(sys, tenants.len(), ring_metrics::NODE, &dr);
            report.run(
                sys,
                tenants.len() + dr.len(),
                ring_metrics::NODE,
                &audit::samples(&s.audit),
            );
        }

        StepReturn::Continue
    }
}
