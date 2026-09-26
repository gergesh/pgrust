//! Change-capture taps for reactive queries (docs/design/reactive.md §1,
//! pgrust extension — no C counterpart).
//!
//! Writers (heapam DML, TRUNCATE, heap swaps) report which rows of which
//! relation they touched; `reactive_capture` buffers the reports per
//! transaction and queues them at commit for the reactive engine thread.
//! Everything crossing this boundary is plain data (relation OID + TIDs):
//! no tuples, no catalog access on the writer's path.
//!
//! Cost when nothing is watched: [`capture`] is one relaxed load of
//! [`CAPTURE_ACTIVE`] and a not-taken branch. `reactive_capture` raises the
//! flag while the engine watches at least one relation.

use std::sync::atomic::{AtomicBool, Ordering};

use types_core::Oid;
use types_tuple::ItemPointerData;

/// One captured row change of a relation, or a whole-relation reset.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CapturedOp {
    Insert {
        tid: ItemPointerData,
    },
    Update {
        old_tid: ItemPointerData,
        new_tid: ItemPointerData,
    },
    Delete {
        old_tid: ItemPointerData,
    },
    /// TRUNCATE or a table rewrite (ALTER TABLE rewrite, CLUSTER, VACUUM
    /// FULL, REFRESH MATERIALIZED VIEW): the relation's storage was replaced
    /// wholesale, so the engine resyncs it instead of applying row changes.
    Reset,
}

/// Raised while capture has any consumer (the engine watches a relation,
/// or the debug watch-all mode is on). Written only by `reactive_capture`.
/// Relaxed is enough: the engine publishes a newly watched relation and
/// then waits out that relation's in-flight writers through the lock
/// manager, whose locks order this store before any later writer's load.
pub static CAPTURE_ACTIVE: AtomicBool = AtomicBool::new(false);

#[inline(always)]
pub fn capture_active() -> bool {
    CAPTURE_ACTIVE.load(Ordering::Relaxed)
}

seam_core::tap!(
    // Row-change capture (reactive.md §1). Installed at boot by
    // reactive_capture::init_seams; call it through `capture`, which gates
    // on CAPTURE_ACTIVE first. Called from the writer's thread inside its
    // transaction, after the heap change is in place.
    pub fn capture_change(relid: Oid, op: CapturedOp)
);

/// Report a change to `relid`. Callers pass heap relations only (no TOAST
/// relations, no rewrite-target transient heaps).
#[inline(always)]
pub fn capture(relid: Oid, op: CapturedOp) {
    if capture_active() {
        capture_change::call_if(|f| f(relid, op));
    }
}
