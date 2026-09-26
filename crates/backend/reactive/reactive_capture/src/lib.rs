//! Change capture for reactive queries (docs/design/reactive.md §1,
//! "Capture"; pgrust extension — no C counterpart).
//!
//! Writers report row changes of watched relations through the
//! `reactive_seams::capture_change` tap. Each backend thread buffers them
//! per transaction (subtransaction-aware, [`buffer::TxnBuffer`]); at
//! PRE_COMMIT (or PRE_PREPARE) the folded change set is appended to the
//! process-global commit queue; the engine thread's latch is set once the
//! transaction has ended (COMMIT/PREPARE/ABORT), when a commit is already
//! visible — a wake at PRE_COMMIT would find nothing applicable. The
//! engine drains the queue with [`take_queued`] and decides visibility
//! itself (a queued transaction may still abort after PRE_COMMIT, or not
//! be visible yet in the engine's snapshot — [`requeue_front`]).
//!
//! Ordering: two transactions changing the same row are serialized by the
//! row lock, which the first holds until after its commit is visible
//! (ProcArrayEndTransaction precedes lock release), so the second one
//! reaches PRE_COMMIT — and the queue — after the first. Queue order thus
//! respects the order of conflicting commits; non-conflicting ones commute.
//!
//! Engine contract when starting to watch a relation: call
//! [`set_watched_relations`] first, then wait out the relation's in-flight
//! writers (e.g. take and release a ShareLock on it — writers hold
//! RowExclusiveLock until transaction end), and only then take the
//! hydration snapshot. A writer that ran before the watch was published
//! captured nothing, so its commit must already be in that snapshot.
//!
//! Not captured: DML in parallel workers (heapam refuses it except for
//! relations created in the same transaction, which the engine cannot be
//! watching), non-heap table AMs, TOAST relations (the main relation's
//! change covers them), and the transient heaps of table rewrites (the
//! swap reports `Reset` instead).
//!
//! Debug mode: `PGRUST_REACTIVE_CAPTURE_DEBUG=1` in the server environment
//! watches every user relation (OID >= FirstNormalObjectId) and logs each
//! published transaction at LOG level ("reactive capture: ..."). Published
//! transactions are only queued while an engine latch is registered, so
//! debug mode without an engine does not grow the queue.

#![allow(non_snake_case)]

pub mod buffer;
pub mod queue;

use std::cell::{Cell, RefCell};
use std::fmt::Write as _;
use std::sync::atomic::{AtomicBool, Ordering};

use types_core::xact::{
    SubXactEvent, XactEvent, InvalidTransactionId, SUBXACT_EVENT_ABORT_SUB,
    SUBXACT_EVENT_COMMIT_SUB,
};
use types_core::{Oid, SubTransactionId, TransactionId};
use types_error::{PgResult, LOG};
use types_storage::latch::LatchHandle;
use types_tuple::{ItemPointerData, ItemPointerGetBlockNumber, ItemPointerGetOffsetNumber};

pub use buffer::TxnBuffer;
pub use queue::{CapturedTxn, CommitQueue};
pub use reactive_seams::CapturedOp;

/// Server environment knob for the debug mode (see the crate doc).
pub const DEBUG_ENV: &str = "PGRUST_REACTIVE_CAPTURE_DEBUG";

/// Log at most this many changes per published transaction in debug mode.
const DEBUG_LOG_MAX_CHANGES: usize = 16;

struct QueueState {
    queue: CommitQueue,
    engine_latch: Option<LatchHandle>,
}

pgsync::process_global! {
    /// Relations the engine watches, sorted.
    static WATCHED: pgsync::RwLock<Vec<Oid>> = pgsync::RwLock::new(Vec::new());
    static QUEUE: pgsync::Mutex<QueueState> = pgsync::Mutex::new(QueueState {
        queue: CommitQueue::new(),
        engine_latch: None,
    });
}

/// Debug mode: watch every user relation, log published transactions.
/// Process-constant (set once in `init_seams`, before any backend exists).
static DEBUG_MODE: AtomicBool = AtomicBool::new(false);

thread_local! {
    // ONE block (TLS census): this backend's capture buffer, its
    // once-per-thread xact/subxact callback latch, and whether this
    // transaction queued changes the engine has not been woken for yet.
    // Transaction-owned, empty whenever no transaction is open; it rides the
    // TransactionState envelope refusal (a transaction never changes threads).
    static BUFFER: RefCell<TxnBuffer> = RefCell::new(TxnBuffer::default());
    static HOOKS_REGISTERED: Cell<bool> = const { Cell::new(false) };
    static WAKE_AT_END: Cell<bool> = const { Cell::new(false) };
}

pub fn init_seams() {
    reactive_seams::capture_change::install(capture_change);
    // Process-constant debug knob, read once at boot.
    if std::env::var_os(DEBUG_ENV).is_some_and(|v| v == "1") {
        DEBUG_MODE.store(true, Ordering::Relaxed);
        reactive_seams::CAPTURE_ACTIVE.store(true, Ordering::Relaxed);
    }
}

// ---------------------------------------------------------------------------
// Engine-facing API
// ---------------------------------------------------------------------------

/// Replace the watched set (engine thread). An empty set turns capture off
/// (unless debug mode is on). See the crate doc for the handshake the
/// engine must follow before hydrating a newly watched relation.
pub fn set_watched_relations(relids: &[Oid]) {
    let mut sorted = relids.to_vec();
    sorted.sort_unstable();
    sorted.dedup();
    let active = !sorted.is_empty() || DEBUG_MODE.load(Ordering::Relaxed);
    *WATCHED.write().unwrap_or_else(|e| e.into_inner()) = sorted;
    reactive_seams::CAPTURE_ACTIVE.store(active, Ordering::Relaxed);
}

/// Register the latch to set whenever a transaction is queued (engine
/// thread, at startup). Transactions are only queued while one is set.
pub fn set_engine_latch(handle: LatchHandle) {
    pgsync::lock(&QUEUE).engine_latch = Some(handle);
}

/// Engine shutdown: stop watching, forget the latch, drop the queue.
pub fn detach_engine() {
    set_watched_relations(&[]);
    let mut q = pgsync::lock(&QUEUE);
    q.engine_latch = None;
    q.queue.clear();
}

/// Drain the queue, in seq (PRE_COMMIT) order.
pub fn take_queued() -> Vec<CapturedTxn> {
    pgsync::lock(&QUEUE).queue.take()
}

/// Return transactions from an earlier [`take_queued`] that the engine
/// cannot apply yet (not visible in its snapshot) to the queue's front.
pub fn requeue_front(txns: Vec<CapturedTxn>) {
    if txns.is_empty() {
        return;
    }
    pgsync::lock(&QUEUE).queue.requeue_front(txns);
}

// ---------------------------------------------------------------------------
// Writer side
// ---------------------------------------------------------------------------

fn is_watched(relid: Oid) -> bool {
    if DEBUG_MODE.load(Ordering::Relaxed) {
        return relid >= types_core::catalog::FirstNormalObjectId;
    }
    WATCHED
        .read()
        .unwrap_or_else(|e| e.into_inner())
        .binary_search(&relid)
        .is_ok()
}

/// The `capture_change` tap: runs on the writer's thread, inside its
/// transaction, only while `CAPTURE_ACTIVE` is raised.
fn capture_change(relid: Oid, op: CapturedOp) {
    if !is_watched(relid) {
        return;
    }
    // Every heap change assigns the top-level xid first.
    let xid = xact::GetTopTransactionIdIfAny();
    if xid == InvalidTransactionId {
        return;
    }
    ensure_hooks();
    let subid = xact::GetCurrentSubTransactionId();
    BUFFER.with(|b| b.borrow_mut().push(xid, subid, relid, op));
}

// Register the xact + subxact callbacks once per backend thread (callbacks
// live in the thread's xact state; the pgrc2 ensure_session_hooks
// precedent). Called on this thread's first capture, mid-transaction:
// registration takes effect immediately, so the current transaction's end
// events are delivered.
fn ensure_hooks() {
    HOOKS_REGISTERED.with(|c| {
        if !c.get() {
            xact::RegisterXactCallback(xact_callback, datum::Datum::null());
            xact::RegisterSubXactCallback(subxact_callback, datum::Datum::null());
            c.set(true);
        }
    });
}

// Queue at PRE_COMMIT (that is what orders the queue), but wake the engine
// only once the transaction has ended: at PRE_COMMIT the commit is not yet
// visible, so an engine woken then finds nothing it can apply and goes back
// to sleep until its next timed tick. COMMIT runs after
// ProcArrayEndTransaction, so the wake there always finds it visible.
fn xact_callback(event: XactEvent, _arg: datum::Datum) -> PgResult<()> {
    match event {
        XactEvent::XACT_EVENT_PRE_COMMIT | XactEvent::XACT_EVENT_PRE_PREPARE => publish(),
        // Normally the buffer is empty by now; this publishes changes made
        // after our PRE_* callback ran (a later-registered callback's DML).
        XactEvent::XACT_EVENT_COMMIT | XactEvent::XACT_EVENT_PREPARE => {
            publish();
            wake_engine_at_end();
        }
        // An abort after PRE_COMMIT queued: wake the engine so it drops the
        // transaction promptly.
        XactEvent::XACT_EVENT_ABORT => {
            BUFFER.with(|b| b.borrow_mut().clear());
            wake_engine_at_end();
        }
        // Every event in a parallel worker (see the crate doc).
        XactEvent::XACT_EVENT_PARALLEL_PRE_COMMIT
        | XactEvent::XACT_EVENT_PARALLEL_COMMIT
        | XactEvent::XACT_EVENT_PARALLEL_ABORT => {
            BUFFER.with(|b| b.borrow_mut().clear());
        }
    }
    Ok(())
}

fn wake_engine_at_end() {
    if WAKE_AT_END.replace(false) {
        if let Some(latch) = pgsync::lock(&QUEUE).engine_latch {
            latch::SetLatch(latch);
        }
    }
}

fn subxact_callback(
    event: SubXactEvent,
    my_subid: SubTransactionId,
    parent_subid: SubTransactionId,
    _arg: datum::Datum,
) -> PgResult<()> {
    match event {
        SUBXACT_EVENT_ABORT_SUB => BUFFER.with(|b| b.borrow_mut().abort_sub(my_subid)),
        SUBXACT_EVENT_COMMIT_SUB => {
            BUFFER.with(|b| b.borrow_mut().commit_sub(my_subid, parent_subid))
        }
        _ => {}
    }
    Ok(())
}

/// Move this backend's buffered changes to the commit queue; the engine is
/// woken when the transaction ends ([`wake_engine_at_end`]). A prepared
/// transaction is queued at PREPARE: the engine sees it once COMMIT PREPARED
/// makes it visible, or drops it when it aborts.
fn publish() {
    let (xid, changes) = BUFFER.with(|b| {
        let mut b = b.borrow_mut();
        if b.is_empty() {
            (InvalidTransactionId, Vec::new())
        } else {
            b.take()
        }
    });
    if changes.is_empty() {
        return;
    }
    let debug = DEBUG_MODE.load(Ordering::Relaxed);
    let logged = debug.then(|| changes.clone());
    let seq = {
        let mut q = pgsync::lock(&QUEUE);
        q.engine_latch.is_some().then(|| q.queue.push(xid, changes))
    };
    if seq.is_some() {
        WAKE_AT_END.set(true);
    }
    if let Some(changes) = logged {
        let _ = elog::elog(LOG, describe_txn(xid, seq, &changes));
    }
}

fn fmt_tid(out: &mut String, tid: &ItemPointerData) {
    let _ = write!(
        out,
        "({},{})",
        ItemPointerGetBlockNumber(tid),
        ItemPointerGetOffsetNumber(tid)
    );
}

/// One-line rendering of a published transaction for the debug log.
pub fn describe_txn(xid: TransactionId, seq: Option<u64>, changes: &[(Oid, CapturedOp)]) -> String {
    let mut s = format!("reactive capture: xid {xid}");
    match seq {
        Some(seq) => {
            let _ = write!(s, " seq {seq}");
        }
        None => s.push_str(" (no engine, not queued)"),
    }
    let _ = write!(s, ", {} change(s):", changes.len());
    for (relid, op) in changes.iter().take(DEBUG_LOG_MAX_CHANGES) {
        let _ = write!(s, " {relid}:");
        match op {
            CapturedOp::Insert { tid } => {
                s.push_str("insert");
                fmt_tid(&mut s, tid);
            }
            CapturedOp::Update { old_tid, new_tid } => {
                s.push_str("update");
                fmt_tid(&mut s, old_tid);
                s.push_str("->");
                fmt_tid(&mut s, new_tid);
            }
            CapturedOp::Delete { old_tid } => {
                s.push_str("delete");
                fmt_tid(&mut s, old_tid);
            }
            CapturedOp::Reset => s.push_str("reset"),
        }
    }
    if changes.len() > DEBUG_LOG_MAX_CHANGES {
        let _ = write!(s, " ... ({} more)", changes.len() - DEBUG_LOG_MAX_CHANGES);
    }
    s
}

#[cfg(test)]
mod tests;
