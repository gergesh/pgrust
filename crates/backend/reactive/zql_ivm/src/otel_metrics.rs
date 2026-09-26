//! IVM metric hooks — the Rust analog of the per-change advance histogram the
//! TS `PipelineDriver` maintains (`pipeline-driver.ts` `#advanceTime`) and its
//! conflict-row counter.
//!
//! Upstream recorded these into OpenTelemetry instruments on the global `zero`
//! meter (`zero.sync.ivm.advance-time`, `zero.sync.ivm.conflict-rows-deleted`).
//! pgrust does not link OpenTelemetry, so the hooks are no-ops that keep the
//! upstream signatures; a host that wants the numbers can wire them to its own
//! instrumentation here.

/// Record the PROCESS time of one change during an advance, tagged by `table`
/// — TS `#advanceTime.recordMs(elapsed, {table})` with `elapsed =
/// timer.totalElapsed() - start` (pipeline-driver.ts:1034-1038): a delta of the
/// view-syncer's TimeSliceTimer (yields excluded), which the engine reads
/// through the advance gate's clock — not wall-clock.
pub fn record_ivm_advance(_table: &str, elapsed_ms: f64) {
    *LAST_IVM_ADVANCE_MS.lock().unwrap() = Some(elapsed_ms);
}

/// TEST SEAM (rust-only): the last value handed to [`record_ivm_advance`], so
/// an integration test can pin WHAT the engine records. Not part of the
/// production contract.
#[doc(hidden)]
pub static LAST_IVM_ADVANCE_MS: std::sync::Mutex<Option<f64>> = std::sync::Mutex::new(None);

/// Record a row removed because a different-PK unique conflict was displaced by
/// an added/edited row — TS `#conflictRowsDeleted.add(1)` (pipeline-driver.ts,
/// counted only when the change has a `nextValue`).
pub fn record_conflict_row_deleted() {}
