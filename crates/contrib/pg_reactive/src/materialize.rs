//! Captured transactions → engine `SourceChange`s.
//!
//! Capture hands over TIDs only (reactive_capture, already folded per
//! transaction: one op per row, first-appearance order). The rows are read
//! here with `SnapshotAny`: the old version of an update/delete is dead in
//! CURR but still on the page, because the engine's registered PREV snapshot
//! holds the xmin horizon at or below the deleter's xid.

use std::collections::HashMap;
use std::rc::Rc;
use std::sync::Arc;

use reactive_capture::{CapturedOp, CapturedTxn};
use rustc_hash::FxHashMap;
use types_core::Oid;
use types_error::{PgError, PgResult};
use types_snapshot::SnapshotData;
use types_storage::lock::AccessShareLock;
use types_tuple::{ItemPointerData, ItemPointerGetBlockNumber, ItemPointerGetOffsetNumber};
use zql_ivm::ivm::data::{Row, RowMap};
use zql_ivm::ivm::source::SourceChange;

use crate::catalog::TableMeta;
use crate::values::datum_to_value;

/// Read one tuple version by TID and convert it to a row of `meta`.
fn fetch_row(
    mcx: mcx::Mcx<'_>,
    rel: &types_rel::RelationData<'_>,
    meta: &TableMeta,
    tid: ItemPointerData,
) -> PgResult<Row> {
    let any = SnapshotData::sentinel(mcx, types_snapshot::SNAPSHOT_ANY);
    let res = heapam::heap_fetch(rel, &any, tid, false)?;
    let Some(tuple) = res.tuple().filter(|_| res.found) else {
        return Err(Box::new(PgError::error(format!(
            "pg_reactive: tuple ({},{}) of \"{}\" is gone",
            ItemPointerGetBlockNumber(&tid),
            ItemPointerGetOffsetNumber(&tid),
            meta.name
        ))));
    };
    let tupdesc = rel.descr();
    let mut map: RowMap = FxHashMap::with_capacity_and_hasher(meta.columns.len(), Default::default());
    for col in &meta.columns {
        let mut isnull = false;
        // SAFETY: the tuple lives on the page pinned by `res`, formed against
        // this relation's descriptor.
        let d = unsafe { types_tuple::heap_getattr(&tuple, col.attnum as i32, tupdesc, &mut isnull) };
        map.insert(col.name.clone(), datum_to_value(mcx, d, isnull, col.typoid)?);
    }
    drop(tuple);
    if let Some(pin) = res.pin {
        pin.release();
    }
    Ok(Arc::new(map))
}

fn same_key(meta: &TableMeta, a: &Row, b: &Row) -> bool {
    meta.primary_key.iter().all(|k| a.get(k.as_str()) == b.get(k.as_str()))
}

fn same_row(a: &Row, b: &Row) -> bool {
    // Value::Json compares by pointer identity; compare JSON text instead.
    a.len() == b.len()
        && a.iter().all(|(k, v)| match (v, b.get(k)) {
            (zql_ivm::ivm::data::Value::Json(x), Some(zql_ivm::ivm::data::Value::Json(y))) => x == y,
            (v, Some(w)) => v == w,
            (_, None) => false,
        })
}

/// What the batch did to one table, in pushable order.
#[derive(Default)]
struct TableChanges {
    removes: Vec<SourceChange>,
    edits: Vec<SourceChange>,
    adds: Vec<SourceChange>,
}

/// Materialize `batch` (commit order) for the tables in `tables` (relid →
/// meta); other relations are skipped. Within a transaction, a table's
/// removes are pushed before its edits and adds so a key freed and reused in
/// the same transaction never collides in the source.
pub(crate) fn materialize(
    batch: &[CapturedTxn],
    tables: &HashMap<Oid, Rc<TableMeta>>,
) -> PgResult<Vec<(String, SourceChange)>> {
    let ctx = mcx::MemoryContext::new("pg_reactive materialize");
    let mcx = ctx.mcx();
    let mut rels: HashMap<Oid, types_rel::Relation<'_>> = HashMap::new();
    let mut out = Vec::new();
    for txn in batch {
        let mut per_table: Vec<(Oid, TableChanges)> = Vec::new();
        for &(relid, op) in &txn.changes {
            let Some(meta) = tables.get(&relid) else { continue };
            if !rels.contains_key(&relid) {
                rels.insert(relid, table::table_open(mcx, relid, AccessShareLock)?);
            }
            let rel = &rels[&relid];
            let idx = match per_table.iter().position(|(r, _)| *r == relid) {
                Some(i) => i,
                None => {
                    per_table.push((relid, TableChanges::default()));
                    per_table.len() - 1
                }
            };
            let tc = &mut per_table[idx].1;
            match op {
                CapturedOp::Insert { tid } => {
                    tc.adds.push(SourceChange::Add { row: fetch_row(mcx, rel, meta, tid)? });
                }
                CapturedOp::Delete { old_tid } => {
                    tc.removes.push(SourceChange::Remove { row: fetch_row(mcx, rel, meta, old_tid)? });
                }
                CapturedOp::Update { old_tid, new_tid } => {
                    let old_row = fetch_row(mcx, rel, meta, old_tid)?;
                    let row = fetch_row(mcx, rel, meta, new_tid)?;
                    if !same_key(meta, &old_row, &row) {
                        tc.removes.push(SourceChange::Remove { row: old_row });
                        tc.adds.push(SourceChange::Add { row });
                    } else if !same_row(&old_row, &row) {
                        tc.edits.push(SourceChange::Edit { row, old_row });
                    }
                }
                // The host resyncs instead of materializing a Reset batch.
                CapturedOp::Reset => {}
            }
        }
        for (relid, tc) in per_table {
            let name = &tables[&relid].name;
            for change in tc.removes.into_iter().chain(tc.edits).chain(tc.adds) {
                out.push((name.clone(), change));
            }
        }
    }
    for (_, rel) in rels {
        // Locks stay until transaction end, as for any relation we read.
        table::table_close(rel, types_storage::lock::NoLock)?;
    }
    Ok(out)
}
