//! Per-transaction change buffer (pure data structure; the thread-local
//! instance and the xact callbacks driving it live in lib.rs).

use std::collections::{HashMap, HashSet};

use reactive_seams::CapturedOp;
use types_core::{Oid, SubTransactionId, TransactionId};
use types_tuple::ItemPointerData;

/// The changes one backend made in its current top-level transaction,
/// tagged with the subtransaction that made them.
///
/// Invariant: `entries` is sorted by subtransaction id (non-decreasing).
/// Appends come from the innermost live subtransaction, whose id is the
/// largest of all live ones (ids are handed out increasingly within a top
/// transaction, and anything started after a live subtransaction is its
/// descendant); ABORT_SUB truncates a suffix and COMMIT_SUB retags a
/// suffix to the parent, whose id is still >= every earlier entry's. So the
/// entries of subtransaction `s` and its descendants are exactly the suffix
/// with id >= `s`, found by binary search.
#[derive(Debug, Default)]
pub struct TxnBuffer {
    /// Top-level xid the entries belong to; a capture under a different xid
    /// means an end-of-transaction event was missed and the entries are
    /// stale.
    xid: TransactionId,
    entries: Vec<(SubTransactionId, Oid, CapturedOp)>,
}

impl TxnBuffer {
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Record `op` on `relid` made by subtransaction `subid` of top-level
    /// transaction `xid`.
    pub fn push(&mut self, xid: TransactionId, subid: SubTransactionId, relid: Oid, op: CapturedOp) {
        if self.xid != xid {
            debug_assert!(
                self.entries.is_empty(),
                "reactive capture: stale changes of xid {} left in buffer",
                self.xid
            );
            self.entries.clear();
            self.xid = xid;
        }
        debug_assert!(self.entries.last().is_none_or(|e| e.0 <= subid));
        self.entries.push((subid, relid, op));
    }

    fn suffix_start(&self, subid: SubTransactionId) -> usize {
        self.entries.partition_point(|e| e.0 < subid)
    }

    /// SUBXACT_EVENT_ABORT_SUB: forget `subid`'s changes and its children's.
    pub fn abort_sub(&mut self, subid: SubTransactionId) {
        let start = self.suffix_start(subid);
        self.entries.truncate(start);
    }

    /// SUBXACT_EVENT_COMMIT_SUB: `subid`'s changes now belong to `parent`.
    pub fn commit_sub(&mut self, subid: SubTransactionId, parent: SubTransactionId) {
        let start = self.suffix_start(subid);
        for e in &mut self.entries[start..] {
            e.0 = parent;
        }
    }

    /// XACT_EVENT_ABORT (and anything else that ends the transaction without
    /// publishing it).
    pub fn clear(&mut self) {
        self.entries.clear();
    }

    /// End of the top-level transaction: hand out its changes, folded
    /// (see [`fold`]), leaving the buffer empty.
    pub fn take(&mut self) -> (TransactionId, Vec<(Oid, CapturedOp)>) {
        let raw = std::mem::take(&mut self.entries);
        (self.xid, fold(raw.into_iter().map(|(_, relid, op)| (relid, op))))
    }
}

/// Collapse one transaction's change log into the net effect the engine
/// applies, so every `old_tid` names a row version that existed before the
/// transaction and every new TID names the transaction's final version:
///
/// - insert t1, update t1->t2  => insert t2
/// - insert t1, delete t1      => (nothing)
/// - update a->b, update b->c  => update a->c
/// - update a->b, delete b     => delete a
/// - any Reset of a relation   => a single Reset of it (at its first
///   position), and none of its row changes: rows written before a
///   TRUNCATE/rewrite name TIDs of the discarded storage, and the resync
///   the Reset triggers reads the rows written after it anyway.
///
/// Output keeps first-appearance order.
pub fn fold(changes: impl IntoIterator<Item = (Oid, CapturedOp)>) -> Vec<(Oid, CapturedOp)> {
    let changes: Vec<(Oid, CapturedOp)> = changes.into_iter().collect();
    let reset: HashSet<Oid> = changes
        .iter()
        .filter(|(_, op)| matches!(op, CapturedOp::Reset))
        .map(|&(relid, _)| relid)
        .collect();

    let mut out: Vec<Option<(Oid, CapturedOp)>> = Vec::with_capacity(changes.len());
    // (relid, current TID of a row this transaction wrote) -> slot in `out`
    let mut live: HashMap<(Oid, ItemPointerData), usize> = HashMap::new();
    let mut reset_emitted: HashSet<Oid> = HashSet::new();

    for (relid, op) in changes {
        if reset.contains(&relid) {
            if reset_emitted.insert(relid) {
                out.push(Some((relid, CapturedOp::Reset)));
            }
            continue;
        }
        match op {
            CapturedOp::Insert { tid } => {
                live.insert((relid, tid), out.len());
                out.push(Some((relid, op)));
            }
            CapturedOp::Update { old_tid, new_tid } => match live.remove(&(relid, old_tid)) {
                Some(i) => {
                    let slot = &mut out[i];
                    *slot = match *slot {
                        Some((_, CapturedOp::Insert { .. })) => {
                            Some((relid, CapturedOp::Insert { tid: new_tid }))
                        }
                        Some((_, CapturedOp::Update { old_tid: first, .. })) => Some((
                            relid,
                            CapturedOp::Update {
                                old_tid: first,
                                new_tid,
                            },
                        )),
                        other => unreachable!("live slot holds {other:?}"),
                    };
                    live.insert((relid, new_tid), i);
                }
                None => {
                    live.insert((relid, new_tid), out.len());
                    out.push(Some((relid, op)));
                }
            },
            CapturedOp::Delete { old_tid } => match live.remove(&(relid, old_tid)) {
                Some(i) => {
                    let slot = &mut out[i];
                    *slot = match *slot {
                        Some((_, CapturedOp::Insert { .. })) => None,
                        Some((_, CapturedOp::Update { old_tid: first, .. })) => {
                            Some((relid, CapturedOp::Delete { old_tid: first }))
                        }
                        other => unreachable!("live slot holds {other:?}"),
                    };
                }
                None => out.push(Some((relid, op))),
            },
            CapturedOp::Reset => unreachable!("Reset relations are handled above"),
        }
    }
    out.into_iter().flatten().collect()
}
