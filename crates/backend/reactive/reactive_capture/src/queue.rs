//! The commit queue: captured transactions in PRE_COMMIT order, waiting
//! for the engine thread (pure data structure; the process-global instance
//! lives in lib.rs).

use std::collections::VecDeque;

use reactive_seams::CapturedOp;
use types_core::{Oid, TransactionId};

/// One published transaction: its top-level xid, its position in the
/// queue (`seq`, increasing in enqueue order), and its folded changes.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct CapturedTxn {
    pub xid: TransactionId,
    pub seq: u64,
    pub changes: Vec<(Oid, CapturedOp)>,
}

#[derive(Debug)]
pub struct CommitQueue {
    txns: VecDeque<CapturedTxn>,
    next_seq: u64,
}

impl Default for CommitQueue {
    fn default() -> Self {
        Self::new()
    }
}

impl CommitQueue {
    pub const fn new() -> Self {
        CommitQueue {
            txns: VecDeque::new(),
            next_seq: 1,
        }
    }

    pub fn len(&self) -> usize {
        self.txns.len()
    }

    pub fn is_empty(&self) -> bool {
        self.txns.is_empty()
    }

    /// Append a transaction, assigning it the next sequence number.
    pub fn push(&mut self, xid: TransactionId, changes: Vec<(Oid, CapturedOp)>) -> u64 {
        let seq = self.next_seq;
        self.next_seq += 1;
        self.txns.push_back(CapturedTxn { xid, seq, changes });
        seq
    }

    /// Drain everything, in seq order.
    pub fn take(&mut self) -> Vec<CapturedTxn> {
        self.txns.drain(..).collect()
    }

    /// Put back transactions taken earlier (e.g. not yet visible to the
    /// engine's snapshot) ahead of everything enqueued since, so the queue
    /// stays in seq order.
    pub fn requeue_front(&mut self, mut txns: Vec<CapturedTxn>) {
        txns.sort_unstable_by_key(|t| t.seq);
        debug_assert!(
            match (txns.last(), self.txns.front()) {
                (Some(back), Some(front)) => back.seq < front.seq,
                _ => true,
            },
            "requeued transactions must predate the queued ones"
        );
        for t in txns.into_iter().rev() {
            self.txns.push_front(t);
        }
    }

    pub fn clear(&mut self) {
        self.txns.clear();
    }
}
