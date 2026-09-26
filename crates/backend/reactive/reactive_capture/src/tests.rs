use super::*;
use types_tuple::ItemPointerSet;

const R: Oid = 16384;
const S: Oid = 16390;
const XID: TransactionId = 700;

fn tid(block: u32, off: u16) -> ItemPointerData {
    let mut t = ItemPointerData::default();
    ItemPointerSet(&mut t, block, off);
    t
}

fn ins(o: u16) -> CapturedOp {
    CapturedOp::Insert { tid: tid(0, o) }
}

fn upd(a: u16, b: u16) -> CapturedOp {
    CapturedOp::Update {
        old_tid: tid(0, a),
        new_tid: tid(0, b),
    }
}

fn del(o: u16) -> CapturedOp {
    CapturedOp::Delete { old_tid: tid(0, o) }
}

// --- TxnBuffer: subtransactions ---------------------------------------------

#[test]
fn top_level_changes_survive_to_take() {
    let mut b = TxnBuffer::default();
    b.push(XID, 1, R, ins(1));
    b.push(XID, 1, R, del(9));
    let (xid, changes) = b.take();
    assert_eq!(xid, XID);
    assert_eq!(changes, vec![(R, ins(1)), (R, del(9))]);
    assert!(b.is_empty());
}

#[test]
fn savepoint_rollback_drops_only_its_changes() {
    // BEGIN; INSERT; SAVEPOINT a; INSERT; INSERT; ROLLBACK TO a; INSERT; COMMIT
    let mut b = TxnBuffer::default();
    b.push(XID, 1, R, ins(1));
    b.push(XID, 2, R, ins(2));
    b.push(XID, 2, S, ins(3));
    b.abort_sub(2);
    // ROLLBACK TO re-creates the savepoint as a fresh subtransaction.
    b.push(XID, 3, R, ins(4));
    b.commit_sub(3, 1);
    assert_eq!(b.take().1, vec![(R, ins(1)), (R, ins(4))]);
}

#[test]
fn released_savepoint_merges_into_parent() {
    let mut b = TxnBuffer::default();
    b.push(XID, 1, R, ins(1));
    b.push(XID, 2, R, ins(2));
    b.commit_sub(2, 1); // RELEASE
    b.push(XID, 1, R, ins(3));
    assert_eq!(b.len(), 3);
    assert_eq!(b.take().1, vec![(R, ins(1)), (R, ins(2)), (R, ins(3))]);
}

#[test]
fn aborting_a_parent_drops_committed_children() {
    // top(1) > a(2) > b(3); RELEASE b; ROLLBACK TO a.
    let mut b = TxnBuffer::default();
    b.push(XID, 1, R, ins(1));
    b.push(XID, 2, R, ins(2));
    b.push(XID, 3, R, ins(3));
    b.commit_sub(3, 2);
    b.push(XID, 2, R, ins(4));
    b.abort_sub(2);
    assert_eq!(b.take().1, vec![(R, ins(1))]);
}

#[test]
fn committed_child_of_released_parent_reaches_top() {
    // top(1) > a(2) > b(3), sibling c(4) under top after a is released.
    let mut b = TxnBuffer::default();
    b.push(XID, 2, R, ins(2));
    b.push(XID, 3, R, ins(3));
    b.commit_sub(3, 2);
    b.commit_sub(2, 1);
    b.push(XID, 4, R, ins(4));
    b.abort_sub(4);
    b.push(XID, 5, R, ins(5));
    b.commit_sub(5, 1);
    assert_eq!(b.take().1, vec![(R, ins(2)), (R, ins(3)), (R, ins(5))]);
}

#[test]
fn abort_of_a_subxact_without_changes_keeps_everything() {
    let mut b = TxnBuffer::default();
    b.push(XID, 1, R, ins(1));
    b.push(XID, 2, R, ins(2));
    b.abort_sub(3);
    b.commit_sub(4, 2);
    assert_eq!(b.take().1, vec![(R, ins(1)), (R, ins(2))]);
}

#[test]
fn many_exception_blocks_stay_sorted() {
    // PL/pgSQL loop: each iteration is BEGIN..EXCEPTION (a subxact); odd
    // iterations raise.
    let mut b = TxnBuffer::default();
    let mut expect = Vec::new();
    for i in 0..100u16 {
        let sub = 2 + i as u32;
        b.push(XID, sub, R, ins(i + 1));
        if i % 2 == 1 {
            b.abort_sub(sub);
        } else {
            b.commit_sub(sub, 1);
            expect.push((R, ins(i + 1)));
        }
    }
    assert_eq!(b.take().1, expect);
}

#[test]
fn clear_on_abort_and_stale_xid_is_discarded() {
    let mut b = TxnBuffer::default();
    b.push(XID, 1, R, ins(1));
    b.clear();
    assert!(b.is_empty());
    b.push(XID + 1, 1, R, ins(2));
    let (xid, changes) = b.take();
    assert_eq!(xid, XID + 1);
    assert_eq!(changes, vec![(R, ins(2))]);
}

// --- fold ---------------------------------------------------------------------

#[test]
fn fold_insert_then_update_is_insert_of_final_version() {
    assert_eq!(
        buffer::fold([(R, ins(1)), (R, upd(1, 2)), (R, upd(2, 3))]),
        vec![(R, ins(3))]
    );
}

#[test]
fn fold_insert_then_delete_vanishes() {
    assert_eq!(
        buffer::fold([(R, ins(1)), (R, upd(1, 2)), (R, del(2)), (R, ins(4))]),
        vec![(R, ins(4))]
    );
}

#[test]
fn fold_update_chain_keeps_first_old_tid() {
    assert_eq!(
        buffer::fold([(R, upd(1, 2)), (R, upd(2, 3))]),
        vec![(R, upd(1, 3))]
    );
    assert_eq!(buffer::fold([(R, upd(1, 2)), (R, del(2))]), vec![(R, del(1))]);
}

#[test]
fn fold_is_per_relation() {
    // Same TIDs on different relations are different rows.
    assert_eq!(
        buffer::fold([(R, ins(1)), (S, upd(1, 2)), (S, del(2))]),
        vec![(R, ins(1)), (S, del(1))]
    );
}

#[test]
fn fold_reset_swallows_the_relations_row_changes() {
    assert_eq!(
        buffer::fold([
            (S, ins(7)),
            (R, ins(1)),
            (R, CapturedOp::Reset),
            (R, ins(1)),
            (R, CapturedOp::Reset),
            (S, del(3)),
        ]),
        vec![(S, ins(7)), (R, CapturedOp::Reset), (S, del(3))]
    );
}

#[test]
fn fold_keeps_first_appearance_order() {
    assert_eq!(
        buffer::fold([(R, del(5)), (R, ins(1)), (R, upd(8, 9)), (R, upd(1, 2))]),
        vec![(R, del(5)), (R, ins(2)), (R, upd(8, 9))]
    );
}

// --- CommitQueue ---------------------------------------------------------------

#[test]
fn queue_assigns_increasing_seq_and_drains_in_order() {
    let mut q = CommitQueue::new();
    let a = q.push(10, vec![(R, ins(1))]);
    let b = q.push(11, vec![(R, ins(2))]);
    assert!(a < b);
    let taken = q.take();
    assert_eq!(taken.iter().map(|t| t.xid).collect::<Vec<_>>(), vec![10, 11]);
    assert!(q.is_empty());
}

#[test]
fn requeue_front_goes_ahead_of_newer_txns() {
    let mut q = CommitQueue::new();
    q.push(10, vec![]);
    q.push(11, vec![]);
    q.push(12, vec![]);
    let mut taken = q.take();
    // 11 was applied; 10 and 12 are not visible yet. Meanwhile 13 queues.
    taken.remove(1);
    q.push(13, vec![]);
    q.requeue_front(taken.into_iter().rev().collect());
    let order: Vec<_> = q.take().iter().map(|t| (t.xid, t.seq)).collect();
    assert_eq!(order, vec![(10, 1), (12, 3), (13, 4)]);
}

// --- process-global API ---------------------------------------------------------

#[test]
fn global_api_round_trip() {
    // The only test touching the process globals (tests run in parallel).
    assert!(!reactive_seams::capture_active());
    set_watched_relations(&[S, R, R]);
    assert!(reactive_seams::capture_active());
    assert!(is_watched(R) && is_watched(S) && !is_watched(R + 1));

    // No engine latch: publishing queues nothing.
    BUFFER.with(|b| b.borrow_mut().push(XID, 1, R, ins(1)));
    publish();
    assert!(take_queued().is_empty());

    pgsync::lock(&QUEUE).queue.push(XID, vec![(R, ins(1))]);
    pgsync::lock(&QUEUE).queue.push(XID + 1, vec![(R, ins(2))]);
    let mut taken = take_queued();
    assert_eq!(taken.len(), 2);
    let second = taken.pop().unwrap();
    requeue_front(vec![second.clone()]);
    assert_eq!(take_queued(), vec![second]);

    detach_engine();
    assert!(!reactive_seams::capture_active());
    assert!(!is_watched(R));
}

#[test]
fn describe_txn_is_bounded() {
    let changes: Vec<_> = (1..=40u16).map(|o| (R, ins(o))).collect();
    let s = describe_txn(XID, Some(3), &changes);
    assert!(s.starts_with("reactive capture: xid 700 seq 3, 40 change(s): 16384:insert(0,1)"));
    assert!(s.ends_with("... (24 more)"));
    let s = describe_txn(XID, None, &[(R, upd(1, 2)), (S, CapturedOp::Reset)]);
    assert_eq!(
        s,
        "reactive capture: xid 700 (no engine, not queued), 2 change(s): 16384:update(0,1)->(0,2) 16390:reset"
    );
}
