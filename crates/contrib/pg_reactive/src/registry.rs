//! Cross-thread subscription registry (the janitor `registry.rs` pattern):
//! process-global state shared by the backends calling the SQL API and the
//! engine thread. Only owned `Send` data crosses; the engine's `!Send` state
//! stays on its thread (host.rs).
//!
//! Wakeups: backends set the engine's latch after posting a request; the
//! engine sets an owner's proc latch after publishing its deltas or
//! resolving its subscribe request. Nothing here does I/O or catalog access,
//! and latches are set after the lock is released.

use std::collections::{BTreeMap, VecDeque};

use types_core::{Oid, ProcNumber};
use types_storage::latch::LatchHandle;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DeltaOp {
    Add,
    Remove,
    Edit,
}

impl DeltaOp {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            DeltaOp::Add => "add",
            DeltaOp::Remove => "remove",
            DeltaOp::Edit => "edit",
        }
    }
}

/// One row-level change of a subscription's result.
#[derive(Clone, Debug)]
pub(crate) struct Delta {
    /// Engine tick that produced the change; all deltas of one committed
    /// batch share a version, so a client can apply them atomically.
    pub version: i64,
    pub op: DeltaOp,
    pub table: String,
    /// JSON object of the primary-key columns.
    pub row_key: String,
    /// JSON object of the full row (`None` for removes).
    pub row: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum SubStatus {
    /// Waiting for the engine to build and hydrate the pipeline.
    Pending,
    Active,
    Failed(String),
}

pub(crate) enum Request {
    /// `role`: the subscriber's user, whose SELECT privileges are checked.
    Subscribe { id: i64, role: Oid, ast_json: String },
    Unsubscribe { id: i64 },
}

struct SubShared {
    owner: ProcNumber,
    /// The owner's pid (`pg_stat_activity.pid`), for `reactive.subscriptions()`.
    owner_pid: i32,
    /// Tables the query reads (set by the engine once admitted).
    tables: Vec<String>,
    status: SubStatus,
    deltas: VecDeque<Delta>,
}

struct Registry {
    engine_proc: Option<ProcNumber>,
    next_id: i64,
    requests: Vec<Request>,
    subs: BTreeMap<i64, SubShared>,
    /// Backends whose exit callback is registered (lib.rs `ensure_exit_hook`).
    exit_hooked: Vec<ProcNumber>,
}

pgsync::process_global! {
    static REGISTRY: pgsync::Mutex<Registry> = pgsync::Mutex::new(Registry {
        engine_proc: None,
        next_id: 1,
        requests: Vec::new(),
        subs: BTreeMap::new(),
        exit_hooked: Vec::new(),
    });
}

fn with_registry<R>(f: impl FnOnce(&mut Registry) -> R) -> R {
    f(&mut pgsync::lock(&REGISTRY))
}

fn wake(procno: ProcNumber) {
    latch::SetLatch(LatchHandle::proc(procno));
}

// ---------------------------------------------------------------------------
// Backend side
// ---------------------------------------------------------------------------

/// Post a subscribe request; returns the new id (status `Pending`).
pub(crate) fn post_subscribe(
    owner: ProcNumber,
    owner_pid: i32,
    role: Oid,
    ast_json: String,
) -> Option<i64> {
    let (id, engine) = with_registry(|r| {
        let engine = r.engine_proc?;
        let id = r.next_id;
        r.next_id += 1;
        r.subs.insert(
            id,
            SubShared {
                owner,
                owner_pid,
                tables: Vec::new(),
                status: SubStatus::Pending,
                deltas: VecDeque::new(),
            },
        );
        r.requests.push(Request::Subscribe { id, role, ast_json });
        Some((id, engine))
    })?;
    wake(engine);
    Some(id)
}

pub(crate) fn status(id: i64) -> Option<SubStatus> {
    with_registry(|r| r.subs.get(&id).map(|s| s.status.clone()))
}

/// Drop `id` if `owner` owns it; returns whether it existed.
pub(crate) fn unsubscribe(owner: ProcNumber, id: i64) -> bool {
    let engine = with_registry(|r| {
        if r.subs.get(&id).is_none_or(|s| s.owner != owner) {
            return None;
        }
        r.subs.remove(&id);
        r.requests.push(Request::Unsubscribe { id });
        Some(r.engine_proc)
    });
    match engine {
        Some(engine) => {
            if let Some(p) = engine {
                wake(p);
            }
            true
        }
        None => false,
    }
}

/// Record that `owner` registered its exit callback; true the first time.
pub(crate) fn mark_exit_hooked(owner: ProcNumber) -> bool {
    with_registry(|r| {
        if r.exit_hooked.contains(&owner) {
            return false;
        }
        r.exit_hooked.push(owner);
        true
    })
}

/// Backend exit: drop everything `owner` subscribed to.
pub(crate) fn drop_owner(owner: ProcNumber) {
    let engine = with_registry(|r| {
        r.exit_hooked.retain(|&p| p != owner);
        let ids: Vec<i64> =
            r.subs.iter().filter(|(_, s)| s.owner == owner).map(|(&id, _)| id).collect();
        for id in &ids {
            r.subs.remove(id);
            r.requests.push(Request::Unsubscribe { id: *id });
        }
        (!ids.is_empty()).then_some(r.engine_proc).flatten()
    });
    if let Some(p) = engine {
        wake(p);
    }
}

pub(crate) enum TakeResult {
    Deltas(Vec<(i64, Delta)>),
    /// The subscription does not exist or belongs to another session.
    NoSuchSubscription,
    /// The subscription failed (e.g. its table was dropped); it is removed.
    Failed(String),
}

/// Take the pending deltas of `id` (or of every subscription of `owner`).
pub(crate) fn take_deltas(owner: ProcNumber, id: Option<i64>) -> TakeResult {
    with_registry(|r| {
        let mut out = Vec::new();
        match id {
            Some(id) => {
                let Some(s) = r.subs.get_mut(&id).filter(|s| s.owner == owner) else {
                    return TakeResult::NoSuchSubscription;
                };
                if let SubStatus::Failed(msg) = &s.status {
                    let msg = msg.clone();
                    r.subs.remove(&id);
                    return TakeResult::Failed(msg);
                }
                out.extend(s.deltas.drain(..).map(|d| (id, d)));
            }
            None => {
                let mut failed = None;
                for (&sid, s) in r.subs.iter_mut().filter(|(_, s)| s.owner == owner) {
                    if let SubStatus::Failed(msg) = &s.status {
                        failed.get_or_insert((sid, msg.clone()));
                        continue;
                    }
                    out.extend(s.deltas.drain(..).map(|d| (sid, d)));
                }
                if out.is_empty() {
                    if let Some((sid, msg)) = failed {
                        r.subs.remove(&sid);
                        return TakeResult::Failed(format!("subscription {sid}: {msg}"));
                    }
                }
            }
        }
        TakeResult::Deltas(out)
    })
}

/// One row of `reactive.subscriptions()`.
pub(crate) struct SubInfo {
    pub id: i64,
    pub owner_pid: i32,
    pub tables: Vec<String>,
    pub status: &'static str,
    pub pending: i64,
}

/// Every live subscription (all sessions), by id.
pub(crate) fn list() -> Vec<SubInfo> {
    with_registry(|r| {
        r.subs
            .iter()
            .map(|(&id, s)| SubInfo {
                id,
                owner_pid: s.owner_pid,
                tables: s.tables.clone(),
                status: match s.status {
                    SubStatus::Pending => "pending",
                    SubStatus::Active => "active",
                    SubStatus::Failed(_) => "failed",
                },
                pending: s.deltas.len() as i64,
            })
            .collect()
    })
}

// ---------------------------------------------------------------------------
// Engine side
// ---------------------------------------------------------------------------

pub(crate) fn set_engine_proc(procno: Option<ProcNumber>) {
    with_registry(|r| r.engine_proc = procno);
}

/// Engine exit: fail every subscription (their pipelines are gone) and wake
/// the owners so blocked subscribe/poll calls return.
pub(crate) fn engine_exited(msg: &str) {
    let owners: Vec<ProcNumber> = with_registry(|r| {
        r.engine_proc = None;
        r.requests.clear();
        for s in r.subs.values_mut() {
            s.status = SubStatus::Failed(msg.to_string());
        }
        r.subs.values().map(|s| s.owner).collect()
    });
    for o in owners {
        wake(o);
    }
}

pub(crate) fn take_requests() -> Vec<Request> {
    with_registry(|r| std::mem::take(&mut r.requests))
}

/// Return unprocessed requests (from an earlier `take_requests`) to the front.
pub(crate) fn requeue_requests(mut requests: Vec<Request>) {
    if requests.is_empty() {
        return;
    }
    with_registry(|r| {
        requests.append(&mut r.requests);
        r.requests = requests;
    });
}

/// Whether `id` is still wanted (not unsubscribed meanwhile).
pub(crate) fn exists(id: i64) -> bool {
    with_registry(|r| r.subs.contains_key(&id))
}

/// Record the tables an admitted subscription reads.
pub(crate) fn set_tables(id: i64, tables: Vec<String>) {
    with_registry(|r| {
        if let Some(s) = r.subs.get_mut(&id) {
            s.tables = tables;
        }
    });
}

/// Resolve a subscription's status and wake its owner.
pub(crate) fn set_status(id: i64, status: SubStatus) {
    let owner = with_registry(|r| {
        r.subs.get_mut(&id).map(|s| {
            s.status = status;
            s.owner
        })
    });
    if let Some(o) = owner {
        wake(o);
    }
}

/// Append deltas and wake their owners. Deltas of subscriptions removed
/// meanwhile are dropped.
pub(crate) fn publish(deltas: Vec<(i64, Delta)>) {
    if deltas.is_empty() {
        return;
    }
    let mut owners: Vec<ProcNumber> = with_registry(|r| {
        let mut owners = Vec::new();
        for (id, d) in deltas {
            if let Some(s) = r.subs.get_mut(&id) {
                s.deltas.push_back(d);
                owners.push(s.owner);
            }
        }
        owners
    });
    owners.sort_unstable();
    owners.dedup();
    for o in owners {
        wake(o);
    }
}
