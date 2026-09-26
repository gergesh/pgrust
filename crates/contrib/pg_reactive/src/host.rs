//! The engine host: owns the `zql_ivm::Engine` (which is `!Send` and never
//! leaves the engine thread), its PgSources, the subscriptions' delivered
//! results, and the snapshot bookkeeping of docs/design/reactive.md §2
//! (model M1).
//!
//! The thread keeps one long read transaction. PREV is a registered snapshot
//! in it: sources read PREV (+ the overlay of the batch pushed so far), and
//! holding it pins the xmin horizon, which keeps the dead tuple versions that
//! captured TIDs name on their pages. Each tick:
//!
//! 1. apply subscribe/unsubscribe requests; newly watched tables are
//!    published to capture *before* CURR is taken;
//! 2. take CURR, then drain the commit queue (in this order: a transaction
//!    visible in CURR enqueued itself at PRE_COMMIT, before its commit, so it
//!    is in the drained queue); split it into the batch (committed, visible
//!    in CURR, not in PREV), still in progress (requeued) and dropped
//!    (aborted, or already in PREV);
//! 3. materialize the batch by TID and `advance` the engine with PREV active;
//!    route the row changes to subscriptions;
//! 4. PREV := CURR;
//! 5. hydrate subscriptions whose tables are settled (see `TableState`).
//!
//! A *restart* (commit, new transaction, fresh engine, re-hydrate every
//! subscription and diff against what it already delivered) handles
//! everything the incremental path does not: TRUNCATE / table rewrites
//! (`Reset`), errors and panics in the engine, an aborted advance, and the
//! periodic release of the long transaction so DDL is not blocked forever
//! (on lock waiters, or every `RESTART_INTERVAL`).

use std::collections::{BTreeMap, HashMap, HashSet};
use std::panic::AssertUnwindSafe;
use std::rc::Rc;

use reactive_capture::{CapturedOp, CapturedTxn};
use snapmgr::Snapshot;
use types_core::{Oid, TransactionId};
use types_error::{PgError, PgResult, LOG, WARNING};
use zql_ivm::builder::ast::{Ast, Condition, ValuePosition};
use zql_ivm::ivm::change::ChangeType;
use zql_ivm::ivm::data::Row;
use zql_ivm::ivm::source::Source;
use zql_ivm::{Engine, QuerySpec, RowChange};

use crate::catalog::{lookup_table, TableMeta};
use crate::pg_source::PgSource;
use crate::registry::{self, Delta, DeltaOp, Request, SubStatus};
use crate::values::value_to_json;

/// Release the long transaction (and re-hydrate) at least this often.
const RESTART_INTERVAL_MS: i64 = 60_000;

/// First retry delay while the commit queue holds transactions not yet
/// visible (backs off, see `Host::requeue_wait_ms`).
const REQUEUE_RETRY_MS: i64 = 10;

/// Identity of a delivered row: (table, primary-key JSON).
type RowId = (String, String);

/// A subscribed table.
struct TableState {
    relid: Oid,
    /// Catalog metadata, re-read in every transaction (DDL may have run
    /// between two of them).
    meta: Option<Rc<TableMeta>>,
    /// `Some(xids)` until the table is *settled*: the writers that were in
    /// progress when the table became watched may have written it without
    /// being captured, so the table may only be hydrated at a PREV in which
    /// none of them is still in progress (PREV is taken after the watch was
    /// published, so every earlier writer is either in PREV or in `xids`).
    unsettled: Option<Vec<TransactionId>>,
    /// Registered in the current engine.
    has_source: bool,
}

struct HostSub {
    ast: Ast,
    tables: Vec<String>,
    /// Pipeline built in the current engine.
    hydrated: bool,
    /// The result as delivered so far: row → (engine refcount, row JSON).
    /// A row reached through several paths of a query is emitted once.
    delivered: HashMap<RowId, (u32, String)>,
}

struct Xact {
    prev: Snapshot,
    /// `pg_clock::mono_ms()` at transaction start.
    started_ms: i64,
}

pub(crate) struct Host {
    engine: Engine,
    tables: HashMap<String, TableState>,
    subs: BTreeMap<i64, HostSub>,
    xact: Option<Xact>,
    version: i64,
    /// Subscription whose pipeline is being built (blamed if that fails).
    building: Option<i64>,
    /// Restart at the next tick (and tick again right away).
    restart_pending: Option<String>,
    /// Non-zero while the commit queue holds transactions not yet visible
    /// in CURR: the next tick's delay. Starts at `REQUEUE_RETRY_MS` (a
    /// COMMIT PREPARED, for one, sets no latch) and doubles while nothing
    /// becomes visible (a long 2PC gap, a stuck commit), up to the idle tick.
    requeue_wait_ms: i64,
}

fn take_snapshot() -> PgResult<Snapshot> {
    let s = snapmgr::GetLatestSnapshot()?;
    Ok(snapmgr::RegisterSnapshot(Some(&s))?.expect("registering a snapshot returns it"))
}

/// Every xid that may have been running when `snap` was taken: its xip plus
/// everything from its xmax up to the next xid to be assigned (running xids
/// at or past xmax are implicit in a snapshot). Read right after `snap`.
fn in_progress(snap: &Snapshot) -> PgResult<Vec<TransactionId>> {
    let mut xids = snap.xip[..snap.xcnt as usize].to_vec();
    let next = varsup::ReadNextTransactionId()?;
    let mut x = snap.xmax;
    while x != next {
        if x >= types_core::xact::FirstNormalTransactionId {
            xids.push(x);
        }
        x = x.wrapping_add(1);
    }
    Ok(xids)
}

/// Run engine code, turning an unwinding panic (the PgSource error channel,
/// or an engine assertion) into an error. Thread-exit payloads keep
/// unwinding.
fn catch_engine<R>(f: impl FnOnce() -> PgResult<R>) -> PgResult<R> {
    // unwind-ok: engine boundary; the caller aborts the transaction and
    // rebuilds the engine from scratch.
    match std::panic::catch_unwind(AssertUnwindSafe(f)) {
        Ok(r) => r,
        Err(payload) => {
            if payload.is::<ipc::ProcExitThread>()
                || payload.is::<types_error::PanicExitThread>()
                || payload.is::<ipc::KilledBySignal>()
            {
                std::panic::resume_unwind(payload);
            }
            Err(Box::new(match types_error::pg_error_from_panic(payload) {
                Ok(e) => e,
                Err(payload) => {
                    let msg = payload
                        .downcast_ref::<String>()
                        .cloned()
                        .or_else(|| payload.downcast_ref::<&str>().map(|s| s.to_string()))
                        .unwrap_or_else(|| "unknown panic".to_string());
                    PgError::error(format!("pg_reactive: engine failure: {msg}"))
                }
            }))
        }
    }
}

/// Run `f` with `snap` as the active snapshot (what read-only SPI uses).
fn with_active<R>(snap: &Snapshot, f: impl FnOnce() -> PgResult<R>) -> PgResult<R> {
    snapmgr::PushActiveSnapshot(snap)?;
    let r = catch_engine(f);
    // On error the transaction is aborted, which resets the stack.
    if r.is_ok() {
        snapmgr::PopActiveSnapshot()?;
    }
    r
}

fn log(level: types_error::ErrorLevel, msg: String) {
    let _ = elog::elog(level, msg);
}

/// Every table an AST reads (root, `related`, and correlated subqueries).
fn ast_tables(ast: &Ast, out: &mut Vec<String>) {
    if !out.contains(&ast.table) {
        out.push(ast.table.clone());
    }
    for r in &ast.related {
        ast_tables(&r.subquery, out);
    }
    if let Some(w) = &ast.where_clause {
        cond_tables(w, out);
    }
}

fn cond_tables(c: &Condition, out: &mut Vec<String>) {
    match c {
        Condition::Simple(_) => {}
        Condition::And(cs) | Condition::Or(cs) => cs.iter().for_each(|c| cond_tables(c, out)),
        Condition::CorrelatedSubquery(csq) => ast_tables(&csq.related.subquery, out),
    }
}

/// Check every column an AST names, for a clear error at subscribe time
/// (instead of a failed fetch later).
fn validate_ast(ast: &Ast, metas: &HashMap<String, Rc<TableMeta>>) -> Result<(), String> {
    let meta = &metas[&ast.table];
    let check = |m: &TableMeta, col: &str| -> Result<(), String> {
        m.column(col)
            .map(|_| ())
            .ok_or_else(|| format!("column \"{col}\" of table \"{}\" does not exist", m.name))
    };
    if let Some(order) = &ast.order_by {
        for part in order {
            check(meta, &part.column)?;
            if part.direction != "asc" && part.direction != "desc" {
                return Err(format!("invalid order direction \"{}\"", part.direction));
            }
        }
    }
    let related = ast.related.iter().chain(ast.where_clause.iter().flat_map(|w| {
        let mut v = Vec::new();
        collect_csq(w, &mut v);
        v
    }));
    for r in related {
        for k in &r.parent_key {
            check(meta, k)?;
        }
        let child = &metas[&r.subquery.table];
        for k in &r.child_key {
            check(child, k)?;
        }
        if r.parent_key.len() != r.child_key.len() || r.parent_key.is_empty() {
            return Err("a correlation needs matching, non-empty parentField/childField".into());
        }
        validate_ast(&r.subquery, metas)?;
    }
    if let Some(w) = &ast.where_clause {
        validate_cond(w, meta, &check)?;
    }
    Ok(())
}

fn collect_csq<'a>(c: &'a Condition, out: &mut Vec<&'a zql_ivm::builder::ast::RelatedSubquery>) {
    match c {
        Condition::Simple(_) => {}
        Condition::And(cs) | Condition::Or(cs) => cs.iter().for_each(|c| collect_csq(c, out)),
        Condition::CorrelatedSubquery(csq) => out.push(&csq.related),
    }
}

fn validate_cond(
    c: &Condition,
    meta: &TableMeta,
    check: &dyn Fn(&TableMeta, &str) -> Result<(), String>,
) -> Result<(), String> {
    match c {
        Condition::Simple(s) => {
            for side in [&s.left, &s.right] {
                if let ValuePosition::Column { name } = side {
                    check(meta, name)?;
                }
            }
            const OPS: &[&str] = &[
                "=", "!=", "<>", "<", "<=", ">", ">=", "IS", "IS NOT", "LIKE", "NOT LIKE", "ILIKE",
                "NOT ILIKE", "IN", "NOT IN",
            ];
            if !OPS.contains(&s.op.as_str()) {
                return Err(format!("unsupported condition operator \"{}\"", s.op));
            }
            Ok(())
        }
        Condition::And(cs) | Condition::Or(cs) => {
            cs.iter().try_for_each(|c| validate_cond(c, meta, check))
        }
        Condition::CorrelatedSubquery(csq) => {
            if csq.op != "EXISTS" && csq.op != "NOT EXISTS" {
                return Err(format!("unsupported subquery operator \"{}\"", csq.op));
            }
            Ok(())
        }
    }
}

fn parse_ast(json: &str) -> Result<Ast, String> {
    let v: serde_json::Value =
        serde_json::from_str(json).map_err(|e| format!("invalid query JSON: {e}"))?;
    if !v.is_object() || v.get("table").and_then(|t| t.as_str()).is_none_or(str::is_empty) {
        return Err("query must be a ZQL AST object with a \"table\"".into());
    }
    // unwind-ok: json_to_ast panics on unknown condition types.
    std::panic::catch_unwind(|| zql_ivm::replay::json_to_ast(&v))
        .map_err(|_| "invalid ZQL AST (unknown condition type)".to_string())
}

impl Host {
    pub(crate) fn new() -> Self {
        Host {
            engine: Engine::new(HashMap::new()),
            tables: HashMap::new(),
            subs: BTreeMap::new(),
            xact: None,
            version: 0,
            building: None,
            restart_pending: None,
            requeue_wait_ms: 0,
        }
    }

    fn next_version(&mut self) -> i64 {
        self.version += 1;
        self.version
    }

    /// How long the loop may sleep before the next tick (it also wakes on
    /// its latch): now after a requested restart, briefly while committed
    /// transactions may still be becoming visible, else `idle_ms`.
    pub(crate) fn next_wait_ms(&self, idle_ms: i64) -> i64 {
        if self.restart_pending.is_some() {
            0
        } else if self.requeue_wait_ms > 0 {
            self.requeue_wait_ms.min(idle_ms)
        } else {
            idle_ms
        }
    }

    fn watched_relids(&self) -> Vec<Oid> {
        self.tables.values().map(|t| t.relid).collect()
    }

    // -----------------------------------------------------------------
    // Transaction lifecycle
    // -----------------------------------------------------------------

    /// Start the long transaction with a fresh engine: every subscription is
    /// re-hydrated (and diffed against what it delivered) by this tick.
    fn begin(&mut self) -> PgResult<()> {
        xact::StartTransactionCommand()?;
        spi::SPI_connect()?;
        // Lock the watched tables before taking PREV (and before re-reading
        // their catalog rows): DDL we restarted for commits first, so both
        // the metadata and PREV include it.
        for t in self.tables.values() {
            lmgr::LockRelationOid(t.relid, types_storage::lock::AccessShareLock)?;
        }
        let prev = take_snapshot()?;
        self.xact = Some(Xact { prev, started_ms: pg_clock::mono_ms() });
        self.reset_engine();
        Ok(())
    }

    /// Drop the engine and everything derived from the transaction.
    fn reset_engine(&mut self) {
        self.engine = Engine::new(HashMap::new());
        for t in self.tables.values_mut() {
            t.meta = None;
            t.has_source = false;
        }
        for s in self.subs.values_mut() {
            s.hydrated = false;
        }
    }

    /// Commit the long transaction (a clean restart point).
    fn end(&mut self) -> PgResult<()> {
        if let Some(x) = self.xact.take() {
            snapmgr::UnregisterSnapshot(Some(&x.prev));
            spi::SPI_finish()?;
            xact::CommitTransactionCommand()?;
        }
        Ok(())
    }

    /// Error containment (the janitor `contain` choreography): report, abort
    /// the transaction, blame the subscription being built if any, and
    /// restart. FATAL-class errors propagate.
    pub(crate) fn contain(&mut self, e: Box<PgError>) -> PgResult<()> {
        if e.level() >= types_error::FATAL {
            return Err(e);
        }
        init_small::globals::HoldInterrupts();
        elog::emit_error_report_for(&e);
        self.xact = None;
        self.reset_engine();
        xact::AbortOutOfAnyTransaction()?;
        elog::FlushErrorState();
        init_small::globals::ResumeInterrupts();
        if let Some(id) = self.building.take() {
            self.fail_sub(id, e.message().to_string());
        }
        self.restart_pending = Some("error".into());
        Ok(())
    }

    fn fail_sub(&mut self, id: i64, msg: String) {
        let msg = msg.strip_prefix("pg_reactive: ").map(str::to_string).unwrap_or(msg);
        if let Some(s) = self.subs.remove(&id) {
            if s.hydrated {
                let _ = self.engine.remove_query(&id.to_string());
            }
        }
        registry::set_status(id, SubStatus::Failed(msg));
        self.drop_unused_tables();
    }

    /// Stop watching tables no subscription reads any more.
    fn drop_unused_tables(&mut self) {
        let used: HashSet<&String> = self.subs.values().flat_map(|s| s.tables.iter()).collect();
        let before = self.tables.len();
        self.tables.retain(|name, t| used.contains(name) || t.has_source);
        if self.tables.len() != before {
            reactive_capture::set_watched_relations(&self.watched_relids());
        }
    }

    /// Engine thread exit.
    pub(crate) fn shutdown(&mut self) {
        let _ = self.end();
        reactive_capture::detach_engine();
    }

    // -----------------------------------------------------------------
    // Tick
    // -----------------------------------------------------------------

    pub(crate) fn tick(&mut self) -> PgResult<()> {
        if let Some(reason) = self.restart_pending.take() {
            if self.xact.is_some() {
                log(LOG, format!("pg_reactive: restarting engine transaction ({reason})"));
                self.end()?;
            }
        }
        if self.xact.is_none() {
            self.begin()?;
        }

        let newly_watched = self.process_requests()?;

        let curr = take_snapshot()?;
        let writers = in_progress(&curr)?;
        if !newly_watched.is_empty() && !writers.is_empty() {
            log(
                LOG,
                format!(
                    "pg_reactive: newly watched {newly_watched:?}: hydration waits for \
                     transactions {writers:?}"
                ),
            );
        }
        for name in newly_watched {
            if let Some(t) = self.tables.get_mut(&name) {
                t.unsettled = Some(writers.clone());
            }
        }

        let batch = self.classify(&curr)?;
        let reset = batch.iter().any(|t| {
            t.changes.iter().any(|(relid, op)| {
                matches!(op, CapturedOp::Reset) && self.tables.values().any(|s| s.relid == *relid)
            })
        });

        if reset {
            // The batch is in any snapshot taken after CURR: restart now.
            snapmgr::UnregisterSnapshot(Some(&curr));
            log(LOG, "pg_reactive: restarting engine transaction (truncate or table rewrite)".into());
            self.end()?;
            self.begin()?;
        } else {
            self.advance(&batch)?;
            let x = self.xact.as_mut().expect("in transaction");
            snapmgr::UnregisterSnapshot(Some(&x.prev));
            x.prev = curr;
            for source in self.engine.sources().values() {
                source.borrow_mut().clear_advance_state();
            }
        }

        self.settle_tables()?;
        self.hydrate_ready()?;
        self.check_restart()?;
        Ok(())
    }

    /// Apply queued requests. Returns the tables that became watched.
    fn process_requests(&mut self) -> PgResult<Vec<String>> {
        let mut newly_watched = Vec::new();
        let mut requests = registry::take_requests().into_iter();
        while let Some(req) = requests.next() {
            match req {
                Request::Unsubscribe { id } => {
                    if let Some(s) = self.subs.remove(&id) {
                        if s.hydrated {
                            self.engine.remove_query(&id.to_string());
                        }
                    }
                }
                Request::Subscribe { id, role, ast_json } => {
                    if !registry::exists(id) {
                        continue;
                    }
                    self.building = Some(id);
                    let admitted = match self.admit(role, &ast_json) {
                        Ok(a) => a,
                        Err(e) => {
                            // This one is blamed (contain); the rest wait
                            // for the next tick.
                            registry::requeue_requests(requests.collect());
                            return Err(e);
                        }
                    };
                    self.building = None;
                    match admitted {
                        Ok((ast, tables, metas)) => {
                            for name in &tables {
                                if !self.tables.contains_key(name) {
                                    let meta = metas[name].clone();
                                    self.tables.insert(
                                        name.clone(),
                                        TableState {
                                            relid: meta.relid,
                                            meta: Some(meta),
                                            unsettled: Some(Vec::new()),
                                            has_source: false,
                                        },
                                    );
                                    newly_watched.push(name.clone());
                                }
                            }
                            registry::set_tables(id, tables.clone());
                            self.subs.insert(
                                id,
                                HostSub { ast, tables, hydrated: false, delivered: HashMap::new() },
                            );
                        }
                        Err(msg) => registry::set_status(id, SubStatus::Failed(msg)),
                    }
                }
            }
        }
        self.drop_unused_tables();
        if !newly_watched.is_empty() {
            // Published before CURR is taken (tick step 1).
            reactive_capture::set_watched_relations(&self.watched_relids());
        }
        Ok(newly_watched)
    }

    /// Parse and validate a subscription. Outer error: the transaction is
    /// broken (SPI failure); inner error: the request is invalid.
    #[allow(clippy::type_complexity)]
    fn admit(
        &mut self,
        role: Oid,
        ast_json: &str,
    ) -> PgResult<Result<(Ast, Vec<String>, HashMap<String, Rc<TableMeta>>), String>> {
        let ast = match parse_ast(ast_json) {
            Ok(a) => a,
            Err(e) => return Ok(Err(e)),
        };
        let mut tables = Vec::new();
        ast_tables(&ast, &mut tables);
        let mut metas = HashMap::new();
        for name in &tables {
            let meta = match self.tables.get(name).and_then(|t| t.meta.clone()) {
                Some(m) => m,
                None => match lookup_table(name)? {
                    Ok(m) => Rc::new(m),
                    Err(msg) => return Ok(Err(msg)),
                },
            };
            // The engine reads as superuser; the subscriber must be able to
            // read every table the query touches.
            let allowed = crate::catalog::spi_text_rows(&format!(
                "SELECT pg_catalog.has_table_privilege({role}::pg_catalog.oid, {}::pg_catalog.oid, 'SELECT')",
                meta.relid
            ))?;
            if allowed.first().and_then(|r| r[0].as_deref()) != Some("t") {
                return Ok(Err(format!("permission denied for table {name}")));
            }
            metas.insert(name.clone(), meta);
        }
        if let Err(msg) = validate_ast(&ast, &metas) {
            return Ok(Err(msg));
        }
        Ok(Ok((ast, tables, metas)))
    }

    /// Drain the commit queue against CURR/PREV; requeue what is not yet
    /// visible, return the batch in commit-queue order.
    fn classify(&mut self, curr: &Snapshot) -> PgResult<Vec<CapturedTxn>> {
        let prev = &self.xact.as_ref().expect("in transaction").prev;
        let mut batch = Vec::new();
        let mut pending = Vec::new();
        for txn in reactive_capture::take_queued() {
            if snapmgr::XidInMVCCSnapshot(txn.xid, curr)? {
                // In progress as of CURR (it may still abort).
                if !transam::TransactionIdDidAbort(txn.xid)? {
                    pending.push(txn);
                }
            } else if !transam::TransactionIdDidCommit(txn.xid)? {
                // Aborted after PRE_COMMIT.
            } else if snapmgr::XidInMVCCSnapshot(txn.xid, prev)? {
                batch.push(txn);
            }
            // else: already in PREV (hydrated at a later snapshot).
        }
        self.requeue_wait_ms = if pending.is_empty() {
            0
        } else if self.requeue_wait_ms == 0 || !batch.is_empty() {
            REQUEUE_RETRY_MS
        } else {
            (self.requeue_wait_ms * 2).min(RESTART_INTERVAL_MS)
        };
        reactive_capture::requeue_front(pending);
        Ok(batch)
    }

    fn advance(&mut self, batch: &[CapturedTxn]) -> PgResult<()> {
        let tables: HashMap<Oid, Rc<TableMeta>> = self
            .tables
            .values()
            .filter(|t| t.has_source)
            .filter_map(|t| t.meta.clone().map(|m| (t.relid, m)))
            .collect();
        if tables.is_empty() || batch.is_empty() {
            return Ok(());
        }
        let prev = self.xact.as_ref().expect("in transaction").prev.clone();
        let changes = crate::materialize::materialize(batch, &tables)?;
        if changes.is_empty() {
            return Ok(());
        }
        let engine = &mut self.engine;
        let (completed, row_changes) = with_active(&prev, || {
            let mut out: Vec<RowChange> = Vec::new();
            let completed = engine.advance_streaming(&changes, |rc| out.push(rc.clone()));
            Ok((completed, out))
        })?;
        if !completed {
            // The engine gave up (advance slower than re-hydrating).
            self.restart_pending = Some("advance aborted".into());
            return Ok(());
        }
        // Fold the batch into the delivered results, remembering each touched
        // row's state before it, then publish the net difference: a row the
        // batch removed and re-added (e.g. a Take refill) yields one edit or
        // nothing, not remove+add.
        let mut before: Vec<(i64, RowId, Option<String>)> = Vec::new();
        let mut seen: HashSet<(i64, RowId)> = HashSet::new();
        for rc in &row_changes {
            self.route(rc, &mut before, &mut seen);
        }
        let version = self.next_version();
        let mut removes = Vec::new();
        let mut others = Vec::new();
        for (id, rid, old) in before {
            let new = self.subs.get(&id).and_then(|s| s.delivered.get(&rid)).map(|e| e.1.clone());
            match (old, new) {
                (Some(_), None) => removes.push((id, delta(version, DeltaOp::Remove, &rid, None))),
                (None, Some(row)) => others.push((id, delta(version, DeltaOp::Add, &rid, Some(row)))),
                (Some(old), Some(row)) if old != row => {
                    others.push((id, delta(version, DeltaOp::Edit, &rid, Some(row))))
                }
                _ => {}
            }
        }
        removes.extend(others);
        registry::publish(removes);
        Ok(())
    }

    fn settle_tables(&mut self) -> PgResult<()> {
        let prev = &self.xact.as_ref().expect("in transaction").prev;
        for t in self.tables.values_mut() {
            if let Some(xids) = &t.unsettled {
                let mut done = true;
                for &xid in xids {
                    if snapmgr::XidInMVCCSnapshot(xid, prev)? {
                        done = false;
                        break;
                    }
                }
                if done {
                    t.unsettled = None;
                }
            }
        }
        Ok(())
    }

    /// Build and hydrate every subscription whose tables are settled, at
    /// PREV, diffing against what it already delivered.
    fn hydrate_ready(&mut self) -> PgResult<()> {
        let ready: Vec<i64> = self
            .subs
            .iter()
            .filter(|(_, s)| !s.hydrated)
            .filter(|(_, s)| s.tables.iter().all(|t| self.tables[t].unsettled.is_none()))
            .map(|(&id, _)| id)
            .collect();
        if ready.is_empty() {
            return Ok(());
        }
        let prev = self.xact.as_ref().expect("in transaction").prev.clone();
        let version = self.next_version();
        // Published together (one version, one wakeup), including when a
        // later subscription fails: `delivered` already assumes them sent.
        let mut deltas = Vec::new();
        let mut activated = Vec::new();
        let r = self.hydrate_each(&ready, &prev, version, &mut deltas, &mut activated);
        registry::publish(deltas);
        for id in activated {
            if registry::status(id) == Some(SubStatus::Pending) {
                registry::set_status(id, SubStatus::Active);
            }
        }
        r
    }

    fn hydrate_each(
        &mut self,
        ready: &[i64],
        prev: &Snapshot,
        version: i64,
        deltas: &mut Vec<(i64, Delta)>,
        activated: &mut Vec<i64>,
    ) -> PgResult<()> {
        for &id in ready {
            self.building = Some(id);
            let tables = self.subs[&id].tables.clone();
            for name in &tables {
                self.ensure_source(name)?;
            }
            let spec = QuerySpec { query_id: id.to_string(), ast: self.subs[&id].ast.clone() };
            let engine = &mut self.engine;
            let results = with_active(prev, || Ok(engine.add_queries(std::slice::from_ref(&spec))))?;
            self.building = None;

            let mut fresh: HashMap<RowId, (u32, String)> = HashMap::new();
            for rc in results.iter().flat_map(|r| r.changes.iter()) {
                if rc.is_hidden || rc.change_type != ChangeType::Add {
                    continue;
                }
                let (rid, json) = self.row_ids(rc);
                let e = fresh.entry(rid).or_insert((0, String::new()));
                e.0 += 1;
                e.1 = json.expect("hydration adds carry rows");
            }
            let sub = self.subs.get_mut(&id).expect("ready sub");
            // Diff against what was delivered (empty for a new subscription);
            // removes first, then in key order, for a deterministic stream.
            let mut diff: Vec<(DeltaOp, &RowId, Option<String>)> = Vec::new();
            for rid in sub.delivered.keys() {
                if !fresh.contains_key(rid) {
                    diff.push((DeltaOp::Remove, rid, None));
                }
            }
            for (rid, (_, row)) in &fresh {
                match sub.delivered.get(rid) {
                    None => diff.push((DeltaOp::Add, rid, Some(row.clone()))),
                    Some((_, old)) if old != row => diff.push((DeltaOp::Edit, rid, Some(row.clone()))),
                    Some(_) => {}
                }
            }
            diff.sort_by(|a, b| {
                (a.0 != DeltaOp::Remove, a.1).cmp(&(b.0 != DeltaOp::Remove, b.1))
            });
            deltas.extend(diff.into_iter().map(|(op, rid, row)| (id, delta(version, op, rid, row))));
            sub.delivered = fresh;
            sub.hydrated = true;
            activated.push(id);
        }
        Ok(())
    }

    fn ensure_source(&mut self, name: &str) -> PgResult<()> {
        let t = self.tables.get_mut(name).expect("subscribed table");
        if t.meta.is_none() {
            match lookup_table(name)? {
                Ok(m) => {
                    if m.relid != t.relid {
                        // Dropped and re-created: same name, new relation.
                        t.relid = m.relid;
                        reactive_capture::set_watched_relations(&self.watched_relids());
                        return Err(Box::new(PgError::error(format!(
                            "pg_reactive: table \"{name}\" was re-created"
                        ))));
                    }
                    t.meta = Some(Rc::new(m));
                }
                Err(msg) => return Err(Box::new(PgError::error(format!("pg_reactive: {msg}")))),
            }
        }
        if !t.has_source {
            let meta = t.meta.clone().expect("meta loaded above");
            let source: Rc<std::cell::RefCell<dyn Source>> =
                Rc::new(std::cell::RefCell::new(PgSource::new(meta)));
            self.engine.register_source(source);
            t.has_source = true;
        }
        Ok(())
    }

    /// Release the long transaction when someone waits for a lock we hold
    /// (DDL on a subscribed table), or periodically.
    fn check_restart(&mut self) -> PgResult<()> {
        let x = self.xact.as_ref().expect("in transaction");
        if pg_clock::mono_ms() - x.started_ms >= RESTART_INTERVAL_MS {
            self.restart_pending = Some("periodic".into());
            return Ok(());
        }
        // A waiter conflicting with our AccessShareLocks can only want
        // AccessExclusiveLock (DDL). `LockHasWaiters` cannot be used: our
        // relation locks are fast-path locks.
        let relids: Vec<String> =
            self.tables.values().filter(|t| t.has_source).map(|t| t.relid.to_string()).collect();
        if relids.is_empty() {
            return Ok(());
        }
        let rows = crate::catalog::spi_text_rows(&format!(
            "SELECT 1 FROM pg_catalog.pg_locks WHERE NOT granted AND locktype = 'relation' \
             AND database = (SELECT oid FROM pg_catalog.pg_database \
                             WHERE datname = pg_catalog.current_database()) \
             AND relation IN ({}) LIMIT 1",
            relids.join(",")
        ))?;
        if !rows.is_empty() {
            self.restart_pending = Some("lock waiter".into());
        }
        Ok(())
    }

    // -----------------------------------------------------------------
    // Result routing
    // -----------------------------------------------------------------

    /// (row id, row JSON) of a row change, columns in declared order.
    fn row_ids(&self, rc: &RowChange) -> (RowId, Option<String>) {
        let meta = self.tables.get(&*rc.table).and_then(|t| t.meta.clone());
        let obj = |row: &Row, cols: &mut dyn Iterator<Item = &str>| {
            let mut m = serde_json::Map::new();
            for c in cols {
                if let Some(v) = row.get(c) {
                    m.insert(c.to_string(), value_to_json(v));
                }
            }
            serde_json::Value::Object(m).to_string()
        };
        let sorted_keys = |row: &Row| {
            let mut k: Vec<String> = row.keys().map(|k| k.to_string()).collect();
            k.sort();
            k
        };
        let key = match &meta {
            Some(m) => obj(&rc.row_key, &mut m.primary_key.iter().map(String::as_str)),
            None => obj(&rc.row_key, &mut sorted_keys(&rc.row_key).iter().map(String::as_str)),
        };
        let row = rc.row.as_ref().map(|r| match &meta {
            Some(m) => obj(r, &mut m.columns.iter().map(|c| &*c.name)),
            None => obj(r, &mut sorted_keys(r).iter().map(String::as_str)),
        });
        ((rc.table.to_string(), key), row)
    }

    /// Fold one engine row change into its subscription's delivered result
    /// (refcounted: a row reached through several paths is delivered once).
    /// The first touch of a row records its prior state in `before`.
    fn route(
        &mut self,
        rc: &RowChange,
        before: &mut Vec<(i64, RowId, Option<String>)>,
        seen: &mut HashSet<(i64, RowId)>,
    ) {
        if rc.is_hidden {
            return;
        }
        let Ok(id) = rc.query_id.parse::<i64>() else { return };
        let (rid, row) = self.row_ids(rc);
        let Some(sub) = self.subs.get_mut(&id) else { return };
        if seen.insert((id, rid.clone())) {
            before.push((id, rid.clone(), sub.delivered.get(&rid).map(|e| e.1.clone())));
        }
        match rc.change_type {
            ChangeType::Add => {
                let e = sub.delivered.entry(rid).or_insert((0, String::new()));
                e.0 += 1;
                e.1 = row.unwrap_or_default();
            }
            ChangeType::Remove => match sub.delivered.get_mut(&rid) {
                Some(e) if e.0 > 1 => e.0 -= 1,
                Some(_) => {
                    sub.delivered.remove(&rid);
                }
                None => log(WARNING, format!("pg_reactive: remove of undelivered row {}", rid.1)),
            },
            ChangeType::Edit => {
                let e = sub.delivered.entry(rid).or_insert((1, String::new()));
                e.1 = row.unwrap_or_default();
            }
            ChangeType::Child => {}
        }
    }
}

fn delta(version: i64, op: DeltaOp, rid: &RowId, row: Option<String>) -> Delta {
    Delta { version, op, table: rid.0.clone(), row_key: rid.1.clone(), row }
}
