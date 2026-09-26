# Reactive pgrust: live queries via an embedded Zero IVM engine

Status: in progress (bookmark `reactive-ivm`). This document is the shared
contract between the workstreams below; keep it current when an interface
changes.

## Goal

Clients subscribe to a query and receive the initial result followed by
incremental row changes as other transactions commit. Maintenance is truly
incremental (no re-running the query), runs **inside the pgrust process**, and
reads pgrust's own tables (no second copy of the data, no SQLite, no logical
replication).

Prior art: Rocicorp Zero (ZQL IVM, Apache-2.0), Rindle (Zero's engine in Rust,
unreleased), Jazz 2 / groove (DBSP-style). We embed a Rust port of Zero's IVM:
`crates/backend/reactive/zql_ivm`, vendored from
github.com/kartikparsoya-eng/mono-better (`packages/rust-ivm`, Apache-2.0).

## How Zero's engine consumes a database

- A query is a ZQL AST (`zql_ivm::builder::ast::Ast`, JSON-serializable): one
  root table, `where` conditions (simple comparisons, and/or, correlated
  `EXISTS`/`NOT EXISTS` subqueries), `orderBy`, `limit`, `start`, and
  `related` subqueries (tree-shaped results).
- The engine builds an operator graph (Filter, Join, Exists, Take, Skip,
  FanOut/FanIn, ...) rooted at one `Source` per table
  (`zql_ivm::ivm::source::Source`).
- **Hydrate**: operators `fetch` from sources (ordered, constrained, with a
  start bound). Output: `RowChange`s (normalized rows: table + primary key +
  row).
- **Advance**: the host pushes `SourceChange::{Add, Remove, Edit{row, old_row}}`
  into sources; operators may `fetch` again (e.g. Take refilling a top-N,
  Exists checking children). Output: incremental `RowChange`s.
- **Consistency rule**: while a batch of changes is pushed, source reads must
  observe *the database state before the batch* plus the changes of the batch
  already pushed (the "overlay", see `applied_changes` in
  `sqlite/table_source.rs`). Zero implements "state before the batch" with a
  pinned SQLite snapshot (PREV); we use a pinned MVCC snapshot.

## Architecture

```
 backend threads (sessions)                         reactive engine thread (bgworker)
 ─────────────────────────                          ─────────────────────────────────
 heap_insert/update/delete ──tap──▶ capture          loop:
   (only watched relations)          per-xact buf      wait latch
                                     (subxact-aware)   take CURR snapshot
 PRE_COMMIT xact callback ─────────▶ COMMIT QUEUE ──▶  batch = queued txns visible in CURR
 ABORT / ABORT_SUB: drop buffer      (global)            and not in PREV (commit order)
                                                       materialize rows by TID (SnapshotAny)
 SQL: reactive.subscribe(...) ─req─▶ REGISTRY ───────▶ engine.advance(batch) with PgSource
      reactive.poll(...)     ◀─deltas── (global) ◀───  reading PREV + overlay (SPI)
      reactive.unsubscribe()       SetLatch(backend)   PREV := CURR; hydrate new subs
```

### 1. Capture (workstream C) — `crates/backend/reactive/reactive_capture` + `reactive_seams`

Status: implemented.

- One `tap!` (`reactive_seams::capture_change(relid, op)`), always called
  through `reactive_seams::capture`, which first checks the global
  `reactive_seams::CAPTURE_ACTIVE` flag (one relaxed load when nothing is
  watched). Call sites:
  - `heapam/src/dml.rs` via its `capture_change` helper (which also skips
    TOAST relations and relations created by the current transaction, such as
    a rewrite's transient heap): `heap_insert` (not for speculative inserts
    or `HEAP_INSERT_NO_LOGICAL` rewrite inserts), `heap_multi_insert` (COPY,
    every TID), `heap_update` (old + new TID, HOT included), `heap_delete`,
    and `heap_finish_speculative`. A speculative insert is therefore
    captured only when it is confirmed; `INSERT ... ON CONFLICT` that hits a
    conflict ends in `heap_abort_speculative` and is never captured, so no
    cancel step is needed.
  - `Reset`: TRUNCATE (`ExecuteTruncateGuts`, once per truncated heap,
    including leaf partitions) and `commands_cluster::finish_heap_swap`, the
    single swap point of ALTER TABLE rewrite, CLUSTER, VACUUM FULL, and
    REFRESH MATERIALIZED VIEW. REFRESH ... CONCURRENTLY does ordinary DML on
    the matview and is captured row by row.
  - Taps receive only plain data: relation OID, op, TIDs. No tuples, no
    detoasting, no catalog access on the writer's hot path.
- The tap checks a global sorted `RwLock<Vec<Oid>>` of watched relations set
  by the engine thread.
- Per-backend (thread_local) buffer of `(SubTransactionId, relid, op)`, kept
  sorted by subxact id, so a subxact and its descendants are always a suffix.
  `RegisterXactCallback`/`RegisterSubXactCallback` are registered lazily on
  the first captured change in a thread (callbacks are per-thread in pgrust).
  - `ABORT_SUB`: truncate the suffix of that subxact (and its children).
  - `COMMIT_SUB`: re-tag the suffix to the parent subxact.
  - `PRE_COMMIT` / `PRE_PREPARE`: fold the buffer (see below) and push
    `CapturedTxn { xid: top-level xid, seq, changes }` onto the global commit
    queue. Transactions are queued only while an engine latch is registered.
    The engine is woken (`SetLatch`) at the end of a transaction that queued
    something, i.e. at `COMMIT` / `PREPARE` / `ABORT`: the commit is visible
    by then, whereas a wake at PRE_COMMIT would find nothing applicable and
    the engine would sleep until its next timed tick. `COMMIT` / `PREPARE`
    also publish any changes that arrive after our PRE_* callback, which is
    normally none. A prepared
    transaction is queued at PREPARE and becomes visible at COMMIT PREPARED,
    or aborts at ROLLBACK PREPARED.
  - `ABORT`: drop the buffer. A transaction already queued can still abort
    after PRE_COMMIT, or its backend can die before the commit record. The
    engine must drop a queued txn once it is neither in progress nor
    committed (`!TransactionIdIsInProgress && !TransactionIdDidCommit`).
    `TransactionIdDidAbort` alone misses the crash case.
  - `PARALLEL_*` events: drop the buffer. Parallel workers cannot write to
    watchable relations: heapam allows worker inserts only into relations
    created in the same transaction.
- **Folding** (per transaction, per relation): insert t1 + update t1→t2 =
  insert t2; insert + delete = nothing; update a→b + update b→c = update
  a→c; update a→b + delete b = delete a. Any `Reset` of a relation replaces
  all of that relation's row changes in the txn with a single `Reset`,
  because pre-reset TIDs name discarded storage. After folding, every
  `old_tid` names a version that existed before the transaction, and every
  new TID names the transaction's final version.
- Ordering argument: two transactions touching the same row are serialized by
  row locks, and locks are released after the commit becomes visible
  (`proc_array_end_transaction` precedes lock release), so the second one's
  PRE_COMMIT is enqueued after the first is visible. Queue order therefore
  respects the order of conflicting commits; non-conflicting ones commute.
- **Engine handshake when it starts watching a relation**: call
  `set_watched_relations`, then wait out the relation's in-flight writers
  (for example, take and release a `ShareLock` on it; writers hold
  RowExclusiveLock until transaction end), and only then take the hydration
  snapshot. A writer that modified the table before the watch was published
  captured nothing, so its commit must already be in that snapshot.
- Debug mode: running the server with `PGRUST_REACTIVE_CAPTURE_DEBUG=1`
  watches every relation with OID >= 16384 and LOGs each published
  transaction, for example `reactive capture: xid 757 seq 3, 2 change(s):
  16384:insert(0,4) 16384:insert(0,7)`. The message says
  `(no engine, not queued)` when no engine latch is registered.
- Not captured: non-heap AMs (pgrcolumnar), and relations created in the
  current transaction.

Public API (consumed by the engine thread). `CapturedOp` is defined in
`reactive_seams` and re-exported by `reactive_capture`:

```rust
pub enum CapturedOp {
    Insert { tid: ItemPointerData },
    Update { old_tid: ItemPointerData, new_tid: ItemPointerData },
    Delete { old_tid: ItemPointerData },
    Reset,                         // truncate / rewrite: engine resyncs the table
}
pub struct CapturedTxn { pub xid: TransactionId, pub seq: u64, pub changes: Vec<(Oid, CapturedOp)> }

pub fn set_watched_relations(relids: &[Oid]);      // engine thread; toggles CAPTURE_ACTIVE
pub fn set_engine_latch(handle: LatchHandle);      // who to wake on PRE_COMMIT; queueing starts
pub fn take_queued() -> Vec<CapturedTxn>;          // engine thread; drains in seq order
pub fn requeue_front(txns: Vec<CapturedTxn>);      // not yet visible -> retry next tick
pub fn detach_engine();                            // engine exit: unwatch all, drop latch + queue
```

### 2. Engine host (workstream D) — `crates/contrib/pg_reactive`

As built (module map in `src/lib.rs`):

- Extension crate following `crates/contrib/tcn` (SQL functions via
  `dfmgr::register_builtin_library`) and `crates/backend/postmaster/janitor`
  (DB-connected bgworker, latch loop, error containment). `pg_init` registers
  the worker when preloaded (`shared_preload_libraries` or
  `preload_contrib = 'pg_reactive'`); without preload the SQL functions fail
  with "the engine is not running". One engine thread per cluster, connected
  to database `reactive.database` (default `postgres`; a PGC_SIGHUP custom
  GUC read once at preload — pgrust refuses custom PGC_POSTMASTER GUCs).
  Worker restart delay after an error exit: 5 s.
- The `zql_ivm::Engine` is `!Send` (Rc/RefCell) and lives only on the engine
  thread (`host.rs`). Everything crossing threads is owned `Send` data
  (`registry.rs`).
- **Snapshots (M1)**: the engine thread keeps one long-running read
  transaction; PREV and CURR are registered snapshots inside it
  (`GetLatestSnapshot` + `RegisterSnapshot`). This pins xmin, which also keeps
  the dead tuple versions referenced by captured TIDs alive. A **restart**
  (commit, new transaction, fresh engine, re-hydrate every subscription, emit
  the diff against what each subscription already delivered) handles:
  `Reset{relid}` (TRUNCATE/rewrite), errors or panics in the engine, an
  advance the engine aborts (slower than re-hydrating), a lock waiter on a
  subscribed table (DDL; checked every tick via `pg_locks` — our relation
  locks are fast-path locks, so `LockHasWaiters` cannot be used), and every
  60 s. The new transaction first re-locks (AccessShareLock) every watched
  table, *then* takes PREV and re-reads the catalog, so the DDL it restarted
  for is included in both.
  **M2**: carry PREV across short transactions by holding the xmin horizon
  (replication-slot style) and rebuilding snapshots from saved
  (xmin, xmax, xip) like snapbuild's historic snapshots.
- **Tick** (`Host::tick`): apply subscribe/unsubscribe requests (newly
  watched tables are published to capture here); take CURR; *then* drain the
  commit queue (a transaction visible in CURR enqueued at PRE_COMMIT, before
  its commit, so it is in the drained queue); split it into the batch
  (committed, visible in CURR, in progress in PREV), in progress in CURR
  (requeued), and dropped (aborted, or already visible in PREV — possible
  right after a restart). Materialize the batch by TID with `SnapshotAny`
  (`materialize.rs`; capture already folds each transaction to one op per
  row; per transaction and table removes are pushed before edits and adds; an
  update that changes the primary key becomes Remove + Add; a no-op update is
  dropped); `engine.advance_streaming` with PREV active; route the row
  changes; `PREV := CURR`; hydrate subscriptions that are ready.
- **New-table fence** (instead of capture's "take and release a ShareLock"
  suggestion, which would block the engine thread): a writer that wrote a
  table before it was watched captured nothing. CURR is taken after the watch
  is published, so every such writer is either visible in CURR or in CURR's
  xip. The table is *settled* — may be hydrated — once none of those xids is
  in progress in PREV. Subscriptions wait (subscribe blocks, 60 s timeout)
  until all their tables are settled. Consequence: a subscription to a new
  table waits for every transaction that held an xid when it was requested
  (including idle-in-transaction sessions); `subscribe` refuses to run in a
  transaction that has an xid (it would wait for itself).
- **PgSource** (`pg_source.rs`) implements `zql_ivm::ivm::source::Source`:
  a port of `sqlite/table_source.rs` whose `fetch` compiles `FetchRequest` →
  SQL (`sql_builder.rs`, port of `sqlite/query_builder.rs`) and runs it
  through read-only SPI under the active PREV snapshot, then merges the
  `applied_changes` overlay with zql_ivm's own `apply_source_overlays` (made
  `pub` for this). `push` never writes. SQL generation differs from SQLite so
  SQL results agree with the engine's `compare_values`: values are inlined as
  typed literals (`E'...'` strings; no `$n` params, no plan caching yet),
  NULL sorts lowest (`ASC NULLS FIRST` / `DESC NULLS LAST`), collatable
  columns order and range-compare under `COLLATE "C"`, SQLite `IS` becomes
  `IS [NOT] DISTINCT FROM`, `IN` over a JSON array becomes an inline list,
  ILIKE is `lower() LIKE lower()`. Condition operators and column names are
  validated (whitelist / catalog) at subscribe time. M3: direct heap/btree
  scans instead of SPI.
- Errors inside `fetch` cannot cross the `Source`/`Input` traits: they unwind
  with a `Box<PgError>` payload; the host catches it at the engine boundary
  (re-raising thread-exit payloads), aborts the transaction, fails the
  subscription being built (if any), and restarts.
- **Value mapping** (`values.rs`; `zql_ivm::ivm::data::Value` =
  Null/Bool/F64/Str/Json, JS semantics like Zero): bool→Bool;
  int2/int4/int8/float4/float8/numeric/oid→F64 (int8/numeric outside ±2^53
  is an error); json/jsonb→parsed JSON (scalars become scalars);
  timestamp/timestamptz/date→F64 epoch milliseconds (±infinity → ±Infinity);
  everything else→Str via the type's output function. The reverse mapping
  renders literals typed for the compared column (epoch ms → `timestamp
  'epoch' + n * interval '1 millisecond'`). Subscribed tables must be plain
  heap tables with a primary key; AST table names resolve like unqualified
  names (`to_regclass`, the engine's search_path).
- **Registry**: global `pgsync::Mutex` state (janitor `registry.rs`
  pattern): subscriptions `{id, owner procno, status, delta queue}` and
  pending requests. Backends wake the engine with its proc latch, the engine
  wakes owners with `SetLatch(LatchHandle::proc(procno))`. Subscriptions are
  dropped at owner exit (`before_shmem_exit`); only the owning session can
  poll or unsubscribe. The engine checks `has_table_privilege(subscriber,
  table, 'SELECT')` for every table a query reads (it reads as superuser).
- **Result delivery**: the host keeps, per subscription, the delivered result
  (row → refcount + row JSON). Rows reached only through EXISTS/NOT EXISTS
  subqueries (`zsubq_` aliases, `RowChange::is_hidden`) are not delivered. A
  row reached through several paths (`related` subqueries) is delivered once
  (refcounted). The deltas of one batch are the *net* change of the delivered
  result (a Take refill that removes and re-adds a row yields nothing or one
  edit), removes first, and share one `version`; hydration and restart
  diffs are published the same way, in key order.

SQL API (schema `reactive`, created by `CREATE EXTENSION pg_reactive`; the C
entry points `reactive._subscribe(text)` / `reactive._poll(bigint, int)`
speak text, SQL wrappers give the jsonb signatures):

```sql
-- Returns the subscription id once the engine has hydrated the query (errors
-- in the query are raised here); the hydration rows are delivered through
-- poll().
reactive.subscribe(query jsonb) returns bigint             -- ZQL AST
reactive.subscribe_sql(query text) returns bigint          -- SQL subset (workstream E)
reactive.poll(sub_id bigint default null, timeout_ms int default 0)
  returns table(sub_id bigint, version bigint, op text, tbl text, row_key jsonb, row jsonb)
  -- op: 'add' | 'remove' (row is NULL) | 'edit' (row is the new row).
  -- sub_id NULL: every subscription of this session. A subscription that
  -- failed later (e.g. its table was dropped) raises its error here, once.
reactive.unsubscribe(sub_id bigint) returns void
reactive.subscriptions()                                   -- every live subscription (all sessions)
  returns table(sub_id bigint, owner_pid int, tables text, status text, pending bigint)
  -- status: 'pending' (hydrating) | 'active' | 'failed'; pending = unpolled deltas
```

There is no `reset` op: TRUNCATE, table rewrites and every other restart
emit the diff (removes/adds/edits) against the delivered result instead.
An edit never changes the primary key: a key change is delivered as a
remove of the old key plus an add of the new one, so `row_key` always
identifies the row the op applies to. `poll` blocks (interruptibly) up to `timeout_ms` until the
first delta is pending, then returns everything pending.
M2: push an asynchronous NotificationResponse (`'A'`, channel `reactive`,
payload = sub id) to idle clients via a tap next to the notify check in
`ProcessClientReadInterrupt` (`crates/backend/tcop/postgres/src/lib.rs:883`).

Test: `crates/contrib/pg_reactive/tests/e2e.sh` (see the script header;
`tests/e2e.sql` is the scenario, `tests/e2e.expected` the reviewed output).
Every step checks that the result folded from deltas equals re-running the
query. `tests/stress.sh` is the differential version: concurrent writer
sessions of random DML (rollbacks, savepoints, primary-key updates, COPY,
TRUNCATE, deadlocks) with a subscription added mid-run; after quiescence the
folded result of every subscription must equal re-running its query.

### 3. SQL front end (workstream E) — in `pg_reactive`

`subscribe_sql` (`src/sql_frontend.rs`) parses the text with pgrust's raw
parser (`gram_core::raw_parser`) and translates the parse tree to the Zero
wire AST that `reactive.subscribe` takes. Table metadata (primary key, column
kinds, `attnotnull`) comes from `catalog::lookup_table`, the resolution
PgSource uses. Supported grammar:

```text
query   := SELECT targets FROM table [alias] [WHERE cond]
           [ORDER BY col [COLLATE "C"] [ASC|DESC] [NULLS FIRST|LAST], ...]
           [LIMIT n | LIMIT ALL]
targets := * | alias.* | col, ...          (ignored: results are whole rows)
cond    := cond AND cond | cond OR cond | NOT cond | (cond)
         | col op literal | literal op col   op: = <> != < <= > >=
         | col IS [NOT] NULL | col [NOT] [I]LIKE 'pattern'
         | col [NOT] IN (literal, ...) | boolcol
         | [NOT] EXISTS (SELECT ... FROM child [alias]
                         WHERE child.c = parent.c [AND ...] [AND cond])
literal := number | 'string' | TRUE | FALSE | NULL
```

The table may be qualified only with `public` (the engine resolves AST table
names as one identifier). EXISTS correlations are a top-level AND of
equalities with the immediately enclosing table; EXISTS nests. NOT is pushed
down to the leaves. ORDER BY gets the primary key appended for a total order.

Rules that keep "folded result == fresh SQL query" (anything that could
diverge is rejected, not approximated):

- **NULL comparisons**: the engine's simple predicates are false whenever
  the column value or literal is NULL for every operator but IS / IS NOT
  (`!=`, NOT LIKE, NOT IN included), which is a WHERE clause's treatment of
  unknown. `NULL` inside an IN list is rejected (SQL `x NOT IN (.., NULL)` is
  never true).
- **NULL ordering**: the engine sorts NULL lowest (ASC NULLS FIRST, DESC
  NULLS LAST), the opposite of Postgres' default. An ORDER BY column must be
  NOT NULL or spell out the engine's placement.
- **Text ordering**: the engine compares strings bytewise, so ORDER BY and
  `< <= > >=` on text/varchar/name need an explicit `COLLATE "C"`. Types the
  engine sees as their text output (uuid, enums, bpchar, ...) allow only
  `=`, `<>`, IN and IS NULL.
- **Literal typing**: literals are typed by their column like Postgres'
  untyped literals (`votes > '5'`, `done = 'yes'`); a mismatch is an error.
  date/timestamp columns (epoch milliseconds in the engine) allow only IS NULL
  and ORDER BY; json columns only IS NULL.

Rejected with `feature_not_supported` naming the construct: joins,
subqueries in FROM or the select list, GROUP BY/HAVING, aggregates,
DISTINCT, window functions, OFFSET, CTEs, set operations, function calls,
casts, `$n` parameters, BETWEEN, IS DISTINCT FROM, SIMILAR TO, ANY/ALL,
IN (subquery), column-to-column comparisons outside EXISTS correlations.
Known remaining divergences: ILIKE case folding (engine regex vs locale
`lower()`), non-deterministic collations for `=`, uuid/enum literals must be
in canonical output form, float NaN ordering.

### 4. Demo + bridge (workstream F) — `crates/contrib/pg_reactive/demo`

Bun + TypeScript: a WebSocket server that owns one pg connection per browser
client, subscribes with `reactive.subscribe_sql`, long-polls `reactive.poll`,
and forwards changes; plus a static page showing a live-updating list with a
form to insert/update/delete rows (writes go through ordinary SQL).

### 5. Verification (workstream G)

- `zql_ivm`'s own test suite (vendored).
- Unit tests in `reactive_capture` (subxact/abort handling).
- An e2e test in the style of
  `crates/backend/commands/matview/tests/refresh_freeze_e2e.rs` (initdb, start
  server, psql): subscribe, run DML in other sessions, assert deltas.
- Differential fuzz: random DML across sessions (incl. rollbacks, savepoints,
  concurrent writers, COPY, truncate); after quiescence the result folded from
  deltas must equal re-running the query (the Zero/Rindle
  "view-after-write == fresh-query" invariant).

## Known limitations / follow-ups

- pgrcolumnar tables are not captured (heap only).
- wasm build: `zql_ivm` currently links rusqlite (system SQLite) for code paths
  we don't use; cut it before adding the crates to the wasm lane.
- Row-level security is not applied to subscriptions yet (planned: append the
  subscriber's RLS predicates to the AST).
- One engine thread and one database per cluster.
- Engine host (M1): every restart (DDL on a subscribed table, TRUNCATE, an
  engine error, and every 60 s) re-hydrates *all* subscriptions; fetches go
  through SPI with inlined literals (parse/plan per fetch); the host keeps a
  copy of every subscription's delivered result; a subscription to a table
  not yet watched waits for all transactions that held an xid at request
  time (60 s timeout). Column privileges are not checked (table SELECT is).
