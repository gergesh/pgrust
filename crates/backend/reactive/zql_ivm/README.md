# zql_ivm

Incremental view maintenance (IVM) engine for live queries: a Rust port of
[Rocicorp Zero](https://github.com/rocicorp/mono)'s ZQL IVM
(`packages/zql/src/ivm`, `packages/zql/src/{builder,planner,query}`) and its
SQLite source layer (`packages/zqlite`), vendored into pgrust as the core of
reactive (subscribable) queries.

## Origin

- Upstream repository: https://github.com/kartikparsoya-eng/mono-better
  (a fork of `rocicorp/mono`)
- Branch: `rust-cvr-v1.0.0`
- Commit: `a15654e2d23ef52138d1f0ad8d08275f20d191fc`
- Path: `packages/rust-ivm` (crate `rust-ivm`, lib `rust_ivm`), plus a few
  items from `packages/rust-cvr` (see below)
- License: Apache License 2.0 (see `LICENSE` in this directory). Zero itself is
  Apache-2.0, copyright Rocicorp. This directory is Apache-2.0 licensed code
  distributed as part of the AGPL-3.0 pgrust project; see pgrust's root
  `NOTICE`.

Upstream design notes that are not vendored here (`DESIGN.md`,
`PORT-AUDIT.md`, `PARITY-CONTRACT.md`, `RUST-DRIFT-LEDGER.md`, the
`agentic/` oracle and fuzz tooling) are available at the commit above.

## Local modifications

- Renamed the crate/lib to `zql_ivm`; tests import `zql_ivm::…`.
- Removed the host binaries (`src/bin/server.rs`, `src/bin/replay.rs`) and
  their `tiny_http` dependency. `src/replay.rs` (fixture replay library code,
  including `json_to_ast`, the Zero wire-format AST parser) is kept.
- Dropped the `rust-cvr` dependency (it pulls in sqlx/tokio/OpenTelemetry).
  The three items the engine used are inlined under `src/shared/`:
  `string_compare` (verbatim) and the `h64` / `rowIDString` /
  `rowIDSignatureUnit` row-set signature hash (reduced: no RowID struct, no
  per-thread memo). `query/ttl.rs`'s cross-check test against rust-cvr's TTL
  port became a fixed-value test.
- Replaced the OpenTelemetry instruments in `src/otel_metrics.rs` with no-op
  hooks of the same signatures (dropped the `opentelemetry` dependency).
- `rusqlite` links the system `libsqlite3` (no `bundled` feature, no wal2
  fork); `build.rs` (empty upstream) is not vendored.
- Removed benches (criterion) and the dhat/pprof-based profiling harnesses
  (`tests/advance_leak_profile.rs`, `tests/advance_leak_realpath.rs`,
  `tests/clone_density_test.rs` + `tests/support/clone_density_fixture.rs`).
- Test data moved from `agentic/{fixtures,parity,oracle}` to
  `testdata/{fixtures,parity,oracle}` (only the JSON the tests read).
- `tests/advance_fixture_replay_test.rs` is `#[ignore]`d: it drives the
  upstream NAPI addon through node scripts that are not vendored.
- `tests/take_bound_fuzz_test.rs` treats an advance that returns
  aborted/reset (the wall-clock "advancement-timeout" circuit breaker, which
  fires on a loaded machine) as the end of that configuration instead of
  comparing now-stale client state.
- `ivm/memory_source.rs`: `apply_source_overlays` and
  `HistoricalOverlayContext` widened from `pub(crate)` to `pub` so
  pg_reactive's `PgSource` can reuse the advance overlay merge.
- `builder/builder.rs`: removed four dead `let _ = std::env::var("IVM_TRACE")`
  reads. The remaining raw time/env/fs/once/sync sites are ledgered in
  `crates/_support/seams_init/tests/lint-determinism.allow`
  (`DST-REVIEW(zql-ivm-vendor)` rows), and the three `thread_local!` blocks
  (`advance_gate.rs`, `planner/planner_debug.rs`, `perf_trace.rs`) are
  classified in the TLS census in `crates/backend/access/session/src/tests.rs`.
- Added `tests/host_api_test.rs` (the embedding surface: `Engine` +
  `MemorySource` + wire-format AST JSON, hydrate and advance).

## SQLite coupling

`sqlite/` (the zqlite `TableSource`, cost model, query builder),
`snapshotter/` (wal2 `BEGIN CONCURRENT` snapshot leapfrogging over
`_zero.changeLog2`), `Engine::{advance_to_head_stream, start_advance,
finish_advance, set_cost_model_conn}`, `MemorySource::set_db_path` and
`Source::set_snapshot_db` exist to serve Zero's SQLite replica. pgrust will
feed the engine from its own tables through a custom `Source`; this coupling
is slated for removal.
