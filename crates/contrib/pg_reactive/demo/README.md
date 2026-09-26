# pg_reactive demo: live issues board

A browser page whose panels are live queries on pgrust. A small Bun server
(`bridge.ts`) holds one database session per browser tab, subscribes with
`reactive.subscribe_sql`, long-polls `reactive.poll`, and forwards each poll
result over a WebSocket. The page folds the normalized row changes into a
local store and renders from it. Writes from the page are ordinary SQL.

```
browser tab ──ws──▶ bridge.ts ── dedicated session ──▶ reactive.subscribe_sql / poll / unsubscribe
            ◀─────  (one "changes" message per poll)
            ──ws──▶ bridge.ts ── write pool ─────────▶ INSERT / UPDATE / DELETE on issue, comment
```

## Run against pgrust

Requires [Bun](https://bun.sh) and a pgrust build with the `pg_reactive`
extension. PostgreSQL 18 client tools provide `initdb` and `psql`, as in the
top-level README.

```bash
export PGRUST_PGSHAREDIR="$(brew --prefix postgresql@18)/share/postgresql"
export PGRUST_TZDIR="$PGRUST_PGSHAREDIR/timezone"
initdb -D /tmp/reactive-demo --no-locale --encoding UTF8 -U postgres

ulimit -s 65520
RUST_MIN_STACK=33554432 ./target/debug/postgres -D /tmp/reactive-demo \
  -k /tmp -p 5432 -c listen_addresses= -c io_method=sync -c max_stack_depth=60000 \
  -c shared_preload_libraries=pg_reactive
```

In another terminal, from this directory:

```bash
psql -h /tmp -p 5432 -U postgres -f schema.sql   # CREATE EXTENSION pg_reactive + tables + seed
bun install                                      # dev-only type packages
bun run bridge.ts                                # http://localhost:3000
```

Open http://localhost:3000 in two tabs; changes made in one appear in the
other. `schema.sql` drops and reseeds the tables, so rerun it to reset.

Environment: `PGHOST` (default `/tmp`; a path means a unix socket),
`PGPORT` (5432), `PGUSER` (`postgres`), `PGDATABASE` (`postgres`),
`PGPASSWORD`, `PORT` (bridge HTTP port, 3000), `POLL_MS` (the `timeout_ms`
passed to `reactive.poll`, 1000).

## Mock mode

```bash
MOCK=1 bun run bridge.ts
```

`src/mock.ts` fakes the `reactive.*` API in memory, with the same seed data
and a parser for the same SQL subset. It re-evaluates every subscription on
each write and diffs against what it delivered, so it exercises the protocol
(hydration, add/remove/edit, related `comment` rows of an `EXISTS` query) but
not incremental maintenance. `MOCK_RESET_EVERY=n` makes it send a `reset`
followed by the full result on every n-th commit.

## Consistency check

`check.ts` is a headless client for verification. It connects two WebSocket
clients to a running bridge, subscribes to every demo query, then runs
scripted writes (timing how long each takes to reach the other client),
concurrent random write bursts, and a resubscribe. After each step it waits
until, for every query and client, the result folded from deltas equals a
fresh run of the same SQL. It also fails on protocol anomalies, such as an
`add` for a row the client already holds or a `remove` for one it lacks.

```bash
bun run check.ts                                  # bridge on localhost:3000
BRIDGE=http://localhost:3457 RANDOM_OPS=300 SEED=7 TIMEOUT_MS=20000 bun run check.ts
```

Against the real server, the fresh query runs directly through
`PGHOST`/`PGPORT`/..., so export the same variables the bridge uses. The
check mutates the demo tables; rerun `schema.sql` to reset them. In mock
mode, the fresh query runs in the bridge's fake through `/debug/query`,
which exists only in mock mode. The exit status is 0 when the check passes.

## Protocol

Client to bridge:

| message | effect |
|---|---|
| `{type: "subscribe", key, sql}` | `reactive.subscribe_sql(sql)`. A repeated `key` replaces the old subscription. |
| `{type: "unsubscribe", key}` | `reactive.unsubscribe` |
| `{type: "write", reqId, op, ...}` | `op` is one of `insert_issue {title}`, `upvote {id}`, `set_status {id, status}`, `delete_issue {id}` (deletes its comments first, in one transaction), or `add_comment {issue_id, body}` |

Bridge to client: `hello {mode}`, `subscribed {key, subId}`,
`changes {sentAt, pollMs, changes: [{key, subId, version, op, tbl, rowKey, row}]}`
(all rows of one `reactive.poll` call), `written {reqId, ms}`, and
`error {key?, reqId?, message}`.

The client (`src/store.ts`) keeps one store per subscription, mapping table
to primary key to row. `reset` clears the store. The displayed result is the
set of root-table rows, sorted and limited by the query's `ORDER BY` and
`LIMIT` (declared next to the SQL in `src/queries.ts`). Related rows, such as
comments pulled in by `EXISTS`, stay in the store but never count as results.
A single session polls with `reactive.poll(NULL, POLL_MS)` for all of its
subscriptions. The session connection is busy while a poll runs, so
subscribe and unsubscribe commands queue between polls. Right after a command,
polls are kept short so that a burst of subscriptions is not delayed.

## Files

- `bridge.ts`: HTTP, WebSocket, and per-connection poll loops.
- `src/pg.ts`: real backend, using Bun's built-in Postgres client.
- `src/mock.ts`: in-memory fake of the API.
- `src/client.ts`: WebSocket client, shared by the page and `check.ts`.
- `src/store.ts`: folds changes and derives views.
- `src/queries.ts`: the demo's live queries.
- `public/`: the page (`index.html`, `app.ts`, `style.css`), bundled on the fly by `Bun.serve`.
- `schema.sql`: extension, tables, and seed data.
- `check.ts`: headless consistency check.
