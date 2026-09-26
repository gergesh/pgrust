#!/usr/bin/env bash
# pg_reactive end-to-end test: initdb, start this workspace's postgres with
# shared_preload_libraries=pg_reactive, run tests/e2e.sql (a subscriber
# session interleaved with writer sessions) and diff its output against
# tests/e2e.expected.
#
# usage: crates/contrib/pg_reactive/tests/e2e.sh [--update]
#   env: PGBIN (dir with initdb/psql; default: brew postgresql@18),
#        POSTGRES (server binary; default: target/debug/postgres),
#        PORT (default 55650), WORK (scratch dir; default: mktemp -d)
# Build the server first: cargo build --bin postgres
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
root="$(cd "$here/../../../.." && pwd)"
PGBIN="${PGBIN:-$(brew --prefix postgresql@18 2>/dev/null)/bin}"
POSTGRES="${POSTGRES:-$root/target/debug/postgres}"
PORT="${PORT:-55650}"
WORK="${WORK:-$(mktemp -d)}"
export PATH="$PGBIN:$PATH"
export PGRUST_PGSHAREDIR="$PGBIN/../share/postgresql"
export PGRUST_TZDIR="$PGRUST_PGSHAREDIR/timezone"
export PGHOST=/tmp PGPORT="$PORT" PGUSER=postgres PGDATABASE=postgres

dd="$WORK/dd"
rm -rf "$dd"
initdb -D "$dd" --no-locale --encoding UTF8 -U postgres -A trust >/dev/null

(
  ulimit -s 65520
  RUST_MIN_STACK=33554432 exec "$POSTGRES" -D "$dd" -k /tmp -p "$PORT" \
    -c listen_addresses= -c io_method=sync -c max_stack_depth=60000 \
    -c autovacuum=off -c shared_preload_libraries=pg_reactive
) >"$WORK/server.log" 2>&1 &
server=$!
cleanup() {
  kill -INT "$server" 2>/dev/null || true
  wait "$server" 2>/dev/null || true
}
trap cleanup EXIT

for _ in $(seq 1 120); do
  psql -X -q -c 'SELECT 1' >/dev/null 2>&1 && break
  sleep 0.5
done

psql -X -q -v ON_ERROR_STOP=1 <<'SQL'
CREATE EXTENSION pg_reactive;
CREATE TABLE issue(id int PRIMARY KEY, title text, status text, votes int);
CREATE TABLE comment(id int PRIMARY KEY, issue_id int, body text);
INSERT INTO issue VALUES (1, 'a', 'open', 5), (2, 'b', 'open', 10), (3, 'c', 'closed', 7),
                         (4, 'd', 'open', 1), (5, 'e', 'open', 3);
INSERT INTO comment VALUES (1, 1, 'first');
SQL

out="$WORK/e2e.out"
psql -X -f "$here/e2e.sql" >"$out" 2>&1 || true

if [[ "${1:-}" == "--update" ]]; then
  cp "$out" "$here/e2e.expected"
  echo "updated $here/e2e.expected"
elif diff -u "$here/e2e.expected" "$out"; then
  echo "PASS"
else
  echo "FAIL (server log: $WORK/server.log)"
  exit 1
fi
