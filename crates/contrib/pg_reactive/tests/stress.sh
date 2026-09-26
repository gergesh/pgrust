#!/usr/bin/env bash
# pg_reactive differential stress test: concurrent writer sessions run random
# DML (commits, rollbacks, savepoints, primary-key updates, COPY, the odd
# TRUNCATE) while a subscriber holds several subscriptions (one added
# mid-run). After quiescence, the result folded from the deltas must equal
# re-running each query ("view after write == fresh query").
#
# usage: crates/contrib/pg_reactive/tests/stress.sh
#   env: as e2e.sh, plus WRITERS (default 4), TXNS per writer (default 600),
#        SEED (default: $RANDOM)
set -euo pipefail

here="$(cd "$(dirname "$0")" && pwd)"
root="$(cd "$here/../../../.." && pwd)"
PGBIN="${PGBIN:-$(brew --prefix postgresql@18 2>/dev/null)/bin}"
POSTGRES="${POSTGRES:-$root/target/debug/postgres}"
PORT="${PORT:-55651}"
WORK="${WORK:-$(mktemp -d)}"
WRITERS="${WRITERS:-4}"
TXNS="${TXNS:-600}"
SEED="${SEED:-$RANDOM}"
export PATH="$PGBIN:$PATH"
export PGRUST_PGSHAREDIR="$PGBIN/../share/postgresql"
export PGRUST_TZDIR="$PGRUST_PGSHAREDIR/timezone"
export PGHOST=/tmp PGPORT="$PORT" PGUSER=postgres PGDATABASE=postgres
echo "seed $SEED, $WRITERS writers x $TXNS transactions, work dir $WORK"
RANDOM=$SEED

dd="$WORK/dd"
rm -rf "$dd"
initdb -D "$dd" --no-locale --encoding UTF8 -U postgres -A trust >/dev/null
(
  ulimit -s 65520
  RUST_MIN_STACK=33554432 exec "$POSTGRES" -D "$dd" -k /tmp -p "$PORT" \
    -c listen_addresses= -c io_method=sync -c max_stack_depth=60000 \
    -c shared_preload_libraries=pg_reactive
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
INSERT INTO issue SELECT g, 't' || g, CASE WHEN g % 3 = 0 THEN 'closed' ELSE 'open' END, (g * 37) % 100
  FROM generate_series(1, 60) g;
INSERT INTO comment SELECT g, (g * 7) % 60 + 1, 'c' || g FROM generate_series(1, 40) g;
SQL

# One random statement.
stmt() {
  local i=$((RANDOM % 80 + 1)) c=$((RANDOM % 80 + 1)) v=$((RANDOM % 120))
  case $((RANDOM % 11)) in
    0) echo "INSERT INTO issue VALUES ($i, 't$i', 'open', $v) ON CONFLICT DO NOTHING;" ;;
    1) echo "UPDATE issue SET votes = $v WHERE id = $i;" ;;
    2) echo "UPDATE issue SET status = CASE status WHEN 'open' THEN 'closed' ELSE 'open' END WHERE id = $i;" ;;
    3) echo "DELETE FROM issue WHERE id = $i;" ;;
    4) echo "UPDATE issue SET id = $((i + 100)) WHERE id = $i AND NOT EXISTS (SELECT 1 FROM issue WHERE id = $((i + 100)));" ;;
    5) echo "UPDATE issue SET id = id - 100 WHERE id > 100 AND id - 100 = $i AND NOT EXISTS (SELECT 1 FROM issue WHERE id = $i);" ;;
    6) echo "INSERT INTO comment VALUES ($((c + 100 * (RANDOM % 5))), $i, 'x') ON CONFLICT DO NOTHING;" ;;
    7) echo "DELETE FROM comment WHERE id = $c OR issue_id = $i;" ;;
    8) echo "UPDATE comment SET issue_id = $i WHERE id = $c;" ;;
    9) echo "UPDATE issue SET votes = votes + 1 WHERE id BETWEEN $i AND $((i + 5));" ;;
    10) echo "UPDATE issue SET title = title WHERE id = $i;" ;;
  esac
}

# One random transaction.
txn() {
  local w=$1 n=$((RANDOM % 4 + 1)) k
  case $((RANDOM % 20)) in
    0) echo "BEGIN;"; for k in $(seq 1 $n); do stmt; done; echo "ROLLBACK;"; return ;;
    1) echo "BEGIN;"; stmt; echo "SAVEPOINT s;"; stmt; stmt; echo "ROLLBACK TO s;"; stmt; echo "COMMIT;"; return ;;
    2) echo "COPY comment FROM STDIN;"
       printf '%s\t%s\tcopied\n' $((1000 + w * 1000 + RANDOM % 900)) $((RANDOM % 80 + 1))
       echo '\.'; return ;;
  esac
  if (( RANDOM % 400 == 0 )); then echo "TRUNCATE comment;"; return; fi
  echo "BEGIN;"; for k in $(seq 1 $n); do stmt; done; echo "COMMIT;"
}

for w in $(seq 1 "$WRITERS"); do
  { for t in $(seq 1 "$TXNS"); do txn "$w"; done; } >"$WORK/writer$w.sql"
done

subscriber() {
  cat <<'SQL'
\set ON_ERROR_STOP 1
SET client_min_messages = warning;
SQL
  echo "\\ir $here/helpers.sql"
  cat <<'SQL'
SELECT pg_temp.subscribe('top5',
  '{"table": "issue",
    "where": {"type": "simple", "op": "=", "left": {"type": "column", "name": "status"},
              "right": {"type": "literal", "value": "open"}},
    "orderBy": [["votes", "desc"], ["id", "asc"]], "limit": 5}',
  $q$SELECT * FROM issue WHERE status = 'open' ORDER BY votes DESC, id LIMIT 5$q$);
SELECT pg_temp.subscribe('commented',
  '{"table": "issue",
    "where": {"type": "correlatedSubquery", "op": "EXISTS",
              "related": {"correlation": {"parentField": ["id"], "childField": ["issue_id"]},
                          "subquery": {"table": "comment", "alias": "zsubq_c"}}},
    "orderBy": [["id", "asc"]]}',
  $q$SELECT * FROM issue i WHERE EXISTS (SELECT 1 FROM comment c WHERE c.issue_id = i.id)$q$);
SELECT pg_temp.subscribe('page',
  '{"table": "issue", "orderBy": [["title", "asc"], ["id", "asc"]], "limit": 7,
    "start": {"row": {"title": "t3", "id": 3}, "exclusive": true}}',
  $q$SELECT * FROM issue WHERE (title, id) > ('t3', 3) ORDER BY title COLLATE "C", id LIMIT 7$q$);
SELECT pg_temp.apply(0);
-- Writers start now; subscribe once more mid-run.
\! touch "$STRESS_GO"
SELECT pg_sleep(1.5);
SELECT pg_temp.subscribe('lonely_hot',
  '{"table": "issue",
    "where": {"type": "and", "conditions": [
      {"type": "simple", "op": ">=", "left": {"type": "column", "name": "votes"},
       "right": {"type": "literal", "value": 50}},
      {"type": "correlatedSubquery", "op": "NOT EXISTS",
       "related": {"correlation": {"parentField": ["id"], "childField": ["issue_id"]},
                   "subquery": {"table": "comment", "alias": "zsubq_c"}}}]},
    "orderBy": [["id", "asc"]]}',
  $q$SELECT * FROM issue i WHERE votes >= 50
     AND NOT EXISTS (SELECT 1 FROM comment c WHERE c.issue_id = i.id)$q$);
-- Fold while the writers run, until they are done.
DO $$ BEGIN
  WHILE (pg_catalog.pg_stat_file(current_setting('stress.done'), true)).size IS NULL LOOP
    PERFORM pg_temp.apply(200);
  END LOOP;
END $$;
-- Quiesce: drain until nothing arrives for 3 s.
DO $$ BEGIN
  LOOP
    PERFORM pg_temp.apply(3000);
    EXIT WHEN NOT EXISTS (SELECT 1 FROM step_log);
  END LOOP;
END $$;
SELECT name, pg_temp.check(name) AS result, (SELECT count(*) FROM folded f WHERE f.sub_id = s.id) AS rows
  FROM subs s ORDER BY name;
SQL
}

export STRESS_GO="$WORK/go" STRESS_DONE="$WORK/done"
rm -f "$STRESS_GO" "$STRESS_DONE"
subscriber >"$WORK/subscriber.sql"
PGOPTIONS="-c stress.done=$STRESS_DONE" psql -X -f "$WORK/subscriber.sql" >"$WORK/subscriber.out" 2>&1 &
sub=$!
until [[ -e "$STRESS_GO" ]]; do sleep 0.1; done
pids=()
for w in $(seq 1 "$WRITERS"); do
  psql -X -q -f "$WORK/writer$w.sql" >"$WORK/writer$w.out" 2>&1 &
  pids+=($!)
done
wait "${pids[@]}"
touch "$STRESS_DONE"
wait "$sub" || true
cat "$WORK/subscriber.out" | tail -12
if grep -q MISMATCH "$WORK/subscriber.out" || ! grep -q '| ok' "$WORK/subscriber.out"; then
  echo "FAIL (seed $SEED; logs in $WORK)"
  exit 1
fi
echo "PASS"
