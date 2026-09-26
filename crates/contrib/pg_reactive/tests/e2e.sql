-- pg_reactive end-to-end scenario, driven by tests/e2e.sh.
--
-- This psql session is the subscriber. Writes run in *other* sessions via
-- `\! psql ... -c`. After each write, pg_temp.step() (helpers.sql) polls the
-- deltas, prints them, folds them into `folded`, and checks that the folded
-- result of every subscription equals re-running its query.
\set ON_ERROR_STOP 1
\pset footer off
SET client_min_messages = warning;

\ir helpers.sql

\echo '== subscribe (a) open issues by votes desc, limit 3'
SELECT pg_temp.subscribe('a_top3',
  '{"table": "issue",
    "where": {"type": "simple", "op": "=", "left": {"type": "column", "name": "status"},
              "right": {"type": "literal", "value": "open"}},
    "orderBy": [["votes", "desc"], ["id", "asc"]],
    "limit": 3}',
  $q$SELECT * FROM issue WHERE status = 'open' ORDER BY votes DESC, id LIMIT 3$q$);
SELECT * FROM pg_temp.step();

\echo '== subscribe (b) issues with at least one comment (EXISTS)'
SELECT pg_temp.subscribe('b_commented',
  '{"table": "issue",
    "where": {"type": "correlatedSubquery", "op": "EXISTS",
              "related": {"correlation": {"parentField": ["id"], "childField": ["issue_id"]},
                          "subquery": {"table": "comment", "alias": "zsubq_comments"}}},
    "orderBy": [["id", "asc"]]}',
  $q$SELECT * FROM issue i WHERE EXISTS (SELECT 1 FROM comment c WHERE c.issue_id = i.id)$q$);
SELECT * FROM pg_temp.step();

\echo '== subscribe (c) votes >= 5 and title in (...) (NOT EXISTS comments)'
SELECT pg_temp.subscribe('c_filter',
  '{"table": "issue",
    "where": {"type": "and", "conditions": [
      {"type": "simple", "op": ">=", "left": {"type": "column", "name": "votes"},
       "right": {"type": "literal", "value": 5}},
      {"type": "simple", "op": "IN", "left": {"type": "column", "name": "title"},
       "right": {"type": "literal", "value": ["a", "b", "c", "f", "g"]}},
      {"type": "correlatedSubquery", "op": "NOT EXISTS",
       "related": {"correlation": {"parentField": ["id"], "childField": ["issue_id"]},
                   "subquery": {"table": "comment", "alias": "zsubq_c"}}}]},
    "orderBy": [["id", "asc"]]}',
  $q$SELECT * FROM issue i WHERE votes >= 5 AND title IN ('a','b','c','f','g')
     AND NOT EXISTS (SELECT 1 FROM comment c WHERE c.issue_id = i.id)$q$);
SELECT * FROM pg_temp.step();

\echo '== 1. insert an open issue with the most votes: enters the top 3, evicts #5'
\! psql -X -q -c "INSERT INTO issue VALUES (6, 'f', 'open', 50)"
SELECT * FROM pg_temp.step();

\echo '== 2. update votes inside the top 3: edit'
\! psql -X -q -c "UPDATE issue SET votes = 11 WHERE id = 2"
SELECT * FROM pg_temp.step();

\echo '== 3. close a top-3 issue: leaves, #5 refills from below'
\! psql -X -q -c "UPDATE issue SET status = 'closed' WHERE id = 6"
SELECT * FROM pg_temp.step();

\echo '== 4. rolled-back transaction: no deltas'
\! psql -X -q -c "BEGIN; UPDATE issue SET votes = 100 WHERE id = 4; INSERT INTO comment VALUES (50, 2, 'r'); ROLLBACK;"
SELECT * FROM pg_temp.step(1500);

\echo '== 5. savepoints: the comment on #4 commits, the one on #5 is rolled back'
\! psql -X -q -c "BEGIN; INSERT INTO comment VALUES (2, 4, 'kept'); SAVEPOINT s; INSERT INTO comment VALUES (3, 5, 'dropped'); UPDATE issue SET votes = 99 WHERE id = 5; ROLLBACK TO s; COMMIT;"
SELECT * FROM pg_temp.step();

\echo '== 6. delete the only comment of #1: #1 leaves (b), enters (c)'
\! psql -X -q -c "DELETE FROM comment WHERE id = 1"
SELECT * FROM pg_temp.step();

\echo '== 7. one transaction over both tables, row inserted then updated then deleted'
\! psql -X -q -c "BEGIN; INSERT INTO issue VALUES (7, 'g', 'open', 8); UPDATE issue SET votes = 9 WHERE id = 7; INSERT INTO comment VALUES (4, 7, 'hi'), (5, 3, 'on closed'); INSERT INTO issue VALUES (8, 'h', 'open', 1000); DELETE FROM issue WHERE id = 8; COMMIT;"
SELECT * FROM pg_temp.step();

\echo '== 8. change a primary key'
\! psql -X -q -c "UPDATE issue SET id = 10 WHERE id = 2"
SELECT * FROM pg_temp.step();

\echo '== 9. COPY (multi-insert) comments'
\! printf '6\t10\tcopied\n7\t1\tcopied\n' | psql -X -q -c "COPY comment FROM STDIN"
SELECT * FROM pg_temp.step();

\echo '== 10. TRUNCATE comment: engine restart, results re-diffed'
\! psql -X -q -c "TRUNCATE comment"
SELECT * FROM pg_temp.step();

\echo '== 11. unsubscribe (a); later writes only reach (b) and (c)'
SELECT reactive.unsubscribe(id) FROM subs WHERE name = 'a_top3';
DELETE FROM folded WHERE sub_id = (SELECT id FROM subs WHERE name = 'a_top3');
DELETE FROM subs WHERE name = 'a_top3';
\! psql -X -q -c "INSERT INTO comment VALUES (8, 5, 'late'); UPDATE issue SET votes = 3 WHERE id = 1"
SELECT * FROM pg_temp.step();
