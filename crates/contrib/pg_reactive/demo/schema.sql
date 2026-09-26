-- Demo tables for the live issues board. Idempotent: drops and reseeds.
-- Run with: psql -h /tmp -p 5432 -U postgres -f schema.sql

CREATE EXTENSION IF NOT EXISTS pg_reactive;

DROP TABLE IF EXISTS comment;
DROP TABLE IF EXISTS issue;

CREATE TABLE issue (
  id     int PRIMARY KEY,
  title  text NOT NULL,
  status text NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'closed')),
  votes  int  NOT NULL DEFAULT 0
);

CREATE TABLE comment (
  id       int PRIMARY KEY,
  issue_id int NOT NULL REFERENCES issue(id),
  body     text NOT NULL
);

INSERT INTO issue (id, title, status, votes) VALUES
  (1, 'Crash when subscribing to an empty table', 'open',   7),
  (2, 'Support ORDER BY on expressions',          'open',   4),
  (3, 'Document the poll() timeout semantics',    'closed', 2),
  (4, 'Deltas arrive out of order under load',    'open',   9),
  (5, 'Add a NOTIFY-based wakeup for idle clients','open',  5),
  (6, 'RLS predicates are not applied',           'open',   3),
  (7, 'Typo in the README',                       'closed', 1);

INSERT INTO comment (id, issue_id, body) VALUES
  (1, 1, 'Reproduced on main.'),
  (2, 1, 'Only happens right after CREATE TABLE.'),
  (3, 4, 'Can you share the workload?'),
  (4, 5, 'Planned for M2.');
