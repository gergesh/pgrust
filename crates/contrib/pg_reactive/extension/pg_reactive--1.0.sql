/* contrib/pg_reactive/pg_reactive--1.0.sql */

-- complain if script is sourced in psql, rather than via CREATE EXTENSION
\echo Use "CREATE EXTENSION pg_reactive" to load this file. \quit

-- The C-level entry points speak text; the public API below wraps them with
-- the jsonb signatures (docs/design/reactive.md, "SQL API").

CREATE FUNCTION @extschema@._subscribe(query text)
RETURNS bigint
AS 'MODULE_PATHNAME', 'reactive_subscribe'
LANGUAGE C STRICT VOLATILE;

CREATE FUNCTION @extschema@._poll(sub_id bigint, timeout_ms int,
    OUT sub_id bigint, OUT version bigint, OUT op text, OUT tbl text,
    OUT row_key text, OUT "row" text)
RETURNS SETOF record
AS 'MODULE_PATHNAME', 'reactive_poll'
LANGUAGE C VOLATILE;

-- Returns the subscription id; hydration rows are delivered through poll().
CREATE FUNCTION @extschema@.subscribe(query jsonb)
RETURNS bigint
LANGUAGE sql STRICT VOLATILE
AS $$ SELECT @extschema@._subscribe(query::text) $$;

-- SQL-subset front end (workstream E).
CREATE FUNCTION @extschema@.subscribe_sql(query text)
RETURNS bigint
AS 'MODULE_PATHNAME', 'reactive_subscribe_sql'
LANGUAGE C STRICT VOLATILE;

-- op: 'add' | 'remove' | 'edit'. A NULL sub_id polls every subscription
-- owned by this session; timeout_ms > 0 blocks until a delta arrives.
CREATE FUNCTION @extschema@.poll(sub_id bigint DEFAULT NULL, timeout_ms int DEFAULT 0)
RETURNS TABLE(sub_id bigint, version bigint, op text, tbl text, row_key jsonb, "row" jsonb)
LANGUAGE sql VOLATILE
AS $$
  SELECT p.sub_id, p.version, p.op, p.tbl, p.row_key::jsonb, p."row"::jsonb
  FROM @extschema@._poll($1, $2) AS p
$$;

CREATE FUNCTION @extschema@.unsubscribe(sub_id bigint)
RETURNS void
AS 'MODULE_PATHNAME', 'reactive_unsubscribe'
LANGUAGE C STRICT VOLATILE;

-- Every live subscription of the cluster (all sessions). tables: the
-- comma-separated tables the query reads (empty until the engine admits it);
-- status: pending | active | failed; pending: deltas not yet polled.
CREATE FUNCTION @extschema@.subscriptions(
    OUT sub_id bigint, OUT owner_pid int, OUT tables text, OUT status text,
    OUT pending bigint)
RETURNS SETOF record
AS 'MODULE_PATHNAME', 'reactive_subscriptions'
LANGUAGE C VOLATILE;
