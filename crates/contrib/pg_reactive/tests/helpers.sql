-- Subscriber-side helpers shared by e2e.sql and stress.sh: fold polled
-- deltas into `folded` and compare with a fresh run of each query.
CREATE TEMP TABLE subs(name text PRIMARY KEY, id bigint, query text);
CREATE TEMP TABLE folded(sub_id bigint, tbl text, row_key jsonb, "row" jsonb);
CREATE TEMP TABLE step_log(seq serial, sub_id bigint, version bigint, op text, row_key jsonb, "row" jsonb);

-- Poll (blocking up to timeout_ms for the first delta), fold, and log.
CREATE FUNCTION pg_temp.apply(timeout_ms int) RETURNS void LANGUAGE plpgsql AS $$
DECLARE r record;
BEGIN
  DELETE FROM step_log;
  FOR r IN SELECT * FROM reactive.poll(NULL, timeout_ms) LOOP
    INSERT INTO step_log(sub_id, version, op, row_key, "row")
      VALUES (r.sub_id, r.version, r.op, r.row_key, r."row");
    IF r.op IN ('remove', 'edit') THEN
      DELETE FROM folded f WHERE f.sub_id = r.sub_id AND f.tbl = r.tbl AND f.row_key = r.row_key;
    END IF;
    IF r.op IN ('add', 'edit') THEN
      INSERT INTO folded VALUES (r.sub_id, r.tbl, r.row_key, r."row");
    END IF;
  END LOOP;
END $$;

-- 'ok' when the folded deltas equal a fresh run of the subscription's query.
CREATE FUNCTION pg_temp.check(sub text) RETURNS text LANGUAGE plpgsql AS $$
DECLARE s record; n bigint;
BEGIN
  SELECT * INTO s FROM subs WHERE name = sub;
  EXECUTE format(
    'SELECT count(*) FROM ((SELECT "row" FROM folded WHERE sub_id = %s EXCEPT ALL
                            SELECT to_jsonb(q) FROM (%s) q)
                           UNION ALL
                           (SELECT to_jsonb(q) FROM (%s) q EXCEPT ALL
                            SELECT "row" FROM folded WHERE sub_id = %s)) d',
    s.id, s.query, s.query, s.id) INTO n;
  RETURN CASE WHEN n = 0 THEN 'ok' ELSE 'MISMATCH (' || n || ' rows differ)' END;
END $$;

-- One step: poll, print the deltas in delivery order (all of one commit
-- share a version), then the per-subscription checks.
CREATE FUNCTION pg_temp.step(timeout_ms int DEFAULT 5000)
RETURNS TABLE(sub text, op text, row_key jsonb, "row" jsonb) LANGUAGE plpgsql AS $$
BEGIN
  PERFORM pg_temp.apply(timeout_ms);
  IF (SELECT count(DISTINCT version) FROM step_log) > 1 THEN
    RAISE EXCEPTION 'deltas of one step span several versions';
  END IF;
  RETURN QUERY
    SELECT x.sub, x.op, x.row_key, x."row" FROM (
      SELECT s.name AS sub, l.op, l.row_key, l."row", l.seq FROM step_log l JOIN subs s ON s.id = l.sub_id
      UNION ALL
      SELECT s.name, 'check', NULL, to_jsonb(pg_temp.check(s.name)), NULL FROM subs s
    ) x ORDER BY x.sub, x.seq NULLS LAST;
END $$;

CREATE FUNCTION pg_temp.subscribe(name text, ast jsonb, query text) RETURNS void
LANGUAGE sql AS $$
  INSERT INTO subs VALUES (name, reactive.subscribe(ast), query);
$$;
