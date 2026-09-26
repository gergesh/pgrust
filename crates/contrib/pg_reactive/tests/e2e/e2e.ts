#!/usr/bin/env bun
// pg_reactive end-to-end verification (docs/design/reactive.md §5,
// workstream G) against this workspace's target/debug/postgres, started with
// `shared_preload_libraries=pg_reactive`.
//
// Every check folds the deltas a subscriber polled into client-side state and
// compares it with re-running the subscription's query directly (the
// Zero/Rindle "view-after-write == fresh-query" invariant). Scenario steps
// also assert the delta kinds promised by the SQL API contract (§2).
// Quiescence is a barrier, not a sleep: see Subscriber.quiesce.
//
//   bun run crates/contrib/pg_reactive/tests/e2e/e2e.ts [scenarios|sql|fuzz|all]
//
// Environment:
//   PGINSTALL               PG18 bin dir with initdb (default: homebrew postgresql@18)
//   REACTIVE_E2E_SERVER     server binary (default: <repo>/target/debug/postgres)
//   REACTIVE_E2E_WORKDIR    parent dir for datadirs/logs (default: os tmpdir)
//   REACTIVE_E2E_PORT       base port (default 55700; suites use +0..+2)
//   REACTIVE_E2E_KEEP=1     keep the datadir after a passing run
//   REACTIVE_FUZZ_SEED      fuzz seed (default: time-derived, printed)
//   REACTIVE_FUZZ_ROUNDS    fuzz rounds (default 20)
//   REACTIVE_FUZZ_WRITERS   concurrent writer sessions (default 3)
//   REACTIVE_FUZZ_TXNS      transactions per writer per round (default 4)
//   REACTIVE_FUZZ_TRUNCATE  percent of rounds ending in TRUNCATE comment (default 8)
//   REACTIVE_E2E_SELFTEST_DROP=1  drop one delta on purpose: every suite must FAIL
//                                 (proves the consistency check can see a lost delta)

import {
  SCHEMA,
  Subscriber,
  and,
  cmp,
  eq,
  exists,
  fmtDeltas,
  hasOp,
  keyId,
  withServer,
  type Json,
} from "./harness.ts";
import { Conn, lit } from "./wire.ts";

function check(cond: unknown, msg: string): asserts cond {
  if (!cond) throw new Error(`assertion failed: ${msg}`);
}

// ===========================================================================
// Deterministic scenarios
// ===========================================================================

async function scenarios() {
  await withServer("scenarios", 0, async (srv) => {
    const w = await srv.conn("writer");
    await w.exec(SCHEMA);
    await w.exec(`
      INSERT INTO issue VALUES (1,'a','open',10),(2,'b','open',8),(3,'c','closed',30),
                               (4,'d','open',5),(5,'e','open',3);
      INSERT INTO comment VALUES (1, 1, 'x');`);
    const s = await Subscriber.create(srv, "subscriber");
    const open = await s.subscribe(
      "open",
      { table: "issue", where: eq("status", "open"), orderBy: [["id", "asc"]] },
      "SELECT * FROM issue WHERE status = 'open'",
    );
    const top3 = await s.subscribe(
      "top3",
      { table: "issue", where: eq("status", "open"), orderBy: [["votes", "desc"], ["id", "asc"]], limit: 3 },
      "SELECT * FROM issue WHERE status = 'open' ORDER BY votes DESC, id LIMIT 3",
    );
    const commented = await s.subscribe(
      "commented",
      { table: "issue", where: exists("EXISTS", "comment", "id", "issue_id"), orderBy: [["id", "asc"]] },
      "SELECT * FROM issue i WHERE EXISTS (SELECT 1 FROM comment c WHERE c.issue_id = i.id)",
    );
    const quiet = await s.subscribe(
      "quiet",
      {
        table: "issue",
        where: and(cmp("votes", ">=", 5), exists("NOT EXISTS", "comment", "id", "issue_id")),
        orderBy: [["id", "asc"]],
      },
      "SELECT * FROM issue i WHERE votes >= 5 AND NOT EXISTS (SELECT 1 FROM comment c WHERE c.issue_id = i.id)",
    );
    const hot = await s.subscribe(
      "hot_or_a",
      {
        table: "issue",
        where: { type: "or", conditions: [cmp("votes", ">", 20), eq("title", "a")] },
        orderBy: [["id", "asc"]],
      },
      "SELECT * FROM issue WHERE votes > 20 OR title = 'a'",
    );

    await s.hydrate(w);
    await s.assertConsistent("hydration");
    check(open.rows.get("issue")?.size === 4, "open hydrated with 4 rows");

    const step = async (ctx: string, body: () => Promise<void>) => {
      console.log(`  - ${ctx}`);
      s.beginStep();
      await body();
      await s.quiesce(w);
      await s.assertConsistent(ctx);
    };

    await step("insert", () => w.exec("INSERT INTO issue VALUES (6, 'f', 'open', 50)"));
    check(hasOp(s.ops(open), "add", 6), "insert → add in open");
    check(hasOp(s.ops(top3), "add", 6), "insert → add in top3");

    await step("update inside filter", () => w.exec("UPDATE issue SET votes = 11 WHERE id = 2"));
    check(hasOp(s.ops(open), "edit", 2), "update in place → edit");

    await step("update out of filter + top-N refill", () => w.exec("UPDATE issue SET status = 'closed' WHERE id = 6"));
    check(hasOp(s.ops(open), "remove", 6), "moved out → remove");
    check(hasOp(s.ops(top3), "remove", 6), "top3 loses #6");
    check(hasOp(s.ops(top3), "add", 4), "top3 refills with #4");

    await step("update into filter", () => w.exec("UPDATE issue SET status = 'open' WHERE id = 3"));
    check(hasOp(s.ops(open), "add", 3), "moved in → add");

    await step("delete from the top (refill)", () => w.exec("DELETE FROM issue WHERE id = 3"));
    check(hasOp(s.ops(top3), "remove", 3), "top3 delete");
    check(hasOp(s.ops(top3), "add", 4), "top3 refill after delete");

    await step("EXISTS gained", () => w.exec("INSERT INTO comment VALUES (2, 2, 'y')"));
    check(hasOp(s.ops(commented), "add", 2), "EXISTS gained → add");
    check(hasOp(s.ops(quiet), "remove", 2), "NOT EXISTS lost → remove");

    await step("EXISTS lost", () => w.exec("DELETE FROM comment WHERE id = 1"));
    check(hasOp(s.ops(commented), "remove", 1), "EXISTS lost → remove");
    check(hasOp(s.ops(quiet), "add", 1), "NOT EXISTS gained → add");

    await step("aborted transaction", () =>
      w.exec("BEGIN; UPDATE issue SET votes = 100 WHERE id = 4; INSERT INTO comment VALUES (50, 4, 'r'); ROLLBACK;"),
    );
    const nonTick = s.step.filter((d) => d.sub_id !== s.tickSub.id);
    check(nonTick.length === 0, `aborted txn produced deltas:\n${fmtDeltas(nonTick)}`);

    await step("savepoint rollback", () =>
      w.exec(`BEGIN; INSERT INTO comment VALUES (3, 4, 'kept'); SAVEPOINT s;
              INSERT INTO comment VALUES (4, 5, 'dropped'); UPDATE issue SET votes = 99 WHERE id = 5;
              ROLLBACK TO s; COMMIT;`),
    );
    check(hasOp(s.ops(commented), "add", 4), "kept comment → #4 commented");
    check(!hasOp(s.ops(commented), "add", 5), "rolled-back comment leaked");
    check(s.ops(top3).every(([, k]) => k !== keyId(5)), "rolled-back vote leaked");

    await step("released savepoint", () =>
      w.exec(`BEGIN; SAVEPOINT a; INSERT INTO issue VALUES (7,'g','open',7); RELEASE a;
              UPDATE issue SET votes = 8 WHERE id = 7; COMMIT;`),
    );
    check(hasOp(s.ops(open), "add", 7), "released savepoint → add");

    await step("insert-update-delete in one txn", () =>
      w.exec(`BEGIN; INSERT INTO issue VALUES (8,'h','open',1000); UPDATE issue SET votes = 1001 WHERE id = 8;
              DELETE FROM issue WHERE id = 8; COMMIT;`),
    );
    check(s.ops(open).every(([, k]) => k !== keyId(8)), "transient row leaked");

    await step("primary key change", () => w.exec("UPDATE issue SET id = 20 WHERE id = 2"));

    await step("COPY FROM STDIN", async () => {
      await w.query("COPY issue FROM STDIN", "30\tc1\topen\t40\n31\tc2\topen\t1\n");
      await w.query("COPY comment FROM STDIN", "10\t31\tcopied\n");
    });
    check(hasOp(s.ops(open), "add", 30) && hasOp(s.ops(open), "add", 31), "COPY issue → adds");
    check(hasOp(s.ops(commented), "add", 31), "COPY comment → EXISTS");

    await step("ON CONFLICT DO NOTHING (conflict)", () =>
      w.exec("INSERT INTO issue VALUES (30,'dup','open',0) ON CONFLICT DO NOTHING"),
    );
    check(s.ops(open).length === 0, "conflicting DO NOTHING produced deltas");

    await step("ON CONFLICT DO NOTHING (insert)", () =>
      w.exec("INSERT INTO issue VALUES (32,'new','open',2) ON CONFLICT DO NOTHING"),
    );
    check(hasOp(s.ops(open), "add", 32), "DO NOTHING insert → add");

    await step("ON CONFLICT DO UPDATE (update branch)", () =>
      w.exec("INSERT INTO issue VALUES (32,'new','open',60) ON CONFLICT (id) DO UPDATE SET votes = excluded.votes"),
    );
    check(hasOp(s.ops(open), "edit", 32), "upsert update → edit");
    check(hasOp(s.ops(top3), "add", 32), "upsert into top3");

    await step("ON CONFLICT DO UPDATE (insert branch)", () =>
      w.exec("INSERT INTO issue VALUES (33,'up','open',4) ON CONFLICT (id) DO UPDATE SET votes = excluded.votes"),
    );
    check(hasOp(s.ops(open), "add", 33), "upsert insert → add");

    await step("concurrent writers", async () => {
      const writers = await Promise.all([0, 1, 2, 3].map((t) => srv.conn(`cw${t}`)));
      await Promise.all(
        writers.map(async (c, t) => {
          for (let i = 0; i < 15; i++) {
            const id = 100 + t * 100 + i;
            await c.exec(`INSERT INTO issue VALUES (${id}, 't${t}', 'open', ${(id * 7) % 23})`);
            if (i % 3 === 0) await c.exec(`UPDATE issue SET votes = votes + 1 WHERE id = ${id}`);
            if (i % 5 === 0) await c.exec(`INSERT INTO comment VALUES (${id}, ${id}, 'c')`);
          }
          c.close();
        }),
      );
    });

    // A whole-table event may surface either as `reset` + full result or as
    // the engine's own resync diff (host re-hydrates and diffs against what
    // it delivered); the contract is the folded view, checked by step().
    const shape = (sub: typeof open) =>
      s.ops(sub).some(([o]) => o === "reset") ? "reset" : `diff (${s.ops(sub).length} deltas)`;
    await step("TRUNCATE", () => w.exec("TRUNCATE comment"));
    check(s.ops(commented).length > 0, "TRUNCATE produced no deltas for the EXISTS subscription");
    console.log(`    commented: ${shape(commented)}; quiet: ${shape(quiet)}`);

    await step("ALTER TABLE rewrite", () => w.exec("ALTER TABLE issue ALTER COLUMN votes TYPE bigint"));
    console.log(`    open: ${shape(open)}`);

    // Schema changes that alter every row's image: with a rewrite (volatile
    // default) and without one (constant default: catalog-only, no heap
    // change is captured at all).
    await step("ADD COLUMN with volatile default (rewrite)", () =>
      w.exec("ALTER TABLE issue ADD COLUMN rnd int DEFAULT (random() * 0)::int"),
    );
    console.log(`    open: ${shape(open)}`);
    await step("ADD COLUMN with constant default (no rewrite)", () =>
      w.exec("ALTER TABLE issue ADD COLUMN prio int DEFAULT 1"),
    );
    console.log(`    open: ${shape(open)}`);
    await step("DROP COLUMN", () => w.exec("ALTER TABLE issue DROP COLUMN rnd"));
    console.log(`    open: ${shape(open)}`);

    await step("writes after rewrite", () =>
      w.exec("INSERT INTO issue VALUES (40,'z','open',21); INSERT INTO comment VALUES (40,40,'q')"),
    );

    await step("unsubscribe stops delivery", async () => {
      await s.unsubscribe(hot);
      await w.exec("INSERT INTO issue VALUES (41,'a','open',99)");
    });

    // A second subscriber session that disconnects: its subscriptions must
    // be dropped and the engine keep serving everyone else.
    const s2 = await Subscriber.create(srv, "subscriber2");
    await s2.subscribe(
      "s2_open",
      { table: "issue", where: eq("status", "open"), orderBy: [["id", "asc"]] },
      "SELECT * FROM issue WHERE status = 'open'",
    );
    await s2.hydrate(w);
    await s2.assertConsistent("second subscriber hydration");
    const deadIds = s2.subs.map((x) => x.id);
    const deadPid = await s2.conn.scalar("SELECT pg_backend_pid()");
    const liveOf = async (pid: string) =>
      Number(await w.scalar(`SELECT count(*) FROM reactive.subscriptions() WHERE owner_pid = ${pid}`));
    check((await liveOf(deadPid)) === deadIds.length, "reactive.subscriptions() lists the live session's subscriptions");
    s2.conn.close();

    await step("subscriber disconnect", async () => {
      await Bun.sleep(500);
      await w.exec("UPDATE issue SET votes = votes + 1 WHERE id = 40");
    });
    // The dead session's subscriptions are gone once its exit hook ran.
    const deadline = Date.now() + 10_000;
    while ((await liveOf(deadPid)) !== 0) {
      check(Date.now() < deadline, `subscriptions of dead backend ${deadPid} still listed after 10 s`);
      await Bun.sleep(100);
    }
    const mine = Number(await w.scalar(`SELECT count(*) FROM reactive.subscriptions() WHERE owner_pid = ${await s.conn.scalar("SELECT pg_backend_pid()")}`));
    check(mine === s.subs.filter((x) => x.id >= 0).length, `live subscriber lists ${mine} subscriptions`);

    s.conn.close();
    w.close();
  });
}

// ===========================================================================
// SQL front end agrees with the AST path
// ===========================================================================

async function subscribeSql() {
  await withServer("subscribe_sql", 1, async (srv) => {
    const w = await srv.conn("writer");
    await w.exec(SCHEMA);
    await w.exec(`
      INSERT INTO issue SELECT g, chr(97 + g % 5), CASE WHEN g % 3 = 0 THEN 'closed' ELSE 'open' END,
             (g * 13) % 17 FROM generate_series(1, 30) g;
      INSERT INTO comment SELECT g, g % 11, 'c' FROM generate_series(1, 12) g;`);
    const s = await Subscriber.create(srv, "subscriber");
    const queries: [string, string][] = [
      ["filter", "SELECT * FROM issue WHERE status = 'open' AND votes >= 5"],
      ["top", "SELECT * FROM issue WHERE status <> 'closed' ORDER BY votes DESC LIMIT 4"],
      ["title_page", `SELECT * FROM issue WHERE title COLLATE "C" > 'b' ORDER BY title COLLATE "C", id LIMIT 5`],
      ["in_like", "SELECT * FROM issue WHERE title IN ('a', 'c') OR title LIKE 'e%'"],
      ["exists", "SELECT * FROM issue WHERE EXISTS (SELECT 1 FROM comment WHERE comment.issue_id = issue.id)"],
      [
        "not_exists",
        "SELECT * FROM issue WHERE votes > 3 AND NOT EXISTS (SELECT 1 FROM comment WHERE comment.issue_id = issue.id)",
      ],
    ];
    for (const [name, q] of queries) await s.subscribeSql(name, "issue", q);
    await s.hydrate(w);
    await s.assertConsistent("subscribe_sql hydration");
    s.beginStep();
    await w.exec(`
      UPDATE issue SET votes = votes + 3 WHERE id % 4 = 0;
      DELETE FROM comment WHERE id % 2 = 0;
      INSERT INTO issue VALUES (99, 'e', 'open', 16);
      UPDATE issue SET status = 'closed' WHERE id = 1;`);
    await s.quiesce(w);
    await s.assertConsistent("subscribe_sql after writes");
    // Unsupported constructs must be rejected, not silently mis-translated.
    // Also the front end's semantic guards (reactive.md §3): text ordering
    // needs COLLATE "C" (engine compares bytewise), literals must match the
    // column type.
    for (const bad of [
      "SELECT * FROM issue JOIN comment ON comment.issue_id = issue.id",
      "SELECT count(*) FROM issue",
      "SELECT * FROM issue ORDER BY title LIMIT 3",
      "SELECT * FROM issue WHERE votes = 'x'",
    ]) {
      let rejected = false;
      try {
        await s.conn.query(`SELECT reactive.subscribe_sql(${lit(bad)})`);
      } catch {
        rejected = true;
      }
      check(rejected, `subscribe_sql accepted unsupported query: ${bad}`);
    }
    s.conn.close();
    w.close();
  });
}

// ===========================================================================
// Differential fuzz
// ===========================================================================

/** splitmix64: small, seedable, dependency-free. */
class Rng {
  private s: bigint;
  constructor(seed: bigint) {
    this.s = BigInt.asUintN(64, seed);
  }
  next(): bigint {
    this.s = BigInt.asUintN(64, this.s + 0x9e3779b97f4a7c15n);
    let z = this.s;
    z = BigInt.asUintN(64, (z ^ (z >> 30n)) * 0xbf58476d1ce4e5b9n);
    z = BigInt.asUintN(64, (z ^ (z >> 27n)) * 0x94d049bb133111ebn);
    return z ^ (z >> 31n);
  }
  below(n: number): number {
    return Number(this.next() % BigInt(n));
  }
  chance(pct: number): boolean {
    return this.below(100) < pct;
  }
  pick<T>(xs: readonly T[]): T {
    return xs[this.below(xs.length)];
  }
}

const envNum = (name: string, dflt: number): number => {
  const v = Number(process.env[name]);
  return Number.isFinite(v) && process.env[name] !== undefined && process.env[name] !== "" ? v : dflt;
};

const ISSUE_IDS = 40;
const COMMENT_IDS = 60;
const TITLES = ["a", "b", "c", "d", "e"] as const;

/** One random statement (no transaction control): [sql, COPY data?]. */
function randomStmt(r: Rng): [string, string | undefined] {
  const iid = 1 + r.below(ISSUE_IDS);
  const cid = 1 + r.below(COMMENT_IDS);
  const votes = r.below(25);
  const status = r.chance(70) ? "open" : "closed";
  const title = r.pick(TITLES);
  switch (r.below(17)) {
    case 14:
      return [`INSERT INTO label VALUES (${cid}, ${iid}, '${title}') ON CONFLICT (id) DO UPDATE SET name = excluded.name`, undefined];
    case 15:
      return [`UPDATE label SET issue_id = ${iid} WHERE id % 5 = ${cid % 5}`, undefined];
    case 16:
      return [`DELETE FROM label WHERE id = ${cid}`, undefined];
    case 0:
    case 1:
      return [`INSERT INTO issue VALUES (${iid}, '${title}', '${status}', ${votes}) ON CONFLICT DO NOTHING`, undefined];
    case 2:
      return [
        `INSERT INTO issue VALUES (${iid}, '${title}', '${status}', ${votes}) ` +
          `ON CONFLICT (id) DO UPDATE SET votes = excluded.votes, status = excluded.status`,
        undefined,
      ];
    case 3:
    case 4:
      return [`UPDATE issue SET votes = ${votes} WHERE id = ${iid}`, undefined];
    case 5:
      return [`UPDATE issue SET status = '${status}' WHERE id = ${iid}`, undefined];
    case 6:
      return [`UPDATE issue SET title = '${title}', votes = votes + 1 WHERE id % 7 = ${iid % 7}`, undefined];
    case 7:
      return [`DELETE FROM issue WHERE id = ${iid}`, undefined];
    case 8:
    case 9:
      return [`INSERT INTO comment VALUES (${cid}, ${iid}, 'x') ON CONFLICT DO NOTHING`, undefined];
    case 10:
      return [`UPDATE comment SET issue_id = ${iid} WHERE id = ${cid}`, undefined];
    case 11:
      return [`DELETE FROM comment WHERE id = ${cid}`, undefined];
    case 12:
      return [`DELETE FROM comment WHERE issue_id = ${iid}`, undefined];
    default: {
      // Fresh ids above the random range, so COPY never hits a unique violation.
      const base = 1000 + r.below(1_000_000);
      const data = `${base}\t${iid}\tcopy\n${base + 1}\t${1 + r.below(ISSUE_IDS)}\tcopy\n`;
      return ["COPY comment FROM STDIN", data];
    }
  }
}

/** One random transaction on `c`; appends what happened to `log`. */
async function randomTxn(c: Conn, r: Rng, log: string[]) {
  const body: string[] = [];
  const run = async (sql: string, data?: string): Promise<boolean> => {
    try {
      await c.query(sql, data);
      body.push(sql);
      return true;
    } catch (e) {
      body.push(`${sql}  -- ERROR ${e}`);
      return false;
    }
  };
  if (!r.chance(70)) {
    const [sql, data] = randomStmt(r);
    await run(sql, data);
    log.push(`[${c.label}] ${body.join("; ")}`);
    return;
  }
  const rollback = r.chance(15);
  await c.exec("BEGIN");
  let ok = true;
  const n = 1 + r.below(4);
  for (let i = 0; i < n && ok; i++) {
    if (r.chance(20)) {
      ok &&= await run("SAVEPOINT sp");
      const [sql, data] = randomStmt(r);
      const stmtOk = await run(sql, data);
      if (!stmtOk) ok &&= await run("ROLLBACK TO SAVEPOINT sp");
      else ok &&= await run(r.chance(50) ? "ROLLBACK TO SAVEPOINT sp" : "RELEASE SAVEPOINT sp");
    } else {
      const [sql, data] = randomStmt(r);
      ok &&= await run(sql, data);
    }
  }
  const end = rollback || !ok ? "ROLLBACK" : "COMMIT";
  let tail = "";
  try {
    await c.query(end);
  } catch (e) {
    tail = `  -- ERROR ${e}`;
  }
  log.push(`[${c.label}] BEGIN; ${body.join("; ")}; ${end}${tail}`);
}

async function fuzz() {
  const seed = process.env.REACTIVE_FUZZ_SEED
    ? BigInt(process.env.REACTIVE_FUZZ_SEED)
    : BigInt(Date.now() % 1_000_000_007);
  const rounds = envNum("REACTIVE_FUZZ_ROUNDS", 20);
  const writers = envNum("REACTIVE_FUZZ_WRITERS", 3);
  const txns = envNum("REACTIVE_FUZZ_TXNS", 4);
  const truncatePct = envNum("REACTIVE_FUZZ_TRUNCATE", 8);
  const repro =
    `REACTIVE_FUZZ_SEED=${seed} REACTIVE_FUZZ_WRITERS=${writers} ` +
    `REACTIVE_FUZZ_TXNS=${txns} REACTIVE_FUZZ_TRUNCATE=${truncatePct}`;
  console.log(`differential fuzz: ${repro} REACTIVE_FUZZ_ROUNDS=${rounds}`);

  await withServer("fuzz", 2, async (srv) => {
    const w = await srv.conn("setup");
    await w.exec(SCHEMA);
    const r = new Rng(seed);
    const seedRows: string[] = [];
    for (let id = 1; id <= ISSUE_IDS / 2; id++) {
      seedRows.push(`(${id}, '${r.pick(TITLES)}', '${r.chance(70) ? "open" : "closed"}', ${r.below(25)})`);
    }
    await w.exec(`INSERT INTO issue VALUES ${seedRows.join(", ")}`);
    const seedComments: string[] = [];
    for (let id = 1; id <= COMMENT_IDS / 3; id++) seedComments.push(`(${id}, ${1 + r.below(ISSUE_IDS)}, 'seed')`);
    await w.exec(`INSERT INTO comment VALUES ${seedComments.join(", ")}`);

    const s = await Subscriber.create(srv, "subscriber");
    const subs: [string, Json, string][] = [
      ["open", { table: "issue", where: eq("status", "open"), orderBy: [["id", "asc"]] },
        "SELECT * FROM issue WHERE status = 'open'"],
      ["top5",
        { table: "issue", where: eq("status", "open"), orderBy: [["votes", "desc"], ["id", "asc"]], limit: 5 },
        "SELECT * FROM issue WHERE status = 'open' ORDER BY votes DESC, id LIMIT 5"],
      ["bottom3", { table: "issue", orderBy: [["votes", "asc"], ["id", "desc"]], limit: 3 },
        "SELECT * FROM issue ORDER BY votes ASC, id DESC LIMIT 3"],
      ["commented",
        { table: "issue", where: exists("EXISTS", "comment", "id", "issue_id"), orderBy: [["id", "asc"]] },
        "SELECT * FROM issue i WHERE EXISTS (SELECT 1 FROM comment c WHERE c.issue_id = i.id)"],
      ["quiet",
        { table: "issue", where: and(cmp("votes", ">=", 8), exists("NOT EXISTS", "comment", "id", "issue_id")),
          orderBy: [["id", "asc"]] },
        "SELECT * FROM issue i WHERE votes >= 8 AND NOT EXISTS (SELECT 1 FROM comment c WHERE c.issue_id = i.id)"],
      ["or",
        { table: "issue",
          where: { type: "or", conditions: [cmp("votes", ">", 20), eq("title", "a"),
                                            and(eq("status", "closed"), cmp("votes", "<", 3))] },
          orderBy: [["id", "asc"]] },
        "SELECT * FROM issue WHERE votes > 20 OR title = 'a' OR (status = 'closed' AND votes < 3)"],
      ["first_comments", { table: "comment", orderBy: [["issue_id", "asc"], ["id", "asc"]], limit: 6 },
        "SELECT * FROM comment ORDER BY issue_id, id LIMIT 6"],
    ];
    for (const [name, ast, sql] of subs) await s.subscribe(name, ast, sql);
    await s.hydrate(w);
    await s.assertConsistent(`fuzz hydration (seed ${seed})`);

    // `label` is written from the start but only subscribed to mid-run,
    // while writers are active: exercises the engine's hydration fence for a
    // newly watched table (writes racing the start of capture).
    await w.exec("CREATE TABLE label(id int PRIMARY KEY, issue_id int NOT NULL, name text NOT NULL)");
    const lateRound = Math.floor(rounds / 3);
    const conns = await Promise.all(Array.from({ length: writers }, (_, i) => srv.conn(`w${i}`)));
    let total = 0;
    for (let round = 0; round < rounds; round++) {
      s.beginStep();
      const roundSeed = seed ^ (BigInt(round) * 0x10000001n);
      const late =
        round === lateRound
          ? (async () => {
              await Bun.sleep(5);
              await s.subscribe(
                "labels_a",
                { table: "label", where: eq("name", "a"), orderBy: [["id", "asc"]] },
                "SELECT * FROM label WHERE name = 'a'",
              );
              await s.subscribe(
                "labelled_issues",
                { table: "issue", where: exists("EXISTS", "label", "id", "issue_id"), orderBy: [["id", "asc"]] },
                "SELECT * FROM issue i WHERE EXISTS (SELECT 1 FROM label l WHERE l.issue_id = i.id)",
              );
            })()
          : Promise.resolve();
      const logs = await Promise.all(
        conns.map(async (c, i) => {
          const wr = new Rng(roundSeed ^ (BigInt(i + 1) << 40n));
          const log: string[] = [];
          for (let t = 0; t < txns; t++) await randomTxn(c, wr, log);
          return log;
        }),
      );
      await late;
      const roundLog = logs.flat();
      if (round === lateRound) roundLog.push("[subscriber] subscribed labels_a + labelled_issues mid-round");
      if (new Rng(roundSeed).chance(truncatePct)) {
        await w.exec("TRUNCATE comment");
        roundLog.push("[setup] TRUNCATE comment");
      }
      await s.quiesce(w);
      const d = await s.diffAll();
      if (d.length) {
        console.error(`==== differential fuzz FAILED: seed ${seed}, round ${round} ====`);
        console.error(`reproduce: ${repro} REACTIVE_FUZZ_ROUNDS=${round + 1}`);
        console.error("-- ops of the failing round (every earlier round checked ok; order across writers is the");
        console.error("   per-writer order, writers ran concurrently):");
        for (const l of roundLog) console.error(`   ${l}`);
        console.error(`-- deltas of the failing round:\n${fmtDeltas(s.step)}`);
        throw new Error(`fuzz divergence (seed ${seed}, round ${round}):\n  ${d.join("\n  ")}`);
      }
      total += roundLog.length;
      if ((round + 1) % 5 === 0) console.log(`  round ${round + 1}/${rounds} ok`);
    }
    console.log(
      `differential fuzz: ${rounds} rounds, ${total} transactions, ${s.totalDeltas} deltas, all consistent`,
    );
    for (const c of conns) c.close();
    s.conn.close();
    w.close();
  });
}

// ===========================================================================

const suites: Record<string, () => Promise<void>> = { scenarios, sql: subscribeSql, fuzz };
const which = process.argv[2] ?? "all";
const names = which === "all" ? Object.keys(suites) : [which];
let failed = 0;
for (const name of names) {
  const f = suites[name];
  if (!f) {
    console.error(`unknown suite ${name}; one of: ${Object.keys(suites).join(", ")}, all`);
    process.exit(2);
  }
  console.log(`== ${name}`);
  try {
    await f();
    console.log(`== ${name}: PASS`);
  } catch (e) {
    failed++;
    console.error(`== ${name}: FAIL\n${e instanceof Error ? e.message : e}`);
  }
}
process.exit(failed ? 1 : 0);
