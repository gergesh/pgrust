// Server lifecycle + the folding subscriber (see e2e.ts for the overview).

import { existsSync, mkdirSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { Conn, lit } from "./wire.ts";

// ---------------------------------------------------------------------------
// Server
// ---------------------------------------------------------------------------

const REPO = resolve(import.meta.dir, "../../../../..");

function findPgBin(): string {
  const cands = [
    process.env.PGINSTALL,
    "/tmp/pgrust_pginstall/bin",
    "/opt/homebrew/opt/postgresql@18/bin",
    "/opt/homebrew/bin",
  ].filter((c): c is string => !!c);
  const hit = cands.find((c) => existsSync(join(c, "initdb")));
  if (!hit) throw new Error("no PostgreSQL 18 initdb found (set PGINSTALL)");
  return hit;
}

function tzdir(pgbin: string): string | null {
  for (const share of ["../share/postgresql/timezone", "../share/postgresql@18/timezone"]) {
    const d = resolve(pgbin, share);
    if (existsSync(d)) return d;
  }
  return null;
}

export class Server {
  private constructor(
    readonly proc: Bun.Subprocess,
    readonly sock: string,
    readonly port: number,
    readonly log: string,
    readonly work: string,
  ) {}

  static async start(name: string, portOffset: number): Promise<Server> {
    const pgbin = findPgBin();
    const bin = process.env.REACTIVE_E2E_SERVER ?? join(REPO, "target/debug/postgres");
    if (!existsSync(bin)) throw new Error(`no server binary at ${bin} (set REACTIVE_E2E_SERVER)`);
    const port = Number(process.env.REACTIVE_E2E_PORT ?? 55700) + portOffset;
    const parent = process.env.REACTIVE_E2E_WORKDIR ?? tmpdir();
    const work = join(parent, `reactive_e2e_${name}`);
    rmSync(work, { recursive: true, force: true });
    mkdirSync(work, { recursive: true });
    const dd = join(work, "dd");
    // Unix socket paths are capped at 103 bytes: keep the socket short.
    const sock = `/tmp/pgrx${port}`;
    rmSync(sock, { recursive: true, force: true });
    mkdirSync(sock, { recursive: true });
    const log = join(work, "server.log");

    const init = Bun.spawnSync(
      [join(pgbin, "initdb"), "-D", dd, "--no-locale", "--encoding=UTF8", "-U", "postgres", "-A", "trust"],
      { stdout: "ignore", stderr: "pipe" },
    );
    if (init.exitCode !== 0) throw new Error(`initdb failed: ${init.stderr.toString()}`);

    const script =
      `ulimit -s 65520 2>/dev/null; exec "$1" -D "$2" -k "$3" -p ${port} ` +
      `-c listen_addresses= -c max_stack_depth=60000 -c io_method=sync ` +
      `-c autovacuum=off -c shared_preload_libraries=pg_reactive ` +
      `-c max_connections=40 >>"$4" 2>&1`;
    const env: Record<string, string> = {
      ...(process.env as Record<string, string>),
      RUST_MIN_STACK: "33554432",
      RUST_BACKTRACE: "1",
    };
    const tz = tzdir(pgbin);
    if (tz) {
      env.PGRUST_PGSHAREDIR = dirname(tz);
      env.PGRUST_TZDIR = tz;
    }
    const proc = Bun.spawn(["sh", "-c", script, "srv", bin, dd, sock, log], { env });
    const srv = new Server(proc, sock, port, log, work);
    await srv.waitReady();
    return srv;
  }

  private async waitReady() {
    const deadline = Date.now() + 120_000;
    while (Date.now() < deadline) {
      if (this.proc.exitCode !== null) {
        throw new Error(`server exited (${this.proc.exitCode}) during startup; log:\n${this.logTail(40)}`);
      }
      try {
        const c = await Conn.connect(this.sock, this.port, "probe");
        await c.query("SELECT 1");
        c.close();
        return;
      } catch {
        await Bun.sleep(300);
      }
    }
    throw new Error(`server never became ready; log:\n${this.logTail(40)}`);
  }

  conn(label: string): Promise<Conn> {
    return Conn.connect(this.sock, this.port, label);
  }

  logTail(n: number): string {
    const s = existsSync(this.log) ? readFileSync(this.log, "utf8") : "";
    return s.split("\n").slice(-n).join("\n");
  }

  /** Server-log lines that indicate a crash or an engine-side error.
   *  ERRORs in client sessions are the tests' own negative cases; only the
   *  engine worker's (identified by its startup line) count. */
  logProblems(): string[] {
    const lines = (existsSync(this.log) ? readFileSync(this.log, "utf8") : "").split("\n");
    const engine = lines.find((l) => l.includes("pg_reactive engine started"))?.match(/\[(\d+)\]/)?.[1];
    return lines.filter(
      (l) =>
        l.includes("PANIC") ||
        l.includes("panicked") ||
        l.includes("terminated by signal") ||
        l.includes("restarting engine transaction (error)") ||
        (engine !== undefined && new RegExp(`\\[${engine}\\] (ERROR|FATAL)`).test(l)),
    );
  }

  async stop(passed: boolean) {
    this.proc.kill("SIGINT");
    const deadline = Date.now() + 60_000;
    while (this.proc.exitCode === null && Date.now() < deadline) await Bun.sleep(200);
    if (this.proc.exitCode === null) this.proc.kill("SIGKILL");
    await this.proc.exited;
    rmSync(this.sock, { recursive: true, force: true });
    if (passed && process.env.REACTIVE_E2E_KEEP !== "1") {
      rmSync(join(this.work, "dd"), { recursive: true, force: true });
    } else {
      console.error(`server work dir kept: ${this.work}`);
    }
  }
}

/** Run `f` against a fresh server; stops it either way and fails on
 *  server-side crashes/errors too. */
export async function withServer(name: string, portOffset: number, f: (s: Server) => Promise<void>) {
  const srv = await Server.start(name, portOffset);
  let err: unknown = null;
  try {
    await f(srv);
  } catch (e) {
    err = e;
  }
  const problems = srv.logProblems();
  if (err || problems.length) {
    console.error(`---- server log tail (${srv.log}) ----\n${srv.logTail(60)}`);
  }
  await srv.stop(!err && problems.length === 0);
  if (err) throw err;
  if (problems.length) throw new Error(`server log reports problems:\n${problems.join("\n")}`);
}

// ---------------------------------------------------------------------------
// JSON canonicalization: engine values follow JS semantics (every number is
// an f64), so 5 and 5.0 must compare equal; object keys are sorted.
// ---------------------------------------------------------------------------

export type Json = null | boolean | number | string | Json[] | { [k: string]: Json };

export function canon(v: Json): string {
  if (v === null || typeof v !== "object") return JSON.stringify(v);
  if (Array.isArray(v)) return `[${v.map(canon).join(",")}]`;
  const keys = Object.keys(v).sort();
  return `{${keys.map((k) => `${JSON.stringify(k)}:${canon(v[k])}`).join(",")}}`;
}

// ---------------------------------------------------------------------------
// ZQL AST helpers (the wire shape of reactive.subscribe(jsonb))
// ---------------------------------------------------------------------------

export const eq = (col: string, v: Json): Json => cmp(col, "=", v);
export const cmp = (col: string, op: string, v: Json): Json => ({
  type: "simple",
  op,
  left: { type: "column", name: col },
  right: { type: "literal", value: v },
});
export const and = (...conditions: Json[]): Json => ({ type: "and", conditions });
export const or = (...conditions: Json[]): Json => ({ type: "or", conditions });
export const exists = (op: "EXISTS" | "NOT EXISTS", child: string, parentField: string, childField: string): Json => ({
  type: "correlatedSubquery",
  op,
  related: {
    correlation: { parentField: [parentField], childField: [childField] },
    subquery: { table: child, alias: `zsubq_${child}` },
  },
});

// ---------------------------------------------------------------------------
// Subscriber: one session owning several subscriptions, folding deltas
// ---------------------------------------------------------------------------

export type Delta = {
  sub_id: number;
  version: number;
  op: string;
  tbl: string;
  key: Json | null;
  row: Json | null;
};

export type Sub = {
  name: string;
  id: number;
  root: string;
  /** The same query in SQL, for the fresh-query comparison. */
  sql: string;
  /** table -> canonical key -> row */
  rows: Map<string, Map<string, Json>>;
  lastVersion: number;
};

export class Subscriber {
  subs: Sub[] = [];
  tickSub!: Sub;
  violations: string[] = [];
  totalDeltas = 0;
  private dropped = false;
  /** Every delta of the current step. */
  step: Delta[] = [];
  private constructor(readonly conn: Conn) {}

  static async create(srv: Server, label: string): Promise<Subscriber> {
    const s = new Subscriber(await srv.conn(label));
    s.tickSub = await s.subscribe("tick", { table: "tick", orderBy: [["id", "asc"]] }, "SELECT * FROM tick");
    return s;
  }

  async subscribe(name: string, ast: Json, sql: string): Promise<Sub> {
    const id = Number(await this.conn.scalar(`SELECT reactive.subscribe(${lit(JSON.stringify(ast))}::jsonb)`));
    return this.addSub(name, id, (ast as { table: string }).table, sql);
  }

  async subscribeSql(name: string, root: string, sql: string): Promise<Sub> {
    const id = Number(await this.conn.scalar(`SELECT reactive.subscribe_sql(${lit(sql)})`));
    return this.addSub(name, id, root, sql);
  }

  private addSub(name: string, id: number, root: string, sql: string): Sub {
    const sub: Sub = { name, id, root, sql, rows: new Map(), lastVersion: 0 };
    this.subs.push(sub);
    return sub;
  }

  async unsubscribe(sub: Sub) {
    await this.conn.exec(`SELECT reactive.unsubscribe(${sub.id})`);
    sub.rows.clear();
    sub.id = -1;
  }

  async poll(timeoutMs: number): Promise<Delta[]> {
    const rows = await this.conn.query(
      `SELECT sub_id, version, op, tbl, row_key::text, "row"::text FROM reactive.poll(NULL, ${timeoutMs})`,
    );
    const deltas = rows.map(
      (r): Delta => ({
        sub_id: Number(r[0]),
        version: Number(r[1]),
        op: r[2] ?? "",
        tbl: r[3] ?? "",
        key: r[4] === null ? null : JSON.parse(r[4]),
        row: r[5] === null ? null : JSON.parse(r[5]),
      }),
    );
    for (const d of deltas) {
      // Detection-power control: REACTIVE_E2E_SELFTEST_DROP=1 swallows the
      // first non-tick delta, which the next consistency check must catch.
      if (process.env.REACTIVE_E2E_SELFTEST_DROP === "1" && !this.dropped && d.sub_id !== this.tickSub?.id) {
        this.dropped = true;
        continue;
      }
      this.apply(d);
    }
    this.step.push(...deltas);
    this.totalDeltas += deltas.length;
    return deltas;
  }

  private apply(d: Delta) {
    const sub = this.subs.find((s) => s.id === d.sub_id);
    if (!sub) {
      this.violations.push(`delta for unknown/unsubscribed sub: ${JSON.stringify(d)}`);
      return;
    }
    // Versions are per commit batch; poll orders rows by subscription, so
    // they only have to be non-decreasing within one subscription.
    if (d.version < sub.lastVersion) {
      this.violations.push(`sub ${sub.name}: version went backwards: ${JSON.stringify(d)} after ${sub.lastVersion}`);
    }
    sub.lastVersion = Math.max(sub.lastVersion, d.version);
    const bad = (m: string) => this.violations.push(`sub ${sub.name} (${sub.id}): ${m}: ${JSON.stringify(d)}`);
    const tblName = d.tbl.replace(/^public\./, "");
    let tbl = sub.rows.get(tblName);
    if (!tbl) sub.rows.set(tblName, (tbl = new Map()));
    switch (d.op) {
      case "add":
        if (d.key === null || d.row === null) return bad("add without key/row");
        if (tbl.has(canon(d.key))) bad("add of a key already present");
        tbl.set(canon(d.key), d.row);
        break;
      case "remove":
        if (d.key === null) return bad("remove without key");
        if (!tbl.delete(canon(d.key))) bad("remove of an absent key");
        break;
      case "edit": {
        if (d.key === null || d.row === null) return bad("edit without key/row");
        if (!tbl.delete(canon(d.key))) bad("edit of an absent key");
        // New key: the old key's columns, taken from the new row.
        let newKey: Json = d.key;
        if (d.key && typeof d.key === "object" && !Array.isArray(d.key)) {
          const row = d.row as { [k: string]: Json };
          newKey = Object.fromEntries(Object.keys(d.key).map((c) => [c, row[c] ?? null]));
        }
        if (tbl.has(canon(newKey))) bad("edit onto a key already present");
        tbl.set(canon(newKey), d.row);
        break;
      }
      case "reset":
        sub.rows.clear();
        break;
      default:
        bad(`unknown op ${d.op}`);
    }
  }

  beginStep() {
    this.step = [];
  }

  /** Bump `tick` from `writer` and poll until the edit arrives: the engine
   *  applies queued transactions in commit order, so every commit before the
   *  bump has then been applied and delivered. */
  async quiesce(writer: Conn) {
    const n = Number(await writer.scalar("UPDATE tick SET n = n + 1 WHERE id = 1 RETURNING n"));
    const deadline = Date.now() + 60_000;
    for (;;) {
      await this.poll(2000);
      const v = this.tickValue();
      if (v !== null && v >= n) {
        await this.poll(0);
        return;
      }
      if (Date.now() > deadline) {
        throw new Error(
          `engine never delivered tick ${n} (last seen ${v}); deltas this step:\n${fmtDeltas(this.step)}`,
        );
      }
    }
  }

  tickValue(): number | null {
    const t = this.tickSub.rows.get("tick");
    const row = t?.values().next().value as { n?: number } | undefined;
    return row?.n ?? null;
  }

  async hydrate(writer: Conn) {
    this.beginStep();
    await this.quiesce(writer);
  }

  /** Folded view == fresh query, for every live subscription. */
  async diffAll(): Promise<string[]> {
    const out = this.violations;
    this.violations = [];
    for (const sub of this.subs) {
      if (sub.id < 0) continue;
      const m = await this.diffOne(sub);
      if (m) out.push(m);
    }
    return out;
  }

  private async diffOne(sub: Sub): Promise<string | null> {
    const fresh = new Map<string, number>();
    for (const r of await this.conn.query(`SELECT to_jsonb(q)::text FROM (${sub.sql}) q`)) {
      const k = canon(JSON.parse(r[0]!));
      fresh.set(k, (fresh.get(k) ?? 0) + 1);
    }
    const folded = new Map<string, number>();
    for (const r of sub.rows.get(sub.root)?.values() ?? []) {
      const k = canon(r);
      folded.set(k, (folded.get(k) ?? 0) + 1);
    }
    const extra = [...sub.rows].filter(([t, r]) => t !== sub.root && r.size > 0).map(([t]) => t);
    const missing = [...fresh.keys()].filter((k) => folded.get(k) !== fresh.get(k)).sort();
    const unexpected = [...folded.keys()].filter((k) => fresh.get(k) !== folded.get(k)).sort();
    if (!missing.length && !unexpected.length && !extra.length) return null;
    return (
      `sub ${sub.name} (id ${sub.id}) diverged from \`${sub.sql}\`:\n` +
      `    missing from folded view:   ${missing.join(" ")}\n` +
      `    unexpected in folded view:  ${unexpected.join(" ")}\n` +
      `    rows of non-root tables:    ${extra.join(" ")}`
    );
  }

  async assertConsistent(ctx: string) {
    const d = await this.diffAll();
    if (d.length) {
      throw new Error(`${ctx}:\n  ${d.join("\n  ")}\n  deltas of this step:\n${fmtDeltas(this.step)}`);
    }
  }

  /** This step's deltas of `sub`, as [op, canonical key]. */
  ops(sub: Sub): [string, string][] {
    return this.step.filter((d) => d.sub_id === sub.id).map((d) => [d.op, d.key === null ? "" : canon(d.key)]);
  }
}

export function fmtDeltas(ds: Delta[]): string {
  return ds.map((d) => `    v${d.version} sub ${d.sub_id} ${d.op} ${d.tbl} ${JSON.stringify(d.key)} ${JSON.stringify(d.row)}`).join("\n");
}

export const keyId = (id: number): string => canon({ id });

export const hasOp = (ops: [string, string][], op: string, id: number): boolean =>
  ops.some(([o, k]) => o === op && k === keyId(id));

export const SCHEMA = `
  CREATE EXTENSION pg_reactive;
  CREATE TABLE tick(id int PRIMARY KEY, n int NOT NULL);
  INSERT INTO tick VALUES (1, 0);
  CREATE TABLE issue(id int PRIMARY KEY, title text NOT NULL, status text NOT NULL, votes int NOT NULL);
  CREATE TABLE comment(id int PRIMARY KEY, issue_id int NOT NULL, body text);
`;
