// Headless end-to-end check of the bridge: two WebSocket clients subscribe to
// every demo query, perform writes, and after each step the result folded
// from deltas (client side) must equal a fresh run of the same SQL.
//
//   bun run check.ts                 against a running bridge (mock or real)
//   BRIDGE=http://host:3000 RANDOM_OPS=200 SEED=7 bun run check.ts
//
// In mock mode the fresh query runs in the bridge's fake (/debug/query); in
// real mode it runs directly on the server (PGHOST/PGPORT/...).

import { SQL } from "bun";
import { LiveClient } from "./src/client.ts";
import { pgOptions } from "./src/pg.ts";
import type { Row, WriteOp } from "./src/protocol.ts";
import { ALL_QUERIES, QUERIES, type LiveQuery } from "./src/queries.ts";
import { deriveView } from "./src/store.ts";

const BRIDGE = process.env.BRIDGE ?? "http://localhost:3000";
const RANDOM_OPS = Number(process.env.RANDOM_OPS ?? 60);
const TIMEOUT_MS = Number(process.env.TIMEOUT_MS ?? 10_000);
let seed = Number(process.env.SEED ?? 42);

const wsUrl = `${BRIDGE.replace(/^http/, "ws")}/ws`;
const a = new LiveClient(wsUrl);
const b = new LiveClient(wsUrl);
const clients = { a, b };
let failed = false;

for (const [name, c] of Object.entries(clients)) {
  c.onError = (message, key) => {
    console.error(`client ${name}: error${key ? ` (${key})` : ""}: ${message}`);
    failed = true;
  };
}

await a.connect();
await b.connect();
const mode = a.mode!;
console.log(`bridge ${BRIDGE} (${mode})`);

const pg = mode === "pg" ? new SQL({ ...pgOptions(), max: 1 }) : null;

async function direct(sql: string): Promise<Row[]> {
  if (pg) return [...(await pg.unsafe(sql))];
  const res = await fetch(`${BRIDGE}/debug/query?sql=${encodeURIComponent(sql)}`);
  if (!res.ok) throw new Error(`debug query failed: ${await res.text()}`);
  return res.json();
}

/** Canonical JSON of a row list (sorted keys) for comparison. */
function canon(rows: Row[]): string {
  return JSON.stringify(rows.map((r) => Object.fromEntries(Object.entries(r).sort(([x], [y]) => (x < y ? -1 : 1)))));
}

type Mismatch = { client: string; query: string; folded: string; fresh: string };

async function mismatches(only?: LiveClient[]): Promise<Mismatch[]> {
  const out: Mismatch[] = [];
  const fresh = new Map<string, string>();
  for (const q of ALL_QUERIES) fresh.set(q.key, canon(await direct(q.sql)));
  for (const [name, c] of Object.entries(clients)) {
    if (only && !only.includes(c)) continue;
    for (const q of ALL_QUERIES) {
      const sub = c.store.subs.get(q.key);
      const folded = canon(sub ? deriveView(sub, q) : []);
      if (folded !== fresh.get(q.key)) out.push({ client: name, query: q.key, folded, fresh: fresh.get(q.key)! });
    }
  }
  return out;
}

/** Waits until folded views equal fresh queries; returns the elapsed ms. */
async function consistent(label: string, only?: LiveClient[]): Promise<number> {
  const started = performance.now();
  let last: Mismatch[] = [];
  while (performance.now() - started < TIMEOUT_MS) {
    last = await mismatches(only);
    if (last.length === 0) return performance.now() - started;
    await Bun.sleep(10);
  }
  failed = true;
  console.error(`FAIL ${label}: not consistent after ${TIMEOUT_MS} ms`);
  for (const m of last) console.error(`  client ${m.client} ${m.query}\n    folded: ${m.folded}\n    fresh:  ${m.fresh}`);
  return NaN;
}

// ---------------------------------------------------------------- phases --

for (const c of [a, b]) for (const q of ALL_QUERIES) c.subscribe(q);
console.log(`hydration: consistent after ${(await consistent("hydration")).toFixed(0)} ms`);

// Scripted: write through A, time until B (the other tab) shows it.
const latencies: number[] = [];
async function step(label: string, op: WriteOp): Promise<void> {
  const started = performance.now();
  await a.write(op);
  if (Number.isNaN(await consistent(label, [b]))) return;
  const ms = performance.now() - started;
  latencies.push(ms);
  console.log(`  ${label.padEnd(28)} visible in other client after ${ms.toFixed(1)} ms`);
}

console.log("scripted writes (client A -> client B):");
await step("insert issue", { op: "insert_issue", title: "check.ts issue" });
const [created] = await direct("SELECT * FROM issue ORDER BY id DESC LIMIT 1");
const id = created!.id as number;
for (let i = 0; i < 12; i++) await step(`upvote #${id} (${i + 1})`, { op: "upvote", id });
await step(`comment on #${id}`, { op: "add_comment", issue_id: id, body: "from check.ts" });
await step(`close #${id}`, { op: "set_status", id, status: "closed" });
await step(`reopen #${id}`, { op: "set_status", id, status: "open" });
await step(`delete #${id}`, { op: "delete_issue", id });

// Random: concurrent bursts from both clients without waiting in between.
function rand(n: number): number {
  seed = (seed * 1103515245 + 12345) % 2 ** 31;
  return seed % n;
}
async function randomOp(): Promise<WriteOp> {
  const issues = await direct(QUERIES.allIssues.sql);
  const pickId = () => (issues.length ? (issues[rand(issues.length)]!.id as number) : 1);
  switch (rand(7)) {
    case 0: return { op: "insert_issue", title: `random ${rand(1000)}` };
    case 1: return { op: "add_comment", issue_id: pickId(), body: `note ${rand(1000)}` };
    case 2: return { op: "set_status", id: pickId(), status: rand(2) ? "open" : "closed" };
    case 3: return issues.length > 4 ? { op: "delete_issue", id: pickId() } : { op: "upvote", id: pickId() };
    default: return { op: "upvote", id: pickId() };
  }
}

console.log(`random writes: ${RANDOM_OPS} ops (seed ${seed})`);
let rejected = 0;
for (let done = 0; done < RANDOM_OPS; ) {
  const burst: Promise<unknown>[] = [];
  for (let i = 0; i < 10 && done < RANDOM_OPS; i++, done++) {
    const op = await randomOp();
    burst.push((rand(2) ? a : b).write(op).catch(() => rejected++));
  }
  await Promise.all(burst);
  await consistent(`random burst ending at op ${done}`);
}
console.log(`  consistent (${rejected} writes rejected by constraints, expected under concurrency)`);

// Unsubscribe / resubscribe: B misses writes, then must rehydrate correctly.
b.subscribe(QUERIES.topOpen);
await a.write({ op: "insert_issue", title: "after resubscribe" });
await consistent("resubscribe");
console.log("resubscribe: consistent");

// Protocol anomalies (e.g. an add for a row the client already has).
for (const [name, c] of Object.entries(clients)) {
  for (const [key, sub] of c.store.subs) {
    if (sub.anomalies.length === 0) continue;
    failed = true;
    console.error(`FAIL client ${name} ${key}: ${sub.anomalies.length} anomalies, first: ${sub.anomalies[0]}`);
  }
}

const sorted = [...latencies].sort((x, y) => x - y);
const pct = (p: number) => sorted[Math.min(sorted.length - 1, Math.floor(p * sorted.length))]!.toFixed(1);
console.log(`write -> other client latency: p50 ${pct(0.5)} ms, p90 ${pct(0.9)} ms, max ${pct(1)} ms`);

a.close();
b.close();
await pg?.close();
console.log(failed ? "CHECK FAILED" : "CHECK PASSED");
process.exit(failed ? 1 : 0);
