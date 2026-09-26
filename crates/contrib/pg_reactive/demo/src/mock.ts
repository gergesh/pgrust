// In-memory fake of the reactive.* SQL API for developing the demo without a
// server. It is not incremental: every commit re-evaluates each subscription
// and diffs against what was delivered, which is enough to exercise the
// protocol (hydration, add/remove/edit, related rows of EXISTS subqueries,
// and 'reset' when MOCK_RESET_EVERY=n forces one every n commits).
//
// The SQL subset mirrors subscribe_sql: SELECT * FROM t [WHERE ...]
// [ORDER BY col [ASC|DESC], ...] [LIMIT n], where conditions are AND/OR/NOT
// of `col <op> literal`, `col IS [NOT] NULL` and correlated
// `[NOT] EXISTS (SELECT ... FROM child WHERE ...)`.

import type { Backend, PollRow, ReactiveSession } from "./backend.ts";
import type { Row, WriteOp } from "./protocol.ts";
import { compareBy, keyOf } from "./store.ts";

// ---------------------------------------------------------------- parser --

type Token = { kind: "id" | "num" | "str" | "op"; text: string };

function tokenize(sql: string): Token[] {
  const re = /\s*(?:(\d+(?:\.\d+)?)|'((?:[^']|'')*)'|([A-Za-z_][A-Za-z0-9_]*)|(<>|!=|<=|>=|[=<>(),.*]))/y;
  const out: Token[] = [];
  let pos = 0;
  while (pos < sql.length) {
    if (/^\s*;?\s*$/.test(sql.slice(pos))) break;
    re.lastIndex = pos;
    const m = re.exec(sql);
    if (!m) throw new Error(`mock: cannot tokenize near "${sql.slice(pos, pos + 20)}"`);
    pos = re.lastIndex;
    if (m[1] !== undefined) out.push({ kind: "num", text: m[1] });
    else if (m[2] !== undefined) out.push({ kind: "str", text: m[2].replaceAll("''", "'") });
    else if (m[3] !== undefined) out.push({ kind: "id", text: m[3] });
    else out.push({ kind: "op", text: m[4]! });
  }
  return out;
}

type ColRef = { table?: string; column: string };
type Operand = { col: ColRef } | { value: unknown };
type Expr =
  | { kind: "and" | "or"; args: Expr[] }
  | { kind: "not"; arg: Expr }
  | { kind: "cmp"; op: string; left: Operand; right: Operand }
  | { kind: "isnull"; col: ColRef; negated: boolean }
  | { kind: "exists"; sub: Select };

export interface Select {
  table: string;
  where?: Expr;
  orderBy: [string, "asc" | "desc"][];
  limit?: number;
}

class Parser {
  private i = 0;
  constructor(private readonly toks: Token[]) {}

  private peek(): Token | undefined {
    return this.toks[this.i];
  }
  private isKw(kw: string): boolean {
    const t = this.peek();
    return t?.kind === "id" && t.text.toLowerCase() === kw;
  }
  private acceptKw(kw: string): boolean {
    if (!this.isKw(kw)) return false;
    this.i++;
    return true;
  }
  private expectKw(kw: string): void {
    if (!this.acceptKw(kw)) this.fail(`expected ${kw.toUpperCase()}`);
  }
  private acceptOp(op: string): boolean {
    const t = this.peek();
    if (t?.kind !== "op" || t.text !== op) return false;
    this.i++;
    return true;
  }
  private expectOp(op: string): void {
    if (!this.acceptOp(op)) this.fail(`expected "${op}"`);
  }
  private ident(): string {
    const t = this.peek();
    if (t?.kind !== "id") this.fail("expected identifier");
    this.i++;
    return t!.text.toLowerCase();
  }
  private fail(msg: string): never {
    const near = this.toks.slice(this.i, this.i + 4).map((t) => t.text).join(" ");
    throw new Error(`mock subscribe_sql: ${msg} near "${near || "end of input"}"`);
  }

  parseTop(): Select {
    const s = this.select();
    if (this.i !== this.toks.length) this.fail("unsupported trailing input");
    return s;
  }

  private select(): Select {
    this.expectKw("select");
    if (!this.acceptOp("*")) {
      const t = this.peek();
      if (t?.kind === "num") this.i++;
      else this.fail("only SELECT * (or SELECT 1 in EXISTS) is supported");
    }
    this.expectKw("from");
    const table = this.ident();
    const s: Select = { table, orderBy: [] };
    if (this.acceptKw("where")) s.where = this.or();
    if (this.acceptKw("order")) {
      this.expectKw("by");
      do {
        const col = this.colRef().column;
        const dir = this.acceptKw("desc") ? "desc" : (this.acceptKw("asc"), "asc");
        s.orderBy.push([col, dir]);
      } while (this.acceptOp(","));
    }
    if (this.acceptKw("limit")) {
      const t = this.peek();
      if (t?.kind !== "num") this.fail("expected LIMIT count");
      this.i++;
      s.limit = Number(t!.text);
    }
    return s;
  }

  private or(): Expr {
    const args = [this.and()];
    while (this.acceptKw("or")) args.push(this.and());
    return args.length === 1 ? args[0]! : { kind: "or", args };
  }
  private and(): Expr {
    const args = [this.not()];
    while (this.acceptKw("and")) args.push(this.not());
    return args.length === 1 ? args[0]! : { kind: "and", args };
  }
  private not(): Expr {
    if (this.acceptKw("not")) return { kind: "not", arg: this.not() };
    return this.primary();
  }
  private primary(): Expr {
    if (this.acceptOp("(")) {
      const e = this.or();
      this.expectOp(")");
      return e;
    }
    if (this.acceptKw("exists")) {
      this.expectOp("(");
      const sub = this.select();
      this.expectOp(")");
      return { kind: "exists", sub };
    }
    const left = this.operand();
    if (this.acceptKw("is")) {
      const negated = this.acceptKw("not");
      this.expectKw("null");
      if (!("col" in left)) this.fail("IS NULL needs a column");
      return { kind: "isnull", col: left.col, negated };
    }
    const t = this.peek();
    if (t?.kind !== "op" || !["=", "<>", "!=", "<", "<=", ">", ">="].includes(t.text)) {
      this.fail("expected comparison operator");
    }
    this.i++;
    return { kind: "cmp", op: t!.text === "!=" ? "<>" : t!.text, left, right: this.operand() };
  }
  private operand(): Operand {
    const t = this.peek();
    if (t?.kind === "num") {
      this.i++;
      return { value: Number(t.text) };
    }
    if (t?.kind === "str") {
      this.i++;
      return { value: t.text };
    }
    if (this.isKw("true") || this.isKw("false")) return { value: this.ident() === "true" };
    if (this.acceptKw("null")) return { value: null };
    return { col: this.colRef() };
  }
  private colRef(): ColRef {
    const first = this.ident();
    if (this.acceptOp(".")) return { table: first, column: this.ident() };
    return { column: first };
  }
}

export function parseSelect(sql: string): Select {
  return new Parser(tokenize(sql)).parseTop();
}

// ------------------------------------------------------------- evaluator --

const PRIMARY_KEYS: Record<string, string[]> = { issue: ["id"], comment: ["id"] };

type Tables = Record<string, Map<string, Row>>;
/** Innermost scope last: [table name, row]. */
type Scope = [string, Row][];
/** Related (non-root) rows justifying an EXISTS, collected during evaluation. */
type Related = [string, Row][];

function lookup(scope: Scope, ref: ColRef): unknown {
  for (let i = scope.length - 1; i >= 0; i--) {
    const [tbl, row] = scope[i]!;
    if (ref.table === undefined ? ref.column in row : ref.table === tbl) {
      if (!(ref.column in row)) throw new Error(`mock: no column ${tbl}.${ref.column}`);
      return row[ref.column];
    }
  }
  throw new Error(`mock: unknown column ${ref.table ? `${ref.table}.` : ""}${ref.column}`);
}

function cmp(op: string, a: unknown, b: unknown): boolean | null {
  if (a === null || b === null) return null;
  const x = a as number | string;
  const y = b as number | string;
  switch (op) {
    case "=": return x === y;
    case "<>": return x !== y;
    case "<": return x < y;
    case "<=": return x <= y;
    case ">": return x > y;
    case ">=": return x >= y;
  }
  throw new Error(`mock: bad operator ${op}`);
}

function evalExpr(e: Expr, tables: Tables, scope: Scope, related: Related): boolean | null {
  const val = (o: Operand) => ("col" in o ? lookup(scope, o.col) : o.value);
  switch (e.kind) {
    case "and": {
      let r: boolean | null = true;
      for (const a of e.args) {
        const v = evalExpr(a, tables, scope, related);
        if (v === false) return false;
        if (v === null) r = null;
      }
      return r;
    }
    case "or": {
      let r: boolean | null = false;
      for (const a of e.args) {
        const v = evalExpr(a, tables, scope, related);
        if (v === true) return true;
        if (v === null) r = null;
      }
      return r;
    }
    case "not": {
      const v = evalExpr(e.arg, tables, scope, related);
      return v === null ? null : !v;
    }
    case "cmp":
      return cmp(e.op, val(e.left), val(e.right));
    case "isnull":
      return (lookup(scope, e.col) === null) !== e.negated;
    case "exists": {
      const matches = evalSelect(e.sub, tables, scope).rows;
      related.push(...matches.map((r): [string, Row] => [e.sub.table, r]));
      return matches.length > 0;
    }
  }
}

function evalSelect(s: Select, tables: Tables, outer: Scope = []): { rows: Row[]; related: Related } {
  const t = tables[s.table];
  if (!t) throw new Error(`mock: relation "${s.table}" does not exist`);
  const hits: { row: Row; related: Related }[] = [];
  for (const row of t.values()) {
    const related: Related = [];
    if (!s.where || evalExpr(s.where, tables, [...outer, [s.table, row]], related) === true) {
      hits.push({ row, related });
    }
  }
  hits.sort((a, b) => compareBy(s.orderBy)(a.row, b.row));
  const kept = s.limit === undefined ? hits : hits.slice(0, s.limit);
  return { rows: kept.map((h) => h.row), related: kept.flatMap((h) => h.related) };
}

// -------------------------------------------------------------- database --

function rowKey(tbl: string, row: Row): Row {
  return Object.fromEntries(PRIMARY_KEYS[tbl]!.map((c) => [c, row[c]]));
}

class MockSub {
  /** "tbl\0key" -> row, as last delivered to the client. */
  delivered = new Map<string, [string, Row]>();
  constructor(readonly id: number, readonly query: Select) {}
}

// Same seed as schema.sql.
const SEED_ISSUES: [number, string, string, number][] = [
  [1, "Crash when subscribing to an empty table", "open", 7],
  [2, "Support ORDER BY on expressions", "open", 4],
  [3, "Document the poll() timeout semantics", "closed", 2],
  [4, "Deltas arrive out of order under load", "open", 9],
  [5, "Add a NOTIFY-based wakeup for idle clients", "open", 5],
  [6, "RLS predicates are not applied", "open", 3],
  [7, "Typo in the README", "closed", 1],
];
const SEED_COMMENTS: [number, number, string][] = [
  [1, 1, "Reproduced on main."],
  [2, 1, "Only happens right after CREATE TABLE."],
  [3, 4, "Can you share the workload?"],
  [4, 5, "Planned for M2."],
];

export class MockDb implements Backend {
  readonly mode = "mock" as const;
  readonly tables: Tables = { issue: new Map(), comment: new Map() };
  private version = 1;
  private nextSubId = 1;
  private readonly sessions = new Set<MockSession>();

  constructor(private readonly resetEvery = 0) {
    for (const [id, title, status, votes] of SEED_ISSUES) this.put("issue", { id, title, status, votes });
    for (const [id, issue_id, body] of SEED_COMMENTS) this.put("comment", { id, issue_id, body });
  }

  private put(tbl: string, row: Row): void {
    this.tables[tbl]!.set(keyOf(rowKey(tbl, row)), row);
  }
  private get(tbl: string, id: number): Row | undefined {
    return this.tables[tbl]!.get(keyOf({ id }));
  }
  private nextId(tbl: string): number {
    let max = 0;
    for (const r of this.tables[tbl]!.values()) max = Math.max(max, r.id as number);
    return max + 1;
  }

  openSession(): ReactiveSession {
    const s = new MockSession(this);
    this.sessions.add(s);
    return s;
  }
  dropSession(s: MockSession): void {
    this.sessions.delete(s);
  }
  allocSubId(): number {
    return this.nextSubId++;
  }
  currentVersion(): number {
    return this.version;
  }

  /** Runs a query directly (the "fresh query" side of a consistency check). */
  query(sql: string): Row[] {
    return evalSelect(parseSelect(sql), this.tables).rows;
  }

  /** Current result of a subscription: root rows plus related rows, by table+key. */
  materialize(q: Select): Map<string, [string, Row]> {
    const { rows, related } = evalSelect(q, this.tables);
    const out = new Map<string, [string, Row]>();
    for (const [tbl, row] of [...rows.map((r): [string, Row] => [q.table, r]), ...related]) {
      out.set(`${tbl}\0${keyOf(rowKey(tbl, row))}`, [tbl, row]);
    }
    return out;
  }

  async write(w: WriteOp): Promise<void> {
    // Validate fully before mutating so a failed write leaves no trace.
    switch (w.op) {
      case "insert_issue":
        this.put("issue", { id: this.nextId("issue"), title: w.title, status: "open", votes: 0 });
        break;
      case "add_comment":
        if (!this.get("issue", w.issue_id)) {
          throw new Error(`insert or update on table "comment" violates foreign key constraint (issue ${w.issue_id})`);
        }
        this.put("comment", { id: this.nextId("comment"), issue_id: w.issue_id, body: w.body });
        break;
      case "upvote": {
        const r = this.get("issue", w.id);
        if (r) this.put("issue", { ...r, votes: (r.votes as number) + 1 });
        break;
      }
      case "set_status": {
        const r = this.get("issue", w.id);
        if (r) this.put("issue", { ...r, status: w.status });
        break;
      }
      case "delete_issue":
        for (const [k, c] of this.tables.comment!) if (c.issue_id === w.id) this.tables.comment!.delete(k);
        this.tables.issue!.delete(keyOf({ id: w.id }));
        break;
    }
    this.commit();
  }

  private commit(): void {
    this.version++;
    const reset = this.resetEvery > 0 && this.version % this.resetEvery === 0;
    for (const s of this.sessions) s.advance(this.version, reset);
  }

  async close(): Promise<void> {}
}

class MockSession implements ReactiveSession {
  private readonly subs = new Map<number, MockSub>();
  private pending: PollRow[] = [];
  private wake: (() => void) | null = null;

  constructor(private readonly db: MockDb) {}

  async subscribeSql(sql: string): Promise<number> {
    const sub = new MockSub(this.db.allocSubId(), parseSelect(sql));
    this.subs.set(sub.id, sub);
    this.diff(sub, this.db.currentVersion(), false);
    return sub.id;
  }

  advance(version: number, reset: boolean): void {
    for (const sub of this.subs.values()) this.diff(sub, version, reset);
  }

  private diff(sub: MockSub, version: number, reset: boolean): void {
    const next = this.db.materialize(sub.query);
    const out: PollRow[] = [];
    const emit = (op: PollRow["op"], tbl: string | null, row: Row | null) =>
      out.push({ sub_id: sub.id, version, op, tbl, row_key: tbl && row ? rowKey(tbl, row) : null, row });
    if (reset) {
      emit("reset", null, null);
      for (const [tbl, row] of next.values()) emit("add", tbl, row);
    } else {
      for (const [k, [tbl, row]] of sub.delivered) if (!next.has(k)) emit("remove", tbl, row);
      for (const [k, [tbl, row]] of next) {
        const old = sub.delivered.get(k);
        if (!old) emit("add", tbl, row);
        else if (JSON.stringify(old[1]) !== JSON.stringify(row)) emit("edit", tbl, row);
      }
    }
    sub.delivered = next;
    if (out.length === 0) return;
    this.pending.push(...out);
    this.wake?.();
  }

  async poll(timeoutMs: number): Promise<PollRow[]> {
    if (this.pending.length === 0 && timeoutMs > 0) {
      await new Promise<void>((resolve) => {
        const timer = setTimeout(resolve, timeoutMs);
        this.wake = () => {
          clearTimeout(timer);
          resolve();
        };
      });
      this.wake = null;
    }
    const rows = this.pending;
    this.pending = [];
    return rows;
  }

  async unsubscribe(subId: number): Promise<void> {
    this.subs.delete(subId);
    this.pending = this.pending.filter((r) => r.sub_id !== subId);
  }

  async close(): Promise<void> {
    this.db.dropSession(this);
    this.wake?.();
  }
}
