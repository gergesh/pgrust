// Client-side fold of reactive.poll() changes into per-subscription row stores,
// and derivation of the displayed result. Shared by the browser and check.ts.

import type { Change, Row } from "./protocol.ts";
import type { LiveQuery } from "./queries.ts";

/** Stable identity of a row: its primary-key object with sorted keys. */
export function keyOf(rowKey: Row): string {
  return JSON.stringify(Object.keys(rowKey).sort().map((k) => [k, rowKey[k]]));
}

function pick(row: Row, columns: string[]): Row {
  return Object.fromEntries(columns.map((c) => [c, row[c]]));
}

/** Normalized rows of one subscription: table -> row key -> row. */
export class SubStore {
  readonly tables = new Map<string, Map<string, Row>>();
  version = 0;
  /** Changes that do not fit the current state (e.g. add of a present row). */
  readonly anomalies: string[] = [];

  private table(tbl: string): Map<string, Row> {
    let t = this.tables.get(tbl);
    if (!t) this.tables.set(tbl, (t = new Map()));
    return t;
  }

  apply(c: Change): void {
    this.version = Math.max(this.version, c.version);
    if (c.op === "reset") {
      this.tables.clear();
      return;
    }
    if (!c.tbl || !c.rowKey) {
      this.anomalies.push(`${c.op} without tbl/row_key`);
      return;
    }
    const t = this.table(c.tbl);
    const k = keyOf(c.rowKey);
    switch (c.op) {
      case "add":
        if (t.has(k)) this.anomalies.push(`add of present ${c.tbl} ${k}`);
        if (c.row) t.set(k, c.row);
        else this.anomalies.push(`add without row ${c.tbl} ${k}`);
        break;
      case "remove":
        if (!t.delete(k)) this.anomalies.push(`remove of absent ${c.tbl} ${k}`);
        break;
      case "edit": {
        if (!t.delete(k)) this.anomalies.push(`edit of absent ${c.tbl} ${k}`);
        if (!c.row) {
          this.anomalies.push(`edit without row ${c.tbl} ${k}`);
          break;
        }
        // An edit may change the primary key; re-key from the new row.
        t.set(keyOf(pick(c.row, Object.keys(c.rowKey))), c.row);
        break;
      }
    }
  }

  rows(tbl: string): Row[] {
    return [...(this.tables.get(tbl)?.values() ?? [])];
  }
}

/** Postgres-like ordering: nulls sort last ascending, first descending. */
function compareValues(a: unknown, b: unknown): number {
  if (a === b) return 0;
  if (a === null || a === undefined) return 1;
  if (b === null || b === undefined) return -1;
  if (typeof a === "number" && typeof b === "number") return a - b;
  if (typeof a === "boolean" && typeof b === "boolean") return Number(a) - Number(b);
  const sa = String(a);
  const sb = String(b);
  return sa < sb ? -1 : sa > sb ? 1 : 0;
}

export function compareBy(orderBy: LiveQuery["orderBy"]) {
  return (a: Row, b: Row): number => {
    for (const [col, dir] of orderBy) {
      const c = compareValues(a[col], b[col]);
      if (c !== 0) return dir === "asc" ? c : -c;
    }
    return 0;
  };
}

/** The displayed result: root-table rows in query order, limited. */
export function deriveView(sub: SubStore, q: LiveQuery): Row[] {
  const rows = sub.rows(q.table).sort(compareBy(q.orderBy));
  return q.limit === undefined ? rows : rows.slice(0, q.limit);
}

/** All subscriptions of one client, keyed by the client's subscription key. */
export class Store {
  readonly subs = new Map<string, SubStore>();

  sub(key: string): SubStore {
    let s = this.subs.get(key);
    if (!s) this.subs.set(key, (s = new SubStore()));
    return s;
  }

  /** Applies one poll batch in order; returns the keys that changed. */
  applyBatch(changes: Change[]): Set<string> {
    const touched = new Set<string>();
    for (const c of changes) {
      this.sub(c.key).apply(c);
      touched.add(c.key);
    }
    return touched;
  }
}
