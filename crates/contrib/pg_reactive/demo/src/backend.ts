// What the bridge needs from the database: dedicated sessions that speak the
// reactive.* SQL API, and a way to run the demo's writes. Implemented against
// a real server (pg.ts) and an in-memory fake (mock.ts).

import type { ChangeOp, Row, WriteOp } from "./protocol.ts";

/** One row of reactive.poll(). */
export interface PollRow {
  sub_id: number;
  version: number;
  op: ChangeOp;
  tbl: string | null;
  row_key: Row | null;
  row: Row | null;
}

/** A dedicated connection owning a set of subscriptions. */
export interface ReactiveSession {
  subscribeSql(sql: string): Promise<number>;
  /** reactive.poll(NULL, timeoutMs): changes of all subscriptions of this session. */
  poll(timeoutMs: number): Promise<PollRow[]>;
  unsubscribe(subId: number): Promise<void>;
  close(): Promise<void>;
}

export interface Backend {
  readonly mode: "mock" | "pg";
  openSession(): ReactiveSession;
  write(op: WriteOp): Promise<void>;
  close(): Promise<void>;
}
