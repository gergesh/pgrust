// Wire protocol between the browser (or check.ts) and the bridge.
// Rows follow reactive.poll(): one normalized row change per entry.

export type Row = Record<string, unknown>;

export type ChangeOp = "add" | "remove" | "edit" | "reset";

/** One row of reactive.poll(), tagged with the client's subscription key. */
export interface Change {
  key: string;
  subId: number;
  version: number;
  op: ChangeOp;
  tbl: string | null;
  rowKey: Row | null;
  row: Row | null;
}

export type WriteOp =
  | { op: "insert_issue"; title: string }
  | { op: "upvote"; id: number }
  | { op: "set_status"; id: number; status: "open" | "closed" }
  | { op: "delete_issue"; id: number }
  | { op: "add_comment"; issue_id: number; body: string };

export type ClientMessage =
  | { type: "subscribe"; key: string; sql: string }
  | { type: "unsubscribe"; key: string }
  | ({ type: "write"; reqId: number } & WriteOp);

export type ServerMessage =
  | { type: "hello"; mode: "mock" | "pg" }
  | { type: "subscribed"; key: string; subId: number }
  /** All rows returned by one reactive.poll() call. */
  | { type: "changes"; sentAt: number; pollMs: number; changes: Change[] }
  | { type: "written"; reqId: number; ms: number }
  | { type: "error"; key?: string; reqId?: number; message: string };
