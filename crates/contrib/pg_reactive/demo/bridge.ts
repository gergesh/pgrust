// WebSocket bridge between browsers and pg_reactive.
//
// Each WebSocket gets a dedicated database session that owns its
// subscriptions. A per-connection loop runs queued subscribe/unsubscribe
// commands, then long-polls reactive.poll(NULL, POLL_MS) and forwards every
// non-empty poll result as one "changes" message. Writes from the page go
// through a shared pool as parameterized SQL on the demo tables.
//
//   bun run bridge.ts           real server (PGHOST/PGPORT/PGUSER/PGDATABASE)
//   MOCK=1 bun run bridge.ts    in-memory fake of the reactive.* API

import type { ServerWebSocket } from "bun";
import type { Backend, ReactiveSession } from "./src/backend.ts";
import { MockDb } from "./src/mock.ts";
import { PgBackend } from "./src/pg.ts";
import type { Change, ClientMessage, ServerMessage, WriteOp } from "./src/protocol.ts";
import index from "./public/index.html";

const PORT = Number(process.env.PORT ?? 3000);
const POLL_MS = Number(process.env.POLL_MS ?? 1000);
const BURST_MS = 250;
const MOCK =Boolean(process.env.MOCK && process.env.MOCK !== "0");

const backend: Backend = MOCK ? new MockDb(Number(process.env.MOCK_RESET_EVERY ?? 0)) : new PgBackend();

type Socket = ServerWebSocket<{ client?: ClientSession }>;

function send(ws: Socket, msg: ServerMessage): void {
  ws.send(JSON.stringify(msg));
}

function errorMessage(e: unknown): string {
  return e instanceof Error ? e.message : String(e);
}

/** One browser connection: a dedicated reactive session and its poll loop. */
class ClientSession {
  private readonly session: ReactiveSession;
  private readonly keyBySub = new Map<number, string>();
  private readonly subByKey = new Map<string, number>();
  // Commands run between polls: the session's connection is busy while a
  // poll blocks, so a new subscription waits for at most POLL_MS.
  private readonly commands: (() => Promise<void>)[] = [];
  private wakeLoop: (() => void) | null = null;
  private closed = false;

  constructor(private readonly ws: Socket) {
    this.session = backend.openSession();
    void this.loop();
  }

  subscribe(key: string, sql: string): void {
    this.enqueue(async () => {
      try {
        if (this.subByKey.has(key)) await this.unsubscribeNow(key);
        const subId = await this.session.subscribeSql(sql);
        this.keyBySub.set(subId, key);
        this.subByKey.set(key, subId);
        send(this.ws, { type: "subscribed", key, subId });
      } catch (e) {
        send(this.ws, { type: "error", key, message: errorMessage(e) });
      }
    });
  }

  unsubscribe(key: string): void {
    this.enqueue(() => this.unsubscribeNow(key));
  }

  close(): void {
    this.closed = true;
    this.wakeLoop?.();
  }

  private async unsubscribeNow(key: string): Promise<void> {
    const subId = this.subByKey.get(key);
    if (subId === undefined) return;
    this.subByKey.delete(key);
    this.keyBySub.delete(subId);
    await this.session.unsubscribe(subId);
  }

  private enqueue(cmd: () => Promise<void>): void {
    this.commands.push(cmd);
    this.wakeLoop?.();
  }

  private async loop(): Promise<void> {
    try {
      let lastCommandAt = -Infinity;
      while (!this.closed) {
        for (let cmd; (cmd = this.commands.shift()); lastCommandAt = performance.now()) await cmd();
        if (this.closed) break;
        if (this.keyBySub.size === 0) {
          await new Promise<void>((resolve) => (this.wakeLoop = resolve));
          this.wakeLoop = null;
          continue;
        }
        // Commands arrive in bursts (a page subscribes to several queries at
        // once): right after one, poll briefly so the rest of the burst is
        // not stuck behind a long poll.
        const burst = performance.now() - lastCommandAt < BURST_MS;
        const started = performance.now();
        const rows = await this.session.poll(burst ? Math.min(POLL_MS, 25) : POLL_MS);
        const changes: Change[] = [];
        for (const r of rows) {
          // Rows of a subscription dropped while the poll was running.
          const key = this.keyBySub.get(r.sub_id);
          if (key === undefined) continue;
          changes.push({ key, subId: r.sub_id, version: r.version, op: r.op, tbl: r.tbl, rowKey: r.row_key, row: r.row });
        }
        if (changes.length > 0 && !this.closed) {
          send(this.ws, { type: "changes", sentAt: Date.now(), pollMs: performance.now() - started, changes });
        }
      }
    } catch (e) {
      console.error("session error:", e);
      if (!this.closed) {
        send(this.ws, { type: "error", message: `session failed: ${errorMessage(e)}` });
        this.ws.close(1011, "session failed");
      }
    } finally {
      for (const subId of this.keyBySub.keys()) {
        await this.session.unsubscribe(subId).catch(() => {});
      }
      await this.session.close().catch(() => {});
    }
  }
}

/** Validates a write message from the page; only these shapes reach SQL. */
function toWriteOp(m: Record<string, unknown>): WriteOp {
  const int = (k: string) => {
    const v = m[k];
    if (typeof v !== "number" || !Number.isSafeInteger(v)) throw new Error(`${k} must be an integer`);
    return v;
  };
  const text = (k: string) => {
    const v = m[k];
    if (typeof v !== "string" || v.trim() === "") throw new Error(`${k} must be a non-empty string`);
    return v.trim();
  };
  switch (m.op) {
    case "insert_issue": return { op: "insert_issue", title: text("title") };
    case "upvote": return { op: "upvote", id: int("id") };
    case "delete_issue": return { op: "delete_issue", id: int("id") };
    case "add_comment": return { op: "add_comment", issue_id: int("issue_id"), body: text("body") };
    case "set_status": {
      const status = m.status;
      if (status !== "open" && status !== "closed") throw new Error("status must be open or closed");
      return { op: "set_status", id: int("id"), status };
    }
  }
  throw new Error(`unknown write op ${JSON.stringify(m.op)}`);
}

async function handleWrite(ws: Socket, m: ClientMessage & { type: "write" }): Promise<void> {
  const started = performance.now();
  try {
    await backend.write(toWriteOp(m));
    send(ws, { type: "written", reqId: m.reqId, ms: performance.now() - started });
  } catch (e) {
    send(ws, { type: "error", reqId: m.reqId, message: errorMessage(e) });
  }
}

const server = Bun.serve({
  port: PORT,
  routes: {
    "/": index,
    // Mock mode only: run a query against the fake so check.ts can compare
    // the folded result with a fresh query. The real server is queried directly.
    "/debug/query": (req) => {
      if (!(backend instanceof MockDb)) return new Response("mock mode only", { status: 404 });
      const sql = new URL(req.url).searchParams.get("sql") ?? "";
      try {
        return Response.json(backend.query(sql));
      } catch (e) {
        return new Response(errorMessage(e), { status: 400 });
      }
    },
  },
  fetch(req, server) {
    if (new URL(req.url).pathname === "/ws" && server.upgrade(req, { data: {} })) return;
    return new Response("not found", { status: 404 });
  },
  websocket: {
    data: {} as { client?: ClientSession },
    open(ws) {
      ws.data.client = new ClientSession(ws);
      send(ws, { type: "hello", mode: backend.mode });
    },
    message(ws, raw) {
      let m: ClientMessage;
      try {
        m = JSON.parse(String(raw));
      } catch {
        return send(ws, { type: "error", message: "invalid JSON" });
      }
      const client = ws.data.client!;
      switch (m.type) {
        case "subscribe":
          return client.subscribe(m.key, m.sql);
        case "unsubscribe":
          return client.unsubscribe(m.key);
        case "write":
          return void handleWrite(ws, m);
        default:
          return send(ws, { type: "error", message: `unknown message type` });
      }
    },
    close(ws) {
      ws.data.client?.close();
    },
  },
});

console.log(`pg_reactive demo (${backend.mode}) on http://localhost:${server.port}  poll=${POLL_MS}ms`);

for (const sig of ["SIGINT", "SIGTERM"] as const) {
  process.on(sig, async () => {
    server.stop(true);
    await backend.close();
    process.exit(0);
  });
}
