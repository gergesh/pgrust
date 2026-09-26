// Backend against a real pgrust server with the pg_reactive extension, using
// Bun's built-in Postgres client.

import { SQL } from "bun";
import type { Backend, PollRow, ReactiveSession } from "./backend.ts";
import type { ChangeOp, Row, WriteOp } from "./protocol.ts";

/** Connection options from PGHOST/PGPORT/PGUSER/PGDATABASE (unix socket by default). */
export function pgOptions(): SQL.Options {
  const host = process.env.PGHOST ?? "/tmp";
  const port = Number(process.env.PGPORT ?? 5432);
  const common = {
    port,
    username: process.env.PGUSER ?? "postgres",
    password: process.env.PGPASSWORD,
    database: process.env.PGDATABASE ?? "postgres",
  };
  return host.startsWith("/")
    ? { ...common, path: `${host}/.s.PGSQL.${port}` }
    : { ...common, hostname: host };
}

// Bun returns int8 as strings and may hand jsonb back unparsed.
const toNumber = (v: unknown): number => Number(v);
const toJson = (v: unknown): Row | null =>
  v === null || v === undefined ? null : typeof v === "string" ? JSON.parse(v) : (v as Row);

class PgSession implements ReactiveSession {
  // max: 1 pins every statement (and thus every subscription) to one backend.
  private readonly sql = new SQL({ ...pgOptions(), max: 1, idleTimeout: 0 });

  async subscribeSql(query: string): Promise<number> {
    const [r] = await this.sql`SELECT reactive.subscribe_sql(${query}) AS id`;
    return toNumber(r.id);
  }

  async poll(timeoutMs: number): Promise<PollRow[]> {
    const rows = await this.sql`
      SELECT sub_id, version, op, tbl, row_key, row
      FROM reactive.poll(NULL, ${timeoutMs}::int)`;
    return rows.map((r: Record<string, unknown>) => ({
      sub_id: toNumber(r.sub_id),
      version: toNumber(r.version),
      op: r.op as ChangeOp,
      tbl: (r.tbl as string | null) ?? null,
      row_key: toJson(r.row_key),
      row: toJson(r.row),
    }));
  }

  async unsubscribe(subId: number): Promise<void> {
    await this.sql`SELECT reactive.unsubscribe(${subId}::bigint)`;
  }

  async close(): Promise<void> {
    await this.sql.close();
  }
}

const UNIQUE_VIOLATION = "23505";

function isUniqueViolation(e: unknown): boolean {
  const err = e as { errno?: unknown; code?: unknown };
  return err?.errno === UNIQUE_VIOLATION || err?.code === UNIQUE_VIOLATION;
}

export class PgBackend implements Backend {
  readonly mode = "pg" as const;
  private readonly pool = new SQL({ ...pgOptions(), max: 4 });

  openSession(): ReactiveSession {
    return new PgSession();
  }

  async write(w: WriteOp): Promise<void> {
    const sql = this.pool;
    switch (w.op) {
      case "insert_issue":
        return this.withNextId(() => sql`
          INSERT INTO issue (id, title)
          SELECT coalesce(max(id), 0) + 1, ${w.title} FROM issue`);
      case "add_comment":
        return this.withNextId(() => sql`
          INSERT INTO comment (id, issue_id, body)
          SELECT coalesce(max(id), 0) + 1, ${w.issue_id}::int, ${w.body} FROM comment`);
      case "upvote":
        await sql`UPDATE issue SET votes = votes + 1 WHERE id = ${w.id}::int`;
        return;
      case "set_status":
        await sql`UPDATE issue SET status = ${w.status} WHERE id = ${w.id}::int`;
        return;
      case "delete_issue":
        await sql.begin(async (tx) => {
          await tx`DELETE FROM comment WHERE issue_id = ${w.id}::int`;
          await tx`DELETE FROM issue WHERE id = ${w.id}::int`;
        });
        return;
    }
  }

  /** Ids are max(id) + 1; concurrent inserts can collide, so retry. */
  private async withNextId(insert: () => Promise<unknown>): Promise<void> {
    for (let attempt = 0; ; attempt++) {
      try {
        await insert();
        return;
      } catch (e) {
        if (!isUniqueViolation(e) || attempt >= 5) throw e;
      }
    }
  }

  async close(): Promise<void> {
    await this.pool.close();
  }
}
