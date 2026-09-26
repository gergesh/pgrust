// Minimal PostgreSQL wire client (protocol 3, simple query, trust auth, Unix
// socket). One `Conn` is one long-lived session: subscriptions are owned by
// the backend that created them, so the subscriber must never switch
// connections. Supports multi-statement query strings and COPY FROM STDIN,
// which Bun's built-in SQL client does not.

import { createConnection, type Socket } from "node:net";

export type Row = (string | null)[];

export class PgError extends Error {
  constructor(
    readonly sqlstate: string,
    message: string,
  ) {
    super(message);
  }
  override toString(): string {
    return `${this.message} (${this.sqlstate})`;
  }
}

type Msg = { type: number; body: Buffer };

export class Conn {
  private buf = Buffer.alloc(0);
  private queue: Msg[] = [];
  private waiter: ((m: Msg) => void) | null = null;
  private failure: Error | null = null;
  private busy = Promise.resolve();

  private constructor(
    private readonly sock: Socket,
    readonly label: string,
  ) {
    sock.on("data", (d: Buffer) => {
      this.buf = Buffer.concat([this.buf, d]);
      this.drain();
    });
    const fail = (e: Error) => {
      this.failure ??= e;
      const w = this.waiter;
      this.waiter = null;
      w?.({ type: -1, body: Buffer.alloc(0) });
    };
    sock.on("error", fail);
    sock.on("close", () => fail(new Error(`[${label}] connection closed`)));
  }

  static async connect(sockDir: string, port: number, label: string): Promise<Conn> {
    const sock = createConnection({ path: `${sockDir}/.s.PGSQL.${port}` });
    await new Promise<void>((resolve, reject) => {
      sock.once("connect", resolve);
      sock.once("error", reject);
    });
    const c = new Conn(sock, label);
    const params = ["user", "postgres", "database", "postgres", "application_name", label];
    const parts = [int32(196608), ...params.map((p) => cstr(p)), Buffer.from([0])];
    const body = Buffer.concat(parts);
    sock.write(Buffer.concat([int32(body.length + 4), body]));
    for (;;) {
      const m = await c.next();
      if (m.type === 0x52 /* R */) {
        const code = m.body.readInt32BE(0);
        if (code !== 0) throw new Error(`only trust auth is supported (auth code ${code})`);
      } else if (m.type === 0x45 /* E */) {
        throw parseErr(m.body);
      } else if (m.type === 0x5a /* Z */) {
        return c;
      }
    }
  }

  private drain() {
    while (this.buf.length >= 5) {
      const len = this.buf.readInt32BE(1);
      if (this.buf.length < len + 1) break;
      const msg = { type: this.buf[0], body: this.buf.subarray(5, len + 1) };
      this.buf = this.buf.subarray(len + 1);
      if (this.waiter) {
        const w = this.waiter;
        this.waiter = null;
        w(msg);
      } else {
        this.queue.push(msg);
      }
    }
  }

  private async next(): Promise<Msg> {
    const q = this.queue.shift();
    if (q) return q;
    if (this.failure) throw this.failure;
    const m = await new Promise<Msg>((resolve) => (this.waiter = resolve));
    if (m.type === -1) throw this.failure ?? new Error("connection failed");
    return m;
  }

  private send(type: string, body: Buffer) {
    this.sock.write(Buffer.concat([Buffer.from(type), int32(body.length + 4), body]));
  }

  /** Rows of all result sets, or throws the first PgError (the session
   *  stays usable: the server always ends with ReadyForQuery). */
  query(sql: string, copyData?: string): Promise<Row[]> {
    // Serialize: one statement in flight per session.
    const run = this.busy.then(() => this.queryNow(sql, copyData));
    this.busy = run.then(
      () => {},
      () => {},
    );
    return run;
  }

  private async queryNow(sql: string, copyData?: string): Promise<Row[]> {
    this.send("Q", cstr(sql));
    const rows: Row[] = [];
    let err: PgError | null = null;
    for (;;) {
      const m = await this.next();
      switch (m.type) {
        case 0x44 /* D */:
          rows.push(parseRow(m.body));
          break;
        case 0x45 /* E */:
          err ??= parseErr(m.body);
          break;
        case 0x47 /* G CopyInResponse */:
          if (copyData !== undefined) {
            this.send("d", Buffer.from(copyData));
            this.send("c", Buffer.alloc(0));
          } else {
            this.send("f", cstr("no COPY data"));
          }
          break;
        case 0x5a /* Z */:
          if (err) throw err;
          return rows;
      }
    }
  }

  async exec(sql: string): Promise<void> {
    try {
      await this.query(sql);
    } catch (e) {
      throw new Error(`[${this.label}] ${e}\n  sql: ${sql}`);
    }
  }

  async scalar(sql: string): Promise<string> {
    let rows: Row[];
    try {
      rows = await this.query(sql);
    } catch (e) {
      throw new Error(`[${this.label}] ${e}\n  sql: ${sql}`);
    }
    const v = rows[0]?.[0];
    if (v == null) throw new Error(`[${this.label}] no scalar from ${sql}`);
    return v;
  }

  close() {
    try {
      this.send("X", Buffer.alloc(0));
    } catch {}
    this.sock.end();
  }
}

function int32(n: number): Buffer {
  const b = Buffer.alloc(4);
  b.writeInt32BE(n);
  return b;
}

function cstr(s: string): Buffer {
  return Buffer.concat([Buffer.from(s, "utf8"), Buffer.from([0])]);
}

function parseRow(b: Buffer): Row {
  const n = b.readInt16BE(0);
  let off = 2;
  const row: Row = [];
  for (let i = 0; i < n; i++) {
    const len = b.readInt32BE(off);
    off += 4;
    if (len < 0) {
      row.push(null);
    } else {
      row.push(b.subarray(off, off + len).toString("utf8"));
      off += len;
    }
  }
  return row;
}

function parseErr(b: Buffer): PgError {
  let sqlstate = "";
  let message = "";
  let detail = "";
  let i = 0;
  while (i < b.length && b[i] !== 0) {
    const code = String.fromCharCode(b[i]);
    const end = b.indexOf(0, i + 1);
    const s = b.subarray(i + 1, end).toString("utf8");
    if (code === "C") sqlstate = s;
    else if (code === "M") message = s;
    else if (code === "D") detail = s;
    i = end + 1;
  }
  return new PgError(sqlstate, detail ? `${message} DETAIL: ${detail}` : message);
}

/** SQL string literal. */
export const lit = (s: string): string => `'${s.replaceAll("'", "''")}'`;
