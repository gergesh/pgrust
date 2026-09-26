// WebSocket client for the bridge: subscribes to live queries, folds incoming
// changes into a Store, and sends writes. Used by the page and by check.ts.

import type { Change, ClientMessage, ServerMessage, WriteOp } from "./protocol.ts";
import type { LiveQuery } from "./queries.ts";
import { Store } from "./store.ts";

export interface BatchInfo {
  changes: Change[];
  touched: Set<string>;
  /** Bridge send time to local receipt (same host: transport + JSON cost). */
  transitMs: number;
  /** How long the reactive.poll() call that produced the batch ran. */
  pollMs: number;
  receivedAt: number;
}

export class LiveClient {
  readonly store = new Store();
  mode: "mock" | "pg" | null = null;
  onBatch: (b: BatchInfo) => void = () => {};
  onError: (message: string, key?: string) => void = () => {};
  onSubscribed: (key: string, subId: number) => void = () => {};
  onClose: () => void = () => {};

  private ws!: WebSocket;
  private onHello: () => void = () => {};
  /** Current server subscription per key; null while a (re)subscribe is pending. */
  private readonly subIds = new Map<string, number | null>();
  private nextReqId = 1;
  private readonly pendingWrites = new Map<number, { resolve: (ms: number) => void; reject: (e: Error) => void }>();

  constructor(private readonly url: string) {}

  /** Resolves once the bridge said hello (so `mode` is known). */
  connect(): Promise<void> {
    this.ws = new WebSocket(this.url);
    this.ws.onmessage = (ev) => this.handle(JSON.parse(String(ev.data)) as ServerMessage);
    this.ws.onclose = () => {
      for (const p of this.pendingWrites.values()) p.reject(new Error("connection closed"));
      this.pendingWrites.clear();
      this.onClose();
    };
    return new Promise((resolve, reject) => {
      this.onHello = resolve;
      this.ws.onerror = () => reject(new Error(`cannot connect to ${this.url}`));
    });
  }

  close(): void {
    this.ws.close();
  }

  /** (Re)subscribes; a resubscription starts from an empty store. */
  subscribe(q: LiveQuery): void {
    this.store.subs.delete(q.key);
    this.subIds.set(q.key, null);
    this.send({ type: "subscribe", key: q.key, sql: q.sql });
  }

  /** Resolves with the bridge-side write latency once the write committed. */
  write(op: WriteOp): Promise<number> {
    const reqId = this.nextReqId++;
    this.send({ type: "write", reqId, ...op });
    return new Promise((resolve, reject) => this.pendingWrites.set(reqId, { resolve, reject }));
  }

  private send(m: ClientMessage): void {
    this.ws.send(JSON.stringify(m));
  }

  private handle(m: ServerMessage): void {
    switch (m.type) {
      case "hello":
        this.mode = m.mode;
        this.onHello();
        break;
      case "subscribed":
        this.subIds.set(m.key, m.subId);
        this.onSubscribed(m.key, m.subId);
        break;
      case "changes": {
        const receivedAt = Date.now();
        // Drop changes of a subscription replaced after the batch was sent.
        const changes = m.changes.filter((c) => this.subIds.get(c.key) === c.subId);
        if (changes.length === 0) break;
        const touched = this.store.applyBatch(changes);
        this.onBatch({ changes, touched, transitMs: receivedAt - m.sentAt, pollMs: m.pollMs, receivedAt });
        break;
      }
      case "written":
        this.pendingWrites.get(m.reqId)?.resolve(m.ms);
        this.pendingWrites.delete(m.reqId);
        break;
      case "error":
        if (m.reqId !== undefined && this.pendingWrites.has(m.reqId)) {
          this.pendingWrites.get(m.reqId)!.reject(new Error(m.message));
          this.pendingWrites.delete(m.reqId);
        } else {
          this.onError(m.message, m.key);
        }
        break;
    }
  }
}
