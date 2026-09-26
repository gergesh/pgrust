import { LiveClient, type BatchInfo } from "../src/client.ts";
import type { Row, WriteOp } from "../src/protocol.ts";
import { ALL_QUERIES, QUERIES, type LiveQuery } from "../src/queries.ts";
import { deriveView, keyOf } from "../src/store.ts";

const $ = <T extends Element = HTMLElement>(sel: string, root: ParentNode = document) => root.querySelector<T>(sel)!;

const esc = (v: unknown) =>
  String(v ?? "").replace(/[&<>"']/g, (c) => `&#${c.charCodeAt(0)};`);

const client = new LiveClient(`${location.protocol === "https:" ? "wss" : "ws"}://${location.host}/ws`);

// ------------------------------------------------------------------ writes --

let lastWriteAt = 0;

async function write(op: WriteOp): Promise<void> {
  const err = $("#write-error");
  err.hidden = true;
  lastWriteAt = Date.now();
  try {
    await client.write(op);
  } catch (e) {
    err.textContent = (e as Error).message;
    err.hidden = false;
  }
}

$<HTMLFormElement>("#add-issue").addEventListener("submit", (ev) => {
  ev.preventDefault();
  const form = ev.currentTarget as HTMLFormElement;
  const title = new FormData(form).get("title") as string;
  form.reset();
  void write({ op: "insert_issue", title });
});

$<HTMLFormElement>("#add-comment").addEventListener("submit", (ev) => {
  ev.preventDefault();
  const form = ev.currentTarget as HTMLFormElement;
  const data = new FormData(form);
  const body = data.get("body") as string;
  $<HTMLInputElement>("input[name=body]", form).value = "";
  void write({ op: "add_comment", issue_id: Number(data.get("issue_id")), body });
});

$("#panel-allIssues tbody").addEventListener("click", (ev) => {
  const btn = (ev.target as Element).closest<HTMLButtonElement>("button[data-act]");
  if (!btn) return;
  const id = Number(btn.closest("tr")!.dataset.id);
  switch (btn.dataset.act) {
    case "upvote": return void write({ op: "upvote", id });
    case "close": return void write({ op: "set_status", id, status: "closed" });
    case "reopen": return void write({ op: "set_status", id, status: "open" });
    case "delete": return void write({ op: "delete_issue", id });
  }
});

// --------------------------------------------------------------- rendering --

/** Last rendered JSON per panel row, to flash rows that are new or changed. */
const rendered = new Map<string, Map<string, string>>();

function rowStates(panel: string, rows: Row[]): { key: string; cls: string }[] {
  const prev = rendered.get(panel);
  const next = new Map<string, string>();
  const out = rows.map((r) => {
    const key = keyOf({ id: r.id });
    const json = JSON.stringify(r);
    next.set(key, json);
    const cls = prev && prev.get(key) !== json ? "flash" : "";
    return { key, cls };
  });
  rendered.set(panel, next);
  return out;
}

function setMeta(q: LiveQuery): void {
  const sub = client.store.subs.get(q.key);
  $(`#panel-${q.key} .meta`).textContent = sub ? `v${sub.version}` : "";
}

function view(q: LiveQuery): Row[] {
  const sub = client.store.subs.get(q.key);
  return sub ? deriveView(sub, q) : [];
}

function renderAllIssues(): void {
  const q = QUERIES.allIssues;
  const rows = view(q);
  const states = rowStates(q.key, rows);
  $(`#panel-${q.key} tbody`).innerHTML = rows
    .map((r, i) => {
      const open = r.status === "open";
      return `<tr data-id="${esc(r.id)}" class="${states[i]!.cls}">
        <td class="id">${esc(r.id)}</td>
        <td>${esc(r.title)}</td>
        <td><span class="pill ${open ? "open" : "closed"}">${esc(r.status)}</span></td>
        <td class="num">${esc(r.votes)}</td>
        <td class="actions">
          <button data-act="upvote" title="Upvote">+1</button>
          <button data-act="${open ? "close" : "reopen"}">${open ? "Close" : "Reopen"}</button>
          <button data-act="delete" class="danger" title="Delete issue and its comments">Delete</button>
        </td>
      </tr>`;
    })
    .join("");

  // Keep the comment form's issue picker in sync with the live issue list.
  const select = $<HTMLSelectElement>("#add-comment select");
  const chosen = select.value;
  select.innerHTML = rows.map((r) => `<option value="${esc(r.id)}">#${esc(r.id)} ${esc(r.title)}</option>`).join("");
  if (rows.some((r) => String(r.id) === chosen)) select.value = chosen;
}

function renderTopOpen(): void {
  const q = QUERIES.topOpen;
  const rows = view(q);
  const states = rowStates(q.key, rows);
  $(`#panel-${q.key} .list`).innerHTML =
    rows
      .map(
        (r, i) => `<li class="${states[i]!.cls}">
          <span class="votes">${esc(r.votes)}</span>
          <span class="title">${esc(r.title)}</span>
          <span class="id">#${esc(r.id)}</span>
        </li>`,
      )
      .join("") || `<li class="empty">No open issues</li>`;
}

function renderWithComments(): void {
  const q = QUERIES.withComments;
  const rows = view(q);
  const states = rowStates(q.key, rows);
  const comments = view(QUERIES.comments);
  $(`#panel-${q.key} .list`).innerHTML =
    rows
      .map((r, i) => {
        const mine = comments.filter((c) => c.issue_id === r.id);
        return `<li class="${states[i]!.cls}">
          <div class="head"><span class="title">${esc(r.title)}</span><span class="id">#${esc(r.id)}</span></div>
          <ul class="comments">${mine.map((c) => `<li>${esc(c.body)}</li>`).join("")}</ul>
        </li>`;
      })
      .join("") || `<li class="empty">No issue has comments</li>`;
}

function render(touched: Set<string>): void {
  if (touched.has(QUERIES.allIssues.key)) renderAllIssues();
  if (touched.has(QUERIES.topOpen.key)) renderTopOpen();
  if (touched.has(QUERIES.withComments.key) || touched.has(QUERIES.comments.key)) renderWithComments();
  for (const q of ALL_QUERIES) if (touched.has(q.key) && q.key !== "comments") setMeta(q);
}

// --------------------------------------------------------------------- log --

const OP_SYMBOL = { add: "+", remove: "−", edit: "~", reset: "reset" } as const;

function logBatch(b: BatchInfo): void {
  const log = $("#log");
  const sinceWrite = b.receivedAt - lastWriteAt < 5000 ? `${b.receivedAt - lastWriteAt} ms after your write` : "";
  for (const key of b.touched) {
    const mine = b.changes.filter((c) => c.key === key);
    const counts = new Map<string, number>();
    for (const c of mine) {
      const label = c.op === "reset" ? "reset" : `${OP_SYMBOL[c.op]}${c.tbl}`;
      counts.set(label, (counts.get(label) ?? 0) + 1);
    }
    const summary = [...counts].map(([l, n]) => (l === "reset" ? l : `${l.slice(0, 1)}${n} ${l.slice(1)}`)).join("  ");
    const li = document.createElement("li");
    li.innerHTML = `<time>${new Date(b.receivedAt).toLocaleTimeString()}</time>
      <span class="key">${esc(key)}</span>
      <span class="ops">${esc(summary)}</span>
      <span class="timing">v${esc(mine.at(-1)?.version)} · poll ${b.pollMs.toFixed(0)} ms · transit ${b.transitMs} ms${sinceWrite ? ` · ${sinceWrite}` : ""}</span>`;
    log.prepend(li);
  }
  while (log.children.length > 60) log.lastElementChild!.remove();
}

// -------------------------------------------------------------- lifecycle --

const status = $("#status");
client.onBatch = (b) => {
  render(b.touched);
  logBatch(b);
};
client.onError = (message, key) => {
  const err = $("#write-error");
  err.textContent = key ? `${key}: ${message}` : message;
  err.hidden = false;
};
client.onClose = () => {
  status.textContent = "disconnected — reload to reconnect";
  status.className = "badge down";
};

try {
  await client.connect();
  for (const q of ALL_QUERIES) client.subscribe(q);
  status.textContent = `live · ${client.mode === "mock" ? "mock backend" : "pg_reactive"}`;
  status.className = "badge up";
} catch (e) {
  status.textContent = (e as Error).message;
  status.className = "badge down";
}
