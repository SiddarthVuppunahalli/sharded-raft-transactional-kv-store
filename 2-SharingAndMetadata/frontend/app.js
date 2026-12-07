const $ = (selector) => document.querySelector(selector);
const statusElement = $("#status");
const rangesBody = $("#ranges-body");
let currentRanges = [];

function boundary(key, isStart) {
  return key || (isStart ? "−∞" : "+∞");
}

function span(range) {
  return `[${boundary(range.startKey, true)}, ${boundary(range.endKey, false)})`;
}

function el(tag, className, text) {
  const node = document.createElement(tag);
  if (className) node.className = className;
  if (text !== undefined) node.textContent = text;
  return node;
}

// Colors follow a range's position in the key space.
function colorClass(index) {
  return `c${index % 6}`;
}

function setHealth(state, text) {
  $("#health").dataset.state = state;
  $("#health-text").textContent = text;
}

function renderKeyspace(ranges) {
  const map = $("#keyspace");
  if (ranges.length === 0) {
    map.replaceChildren(el("div", "empty", "No ranges have been registered."));
    return;
  }
  map.replaceChildren(...ranges.map((range, index) => {
    const segment = el("div", `segment ${colorClass(index)}${range.leaderId ? "" : " no-leader"}`);
    segment.dataset.rangeId = range.id;
    segment.append(
      el("span", "seg-id", `Range ${range.id}`),
      el("span", "seg-keys", span(range)),
      el("span", "seg-leader", range.leaderId ? `👑 node ${range.leaderId}` : "electing leader…"),
    );
    return segment;
  }));
}

function renderNodes(ranges) {
  const ids = [...new Set(ranges.flatMap((range) => range.replicaIds || []))].sort((a, b) => a - b);
  $("#nodes").replaceChildren(...ids.map((id) => {
    const card = el("div", "node");
    const leads = ranges.filter((range) => range.leaderId === id);
    const head = el("div", "node-head");
    head.append(
      el("span", "node-name", `Node ${id}`),
      el("span", "node-role", leads.length ? `leads ${leads.length} range${leads.length > 1 ? "s" : ""}` : "follower only"),
    );
    const chips = el("div", "chips");
    ranges.forEach((range, index) => {
      if (!(range.replicaIds || []).includes(id)) return;
      const leader = range.leaderId === id;
      chips.append(el("span", leader ? `chip ${colorClass(index)}` : "chip follower", `${leader ? "👑 " : ""}R${range.id}`));
    });
    card.append(head, chips);
    return card;
  }));
  return ids.length;
}

function renderTable(ranges) {
  if (ranges.length === 0) {
    rangesBody.replaceChildren(el("tr", null));
    rangesBody.firstChild.append(Object.assign(el("td", "empty", "No ranges have been registered."), { colSpan: 5 }));
    return;
  }
  rangesBody.replaceChildren(...ranges.map((range, index) => {
    const row = el("tr");
    const idCell = el("td");
    idCell.append(el("span", `swatch ${colorClass(index)}`), document.createTextNode(String(range.id)));
    row.append(
      idCell,
      el("td", "mono", boundary(range.startKey, true)),
      el("td", "mono", boundary(range.endKey, false)),
      el("td", null, (range.replicaIds || []).join(", ") || "–"),
      el("td", null, range.leaderId ? `Node ${range.leaderId}` : "Electing…"),
    );
    return row;
  }));
}

async function refreshMetadata(quiet) {
  if (!quiet) statusElement.textContent = "Loading metadata…";
  try {
    const response = await fetch("/api/metadata/ranges", { headers: { Accept: "application/json" } });
    const data = await response.json();
    if (!response.ok) throw new Error(data.error || `Request failed (${response.status})`);
    const ranges = (data.ranges || []).slice().sort((a, b) => (a.startKey || "").localeCompare(b.startKey || ""));
    currentRanges = ranges;
    renderKeyspace(ranges);
    renderTable(ranges);
    const nodes = renderNodes(ranges);
    const led = ranges.filter((range) => range.leaderId).length;
    $("#stat-ranges").textContent = ranges.length;
    $("#stat-nodes").textContent = nodes;
    $("#stat-leaders").textContent = `${led}/${ranges.length}`;
    $("#version").textContent = `v${data.version}`;
    if (ranges.length && led === ranges.length) setHealth("ok", "All ranges have a leader");
    else setHealth("warn", `${ranges.length - led} range(s) electing a leader`);
    statusElement.textContent = `Updated ${new Date().toLocaleTimeString()}`;
    statusElement.dataset.state = "success";
  } catch (error) {
    setHealth("bad", "Metadata unavailable");
    statusElement.textContent = `Could not load metadata: ${error.message}`;
    statusElement.dataset.state = "error";
  }
}

function logActivity(ok, text, ms) {
  const list = $("#activity");
  list.querySelector(".empty")?.remove();
  const item = el("li");
  item.append(
    el("span", "time", new Date().toLocaleTimeString()),
    el("span", `what ${ok ? "ok" : "err"}`, text),
    el("span", "ms", ms === undefined ? "" : `${ms} ms`),
  );
  list.prepend(item);
  while (list.children.length > 30) list.lastChild.remove();
}

function showResult(box, ok, main, meta) {
  box.hidden = false;
  box.dataset.state = ok === null ? "" : ok ? "ok" : "error";
  const big = el("span", "big", main);
  box.replaceChildren(big);
  if (meta) box.append(el("span", "meta", meta));
}

function highlightRange(id) {
  document.querySelectorAll(".segment").forEach((segment) => {
    segment.classList.toggle("highlight", segment.dataset.rangeId === String(id));
  });
  setTimeout(() => document.querySelectorAll(".segment.highlight").forEach((s) => s.classList.remove("highlight")), 4000);
}

function rangeFor(key) {
  return currentRanges.find((r) => (!r.startKey || key >= r.startKey) && (!r.endKey || key < r.endKey));
}

async function postJSON(path, body) {
  const response = await fetch(path, {
    method: "POST",
    headers: { "Content-Type": "application/json", Accept: "application/json" },
    body: JSON.stringify(body),
  });
  const data = await response.json().catch(() => ({}));
  if (response.status === 401) throw new Error("Admin login required. Your browser asks for it; ask the team for the admin password.");
  if (response.status === 429) throw new Error("Too many requests. Wait a moment and try again.");
  if (!response.ok) throw new Error(data.detail || data.error || `Request failed (${response.status})`);
  return data;
}

$("#refresh-button").addEventListener("click", () => refreshMetadata(false));
setInterval(() => {
  if ($("#auto-refresh").checked) refreshMetadata(true);
}, 2000);

$("#kv-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const op = event.submitter ? event.submitter.dataset.op : "get";
  const key = $("#kv-key").value;
  const value = $("#kv-value").value;
  const box = $("#kv-result");
  const url = `/api/kv?key=${encodeURIComponent(key)}`;
  showResult(box, null, op === "put" ? "Writing…" : "Reading…");
  const started = performance.now();
  try {
    const response = op === "put"
      ? await fetch(url, { method: "PUT", headers: { "Content-Type": "text/plain; charset=utf-8" }, body: value })
      : await fetch(url);
    const text = await response.text();
    const ms = Math.round(performance.now() - started);
    const range = rangeFor(key);
    const where = range ? `range ${range.id} ${span(range)}, leader node ${range.leaderId || "?"}` : "";
    if (!response.ok) {
      let message = text;
      try { message = JSON.parse(text).error || text; } catch (_) { /* plain text */ }
      if (response.status === 404) {
        showResult(box, null, `${key} is not set`, `${where} · ${ms} ms`);
        logActivity(true, `GET ${key} → not found`, ms);
        return;
      }
      throw new Error(`${message} (HTTP ${response.status})`);
    }
    if (op === "put") {
      showResult(box, true, `${key} = ${value}`, `Committed by a Raft majority of ${where} in ${ms} ms`);
      logActivity(true, `PUT ${key} = ${value}`, ms);
    } else {
      showResult(box, true, `${key} = ${text}`, `Read from ${where} in ${ms} ms`);
      logActivity(true, `GET ${key} → ${text}`, ms);
    }
    if (range) highlightRange(range.id);
  } catch (error) {
    showResult(box, false, error.message);
    logActivity(false, `${op.toUpperCase()} ${key} failed`, Math.round(performance.now() - started));
  }
});

$("#lookup-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const key = $("#key-input").value;
  const box = $("#lookup-result");
  showResult(box, null, "Looking up key…");
  const started = performance.now();
  try {
    const response = await fetch(`/api/metadata/lookup?key=${encodeURIComponent(key)}`, { headers: { Accept: "application/json" } });
    const data = await response.json();
    if (!response.ok) throw new Error(data.error || `Request failed (${response.status})`);
    const ms = Math.round(performance.now() - started);
    const range = data.range || {};
    showResult(box, true, `"${key}" → range ${range.id}`,
      `Keys ${span(range)} · replicas on nodes ${(range.replicaIds || []).join(", ")} · leader node ${range.leaderId || "?"} · map v${data.version}`);
    logActivity(true, `ROUTE ${key} → range ${range.id}`, ms);
    highlightRange(range.id);
  } catch (error) {
    showResult(box, false, error.message);
  }
});

$("#split-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const key = $("#split-key").value;
  const box = $("#admin-result");
  showResult(box, null, `Splitting at "${key}"…`);
  const started = performance.now();
  try {
    const data = await postJSON("/api/admin/split", { key });
    const ms = Math.round(performance.now() - started);
    showResult(box, true, `Split range ${data.left.id} at "${key}"`,
      `Range ${data.left.id} keeps the keys below "${key}"; new range ${data.right.id} owns "${key}" and above. The map updates once the leader publishes it (about a second).`);
    logActivity(true, `SPLIT at ${key} → new range ${data.right.id}`, ms);
    setTimeout(() => refreshMetadata(true), 1500);
  } catch (error) {
    showResult(box, false, `Split failed: ${error.message}`);
    logActivity(false, `SPLIT at ${key} failed`);
  }
});

$("#rebalance-button").addEventListener("click", async () => {
  const box = $("#admin-result");
  showResult(box, null, "Rebalancing leaders…");
  const started = performance.now();
  try {
    const data = await postJSON("/api/admin/rebalance", {});
    const ms = Math.round(performance.now() - started);
    const moves = (data.moves || []).map((m) => `range ${m.rangeId}: node ${m.from} → node ${m.to}${m.error ? ` (${m.error})` : ""}`);
    const perNode = Object.entries(data.leadersPerNode || {}).map(([node, count]) => `node ${node}: ${count}`).join(" · ");
    showResult(box, true, moves.length ? moves.join("\n") : "Leadership is already balanced", `Leaders per node — ${perNode}`);
    logActivity(true, moves.length ? `REBALANCE moved ${moves.length} leader(s)` : "REBALANCE already balanced", ms);
    setTimeout(() => refreshMetadata(true), 1500);
  } catch (error) {
    showResult(box, false, `Rebalance failed: ${error.message}`);
    logActivity(false, "REBALANCE failed");
  }
});

refreshMetadata(false);
