const statusElement = document.querySelector("#status");
const versionElement = document.querySelector("#version");
const rangesBody = document.querySelector("#ranges-body");
const lookupResult = document.querySelector("#lookup-result");

function formatBoundary(key, isStart) {
  return key || (isStart ? "-infinity" : "+infinity");
}

function renderRanges(ranges) {
  if (ranges.length === 0) {
    rangesBody.innerHTML = '<tr><td colspan="5" class="empty">No ranges have been registered.</td></tr>';
    return;
  }

  rangesBody.replaceChildren(...ranges.map((range) => {
    const row = document.createElement("tr");
    const values = [
      range.id,
      formatBoundary(range.startKey, true),
      formatBoundary(range.endKey, false),
      (range.replicaIds || []).join(", ") || "-",
      range.leaderId || "Unknown",
    ];
    for (const value of values) {
      const cell = document.createElement("td");
      cell.textContent = String(value);
      row.append(cell);
    }
    return row;
  }));
}

async function refreshMetadata(quiet) {
  if (!quiet) statusElement.textContent = "Loading metadata...";
  try {
    const response = await fetch("/api/metadata/ranges", { headers: { Accept: "application/json" } });
    const data = await response.json();
    if (!response.ok) throw new Error(data.error || `Request failed (${response.status})`);
    versionElement.textContent = `Version ${data.version}`;
    renderRanges(data.ranges || []);
    statusElement.textContent = "Metadata loaded.";
    statusElement.dataset.state = "success";
  } catch (error) {
    statusElement.textContent = `Could not load metadata: ${error.message}`;
    statusElement.dataset.state = "error";
  }
}

document.querySelector("#refresh-button").addEventListener("click", () => refreshMetadata(false));

setInterval(() => {
  if (document.querySelector("#auto-refresh").checked) refreshMetadata(true);
}, 2000);

async function postJSON(path, body) {
  const response = await fetch(path, {
    method: "POST",
    headers: { "Content-Type": "application/json", Accept: "application/json" },
    body: JSON.stringify(body),
  });
  const data = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error(data.detail || data.error || `Request failed (${response.status})`);
  return data;
}

const kvResult = document.querySelector("#kv-result");
document.querySelector("#kv-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const op = event.submitter ? event.submitter.dataset.op : "get";
  const key = document.querySelector("#kv-key").value;
  const value = document.querySelector("#kv-value").value;
  const url = `/api/kv?key=${encodeURIComponent(key)}`;
  kvResult.hidden = false;
  kvResult.textContent = op === "put" ? "Writing..." : "Reading...";
  const started = performance.now();
  try {
    const response = op === "put"
      ? await fetch(url, { method: "PUT", headers: { "Content-Type": "text/plain; charset=utf-8" }, body: value })
      : await fetch(url);
    const text = await response.text();
    const ms = Math.round(performance.now() - started);
    if (!response.ok) {
      let message = text;
      try { message = JSON.parse(text).error || text; } catch (_) { /* plain text */ }
      throw new Error(`${message} (HTTP ${response.status})`);
    }
    kvResult.textContent = op === "put"
      ? `Stored ${key} = ${value}  (committed by a Raft majority in ${ms} ms)`
      : `${key} = ${text}  (${ms} ms)`;
  } catch (error) {
    kvResult.textContent = error.message;
  }
});

const adminResult = document.querySelector("#admin-result");
document.querySelector("#split-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const key = document.querySelector("#split-key").value;
  adminResult.hidden = false;
  adminResult.textContent = `Splitting at ${key}...`;
  try {
    const data = await postJSON("/api/admin/split", { key });
    adminResult.textContent = `Split done: range ${data.left.id} keeps the lower keys, new range ${data.right.id} starts at ${key}.\nThe table updates once the leader publishes the new map (about a second).`;
    setTimeout(() => refreshMetadata(true), 1500);
  } catch (error) {
    adminResult.textContent = `Split failed: ${error.message}`;
  }
});

document.querySelector("#rebalance-button").addEventListener("click", async () => {
  adminResult.hidden = false;
  adminResult.textContent = "Rebalancing leaders...";
  try {
    const data = await postJSON("/api/admin/rebalance", {});
    const moves = (data.moves || []).map((m) => `range ${m.rangeId}: node ${m.from} -> node ${m.to}${m.error ? " (" + m.error + ")" : ""}`);
    adminResult.textContent = (moves.length ? moves.join("\n") : "Leadership is already balanced.")
      + `\nLeaders per node: ${JSON.stringify(data.leadersPerNode)}`;
    setTimeout(() => refreshMetadata(true), 1500);
  } catch (error) {
    adminResult.textContent = `Rebalance failed: ${error.message}`;
  }
});

document.querySelector("#lookup-form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const key = document.querySelector("#key-input").value;
  lookupResult.hidden = false;
  lookupResult.textContent = "Looking up key...";
  try {
    const response = await fetch(`/api/metadata/lookup?key=${encodeURIComponent(key)}`, {
      headers: { Accept: "application/json" },
    });
    const data = await response.json();
    if (!response.ok) throw new Error(data.error || `Request failed (${response.status})`);
    lookupResult.textContent = JSON.stringify(data, null, 2);
  } catch (error) {
    lookupResult.textContent = error.message;
  }
});

refreshMetadata(false);
