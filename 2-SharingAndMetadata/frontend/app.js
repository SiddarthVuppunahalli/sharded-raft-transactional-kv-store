const $ = (id) => document.getElementById(id);
let busy = false;

function showMap(data) {
  $("version").textContent = `Version ${data.version}`;
  $("ranges-body").replaceChildren(...data.ranges.map((range) => {
    const row = document.createElement("tr");
    for (const value of [range.id, range.startKey || "-infinity", range.endKey || "+infinity",
      range.replicaIds.join(", "), range.leaderId || "Unknown"]) {
      const cell = document.createElement("td");
      cell.textContent = String(value);
      row.append(cell);
    }
    return row;
  }));
  if (!data.ranges.length) {
    const cell = $("ranges-body").insertRow().insertCell();
    cell.colSpan = 5;
    cell.textContent = "No ranges have been registered.";
  }
}

async function request(path, method = "GET", body) {
  $("request-details").textContent = `${method} ${path}`;
  $("api-response").textContent = "Loading...";
  const options = { method };
  if (body !== undefined) {
    options.body = body;
    options.headers = { "Content-Type": method === "PUT" ? "text/plain; charset=utf-8" : "application/json" };
  }
  const response = await fetch(path, options);
  const text = await response.text();
  let data = text;
  if (response.headers.get("Content-Type")?.includes("application/json") && text) {
    try { data = JSON.parse(text); } catch { /* Show malformed responses as received. */ }
  }
  const display = typeof data === "string" ? data : JSON.stringify(data, null, 2);
  $("api-response").textContent = `HTTP ${response.status}\n${display || "(empty body)"}`;
  if (!response.ok) throw new Error(data?.error || `Request failed (HTTP ${response.status}).`);
  return data;
}

// Keep responses and visible state in request order.
async function run(action) {
  if (busy) return;
  busy = true;
  document.querySelectorAll("button").forEach((button) => { button.disabled = true; });
  $("status").textContent = "Working...";
  try {
    await action();
    $("status").textContent = "Request completed. See the response below.";
  } catch (error) {
    $("status").textContent = error.message;
    if ($("api-response").textContent === "Loading...") $("api-response").textContent = error.message;
  } finally {
    busy = false;
    document.querySelectorAll("button").forEach((button) => { button.disabled = false; });
  }
}

$("refresh-button").onclick = () => run(async () => showMap(await request("/api/metadata/ranges")));
$("health-button").onclick = () => run(() => request("/healthz"));
$("timestamp-button").onclick = () => run(async () => {
  const data = await request("/internal/timestamps/next", "POST", "{}");
  $("timestamp-value").textContent = `Last allocated timestamp: ${data.timestamp}`;
});
$("lookup-form").onsubmit = (event) => {
  event.preventDefault();
  run(() => request(`/api/metadata/lookup?key=${encodeURIComponent($("key-input").value)}`));
};
$("kv-form").onsubmit = (event) => {
  event.preventDefault();
  const method = event.submitter?.value || "GET";
  const key = $("kv-key").value;
  run(async () => {
    $("kv-status").textContent = `${method} pending for ${key}...`;
    try {
      const data = await request(`/api/kv?key=${encodeURIComponent(key)}`, method,
        method === "PUT" ? $("kv-value").value : undefined);
      if (method === "GET") $("kv-value").value = data;
      $("kv-status").textContent = method === "PUT" ? `Write committed for ${key}.` : `Value loaded for ${key}.`;
    } catch (error) {
      $("kv-status").textContent = `${method} failed for ${key}: ${error.message}`;
      throw error;
    }
  });
};
$("command-example").onclick = () => run(async () => {
  const data = await request("/api/metadata/ranges");
  showMap(data);
  const range = data.ranges[0];
  if (!range) throw new Error("No registered range. Enter a replace_ranges command to register your real ranges.");
  $("command-body").value = JSON.stringify({ type: "set_leader", expectedVersion: data.version,
    rangeId: range.id, leaderId: range.leaderId }, null, 2);
});
$("command-form").onsubmit = (event) => {
  event.preventDefault();
  run(async () => {
    const body = $("command-body").value;
    try { JSON.parse(body); } catch { throw new Error("Enter valid JSON. No command was sent."); }
    showMap(await request("/api/metadata/commands", "POST", body));
  });
};
$("refresh-button").click();
