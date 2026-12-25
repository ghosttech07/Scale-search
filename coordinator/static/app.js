const $ = (id) => document.getElementById(id);
const form = $("search");
const number = (value) => value.toLocaleString();
const plural = (count, word, many = `${word}s`) => `${number(count)} ${count === 1 ? word : many}`;

// Everything that defines the current search. It is mirrored in the URL so a search can be
// shared or reloaded.
const state = { q: "", level: "", service: "", range: "", since: "", until: "" };
const view = { cursor: null, search: 0, picked: null, ring: null, states: "", latency: [] };

// Log text is untrusted: it is only ever inserted as text, never as HTML.
function el(tag, props = {}, ...children) {
  const node = Object.assign(document.createElement(tag), props);
  node.append(...children);
  return node;
}

function svg(tag, attributes = {}, ...children) {
  const node = document.createElementNS("http://www.w3.org/2000/svg", tag);
  for (const [name, value] of Object.entries(attributes)) node.setAttribute(name, value);
  node.append(...children);
  return node;
}

function icon(name) {
  const node = svg("svg", { class: "icon", "aria-hidden": "true" }, svg("use", { href: `#i-${name}` }));
  return node;
}

async function api(path, params = {}) {
  const query = new URLSearchParams(Object.entries(params).filter(([, value]) => value));
  let response;
  try {
    response = await fetch(`${path}?${query}`);
  } catch {
    throw new Error("Cannot reach the coordinator. Check that it is running.");
  }
  const body = await response.json();
  if (response.ok) return body;
  if (response.status === 503) {
    throw new Error("No worker answered. Start one with: docker start worker-1");
  }
  throw new Error(typeof body.detail === "string" ? body.detail : "That search is not valid.");
}

function clock(seconds, options = {}) {
  const date = new Date(seconds * 1000);
  const today = date.toDateString() === new Date().toDateString();
  return date.toLocaleString([], {
    ...(today ? {} : { day: "numeric", month: "short" }),
    hour: "2-digit", minute: "2-digit", second: "2-digit", hourCycle: "h23", ...options,
  });
}

// ---------------------------------------------------------------- search

function filters() {
  const { q, level, service, range, since, until } = state;
  return { q, level, service, until, since: since || (range && Date.now() / 1000 - Number(range)) };
}

function change(patch) {
  Object.assign(state, patch);
  syncControls();
  run();
}

function syncControls() {
  form.q.value = state.q;
  form.level.value = state.level;
  form.range.value = state.range;
  const chips = [];
  if (state.service) chips.push(chip(`Service: ${state.service}`, { service: "" }));
  if (state.since) {
    chips.push(chip(`${clock(state.since)} to ${clock(state.until)}`, { since: "", until: "" }));
  }
  $("chips").replaceChildren(...chips);
  const url = new URLSearchParams(Object.entries(state).filter(([, value]) => value));
  history.replaceState(null, "", url.size ? `?${url}` : location.pathname);
}

function chip(text, cleared) {
  const button = el("button", { type: "button", className: "chip", title: "Remove filter" }, text, icon("close"));
  button.onclick = () => change(cleared);
  return button;
}

async function run({ live = false } = {}) {
  const search = ++view.search;
  if (!live) $("results").setAttribute("aria-busy", "true");
  try {
    const [page, volume] = await Promise.all([
      api("/search", filters()),
      // The chart is secondary: if it fails, still show the logs.
      api("/histogram", { ...filters(), buckets: 80 }).catch(() => null),
    ]);
    if (search !== view.search) return; // a newer search has started
    if (volume) drawVolume(volume);
    $("total").textContent = volume
      ? `${volume.exact ? "" : "About "}${plural(volume.total, "log")}`
      : `${plural(page.count, "log")}${page.has_more ? " or more" : ""}`;
    $("timing").textContent = `Found in ${page.latency_ms.toFixed(1)} ms`
      + (page.complete ? "" : ". Too many workers are down, so logs may be missing");
    if (live) prepend(page.hits);
    else show(page);
  } catch (error) {
    if (search !== view.search || live) return;
    $("total").textContent = "Search failed";
    $("timing").textContent = "";
    $("bars").replaceChildren();
    $("older").hidden = true;
    const retry = el("button", { type: "button", onclick: () => run() }, "Try again");
    $("results").replaceChildren(empty(error.message, "", retry));
  } finally {
    if (search === view.search) $("results").removeAttribute("aria-busy");
  }
}

function show(page) {
  pick(null);
  view.cursor = page.next_cursor;
  $("older").hidden = !page.has_more;
  $("results").replaceChildren(...(page.hits.length ? page.hits.map(row) : [nothing()]));
}

function prepend(hits) {
  const known = new Set([...$("results").children].map((node) => node.dataset.id));
  const fresh = hits.filter((hit) => !known.has(hit.id)).map(row);
  if (!fresh.length) return;
  $("results").querySelector(".empty")?.remove();
  for (const node of fresh) node.classList.add("fresh");
  $("results").prepend(...fresh);
  // Keep the page light during a long tail. Older logs are still one click away.
  const rows = [...$("results").children];
  for (const node of rows.slice(300)) node.remove();
  if (rows.length > 300 || !view.cursor) {
    const last = $("results").lastElementChild;
    view.cursor = `${last.dataset.timestamp}:${last.dataset.id}`;
    $("older").hidden = rows.length < 100;
  }
}

$("older").onclick = async () => {
  const search = view.search;
  $("older").disabled = true;
  try {
    const page = await api("/search", { ...filters(), cursor: view.cursor });
    if (search !== view.search && !live.timer) return;
    view.cursor = page.next_cursor;
    $("older").hidden = !page.has_more;
    $("results").append(...page.hits.map(row));
  } catch (error) {
    $("timing").textContent = error.message;
  } finally {
    $("older").disabled = false;
  }
};

function row(hit) {
  const level = el("span", { className: `level ${hit.level.toLowerCase()}` }, hit.level);
  const time = el("time", {}, clock(hit.timestamp, { fractionalSecondDigits: 3 }));
  const node = el("details", {},
    el("summary", {}, icon("chevron"), time, level,
      el("span", { className: "service", title: hit.service }, hit.service),
      el("span", { className: "message" }, ...highlight(hit.message))));
  node.name = "log"; // opening one log closes the last
  node.dataset.id = hit.id;
  node.dataset.timestamp = hit.timestamp;
  node.ontoggle = () => {
    if (node.open) {
      if (node.children.length === 1) node.append(extra(hit));
      pick(hit);
    } else if (view.picked === hit) pick(null);
  };
  return node;
}

function extra(hit) {
  const only = el("button", { type: "button" }, `Only ${hit.service}`);
  only.onclick = () => change({ service: hit.service });
  const around = el("button", { type: "button" }, "Show logs around this");
  around.onclick = () => change({
    q: "", level: "", service: "", range: "", since: hit.timestamp - 5, until: hit.timestamp + 5,
  });
  return el("div", { className: "more" },
    el("span", {}, el("b", {}, "Stored on"), ...hit.copies.map(worker)),
    el("span", {}, el("b", {}, "ID"), el("code", {}, hit.id)),
    el("span", {}, only, " ", around));
}

/** Mark the searched words, split the same way the index splits them. */
function highlight(message) {
  const words = new Set(state.q.toLowerCase().match(/[\p{L}\p{N}]+/gu));
  if (!words.size) return [message];
  return message.split(/([\p{L}\p{N}]+)/u)
    .map((part) => (words.has(part.toLowerCase()) ? el("mark", {}, part) : part));
}

function empty(title, text, ...more) {
  return el("div", { className: "empty" }, el("h3", {}, title), el("p", {}, text), ...more);
}

function nothing() {
  if (Object.values(state).some(Boolean)) {
    const clear = el("button", { type: "button" }, "Clear search and filters");
    clear.onclick = () => change({ q: "", level: "", service: "", range: "", since: "", until: "" });
    return empty("No logs match",
      "A log must contain every word, and words match whole: “time” does not find “timeout”.", clear);
  }
  const example = `curl -X POST ${location.origin}/logs -H 'content-type: application/json' \\\n`
    + `  -d '{"message": "database timeout", "level": "ERROR", "service": "checkout"}'`;
  const start = el("button", { type: "button", onclick: () => $("demo").click() }, "Send demo logs");
  return empty("No logs yet", "Send your first one, or start a stream of made-up logs to explore.",
    el("pre", {}, example), start);
}

form.onsubmit = (event) => {
  event.preventDefault();
  change({ q: form.q.value.trim() });
};
form.level.forEach((radio) => (radio.onchange = () => change({ q: form.q.value.trim(), level: radio.value })));
form.range.onchange = () => change({ q: form.q.value.trim(), range: form.range.value, since: "", until: "" });
addEventListener("keydown", (event) => {
  if (event.key === "/" && !/^(INPUT|SELECT|TEXTAREA)$/.test(document.activeElement.tagName)) {
    event.preventDefault();
    form.q.select();
  }
});

// ---------------------------------------------------------------- live tail and demo logs

function toggle(button, task, interval, onChange) {
  const control = { timer: null };
  button.onclick = () => {
    const on = !control.timer;
    clearInterval(control.timer);
    control.timer = on ? setInterval(task, interval) : null;
    button.setAttribute("aria-pressed", on);
    onChange?.(on);
    if (on) task();
  };
  return control;
}

const live = toggle($("live"), () => run({ live: true }), 1500, (on) => {
  if (on && state.since) change({ since: "", until: "" });
});

const DEMO = [
  ["INFO", "request completed path=/cart status=200 duration=# ms", 8],
  ["INFO", "order # placed, payment authorized", 4],
  ["INFO", "cache refreshed, # entries", 3],
  ["WARN", "slow query on orders table took # ms", 2],
  ["WARN", "retrying payment gateway, attempt 2 for order #", 1],
  ["ERROR", "database connection timeout after # ms", 1],
  ["ERROR", "payment gateway returned status 502 for order #", 1],
];
const DEMO_POOL = DEMO.flatMap(([level, text, weight]) => Array(weight).fill([level, text]));
const DEMO_ERRORS = DEMO.filter(([level]) => level === "ERROR");
const any = (list) => list[Math.floor(Math.random() * list.length)];

toggle($("demo"), async () => {
  // Now and then a burst of errors, so there is something to find in the chart.
  const pool = Math.floor(Date.now() / 1000) % 40 < 5 ? DEMO_ERRORS : DEMO_POOL;
  const logs = Array.from({ length: 5 + Math.floor(Math.random() * 15) }, () => {
    const [level, text] = any(pool);
    const message = text.replace("#", Math.floor(Math.random() * 9000) + 100);
    return { level, message, service: any(["checkout", "payments", "catalog", "auth"]) };
  });
  await fetch("/logs/batch", {
    method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ logs }),
  }).catch(() => {}); // the health line already reports an unreachable coordinator
}, 1000, (on) => {
  $("demo").textContent = on ? "Stop demo logs" : "Send demo logs";
  if (on && !live.timer) $("live").click();
});

// ---------------------------------------------------------------- charts

function tip(event, text) {
  const box = $("tip");
  box.hidden = !text;
  if (!text) return;
  box.textContent = text;
  box.style.left = `${Math.min(event.clientX + 12, innerWidth - box.offsetWidth - 8)}px`;
  box.style.top = `${event.clientY - box.offsetHeight - 10}px`;
}

let lastVolume = null;
function drawVolume(volume) {
  lastVolume = volume;
  const width = $("bars").clientWidth;
  if (!width) return; // hidden on a narrow screen
  const { since, until, levels } = volume;
  const count = 80, plot = 88, step = width / count, seconds = (until - since) / count;
  const groups = [["other", Array(count).fill(0)], ["warn", Array(count).fill(0)], ["error", Array(count).fill(0)]];
  for (const [level, counts] of Object.entries(levels)) {
    const target = { ERROR: 2, FATAL: 2, CRITICAL: 2, WARN: 1, WARNING: 1 }[level] ?? 0;
    counts.forEach((value, i) => (groups[target][1][i] += value));
  }
  const totals = Array.from({ length: count }, (_, i) => groups.reduce((sum, [, row]) => sum + row[i], 0));
  const max = Math.max(1, ...totals);

  const hover = svg("rect", { class: "hover", y: 0, height: plot, width: step, visibility: "hidden" });
  const drag = svg("rect", { class: "drag", y: 0, height: plot, width: 0 });
  const chart = svg("svg", { viewBox: `0 0 ${width} 112`, role: "img",
    "aria-label": `${volume.total} matching logs over time, at most ${max} per bar` }, hover);
  for (let i = 0; i < count; i++) {
    let y = plot;
    for (const [name, row] of groups) {
      if (!row[i]) continue;
      const height = Math.max(1.5, (row[i] / max) * (plot - 4));
      y -= height;
      chart.append(svg("rect", { x: i * step + 1, y, width: Math.max(1, step - 2), height, fill: `var(--bar-${name})` }));
    }
  }
  const short = until - since < 600 ? {} : { second: undefined };
  chart.append(svg("line", { class: "grid", x1: 0, x2: width, y1: plot + .5, y2: plot + .5 }), drag);
  const marks = width < 500 ? [0, 1] : [0, .25, .5, .75, 1];
  for (const at of marks) {
    const anchor = at === 0 ? "start" : at === 1 ? "end" : "middle";
    chart.append(svg("text", { x: at * width, y: 106, "text-anchor": anchor }, clock(since + at * (until - since), short)));
  }

  // Hover to read a bar; click or drag to zoom into that time.
  let from = null;
  const bar = (event) => {
    const x = event.clientX - chart.getBoundingClientRect().left;
    return Math.min(count - 1, Math.max(0, Math.floor(x / step)));
  };
  chart.onpointerdown = (event) => { from = bar(event); chart.setPointerCapture(event.pointerId); };
  chart.onpointermove = (event) => {
    const i = bar(event);
    hover.setAttribute("x", i * step);
    hover.setAttribute("visibility", "visible");
    if (from !== null) {
      drag.setAttribute("x", Math.min(from, i) * step);
      drag.setAttribute("width", (Math.abs(i - from) + 1) * step);
    }
    const parts = groups.filter(([, row]) => row[i]).reverse().map(([name, row]) => `${number(row[i])} ${name}`);
    tip(event, `${clock(since + i * seconds)}\n${parts.join(", ") || "No logs"}`);
  };
  chart.onpointerup = (event) => {
    if (from === null) return;
    const [first, last] = [from, bar(event)].sort((a, b) => a - b);
    from = null;
    tip(event, "");
    if (live.timer) $("live").click();
    change({ range: "", since: since + first * seconds, until: since + (last + 1) * seconds });
  };
  chart.onpointercancel = () => { from = null; drag.setAttribute("width", 0); };
  chart.onpointerleave = (event) => { hover.setAttribute("visibility", "hidden"); tip(event, ""); };
  $("bars").replaceChildren(chart);
}

function drawLatency(values) {
  const width = $("latency").clientWidth;
  if (!width) return;
  if (values.length < 2) {
    $("latency").replaceChildren(el("p", {}, "Search a few times to see latency here."));
    return;
  }
  // Log scale: a 2,000 ms failover and a 2 ms search must both be readable.
  const top = Math.max(1, Math.ceil(Math.log10(Math.max(...values))));
  const x = (i) => 52 + (i * (width - 54)) / (values.length - 1);
  const y = (ms) => 98 - (Math.max(0, Math.log10(Math.max(1, ms))) / top) * 88;
  const chart = svg("svg", { viewBox: `0 0 ${width} 104`, role: "img",
    "aria-label": `Latency of the last ${values.length} searches, logarithmic scale` });
  for (let power = 0; power <= top; power++) {
    const at = y(10 ** power);
    chart.append(svg("line", { class: "grid", x1: 52, x2: width, y1: at, y2: at }),
      svg("text", { x: 46, y: at + 4, "text-anchor": "end" }, `${number(10 ** power)} ms`));
  }
  chart.append(svg("polyline", { points: values.map((ms, i) => `${x(i)},${y(ms)}`).join(" ") }));
  chart.onpointermove = (event) => {
    const at = event.clientX - chart.getBoundingClientRect().left;
    const i = Math.min(values.length - 1, Math.max(0, Math.round(((at - 52) / (width - 54)) * (values.length - 1))));
    const ago = values.length - 1 - i;
    tip(event, `${values[i]} ms, ${ago ? `${plural(ago, "search", "searches")} ago` : "latest search"}`);
  };
  chart.onpointerleave = (event) => tip(event, "");
  $("latency").replaceChildren(chart);
}

// ---------------------------------------------------------------- hash ring

const hue = (name) => `var(--worker-${view.ring ? view.ring.nodes.indexOf(name) % 3 : 0})`;
function worker(name) {
  const node = el("span", { className: "worker" }, name);
  node.style.setProperty("--hue", hue(name));
  return node;
}

const point = (partition, radius) => {
  const angle = (partition / view.ring.partitions.length) * 2 * Math.PI;
  return `${(140 + radius * Math.sin(angle)).toFixed(2)} ${(140 - radius * Math.cos(angle)).toFixed(2)}`;
};

/** The real ring: the outer band is each partition's first copy, the inner band its second. */
function drawRing() {
  const { partitions, nodes } = view.ring;
  const chart = svg("svg", { viewBox: "0 0 280 280", role: "img", "aria-label": "Hash ring showing which workers hold each partition" });
  [128, 112].forEach((radius, copy) => {
    let start = 0;
    for (let i = 1; i <= partitions.length; i++) {
      if (i < partitions.length && partitions[i][copy] === partitions[start][copy]) continue;
      const owner = partitions[start][copy];
      if (owner !== undefined) {
        const wide = i - start > partitions.length / 2 ? 1 : 0;
        // A full circle has no distinct end point, so stop just short of it.
        const end = i - start === partitions.length ? i - .01 : i;
        const band = svg("path", { d: `M${point(start, radius)}A${radius} ${radius} 0 ${wide} 1 ${point(end, radius)}` });
        band.style.stroke = `var(--worker-${owner % 3})`;
        band.append(svg("title", {}, `${nodes[owner]}, ${copy ? "second" : "first"} copy`));
        chart.append(band);
      }
      start = i;
    }
  });
  $("ring").replaceChildren(chart);
  drawPick();
}

function pick(hit) {
  view.picked = hit;
  if (view.ring) drawPick();
}

function drawPick() {
  const chart = $("ring").querySelector("svg"), hit = view.picked;
  chart.querySelectorAll(".needle, text").forEach((node) => node.remove());
  $("ring").classList.toggle("picked", Boolean(hit));
  if (hit) {
    const at = hit.partition + .5;
    chart.append(svg("path", { class: "needle", d: `M${point(at, 90)}L${point(at, 139)}`, style: "opacity:1;stroke-width:3" }),
      svg("text", { class: "center", x: 140, y: 138 }, `Partition ${hit.partition}`),
      svg("text", { class: "sub", x: 140, y: 158 }, hit.copies.join(" and ")));
    $("ring-note").textContent = "The log’s ID hashes to the marked point on the ring. The two bands it crosses are the workers that keep its copies.";
  } else {
    chart.append(svg("text", { class: "center", x: 140, y: 138 }, `${number(view.ring.partitions.length)} partitions`),
      svg("text", { class: "sub", x: 140, y: 158 }, "2 workers each"));
    $("ring-note").textContent = "Outer band: first copy. Inner band: second copy. Open a log to see where it is stored.";
  }
}

// ---------------------------------------------------------------- cluster status

function describe(metrics) {
  const down = metrics.nodes.filter((node) => node.state === "DOWN").map((node) => node.name);
  const behind = metrics.repair.partitions_out_of_sync;
  if (down.length === metrics.nodes.length) return ["bad", "All workers are down"];
  if (down.length >= metrics.replication_factor) return ["bad", `${down.join(" and ")} are down. Results may be missing logs`];
  if (down.length) return ["bad", `${down[0]} is down. Searches are still complete`];
  if (behind === null) return ["", `${metrics.nodes.length} workers up, checking that every log has its copies`];
  if (behind) return ["busy", `Copying logs between workers, ${plural(behind, "partition")} to go`];
  return ["", `${metrics.nodes.length} workers up, every log stored ${metrics.replication_factor === 2 ? "twice" : `${metrics.replication_factor} times`}`];
}

async function refresh() {
  let metrics;
  try {
    metrics = await api("/metrics");
    const states = metrics.nodes.map((node) => node.state).join();
    if (states !== view.states) {
      view.ring = await api("/ring");
      view.states = states;
      drawRing();
    }
  } catch {
    $("health").className = "bad";
    $("health").textContent = "Cannot reach the coordinator, retrying";
    return;
  }
  const [tone, text] = describe(metrics);
  $("health").className = tone;
  if ($("health").textContent !== text) $("health").textContent = text;

  $("workers").replaceChildren(...metrics.nodes.map((node) => {
    const up = node.state === "UP", name = worker(node.name);
    name.classList.toggle("off", !up);
    const detail = node.docs === undefined ? "Waiting for its first heartbeat"
      : `${plural(node.docs, "log")}, ${(node.wal_bytes / 1e6).toFixed(1)} MB on disk`;
    return el("li", {}, name, el("span", { className: up ? "" : "down" }, up ? "Up" : "Down"),
      el("small", {}, up ? detail : `Last heard from ${Math.round(node.last_heartbeat_s ?? 0)} s ago`));
  }));

  const q = metrics.query_latency;
  view.latency = q.window;
  drawLatency(q.window);
  $("percentiles").textContent = q.window.length > 1
    ? `Half finish within ${q.p50_ms} ms, 95% within ${q.p95_ms} ms` : "";

  const events = [
    ...metrics.events.map((e) => [e.at, e.state === "UP" ? `${e.node} is up` : `${e.node} went down: ${e.reason}`]),
    // At 2 sigma about 1 search in 20 is flagged, so list only the extreme ones.
    ...q.recent_anomalies.filter((a) => a.z_score > 6).map((a) => [a.at, `Unusually slow search: ${number(Math.round(a.latency_ms))} ms`]),
  ].sort((a, b) => b[0] - a[0]).slice(0, 8);
  $("events").replaceChildren(...events.map(([at, what]) => el("li", {}, el("time", {}, clock(at)), el("span", {}, what))));
}

document.querySelectorAll("nav button").forEach((button) => (button.onclick = () => {
  document.body.dataset.view = button.dataset.show;
  document.querySelectorAll("nav button").forEach((b) => b.setAttribute("aria-pressed", b === button));
  redraw();
}));
function redraw() {
  if (lastVolume) drawVolume(lastVolume);
  drawLatency(view.latency);
}
addEventListener("resize", redraw);

for (const [key, value] of new URLSearchParams(location.search)) if (key in state) state[key] = value;
syncControls();
await refresh();
run();
setInterval(refresh, 2000);
