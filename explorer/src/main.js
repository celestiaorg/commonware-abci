// commonware-abci explorer: live blocks from the node's CometBFT-compatible RPC, verified and
// sampled in the browser by a Lumina light node (wasm) that checks Commonware finality proofs.
import { NodeConfig, Network, spawnNode } from "lumina-node";

const $ = (id) => document.getElementById(id);
const get = (o, k) => (o instanceof Map ? o.get(k) : o?.[k]);
const short = (h, n = 8) => (h ? `${h.slice(0, n)}…` : "–");
const ms = (x) =>
  x == null || Number.isNaN(x) ? "–" : x < 10 ? `${x.toFixed(1)} ms` : x < 1000 ? `${Math.round(x)} ms` : `${(x / 1000).toFixed(2)} s`;

const state = {
  config: null,
  validators: new Map(), // address (upper hex) -> {moniker, city, location, marker}
  blocks: new Map(), // height -> block row data
  blockTimes: [],
  sampled: 0,
  samplesOk: 0,
  samplesBad: 0,
  took: [],
  tiles: new Map(), // height -> {el, canvas, width, cells}
  focus: null, // height shown in the large square
  pinned: false, // the user clicked a tile
};

async function rpc(method, params = {}) {
  const q = new URLSearchParams(params).toString();
  const r = await fetch(`${state.config.rpc}/${method}${q ? `?${q}` : ""}`);
  const j = await r.json();
  if (j.error) throw new Error(`${method}: ${j.error.message}`);
  return j.result;
}

// ---- map -------------------------------------------------------------------------------------

let map;
function initMap() {
  map = L.map("map", { zoomControl: false, attributionControl: true, worldCopyJump: true }).setView([30, 0], 2);
  L.tileLayer("https://tile.openstreetmap.org/{z}/{x}/{y}.png", {
    attribution: "© OpenStreetMap contributors",
    maxZoom: 8,
    className: "dark-tiles",
  }).addTo(map);
}

function addMarker(loc, label, cls) {
  const icon = L.divIcon({ className: "", html: `<div class="vdot ${cls || ""}"></div>`, iconSize: [12, 12] });
  const m = L.marker(loc, { icon }).addTo(map).bindTooltip(label, { direction: "top" });
  return m;
}

function flashProposer(address) {
  for (const [addr, v] of state.validators) {
    const el = v.marker?.getElement()?.firstChild;
    if (el) el.classList.toggle("lead", addr === address);
  }
}

// ---- chain -----------------------------------------------------------------------------------

async function loadValidators() {
  const epoch = await rpc("simplex_epoch");
  const known = new Map((state.config.validators || []).map((v) => [v.address.toUpperCase(), v]));
  state.validators.clear();
  const placed = [];
  for (const v of epoch.validators) {
    const addr = v.address.toUpperCase();
    const meta = known.get(addr) || {};
    const entry = { moniker: meta.moniker || short(addr, 6), city: meta.city || "", power: v.power };
    if (meta.location) {
      // Spread validators sharing a city so every dot is visible.
      const n = placed.filter((p) => p[0] === meta.location[0] && p[1] === meta.location[1]).length;
      const loc = [meta.location[0] + n * 0.9, meta.location[1] + n * 0.9];
      placed.push(meta.location);
      entry.marker = addMarker(loc, `${entry.moniker} · ${entry.city} · power ${v.power}`);
    }
    state.validators.set(addr, entry);
  }
  for (const b of state.config.bridges || []) {
    if (b.location) addMarker(b.location, `${b.name} · ${b.city}`, "bridge");
  }
  $("s-vals").innerText = `${epoch.validators.length} · power ${epoch.total_power}`;
  return epoch;
}

function onBlock(block, blockId, seenAt) {
  const h = block.header;
  const height = Number(h.height);
  if (state.blocks.has(height)) return;
  const time = Date.parse(h.time);
  const prev = state.blocks.get(height - 1);
  if (prev) {
    state.blockTimes.push(time - prev.time);
    if (state.blockTimes.length > 30) state.blockTimes.shift();
  }
  const proposer = h.proposer_address.toUpperCase();
  const v = state.validators.get(proposer);
  const row = {
    height,
    time,
    seen: seenAt - time,
    proposer: v ? `${v.moniker}${v.city ? ` (${v.city})` : ""}` : short(proposer, 6),
    txs: block.data.txs?.length || 0,
    square: block.data.square_size,
    dataRoot: h.data_hash,
    hash: blockId?.hash,
  };
  state.blocks.set(height, row);
  for (const k of [...state.blocks.keys()]) if (k < height - 200) state.blocks.delete(k);

  $("s-height").innerText = height;
  const avg = state.blockTimes.reduce((a, b) => a + b, 0) / (state.blockTimes.length || 1);
  $("s-blocktime").innerText = state.blockTimes.length ? ms(avg) : "–";
  $("s-latency").innerText = ms(row.seen);
  $("s-proposer").innerText = row.proposer;
  flashProposer(proposer);
  addRow(row);
  rpc("simplex_block", { height }).then((sb) => {
    row.view = sb.view;
    row.epoch = sb.epoch;
    $("s-epoch").innerText = `${sb.epoch} · ${sb.view}`;
    const cell = document.querySelector(`tr[data-h="${height}"] td.view`);
    if (cell) cell.innerText = sb.view;
    if (sb.transition) loadValidators().catch(console.error);
  }).catch(() => {});
}

function addRow(r) {
  const tr = document.createElement("tr");
  tr.dataset.h = r.height;
  tr.className = "new";
  const tile = state.tiles.get(r.height);
  tr.innerHTML = `<td>${r.height}</td><td>${new Date(r.time).toLocaleTimeString()}</td><td>${r.proposer}</td>
    <td class="view">${r.view ?? "…"}</td><td>${r.txs}</td><td>${r.square}×${r.square}</td>
    <td class="mono">${short(r.dataRoot, 12)}</td><td>${ms(r.seen)}</td><td class="ln">${lnStatus(tile)}</td>`;
  const body = $("blocks");
  body.prepend(tr);
  while (body.children.length > 40) body.lastChild.remove();
}

function lnStatus(tile) {
  if (!tile) return `<span class="dim">waiting</span>`;
  if (tile.failed) return `<span class="bad">sampling failed</span>`;
  if (tile.done) return `<span class="ok">✓ verified · sampled ${tile.cells.size}</span>`;
  return `<span class="dim">sampling…</span>`;
}

function updateRowStatus(height) {
  const cell = document.querySelector(`tr[data-h="${height}"] td.ln`);
  if (cell) cell.innerHTML = lnStatus(state.tiles.get(height));
}

function subscribeBlocks() {
  const url = new URL(`${state.config.rpc}/websocket`, location.href);
  url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
  const ws = new WebSocket(url);
  ws.onopen = () =>
    ws.send(JSON.stringify({ jsonrpc: "2.0", id: 1, method: "subscribe", params: { query: "tm.event='NewBlock'" } }));
  ws.onmessage = (m) => {
    const d = JSON.parse(m.data);
    const v = d.result?.data?.value;
    if (v?.block) onBlock(v.block, v.block_id, Date.now());
  };
  ws.onclose = () => setTimeout(subscribeBlocks, 2000);
}

async function backfill() {
  const status = await rpc("status");
  const tip = Number(status.sync_info.latest_block_height);
  for (let h = Math.max(1, tip - 15); h <= tip; h++) {
    const b = await rpc("block", { height: h });
    onBlock(b.block, b.block_id, NaN);
  }
}

// ---- light node --------------------------------------------------------------------------------

function tile(height, width) {
  let t = state.tiles.get(height);
  if (t) return t;
  const el = document.createElement("div");
  el.className = "tile";
  const canvas = document.createElement("canvas");
  canvas.width = 208;
  canvas.height = 208;
  el.innerHTML = `<div class="h"><b>#${height}</b><span class="dim">${width}×${width}</span></div>`;
  el.appendChild(canvas);
  const f = document.createElement("div");
  f.className = "f";
  f.innerHTML = `<span>sampling…</span><span></span>`;
  el.appendChild(f);
  const ctx = canvas.getContext("2d");
  t = { el, canvas, ctx, width, height, foot: f, cells: new Map(), log: [], start: performance.now(), done: false, failed: false };
  state.tiles.set(height, t);
  drawSquare(ctx, 208, t);
  canvas.onclick = () => {
    state.pinned = state.focus !== height || !state.pinned;
    if (state.pinned) setFocus(height);
    else renderFocusInfo();
  };
  // Keep tiles ordered by height, newest first.
  const tiles = $("tiles");
  const after = [...tiles.children].find((c) => Number(c.dataset.h) < height);
  el.dataset.h = height;
  tiles.insertBefore(el, after || null);
  while (tiles.children.length > 40) {
    const last = tiles.lastChild;
    const h = Number(last.dataset.h);
    if (h === state.focus && state.pinned) break;
    state.tiles.delete(h);
    last.remove();
  }
  updateRowStatus(height);
  return t;
}

const COLORS = { pending: [124, 92, 255], ok: [57, 217, 138], bad: [255, 92, 122] };
const FADE = 350; // ms for a cell to fade into its new color

function cellColor(st, now) {
  const to = COLORS[st.s];
  const k = now == null || st.at == null ? 1 : Math.min(1, Math.max(0, (now - st.at) / FADE));
  const e = 1 - (1 - k) * (1 - k); // ease-out
  // Fade from the previous state's color (or the empty cell) to the new one.
  const from = st.prev ? COLORS[st.prev] : [42, 51, 64];
  const c = to.map((v, i) => Math.round(from[i] + (v - from[i]) * e));
  return `rgb(${c[0]},${c[1]},${c[2]})`;
}

// Draws a 2k x 2k extended data square at `size` px: quadrants, cell grid, sampled cells.
// With `now` (ms), cells fade into their current color.
function drawSquare(ctx, size, t, now) {
  const w = t.width;
  const cell = size / w;
  const half = size / 2;
  ctx.clearRect(0, 0, size, size);
  ctx.fillStyle = "#1a2028";
  ctx.fillRect(0, 0, size, size);
  ctx.fillStyle = "#2a3340"; // original data (Q0)
  ctx.fillRect(0, 0, half, half);
  if (cell >= 3) {
    ctx.strokeStyle = "#0e1216";
    ctx.lineWidth = Math.max(1, Math.min(2, cell / 12));
    ctx.beginPath();
    for (let i = 1; i < w; i++) {
      ctx.moveTo(i * cell, 0);
      ctx.lineTo(i * cell, size);
      ctx.moveTo(0, i * cell);
      ctx.lineTo(size, i * cell);
    }
    ctx.stroke();
  }
  ctx.strokeStyle = "#7d8a9955"; // quadrant boundaries
  ctx.lineWidth = Math.max(1, size / 200);
  ctx.beginPath();
  ctx.moveTo(half, 0);
  ctx.lineTo(half, size);
  ctx.moveTo(0, half);
  ctx.lineTo(size, half);
  ctx.stroke();
  // Sampled cells fill exactly their grid cell (inside the grid lines).
  const inset = cell >= 6 ? Math.max(1, cell * 0.08) : 0;
  for (const [key, st] of t.cells) {
    const [r, c] = key.split(",").map(Number);
    ctx.fillStyle = cellColor(st, now);
    ctx.fillRect(c * cell + inset, r * cell + inset, cell - 2 * inset, cell - 2 * inset);
  }
}

function quadrant(t, r, c) {
  const k = t.width / 2;
  if (r < k && c < k) return "original data";
  if (r < k) return "row parity";
  if (c < k) return "column parity";
  return "parity of parity";
}

function newestTile() {
  return Math.max(-1, ...state.tiles.keys());
}

// Show each block in height order for a moment after it's sampled; skip ahead only when far
// behind. Blocks with blobs stay up longer than empty 2x2 ones.
function advanceFocus(now) {
  if (state.pinned) return;
  const cur = state.tiles.get(state.focus);
  const later = [...state.tiles.keys()].filter((h) => h > (state.focus ?? -1)).sort((a, b) => a - b);
  if (!later.length) return;
  const backlog = later.filter((h) => state.tiles.get(h).done).length;
  if (cur) {
    // Normal pace when caught up; after a slow block, fast-forward through the finished ones.
    const dwell = backlog > 1 ? Math.max(120, 600 / backlog) : cur.width > 2 ? 1500 : 600;
    const stuck = now - cur.start > 15000;
    const shown = now - (state.focusAt || 0);
    if (!stuck && !(cur.done && now - cur.doneAt > dwell && shown > dwell)) return;
  }
  // Always the next block in height order; jump only when hopelessly behind (e.g. tab hidden).
  setFocus(later.length > 40 ? later[later.length - 1] : later[0]);
}

function setFocus(height) {
  if (state.focus !== height) {
    state.focusAt = performance.now();
    state.tiles.get(state.focus)?.el.classList.remove("focused");
    state.focus = height;
    state.tiles.get(height)?.el.classList.add("focused");
  }
  renderFocusInfo();
}

function renderFocusInfo() {
  const t = state.tiles.get(state.focus);
  if (!t) return;
  const k = t.width / 2;
  $("f-height").innerText = `Block #${t.height}`;
  const status = t.done ? (t.failed ? "✗ sampling failed" : "✓ available") : "sampling…";
  $("f-meta").innerText = `· ${t.width}×${t.width} extended square (${k}×${k} original) · ${t.cells.size} shares · ${status}${state.pinned ? " · pinned (click again to follow)" : ""}`;
  $("f-samples").innerHTML = t.log
    .map((e) => {
      const st = t.cells.get(`${e.r},${e.c}`);
      const res = st.s === "ok" ? `<span class="ok">✓ verified</span>` : st.s === "bad" ? `<span class="bad">✗ failed</span>` : `<span style="color:#7c5cff">requested</span>`;
      return `<tr><td class="mono">(${e.r}, ${e.c})</td><td class="dim">${quadrant(t, e.r, e.c)}</td><td>${res}</td><td class="dim">${st.after != null ? ms(st.after) : ""}</td></tr>`;
    })
    .join("");
}

function repaint(t) {
  drawSquare(t.ctx, 208, t);
  if (t.height === state.focus) renderFocusInfo();
}

// The large square animates continuously so newly sampled cells pulse.
function animateFocus() {
  const now = performance.now();
  const t = state.tiles.get(state.focus);
  if (t) {
    drawSquare($("focus").getContext("2d"), 720, t, now);
    // Cross-fade when the view moves to another block.
    $("focus").style.opacity = Math.min(1, 0.25 + (now - (state.focusAt || 0)) / 250);
  }
  requestAnimationFrame(animateFocus);
}

function onEvent(ev) {
  const event = get(ev.data, "event");
  const type = get(event, "type");
  if (type === "sampling_started") {
    const t = tile(Number(get(event, "height")), Number(get(event, "square_width")));
    const now = performance.now();
    t.start = now;
    for (const s of get(event, "shares") || []) {
      const [r, c] = [Number(s[0]), Number(s[1])];
      if (!t.cells.has(`${r},${c}`)) t.log.push({ r, c });
      if (!t.cells.has(`${r},${c}`)) t.cells.set(`${r},${c}`, { s: "pending", at: now });
    }
    repaint(t);
  } else if (type === "share_sampling_result") {
    const t = tile(Number(get(event, "height")), Number(get(event, "square_width")));
    const [r, c, failed] = [Number(get(event, "row")), Number(get(event, "column")), get(event, "failed")];
    const now = performance.now();
    if (!t.cells.has(`${r},${c}`)) t.log.push({ r, c });
    const prev = t.cells.get(`${r},${c}`)?.s;
    t.cells.set(`${r},${c}`, { s: failed ? "bad" : "ok", prev, at: now, after: now - t.start });
    repaint(t);
    failed ? state.samplesBad++ : state.samplesOk++;
    $("ln-samples").innerText = `${state.samplesOk} / ${state.samplesBad}`;
  } else if (type === "sampling_result") {
    const height = Number(get(event, "height"));
    const t = state.tiles.get(height);
    const took = get(event, "took");
    const tookMs = typeof took === "number" ? took : took ? Number(get(took, "secs") || 0) * 1000 + Number(get(took, "nanos") || 0) / 1e6 : NaN;
    if (t) {
      t.done = true;
      t.doneAt = performance.now();
      t.failed = !!get(event, "failed");
      t.el.classList.add(t.failed ? "failed" : "done");
      t.foot.innerHTML = `<span class="${t.failed ? "bad" : "ok"}">${t.failed ? "✗ failed" : "✓ available"}</span><span>${ms(tookMs)}</span>`;
      updateRowStatus(height);
      if (height === state.focus) renderFocusInfo();
    }
    state.sampled++;
    state.took.push(tookMs);
    if (state.took.length > 50) state.took.shift();
    $("ln-sampled").innerText = state.sampled;
    $("ln-took").innerText = ms(state.took.reduce((a, b) => a + b, 0) / state.took.length);
  }
}

async function startLightNode() {
  const pill = $("ln-state");
  try {
    const { bootnodes } = await (await fetch(state.config.bootnodes_url, { cache: "no-store" })).json();
    const node = await spawnNode();
    window.node = node;
    const events = await node.eventsChannel();
    events.onmessage = onEvent;
    const config = NodeConfig.default(Network.Private);
    config.customNetworkId = state.config.chain_id;
    config.bootnodes = bootnodes;
    config.usePersistentMemory = false;
    await node.start(config);
    $("ln-peerid").innerText = await node.localPeerId();
    pill.innerText = "connecting";
    setInterval(async () => {
      const peers = await node.connectedPeers();
      $("ln-peers").innerText = peers.length;
      const head = await node.getNetworkHeadHeader().catch(() => null);
      if (head) $("ln-head").innerText = head.height();
      pill.innerText = peers.length ? "running" : "no peers";
      pill.className = `pill ${peers.length ? "ok" : "bad"}`;
    }, 1000);
  } catch (e) {
    console.error(e);
    pill.innerText = "error";
    pill.className = "pill bad";
    pill.title = String(e);
  }
}

// ---- main --------------------------------------------------------------------------------------

async function main() {
  state.config = await (await fetch("config.json", { cache: "no-store" })).json();
  $("chain-id").innerText = state.config.chain_id;
  initMap();
  await loadValidators();
  await backfill();
  subscribeBlocks();
  requestAnimationFrame(animateFocus);
  // Stepping through blocks runs on a timer: animation frames pause while the tab is hidden.
  setInterval(() => advanceFocus(performance.now()), 100);
  startLightNode();
}

main().catch((e) => {
  console.error(e);
  document.querySelector(".warn").innerText = `Failed to start: ${e}`;
});
