import AsteriskManager from "asterisk-manager";
import { pool, withTx } from "../db.js";
import { enqueue } from "../queue.js";
import { noteAnswered } from "../lib/answeredAgents.js";
import { handleCallEvent } from "./callEvents.js";

const TYPES = ["agent.queue.joined", "agent.queue.left", "agent.paused", "agent.unpaused", "agent.status.changed"];
const STATUS = { 0:"unavailable", 1:"free", 2:"in_call", 3:"busy", 4:"unavailable", 5:"unavailable", 6:"ringing", 7:"ringing", 8:"on_hold", 10:"in_call" };
const status = (e) => e.status != null ? (STATUS[e.status] ?? "unknown") : null;
// MULTI-SOURCE: state is keyed by (server, tenant, location)
const key = (s, t, l) => `${s}\u0000${t}\u0000${l}`;
// location looks like "Local/3602@from-queue/n" -> agent id "3602"
const agentId = (loc) => loc.match(/\d+/)?.[0] ?? loc;

// AGENT_AMI_* wins, otherwise fall back to the CRM's AST_AMI_* names
const E = (k) => process.env[`AGENT_AMI_${k}`] ?? process.env[`AST_AMI_${k}`];
const DRY = process.env.AGENT_DRY_RUN === "1";
const DEBUG = process.env.AGENT_DEBUG === "1"; // logs every raw Queue* AMI event of enabled tenants

const log = (...a) => console.log(new Date().toISOString(), "[agent]", ...a);
const warn = (...a) => console.error(new Date().toISOString(), "[agent]", ...a);

// MULTI-SOURCE: one entry per PBX we listen to.
//  - "main": the original PBX. Queue id == tenant product_id, no map needed.
//  - extra sources: queue -> tenant comes from integration_queue_map(server_id, queue, product_id, agent_events).
const SOURCES = [
  { id: "main", host: E("HOST"), port: E("PORT"), user: E("USERNAME"), pass: E("PASSWORD"), mapped: false },
];
if (process.env.AMI2_HOST) {
  SOURCES.push({
    id: process.env.AMI2_ID || "webphone",
    host: process.env.AMI2_HOST, port: process.env.AMI2_PORT || 5038,
    user: process.env.AMI2_USERNAME, pass: process.env.AMI2_PASSWORD, mapped: true,
  });
}
// per-source runtime state (QueueStatus replay bookkeeping must NOT be shared between PBXs)
for (const s of SOURCES) Object.assign(s, {
  ami: null, connected: false, inFlight: false, inFlightSince: 0,
  firstPass: true, seen: new Set(), seenTenants: new Set(),
});

let endpoints = new Map(); // product_id -> { types:Set, exposeName }
let qmap = new Map();      // `${server}\0${queue}` -> product_id (string); only rows with agent_events = 1
const cache = new Map();   // key(server,tenant,location) -> { inQueue, paused, status }
const names = new Map();
let bootstrap = new Set(); // `${server}\0${tenant}` with zero state rows at boot: first pass seeds silently

// proof-of-life counters, printed by the heartbeat
const stats = {
  amiEvents: 0,          // Queue* events from enabled tenants
  ignored: 0,            // Queue* events from tenants/queues that are not enabled
  polls: 0,              // completed QueueStatus cycles
  lastPollAt: null,
  lastAmiEventAt: null,
  emitted: {},           // type -> count
  lastEmitted: null,
};

let chain = Promise.resolve();
const serial = (fn) => (chain = chain.then(fn).catch((e) => warn("ERROR", e.message)));

// MULTI-SOURCE: which tenant does this queue on this PBX belong to? null = ignore
function tenantOf(src, q) {
  if (!q) return null;
  if (!src.mapped) return endpoints.has(q) ? q : null;
  const t = qmap.get(`${src.id}\u0000${q}`);
  return t && endpoints.has(t) ? t : null;
}

async function refreshEndpoints() {
  const [rows] = await pool.query(
    "SELECT product_id, event_types, expose_agent_name FROM integration_endpoints WHERE enabled = 1");
  const m = new Map();
  for (const r of rows) {
    const types = new Set(r.event_types.split(",").map((s) => s.trim()).filter((t) => [...TYPES, "call.answered"].includes(t)));
    if (types.size) m.set(String(r.product_id), { types, exposeName: !!r.expose_agent_name });
  }
  endpoints = m;

  if (SOURCES.some((s) => s.mapped)) {
    const [qrows] = await pool.query("SELECT server_id, queue, product_id FROM integration_queue_map WHERE agent_events = 1");
    const q = new Map();
    for (const r of qrows) q.set(`${r.server_id}\u0000${String(r.queue).trim()}`, String(r.product_id));
    qmap = q;
  }
}

function computeBootstrap(have) {
  const b = new Set();
  for (const src of SOURCES) {
    const tenants = src.mapped
      ? new Set([...qmap].filter(([k]) => k.startsWith(src.id + "\u0000")).map(([, t]) => t))
      : new Set(endpoints.keys());
    for (const t of tenants) {
      const k = `${src.id}\u0000${t}`;
      if (endpoints.has(t) && !have.has(k)) b.add(k);
    }
  }
  return b;
}

async function loadCache() {
  const [rows] = await pool.query("SELECT product_id, server_id, location, in_queue, paused, status, member_name FROM integration_agent_state");
  const have = new Set();
  for (const r of rows) {
    const k = key(r.server_id, r.product_id, r.location);
    if (r.member_name) names.set(k, r.member_name);
    // FIX: r.status is already the stored label ("free"), do NOT run it through status() (that maps AMI codes and returned "unknown")
    cache.set(k, { inQueue: !!r.in_queue, paused: !!r.paused, status: r.status ?? null });
    have.add(`${r.server_id}\u0000${r.product_id}`);
  }
  bootstrap = computeBootstrap(have);
}

function noteEmitted(srv, type, tenant, location, seq, extra) {
  stats.emitted[type] = (stats.emitted[type] || 0) + 1;
  stats.lastEmitted = new Date().toISOString();
  log(DRY ? "DRY-EVENT" : "EVENT", type, `src=${srv}`, `tenant=${tenant}`, `agent=${agentId(location)}`, `seq=${seq}`, extra || "");
}

async function apply(src, tenant, location, obs) {
  const ep = endpoints.get(tenant);
  if (!ep) return;
  const srv = src.id;
  const k = key(srv, tenant, location);
  if (obs.name && names.get(k) !== obs.name) {
    names.set(k, obs.name);
    if (!DRY && cache.has(k))
      await pool.query("UPDATE integration_agent_state SET member_name = ? WHERE product_id = ? AND server_id = ? AND location = ?",
        [obs.name, tenant, srv, location]);
  }
  const prev = cache.get(k);
  if (!prev && !obs.inQueue) return;

  // STATUS: QueueMemberPause carries no status, so keep the previous one
  const st = obs.inQueue ? (obs.status ?? prev?.status ?? null) : null;
  const prevStatus = prev?.status ?? null;
  const statusDiff = st !== prevStatus;
  if (prev && prev.inQueue === obs.inQueue && (!obs.inQueue || prev.paused === obs.paused) && !statusDiff) return;

  const wasIn = prev?.inQueue ?? false;
  const wasPaused = prev?.paused ?? false;
  let type = null;
  if (obs.inQueue && !wasIn) type = "agent.queue.joined";
  else if (!obs.inQueue && wasIn) type = "agent.queue.left";
  else if (obs.inQueue && obs.paused !== wasPaused) type = obs.paused ? "agent.paused" : "agent.unpaused";
  // STATUS: prevStatus null = backfill after the migration, persist silently
  else if (obs.inQueue && statusDiff && prevStatus != null) type = "agent.status.changed";
  const silent = src.firstPass && bootstrap.has(`${srv}\u0000${tenant}`);

  if (silent) log("seed", `src=${srv}`, `tenant=${tenant}`, `agent=${agentId(location)}`, `inQueue=${obs.inQueue}`, `paused=${!!obs.paused}`, `status=${st}`);

  // DRY RUN: no DB writes, no outbox, no enqueue. Cache still advances so each change logs once.
  if (DRY) {
    if (type && !silent && ep.types.has(type))
      noteEmitted(srv, type, tenant, location, "-", `reason=${obs.reason ?? "null"} name=${obs.name ?? "null"} status=${st} prev=${prevStatus}`);
    cache.set(k, { inQueue: obs.inQueue, paused: !!obs.paused, status: st });
    return;
  }

  const now = new Date();
  const ids = await withTx(async (c) => {
    const [[row]] = await c.query(
      "SELECT seq FROM integration_agent_state WHERE product_id = ? AND server_id = ? AND location = ? FOR UPDATE",
      [tenant, srv, location]);
    const seq = Number(row?.seq ?? 0) + (type && !silent ? 1 : 0);
    await c.query(
      `INSERT INTO integration_agent_state
         (product_id, server_id, location, member_name, in_queue, paused, status, pause_reason, seq, changed_at)
       VALUES (?,?,?,?,?,?,?,?,?,?)
       ON DUPLICATE KEY UPDATE member_name=COALESCE(VALUES(member_name), member_name), in_queue=VALUES(in_queue),
         paused=VALUES(paused), status=VALUES(status), pause_reason=VALUES(pause_reason), seq=VALUES(seq), changed_at=VALUES(changed_at)`,
      [tenant, srv, location, obs.name || null, obs.inQueue ? 1 : 0, obs.paused ? 1 : 0, st, obs.reason || null, seq, now]);
    if (!type || silent || !ep.types.has(type)) return [];
    // main keeps the original id format so already-sent ids never change; other PBXs get the server in the id
    const eventId = srv === "main"
      ? `agent:${tenant}:${location}:${seq}`
      : `agent:${srv}:${tenant}:${location}:${seq}`;
    const payload = {
      event_id: eventId, type, tenant,
      agent: { id: agentId(location), ...(ep.exposeName && obs.name ? { name: obs.name } : {}) },
      paused: !!obs.paused, reason: obs.reason || null,
      status: st,
      ...(type === "agent.status.changed" ? { previous_status: prevStatus } : {}),
      occurred_at: now.toISOString(), seq,
    };
    const [res] = await c.query(
      "INSERT IGNORE INTO integration_outbox (product_id, event_id, event_type, payload, next_attempt_at) VALUES (?,?,?,?,NOW())",
      [tenant, eventId, type, JSON.stringify(payload)]);
    if (res.affectedRows === 1) noteEmitted(srv, type, tenant, location, seq, `outbox_id=${res.insertId}`);
    else log("DUPLICATE (already in outbox, skipped)", eventId);
    return res.affectedRows === 1 ? [res.insertId] : [];
  });
  cache.set(k, { inQueue: obs.inQueue, paused: !!obs.paused, status: st });
  try { await enqueue(ids); } catch (e) { warn("enqueue failed (sweeper retries):", e.message); }
}

const loc = (e) => String(e.interface || e.location || "").trim();
const name = (e) => e.membername || e.name || null;
const reason = (e) => e.reason || e.pausedreason || null;
const paused = (e) => e.paused === "1";

function onEvent(src, e) {
  handleCallEvent(src.id, e); // webphone call.inbound / agent.ringing / call.answered (ignores "main")
  const q = e.queue != null ? String(e.queue).trim() : null;
  const tenant = tenantOf(src, q);

  if (e.event && e.event.startsWith("Queue") && q) {
    if (tenant) {
      stats.amiEvents++;
      stats.lastAmiEventAt = new Date().toISOString();
      if (DEBUG && e.event !== "QueueEntry" && e.event !== "QueueCallerJoin" && e.event !== "QueueCallerLeave")
        log("amiraw", `src=${src.id}`, e.event, `queue=${q}`, `tenant=${tenant}`, `iface=${loc(e)}`, `paused=${e.paused ?? "-"}`, `reason=${reason(e) ?? "-"}`, `status=${e.status ?? "-"}`);
    } else {
      stats.ignored++;
    }
  }

  switch (e.event) {
    case "QueueParams": if (tenant) src.seenTenants.add(tenant); break;
    case "AgentConnect":
      // call.answered resolution (answeredAgents) is built for the main PBX only: mixing another PBX's
      // AgentConnects into it could swap agents. Webphone call.answered is handled in callEvents.js.
      if (tenant && src.id === "main") {
        noteAnswered(tenant, loc(e), name(e));
        if (DEBUG) log("AgentConnect", `queue=${q}`, `iface=${loc(e)}`, `name=${name(e) ?? "-"}`);
      }
      break;
    case "QueueMember": // QueueStatus replay
      if (!tenant) break;
      src.seen.add(key(src.id, tenant, loc(e)));
      serial(() => apply(src, tenant, loc(e), { inQueue: true, paused: paused(e), reason: reason(e), name: name(e), status: status(e) }));
      break;
    case "QueueMemberAdded":
    case "QueueMemberStatus":
    case "QueueMemberPause":
      if (!tenant) break;
      serial(() => apply(src, tenant, loc(e), { inQueue: true, paused: paused(e), reason: reason(e), name: name(e), status: status(e) }));
      break;
    case "QueueMemberRemoved":
      if (!tenant) break;
      serial(() => apply(src, tenant, loc(e), { inQueue: false, paused: false, name: name(e), status: status(e) }));
      break;
    case "QueueStatusComplete":
      serial(async () => {
        for (const [k, v] of cache) {
          const [s2, t2, l] = k.split("\u0000");
          if (s2 === src.id && v.inQueue && src.seenTenants.has(t2) && !src.seen.has(k))
            await apply(src, t2, l, { inQueue: false, paused: false });
        }
        if (src.firstPass) {
          const counts = {};
          for (const [k, v] of cache) if (v.inQueue && k.startsWith(src.id + "\u0000")) { const t = k.split("\u0000")[1]; counts[t] = (counts[t] || 0) + 1; }
          const seeded = [...bootstrap].filter((b) => b.startsWith(src.id + "\u0000")).map((b) => b.split("\u0000")[1]);
          log(`first QueueStatus complete src=${src.id}. members per tenant:`, JSON.stringify(counts), seeded.length ? `(seeded silently: ${seeded.join(",")})` : "");
        }
        src.seen = new Set(); src.seenTenants = new Set(); src.firstPass = false; src.inFlight = false;
        stats.polls++; stats.lastPollAt = new Date().toISOString();
      });
      break;
  }
}

function heartbeat() {
  const per = {};
  for (const [k, v] of cache) if (v.inQueue) { const [s, t] = k.split("\u0000"); per[`${s}/${t}`] = (per[`${s}/${t}`] || 0) + 1; }
  log("HEARTBEAT",
    `ami=${SOURCES.map((s) => `${s.id}:${s.connected ? "up" : "DOWN"}`).join(",")}`,
    `polls=${stats.polls} lastPoll=${stats.lastPollAt ?? "never"}`,
    `amiEvents=${stats.amiEvents} ignored=${stats.ignored} lastAmiEvent=${stats.lastAmiEventAt ?? "never"}`,
    `members=${JSON.stringify(per)}`,
    `emitted=${JSON.stringify(stats.emitted)} lastEmitted=${stats.lastEmitted ?? "never"}`);
}

export async function startAgentWatcher() {
  await refreshEndpoints();
  await loadCache();
  log(`starting mode=${DRY ? "DRY-RUN (no DB writes, nothing sent)" : "LIVE"} debug=${DEBUG}`);
  for (const s of SOURCES) log("source", s.id, `ami=${s.host}:${s.port} user=${s.user}`, s.mapped ? "(queue map)" : "(queue id = tenant)");
  for (const [k, t] of qmap) log("queue map", k.replace("\u0000", "/"), "->", t);
  for (const [p, ep] of endpoints) log("tenant enabled", p, [...ep.types].join(","), `exposeName=${ep.exposeName}`);
  if (!endpoints.size) warn("no tenants have agent.* event types enabled; watcher will do nothing");

  for (const src of SOURCES) {
    const ami = new AsteriskManager(src.port, src.host, src.user, src.pass, true);
    src.ami = ami;
    ami.keepConnected();
    ami.on("connect", () => { src.connected = true; log(`AMI connected src=${src.id}`); });
    ami.on("close", () => { src.connected = false; src.inFlight = false; warn(`AMI connection closed src=${src.id} (will reconnect)`); });
    ami.on("error", (e) => warn(`AMI error src=${src.id}:`, e.message));
    ami.on("managerevent", (e) => setImmediate(() => onEvent(src, e)));
  }

  setInterval(() => refreshEndpoints().catch((e) => warn("endpoint refresh failed:", e.message)), 60_000);
  setInterval(heartbeat, 60_000);
  setInterval(() => {
    for (const src of SOURCES) {
      if (!src.connected) continue;
      if (src.inFlight && Date.now() - src.inFlightSince > 15_000) { warn(`QueueStatus got no Complete within 15s src=${src.id}, retrying`); src.inFlight = false; }
      if (src.inFlight) continue;
      src.inFlight = true; src.inFlightSince = Date.now();
      src.ami.action({ action: "QueueStatus" }, (err) => { if (err) { src.inFlight = false; warn(`QueueStatus failed src=${src.id}:`, err.message || err); } });
    }
  }, 5000);
}