// src/cdrPoller.js
// Outbound call events from each PBX's cdr table -> integration_outbox (call.outbound.completed).
//
// - cdr rows land at HANGUP but carry the START time in calldate, and only calldate is indexed, so we scan
//   `calldate >= checkpoint - lookback`: a fast pass and a deep pass. Outbox event_id dedupes the overlap.
// - Times are epoch seconds computed by the PBX's own DB, so there is no timezone config here.
// - main (.250): tenant by trunk (integration_endpoints.cdr_trunks)
// - webphone:    tenant by extension (integration_ext_map)
import { pool, withTx } from "./db.js";
import { enqueue } from "./queue.js";
import { WP, wpPool, SKIP_WEBRTC } from "./lib/sources.js";

const CDR_TABLE = process.env.CDR_TABLE || "asteriskcdrdb.cdr";
const FAST_LOOKBACK = Number(process.env.CDR_FAST_LOOKBACK_SEC || 900); // 15 min
const DEEP_LOOKBACK = Number(process.env.CDR_DEEP_LOOKBACK_SEC || 10800); // 3 h (longer calls are dropped)
const POLL_MS = Number(process.env.CDR_POLL_MS || 5000);
const DEEP_MS = Number(process.env.CDR_DEEP_MS || 120000);
const WP_PREFIXES = (process.env.WEBPHONE_DIAL_PREFIXES || "").split(",").map((s) => s.trim()).filter(Boolean);
const MAX_ROWS = 5000;
const TYPE = "call.outbound.completed";

const log = (...a) => console.log(new Date().toISOString(), "[cdr]", ...a);
const warn = (...a) => console.error(new Date().toISOString(), "[cdr]", ...a);

// Minimal E.164. If the repo already has its own toE164 (src/lib), swap this for it.
function toE164(raw, cc) {
  let d = String(raw ?? "").replace(/[^\d+]/g, "");
  if (!d) return null;
  const c = String(cc ?? "").replace(/\D/g, "");
  if (d.startsWith("+")) d = d.slice(1);
  else if (d.startsWith("00")) d = d.slice(2);
  else if (d.startsWith("0") && c) d = c + d.slice(1);
  else if (!(c && d.startsWith(c) && d.length >= 10)) return null;
  return /^\d{8,15}$/.test(d) ? `+${d}` : null;
}

const trunkOf = (dstchannel) => /^[^/]+\/(.+?)-[0-9a-f]+$/i.exec(String(dstchannel || ""))?.[1]?.toLowerCase() ?? null;
// SIP/<trunk>/<number>  or  PJSIP/<number>@<trunk>
const dialedOf = (lastdata, dst) =>
  /^PJSIP\/([^@/,]+)@/.exec(String(lastdata || ""))?.[1] ??
  /^[^/]+\/[^/]+\/([^,]+)/.exec(String(lastdata || ""))?.[1] ??
  String(dst || "");
// the webphone box still has the route prefix on the number (.250 is what strips it)
const stripPrefix = (n) => {
  const p = WP_PREFIXES.find((x) => n.startsWith(x) && /^(\+|0)/.test(n.slice(x.length)));
  return p ? n.slice(p.length) : n;
};
const iso = (s) => new Date(Number(s) * 1000).toISOString();

async function loadEndpoints() {
  const [rows] = await pool.query(
    "SELECT product_id, default_country_code, event_types, expose_agent_name, cdr_trunks FROM integration_endpoints WHERE enabled = 1");
  return rows.filter((e) => e.event_types.split(",").map((s) => s.trim()).includes(TYPE));
}

const SOURCES = [
  {
    id: "main", db: pool, table: CDR_TABLE, cp: "outbound_cdr", cpFloor: "outbound_cdr_floor",
    ended: "UNIX_TIMESTAMP(actioned)", where: SKIP_WEBRTC,
    async resolver(endpoints) {
      const byTrunk = new Map();
      for (const e of endpoints) {
        for (const t of String(e.cdr_trunks || "").split(",").map((s) => s.trim().toLowerCase()).filter(Boolean)) {
          if (byTrunk.has(t)) warn(`trunk "${t}" configured on more than one endpoint; keeping product ${byTrunk.get(t).product_id}`);
          else byTrunk.set(t, e);
        }
      }
      return byTrunk.size ? (r) => byTrunk.get(trunkOf(r.dstchannel)) : null;
    },
    eventId: (callId) => `outbound:${callId}`,
    number: (n) => n,
  },
];

if (wpPool) SOURCES.push({
  id: WP, db: wpPool, table: "asteriskcdrdb.cdr", cp: "out_wp", cpFloor: "out_wp_floor",
  ended: "UNIX_TIMESTAMP(calldate) + duration", // stock cdr table, no `actioned` column assumed
  where: "AND dstchannel LIKE 'PJSIP/Webphone-%'",
  async resolver(endpoints) {
    const [map] = await pool.query("SELECT ext, product_id FROM integration_ext_map WHERE server_id = ?", [WP]);
    const byProduct = new Map(endpoints.map((e) => [String(e.product_id), e]));
    const byExt = new Map(map.map((m) => [String(m.ext), byProduct.get(String(m.product_id))]));
    return byExt.size ? (r) => byExt.get(String(r.cnum)) : null;
  },
  eventId: (callId) => `outbound:${WP}:${callId}`,
  number: stripPrefix,
});

async function getCp(name) {
  const [r] = await pool.query("SELECT last_id FROM integration_checkpoint WHERE name = ?", [name]);
  return r.length ? Number(r[0].last_id) : null;
}

// First run: start at the current end of cdr (no history to the client).
async function ensureCheckpoints(src) {
  let last = await getCp(src.cp);
  let floor = await getCp(src.cpFloor);
  if (last === null || floor === null) {
    const [[m]] = await src.db.query(`SELECT COALESCE(UNIX_TIMESTAMP(MAX(calldate)), UNIX_TIMESTAMP()) AS m FROM ${src.table}`);
    const start = Number(m.m);
    await pool.query("INSERT IGNORE INTO integration_checkpoint (name, last_id) VALUES (?, ?), (?, ?)", [src.cp, start, src.cpFloor, start]);
    last = await getCp(src.cp);
    floor = await getCp(src.cpFloor);
    log(`${src.id} first run: checkpoint set to ${iso(start)}, no backfill`);
  }
  return { last, floor };
}

function buildEvent(r, ep, src) {
  const callId = String(r.uniqueid);
  const eventId = src.eventId(callId);
  const raw = src.number(dialedOf(r.lastdata, r.dst));
  const started = Number(r.cd_ts);
  const dur = Number(r.duration), bill = Number(r.billsec);
  const answered = String(r.disposition).toUpperCase() === "ANSWERED";
  const name = r.cnam && String(r.cnam).trim();
  const payload = {
    event_id: eventId, type: TYPE, direction: "outbound",
    tenant: String(ep.product_id), call_id: callId,
    msisdn: toE164(raw, ep.default_country_code), msisdn_raw: raw,
    started_at: iso(started),
    answered_at: answered && bill > 0 ? iso(started + Math.max(dur - bill, 0)) : null,
    ended_at: iso(r.ended_ts),
    duration: dur, billsec: bill, disposition: r.disposition, answered,
    agent: { id: String(r.cnum || ""), ...(ep.expose_agent_name && name ? { name } : {}) },
  };
  return { productId: ep.product_id, eventId, payload: JSON.stringify(payload) };
}

export async function pass(src, lookbackSec) {
  const endpointFor = await src.resolver(await loadEndpoints());
  if (!endpointFor) return { scanned: 0, queued: 0 };
  const { last, floor } = await ensureCheckpoints(src);
  const from = Math.max(last - lookbackSec, floor);

  const [rows] = await src.db.query(
    `SELECT uniqueid, UNIX_TIMESTAMP(calldate) AS cd_ts, ${src.ended} AS ended_ts,
            duration, billsec, disposition, cnum, cnam, dst, dstchannel, lastdata
       FROM ${src.table}
      WHERE calldate >= FROM_UNIXTIME(?)
        AND dcontext = 'from-internal' AND lastapp = 'Dial' ${src.where}
      ORDER BY calldate ASC
      LIMIT ${MAX_ROWS}`, [from]);
  if (!rows.length) return { scanned: 0, queued: 0 };
  if (rows.length >= MAX_ROWS) warn(`${src.id} hit MAX_ROWS=${MAX_ROWS}; shorten lookback or raise the cap`);

  const events = [];
  for (const r of rows) {
    const ep = endpointFor(r);
    if (ep) events.push(buildEvent(r, ep, src));
  }
  const maxTs = Math.max(...rows.map((r) => Number(r.cd_ts)));

  // pre-check existing ids so the overlap doesn't burn outbox auto-increment ids every pass
  const have = new Set();
  const byProduct = new Map();
  for (const ev of events) (byProduct.get(ev.productId) ?? byProduct.set(ev.productId, []).get(ev.productId)).push(ev.eventId);
  for (const [pid, ids] of byProduct) {
    const [ex] = await pool.query("SELECT event_id FROM integration_outbox WHERE product_id = ? AND event_id IN (?)", [pid, ids]);
    for (const e of ex) have.add(`${pid}\u0000${e.event_id}`);
  }
  const fresh = events.filter((ev) => !have.has(`${ev.productId}\u0000${ev.eventId}`));

  const insertedIds = await withTx(async (c) => {
    const ids = [];
    for (const ev of fresh) {
      const [res] = await c.query(
        `INSERT IGNORE INTO integration_outbox (product_id, event_id, event_type, payload, next_attempt_at)
         VALUES (?, ?, ?, ?, NOW())`, [ev.productId, ev.eventId, TYPE, ev.payload]);
      if (res.affectedRows === 1) ids.push(res.insertId);
    }
    await c.query("UPDATE integration_checkpoint SET last_id = GREATEST(last_id, ?) WHERE name = ?", [maxTs, src.cp]);
    return ids;
  });

  try { await enqueue(insertedIds); }
  catch (e) { warn(`enqueue failed for ${insertedIds.length} events (sweeper will retry): ${e.message}`); }
  return { scanned: rows.length, queued: insertedIds.length };
}

export function startCdrPoller() {
  for (const src of SOURCES) { // separate chains: one PBX being down doesn't stall the other
    let chain = Promise.resolve();
    const run = (sec, label) => () => {
      chain = chain
        .then(async () => {
          const r = await pass(src, sec);
          if (r.queued) log(`${src.id} ${label}: scanned=${r.scanned} queued=${r.queued}`);
        })
        .catch((e) => warn(`${src.id} ${label} pass failed:`, e.message));
    };
    log(`starting ${src.id} fast=${FAST_LOOKBACK}s/${POLL_MS}ms deep=${DEEP_LOOKBACK}s/${DEEP_MS}ms`);
    setInterval(run(FAST_LOOKBACK, "fast"), POLL_MS);
    setInterval(run(DEEP_LOOKBACK, "deep"), DEEP_MS);
    run(FAST_LOOKBACK, "fast")();
  }
}