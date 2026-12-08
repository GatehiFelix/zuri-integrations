import { pool } from "../db.js";
import { config } from "../config.js";
import { enqueue } from "../queue.js";
import { buildInboundEvent } from "../lib/events.js";
import { WP } from "../lib/sources.js";

const TYPES = { queuecallerjoin: "call.inbound", agentcalled: "agent.ringing", agentconnect: "call.answered" };

async function endpointFor(queue) {
  const [r] = await pool.query(
    `SELECT e.product_id, e.default_country_code, e.event_types, e.expose_agent_name
       FROM integration_queue_map m JOIN integration_endpoints e ON e.product_id = m.product_id
      WHERE m.server_id = ? AND m.queue = ? AND e.enabled = 1`, [WP, queue]);
  return r[0] ?? null;
}

async function handle(raw) {
  const e = Object.fromEntries(Object.entries(raw).map(([k, v]) => [k.toLowerCase(), v]));
  const type = TYPES[String(e.event).toLowerCase()];
  if (!type || !e.linkedid) return;
  const ep = await endpointFor(String(e.queue));
  if (!ep || !ep.event_types.split(",").map((s) => s.trim()).includes(type)) return;

  const now = new Date();
  const msisdn = e.calleridnum && e.calleridnum !== "<unknown>" ? e.calleridnum : null;
  // same E.164 / started_at logic as the main PBX
  const base = buildInboundEvent({
    queue_id: ep.product_id, event_time: e.linkedid, trx_id: Math.floor(now / 1000),
    created: now, msisdn, event_name: "ENTERQUEUE",
  }, ep, config);
  if (!base) return;
  const b = typeof base.payload === "string" ? JSON.parse(base.payload) : base.payload;

  const iface = String(e.interface || "");
  const agent = {
    id: iface.match(/\d+/)?.[0] ?? iface,
    ...(ep.expose_agent_name && e.membername ? { name: e.membername } : {}),
  };
  const prefix = { "call.inbound": "inbound", "agent.ringing": "ringing", "call.answered": "answered" }[type];
  // one ringing event per ring attempt
  const suffix = type === "agent.ringing" ? `:${e.destuniqueid ?? agent.id}` : "";
  const eventId = `${prefix}:${WP}:${e.linkedid}${suffix}`;

  const payload = { ...b, event_id: eventId, type };
  if (type === "agent.ringing") Object.assign(payload, { ringing_at: now.toISOString(), agent });
  if (type === "call.answered")
    Object.assign(payload, { answered_at: now.toISOString(), wait_secs: e.holdtime == null ? null : Number(e.holdtime), agent });

  const [res] = await pool.query(
    `INSERT IGNORE INTO integration_outbox (product_id, event_id, event_type, payload, next_attempt_at)
     VALUES (?, ?, ?, ?, NOW())`, [ep.product_id, eventId, type, JSON.stringify(payload)]);
  if (res.affectedRows === 1) await enqueue([res.insertId]);
}

export function handleCallEvent(sourceId, event) {
  if (sourceId !== WP) return;
  handle(event).catch((err) => console.error("[callEvents]", err.message));
}