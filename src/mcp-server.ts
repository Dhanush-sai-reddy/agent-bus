#!/usr/bin/env node
// Official-SDK MCP server over the shared Broker (stdio transport).
// Agent/framework agnostic: identity from env or explicit arg, any-string ids
// (exact-id resolve first, then agent name), sessionID optional in schemas.
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js"
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js"
import { z } from "zod"
import { createBrokerClientFromEnv } from "./broker-client.js"
import type { BusMessage } from "./types.js"

// Local SQLite broker by default; AGENT_BUS_URL+AGENT_BUS_TOKEN ⇒ remote broker server.
const broker = createBrokerClientFromEnv()
const server = new McpServer({ name: "agent_bus", version: "0.1.0" })

const envID = () => process.env.AGENT_BUS_SESSION_ID || undefined
const envAgent = () => process.env.AGENT_BUS_AGENT || undefined
const text = (t: string, isError = false) => ({
  content: [{ type: "text" as const, text: t }],
  ...(isError ? { isError: true } : {}),
})
const fail = (t: string) => text(t, true)

function identity(args: { sessionID?: string }) {
  const sessionID = args.sessionID ?? envID()
  return sessionID ? { sessionID } : null
}

const s = z.string()
const opt = z.string().optional()

server.registerTool("bus_register", {
  description: "Declare this peer on the bus (any id). sessionID optional if AGENT_BUS_SESSION_ID is set.",
  inputSchema: { sessionID: opt, agent: opt, title: opt, model: opt },
}, async (a) => {
  const id = identity(a)
  if (!id) return fail("error: sessionID required (pass it or set AGENT_BUS_SESSION_ID)")
  await broker.upsertSession({ sessionID: id.sessionID, agent: a.agent ?? envAgent() })
  return text(`registered ${id.sessionID}`)
})

server.registerTool("bus_peers", {
  description: "List sessions/peers known to the bus, newest activity first. Liveness tiers: live (heartbeat <2m), idle (<15m), stale (15-60m), dead (>=60m, display-only — peers are never hidden).",
  inputSchema: {},
}, async () => {
  // All registered peers, newest first. Liveness tiers (heartbeat-backed):
  // live <2m, idle <15m, stale <60m, dead >=60m. Dead is display-only -
  // sessions are never hidden or deleted (same rule as stale markers).
  const rows = await broker.listSessions()
  if (!rows.length) return text("no sessions")
  const now = Date.now()
  return text(rows.map((r) => {
    const ageMin = Math.max(0, Math.floor((now - r.seenAt) / 60000))
    const tier = ageMin < 2 ? " live" : ageMin < 15 ? " idle" : ageMin < 60 ? ` stale(${ageMin}m)` : ` stale(${ageMin}m) dead`
    return [r.sessionID, r.agent ? `agent=${r.agent}` : "", r.title ? `"${r.title}"` : "",
     `seen=${new Date(r.seenAt).toISOString()}`, `age=${ageMin}m${tier}`].filter(Boolean).join(" ")
  }).join("\n"))
})

server.registerTool("bus_send", {
  description: "Queue a message to a session id (any string), an agent name, or channel subscribers (omit to). model is honored only by OpenCode plugin delivery.",
  inputSchema: {
    sessionID: opt.describe("Sender session id (YOU, the caller) — NOT the recipient. Use to: for destination. Optional if AGENT_BUS_SESSION_ID env is set."),
    to: opt, channel: opt, body: s,
    kind: z.enum(["task", "result", "note", "receipt"]).optional(),
    delivery: z.enum(["steer", "queue"]).optional(),
    model: opt, replyTo: opt,
  },
}, async (a) => {
  const id = identity(a)
  if (!id) return fail("error: sessionID required (pass it or set AGENT_BUS_SESSION_ID)")
  await broker.upsertSession({ sessionID: id.sessionID, agent: envAgent() })
  const channel = a.channel ?? "default"
  let recipients: string[] = []
  let to: BusMessage["to"]
  if (a.to) {
    // Agent-agnostic routing: exact session id first, then agent name.
    const byID = await broker.resolve({ to: { sessionID: a.to }, channel })
    if (byID.length) { recipients = byID; to = { sessionID: a.to } }
    else { recipients = await broker.resolve({ to: { agent: a.to }, channel }); to = { agent: a.to } }
    if (!recipients.length) return fail(`error: unknown recipient "${a.to}"`)
  } else {
    recipients = await broker.resolve({ channel })
  }
  recipients = recipients.filter((r) => r !== id.sessionID)
  // Dead-session guard: warn (never block) when recipients haven't been seen
  // recently. A plain "queued" success hides that the message will sit unread
  // in a dead session's inbox forever. Threshold matches bus_peers staleness.
  const staleRecipients: string[] = []
  if (recipients.length) {
    const now = Date.now()
    const seen = new Map((await broker.listSessions()).map((s) => [s.sessionID, s.seenAt]))
    for (const r of recipients) {
      const at = seen.get(r)
      if (at === undefined || now - at >= 15 * 60_000) staleRecipients.push(r)
    }
  }
  const message: BusMessage = {
    id: crypto.randomUUID(), ts: Date.now(), channel,
    from: { sessionID: id.sessionID, agent: envAgent() },
    ...(to ? { to } : {}),
    kind: a.kind ?? "note", body: a.body, delivery: a.delivery ?? "queue",
    ...(a.model ? { model: a.model } : {}),
    ...(a.replyTo ? { replyTo: a.replyTo } : {}),
  }
  await broker.insertMessage(message, "mcp")
  const { created, rejected } = await broker.createDeliveries(message.id, id.sessionID, recipients)
  if (recipients.length > 0 && created.length === 0) {
    return fail(`error: sender not allowlisted for recipient (${rejected.join(", ")})`)
  }
  const where = created.length ? created.join(", ") : "nobody (no subscribers)"
  const rejNote = rejected.length ? `; rejected (not allowlisted) for ${rejected.join(", ")}` : ""
  const envMismatch = a.sessionID && envID() && a.sessionID !== envID()
    ? " (warning: sessionID arg != AGENT_BUS_SESSION_ID env — sender identity is self-declared)"
    : ""
  const staleNote = staleRecipients.length
    ? `; WARNING: ${staleRecipients.join(", ")} not seen for >=15m — may be dead; message will sit unread in their inbox until they return or the session is reaped`
    : ""
  return text(`queued ${message.id} on ${channel} for ${where}; recipients claim it with bus_inbox${rejNote}${staleNote}${envMismatch}`)
})

server.registerTool("bus_inbox", {
  description: "List and claim queued messages for a session. sessionID optional if env identity is set.",
  inputSchema: { sessionID: opt },
}, async (a) => {
  const id = identity(a)
  if (!id) return fail("error: sessionID required (pass it or set AGENT_BUS_SESSION_ID)")
  await broker.upsertSession({ sessionID: id.sessionID, agent: envAgent() })
  const pending = await broker.claimDeliveries(id.sessionID)
  if (!pending.length) return text("inbox empty")
  return text(pending.map((m) => `${m.id} [${m.kind}] from ${m.from.sessionID}: ${m.body}`).join("\n"))
})

server.registerTool("bus_wait", {
  description: "Long-poll for the next pending message for your session (peek only - does not claim; use bus_inbox to claim). Returns early when a message lands, or a timeout result. Bounded server-side wait (default 30s, max 120s) so no client timeout is hit.",
  inputSchema: {
    sessionID: opt.describe("Your session id. Optional if AGENT_BUS_SESSION_ID env is set."),
    timeoutMs: z.number().int().min(0).max(120000).optional(),
  },
}, async (a) => {
  const id = identity(a)
  if (!id) return fail("error: sessionID required (pass it or set AGENT_BUS_SESSION_ID)")
  const timeoutMs = Math.min(a.timeoutMs ?? 30000, 120000)
  const deadline = Date.now() + timeoutMs
  for (;;) {
    const pending = await broker.pendingDeliveries(id.sessionID)
    if (pending.length) {
      const m = pending[0]
      return text(`message ${m.id} [${m.kind}] from ${m.from.sessionID}: ${m.body}`)
    }
    if (Date.now() >= deadline) return text(`timeout: no new messages for ${id.sessionID} after ${timeoutMs}ms`)
    await new Promise((r) => setTimeout(r, Math.min(250, Math.max(10, deadline - Date.now()))))
  }
})

server.registerTool("bus_claim", {
  description: "Atomically claim a task (created by a bus_send with kind=task). Exactly one owner wins; losers get an error naming the current owner. A task whose owner's 15m lease has expired is reclaimable by anyone (dead-owner recovery); coordinator steal remains for live-task transfers.",
  inputSchema: { taskID: s, sessionID: opt.describe("Owner session id (you). Optional if AGENT_BUS_SESSION_ID env is set.") },
}, async (a) => {
  const id = identity(a)
  if (!id) return fail("error: sessionID required (pass it or set AGENT_BUS_SESSION_ID)")
  const r = await broker.claimTask(a.taskID, id.sessionID)
  return r.ok ? text(`claimed ${a.taskID} (owner ${id.sessionID}, lease 900s)`) : fail(`error: ${r.error}`)
})

server.registerTool("bus_complete", {
  description: "Complete a claimed task you own, with a bounded result.",
  inputSchema: { taskID: s, result: s, sessionID: opt.describe("Owner session id (you). Optional if AGENT_BUS_SESSION_ID env is set.") },
}, async (a) => {
  const id = identity(a)
  if (!id) return fail("error: sessionID required (pass it or set AGENT_BUS_SESSION_ID)")
  const r = await broker.completeTask(a.taskID, id.sessionID, a.result)
  return r.ok ? text(`completed ${a.taskID}`) : fail(`error: ${r.error}`)
})

server.registerTool("bus_fail", {
  description: "Fail a claimed task you own (no result recorded).",
  inputSchema: { taskID: s, sessionID: opt.describe("Owner session id (you). Optional if AGENT_BUS_SESSION_ID env is set.") },
}, async (a) => {
  const id = identity(a)
  if (!id) return fail("error: sessionID required (pass it or set AGENT_BUS_SESSION_ID)")
  const r = await broker.failTask(a.taskID, id.sessionID)
  return r.ok ? text(`failed ${a.taskID}`) : fail(`error: ${r.error}`)
})

server.registerTool("bus_steal", {
  description: "Coordinator-only: transfer a task to another owner (deadlock/stale recovery). Caller identity must be the configured coordinator.",
  inputSchema: { taskID: s, to: s, sessionID: opt.describe("Coordinator session id (you). Optional if AGENT_BUS_SESSION_ID env is set.") },
}, async (a) => {
  const id = identity(a)
  if (!id) return fail("error: sessionID required (pass it or set AGENT_BUS_SESSION_ID)")
  const r = await broker.stealTask(a.taskID, id.sessionID, a.to)
  return r.ok ? text(`stole ${a.taskID} -> ${a.to} (coordinator ${id.sessionID})`) : fail(`error: ${r.error}`)
})

server.registerTool("bus_tasks", {
  description: "List tasks with owner/state/lease (filter by state). Coordinator and owners use this to see collisions before work starts.",
  inputSchema: { state: opt.describe("Filter by state: unclaimed|accepted|completed|failed"), ownerID: opt },
}, async (a) => {
  const tasks = await broker.listTasks({ state: a.state ?? undefined, ownerID: a.ownerID ?? undefined })
  if (!tasks.length) return text("no tasks")
  const now = Date.now()
  return text(tasks.map((t) => {
    const lease = t.leaseExpiresAt ? (t.leaseExpiresAt > now ? ` lease ${Math.round((t.leaseExpiresAt - now) / 60000)}m` : " lease-expired") : ""
    return `task=${t.taskID} state=${t.state} owner=${t.ownerID ?? "-"} channel=${t.channel}${lease} updated=${new Date(t.updatedAt).toISOString()} goal=${JSON.stringify(t.goal)}`
  }).join("\n"))
})

for (const [name, mode] of [["bus_subscribe", true], ["bus_unsubscribe", false]] as const) {
  server.registerTool(name, {
    description: `${mode ? "Subscribe" : "Unsubscribe"} a session to a channel.`,
    inputSchema: { sessionID: opt, channel: s },
  }, async (a) => {
    const id = identity(a)
    if (!id) return fail("error: sessionID required (pass it or set AGENT_BUS_SESSION_ID)")
    await broker.upsertSession({ sessionID: id.sessionID, agent: envAgent() })
    await broker.upsertSubscription(a.channel, id.sessionID, mode)
    return text(`${mode ? "subscribed" : "unsubscribed"} ${id.sessionID} ${mode ? "to" : "from"} ${a.channel}`)
  })
}

await server.connect(new StdioServerTransport())
// Liveness heartbeat: this process exists exactly while an MCP client holds
// the stdio connection open, so a periodic self-upsert is a true "session
// alive" probe — no broker polling, no extra daemon. The heartbeat stops
// automatically when the client disconnects and the process goes away.
const hbID = envID()
if (hbID) {
  const hb = setInterval(() => {
    void broker.upsertSession({ sessionID: hbID, agent: envAgent() }).catch(() => { /* next tick retries */ })
  }, 60_000)
  hb.unref?.()
}
const shutdown = async () => { await broker.close(); process.exit(0) }
process.on("SIGINT", shutdown)
process.on("SIGTERM", shutdown)
