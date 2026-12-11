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
const server = new McpServer({ name: "agent-bus", version: "0.1.0" })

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
  description: "List sessions/peers known to the bus, newest activity first.",
  inputSchema: {},
}, async () => {
  // All registered peers, newest first - idle peers are marked stale, never hidden.
  const rows = await broker.listSessions()
  if (!rows.length) return text("no sessions")
  const now = Date.now()
  return text(rows.map((r) => {
    const ageMin = Math.max(0, Math.floor((now - r.seenAt) / 60000))
    const stale = ageMin >= 15 ? ` stale(${ageMin}m)` : ""
    return [r.sessionID, r.agent ? `agent=${r.agent}` : "", r.title ? `"${r.title}"` : "",
     `seen=${new Date(r.seenAt).toISOString()}`, `age=${ageMin}m${stale}`].filter(Boolean).join(" ")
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
  return text(`queued ${message.id} on ${channel} for ${where}; recipients claim it with bus_inbox${rejNote}${envMismatch}`)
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
const shutdown = async () => { await broker.close(); process.exit(0) }
process.on("SIGINT", shutdown)
process.on("SIGTERM", shutdown)
