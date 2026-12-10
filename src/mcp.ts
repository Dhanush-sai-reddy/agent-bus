import { Broker, type BrokerSession } from "./broker.js"
import type { BusMessage } from "./types.js"

/**
 * Minimal MCP (JSON-RPC 2.0 over stdio) surface for the agent bus.
 *
 * Unlike the OpenCode plugin, an MCP server receives no session identity
 * from its host, so every call declares `sessionID` explicitly. Messages
 * sent here are queued in the broker (`source=mcp`); OpenCode sessions
 * pull them into their inbox via the plugin's `bus_inbox`.
 */

export interface ToolDef {
  name: string
  description: string
  inputSchema: Record<string, unknown>
}

const str = (description: string) => ({ type: "string", description })

export const TOOLS: ToolDef[] = [
  {
    name: "bus_register",
    description: "Declare this peer on the agent bus so others can address it.",
    inputSchema: {
      type: "object",
      properties: {
        sessionID: str("Your session id, e.g. ses_... or any stable peer id"),
        agent: str("Agent name"),
        title: str("Human-readable title"),
        model: str("Current model, provider/model"),
      },
      required: ["sessionID"],
      additionalProperties: false,
    },
  },
  {
    name: "bus_peers",
    description: "List sessions/peers known to the bus, newest activity first.",
    inputSchema: { type: "object", properties: {}, additionalProperties: false },
  },
  {
    name: "bus_send",
    description:
      "Queue a message for a session id, an agent name, or (without `to`) a channel's subscribers. Recipients claim it with bus_inbox; this does not prompt them.",
    inputSchema: {
      type: "object",
      properties: {
        sessionID: str("Sender session id"),
        to: str("Recipient session id (ses_...) or agent name; omit for channel subscribers"),
        channel: str("Channel name (default: default)"),
        body: str("Message body"),
        kind: { type: "string", enum: ["task", "result", "note", "receipt"] },
        delivery: { type: "string", enum: ["steer", "queue"] },
        model: str('Ask the recipient to switch model first, as "provider/model-id"'),
        replyTo: str("Message id this replies to"),
      },
      required: ["sessionID", "body"],
      additionalProperties: false,
    },
  },
  {
    name: "bus_inbox",
    description: "List and claim queued messages for a session.",
    inputSchema: {
      type: "object",
      properties: { sessionID: str("Your session id") },
      required: ["sessionID"],
      additionalProperties: false,
    },
  },
  {
    name: "bus_subscribe",
    description: "Subscribe a session to a channel.",
    inputSchema: {
      type: "object",
      properties: { sessionID: str("Session id"), channel: str("Channel name") },
      required: ["sessionID", "channel"],
      additionalProperties: false,
    },
  },
  {
    name: "bus_unsubscribe",
    description: "Remove a session's channel subscription.",
    inputSchema: {
      type: "object",
      properties: { sessionID: str("Session id"), channel: str("Channel name") },
      required: ["sessionID", "channel"],
      additionalProperties: false,
    },
  },
]

interface RpcRequest {
  jsonrpc?: string
  id?: string | number | null
  method: string
  params?: any
}

const ok = (id: unknown, result: unknown) => ({ jsonrpc: "2.0", id, result })

const toolText = (text: string, isError = false) => ({
  content: [{ type: "text", text }],
  ...(isError ? { isError: true } : {}),
})

const fail = (text: string) => toolText(text, true)

function sessionLine(s: BrokerSession): string {
  const parts = [s.sessionID]
  if (s.agent) parts.push(`agent=${s.agent}`)
  if (s.title) parts.push(`"${s.title}"`)
  if (s.model) parts.push(`model=${s.model}`)
  parts.push(`seen=${new Date(s.seenAt).toISOString()}`)
  return parts.join(" ")
}

function callTool(broker: Broker, name: string, args: Record<string, any>): unknown {
  // Zero-setup default: AGENT_BUS_SESSION_ID supplies the caller's identity
  // when the host/MCP client does not pass one per call.
  if (!args.sessionID && process.env.AGENT_BUS_SESSION_ID) {
    args = { ...args, sessionID: process.env.AGENT_BUS_SESSION_ID }
  }
  switch (name) {
    case "bus_register": {
      if (typeof args.sessionID !== "string" || !args.sessionID) return fail("error: sessionID is required")
      broker.upsertSession({
        sessionID: args.sessionID,
        agent: typeof args.agent === "string" ? args.agent : undefined,
        title: typeof args.title === "string" ? args.title : undefined,
        model: typeof args.model === "string" ? args.model : undefined,
      })
      return toolText(`registered ${args.sessionID}`)
    }
    case "bus_peers": {
      const sessions = broker.listActiveSessions()
      return toolText(sessions.length === 0 ? "no sessions" : sessions.map(sessionLine).join("\n"))
    }
    case "bus_send": {
      if (typeof args.sessionID !== "string" || !args.sessionID) return fail("error: sessionID is required")
      if (typeof args.body !== "string" || !args.body) return fail("error: body is required")
      broker.upsertSession({ sessionID: args.sessionID })
      const channel = typeof args.channel === "string" && args.channel ? args.channel : "default"
      const to: BusMessage["to"] =
        typeof args.to === "string" && args.to
          ? args.to.startsWith("ses_")
            ? { sessionID: args.to }
            : { agent: args.to }
          : undefined
      const recipients = broker
        .resolve({ to, channel })
        .filter((id) => id !== args.sessionID)
      if (to && recipients.length === 0) {
        return fail(`error: unknown recipient "${args.to}"`)
      }
      const message: BusMessage = {
        id: crypto.randomUUID(),
        ts: Date.now(),
        channel,
        from: { sessionID: args.sessionID },
        ...(to ? { to } : {}),
        kind: args.kind ?? "note",
        body: args.body,
        delivery: args.delivery ?? "queue",
        ...(typeof args.model === "string" && args.model ? { model: args.model } : {}),
        ...(typeof args.replyTo === "string" && args.replyTo ? { replyTo: args.replyTo } : {}),
      }
      broker.insertMessage(message, "mcp")
      broker.createDeliveries(message.id, recipients)
      const where = recipients.length > 0 ? recipients.join(", ") : "nobody (no subscribers)"
      return toolText(
        `queued ${message.id} on ${channel} for ${where}; recipients claim it with bus_inbox`,
      )
    }
    case "bus_inbox": {
      if (typeof args.sessionID !== "string" || !args.sessionID) return fail("error: sessionID is required")
      broker.upsertSession({ sessionID: args.sessionID })
      const pending = broker.pendingDeliveries(args.sessionID)
      if (pending.length === 0) return toolText("inbox empty")
      broker.markDeliveries(
        pending.map((m) => m.id),
        args.sessionID,
      )
      return toolText(
        pending.map((m) => `${m.id} [${m.kind}] from ${m.from.sessionID}: ${m.body}`).join("\n"),
      )
    }
    case "bus_subscribe":
    case "bus_unsubscribe": {
      if (typeof args.sessionID !== "string" || !args.sessionID) return fail("error: sessionID is required")
      if (typeof args.channel !== "string" || !args.channel) return fail("error: channel is required")
      const active = name === "bus_subscribe"
      broker.upsertSession({ sessionID: args.sessionID })
      broker.upsertSubscription(args.channel, args.sessionID, active)
      return toolText(`${active ? "subscribed" : "unsubscribed"} ${args.sessionID} ${active ? "to" : "from"} ${args.channel}`)
    }
    default:
      return fail(`error: unknown tool "${name}"`)
  }
}

export function handleRpc(broker: Broker, req: RpcRequest): unknown {
  const hasID = req.id !== undefined && req.id !== null
  const id = req.id ?? null

  if (req.method.startsWith("notifications/")) return null

  switch (req.method) {
    case "initialize":
      return ok(id, {
        protocolVersion: req.params?.protocolVersion ?? "2024-11-05",
        capabilities: { tools: {} },
        serverInfo: { name: "agent-bus", version: "0.1.0" },
      })
    case "ping":
      return ok(id, {})
    case "tools/list":
      return ok(id, { tools: TOOLS })
    case "tools/call": {
      const result = callTool(broker, req.params?.name ?? "", req.params?.arguments ?? {})
      return hasID ? ok(id, result) : null
    }
    default:
      return hasID
        ? { jsonrpc: "2.0", id, error: { code: -32601, message: `method not found: ${req.method}` } }
        : null
  }
}
