#!/usr/bin/env node
// Cross-machine broker server: owns a Broker (SQLite file on this host) and
// serves it over authenticated HTTP JSON-RPC. Remote MCP servers on other
// machines/clients connect via AGENT_BUS_URL + AGENT_BUS_TOKEN.
// Entrypoint: `npm run broker` (tsx src/broker-server.ts)
import { createServer, type Server } from "node:http"
import { Broker, resolveBrokerPath } from "./broker.js"

const METHODS = [
  "upsertSession", "listActiveSessions", "resolve", "insertMessage",
  "createDeliveries", "claimDeliveries", "upsertSubscription",
  "pendingDeliveries", "markDeliveries",
  "getAllowlist", "setAllowlist", "rejectionCounts", "listSessions",
  "getSteeringPolicy", "setSteeringPolicy", "resolveDeliveryMode",
  "subscribers", "history", "recordRejection", "listSessionMessages",
  "claimTask", "completeTask", "failTask", "stealTask", "listTasks",
  "getCoordinator", "setCoordinator", "createPeerToken", "revokePeerToken",
] as const

const ADMIN_METHODS = new Set(["createPeerToken", "revokePeerToken", "setAllowlist", "setSteeringPolicy", "setCoordinator"])

export function createBrokerServer(broker: Broker, opts: { token: string }): Server {
  return createServer(async (req, res) => {
    const url = new URL(req.url ?? "/", "http://127.0.0.1")
    if (req.method === "GET" && url.pathname === "/health") {
      res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify({ ok: true }))
      return
    }
    if (req.method !== "POST" || url.pathname !== "/rpc") {
      res.writeHead(404).end("not found"); return
    }
    let raw = ""
    for await (const chunk of req) raw += chunk
    try {
      const { method, args } = JSON.parse(raw) as { method: string; args: unknown[] }
      // Auth: shared token = admin/full (pair mode). Per-peer token =
      // scoped access (non-admin methods only). Neither = 401.
      const sharedOk = (req.headers["x-agent-bus-token"] ?? "") === opts.token && opts.token !== ""
      const peerHeader = req.headers["x-agent-bus-peer-token"]
      const peerID = typeof peerHeader === "string" ? broker.resolvePeerToken(peerHeader) : null
      if (!sharedOk && !peerID) {
        res.writeHead(401, { "content-type": "application/json" }).end(JSON.stringify({ error: "unauthorized" }))
        return
      }
      if (!sharedOk && ADMIN_METHODS.has(method)) {
        res.writeHead(403, { "content-type": "application/json" }).end(JSON.stringify({ error: "admin token required" }))
        return
      }
      if (!(METHODS as readonly string[]).includes(method)) throw new Error(`unknown method ${method}`)
      const fn = (broker as any)[method].bind(broker)
      const result = fn(...(args ?? []))
      res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify({ result }))
    } catch (e) {
      res.writeHead(200, { "content-type": "application/json" })
        .end(JSON.stringify({ error: e instanceof Error ? e.message : String(e) }))
    }
  })
}

export function listenBrokerServer(broker: Broker, opts: { token: string; port?: number; host?: string }): Promise<Server> {
  const server = createBrokerServer(broker, opts)
  const port = opts.port ?? Number(process.env.AGENT_BUS_BROKER_PORT || 8790)
  const host = opts.host ?? process.env.AGENT_BUS_BROKER_HOST ?? "0.0.0.0"
  return new Promise((resolve) => server.listen(port, host, () => resolve(server)))
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const token = process.env.AGENT_BUS_TOKEN
  if (!token) {
    console.error("AGENT_BUS_TOKEN is required to run the cross-machine broker server")
    process.exit(2)
  }
  const broker = new Broker(resolveBrokerPath())
  const port = Number(process.env.AGENT_BUS_BROKER_PORT || 8790)
  const host = process.env.AGENT_BUS_BROKER_HOST || "0.0.0.0"
  await listenBrokerServer(broker, { token, port, host })
  console.log(`agent-bus broker on http://${host}:${port} (/rpc, token auth)`)
  const shutdown = () => { broker.close(); process.exit(0) }
  process.on("SIGINT", shutdown)
  process.on("SIGTERM", shutdown)
}
