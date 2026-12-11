import { mkdtempSync } from "node:fs"
import { tmpdir } from "node:os"
import { dirname, join } from "node:path"
import { fileURLToPath } from "node:url"
import type { Server } from "node:http"
import { Client } from "@modelcontextprotocol/sdk/client/index.js"
import { StdioClientTransport } from "@modelcontextprotocol/sdk/client/stdio.js"
import { afterEach, describe, expect, it } from "vitest"
import { Broker } from "../src/broker.js"
import { createBrokerServer } from "../src/broker-server.js"
import { RemoteBrokerClient } from "../src/broker-client.js"

const here = dirname(fileURLToPath(import.meta.url))
const tsx = join(here, "..", "node_modules", ".bin", "tsx")
const mcpEntry = join(here, "..", "src", "mcp-server.ts")

let server: Server | undefined
let broker: Broker

async function startServer(token = "tok1"): Promise<string> {
  broker = new Broker(":memory:")
  server = createBrokerServer(broker, { token })
  await new Promise<void>((r) => server!.listen(0, "127.0.0.1", r))
  const addr = server.address() as { port: number }
  return `http://127.0.0.1:${addr.port}`
}

afterEach(async () => {
  await new Promise<void>((r) => (server ? server.close(() => r()) : r()))
  broker?.close()
})

describe("cross-machine broker (remote RPC)", () => {
  it("RemoteBrokerClient round-trips register/send/claim over HTTP", async () => {
    const url = await startServer()
    const remote = new RemoteBrokerClient(url, "tok1")
    await remote.upsertSession({ sessionID: "codex-main", agent: "codex" })
    await remote.upsertSession({ sessionID: "claude-main", agent: "claude-code" })
    expect((await remote.listActiveSessions()).map((s) => s.sessionID)).toContain("codex-main")

    const recipients = await remote.resolve({ to: { sessionID: "claude-main" }, channel: "default" })
    expect(recipients).toEqual(["claude-main"])
    const msg = {
      id: crypto.randomUUID(), ts: Date.now(), channel: "default",
      from: { sessionID: "codex-main" }, to: { sessionID: "claude-main" } as const,
      kind: "task" as const, body: "over the wire", delivery: "queue" as const,
    }
    await remote.insertMessage(msg, "mcp")
    await remote.createDeliveries(msg.id, recipients)
    const claimed = await remote.claimDeliveries("claude-main")
    expect(claimed.map((m) => m.body)).toEqual(["over the wire"])
    expect(await remote.claimDeliveries("claude-main")).toEqual([])
  })

  it("rejects missing/wrong token with 401", async () => {
    const url = await startServer()
    const bad = new RemoteBrokerClient(url, "wrong")
    await expect(bad.listActiveSessions()).rejects.toThrow(/401/)
    const health = await fetch(`${url}/health`)
    expect(health.status).toBe(200)
  })

  it("official MCP SDK client talks to mcp-server in remote mode (AGENT_BUS_URL)", async () => {
    const url = await startServer()
    // Seed a recipient through the same server-side broker.
    const seed = new RemoteBrokerClient(url, "tok1")
    await seed.upsertSession({ sessionID: "claude-main", agent: "claude-code" })

    const transport = new StdioClientTransport({
      command: tsx, args: [mcpEntry],
      env: { ...process.env, AGENT_BUS_URL: url, AGENT_BUS_TOKEN: "tok1", AGENT_BUS_SESSION_ID: "codex-main", AGENT_BUS_AGENT: "codex" },
      stderr: "ignore",
    })
    const client = new Client({ name: "remote-mcp-check", version: "0.0.1" })
    await client.connect(transport)
    const textOf = (r: any) => (r.content as any[]).map((c) => c.text ?? "").join("\n")
    const sent = await client.callTool({ name: "bus_send", arguments: { to: "claude-main", body: "cross-machine hello" } })
    expect(textOf(sent)).toContain("queued")
    expect(textOf(await client.callTool({ name: "bus_peers", arguments: {} }))).toContain("claude-main")
    await client.close()

    const claimed = await seed.claimDeliveries("claude-main")
    expect(claimed.map((m) => m.body)).toEqual(["cross-machine hello"])
  }, 30_000)

  it("peek/mark parity over RPC (wake-poller seam) + wrong-token rejected", async () => {
    const url = await startServer()
    const remote = new RemoteBrokerClient(url, "tok1")
    await remote.upsertSession({ sessionID: "codex-main", agent: "codex" })
    await remote.upsertSession({ sessionID: "ses_a" })
    const msg = {
      id: crypto.randomUUID(), ts: Date.now(), channel: "default",
      from: { sessionID: "ses_a" }, to: { sessionID: "codex-main" } as const,
      kind: "task" as const, body: "peek me", delivery: "queue" as const,
    }
    await remote.insertMessage(msg, "mcp")
    await remote.createDeliveries(msg.id, ["codex-main"])
    // peek does not claim
    expect((await remote.pendingDeliveries("codex-main")).map((m) => m.body)).toEqual(["peek me"])
    expect((await remote.pendingDeliveries("codex-main")).map((m) => m.body)).toEqual(["peek me"])
    await remote.markDeliveries([msg.id], "codex-main")
    expect(await remote.pendingDeliveries("codex-main")).toEqual([])

    const bad = new RemoteBrokerClient(url, "wrong")
    await expect(bad.pendingDeliveries("codex-main")).rejects.toThrow(/401/)
    await expect(bad.markDeliveries([msg.id], "codex-main")).rejects.toThrow(/401/)
  })

  it("trust allowlist parity over RPC (set/get, rejection, wrong-token)", async () => {
    const url = await startServer()
    const remote = new RemoteBrokerClient(url, "tok1")
    await remote.upsertSession({ sessionID: "victim" })
    await remote.upsertSession({ sessionID: "friend" })
    await remote.setAllowlist("victim", ["friend"])
    expect(await remote.getAllowlist("victim")).toEqual(["friend"])
    expect(await remote.getAllowlist("friend")).toBeNull()

    const m = {
      id: crypto.randomUUID(), ts: Date.now(), channel: "default",
      from: { sessionID: "stranger" }, kind: "task" as const, body: "hi", delivery: "queue" as const,
    }
    await remote.insertMessage(m, "mcp")
    const r = await remote.createDeliveries(m.id, ["victim"], "stranger")
    expect(r.created).toEqual([])
    expect(r.rejected).toEqual([{ recipient: "victim", sender: "stranger" }])
    expect(await remote.rejectionCounts()).toEqual({ victim: 1 })

    const bad = new RemoteBrokerClient(url, "wrong")
    await expect(bad.setAllowlist("victim", ["x"])).rejects.toThrow(/401/)
    await expect(bad.getAllowlist("victim")).rejects.toThrow(/401/)
  })
})
