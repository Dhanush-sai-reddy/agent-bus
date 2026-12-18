import { mkdtempSync } from "node:fs"
import { tmpdir } from "node:os"
import { dirname, join } from "node:path"
import { fileURLToPath } from "node:url"
import { Client } from "@modelcontextprotocol/sdk/client/index.js"
import { StdioClientTransport } from "@modelcontextprotocol/sdk/client/stdio.js"
import { describe, expect, it } from "vitest"

const here = dirname(fileURLToPath(import.meta.url))
const tsx = join(here, "..", "node_modules", ".bin", "tsx")
const serverEntry = join(here, "..", "src", "mcp-server.ts")

describe("official MCP SDK client against agent-bus server", () => {
  it("connects, lists tools, and round-trips messages over stdio", async () => {
    const dbPath = join(mkdtempSync(join(tmpdir(), "agent-bus-mcp-")), "broker.db")
    const transport = new StdioClientTransport({
      command: tsx,
      args: [serverEntry],
      env: { ...process.env, AGENT_BUS_DB: dbPath },
      stderr: "ignore",
    })
    const client = new Client({ name: "redcheck", version: "0.0.1" })
    await client.connect(transport)

    const tools = await client.listTools()
    expect(tools.tools.map((t) => t.name)).toEqual([
      "bus_register",
      "bus_peers",
      "bus_send",
      "bus_inbox",
      "bus_wait",
      "bus_claim",
      "bus_complete",
      "bus_fail",
      "bus_steal",
      "bus_tasks",
      "bus_subscribe",
      "bus_unsubscribe",
    ])

    const textOf = (r: any) => (r.content as any[]).map((c) => c.text ?? "").join("\n")
    expect(textOf(await client.callTool({ name: "bus_register", arguments: { sessionID: "ses_a" } }))).toContain("ses_a")
    await client.callTool({ name: "bus_register", arguments: { sessionID: "ses_b" } })
    const sent = await client.callTool({
      name: "bus_send",
      arguments: { sessionID: "ses_a", to: "ses_b", body: "sdk hello" },
    })
    expect(textOf(sent)).toContain("queued")
    expect(textOf(await client.callTool({ name: "bus_inbox", arguments: { sessionID: "ses_b" } }))).toContain("sdk hello")
    expect(textOf(await client.callTool({ name: "bus_inbox", arguments: { sessionID: "ses_b" } }))).toBe("inbox empty")
    await client.close()
  }, 30_000)

  it("peers lists stale sessions (never hides) and send warns on env mismatch", async () => {
    const dbPath = join(mkdtempSync(join(tmpdir(), "agent-bus-mcp-")), "broker.db")
    const { Broker } = await import("../src/broker.js")
    const seed = new Broker(dbPath)
    seed.upsertSession({ sessionID: "old-peer", agent: "hermes" }, Date.now() - 2 * 3_600_000)
    seed.close()
    const transport = new StdioClientTransport({
      command: tsx, args: [serverEntry],
      env: { ...process.env, AGENT_BUS_DB: dbPath, AGENT_BUS_SESSION_ID: "ses_env" },
      stderr: "ignore",
    })
    const client = new Client({ name: "peers-check", version: "0.0.1" })
    await client.connect(transport)
    const textOf = (r: any) => (r.content as any[]).map((c) => c.text ?? "").join("\n")
    const peers = textOf(await client.callTool({ name: "bus_peers", arguments: {} }))
    expect(peers).toContain("old-peer")
    expect(peers).toContain("stale(")
    await client.callTool({ name: "bus_register", arguments: { sessionID: "ses_b" } })
    const sent = await client.callTool({
      name: "bus_send",
      arguments: { sessionID: "someone-else", to: "ses_b", body: "mismatch check" },
    })
    expect(textOf(sent)).toContain("warning: sessionID arg != AGENT_BUS_SESSION_ID env")
    const sentOk = await client.callTool({
      name: "bus_send",
      arguments: { sessionID: "ses_env", to: "ses_b", body: "matching check" },
    })
    expect(textOf(sentOk)).not.toContain("warning:")
    await client.close()
  }, 30_000)

  it("bus_wait long-polls until a message lands (peek only); timeout is clean", async () => {
    const dbPath = join(mkdtempSync(join(tmpdir(), "agent-bus-mcp-")), "broker.db")
    const transport = new StdioClientTransport({
      command: tsx, args: [serverEntry],
      env: { ...process.env, AGENT_BUS_DB: dbPath, AGENT_BUS_SESSION_ID: "ses_waiter" },
      stderr: "ignore",
    })
    const client = new Client({ name: "wait-check", version: "0.0.1" })
    await client.connect(transport)
    const textOf = (r: any) => (r.content as any[]).map((c) => c.text ?? "").join("\n")
    // timeout path (no pending)
    const t0 = Date.now()
    const to = textOf(await client.callTool({ name: "bus_wait", arguments: { timeoutMs: 400 } }))
    expect(to).toContain("timeout:")
    expect(Date.now() - t0).toBeGreaterThanOrEqual(350)
    // send to self from another identity, then wait returns it without claiming
    await client.callTool({ name: "bus_register", arguments: { sessionID: "ses_sender" } })
    await client.callTool({ name: "bus_register", arguments: { sessionID: "ses_waiter" } })
    await client.callTool({ name: "bus_send", arguments: { sessionID: "ses_sender", to: "ses_waiter", body: "wait hello" } })
    const got = textOf(await client.callTool({ name: "bus_wait", arguments: { timeoutMs: 5000 } }))
    expect(got).toContain("wait hello")
    // peek-only: still pending for bus_inbox claim
    expect(textOf(await client.callTool({ name: "bus_inbox", arguments: {} }))).toContain("wait hello")
    await client.close()
  }, 30_000)
})
