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

describe("official SDK McpServer against agent-bus broker", () => {
  it("connects, lists tools, round-trips bus_register/send/inbox", async () => {
    const dbPath = join(mkdtempSync(join(tmpdir(), "agent-bus-sdkproto-")), "broker.db")
    const transport = new StdioClientTransport({
      command: tsx,
      args: [serverEntry],
      env: { ...process.env, AGENT_BUS_DB: dbPath },
      stderr: "ignore",
    })
    const client = new Client({ name: "sdkproto-check", version: "0.0.1" })
    await client.connect(transport)

    const tools = await client.listTools()
    expect(tools.tools.map((t) => t.name).sort()).toEqual([
      "bus_claim", "bus_complete", "bus_fail", "bus_inbox", "bus_peers", "bus_register",
      "bus_send", "bus_steal", "bus_subscribe", "bus_tasks", "bus_unsubscribe", "bus_wait",
    ])

    const textOf = (r: any) => (r.content as any[]).map((c) => c.text ?? "").join("\n")
    expect(textOf(await client.callTool({ name: "bus_register", arguments: { sessionID: "ses_a" } }))).toContain("ses_a")
    await client.callTool({ name: "bus_register", arguments: { sessionID: "ses_b" } })
    const sent = await client.callTool({
      name: "bus_send",
      arguments: { sessionID: "ses_a", to: "ses_b", body: "sdk proto hello" },
    })
    expect(textOf(sent)).toContain("queued")
    expect(textOf(await client.callTool({ name: "bus_inbox", arguments: { sessionID: "ses_b" } }))).toContain("sdk proto hello")
    expect(textOf(await client.callTool({ name: "bus_inbox", arguments: { sessionID: "ses_b" } }))).toBe("inbox empty")
    await client.close()
  }, 30_000)

  async function connect(dbPath: string, env: Record<string, string> = {}) {
    const transport = new StdioClientTransport({
      command: tsx, args: [serverEntry],
      env: { ...process.env, AGENT_BUS_DB: dbPath, ...env },
      stderr: "ignore",
    })
    const client = new Client({ name: "sdkproto-check", version: "0.0.1" })
    await client.connect(transport)
    return client
  }
  const textOf = (r: any) => (r.content as any[]).map((c) => c.text ?? "").join("\n")

  it("identity-less calls work via AGENT_BUS_SESSION_ID env (native-client shape)", async () => {
    const dbPath = join(mkdtempSync(join(tmpdir(), "agent-bus-sdkproto-")), "broker.db")
    const sender = await connect(dbPath, { AGENT_BUS_SESSION_ID: "ses_env", AGENT_BUS_AGENT: "codex" })
    await sender.callTool({ name: "bus_register", arguments: { sessionID: "ses_b" } })
    const sent = await sender.callTool({ name: "bus_send", arguments: { to: "ses_b", body: "env hello" } })
    expect(textOf(sent)).toContain("queued")
    await sender.close()

    const receiver = await connect(dbPath, { AGENT_BUS_SESSION_ID: "ses_b" })
    expect(textOf(await receiver.callTool({ name: "bus_inbox", arguments: {} }))).toContain("env hello")
    expect(textOf(await receiver.callTool({ name: "bus_inbox", arguments: {} }))).toBe("inbox empty")
    await receiver.close()
  }, 30_000)

  it("agent-agnostic ids: generic ids, agent-name addressing, channels", async () => {
    const dbPath = join(mkdtempSync(join(tmpdir(), "agent-bus-sdkproto-")), "broker.db")
    const c = await connect(dbPath)
    await c.callTool({ name: "bus_register", arguments: { sessionID: "codex-main", agent: "codex" } })
    await c.callTool({ name: "bus_register", arguments: { sessionID: "claude-main", agent: "claude-code" } })

    // direct generic id (no ses_ prefix)
    await c.callTool({ name: "bus_send", arguments: { sessionID: "codex-main", to: "claude-main", body: "direct generic" } })
    expect(textOf(await c.callTool({ name: "bus_inbox", arguments: { sessionID: "claude-main" } }))).toContain("direct generic")

    // by agent name
    await c.callTool({ name: "bus_send", arguments: { sessionID: "codex-main", to: "claude-code", body: "by agent name" } })
    expect(textOf(await c.callTool({ name: "bus_inbox", arguments: { sessionID: "claude-main" } }))).toContain("by agent name")

    // channel broadcast
    await c.callTool({ name: "bus_subscribe", arguments: { sessionID: "claude-main", channel: "workers" } })
    await c.callTool({ name: "bus_send", arguments: { sessionID: "codex-main", channel: "workers", body: "channel hi" } })
    expect(textOf(await c.callTool({ name: "bus_inbox", arguments: { sessionID: "claude-main" } }))).toContain("channel hi")

    // unknown recipient errors, identity-less without env errors cleanly
    const bad = await c.callTool({ name: "bus_send", arguments: { sessionID: "codex-main", to: "nobody-xyz", body: "x" } })
    expect(textOf(bad)).toContain("unknown recipient")
    const noid = await c.callTool({ name: "bus_inbox", arguments: {} })
    expect(textOf(noid)).toContain("sessionID required")
    await c.close()
  }, 30_000)
})
