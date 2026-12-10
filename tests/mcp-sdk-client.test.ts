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
})
