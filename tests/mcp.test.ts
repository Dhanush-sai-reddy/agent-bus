import { describe, expect, it } from "vitest"
import { Broker } from "../src/broker.js"
import { handleRpc } from "../src/mcp.js"

const rpc = (broker: Broker, method: string, params?: any, id: any = 1) =>
  handleRpc(broker, { jsonrpc: "2.0", id, method, params }) as any

const call = (broker: Broker, name: string, args: any = {}) =>
  rpc(broker, "tools/call", { name, arguments: args })

const text = (res: any): string => res.result.content[0].text

function setup() {
  const broker = new Broker(":memory:")
  return { broker }
}

describe("agent-bus MCP", () => {
  it("answers initialize and tools/list", () => {
    const { broker } = setup()
    const init = rpc(broker, "initialize", { protocolVersion: "2024-11-05" })
    expect(init.result.serverInfo.name).toBe("agent-bus")
    expect(init.result.capabilities.tools).toBeDefined()
    const tools = rpc(broker, "tools/list")
    expect(tools.result.tools.map((t: any) => t.name)).toEqual([
      "bus_register",
      "bus_peers",
      "bus_send",
      "bus_inbox",
      "bus_subscribe",
      "bus_unsubscribe",
    ])
    broker.close()
  })

  it("registers peers and lists them", () => {
    const { broker } = setup()
    expect(text(call(broker, "bus_peers"))).toBe("no sessions")
    expect(
      text(call(broker, "bus_register", { sessionID: "ses_ext", agent: "codex", model: "gpt-x" })),
    ).toContain("ses_ext")
    const peers = text(call(broker, "bus_peers"))
    expect(peers).toContain("ses_ext")
    expect(peers).toContain("agent=codex")
    broker.close()
  })

  it("queues a direct message and the recipient claims it once", () => {
    const { broker } = setup()
    call(broker, "bus_register", { sessionID: "ses_a" })
    call(broker, "bus_register", { sessionID: "ses_b" })
    const sent = call(broker, "bus_send", { sessionID: "ses_a", to: "ses_b", body: "hello b" })
    expect(text(sent)).toContain("queued")
    expect(text(sent)).toContain("ses_b")
    const inbox = text(call(broker, "bus_inbox", { sessionID: "ses_b" }))
    expect(inbox).toContain("hello b")
    expect(inbox).toContain("from ses_a")
    expect(text(call(broker, "bus_inbox", { sessionID: "ses_b" }))).toBe("inbox empty")
    broker.close()
  })

  it("rejects sends to unknown recipients without storing them", () => {
    const { broker } = setup()
    call(broker, "bus_register", { sessionID: "ses_a" })
    const sent = call(broker, "bus_send", { sessionID: "ses_a", to: "ses_nope", body: "x" })
    expect(sent.result.isError).toBe(true)
    expect(text(sent)).toContain("unknown recipient")
    expect(broker.counts().messages).toBe(0)
    broker.close()
  })

  it("delivers channel messages only to subscribers", () => {
    const { broker } = setup()
    call(broker, "bus_register", { sessionID: "ses_a" })
    call(broker, "bus_register", { sessionID: "ses_b" })
    call(broker, "bus_register", { sessionID: "ses_c" })
    call(broker, "bus_subscribe", { sessionID: "ses_b", channel: "workers" })
    const sent = call(broker, "bus_send", { sessionID: "ses_a", channel: "workers", body: "job" })
    expect(text(sent)).toContain("ses_b")
    expect(text(call(broker, "bus_inbox", { sessionID: "ses_b" }))).toContain("job")
    expect(text(call(broker, "bus_inbox", { sessionID: "ses_c" }))).toBe("inbox empty")
    call(broker, "bus_unsubscribe", { sessionID: "ses_b", channel: "workers" })
    expect(broker.subscribers("workers")).toEqual([])
    broker.close()
  })

  it("routes by agent name", () => {
    const { broker } = setup()
    call(broker, "bus_register", { sessionID: "ses_a", agent: "build" })
    call(broker, "bus_register", { sessionID: "ses_b", agent: "review" })
    const sent = call(broker, "bus_send", { sessionID: "ses_a", to: "review", body: "please look" })
    expect(text(sent)).toContain("ses_b")
    expect(text(call(broker, "bus_inbox", { sessionID: "ses_b" }))).toContain("please look")
    broker.close()
  })

  it("falls back to AGENT_BUS_SESSION_ID when a call omits sessionID", () => {
    const { broker } = setup()
    const prev = process.env.AGENT_BUS_SESSION_ID
    process.env.AGENT_BUS_SESSION_ID = "ses_env"
    try {
      expect(text(call(broker, "bus_register"))).toContain("ses_env")
      expect(text(call(broker, "bus_peers"))).toContain("ses_env")
    } finally {
      if (prev === undefined) delete process.env.AGENT_BUS_SESSION_ID
      else process.env.AGENT_BUS_SESSION_ID = prev
    }
    broker.close()
  })

  it("returns null for notifications and errors for unknown methods", () => {
    const { broker } = setup()
    expect(handleRpc(broker, { jsonrpc: "2.0", method: "notifications/initialized" })).toBeNull()
    const res = rpc(broker, "nope/method", {}, 7)
    expect(res.id).toBe(7)
    expect(res.error.code).toBe(-32601)
    broker.close()
  })
})
