import { describe, expect, it } from "vitest"
import plugin from "../src/index.js"

function fakeContext(options: Record<string, unknown> = {}) {
  // R1: plugin is always broker-backed; isolate tests in an in-memory broker.
  options = { brokerPath: ":memory:", ...options }
  const map = new Map<string, unknown>()
  const tools: any[] = []
  const prompts: any[] = []
  const switched: any[] = []
  const ctx = {
    options,
    location: { directory: "/ws" },
    storage: {
      get: async (k: string) => map.get(k),
      set: async (k: string, v: unknown) => void map.set(k, v),
      remove: async (k: string) => void map.delete(k),
      scan: async () => ({ entries: [] }),
    },
    session: {
      list: async () => ({
        data: [{ id: "ses_s1", agent: "builder", title: "Builder" }],
        cursor: {},
      }),
      switchModel: async (input: any) => void switched.push(input),
      prompt: async (input: any) => void prompts.push(input),
    },
    event: {
      subscribe: () => (async function* () {})(),
    },
    tool: {
      transform: async (cb: (editor: any) => void) => cb({ add: (t: any) => tools.push(t) }),
    },
  }
  return { ctx, tools, prompts, switched, map }
}

describe("plugin wiring", () => {
  it("registers the bus tools and returns a cleanup", async () => {
    const { ctx, tools } = fakeContext()
    const cleanup = await plugin.setup(ctx as any)
    expect(tools.map((t) => t.name)).toEqual([
      "bus_send",
      "bus_inbox",
      "bus_subscribe",
      "bus_unsubscribe",
    ])
    expect(typeof cleanup).toBe("function")
    expect(tools.every((t) => t.options?.codemode === true)).toBe(true)
    await cleanup?.()
  })

  it("persists the session registry at startup", async () => {
    const { ctx, map } = fakeContext()
    await plugin.setup(ctx as any)
    expect(map.get("bus/registry")).toEqual([
      { sessionID: "ses_s1", agent: "builder", title: "Builder" },
    ])
  })

  it("rejects an unsupported transport", async () => {
    const { ctx } = fakeContext({ transport: "kafka" })
    await expect(plugin.setup(ctx as any)).rejects.toThrow("unsupported transport")
  })

  it("delivers a direct message through the real session gateway", async () => {
    const { ctx, tools, prompts } = fakeContext()
    await plugin.setup(ctx as any)
    const send = tools.find((t) => t.name === "bus_send")
    const out = await send.execute({ to: "ses_s1", body: "go", delivery: "steer" }, { sessionID: "s2" })
    expect(out.content).toContain("delivered to ses_s1")
    expect(prompts.length).toBe(1)
    // Steer-toggle default: unconfigured recipient policy is nobody, so a
    // sender steer request downgrades to queue (recipient authority).
    expect(prompts[0]).toMatchObject({
      sessionID: "ses_s1",
      delivery: "queue",
      metadata: { source: "agent-bus" },
    })
    expect(prompts[0].text).toMatch(/^\[agent-bus .+ from=s2 kind=note\] go$/)
  })

  it("switches the recipient's model before prompting when model is set", async () => {
    const { ctx, tools, prompts, switched } = fakeContext()
    await plugin.setup(ctx as any)
    const send = tools.find((t) => t.name === "bus_send")
    await send.execute(
      { to: "ses_s1", body: "go", model: "groq/openai/gpt-oss-120b" },
      { sessionID: "s2" },
    )
    expect(switched).toEqual([
      { sessionID: "ses_s1", model: { providerID: "groq", id: "openai/gpt-oss-120b" } },
    ])
    expect(prompts.length).toBe(1)
  })

  it("records sessions and messages in the broker when transport is sqlite", async () => {
    const { mkdtempSync } = await import("node:fs")
    const { tmpdir } = await import("node:os")
    const { join } = await import("node:path")
    const { Broker } = await import("../src/broker.js")
    const brokerPath = join(mkdtempSync(join(tmpdir(), "agent-bus-")), "broker.db")
    const { ctx, tools, prompts } = fakeContext({ transport: "sqlite", brokerPath })
    const cleanup = await plugin.setup(ctx as any)
    const send = tools.find((t) => t.name === "bus_send")
    const out = await send.execute({ to: "ses_s1", body: "via broker" }, { sessionID: "ses_other" })
    expect(out.content).toContain("delivered to ses_s1")
    expect(prompts.length).toBe(1)
    await cleanup?.()
    const broker = new Broker(brokerPath)
    expect(broker.listSessions()).toEqual(
      expect.arrayContaining([
        expect.objectContaining({ sessionID: "ses_s1", agent: "builder" }),
        expect.objectContaining({ sessionID: "ses_other" }),
      ]),
    )
    const history = broker.history("default")
    expect(history).toHaveLength(1)
    expect(history[0]).toMatchObject({ body: "via broker", from: { sessionID: "ses_other" } })
    broker.close()
  })

  it("pulls broker deliveries into the inbox on bus_inbox", async () => {
    const { mkdtempSync } = await import("node:fs")
    const { tmpdir } = await import("node:os")
    const { join } = await import("node:path")
    const { Broker } = await import("../src/broker.js")
    const brokerPath = join(mkdtempSync(join(tmpdir(), "agent-bus-")), "broker.db")
    const seed = new Broker(brokerPath)
    seed.upsertSession({ sessionID: "ses_s1", agent: "builder" })
    seed.insertMessage(
      {
        id: "ext1",
        ts: 1,
        channel: "default",
        from: { sessionID: "ses_ext" },
        kind: "task",
        body: "from outside",
        delivery: "queue",
      },
      "mcp",
    )
    seed.createDeliveries("ext1", "ses_a", ["ses_s1"])
    seed.close()
    const { ctx, tools, prompts } = fakeContext({ transport: "sqlite", brokerPath })
    const cleanup = await plugin.setup(ctx as any)
    // The broker poller claims and prompts without any bus_inbox call.
    for (let i = 0; i < 200 && prompts.length === 0; i++) {
      await new Promise((r) => setTimeout(r, 10))
    }
    expect(prompts.map((p: any) => p.sessionID)).toEqual(["ses_s1"])
    const inbox = tools.find((t) => t.name === "bus_inbox")
    const out = await inbox.execute({}, { sessionID: "ses_s1" })
    expect(out.content).toContain("ext1")
    const again = await inbox.execute({}, { sessionID: "ses_s1" })
    expect(again.content).toContain("ext1")
    expect(prompts.length).toBe(1)
    await cleanup?.()
    const broker = new Broker(brokerPath)
    expect(broker.pendingDeliveries("ses_s1")).toEqual([])
    broker.close()
  })
})
