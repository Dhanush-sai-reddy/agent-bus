import { describe, expect, it } from "vitest"
import { Effect } from "effect"
import plugin from "../src/index.js"

function fakeContext(options: Record<string, unknown> = {}) {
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
    const out = await Effect.runPromise(
      send.execute({ to: "ses_s1", body: "go", delivery: "steer" }, { sessionID: "s2" }) as Effect.Effect<{
        content: string
      }>,
    )
    expect(out.content).toContain("delivered to ses_s1")
    expect(prompts.length).toBe(1)
    expect(prompts[0]).toMatchObject({
      sessionID: "ses_s1",
      delivery: "steer",
      metadata: { source: "agent-bus" },
    })
    expect(prompts[0].text).toMatch(/^\[agent-bus .+ from=s2 kind=note\] go$/)
  })

  it("switches the recipient's model before prompting when model is set", async () => {
    const { ctx, tools, prompts, switched } = fakeContext()
    await plugin.setup(ctx as any)
    const send = tools.find((t) => t.name === "bus_send")
    await Effect.runPromise(
      send.execute(
        { to: "ses_s1", body: "go", model: "groq/openai/gpt-oss-120b" },
        { sessionID: "s2" },
      ) as Effect.Effect<{ content: string }>,
    )
    expect(switched).toEqual([
      { sessionID: "ses_s1", model: { providerID: "groq", id: "openai/gpt-oss-120b" } },
    ])
    expect(prompts.length).toBe(1)
  })
})
