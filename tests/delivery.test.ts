import { describe, expect, it } from "vitest"
import { Delivery, formatForAgent } from "../src/delivery.js"
import { Inbox } from "../src/inbox.js"

const msg = (id: string, to?: any): any => ({
  id,
  ts: 1,
  channel: "c",
  from: { sessionID: "s1" },
  to,
  kind: "task",
  body: "do it",
  delivery: "steer",
})

function mem() {
  const map = new Map<string, unknown>()
  return {
    get: async (k: string) => map.get(k),
    set: async (k: string, v: unknown) => void map.set(k, v),
    remove: async (k: string) => void map.delete(k),
    scan: async () => ({ entries: [] }),
  }
}

describe("Delivery", () => {
  it("prefixes agent-origin messages", () => {
    expect(formatForAgent(msg("a"))).toBe("[agent_bus a from=s1 kind=task] do it")
  })

  it("prompts the target with the requested delivery mode and records it", async () => {
    const calls: any[] = []
    const inbox = new Inbox(mem())
    const d = new Delivery({
      gateway: {
        list: async () => ({ items: [{ sessionID: "s2" }], cursor: {} }),
        prompt: async (i) => void calls.push(i),
      },
      inbox,
      registry: async () => [{ sessionID: "s2" }],
      subscribers: async () => [],
      // Recipient policy "all" for this test: steer honored as requested.
      resolveSteering: async (_r, _s, requested) => requested,
    })
    const result = await d.deliver(msg("a", { sessionID: "s2" }))
    expect(result.delivered).toEqual(["s2"])
    expect(calls[0]).toEqual({
      sessionID: "s2",
      text: "[agent_bus a from=s1 kind=task] do it",
      delivery: "steer",
    })
    expect((await inbox.list("s2")).map((m) => m.id)).toEqual(["a"])
  })

  it("switches the target's model before prompting", async () => {
    const order: string[] = []
    const d = new Delivery({
      gateway: {
        list: async () => ({ items: [], cursor: {} }),
        switchModel: async (i) =>
          void order.push(`switch ${i.sessionID} ${i.model.providerID}/${i.model.id}`),
        prompt: async () => void order.push("prompt"),
      },
      inbox: new Inbox(mem()),
      registry: async () => [{ sessionID: "s2" }],
      subscribers: async () => [],
    })
    const result = await d.deliver({
      ...msg("a", { sessionID: "s2" }),
      model: "groq/openai/gpt-oss-120b",
    })
    expect(result.delivered).toEqual(["s2"])
    expect(order).toEqual(["switch s2 groq/openai/gpt-oss-120b", "prompt"])
  })

  it("fails the delivery when the model reference is malformed", async () => {
    const prompts: any[] = []
    const d = new Delivery({
      gateway: {
        list: async () => ({ items: [], cursor: {} }),
        switchModel: async () => {},
        prompt: async (i) => void prompts.push(i),
      },
      inbox: new Inbox(mem()),
      registry: async () => [{ sessionID: "s2" }],
      subscribers: async () => [],
    })
    const result = await d.deliver({ ...msg("a", { sessionID: "s2" }), model: "nope" })
    expect(result.delivered).toEqual([])
    expect(result.failed[0].sessionID).toBe("s2")
    expect(result.failed[0].error).toContain("invalid model")
    expect(prompts).toEqual([])
  })

  it("does not deliver to the sender", async () => {
    const calls: any[] = []
    const d = new Delivery({
      gateway: {
        list: async () => ({ items: [], cursor: {} }),
        prompt: async (i) => void calls.push(i),
      },
      inbox: new Inbox(mem()),
      registry: async () => [{ sessionID: "s1" }],
      subscribers: async () => ["s1"],
    })
    expect(await d.deliver(msg("a", { sessionID: "s1" }))).toEqual({ delivered: [], failed: [] })
    expect(calls).toEqual([])
  })

  it("delivers channel messages only to subscribers", async () => {
    const calls: any[] = []
    const d = new Delivery({
      gateway: {
        list: async () => ({ items: [], cursor: {} }),
        prompt: async (i) => void calls.push(i),
      },
      inbox: new Inbox(mem()),
      registry: async () => [{ sessionID: "s2" }, { sessionID: "s3" }],
      subscribers: async () => ["s2"],
    })
    const result = await d.deliver(msg("a"))
    expect(result.delivered).toEqual(["s2"])
    expect(calls.map((c) => c.sessionID)).toEqual(["s2"])
  })

  it("keeps the message pending when delivery fails", async () => {
    const inbox = new Inbox(mem())
    const d = new Delivery({
      gateway: {
        list: async () => ({ items: [], cursor: {} }),
        prompt: async () => {
          throw new Error("session busy")
        },
      },
      inbox,
      registry: async () => [{ sessionID: "s2" }],
      subscribers: async () => [],
    })
    const result = await d.deliver(msg("a", { sessionID: "s2" }))
    expect(result.failed).toEqual([{ sessionID: "s2", error: "session busy" }])
    expect((await inbox.pending("s2")).map((m) => m.id)).toEqual(["a"])
  })

  it("retries pending messages and marks them delivered", async () => {
    const inbox = new Inbox(mem())
    await inbox.append("s2", msg("a", { sessionID: "s2" }))
    const calls: any[] = []
    const d = new Delivery({
      gateway: {
        list: async () => ({ items: [], cursor: {} }),
        prompt: async (i) => void calls.push(i),
      },
      inbox,
      registry: async () => [],
      subscribers: async () => [],
    })
    const result = await d.retryPending("s2")
    expect(result.delivered).toEqual(["s2"])
    expect(calls.length).toBe(1)
    expect(await inbox.pending("s2")).toEqual([])
  })

  it("never prompts a receipt back to its owner on retry", async () => {
    const inbox = new Inbox(mem())
    await inbox.append("s2", {
      ...msg("r", { sessionID: "s2" }),
      kind: "receipt",
      from: { sessionID: "agent_bus" },
      body: "sent m1 on default",
    })
    const prompts: any[] = []
    const d = new Delivery({
      gateway: {
        list: async () => ({ items: [], cursor: {} }),
        prompt: async (i) => void prompts.push(i),
      },
      inbox,
      registry: async () => [],
      subscribers: async () => [],
    })
    const result = await d.retryPending("s2")
    expect(prompts).toEqual([])
    expect(result.delivered).toEqual([])
    expect(await inbox.pending("s2")).toEqual([])
  })

  it("does not prompt twice when retries overlap", async () => {
    const inbox = new Inbox(mem())
    await inbox.append("s2", msg("a", { sessionID: "s2" }))
    const prompts: any[] = []
    let release!: () => void
    const gate = new Promise<void>((r) => {
      release = r
    })
    const d = new Delivery({
      gateway: {
        list: async () => ({ items: [], cursor: {} }),
        prompt: async (i) => {
          prompts.push(i)
          await gate
        },
      },
      inbox,
      registry: async () => [],
      subscribers: async () => [],
    })
    const first = d.retryPending("s2")
    const second = d.retryPending("s2")
    release()
    await Promise.all([first, second])
    expect(prompts.length).toBe(1)
    expect(await inbox.pending("s2")).toEqual([])
  })

  it("re-applies the model on retry", async () => {    const inbox = new Inbox(mem())
    await inbox.append("s2", { ...msg("a", { sessionID: "s2" }), model: "groq/llama-4" })
    const switched: any[] = []
    const d = new Delivery({
      gateway: {
        list: async () => ({ items: [], cursor: {} }),
        switchModel: async (i) => void switched.push(i),
        prompt: async () => {},
      },
      inbox,
      registry: async () => [],
      subscribers: async () => [],
    })
    expect((await d.retryPending("s2")).delivered).toEqual(["s2"])
    expect(switched).toEqual([{ sessionID: "s2", model: { providerID: "groq", id: "llama-4" } }])
  })
})
