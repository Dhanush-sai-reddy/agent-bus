import { describe, expect, it } from "vitest"
import { Effect } from "effect"
import { busInboxTool, busSendTool, busSubscribeTool, busUnsubscribeTool } from "../src/tools.js"

const run = (tool: any, input: any, ctx: any): Promise<{ content: string }> =>
  Effect.runPromise(tool.execute(input, ctx) as Effect.Effect<{ content: string }>)

describe("bus_send", () => {
  it("publishes and delivers, reporting recipients", async () => {
    const published: any[] = []
    const delivered: any[] = []
    const appended: any[] = []
    const tool = busSendTool({
      bus: {
        publish: async (i: any) => {
          published.push(i)
          return { ...i, id: "m1" }
        },
      } as any,
      delivery: {
        deliver: async (m: any) => {
          delivered.push(m)
          return { delivered: ["s2"], failed: [] }
        },
      } as any,
      inbox: { append: async (sid: string, m: any) => void appended.push([sid, m]) } as any,
    })
    const out = await run(
      tool,
      { channel: "workers", to: "s2", body: "do it", delivery: "steer" },
      { sessionID: "s1" },
    )
    expect(published[0]).toMatchObject({
      channel: "workers",
      from: { sessionID: "s1" },
      body: "do it",
      delivery: "steer",
    })
    expect(out.content).toContain("delivered to s2")
    expect(appended[0][0]).toBe("s1")
    expect(appended[0][1]).toMatchObject({ kind: "receipt", replyTo: "m1", channel: "workers" })
  })

  it("passes the requested model to the published message", async () => {
    const published: any[] = []
    const tool = busSendTool({
      bus: { publish: async (i: any) => (published.push(i), { ...i, id: "m1" }) } as any,
      delivery: { deliver: async () => ({ delivered: ["s2"], failed: [] }) } as any,
      inbox: { append: async () => {} } as any,
    })
    const out = await run(
      tool,
      { to: "s2", body: "go", model: "groq/openai/gpt-oss-120b" },
      { sessionID: "s1" },
    )
    expect(published[0].model).toBe("groq/openai/gpt-oss-120b")
    expect(out.content).toContain("delivered to s2")
  })

  it("treats only ses_-prefixed ids as session ids", async () => {
    const published: any[] = []
    const tool = busSendTool({
      bus: { publish: async (i: any) => (published.push(i), { ...i, id: "m1" }) } as any,
      delivery: { deliver: async () => ({ delivered: [], failed: [] }) } as any,
      inbox: { append: async () => {} } as any,
    })
    await run(tool, { to: "session-helper", body: "x" }, { sessionID: "s1" })
    expect(published[0].to).toEqual({ agent: "session-helper" })
  })

  it("returns the error text on failure instead of throwing", async () => {
    const tool = busSendTool({
      bus: {
        publish: async () => {
          throw new Error("RateLimitError: slow down")
        },
      } as any,
      delivery: {} as any,
      inbox: {} as any,
    })
    const out = await run(tool, { channel: "c", body: "x" }, { sessionID: "s1" })
    expect(out.content).toContain("RateLimitError")
  })
})

describe("bus_inbox", () => {
  it("lists the caller's messages", async () => {
    const tool = busInboxTool({
      inbox: { list: async () => [{ id: "m1", body: "hi", kind: "task", from: { sessionID: "s2" } }] } as any,
    })
    const out = await run(tool, {}, { sessionID: "s1" })
    expect(out.content).toContain("m1")
    expect(out.content).toContain("hi")
  })
})

describe("bus_unsubscribe", () => {
  it("removes the caller from a channel", async () => {
    const calls: any[] = []
    const tool = busUnsubscribeTool({
      bus: { unsubscribe: async (c: string, s: string) => void calls.push([c, s]) } as any,
    })
    const out = await run(tool, { channel: "workers" }, { sessionID: "s1" })
    expect(calls).toEqual([["workers", "s1"]])
    expect(out.content).toContain("workers")
  })
})

describe("bus_subscribe", () => {
  it("returns an Effect from execute", () => {
    const tool = busSubscribeTool({ bus: { subscribe: async () => {} } as any })
    expect(Effect.isEffect(tool.execute({ channel: "c" }, { sessionID: "s1" }))).toBe(true)
  })

  it("subscribes the caller to a channel", async () => {
    const calls: any[] = []
    const tool = busSubscribeTool({ bus: { subscribe: async (c: string, s: string) => void calls.push([c, s]) } as any })
    const out = await run(tool, { channel: "workers" }, { sessionID: "s1" })
    expect(calls).toEqual([["workers", "s1"]])
    expect(out.content).toContain("workers")
    expect((out as any).output).toContain("workers")
  })
})
