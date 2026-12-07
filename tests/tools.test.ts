import { describe, expect, it } from "vitest"
import { busInboxTool, busSendTool, busSubscribeTool } from "../src/tools.js"

describe("bus_send", () => {
  it("publishes and delivers, reporting recipients", async () => {
    const published: any[] = []
    const delivered: any[] = []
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
    })
    const out = await tool.execute(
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
  })

  it("returns the error text on failure instead of throwing", async () => {
    const tool = busSendTool({
      bus: {
        publish: async () => {
          throw new Error("RateLimitError: slow down")
        },
      } as any,
      delivery: {} as any,
    })
    const out = await tool.execute({ channel: "c", body: "x" }, { sessionID: "s1" })
    expect(out.content).toContain("RateLimitError")
  })
})

describe("bus_inbox", () => {
  it("lists the caller's messages", async () => {
    const tool = busInboxTool({
      inbox: { list: async () => [{ id: "m1", body: "hi", kind: "task", from: { sessionID: "s2" } }] } as any,
    })
    const out = await tool.execute({}, { sessionID: "s1" })
    expect(out.content).toContain("m1")
    expect(out.content).toContain("hi")
  })
})

describe("bus_subscribe", () => {
  it("subscribes the caller to a channel", async () => {
    const calls: any[] = []
    const tool = busSubscribeTool({ bus: { subscribe: async (c: string, s: string) => void calls.push([c, s]) } as any })
    const out = await tool.execute({ channel: "workers" }, { sessionID: "s1" })
    expect(calls).toEqual([["workers", "s1"]])
    expect(out.content).toContain("workers")
  })
})
