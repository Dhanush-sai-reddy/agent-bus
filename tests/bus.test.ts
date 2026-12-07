import { describe, expect, it } from "vitest"
import { Bus } from "../src/bus.js"
import { createInProcessTransport } from "../src/transport/in-process.js"

function setup(onMessage?: (m: any) => Promise<void>) {
  const map = new Map<string, unknown>()
  const store = {
    get: async (k: string) => map.get(k),
    set: async (k: string, v: unknown) => void map.set(k, v),
    remove: async (k: string) => void map.delete(k),
    scan: async () => ({ entries: [] }),
  }
  let n = 0
  const bus = new Bus({
    transport: createInProcessTransport(store),
    store,
    now: () => 1000 + n,
    newID: () => `m${++n}`,
    onMessage,
  })
  return { bus, map }
}

describe("Bus", () => {
  it("publishes an envelope with defaults", async () => {
    const { bus } = setup()
    const m = await bus.publish({ channel: "workers", from: { sessionID: "s1" }, body: "do it" })
    expect(m).toMatchObject({
      id: "m1",
      ts: 1000,
      channel: "workers",
      kind: "note",
      delivery: "queue",
      body: "do it",
    })
  })

  it("keeps channel history after publishing", async () => {
    const { bus } = setup()
    await bus.publish({ channel: "workers", from: { sessionID: "s1" }, body: "x" })
    expect((await bus.history("workers")).length).toBe(1)
  })

  it("persists subscriptions", async () => {
    const { bus, map } = setup()
    await bus.subscribe("workers", "s2")
    expect(map.get("bus/subscriptions")).toEqual({ workers: ["s2"] })
    expect(await bus.subscribers("workers")).toEqual(["s2"])
  })

  it("invokes onMessage after publishing", async () => {
    const seen: string[] = []
    const { bus } = setup(async (m) => void seen.push(m.id))
    await bus.publish({ channel: "workers", from: { sessionID: "s1" }, body: "x" })
    expect(seen).toEqual(["m1"])
  })
})
