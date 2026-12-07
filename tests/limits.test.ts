import { describe, expect, it } from "vitest"
import { Bus } from "../src/bus.js"
import { createInProcessTransport } from "../src/transport/in-process.js"

function setup(limits?: any) {
  const map = new Map<string, unknown>()
  const store = {
    get: async (k: string) => map.get(k),
    set: async (k: string, v: unknown) => void map.set(k, v),
    remove: async (k: string) => void map.delete(k),
    scan: async () => ({ entries: [] }),
  }
  let t = 0
  return new Bus({ transport: createInProcessTransport(store), store, limits, now: () => (t += 1000) })
}

describe("bus limits", () => {
  it("truncates oversized bodies", async () => {
    const bus = setup({ maxBodyBytes: 5, ratePerMinute: 100, historyLimit: 10 })
    const m = await bus.publish({ channel: "c", from: { sessionID: "s1" }, body: "1234567890" })
    expect(m.body).toBe("12345… [truncated 5 bytes]")
  })

  it("rejects self-sends", async () => {
    await expect(
      setup().publish({ channel: "c", from: { sessionID: "s1" }, to: { sessionID: "s1" }, body: "x" }),
    ).rejects.toThrow("SelfSendError")
  })

  it("rate limits one sender", async () => {
    const bus = setup({ ratePerMinute: 2, maxBodyBytes: 100, historyLimit: 10 })
    await bus.publish({ channel: "c", from: { sessionID: "s1" }, body: "1" })
    await bus.publish({ channel: "c", from: { sessionID: "s1" }, body: "2" })
    await expect(bus.publish({ channel: "c", from: { sessionID: "s1" }, body: "3" })).rejects.toThrow(
      "RateLimitError",
    )
  })

  it("does not rate limit a different sender", async () => {
    const bus = setup({ ratePerMinute: 1, maxBodyBytes: 100, historyLimit: 10 })
    await bus.publish({ channel: "c", from: { sessionID: "s1" }, body: "1" })
    await expect(bus.publish({ channel: "c", from: { sessionID: "s2" }, body: "2" })).resolves.toBeDefined()
  })
})
