import { describe, expect, it } from "vitest"
import { createStorageStore } from "../src/store.js"
import { createInProcessTransport } from "../src/transport/in-process.js"

function memoryStorage() {
  const map = new Map<string, unknown>()
  return {
    get: async (k: string) => map.get(k),
    set: async (k: string, v: unknown) => void map.set(k, v),
    remove: async (k: string) => void map.delete(k),
    scan: async ({ prefix, limit = 100 }: { prefix: string; limit?: number }) => ({
      entries: [...map.entries()]
        .filter(([k]) => k.startsWith(prefix))
        .slice(0, limit)
        .map(([key, value]) => ({ key, value })),
    }),
  }
}

const msg = (id: string): any => ({
  id,
  ts: 1,
  channel: "workers",
  from: { sessionID: "s1" },
  kind: "note",
  body: "hi",
  delivery: "queue",
})

describe("in-process transport", () => {
  it("delivers to subscribers and keeps capped history", async () => {
    const t = createInProcessTransport(createStorageStore(memoryStorage()), { historyLimit: 2 })
    const seen: string[] = []
    const off = t.subscribe("workers", (m) => seen.push(m.id))
    await t.publish("workers", msg("a"))
    await t.publish("workers", msg("b"))
    await t.publish("workers", msg("c"))
    off()
    await t.publish("workers", msg("d"))
    expect(seen).toEqual(["a", "b", "c"])
    expect((await t.history("workers")).map((m) => m.id)).toEqual(["c", "d"])
  })

  it("keeps every message when publishes race", async () => {
    const map = new Map<string, unknown>()
    const store = {
      get: async (k: string) => {
        // Read now, return later: all concurrent publishes see the same history.
        const value = map.get(k)
        await new Promise((r) => setTimeout(r, 1))
        return value
      },
      set: async (k: string, v: unknown) => void map.set(k, v),
      remove: async (k: string) => void map.delete(k),
      scan: async () => ({ entries: [] }),
    }
    const t = createInProcessTransport(createStorageStore(store), { historyLimit: 100 })
    await Promise.all(["a", "b", "c", "d", "e"].map((id) => t.publish("workers", msg(id))))
    expect((await t.history("workers")).map((m) => m.id)).toEqual(["a", "b", "c", "d", "e"])
  })
})
