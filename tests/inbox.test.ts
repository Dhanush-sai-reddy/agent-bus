import { describe, expect, it } from "vitest"
import { Inbox } from "../src/inbox.js"

function mem() {
  const map = new Map<string, unknown>()
  return {
    map,
    store: {
      get: async (k: string) => map.get(k),
      set: async (k: string, v: unknown) => void map.set(k, v),
      remove: async (k: string) => void map.delete(k),
      scan: async () => ({ entries: [] }),
    },
  }
}

const msg = (id: string): any => ({
  id,
  ts: 1,
  channel: "c",
  from: { sessionID: "s1" },
  kind: "task",
  body: "x",
  delivery: "queue",
})

describe("Inbox", () => {
  it("appends once and dedupes by message id", async () => {
    const { store } = mem()
    const inbox = new Inbox(store)
    await inbox.append("s2", msg("a"))
    await inbox.append("s2", msg("a"))
    expect((await inbox.list("s2")).map((m) => m.id)).toEqual(["a"])
  })

  it("tracks delivered messages across restarts", async () => {
    const { store } = mem()
    await new Inbox(store).append("s2", msg("a"))
    await new Inbox(store).markDelivered("s2", "a")
    const restarted = new Inbox(store)
    expect(await restarted.pending("s2")).toEqual([])
    expect((await restarted.list("s2")).length).toBe(1)
  })

  it("never drops pending messages when over the cap", async () => {
    const { store } = mem()
    const inbox = new Inbox(store, 2)
    for (const id of ["a", "b", "c"]) await inbox.append("s2", msg(id))
    expect((await inbox.list("s2")).map((m) => m.id)).toEqual(["a", "b", "c"])
  })

  it("drops the oldest delivered messages once over the cap", async () => {
    const { store } = mem()
    const inbox = new Inbox(store, 2)
    await inbox.append("s2", msg("a"))
    await inbox.markDelivered("s2", "a")
    await inbox.append("s2", msg("b"))
    await inbox.markDelivered("s2", "b")
    await inbox.append("s2", msg("c"))
    expect((await inbox.list("s2")).map((m) => m.id)).toEqual(["b", "c"])
  })

  it("trims on delivery so overflow does not linger", async () => {
    const { store } = mem()
    const inbox = new Inbox(store, 2)
    for (const id of ["a", "b", "c"]) await inbox.append("s2", msg(id))
    await inbox.markDelivered("s2", "a")
    expect((await inbox.list("s2")).map((m) => m.id)).toEqual(["b", "c"])
  })

  it("keeps an append and a delivery together when they race", async () => {
    const map = new Map<string, unknown>()
    const store = {
      get: async (k: string) => {
        // Copy like real storage does: no shared references between reads.
        const raw = map.get(k)
        const value = raw === undefined ? undefined : JSON.parse(JSON.stringify(raw))
        await new Promise((r) => setTimeout(r, 1))
        return value
      },
      set: async (k: string, v: unknown) => void map.set(k, v),
      remove: async (k: string) => void map.delete(k),
      scan: async () => ({ entries: [] }),
    }
    const inbox = new Inbox(store)
    await inbox.append("s2", msg("a"))
    await Promise.all([inbox.append("s2", msg("b")), inbox.markDelivered("s2", "a")])
    const entries = await inbox.list("s2")
    expect(entries.map((m) => m.id).sort()).toEqual(["a", "b"])
    expect(entries.find((m) => m.id === "a")?.deliveredAt).toBeDefined()
    expect(await inbox.pending("s2")).toEqual([expect.objectContaining({ id: "b" })])
  })
})
