import { describe, expect, it } from "vitest"
import { Broker } from "../src/broker.js"
import { SqliteTransport } from "../src/transport/sqlite.js"

const msg = (id: string): any => ({
  id,
  ts: 1000,
  channel: "workers",
  from: { sessionID: "ses_a" },
  kind: "note",
  body: "hi",
  delivery: "queue",
})

describe("SqliteTransport", () => {
  it("publishes to local listeners and persists history in the broker", async () => {
    const broker = new Broker(":memory:")
    const t = new SqliteTransport(broker, { historyLimit: 2 })
    const seen: string[] = []
    const off = t.subscribe("workers", (m) => seen.push(m.id))
    await t.publish("workers", msg("a"))
    await t.publish("workers", msg("b"))
    await t.publish("workers", msg("c"))
    off()
    await t.publish("workers", msg("d"))
    expect(seen).toEqual(["a", "b", "c"])
    expect((await t.history("workers")).map((m) => m.id)).toEqual(["c", "d"])
    expect(broker.history("workers", 10).map((m) => m.id)).toEqual(["a", "b", "c", "d"])
    broker.close()
  })

  it("shares history across transport instances over one broker file", async () => {
    const { mkdtempSync } = await import("node:fs")
    const { tmpdir } = await import("node:os")
    const { join } = await import("node:path")
    const path = join(mkdtempSync(join(tmpdir(), "agent-bus-")), "broker.db")
    const first = new SqliteTransport(new Broker(path))
    await first.publish("workers", msg("a"))
    const second = new SqliteTransport(new Broker(path))
    expect((await second.history("workers")).map((m) => m.id)).toEqual(["a"])
  })
})
