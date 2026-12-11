import { mkdtempSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { describe, expect, it } from "vitest"
import { Broker } from "../src/broker.js"
import { LocalBrokerClient } from "../src/broker-client.js"
import { BrokerTransport } from "../src/transport/broker.js"

const msg = (id: string): any => ({
  id,
  ts: 1000,
  channel: "workers",
  from: { sessionID: "ses_a" },
  kind: "note",
  body: "hi",
  delivery: "queue",
})

describe("BrokerTransport (R1 unified seam)", () => {
  it("publishes to local listeners and persists history in the broker", async () => {
    const broker = new Broker(":memory:")
    const t = new BrokerTransport(new LocalBrokerClient(broker), { historyLimit: 2 })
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

  it("shares history across instances over one broker file (two processes)", async () => {
    const path = join(mkdtempSync(join(tmpdir(), "agent-bus-")), "broker.db")
    const first = new BrokerTransport(new LocalBrokerClient(new Broker(path)))
    await first.publish("workers", msg("a"))
    const second = new BrokerTransport(new LocalBrokerClient(new Broker(path)))
    expect((await second.history("workers")).map((m) => m.id)).toEqual(["a"])
  })
})
