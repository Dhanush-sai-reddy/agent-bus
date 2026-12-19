import { mkdtempSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { describe, expect, it } from "vitest"
import { Broker } from "../src/broker.js"
import { LocalBrokerClient } from "../src/broker-client.js"
import { Delivery } from "../src/delivery.js"
import { Inbox } from "../src/inbox.js"
import { resolveSteeringMode } from "../src/steering.js"
import { runWakeOnce } from "../src/wake-poller.js"
import type { BusMessage } from "../src/types.js"

const mem = () => {
  const map = new Map<string, unknown>()
  return {
    get: async (k: string) => map.get(k),
    set: async (k: string, v: unknown) => void map.set(k, v),
    remove: async (k: string) => void map.delete(k),
    scan: async () => ({ entries: [] }),
  }
}

function makeDelivery(extra: Record<string, unknown> = {}) {
  const calls: any[] = []
  const d = new Delivery({
    gateway: {
      list: async () => ({ items: [{ sessionID: "s2" }], cursor: {} }),
      prompt: async (i: any) => void calls.push(i),
    },
    inbox: new Inbox(mem()),
    registry: async () => [{ sessionID: "s2" }],
    subscribers: async () => [],
    ...extra,
  } as any)
  return { d, calls }
}

const steerMsg = (): BusMessage => ({
  id: "m1", ts: 1, channel: "c", from: { sessionID: "s1" },
  to: { sessionID: "s2" }, kind: "task", body: "do it", delivery: "steer",
})

describe("steering policy resolution (pure)", () => {
  it("matrix: nobody/all/allowlist x listed/unlisted x requested", () => {
    expect(resolveSteeringMode("nobody", ["s1"], "s1", "steer")).toBe("queue")
    expect(resolveSteeringMode("all", null, "anyone", "steer")).toBe("steer")
    expect(resolveSteeringMode("allowlist", ["s1"], "s1", "steer")).toBe("steer")
    expect(resolveSteeringMode("allowlist", ["s1"], "other", "steer")).toBe("queue")
    expect(resolveSteeringMode("allowlist", null, "s1", "steer")).toBe("queue")
    expect(resolveSteeringMode("all", null, "x", "queue")).toBe("queue")
  })
})

describe("broker steering policy storage", () => {
  it("defaults to nobody unconfigured; set/get round-trips", () => {
    const b = new Broker(":memory:")
    expect(b.getSteeringPolicy("r")).toBe("nobody")
    b.setSteeringPolicy("r", "allowlist")
    expect(b.getSteeringPolicy("r")).toBe("allowlist")
    b.setAllowlist("r", ["s1"])
    expect(b.resolveDeliveryMode("r", "s1", "steer")).toBe("steer")
    expect(b.resolveDeliveryMode("r", "nope", "steer")).toBe("queue")
    b.setSteeringPolicy("r", "all")
    expect(b.resolveDeliveryMode("r", "nope", "steer")).toBe("steer")
    expect(b.resolveDeliveryMode("r", "nope", "queue")).toBe("queue")
    b.close()
  })
})

describe("Delivery fail-safe pin", () => {
  it("no resolver wired => steer request downgrades to queue (never honors steer)", async () => {
    const { d, calls } = makeDelivery()
    await d.deliver(steerMsg())
    expect(calls[0].delivery).toBe("queue")
  })

  it("resolver policy nobody => queue; all => steer", async () => {
    const nobody = makeDelivery({ resolveSteering: async () => "queue" as const })
    await nobody.d.deliver(steerMsg())
    expect(nobody.calls[0].delivery).toBe("queue")

    const all = makeDelivery({ resolveSteering: async () => "steer" as const })
    await all.d.deliver(steerMsg())
    expect(all.calls[0].delivery).toBe("steer")
  })
})

describe("peers visibility (stale never hidden)", () => {
  it("listSessions returns idle peers too, newest first", () => {
    const b = new Broker(":memory:")
    b.upsertSession({ sessionID: "fresh" }, Date.now())
    b.upsertSession({ sessionID: "old" }, Date.now() - 2 * 3_600_000)
    expect(b.listSessions().map((s) => s.sessionID)).toEqual(["fresh", "old"])
    expect(b.listActiveSessions().map((s) => s.sessionID)).toEqual(["fresh"]) // old API kept for compat
    b.close()
  })
})

describe("wake poller resume gating", () => {
  it("--resume only when recipient policy resolves steer for sender", async () => {
    const broker = new Broker(":memory:")
    broker.upsertSession({ sessionID: "codex-main", agent: "codex" })
    broker.upsertSession({ sessionID: "ses_a" })
    const m: BusMessage = {
      id: crypto.randomUUID(), ts: Date.now(), channel: "default",
      from: { sessionID: "ses_a" }, to: { sessionID: "codex-main" },
      kind: "task", body: "wake check", delivery: "queue",
    }
    broker.insertMessage(m, "plugin")
    broker.createDeliveries(m.id, "ses_a", ["codex-main"])
    const client = new LocalBrokerClient(broker)
    const dir = mkdtempSync(join(tmpdir(), "agent_bus-steer-"))
    const logPath = join(dir, "wake.log")
    const resumes: boolean[] = []
    const queueFn = async (_t: string, _text: string, resume: boolean) => { resumes.push(resume) }

    // Default nobody: even with global --resume opt-in, no resume.
    await runWakeOnce(client, "codex-main", "thread-1", queueFn, logPath, { resume: true })
    expect(resumes).toEqual([false])
    expect(broker.pendingDeliveries("codex-main")).toEqual([])

    // Policy all: next message resumes.
    broker.setSteeringPolicy("codex-main", "all")
    const m2: BusMessage = { ...m, id: crypto.randomUUID(), body: "wake again" }
    broker.insertMessage(m2, "plugin")
    broker.createDeliveries(m2.id, "ses_a", ["codex-main"])
    await runWakeOnce(client, "codex-main", "thread-1", queueFn, logPath, { resume: true })
    expect(resumes).toEqual([false, true])
    broker.close()
  })
})
