import { describe, expect, it } from "vitest"
import { Broker } from "../src/broker.js"

const msg = (id: string, over: any = {}): any => ({
  id,
  ts: 1000,
  channel: "workers",
  from: { sessionID: "ses_a" },
  kind: "task",
  body: "do it",
  delivery: "queue",
  ...over,
})

describe("Broker", () => {
  it("upserts sessions and lists newest first", () => {
    const b = new Broker(":memory:")
    b.upsertSession({ sessionID: "ses_a", agent: "build", title: "A" }, 100)
    b.upsertSession({ sessionID: "ses_b", agent: "review", title: "B" }, 200)
    b.upsertSession({ sessionID: "ses_a", title: "A renamed" }, 300)
    const sessions = b.listSessions()
    expect(sessions.map((s) => s.sessionID)).toEqual(["ses_a", "ses_b"])
    expect(sessions[0]).toMatchObject({ agent: "build", title: "A renamed", seenAt: 300 })
    b.close()
  })

  it("keeps known fields when an upsert omits them", () => {
    const b = new Broker(":memory:")
    b.upsertSession({ sessionID: "ses_a", agent: "build", model: "groq/x" }, 100)
    b.upsertSession({ sessionID: "ses_a", title: "T" }, 200)
    expect(b.listSessions()[0]).toMatchObject({ agent: "build", model: "groq/x", title: "T" })
    b.close()
  })

  it("stores messages and reads channel history newest-last", () => {
    const b = new Broker(":memory:")
    b.insertMessage(msg("m1"), "plugin")
    b.insertMessage(msg("m2", { channel: "other" }), "mcp")
    b.insertMessage(msg("m3"), "plugin")
    expect(b.history("workers").map((m) => m.id)).toEqual(["m1", "m3"])
    expect(b.history("workers", 1).map((m) => m.id)).toEqual(["m3"])
    expect(b.recentMessages(2).map((m) => m.id)).toEqual(["m3", "m2"])
    b.close()
  })

  it("round-trips the full message payload", () => {
    const b = new Broker(":memory:")
    const m = msg("m1", { to: { agent: "review" }, model: "groq/openai/gpt-oss-120b", replyTo: "m0" })
    b.insertMessage(m, "mcp")
    expect(b.history("workers")[0]).toEqual({ ...m, source: "mcp" })
    b.close()
  })

  it("tracks subscriptions", () => {
    const b = new Broker(":memory:")
    b.upsertSubscription("workers", "ses_b", true)
    b.upsertSubscription("workers", "ses_c", true)
    expect(b.subscribers("workers")).toEqual(["ses_b", "ses_c"])
    b.upsertSubscription("workers", "ses_b", false)
    expect(b.subscribers("workers")).toEqual(["ses_c"])
    b.close()
  })

  it("resolves recipients by session, agent, and channel", () => {
    const b = new Broker(":memory:")
    b.upsertSession({ sessionID: "ses_a", agent: "build" }, 1)
    b.upsertSession({ sessionID: "ses_b", agent: "review" }, 2)
    b.upsertSession({ sessionID: "ses_c", agent: "review" }, 3)
    b.upsertSubscription("workers", "ses_c", true)
    expect(b.resolve({ to: { sessionID: "ses_b" }, channel: "workers" })).toEqual(["ses_b"])
    expect(b.resolve({ to: { sessionID: "ses_nope" }, channel: "workers" })).toEqual([])
    expect(b.resolve({ to: { agent: "review" }, channel: "workers" })).toEqual(["ses_b", "ses_c"])
    expect(b.resolve({ channel: "workers" })).toEqual(["ses_c"])
    b.close()
  })

  it("queues deliveries and claims them exactly once", () => {
    const b = new Broker(":memory:")
    b.insertMessage(msg("m1"), "mcp")
    b.createDeliveries("m1", "ses_a", ["ses_b", "ses_c"])
    expect(b.pendingDeliveries("ses_b").map((m) => m.id)).toEqual(["m1"])
    b.markDeliveries(["m1"], "ses_b")
    expect(b.pendingDeliveries("ses_b")).toEqual([])
    expect(b.pendingDeliveries("ses_c").map((m) => m.id)).toEqual(["m1"])
    b.close()
  })

  it("deletes sessions", () => {
    const b = new Broker(":memory:")
    b.upsertSession({ sessionID: "ses_a" }, 1)
    b.deleteSession("ses_a")
    expect(b.listSessions()).toEqual([])
    b.close()
  })

  it("lists only sessions seen within the active window", () => {
    const b = new Broker(":memory:")
    b.upsertSession({ sessionID: "ses_new" }, 10_000)
    b.upsertSession({ sessionID: "ses_old" }, 1_000)
    expect(b.listActiveSessions(5_000, 12_000).map((s) => s.sessionID)).toEqual(["ses_new"])
    expect(b.listSessions().map((s) => s.sessionID)).toEqual(["ses_new", "ses_old"])
    b.close()
  })

  it("claims deliveries exactly once, atomically", () => {
    const b = new Broker(":memory:")
    b.insertMessage(msg("m1"), "mcp")
    b.insertMessage(msg("m2"), "mcp")
    b.createDeliveries("m1", "ses_a", ["ses_b"])
    b.createDeliveries("m2", "ses_a", ["ses_b", "ses_c"])
    expect(b.claimDeliveries("ses_b").map((m) => m.id)).toEqual(["m1", "m2"])
    expect(b.claimDeliveries("ses_b")).toEqual([])
    expect(b.pendingDeliveries("ses_c").map((m) => m.id)).toEqual(["m2"])
    b.close()
  })

  it("reports counts", () => {
    const b = new Broker(":memory:")
    b.upsertSession({ sessionID: "ses_a" }, 1)
    b.insertMessage(msg("m1"), "mcp")
    b.createDeliveries("m1", "ses_a", ["ses_b"])
    expect(b.counts()).toEqual({ sessions: 1, messages: 1, pendingDeliveries: 1 })
    b.close()
  })
})
