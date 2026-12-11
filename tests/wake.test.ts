import { mkdtempSync, mkdirSync, readFileSync, writeFileSync, appendFileSync, existsSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { describe, expect, it } from "vitest"
import { Broker } from "../src/broker.js"
import { LocalBrokerClient } from "../src/broker-client.js"
import { listRecentCodexThreads, loadWakeMap, saveWakeMap, wakeMapPath } from "../src/wake-map.js"
import { runWakeOnce } from "../src/wake-poller.js"
import type { BusMessage } from "../src/types.js"

function seed(broker: Broker, body: string): BusMessage {
  broker.upsertSession({ sessionID: "codex-main", agent: "codex" })
  broker.upsertSession({ sessionID: "ses_a" })
  const m: BusMessage = {
    id: crypto.randomUUID(), ts: Date.now(), channel: "default",
    from: { sessionID: "ses_a" }, to: { sessionID: "codex-main" },
    kind: "task", body, delivery: "queue",
  }
  broker.insertMessage(m, "plugin")
  broker.createDeliveries(m.id, "ses_a", ["codex-main"])
  return m
}

describe("wake poller peek->queue->mark", () => {
  it("queues then marks delivered; wake.log records success", async () => {
    const broker = new Broker(":memory:")
    const m = seed(broker, "wake me")
    const dir = mkdtempSync(join(tmpdir(), "agent-bus-wake-"))
    const logPath = join(dir, "wake.log")
    const client = new LocalBrokerClient(broker)
    const seen: string[] = []
    const r = await runWakeOnce(client, "codex-main", "thread-1", async (_t, text) => { seen.push(text) }, logPath)
    expect(r).toMatchObject({ queued: 1, failed: 0 })
    expect(seen[0]).toContain("wake me")
    expect(seen[0]).toContain("[agent-bus")
    expect(broker.pendingDeliveries("codex-main")).toEqual([])
    expect(readFileSync(logPath, "utf8")).toContain(m.id)
    broker.close()
  })

  it("queue failure stays pending (never silent drop) and is logged", async () => {
    const broker = new Broker(":memory:")
    seed(broker, "fragile")
    const dir = mkdtempSync(join(tmpdir(), "agent-bus-wake-"))
    const logPath = join(dir, "wake.log")
    const client = new LocalBrokerClient(broker)
    const r = await runWakeOnce(client, "codex-main", "thread-1", async () => { throw new Error("codex queue boom") }, logPath)
    expect(r).toMatchObject({ queued: 0, failed: 1 })
    expect(broker.pendingDeliveries("codex-main")).toHaveLength(1)
    expect(readFileSync(logPath, "utf8")).toContain("error")
    broker.close()
  })

  it("crash-window dedupe: already-logged message is marked without re-queueing", async () => {
    const broker = new Broker(":memory:")
    const m = seed(broker, "dup check")
    const dir = mkdtempSync(join(tmpdir(), "agent-bus-wake-"))
    const logPath = join(dir, "wake.log")
    appendFileSync(logPath, JSON.stringify({ ts: 1, alias: "codex-main", thread: "thread-1", id: m.id, result: "queued" }) + "\n")
    const client = new LocalBrokerClient(broker)
    let calls = 0
    const r = await runWakeOnce(client, "codex-main", "thread-1", async () => { calls++ }, logPath)
    expect(calls).toBe(0)
    expect(r.deduped).toBe(1)
    expect(broker.pendingDeliveries("codex-main")).toEqual([])
    broker.close()
  })
})

describe("enrollment picker (first-line-only)", () => {
  it("parses session_meta first lines, ignores message content", () => {
    const root = mkdtempSync(join(tmpdir(), "agent-bus-codexsessions-"))
    const day = join(root, "2026/12/11")
    mkdirSync(day, { recursive: true })
    const meta = {
      type: "session_meta",
      payload: { id: "11111111-1111-4111-8111-111111111111", cwd: "/work/a", timestamp: "2026-12-11T00:00:00Z", source: "exec" },
    }
    writeFileSync(
      join(day, "rollout-2026-12-11T00-00-00-11111111-1111-4111-8111-111111111111.jsonl"),
      JSON.stringify(meta) + "\n" + JSON.stringify({ type: "message", payload: { role: "user", content: "SECRET-CONTENT" } }) + "\n",
    )
    const threads = listRecentCodexThreads(root)
    expect(threads).toEqual([expect.objectContaining({ thread: "11111111-1111-4111-8111-111111111111", cwd: "/work/a" })])
    expect(JSON.stringify(threads)).not.toContain("SECRET-CONTENT")
  })
})

describe("wake-map storage", () => {
  it("round-trips save/load idempotently", () => {
    const dir = mkdtempSync(join(tmpdir(), "agent-bus-wakemap-"))
    saveWakeMap({ "codex-main": { thread: "t1", mappedAt: 42 } }, dir)
    expect(loadWakeMap(dir)).toEqual({ "codex-main": { thread: "t1", mappedAt: 42 } })
    expect(existsSync(wakeMapPath(dir))).toBe(true)
  })
})
