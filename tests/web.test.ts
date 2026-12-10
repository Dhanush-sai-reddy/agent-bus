import type { Server } from "node:http"
import { afterEach, describe, expect, it } from "vitest"
import { Broker } from "../src/broker.js"
import { createWebServer } from "../src/web.js"

let server: Server | undefined
let broker: Broker

async function start(token = ""): Promise<string> {
  broker = new Broker(":memory:")
  broker.upsertSession({ sessionID: "ses_a", agent: "codex", title: "Alpha" })
  broker.insertMessage(
    { id: "m1", ts: Date.now(), channel: "default", from: { sessionID: "ses_a" }, kind: "task", body: "hello dash", delivery: "queue" },
    "mcp",
  )
  broker.upsertSubscription("workers", "ses_a", true)
  server = createWebServer(broker, { token })
  await new Promise<void>((r) => server!.listen(0, "127.0.0.1", r))
  const addr = server.address() as { port: number }
  return `http://127.0.0.1:${addr.port}`
}

afterEach(async () => {
  await new Promise<void>((r) => (server ? server.close(() => r()) : r()))
  broker?.close()
})

describe("web dashboard (read-only)", () => {
  it("serves state: sessions, latest messages, subscriptions, counts", async () => {
    const base = await start()
    const res = await fetch(`${base}/api/state`)
    expect(res.status).toBe(200)
    const s = await res.json()
    expect(s.sessions.map((x: any) => x.sessionID)).toContain("ses_a")
    expect(s.messages.map((m: any) => m.body)).toContain("hello dash")
    expect(s.subscriptions).toEqual([{ channel: "workers", sessionID: "ses_a" }])
    expect(s.counts.messages).toBe(1)
  })

  it("serves the single-page UI at /", async () => {
    const base = await start()
    const html = await (await fetch(`${base}/`)).text()
    expect(html).toContain("<title>agent-bus</title>")
    expect(html).toContain("/api/state")
  })

  it("requires token when configured (header or query), 401 otherwise", async () => {
    const base = await start("secret1")
    expect((await fetch(`${base}/api/state`)).status).toBe(401)
    expect((await fetch(`${base}/api/state`, { headers: { "x-agent-bus-token": "secret1" } })).status).toBe(200)
    expect((await fetch(`${base}/api/state?token=secret1`)).status).toBe(200)
    expect((await fetch(`${base}/api/state?token=wrong`)).status).toBe(401)
  })

  it("is read-only: non-GET rejected", async () => {
    const base = await start()
    expect((await fetch(`${base}/api/state`, { method: "POST" })).status).toBe(405)
    expect((await fetch(`${base}/nope`)).status).toBe(404)
  })
})
