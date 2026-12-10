import { afterEach, describe, expect, it } from "vitest"
import type { Server } from "node:http"
import { Broker } from "../src/broker.js"
import { createWebServer } from "../src/web.js"

let server: Server | undefined

afterEach(async () => {
  await new Promise<void>((resolve) => {
    if (!server) return resolve()
    server.close(() => resolve())
    server = undefined
  })
})

async function listen(broker: Broker, token?: string) {
  server = createWebServer(broker, { token })
  await new Promise<void>((resolve) => server!.listen(0, "127.0.0.1", resolve))
  return `http://127.0.0.1:${(server.address() as any).port}`
}

function seeded() {
  const broker = new Broker(":memory:")
  broker.upsertSession({ sessionID: "ses_a", agent: "build", title: "Alpha", model: "groq/x" }, Date.now())
  broker.upsertSession({ sessionID: "ses_old", agent: "build", title: "Ancient" }, 1000)
  broker.upsertSubscription("workers", "ses_a", true)
  broker.insertMessage(
    {
      id: "m1",
      ts: 2000,
      channel: "workers",
      from: { sessionID: "ses_a" },
      kind: "task",
      body: "hello <script>alert(1)</script>",
      delivery: "queue",
    },
    "plugin",
  )
  return broker
}

describe("web dashboard", () => {
  it("serves a page with the dashboard shell", async () => {
    const base = await listen(seeded())
    const res = await fetch(`${base}/`)
    expect(res.status).toBe(200)
    const html = await res.text()
    expect(html).toContain("<title>Agent Bus</title>")
    expect(html).toContain("agent-bus")
    expect(html).toContain("/api/state")
  })

  it("returns broker state as JSON", async () => {
    const base = await listen(seeded())
    const res = await fetch(`${base}/api/state`)
    expect(res.status).toBe(200)
    const state = await res.json()
    expect(state.sessions).toEqual([
      expect.objectContaining({ sessionID: "ses_a", agent: "build", title: "Alpha" }),
    ])
    expect(state.messages).toHaveLength(1)
    expect(state.messages[0]).toMatchObject({ id: "m1", channel: "workers", body: expect.stringContaining("hello") })
    expect(state.subscriptions).toEqual([{ channel: "workers", sessionID: "ses_a" }])
    expect(state.counts).toMatchObject({ sessions: 2, messages: 1 })
  })

  it("requires the token when one is configured", async () => {
    const base = await listen(seeded(), "sekret")
    expect((await fetch(`${base}/api/state`)).status).toBe(401)
    const okRes = await fetch(`${base}/api/state`, { headers: { "x-agent-bus-token": "sekret" } })
    expect(okRes.status).toBe(200)
    expect((await fetch(`${base}/api/state?token=wrong`)).status).toBe(401)
  })

  it("404s unknown routes", async () => {
    const base = await listen(seeded())
    expect((await fetch(`${base}/nope`)).status).toBe(404)
  })
})
