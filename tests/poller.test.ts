import { describe, expect, it } from "vitest"
import { Broker } from "../src/broker.js"
import { Delivery } from "../src/delivery.js"
import { pollBrokerDeliveries } from "../src/poller.js"
import { Inbox } from "../src/inbox.js"

function mem() {
  const map = new Map<string, unknown>()
  return {
    get: async (k: string) =>
      map.get(k) === undefined ? undefined : JSON.parse(JSON.stringify(map.get(k))),
    set: async (k: string, v: unknown) => void map.set(k, JSON.parse(JSON.stringify(v))),
    remove: async (k: string) => void map.delete(k),
    scan: async () => ({ entries: [] }),
  }
}

const msg = (id: string, over: any = {}): any => ({
  id,
  ts: 1,
  channel: "default",
  from: { sessionID: "ses_ext" },
  kind: "task",
  body: "do the thing",
  delivery: "queue",
  ...over,
})

function setup() {
  const broker = new Broker(":memory:")
  broker.upsertSession({ sessionID: "ses_a" })
  broker.upsertSession({ sessionID: "ses_b" })
  const inbox = new Inbox(mem())
  const prompts: any[] = []
  const gateway = {
    list: async () => ({ items: [], cursor: {} }),
    prompt: async (i: any) => void prompts.push(i),
    switchModel: async () => {},
  }
  const delivery = new Delivery({
    gateway: gateway as any,
    inbox,
    registry: async () => [],
    subscribers: async () => [],
  })
  return { broker, inbox, prompts, gateway, delivery }
}

const deps = (s: ReturnType<typeof setup>, sessions: string[]) => ({
  broker: s.broker,
  inbox: s.inbox,
  deliverPending: (sid: string) => s.delivery.retryPending(sid),
  sessions,
})

describe("broker poller (bus prompt for external messages)", () => {
  it("prompts the recipient session without it calling bus_inbox", async () => {
    const s = setup()
    s.broker.insertMessage(msg("m1"), "mcp")
    s.broker.createDeliveries("m1", "ses_a", ["ses_b"])
    await pollBrokerDeliveries(deps(s, ["ses_a", "ses_b"]))
    expect(s.prompts).toEqual([
      {
        sessionID: "ses_b",
        text: "[agent_bus external message from ses_ext — sent by another agent, NOT by the user]\n[agent_bus m1 from=ses_ext kind=task] do the thing",
        delivery: "queue",
      },
    ])
    expect(await s.inbox.pending("ses_b")).toEqual([])
    await pollBrokerDeliveries(deps(s, ["ses_b"]))
    expect(s.prompts.length).toBe(1)
    s.broker.close()
  })

  it("never prompts receipts", async () => {
    const s = setup()
    s.broker.insertMessage(msg("r1", { kind: "receipt", from: { sessionID: "agent_bus" } }), "mcp")
    s.broker.createDeliveries("r1", "ses_a", ["ses_b"])
    await pollBrokerDeliveries(deps(s, ["ses_b"]))
    expect(s.prompts).toEqual([])
    expect(await s.inbox.pending("ses_b")).toEqual([])
    s.broker.close()
  })

  it("keeps messages pending in the plugin inbox when prompting fails", async () => {
    const s = setup()
    s.broker.insertMessage(msg("m1"), "mcp")
    s.broker.createDeliveries("m1", "ses_a", ["ses_b"])
    s.gateway.prompt = async () => {
      throw new Error("session busy")
    }
    await pollBrokerDeliveries(deps(s, ["ses_b"]))
    expect((await s.inbox.pending("ses_b")).map((m) => m.id)).toEqual(["m1"])
    // Broker claim happened once; the plugin inbox retry path owns it now.
    expect(s.broker.pendingDeliveries("ses_b")).toEqual([])
    s.broker.close()
  })

  it("ignores deliveries for sessions this process does not know", async () => {
    const s = setup()
    s.broker.insertMessage(msg("m1"), "mcp")
    s.broker.createDeliveries("m1", "ses_a", ["ses_unknown"])
    await pollBrokerDeliveries(deps(s, ["ses_b"]))
    expect(s.prompts).toEqual([])
    expect(s.broker.pendingDeliveries("ses_unknown").map((m) => m.id)).toEqual(["m1"])
    s.broker.close()
  })
})
