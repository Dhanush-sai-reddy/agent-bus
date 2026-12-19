import type { Server } from "node:http"
import { DatabaseSync } from "node:sqlite"
import { mkdtempSync } from "node:fs"
import { tmpdir } from "node:os"
import { join } from "node:path"
import { afterEach, describe, expect, it } from "vitest"
import { Broker } from "../src/broker.js"
import { RemoteBrokerClient } from "../src/broker-client.js"
import { createBrokerServer } from "../src/broker-server.js"
import type { BusMessage } from "../src/types.js"

function taskMsg(id: string, from = "ses_a"): BusMessage {
  return {
    id, ts: Date.now(), channel: "default", from: { sessionID: from },
    kind: "task", body: "do the thing", delivery: "queue",
  }
}

describe("Slice 2 ownership lifecycle (broker)", () => {
  it("task auto-created unclaimed on insert; atomic claim single-owner", () => {
    const b = new Broker(":memory:")
    b.insertMessage(taskMsg("t1"), "plugin")
    expect(b.listTasks()).toEqual([expect.objectContaining({ taskID: "t1", state: "unclaimed", ownerID: null })])
    expect(b.claimTask("t1", "worker-1").ok).toBe(true)
    const loser = b.claimTask("t1", "worker-2")
    expect(loser.ok).toBe(false)
    expect(loser.error).toContain("worker-1")
    expect(b.listTasks({ ownerID: "worker-1" })).toHaveLength(1)
    b.close()
  })

  it("complete/fail only by owner; terminal states reject further transitions", () => {
    const b = new Broker(":memory:")
    b.insertMessage(taskMsg("t1"), "plugin")
    b.claimTask("t1", "worker-1")
    expect(b.completeTask("t1", "worker-2", "nope").ok).toBe(false)
    expect(b.completeTask("t1", "worker-1", "done result").ok).toBe(true)
    expect(b.claimTask("t1", "worker-2").ok).toBe(false)
    expect(b.failTask("t1", "worker-1").ok).toBe(false)
    b.insertMessage(taskMsg("t2"), "plugin")
    b.claimTask("t2", "worker-1")
    expect(b.failTask("t2", "worker-1").ok).toBe(true)
    b.close()
  })

  it("steal requires configured coordinator; no silent takeover", () => {
    const b = new Broker(":memory:")
    b.insertMessage(taskMsg("t1"), "plugin")
    b.claimTask("t1", "stuck-worker")
    expect(b.stealTask("t1", "anyone", "rescuer").ok).toBe(false) // no coordinator configured
    b.setCoordinator("coord-1")
    expect(b.stealTask("t1", "not-coord", "rescuer").ok).toBe(false)
    expect(b.stealTask("t1", "coord-1", "rescuer").ok).toBe(true)
    expect(b.listTasks({ ownerID: "rescuer" })).toHaveLength(1)
    expect(b.getCoordinator()).toBe("coord-1")
    b.close()
  })

  it("unknown task claim errors cleanly", () => {
    const b = new Broker(":memory:")
    expect(b.claimTask("nope", "w").ok).toBe(false)
    b.close()
  })

  it("expired-lease task is reclaimable by anyone; live lease blocks", () => {
    const path = join(mkdtempSync(join(tmpdir(), "agent_bus-lease-")), "broker.db")
    const b = new Broker(path)
    b.insertMessage(taskMsg("t1"), "plugin")
    b.claimTask("t1", "worker-1")
    // live lease: others blocked
    expect(b.claimTask("t1", "worker-2").ok).toBe(false)
    // simulate owner death: expire the lease via a second connection
    const raw = new DatabaseSync(path)
    raw.prepare("UPDATE tasks SET lease_expires_at = ? WHERE task_id = 't1'").run(Date.now() - 1000)
    raw.close()
    const reclaim = b.claimTask("t1", "worker-2")
    expect(reclaim.ok).toBe(true)
    expect(reclaim.owner).toBe("worker-2")
    // dead owner lost control; new owner completes
    expect(b.completeTask("t1", "worker-1", "too late").ok).toBe(false)
    expect(b.completeTask("t1", "worker-2", "done").ok).toBe(true)
    b.close()
  })
})

describe("per-peer tokens (remote parity + revocation)", () => {
  let server: Server | undefined
  let broker: Broker
  afterEach(async () => {
    await new Promise<void>((r) => (server ? server.close(() => r()) : r()))
    broker?.close()
  })

  async function start(): Promise<string> {
    broker = new Broker(":memory:")
    server = createBrokerServer(broker, { token: "master-tok" })
    await new Promise<void>((r) => server!.listen(0, "127.0.0.1", r))
    return `http://127.0.0.1:${(server.address() as { port: number }).port}`
  }

  it("peer token works for data RPCs, revoked token dies, admin needs shared token", async () => {
    const url = await start()
    const admin = new RemoteBrokerClient(url, "master-tok")
    const peerToken = await admin.createPeerToken("codex-main")
    expect(peerToken).toContain("abp_")
    expect(await admin.revokePeerToken("ghost")).toBe(false)

    const peer = new RemoteBrokerClient(url, "master-tok", peerToken)
    await peer.upsertSession({ sessionID: "codex-main", agent: "codex" })
    expect((await peer.listSessions()).map((s) => s.sessionID)).toContain("codex-main")
    // admin-only method via peer token -> 403 surfaced as rpc error
    await expect(peer.setAllowlist("victim", ["x"])).rejects.toThrow(/403/)

    expect(await admin.revokePeerToken("codex-main")).toBe(true)
    await expect(peer.listSessions()).rejects.toThrow(/401/)

    // shared (pair) token still works after revocation
    expect((await admin.listSessions()).length).toBeGreaterThan(0)
  })

  it("ownership lifecycle over RPC matches local semantics", async () => {
    const url = await start()
    const remote = new RemoteBrokerClient(url, "master-tok")
    await remote.upsertSession({ sessionID: "w1" })
    await remote.upsertSession({ sessionID: "w2" })
    await remote.insertMessage(taskMsg("rt1"), "mcp")
    expect((await remote.listTasks()).map((t) => t.taskID)).toEqual(["rt1"])
    expect((await remote.claimTask("rt1", "w1")).ok).toBe(true)
    expect((await remote.claimTask("rt1", "w2")).ok).toBe(false)
    expect((await remote.completeTask("rt1", "w2", "no")).ok).toBe(false)
    expect((await remote.completeTask("rt1", "w1", "done")).ok).toBe(true)
  })
})
