import { execFileSync } from "node:child_process"
import { chmodSync, mkdtempSync, mkdirSync, writeFileSync } from "node:fs"
import { tmpdir } from "node:os"
import { dirname, join } from "node:path"
import { fileURLToPath } from "node:url"
import { DatabaseSync } from "node:sqlite"
import { describe, expect, it } from "vitest"
import { Broker } from "../src/broker.js"
import { formatForAgent } from "../src/delivery.js"
import { pollBrokerDeliveries } from "../src/poller.js"
import type { BusMessage } from "../src/types.js"

function msg(from: string, body = "hi"): BusMessage {
  return {
    id: crypto.randomUUID(), ts: Date.now(), channel: "default",
    from: { sessionID: from }, kind: "task", body, delivery: "queue",
  }
}

describe("broker trust allowlist (delivery creation)", () => {
  it("unlisted sender: no delivery row, rejection recorded, returned in result", () => {
    const b = new Broker(":memory:")
    b.upsertSession({ sessionID: "victim" })
    b.upsertSession({ sessionID: "friend" })
    b.upsertSession({ sessionID: "stranger" })
    b.setAllowlist("victim", ["friend"])
    const m1 = msg("stranger")
    b.insertMessage(m1, "mcp")
    const r1 = b.createDeliveries(m1.id, "stranger", ["victim"])
    expect(r1.created).toEqual([])
    expect(r1.rejected).toEqual(["victim"])
    expect(b.pendingDeliveries("victim")).toEqual([])
    expect(b.rejectionCounts()).toEqual({ victim: 1 })

    const m2 = msg("friend")
    b.insertMessage(m2, "mcp")
    const r2 = b.createDeliveries(m2.id, "friend", ["victim"])
    expect(r2.created).toEqual(["victim"])
    expect(r2.rejected).toEqual([])
    expect(b.pendingDeliveries("victim")).toHaveLength(1)
    b.close()
  })

  it("configured-empty is deny-all, distinct from unconfigured allow-all", () => {
    const b = new Broker(":memory:")
    b.upsertSession({ sessionID: "locked" })
    b.setAllowlist("locked", []) // enrollment with zero trusted senders
    expect(b.getAllowlist("locked")).toEqual([]) // NOT null
    expect(b.getAllowlist("never-configured")).toBeNull()
    const m = msg("anyone")
    b.insertMessage(m, "mcp")
    const r = b.createDeliveries(m.id, "anyone", ["locked"])
    expect(r.created).toEqual([])
    expect(r.rejected).toEqual(["locked"])
    expect(b.rejectionCounts()).toEqual({ locked: 1 })
    b.close()
  })

  it("no allowlist configured = allow-all (doctor warns separately)", () => {
    const b = new Broker(":memory:")
    b.upsertSession({ sessionID: "open-recipient" })
    expect(b.getAllowlist("open-recipient")).toBeNull()
    const m = msg("anyone")
    b.insertMessage(m, "mcp")
    expect(b.createDeliveries(m.id, "anyone", ["open-recipient"]).created).toEqual(["open-recipient"])
    b.close()
  })

  it("delivered messages carry source for banner decisions", () => {
    const b = new Broker(":memory:")
    b.upsertSession({ sessionID: "r" })
    const m = msg("s")
    b.insertMessage(m, "mcp")
    b.createDeliveries(m.id, "s", ["r"])
    expect(b.pendingDeliveries("r")[0].source).toBe("mcp")
    b.close()
  })
})

describe("external banner", () => {
  it("source=mcp gets external banner line; plugin does not", () => {
    const base = msg("peer", "do a thing")
    expect(formatForAgent({ ...base, source: "mcp" })).toContain(
      "[agent_bus external message from peer — sent by another agent, NOT by the user]",
    )
    expect(formatForAgent({ ...base, source: "plugin" })).not.toContain("external message")
    expect(formatForAgent(base)).not.toContain("external message")
  })
})

describe("plugin poller second line", () => {
  it("claimed-but-unlisted sender is NOT appended/prompted; rejection recorded", async () => {
    const b = new Broker(":memory:")
    b.upsertSession({ sessionID: "victim" })
    b.setAllowlist("victim", ["friend"])
    const m = msg("stranger", "inject please")
    b.insertMessage(m, "mcp") // local writer bypassing createDeliveries enforcement
    b.createDeliveries(m.id, "friend", ["victim"]) // sender allowed at creation; message.from is stranger (bypass simulation for poller second line)
    const appended: BusMessage[] = []
    let prompted = 0
    await pollBrokerDeliveries({
      broker: b,
      inbox: { append: async (_s: string, mm: BusMessage) => { appended.push(mm) } } as any,
      deliverPending: async () => { prompted++ },
      sessions: ["victim"],
    })
    expect(appended).toEqual([])
    expect(prompted).toBe(0)
    expect(b.rejectionCounts()).toEqual({ victim: 1 })
    b.close()
  })
})

describe("installer --allow enrollment", () => {
  it("writes allowlist rows + doctor shows trust status", () => {
    const here = dirname(fileURLToPath(import.meta.url))
    const script = join(here, "..", "scripts/install-wake.mjs")
    const home = mkdtempSync(join(tmpdir(), "agent_bus-trustinst-"))
    const bin = join(home, "bin"); mkdirSync(bin, { recursive: true })
    mkdirSync(join(home, ".codex"), { recursive: true })
    writeFileSync(join(home, ".codex/config.toml"), 'model = "x"\n')
    const stub = join(bin, "codex")
    writeFileSync(stub, `#!/bin/sh\nif [ "$1" = mcp ] && [ "$2" = get ]; then exit 1; fi\nexit 0\n`)
    chmodSync(stub, 0o755)
    const stateDir = join(home, ".local/share/opencode/agent_bus")
    const dbPath = join(stateDir, "broker.db")
    const env = { ...process.env, HOME: home, PATH: `${bin}:${process.env.PATH}`, AGENT_BUS_STATE_DIR: stateDir, AGENT_BUS_DB: dbPath }
    const run = (args: string[]) => execFileSync(process.execPath, [script, ...args], { env, encoding: "utf8" })
    const thread = "22222222-2222-4222-8222-222222222222"
    run(["--codex", "--alias", "codex-main", "--thread", thread, "--allow", "ses_a,ses_b"])
    const db = new DatabaseSync(dbPath, { readOnly: true })
    const rows = db.prepare("SELECT sender_id FROM allowlist WHERE recipient_id = 'codex-main' ORDER BY sender_id").all() as any[]
    db.close()
    expect(rows.map((r) => r.sender_id)).toEqual(["ses_a", "ses_b"])
    const doctor = run(["--doctor"])
    expect(doctor).toContain("trust: allowlist=[ses_a, ses_b]")
  })
})
