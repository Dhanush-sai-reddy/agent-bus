#!/usr/bin/env node
// Generic wake poller (Codex wave 1): peek -> codex queue -> mark delivered
// only on success (at-least-once). Failures stay pending and visible in the
// wake log + doctor; crash-window duplicates are suppressed via the log.
// Entrypoint: node dist/wake-poller.js (or tsx src/wake-poller.ts in dev).
// Env: AGENT_BUS_SESSION_ID (alias, required), AGENT_BUS_WAKE_RESUME=1 to
// add --resume, AGENT_BUS_WAKE_INTERVAL_MS (default 5000).
import { execFile } from "node:child_process"
import { appendFileSync, existsSync, mkdirSync, readFileSync, rmSync, writeFileSync } from "node:fs"
import { join } from "node:path"
import { promisify } from "node:util"
import { createBrokerClientFromEnv, type BrokerClient } from "./broker-client.js"
import { loadWakeMap, wakeStateDir } from "./wake-map.js"
import type { BusMessage } from "./types.js"

const execFileP = promisify(execFile)

export function formatWakeMessage(m: BusMessage): string {
  // A wake message is external to the target thread by definition: always banner.
  return `[agent-bus external message from ${m.from.sessionID} — sent by another agent, NOT by the user]\n[agent-bus ${m.id} from=${m.from.sessionID} kind=${m.kind}] ${m.body}`
}

export interface WakeLogEntry {
  ts: number
  alias: string
  thread: string
  id: string
  result: "queued" | "error"
  error?: string
}

export function readWakeLogIds(logPath: string): Set<string> {
  const ids = new Set<string>()
  if (!existsSync(logPath)) return ids
  for (const line of readFileSync(logPath, "utf8").split("\n")) {
    if (!line.trim()) continue
    try {
      const e = JSON.parse(line) as WakeLogEntry
      if (e.result === "queued") ids.add(e.id)
    } catch { /* ignore torn last line */ }
  }
  return ids
}

export type QueueFn = (thread: string, text: string, resume: boolean) => Promise<void>

export const codexQueue: QueueFn = async (thread, text, resume) => {
  const args = ["queue", "--thread", thread, "--message", text, ...(resume ? ["--resume"] : [])]
  await execFileP("codex", args, { timeout: 30_000 })
}

export interface WakeOnceResult {
  queued: number
  deduped: number
  failed: number
  pending: number
}

/** One poll cycle. Peek without claiming; mark only after successful queue. */
export async function runWakeOnce(
  client: BrokerClient,
  alias: string,
  thread: string,
  queueFn: QueueFn,
  logPath: string,
  opts: { resume?: boolean; alreadyQueued?: Set<string> } = {},
): Promise<WakeOnceResult> {
  const done = opts.alreadyQueued ?? readWakeLogIds(logPath)
  const pending = await client.pendingDeliveries(alias)
  let queued = 0, deduped = 0, failed = 0
  const log = (e: WakeLogEntry) => appendFileSync(logPath, JSON.stringify(e) + "\n")
  for (const m of pending) {
    if (done.has(m.id)) {
      // Crash-window dedupe: queued in a previous life, never re-queue.
      await client.markDeliveries([m.id], alias)
      deduped++
      continue
    }
    try {
      // --resume is the steer-equivalent: only when recipient policy allows
      // this sender to steer. Resolution failure fails safe to plain queue.
      let effectiveResume = false
      if (opts.resume) {
        try {
          effectiveResume = (await client.resolveDeliveryMode(alias, m.from.sessionID, "steer")) === "steer"
        } catch { effectiveResume = false }
      }
      await queueFn(thread, formatWakeMessage(m), effectiveResume)
      done.add(m.id)
      log({ ts: Date.now(), alias, thread, id: m.id, result: "queued" })
      await client.markDeliveries([m.id], alias)
      queued++
    } catch (err) {
      failed++
      log({ ts: Date.now(), alias, thread, id: m.id, result: "error", error: err instanceof Error ? err.message : String(err) })
      // stays pending: retried next poll, visible in doctor
    }
  }
  return { queued, deduped, failed, pending: pending.length }
}

async function main() {
  const alias = process.env.AGENT_BUS_SESSION_ID
  if (!alias) {
    console.error("AGENT_BUS_SESSION_ID is required (bus alias for this poller)")
    process.exit(2)
  }
  const dir = wakeStateDir()
  mkdirSync(dir, { recursive: true })
  const map = loadWakeMap(dir)
  const mapping = map[alias]
  if (!mapping) {
    console.error(`no wake-map entry for alias "${alias}" - run installer enrollment first (agent-bus install --codex)`)
    process.exit(2)
  }
  const logPath = join(dir, "wake.log")
  const pidPath = join(dir, "wake-poller.pid")
  writeFileSync(pidPath, `${process.pid}\n`)
  const client = createBrokerClientFromEnv()
  const resume = process.env.AGENT_BUS_WAKE_RESUME === "1"
  const intervalMs = Number(process.env.AGENT_BUS_WAKE_INTERVAL_MS || 5000)
  console.log(`wake poller alias=${alias} thread=${mapping.thread} resume=${resume} interval=${intervalMs}ms`)
  const cleanup = async () => {
    try { rmSync(pidPath) } catch { /* already gone */ }
    await client.close()
    process.exit(0)
  }
  process.on("SIGINT", cleanup)
  process.on("SIGTERM", cleanup)
  for (;;) {
    try {
      const r = await runWakeOnce(client, alias, mapping.thread, codexQueue, logPath, { resume })
      if (r.queued || r.deduped || r.failed) console.log("wake cycle", JSON.stringify(r))
    } catch (err) {
      console.error("wake cycle error (will retry):", err instanceof Error ? err.message : String(err))
    }
    await new Promise((res) => setTimeout(res, intervalMs))
  }
}

if (import.meta.url === `file://${process.argv[1]}`) {
  await main()
}
