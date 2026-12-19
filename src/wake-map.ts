// Wake-map: bus alias -> enrolled Codex thread. Enrollment is explicit
// (user picks a thread); the poller never guesses a target thread.
import { closeSync, existsSync, mkdirSync, openSync, readSync, readdirSync, readFileSync, renameSync, statSync, writeFileSync } from "node:fs"
import { homedir } from "node:os"
import { dirname, join } from "node:path"

export interface WakeMapping {
  thread: string
  mappedAt: number
  /** Sender allowlist captured at enrollment (receive-side trust). */
  allowSenders?: string[]
}
export type WakeMap = Record<string, WakeMapping>

export interface CodexThreadChoice {
  thread: string
  cwd: string
  startedAt: string
  source: string
}

/** Same local-state dir as broker.db — one home for agent_bus state. */
export function wakeStateDir(): string {
  return process.env.AGENT_BUS_STATE_DIR ?? join(homedir(), ".local/share/opencode/agent_bus")
}

export function wakeMapPath(dir: string = wakeStateDir()): string {
  return join(dir, "wake-map.json")
}

export function loadWakeMap(dir: string = wakeStateDir()): WakeMap {
  const path = wakeMapPath(dir)
  if (!existsSync(path)) return {}
  try {
    return JSON.parse(readFileSync(path, "utf8")) as WakeMap
  } catch {
    return {}
  }
}

export function saveWakeMap(map: WakeMap, dir: string = wakeStateDir()): void {
  mkdirSync(dir, { recursive: true })
  const path = wakeMapPath(dir)
  const tmp = `${path}.tmp-${process.pid}`
  writeFileSync(tmp, JSON.stringify(map, null, 2) + "\n")
  renameSync(tmp, path)
}

/**
 * Recent Codex threads for the enrollment picker. Reads ONLY the first
 * line of each rollout file (session_meta) — message content is never read.
 */
export function listRecentCodexThreads(
  sessionsDir: string = join(homedir(), ".codex/sessions"),
  limit = 10,
): CodexThreadChoice[] {
  if (!existsSync(sessionsDir)) return []
  const files: { path: string; mtime: number }[] = []
  const walk = (d: string) => {
    for (const e of readdirSync(d, { withFileTypes: true })) {
      const p = join(d, e.name)
      if (e.isDirectory()) walk(p)
      else if (e.name.startsWith("rollout-") && e.name.endsWith(".jsonl")) {
        files.push({ path: p, mtime: statSync(p).mtimeMs })
      }
    }
  }
  walk(sessionsDir)
  files.sort((a, b) => b.mtime - a.mtime)
  const out: CodexThreadChoice[] = []
  for (const f of files.slice(0, Math.max(limit * 3, limit))) {
    const fd = openSync(f.path, "r")
    try {
      const buf = Buffer.alloc(65536)
      const n = readSync(fd, buf, 0, buf.length, 0)
      const firstLine = buf.subarray(0, n).toString("utf8").split("\n")[0]
      const parsed = JSON.parse(firstLine) as { type?: string; payload?: Record<string, unknown> }
      if (parsed.type !== "session_meta") continue
      const p = parsed.payload ?? {}
      const thread = (p.id ?? p.session_id) as string | undefined
      if (!thread) continue
      out.push({
        thread,
        cwd: String(p.cwd ?? ""),
        startedAt: String(p.timestamp ?? ""),
        source: String(p.source ?? p.originator ?? ""),
      })
      if (out.length >= limit) break
    } catch {
      continue
    } finally {
      closeSync(fd)
    }
  }
  return out
}

export function stateDirFor(path: string): string {
  return dirname(path)
}
