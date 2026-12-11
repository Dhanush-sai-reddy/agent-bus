#!/usr/bin/env node
// agent-bus wake installer (Slice 1: Codex host).
// Registers the MCP server with Codex (via Codex's own `codex mcp add`),
// enrolls alias -> thread in wake-map.json, and prints poller instructions.
// Nothing is started for you. Guards: explicit --codex opt-in, timestamped
// backup of codex config before any codex command, idempotent map writes,
// --dry-run prints everything and writes nothing, --uninstall removes ONLY
// our entries. No git required. Node >= 22.13 (node:sqlite for doctor).
import { execFileSync } from "node:child_process"
import { existsSync, mkdirSync, readFileSync, writeFileSync, copyFileSync, rmSync, readdirSync, statSync, openSync, readSync, closeSync, renameSync } from "node:fs"
import { DatabaseSync } from "node:sqlite"
import { homedir } from "node:os"
import { dirname, join, resolve } from "node:path"
import { fileURLToPath } from "node:url"

const HERE = dirname(fileURLToPath(import.meta.url))
const ROOT = resolve(HERE, "..")
const HOME = process.env.HOME || homedir()
const STATE_DIR = process.env.AGENT_BUS_STATE_DIR || join(HOME, ".local/share/opencode/agent-bus")
const WAKE_MAP = join(STATE_DIR, "wake-map.json")
const WAKE_LOG = join(STATE_DIR, "wake.log")
const PIDFILE = join(STATE_DIR, "wake-poller.pid")
const CODEX_CONFIG = join(HOME, ".codex/config.toml")
const CODEX_BIN = process.env.AGENT_BUS_CODEX_BIN || "codex"
const ALIAS_DEFAULT = "codex-main"

function argValue(name, fallback) {
  const i = process.argv.indexOf(name)
  return i >= 0 && process.argv[i + 1] ? process.argv[i + 1] : fallback
}
const has = (name) => process.argv.includes(name)
const DRY = has("--dry-run")

function run(cmd, args, { capture = false } = {}) {
  const printable = `${cmd} ${args.join(" ")}`
  if (DRY) { console.log(`[dry-run] would run: ${printable}`); return "" }
  console.log(`$ ${printable}`)
  try {
    const out = execFileSync(cmd, args, { encoding: "utf8", stdio: capture ? "pipe" : "inherit", timeout: 30000 })
    return out ?? ""
  } catch (e) {
    if (capture) return ""
    throw e
  }
}

function loadMap() {
  if (!existsSync(WAKE_MAP)) return {}
  try { return JSON.parse(readFileSync(WAKE_MAP, "utf8")) } catch { return {} }
}
function saveMap(map) {
  if (DRY) { console.log(`[dry-run] would write ${WAKE_MAP}:`, JSON.stringify(map)); return }
  mkdirSync(STATE_DIR, { recursive: true })
  const tmp = `${WAKE_MAP}.tmp-${process.pid}`
  writeFileSync(tmp, JSON.stringify(map, null, 2) + "\n")
  renameSync(tmp, WAKE_MAP)
}

function listRecentThreads(limit = 5) {
  const dir = join(HOME, ".codex/sessions")
  if (!existsSync(dir)) return []
  const files = []
  const walk = (d) => {
    for (const e of readdirSync(d, { withFileTypes: true })) {
      const p = join(d, e.name)
      if (e.isDirectory()) walk(p)
      else if (e.name.startsWith("rollout-") && e.name.endsWith(".jsonl")) files.push({ path: p, mtime: statSync(p).mtimeMs })
    }
  }
  walk(dir)
  files.sort((a, b) => b.mtime - a.mtime)
  const out = []
  for (const f of files) {
    const fd = openSync(f.path, "r")
    try {
      const buf = Buffer.alloc(65536)
      const n = readSync(fd, buf, 0, buf.length, 0)
      const first = buf.subarray(0, n).toString("utf8").split("\n")[0]
      const parsed = JSON.parse(first)
      if (parsed.type !== "session_meta") continue
      const p = parsed.payload ?? {}
      const thread = p.id ?? p.session_id
      if (!thread) continue
      out.push({ thread, cwd: p.cwd ?? "", startedAt: p.timestamp ?? "", source: p.source ?? p.originator ?? "" })
      if (out.length >= limit) break
    } catch { continue } finally { closeSync(fd) }
  }
  return out
}

function backupCodexConfig() {
  if (!existsSync(CODEX_CONFIG)) { console.log("no existing codex config to back up"); return }
  const bak = `${CODEX_CONFIG}.agent-bus-bak-${new Date().toISOString().replace(/[:.]/g, "-")}`
  if (DRY) { console.log(`[dry-run] would back up ${CODEX_CONFIG} -> ${bak}`); return }
  copyFileSync(CODEX_CONFIG, bak)
  console.log(`backed up codex config -> ${bak}`)
}

function mcpLaunch() {
  const dist = join(ROOT, "dist/mcp-server.js")
  if (existsSync(dist)) return { command: process.execPath, args: [dist] }
  return { command: join(ROOT, "node_modules/.bin/tsx"), args: [join(ROOT, "src/mcp-server.ts")] }
}

function writeAllowlistToLocalDb(alias, senders) {
  if (DRY) { console.log(`[dry-run] would set allowlist for ${alias}: [${senders.join(", ")}]`); return }
  // Local-mode enrollment capture. Remote mode (AGENT_BUS_URL) enforcement
  // lives server-side; set allowlists there via broker RPC/admin - noted, not faked here.
  if (process.env.AGENT_BUS_URL) { console.log("remote broker mode: allowlist not written locally (set server-side)"); return }
  const dbPath = process.env.AGENT_BUS_DB || join(STATE_DIR, "broker.db")
  try {
    const db = new DatabaseSync(dbPath)
    db.exec(`CREATE TABLE IF NOT EXISTS allowlist (recipient_id TEXT NOT NULL, sender_id TEXT NOT NULL, PRIMARY KEY (recipient_id, sender_id));
             CREATE TABLE IF NOT EXISTS trust_policy (recipient_id TEXT PRIMARY KEY, configured_at INTEGER NOT NULL);
             CREATE TABLE IF NOT EXISTS rejections (recipient_id TEXT NOT NULL, sender_id TEXT NOT NULL, message_id TEXT, ts INTEGER NOT NULL);`)
    db.prepare("DELETE FROM allowlist WHERE recipient_id = ?").run(alias)
    const stmt = db.prepare("INSERT OR IGNORE INTO allowlist (recipient_id, sender_id) VALUES (?, ?)")
    for (const s of senders) stmt.run(alias, s)
    // Configured marker even with zero senders: configured-empty = deny-all (distinct from unconfigured allow-all).
    db.prepare("INSERT INTO trust_policy (recipient_id, configured_at) VALUES (?, ?) ON CONFLICT(recipient_id) DO UPDATE SET configured_at = excluded.configured_at").run(alias, Date.now())
    db.close()
    console.log(`allowlist for ${alias}: [${senders.join(", ")}]`)
  } catch (e) {
    console.log(`allowlist write skipped (${e.message}) - map entry still records intent; doctor will warn unprotected until rows exist`)
  }
}

function writeSteeringToLocalDb(alias, mode) {
  if (DRY) { console.log(`[dry-run] would set steering policy ${alias} -> ${mode}`); return }
  if (process.env.AGENT_BUS_URL) { console.log("remote broker mode: steering policy not written locally (set server-side)"); return }
  const dbPath = process.env.AGENT_BUS_DB || join(STATE_DIR, "broker.db")
  try {
    const db = new DatabaseSync(dbPath)
    db.exec("CREATE TABLE IF NOT EXISTS steering_policy (recipient_id TEXT PRIMARY KEY, mode TEXT NOT NULL);")
    db.prepare("INSERT INTO steering_policy (recipient_id, mode) VALUES (?, ?) ON CONFLICT(recipient_id) DO UPDATE SET mode = excluded.mode").run(alias, mode)
    db.close()
    console.log(`steering policy for ${alias}: ${mode}`)
  } catch (e) {
    console.log(`steering policy write skipped (${e.message})`)
  }
}

function install() {
  const alias = argValue("--alias", ALIAS_DEFAULT)
  const allowSenders = argValue("--allow", "").split(",").map((s) => s.trim()).filter(Boolean)
  const steerMode = argValue("--steer", null)
  if (steerMode !== null && !["nobody", "allowlist", "all"].includes(steerMode)) {
    console.error(`invalid --steer "${steerMode}" (expected nobody|allowlist|all)`); process.exit(2)
  }
  let thread = argValue("--thread", null)
  if (!thread) {
    const choices = listRecentThreads(5)
    if (has("--latest") && choices.length) thread = choices[0].thread
    else {
      console.error("no --thread given. Recent Codex threads (pick one with --thread <uuid>):")
      for (const c of choices) console.error(`  ${c.thread}  cwd=${c.cwd}  start=${c.startedAt}  source=${c.source}`)
      process.exit(2)
    }
  }
  console.log(`agent-bus wake install (Codex): alias=${alias} thread=${thread}${DRY ? " [dry-run]" : ""}`)
  backupCodexConfig()
  const launch = mcpLaunch()
  const existing = DRY ? "" : run(CODEX_BIN, ["mcp", "get", "agent-bus"], { capture: true })
  if (existing && existing.includes("agent-bus")) {
    console.log("codex MCP server 'agent-bus' already registered - skipping add (idempotent)")
  } else {
    run(CODEX_BIN, ["mcp", "add", "agent-bus",
      "--env", `AGENT_BUS_SESSION_ID=${alias}`, "--env", "AGENT_BUS_AGENT=codex",
      "--", launch.command, ...launch.args])
  }
  const map = loadMap()
  map[alias] = { thread, mappedAt: Date.now(), ...(allowSenders.length ? { allowSenders } : {}), ...(steerMode ? { steering: steerMode } : {}) }
  saveMap(map)
  if (steerMode) writeSteeringToLocalDb(alias, steerMode)
  // Enrollment always writes the trust-policy marker: configured-empty (no
  // --allow) = deny-all, distinct from never-enrolled unconfigured allow-all.
  writeAllowlistToLocalDb(alias, allowSenders)
  if (!allowSenders.length) console.log("no --allow given: configured-empty = deny-all until senders allowed (doctor shows trust state)")
  console.log(DRY ? `[dry-run] wake-map would update: ${alias} -> ${thread}` : `wake-map updated: ${alias} -> ${thread}`)
  console.log("next: surfaces on next run / resume where daemon supports (wake is queued-into-thread, not live-chat injection)")
  console.log(`start poller: AGENT_BUS_SESSION_ID=${alias} node ${join(ROOT, "dist/wake-poller.js")}  (or tsx src/wake-poller.ts in dev)`)
  console.log(`check: node scripts/install-wake.mjs --doctor`)
}

function uninstall() {
  const alias = argValue("--alias", ALIAS_DEFAULT)
  console.log(`agent-bus wake uninstall (Codex): alias=${alias}${DRY ? " [dry-run]" : ""}`)
  const map = loadMap()
  if (map[alias]) {
    delete map[alias]
    saveMap(map)
    console.log(`removed wake-map entry for ${alias}`)
  } else console.log(`no wake-map entry for ${alias} (nothing to remove)`)
  run(CODEX_BIN, ["mcp", "remove", "agent-bus"])
  if (!DRY && existsSync(PIDFILE)) { console.log(`removing stale pidfile ${PIDFILE} (stop the poller yourself if running)`); rmSync(PIDFILE) }
  console.log("uninstall done: only agent-bus entries removed; your other codex config untouched (backups kept beside config.toml)")
}

function pidAlive(pid) {
  try { process.kill(pid, 0); return true } catch { return false }
}

function doctor() {
  const map = loadMap()
  console.log("agent-bus wake doctor")
  console.log(`state dir: ${STATE_DIR}`)
  let pidStatus = "absent (poller not running)"
  if (existsSync(PIDFILE)) {
    const pid = Number(readFileSync(PIDFILE, "utf8").trim())
    pidStatus = pidAlive(pid) ? `alive (pid ${pid})` : `stale (pid ${pid} dead)`
  }
  console.log(`poller: ${pidStatus}`)
  const aliases = Object.keys(map)
  if (!aliases.length) console.log("wake-map: empty (pull-only for all aliases - run install --codex --thread <uuid>)")
  // pending counts per alias via read-only sqlite when available
  let counts = {}
  let allowlists = {}
  let rejectionCounts = {}
  let policies = {}
  let steeringModes = {}
  try {
    const dbPath = process.env.AGENT_BUS_DB || join(STATE_DIR, "broker.db")
    if (existsSync(dbPath)) {
      const db = new DatabaseSync(dbPath, { readOnly: true })
      for (const [alias] of Object.entries(map)) {
        const row = db.prepare("SELECT COUNT(*) AS n FROM deliveries WHERE delivered_at IS NULL AND session_id = ?").get(alias)
        counts[alias] = row?.n ?? 0
      }
      try {
        for (const [alias] of Object.entries(map)) {
          const rows = db.prepare("SELECT sender_id FROM allowlist WHERE recipient_id = ? ORDER BY sender_id").all(alias)
          allowlists[alias] = rows.map((r) => r.sender_id)
          try { policies[alias] = !!db.prepare("SELECT recipient_id FROM trust_policy WHERE recipient_id = ?").get(alias) } catch { policies[alias] = false }
          try { steeringModes[alias] = db.prepare("SELECT mode FROM steering_policy WHERE recipient_id = ?").get(alias)?.mode ?? null } catch { steeringModes[alias] = null }
          const rej = db.prepare("SELECT COUNT(*) AS n FROM rejections WHERE recipient_id = ?").get(alias)
          rejectionCounts[alias] = rej?.n ?? 0
        }
      } catch { /* trust tables may not exist yet on old DBs */ }
      db.close()
    }
  } catch { /* doctor still useful without counts */ }
  let lastWake = {}
  if (existsSync(WAKE_LOG)) {
    for (const line of readFileSync(WAKE_LOG, "utf8").split("\n")) {
      try { const e = JSON.parse(line); lastWake[e.alias] = e } catch { /* torn line */ }
    }
  }
  for (const alias of aliases) {
    const m = map[alias]
    const hooked = pidStatus.startsWith("alive")
    console.log(`- alias=${alias} sender-alias=${alias} wake-target-thread=${m.thread} mappedAt=${new Date(m.mappedAt).toISOString()}`)
    console.log(`  mode: ${hooked ? "hooked (wake poller alive)" : "pull-only (mapped, poller not running)"} pending=${counts[alias] ?? "?"} lastWake=${lastWake[alias] ? JSON.stringify(lastWake[alias]) : "none"}`)
    const allow = allowlists[alias]
    const senders = allow?.length ? allow : (m.allowSenders ?? [])
    const configured = policies[alias] ?? senders.length > 0
    if (!configured) console.log(`  trust: WARNING unprotected recipient (unconfigured, allow-all) rejected=${rejectionCounts[alias] ?? 0}`)
    else if (!senders.length) console.log(`  trust: configured-empty (deny-all) rejected=${rejectionCounts[alias] ?? 0}`)
    else console.log(`  trust: allowlist=[${senders.join(", ")}] rejected=${rejectionCounts[alias] ?? 0}`)
    const steerMode = steeringModes[alias] ?? m.steering ?? null
    console.log(steerMode ? `  steering: ${steerMode} (configured)` : `  steering: nobody (default)`)
  }
}

const mode = process.argv.includes("--doctor") ? "doctor"
  : process.argv.includes("--uninstall") ? "uninstall" : "install"
if (!has("--codex") && mode !== "doctor") {
  console.error("usage: node scripts/install-wake.mjs --codex [--alias x] [--thread <uuid>|--latest] [--dry-run]")
  console.error("       node scripts/install-wake.mjs --doctor")
  console.error("       node scripts/install-wake.mjs --codex --uninstall [--alias x] [--dry-run]")
  process.exit(2)
}
if (mode === "doctor") doctor()
else if (mode === "uninstall") uninstall()
else install()
