import { execFileSync } from "node:child_process"
import { chmodSync, existsSync, mkdtempSync, mkdirSync, readdirSync, readFileSync, writeFileSync } from "node:fs"
import { tmpdir } from "node:os"
import { dirname, join } from "node:path"
import { fileURLToPath } from "node:url"
import { describe, expect, it } from "vitest"

const here = dirname(fileURLToPath(import.meta.url))
const script = join(here, "..", "scripts/install-wake.mjs")
const THREAD = "11111111-1111-4111-8111-111111111111"

function setupHome() {
  const home = mkdtempSync(join(tmpdir(), "agent-bus-installer-"))
  const bin = join(home, "bin")
  mkdirSync(bin, { recursive: true })
  mkdirSync(join(home, ".codex"), { recursive: true })
  const configPath = join(home, ".codex/config.toml")
  writeFileSync(configPath, 'model = "user-key-must-survive"\n')
  const stubLog = join(home, "codex-calls.log")
  const stub = join(bin, "codex")
  writeFileSync(stub, `#!/bin/sh\necho "$@" >> "${stubLog}"\nif [ "$1" = mcp ] && [ "$2" = get ]; then exit 1; fi\nexit 0\n`)
  chmodSync(stub, 0o755)
  const env = {
    ...process.env,
    HOME: home,
    PATH: `${bin}:${process.env.PATH}`,
    AGENT_BUS_STATE_DIR: join(home, ".local/share/opencode/agent-bus"),
    CODEX_STUB_LOG: stubLog,
  }
  const run = (args: string[]) =>
    execFileSync(process.execPath, [script, ...args], { env, encoding: "utf8" })
  return { home, configPath, stubLog, env, run }
}

describe("wake installer (stubbed codex)", () => {
  it("install: backs up config, registers MCP via codex, writes wake-map", () => {
    const { home, configPath, stubLog, run } = setupHome()
    const out = run(["--codex", "--alias", "codex-main", "--thread", THREAD])
    expect(out).toContain("wake-map updated")
    const calls = readFileSync(stubLog, "utf8")
    expect(calls).toContain("mcp add agent-bus")
    expect(calls).toContain("AGENT_BUS_SESSION_ID=codex-main")
    // user config intact + a backup exists
    expect(readFileSync(configPath, "utf8")).toContain("user-key-must-survive")
    const backups = readdirSync(join(home, ".codex")).filter((f) => f.includes("agent-bus-bak"))
    expect(backups.length).toBeGreaterThan(0)
    const map = JSON.parse(readFileSync(join(home, ".local/share/opencode/agent-bus/wake-map.json"), "utf8"))
    expect(map["codex-main"].thread).toBe(THREAD)
  })

  it("re-install is idempotent on the wake-map (same single entry)", () => {
    const { home, run } = setupHome()
    run(["--codex", "--alias", "codex-main", "--thread", THREAD])
    run(["--codex", "--alias", "codex-main", "--thread", THREAD])
    const map = JSON.parse(readFileSync(join(home, ".local/share/opencode/agent-bus/wake-map.json"), "utf8"))
    expect(Object.keys(map)).toEqual(["codex-main"])
    expect(map["codex-main"].thread).toBe(THREAD)
  })

  it("--dry-run writes nothing", () => {
    const { home, run } = setupHome()
    const out = run(["--codex", "--alias", "codex-main", "--thread", THREAD, "--dry-run"])
    expect(out).toContain("[dry-run]")
    expect(existsSync(join(home, ".local/share/opencode/agent-bus/wake-map.json"))).toBe(false)
  })

  it("uninstall removes only our map entry + calls codex mcp remove; user config intact", () => {
    const { home, configPath, stubLog, run } = setupHome()
    run(["--codex", "--alias", "codex-main", "--thread", THREAD])
    run(["--codex", "--uninstall", "--alias", "codex-main"])
    expect(readFileSync(stubLog, "utf8")).toContain("mcp remove agent-bus")
    const map = JSON.parse(readFileSync(join(home, ".local/share/opencode/agent-bus/wake-map.json"), "utf8"))
    expect(map["codex-main"]).toBeUndefined()
    expect(readFileSync(configPath, "utf8")).toContain("user-key-must-survive")
  })

  it("doctor reports mapped alias + pull-only when poller absent", () => {
    const { run } = setupHome()
    run(["--codex", "--alias", "codex-main", "--thread", THREAD])
    const out = run(["--doctor"])
    expect(out).toContain("alias=codex-main")
    expect(out).toContain(THREAD)
    expect(out).toContain("pull-only")
  })
})
