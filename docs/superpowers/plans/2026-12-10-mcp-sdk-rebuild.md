# MCP SDK Rebuild Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace the hand-rolled JSON-RPC MCP server (`handleRpc` in `src/mcp.ts`) with the official `@modelcontextprotocol/sdk` `McpServer` + `StdioServerTransport`, keeping the SQLite broker core and all six tool names/texts, so Codex and Claude Code connect natively.

**Architecture:** `src/mcp.ts` becomes a factory, `createAgentBusMcpServer(broker, opts)`, that registers the same six tools on an `McpServer` with zod input shapes; handler bodies are the existing broker logic from `callTool`, unchanged. `src/mcp-server.ts` shrinks to: open broker → build server → `connect(new StdioServerTransport())` → close on signals. Protocol negotiation, validation errors, and shutdown semantics move to the SDK.

**Tech Stack:** TypeScript (Node 26, `node:sqlite` broker unchanged), `@modelcontextprotocol/sdk` 1.32.2 (`McpServer`, `StdioServerTransport`, `InMemoryTransport`), `zod` 4.6.7, `tsx` runner, vitest.

**Spec:** `docs/superpowers/specs/2026-12-10-agent-bus-broker-mcp-web-design.md` — this plan supersedes only its "hand-rolled MCP JSON-RPC instead of SDK" builder call. Everything else in that spec (broker schema, pull bridge, poller prompting, no-web) stands.

## Global Constraints

- Keep the broker core (`src/broker.ts`: sessions/messages/subscriptions/deliveries) and tool names/texts unchanged: `bus_register`, `bus_peers`, `bus_send`, `bus_inbox`, `bus_subscribe`, `bus_unsubscribe`.
- Identity: per-call `sessionID` argument wins; fallback is `opts.defaultSessionID`, then `process.env.AGENT_BUS_SESSION_ID` (with `AGENT_BUS_AGENT` as the default agent name for registration). Neither present ⇒ tool error `error: sessionID is required`, never a hang or crash. Recipient resolution is exact-id first, then agent name — no `ses_` prefix heuristic in the MCP layer (probe v2 finding).
- Honest framing stays: external→OpenCode pushes via the plugin poller; OpenCode→external is pull-only via `bus_inbox` (inherent to MCP — a server cannot inject a prompt into a client's model context). Docs must keep saying this.
- No web dashboard. No new tools. No broker schema changes.
- Timing: SDK rebuild implemented early by user override (2026-12-10, commit `594ef6e`). Round 2 event build is now locked to option (c) by user decision: cross-machine broker transport — authenticated network broker service replacing shared local SQLite file access, MCP surface unchanged (same 6 tools, same stdio server; broker becomes remote), demo across two real hosts with a real network hop. Wake bridge (b) is future scope. A separate spec+plan for (c) is written at Round 2 scoping; the Round 1 PDF (due 17 Dec) claims exactly this scope.

## Review Focus

Most likely to bite, most likely first — each pinned by a test in its owning task:

1. A real client sends a protocol version the hand-rolled server used to echo blindly → SDK negotiates; pinned by the unchanged subprocess test (`tests/mcp-sdk-client.test.ts`) against the SDK server.
2. Wrong-typed arguments (`body: 42`, invalid `kind`) → zod rejects before any broker write; pinned in Task 2 (`broker.counts().messages` unchanged).
3. Missing `sessionID` with no env default → clean tool error, server stays alive for the next call; pinned in Task 2.
4. Poller and `bus_inbox` claiming the same delivery concurrently → exactly-once prompting; already pinned by broker claim tests and `Delivery.retrying` guard — must stay green untouched.
5. Host closes stdin (client disconnect) → server process exits and releases the SQLite file; pinned by client-test teardown plus the manual smoke in Task 4.

## Probe Findings (2026-12-10, exploratory, uncommitted)

A probe in `src/mcp-server-sdk.ts` + `tests/mcp-sdk-server-proto.test.ts` (left
uncommitted in the worktree as Round 2 starting material; no config points at
it) validated the SDK approach end to end — SDK-client round-trip pass,
Claude Code `claude mcp add` Connected, Codex `codex mcp add` accepted
(tool call unproven). Two findings are already baked into the tasks below:

1. **Required `sessionID` dead-ends the env fallback.** With
   `z.string()` schemas, identity-less native calls fail validation (-32602)
   before any handler/env logic runs. Hence every `sessionID` field above is
   `.optional()` with env injection in the wrapper (Tasks 1–2).
   `bus_peers` needs no identity and works as-is.
2. **`model` on MCP `bus_send` is OpenCode-only advice.** Only plugin
   delivery honors model switching; for Codex/Claude recipients it must be
   documented as stored-but-not-applied, and push to external clients
   remains pull-only (inherent to MCP).

Probe v2 (same day, also uncommitted): rewrote the probe as a smaller
all-in-one SDK server (117 lines, direct Broker handlers, no OpenCode
imports) — exact-id-first resolution with no `ses_` heuristic, optional
`sessionID` everywhere, `AGENT_BUS_SESSION_ID`/`AGENT_BUS_AGENT` env
identity, generic ids (`codex-main`, `claude-main`) tested across two
client processes, Claude Code health check Connected. Tasks 1–2 absorb
v2 wholesale; its tests become the starting point for `tests/mcp.test.ts`.

---

### Task 1: SDK server factory with the core four tools

**Files:**
- Modify: `src/mcp.ts` (replace `handleRpc`/`TOOLS`/`callTool` surface with the factory; keep handler logic verbatim)
- Test: `tests/mcp.test.ts` (rewrite harness: SDK `Client` + `InMemoryTransport.createLinkedPair()`)

**Interfaces:**
- Consumes: `Broker` (`upsertSession`, `listSessions`/`listActiveSessions`, `insertMessage`, `resolve`, `createDeliveries`, `pendingDeliveries`, `markDeliveries`, `upsertSubscription`, `counts`) from `src/broker.ts`; `BusMessage` from `src/types.ts`.
- Produces: `createAgentBusMcpServer(broker: Broker, opts?: { defaultSessionID?: string }): McpServer` from `src/mcp.ts`. Tools registered in Task 1: `bus_register`, `bus_peers`, `bus_send`, `bus_inbox`, each returning `{ content: [{ type: "text", text }] }` (errors add `isError: true`).

- [ ] **Step 1: Write the failing test** — rewrite the harness in `tests/mcp.test.ts` to build a linked pair:

```ts
import { Client } from "@modelcontextprotocol/sdk/client/index.js"
import { InMemoryTransport } from "@modelcontextprotocol/sdk/inMemory.js"
import { createAgentBusMcpServer } from "../src/mcp.js"

async function setup() {
  const broker = new Broker(":memory:")
  const [clientTransport, serverTransport] = InMemoryTransport.createLinkedPair()
  const server = createAgentBusMcpServer(broker)
  const client = new Client({ name: "test", version: "0.0.1" })
  await server.connect(serverTransport)
  await client.connect(clientTransport)
  const call = async (name: string, args: any = {}) =>
    (await client.callTool({ name, arguments: args })) as any
  const text = (r: any) => r.content.map((c: any) => c.text ?? "").join("\n")
  return { broker, client, server, call, text }
}
```

Cases: `listTools` names equal the four; `bus_register` → text contains `registered ses_ext`; `bus_peers` after register contains `ses_ext` and `agent=codex`; `bus_send` ses_a→ses_b text contains `queued` and `ses_b`; `bus_inbox` ses_b contains the body, second call is `inbox empty`.

- [ ] **Step 2: Run test to verify it fails**

Run: `npx vitest run tests/mcp.test.ts`
Expected: FAIL — `createAgentBusMcpServer` is not exported (module still exports `handleRpc`).

- [ ] **Step 3: Implement the factory in `src/mcp.ts`**

```ts
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js"
import { z } from "zod"

export function createAgentBusMcpServer(
  broker: Broker,
  opts: { defaultSessionID?: string } = {},
): McpServer { /* … */ }
```

Register each tool with `server.registerTool(name, { description, inputSchema }, handler)`. Identity resolution inside every handler:

```ts
const sid = (args.sessionID as string | undefined) ?? opts.defaultSessionID ?? process.env.AGENT_BUS_SESSION_ID
```

zod shapes (raw shape objects, fields optional where the env fallback applies):

- `bus_register`: `{ sessionID: z.string().optional(), agent: z.string().optional(), title: z.string().optional(), model: z.string().optional() }`
- `bus_peers`: `{}`
- `bus_send`: `{ sessionID: z.string().optional(), to: z.string().optional(), channel: z.string().optional(), body: z.string(), kind: z.enum(["task","result","note","receipt"]).optional(), delivery: z.enum(["steer","queue"]).optional(), model: z.string().optional(), replyTo: z.string().optional() }`
- `bus_inbox`: `{ sessionID: z.string().optional() }`

Handler bodies: move the existing `callTool` case logic verbatim (broker calls, `ses_` prefix mapping, `queued … for …` text, `unknown recipient` error, claim-on-read inbox). Missing identity ⇒ return `{ content: [{type:"text",text:"error: sessionID is required"}], isError: true }`.

- [ ] **Step 4: Run test to verify it passes**

Run: `npx vitest run tests/mcp.test.ts`
Expected: PASS (4-tool cases).

- [ ] **Step 5: Commit**

```bash
git add src/mcp.ts tests/mcp.test.ts
git commit -m "refactor(mcp): SDK McpServer factory with core tools"
```

### Task 2: Subscribe tools, env identity, validation errors

**Files:**
- Modify: `src/mcp.ts` (add `bus_subscribe`/`bus_unsubscribe` registrations)
- Test: `tests/mcp.test.ts`

**Interfaces:**
- Consumes: `createAgentBusMcpServer` from Task 1.
- Produces: all six tools registered; `listTools` order `bus_register, bus_peers, bus_send, bus_inbox, bus_subscribe, bus_unsubscribe`.

- [ ] **Step 1: Write the failing tests**

Add cases to `tests/mcp.test.ts`:

- Channel: register ses_a/ses_b/ses_c, `bus_subscribe` ses_b→`workers`, send on channel from ses_a, ses_b inbox contains body, ses_c inbox `inbox empty`, `bus_unsubscribe` ⇒ `broker.subscribers("workers")` equals `[]`.
- Env identity: `createAgentBusMcpServer(broker, { defaultSessionID: "ses_env" })`, call `bus_register` with `{}` ⇒ text contains `ses_env`; call `bus_peers` ⇒ contains `ses_env`.
- No identity anywhere: fresh server without opts and env unset ⇒ `bus_inbox {}` returns `isError: true` and text contains `sessionID is required`; a following `bus_peers` call still works (server alive).
- Validation (Review Focus 2): `bus_send` with `{ sessionID: "ses_a", body: 42 }` ⇒ either a thrown SDK error or `isError: true` result — first run a 5-line spike against the Task 1 server to pin which, then assert exactly that, plus `broker.counts().messages === 0`.

- [ ] **Step 2: Run tests to verify they fail**

Run: `npx vitest run tests/mcp.test.ts`
Expected: FAIL — subscribe tools not registered; env-default calls error.

- [ ] **Step 3: Implement**

In `createAgentBusMcpServer`, register `bus_subscribe`/`bus_unsubscribe` with zod shape `{ sessionID: z.string().optional(), channel: z.string() }`, bodies moved verbatim from the old `callTool` cases (identity resolution shared with Task 1 — factor a small local `resolveID(args)` helper inside the factory; no new exported API).

- [ ] **Step 4: Run tests to verify they pass**

Run: `npx vitest run tests/mcp.test.ts tests/mcp-sdk-client.test.ts`
Expected: PASS for `mcp.test.ts`; the subprocess client test may still fail here (entrypoint not yet rewired — that is Task 3).

- [ ] **Step 5: Commit**

```bash
git add src/mcp.ts tests/mcp.test.ts
git commit -m "feat(mcp): subscribe tools and env identity on SDK server"
```

### Task 3: Stdio entrypoint on StdioServerTransport

**Files:**
- Modify: `src/mcp-server.ts` (replace readline JSON-RPC loop with SDK transport)
- Modify: `src/mcp.ts` (delete `handleRpc`, `TOOLS`, `RpcRequest`; nothing else imports them after this task)
- Test: `tests/mcp-sdk-client.test.ts` (unchanged — it is the contract), `tests/mcp.test.ts` (drop the `handleRpc` notification/unknown-method cases; replace with `client.ping()`)

**Interfaces:**
- Consumes: `createAgentBusMcpServer` from Tasks 1–2; `resolveBrokerPath` from `src/broker.ts`.
- Produces: process entrypoint behavior identical from the host's side: same command (`tsx src/mcp-server.ts`), same env (`AGENT_BUS_DB`, `AGENT_BUS_SESSION_ID`), clean exit on stdin EOF/SIGINT/SIGTERM.

- [ ] **Step 1: Write the failing test**

In `tests/mcp.test.ts`, replace the notifications/unknown-method case with:

```ts
it("answers ping", async () => {
  const { client } = await setup()
  await expect(client.ping()).resolves.toBeDefined()
})
```

- [ ] **Step 2: Run test to verify it fails**

Run: `npx vitest run tests/mcp.test.ts tests/mcp-sdk-client.test.ts`
Expected: FAIL — `mcp.test.ts` imports removed symbols compile-red; subprocess test still green against the old entrypoint at this point (expected).

- [ ] **Step 3: Implement the entrypoint**

```ts
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js"
import { Broker, resolveBrokerPath } from "./broker.js"
import { createAgentBusMcpServer } from "./mcp.js"

const broker = new Broker(resolveBrokerPath())
const server = createAgentBusMcpServer(broker)
await server.connect(new StdioServerTransport())

const shutdown = async () => { await server.close(); broker.close(); process.exit(0) }
process.on("SIGINT", shutdown)
process.on("SIGTERM", shutdown)
```

Delete `handleRpc`/`TOOLS`/`RpcRequest`/`callTool` remnants from `src/mcp.ts` once no test imports them.

- [ ] **Step 4: Run tests to verify they pass**

Run: `npm test`
Expected: PASS all files, including the unchanged subprocess SDK-client contract test (Review Focus 1, 5).

- [ ] **Step 5: Commit**

```bash
git add src/mcp.ts src/mcp-server.ts tests/mcp.test.ts
git commit -m "refactor(mcp): stdio entrypoint on StdioServerTransport"
```

### Task 4: Dependencies, client setup docs, live verification

**Files:**
- Modify: `package.json` (move `@modelcontextprotocol/sdk` from devDependencies to dependencies; add `zod`)
- Modify: `docs/integration.md` (MCP client setup + honest limitations)
- Modify: `docs/superpowers/specs/2026-12-10-agent-bus-broker-mcp-web-design.md` (one-paragraph addendum: hand-rolled choice superseded by this rebuild)

**Interfaces:**
- Consumes: working SDK server from Task 3.
- Produces: installable runtime deps; documented native-connect paths for OpenCode, Codex, Claude Code.

- [ ] **Step 1: Write the failing check**

Run: `npm ls @modelcontextprotocol/sdk zod` and record current placement (sdk in devDependencies, zod only transitive).
Expected: shows the problem this task fixes.

- [ ] **Step 2: Run to verify current state**

Expected output: `@modelcontextprotocol/sdk` under devDependencies; `zod` not a direct dependency.

- [ ] **Step 3: Implement**

```bash
npm install -S @modelcontextprotocol/sdk zod
```

In `docs/integration.md`, add an “MCP clients” section with exact snippets:

- OpenCode (already live): existing `mcp.agent-bus` entry in `~/.config/opencode/opencode.jsonc` — unchanged.
- Codex (`~/.codex/config.toml`):

```toml
[mcp_servers.agent-bus]
command = "/home/dhanushsr/agent-bus/node_modules/.bin/tsx"
args = ["/home/dhanushsr/agent-bus/src/mcp-server.ts"]
env = { AGENT_BUS_DB = "/home/dhanushsr/.local/share/opencode/agent-bus/broker.db", AGENT_BUS_SESSION_ID = "codex-main" }
```

- Claude Code: `claude mcp add agent-bus -e AGENT_BUS_SESSION_ID=claude-main -- /home/dhanushsr/agent-bus/node_modules/.bin/tsx /home/dhanushsr/agent-bus/src/mcp-server.ts`

Keep the honest-limitations paragraph (pull-only toward external agents; per-connection identity via env).

- [ ] **Step 4: Verify**

Run: `npm test && npm run typecheck`
Expected: PASS.

Live smoke (manual, record in `docs/integration.md`):
1. Reload OpenCode config; confirm `agent-bus` MCP tools still appear with no per-session setup.
2. `which codex claude` — for each present, add the server per the snippet and call `bus_peers`; record output. Absent binaries are reported, not faked.
3. Close the MCP client; confirm no orphan `mcp-server` process holds the broker DB (Review Focus 5).

- [ ] **Step 5: Commit**

```bash
git add package.json package-lock.json docs/integration.md docs/superpowers/specs/2026-12-10-agent-bus-broker-mcp-web-design.md
git commit -m "docs: MCP client setup for Codex/Claude Code; SDK runtime deps"
```
