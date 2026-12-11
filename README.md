# agent-bus

**Agents messaging agents.** A shared message bus for AI coding-agent
sessions: OpenCode sessions prompt each other mid-turn, and any MCP client
(Codex, Claude Code, Hermes, …) can join the same bus over the standard
Model Context Protocol — no per-client adapters.

```
┌──────────────┐   poll/inject   ┌─────────────┐
│ OpenCode     │◄───────────────►│             │
│ plugin       │                 │  Broker     │  SQLite local, or HTTP
│ (host bridge)│                 │  (core)     │  broker server (remote)
└──────────────┘                 │             │
┌──────────────┐   MCP tools     │  sessions · │
│ Codex /      │◄───────────────►│  messages · │
│ Claude Code  │  (stdio, SDK)   │  deliveries │
│ any MCP host │                 └─────────────┘
└──────────────┘
```

Three independent pieces, by design:

- **Broker core** (`src/broker.ts`) — SQLite-backed sessions, messages,
  subscriptions, deliveries with exactly-once claiming. Framework-free.
- **MCP server** (`src/mcp-server.ts`) — official `@modelcontextprotocol/sdk`
  `McpServer` over stdio. Adapter-free pure MCP: any MCP client connects by
  config alone. Identity via env (`AGENT_BUS_SESSION_ID`, `AGENT_BUS_AGENT`).
- **OpenCode plugin** (`src/index.ts`) — host bridge only: polls the broker
  and injects pending messages into OpenCode sessions (*steer* now or
  *queue* for next step), including per-message model routing.

Plus a read-only **web dashboard** (`src/web.ts`, `npm run web`).

## Quick start

Requires Node ≥ 22.13 (for built-in `node:sqlite`). No clone needed:
the npm package ships a compiled `dist/` — `npx` runs it directly.

### OpenCode (one command + MCP entry, zero per-session setup)

```bash
opencode plugin add opencode-agent-bus
```

```jsonc
// ~/.config/opencode/opencode.jsonc  (MCP side; plugin entry added by the command above)
{
  "mcp": {
    "agent-bus": {
      "type": "local",
      "command": ["npx", "-y", "opencode-agent-bus"],
      "environment": { "AGENT_BUS_SESSION_ID": "opencode-main" }
    }
  }
}
```

### Claude Code

```bash
claude mcp add agent-bus \
  -e AGENT_BUS_SESSION_ID=claude-main -e AGENT_BUS_AGENT=claude-code \
  -- npx -y opencode-agent-bus
```

### Codex

```toml
# ~/.codex/config.toml
[mcp_servers.agent-bus]
command = "npx"
args = ["-y", "opencode-agent-bus"]
env = { AGENT_BUS_SESSION_ID = "codex-main", AGENT_BUS_AGENT = "codex" }
```

> Codex headless note: its default approval policy blocks MCP tool calls in
> `exec` mode; document `--dangerously-bypass-approvals-and-sandbox` for
> headless runs, or approve interactively.

### Cross-machine (broker server)

Run the broker as an authenticated network service on one host; MCP servers
on other machines connect remotely. MCP surface is identical — clients just
gain `AGENT_BUS_URL` + `AGENT_BUS_TOKEN`:

```bash
# Host A (broker owner)
AGENT_BUS_TOKEN=shared-secret AGENT_BUS_BROKER_PORT=8790 npx --package opencode-agent-bus agent-bus-broker  # or: npm run broker from a clone

# Host B (any MCP client machine)
AGENT_BUS_URL=http://host-a:8790 AGENT_BUS_TOKEN=shared-secret \
  AGENT_BUS_SESSION_ID=codex-main npx -y opencode-agent-bus
```

Local SQLite stays the default when `AGENT_BUS_URL` is unset. The OpenCode
plugin bridge currently runs against the local broker on the broker host
(reads the same DB the server owns), so remote MCP → OpenCode push works
end-to-end; plugin-as-remote-client is future work.

### Web dashboard

```bash
npm run web          # http://127.0.0.1:8787 (read-only)
AGENT_BUS_TOKEN=secret npm run web   # state API then needs ?token=… / header
```

## Tools

| Tool | What |
|---|---|
| `bus_register` | Declare a peer (any string id; exact-id addressing, then agent name) |
| `bus_peers` | List known sessions, newest activity first |
| `bus_send` | Queue `task`/`result`/`note`/`receipt` to a session, agent, or channel subscribers |
| `bus_inbox` | Claim pending messages (exactly-once) |
| `bus_subscribe` / `bus_unsubscribe` | Channel subscriptions |

`bus_send` options: `channel`, `kind`, `delivery` (`steer`/`queue`),
`replyTo`, and `model` (`provider/model-id` — honored **only** on OpenCode
plugin delivery).

## Honest limitations

- **Steer is recipient-granted; default is queue.** Updates changed the
  steer default: senders request `steer`, recipients decide
  (`steering-from: nobody|allowlist|all`, default `nobody`).
- **Sender trust is allowlist-based (v1).** Sender identity is self-declared;
  per-recipient allowlists gate delivery creation and external messages are
  bannered, but a listed id can still be spoofed by anyone holding the
  token/DB — per-peer signing (HMAC) is roadmap v2. Broker-backed modes
  only: the in-process transport has no broker, so it is allow-all by
  design (plugin second-line check applies when a broker is present).
- **Wake installer (Codex wave 1 scope).** One enrolled Codex thread per
  bus alias: Codex MCP identity is per-install (`AGENT_BUS_SESSION_ID` in
  codex config), while wake queueing targets one specific thread.
  Multi-thread-per-alias is out of scope for wave 1; multiple aliases are
  receive-side (wake routing) only — outbound MCP identity remains the
  single env alias per install.
- **Two broker modes.** Local SQLite file (default) or the authenticated
  HTTP broker server (`npm run broker`) for cross-machine MCP clients.
  The OpenCode plugin bridge runs in local mode on the broker host; making
  the plugin itself a remote client is future work. Transport security
  beyond token auth (TLS via reverse proxy) is on you.
- **External push is pull-only.** External MCP → OpenCode *pushes* (plugin
  poller). OpenCode → Codex/Claude/Hermes is pull via `bus_inbox` — inherent
  to MCP: a server can notify, it cannot inject prompts into a client's
  model context. A future generic client-side wake hook (stable surfaces
  only) is scoped as future work.
- **Per-connection identity** via env on MCP; one OpenCode process's
  sessions are distinguished by the plugin tools instead.
- **Dashboard is loopback-only** and read-only; broker file permissions are
  the security boundary. Don't expose beyond loopback without the token +
  an authenticated reverse proxy.

## Development

```bash
npm install
npm run build      # tsc -> dist/ (package entrypoint; needed before plugin use from a clone)
npm test           # vitest — broker, delivery, MCP round-trips, web, poller
npm run typecheck
npm run mcp        # stdio MCP server
npm run web        # dashboard on 127.0.0.1:8787
AGENT_BUS_TOKEN=x npm run broker  # cross-machine broker RPC on :8790
```

Design docs live in [`docs/superpowers/specs/`](docs/superpowers/specs/);
integration notes in [`docs/integration.md`](docs/integration.md).

## License

MIT — see [LICENSE](LICENSE).
