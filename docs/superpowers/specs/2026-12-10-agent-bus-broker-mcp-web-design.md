# Agent Bus Broker, MCP, and Web Dashboard — Short Design

Date: 2026-12-10. Status: approved by delegation ("whatever your wish" on SQLite).
Update: web dashboard dropped by user request ("no web shit") — broker +
MCP + plugin poller only. `src/web.ts` removed; do not re-add without asking.

## Intent

Visibility and reach beyond one OpenCode process:

1. A SQLite broker as the shared bus store, so sessions in different
   processes (and later Codex/Hermes) see the same peers and messages.
2. An MCP server over the broker, so non-OpenCode agents can join the bus
   with explicit session ids.
3. A read-only web dashboard (localhost) showing active sessions and recent
   traffic. No control actions in v1 of the web UI.

## What exists today

- `BusTransport` seam: `publish` / `subscribe` / `history`. The in-process
  adapter keeps history in `ctx.storage`; listeners are process-local.
- Plugin delivery is prompt-based and session-aware (tool ctx has the
  caller session id). Registry is persisted under `bus/registry`.
- MCP servers in OpenCode are process-global, not per-session; a standalone
  MCP server receives no session identity from OpenCode. Callers declare it.

## Design

### Broker (`src/broker.ts`, `node:sqlite`)

One SQLite file (default `~/.local/share/opencode/agent-bus/broker.db`,
WAL mode). Tables:

- `sessions(session_id PK, agent, title, model, workspace, seen_at)`
- `messages(id PK, ts, channel, from_session, to_json, kind, body,
  delivery, model, reply_to, source, payload)` — `payload` is the full
  `BusMessage` JSON; `source` is `plugin` or `mcp`.
- `subscriptions(channel, session_id, PK(channel, session_id))`
- `deliveries(message_id, session_id, delivered_at NULL,
  PK(message_id, session_id))` — only created for MCP-originated messages.

Broker API: session upsert/list, message insert/history, subscription
upsert/list, delivery resolve/insert, pending deliveries + mark delivered.

### SQLite transport (`src/transport/sqlite.ts`)

Implements `BusTransport` over the broker: `publish` inserts the message
row and notifies process-local listeners (same semantics as in-process);
`history` reads rows. Plugin option: `transport: "sqlite"`,
`brokerPath` (optional).

Plugin wiring additions:

- Upsert registry sessions into the broker at startup, on `session.*`
  events, and for the sender on `bus_send`.
- `Bus` gains an optional `onSubscribe(channel, sessionID, active)` hook;
  the plugin mirrors subscriptions into the broker.
- `bus_inbox` first pulls pending broker deliveries for the caller into
  the plugin inbox (bridge for MCP-originated mail), then runs the
  existing pending-retry prompt path.

### MCP server (`src/mcp.ts` handler + `src/mcp-server.ts` stdio entry)

Newline JSON-RPC 2.0 MCP over stdio, no SDK dependency. Methods:
`initialize`, `ping`, `tools/list`, `tools/call`. Tools:

- `bus_register` `{sessionID, agent?, title?, model?}` — declare a peer.
- `bus_peers` `{}` — sessions from the broker, newest first.
- `bus_send` `{sessionID, to?, channel?, body, kind?, delivery?, model?}` —
  publishes as `source=mcp`, resolves recipients (session id, agent name
  via broker sessions, or channel subscribers), writes delivery rows.
  Honest result text: recipients are *queued*, not prompted.
- `bus_inbox` `{sessionID}` — lists and claims pending deliveries.
- `bus_subscribe` / `bus_unsubscribe` `{sessionID, channel}`.

Run: `npm run mcp` (tsx). Point any MCP-capable agent at it with env
`AGENT_BUS_DB` to locate the broker file.

### Web dashboard (`src/web.ts`)

Node HTTP server bound to `127.0.0.1` (port from `AGENT_BUS_WEB_PORT`,
default 8787). Routes:

- `GET /` — single-page UI (inline HTML/CSS/JS), polls every 3 s.
- `GET /api/state` — `{ sessions, messages (latest 100), subscriptions,
  counts }` as JSON.
- Optional token: if `AGENT_BUS_TOKEN` is set, `/api/state` requires
  header `x-agent-bus-token` (or `?token=`).

Run: `npm run web` (tsx). Read-only by design: it never prompts a session
and never writes the broker.

## Non-goals (this slice)

- Prompting OpenCode sessions from MCP/web (needs a plugin polling loop;
  the `bus_inbox` pull is the bridge for now).
- Per-session MCP toggling from the web (OpenCode MCP is process-global;
  approximated later via session permissions if wanted).
- Cross-machine networking, auth beyond the optional localhost token,
  Redis (the broker file is the seam; SQLite is the first adapter).

## Security note

The dashboard is localhost-only; the broker file holds message bodies, so
file permissions are the boundary. MCP/web must not be exposed beyond
loopback without the token and a reverse proxy with auth.

## Calls made by the builder

- `node:sqlite` (built into Node 26) instead of a new dependency.
- Hand-rolled MCP JSON-RPC instead of `@modelcontextprotocol/sdk`:
  five methods, no streaming, stdio only.
- `tsx` as a devDependency to run the MCP/web TS entrypoints.
