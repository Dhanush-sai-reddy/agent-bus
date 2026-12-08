# Agent Bus — Design

Status: draft for approval
Date: 2026-12-08
Platform: OpenCode V2 plugin API (server part, `@opencode/plugin`)

## Intent

Let agents running in different OpenCode sessions on one machine message each
other, so an orchestrator can push tasks into worker agents' context and workers
can report results back. First version is OpenCode-only; Codex and Hermes join
later through the same transport seam.

## Why

Multi-agent orchestration today means a human (or one agent) manually copying
context between sessions. The bus makes session-to-session handoff a tool call:
"send this task to the reviewer session", "reply to whoever sent this".

## Goals

1. Messaging between sessions on one machine.
2. Push delivery into another agent's context: `steer` (mid-turn) or `queue`
   (next step boundary).
3. Orchestrator → worker dispatch as the first-class flow: task out, result
   back, delivery receipt.
4. Transport behind an interface so Redis (or another broker) can replace the
   in-process adapter without changing the plugin's tools or API.
5. External agents (Codex, Hermes) can join as channel participants later.
6. Inbox and channel history survive an OpenCode restart.

## Non-goals

- Cross-machine networking in v1.
- Authentication, multi-user tenancy, message encryption.
- Kafka adapter (the interface allows it; not built).
- Replacing the existing subagent tool. The bus is for independent sessions,
  subagents are for spawned children.

## Anti-goals (failure even if it "works")

- Silently dropping messages.
- Agent-to-agent reply loops that burn tokens forever.
- Blocking the OpenCode server on a slow or dead consumer.
- Messages that look like user input when a human never typed them.

## Constraints

- V2 plugin API only (`Plugin.define({ id, setup })`); server part.
- Delivery into another session uses documented session APIs:
  `ctx.session.prompt({ sessionID, text, delivery: "steer" | "queue" })`.
  `ctx.session.instructions.entry.put` is available for passive context, and
  `ctx.session.synthetic` for non-user messages.
- Plugins load per location. `ctx.location` is the plugin instance's location,
  and the in-process transport only reaches sessions in the same OpenCode
  server process. Sessions in other locations/workspaces need the broker
  adapter (see Risks).
- `ctx.storage` is durable JSON storage scoped to the plugin; the inbox and
  history live there.

## Approaches considered

- **A. Pure in-process bus** — event emitter plus storage. Simplest, but
  OpenCode-only forever and no seam for Codex/Hermes.
- **B. Bus behind a transport interface** (chosen) — in-process adapter now,
  Redis adapter later. Slightly more code, no rewrite when external agents
  join.
- **C. Redis/Kafka from day one** — real broker, but extra infrastructure for
  messaging sessions on one machine.

B was picked because the user plans to add Hermes and Codex, which are separate
processes and can never share an in-process emitter.

## Architecture

```
 agent tools (bus_send, bus_subscribe, bus_inbox)
        |
 bus core (routing, addressing, inbox, receipts, loop guard)
        |
 transport interface (publish / subscribe / history)
        |
 in-process adapter  ──(later)── Redis adapter ── Codex / Hermes
        |
 OpenCode session delivery (session.prompt steer/queue)
```

### Parts

1. **Bus core** (`src/bus/`): channel registry, subscriber registry, message
   envelope, addressing resolution, inbox bookkeeping, dedupe/loop guard.
2. **Transport interface** (`src/transport/types.ts`):
   ```ts
   interface BusTransport {
     publish(channel: string, message: BusMessage): Promise<void>
     subscribe(channel: string, handler: (m: BusMessage) => void): () => void
     history(channel: string, limit?: number): Promise<BusMessage[]>
   }
   ```
3. **In-process adapter** (`src/transport/in-process.ts`): a Map of channel →
   listeners; history persisted via `ctx.storage` (`bus/<channel>/history`,
   capped ring buffer).
4. **Session delivery** (`src/delivery.ts`): resolve recipients to session IDs,
   then `ctx.session.prompt` with `delivery` from the message. Poll `ctx.event`
   for session lifecycle events to keep the session/agent registry fresh.
5. **Agent tools** (`src/tools.ts`): `bus_send`, `bus_subscribe`, `bus_unsubscribe`,
   `bus_inbox`.
6. **Plugin entry** (`src/index.ts`): `Plugin.define({ id: "agent-bus", setup })`.

### Message envelope

```ts
interface BusMessage {
  id: string            // ulid
  ts: number
  channel: string
  from: { sessionID: string; agent?: string }
  to?: { sessionID: string } | { agent: string }
  replyTo?: string      // message id
  kind: "task" | "result" | "note" | "receipt"
  body: string
  delivery: "steer" | "queue"
}
```

### Addressing

- **Channel** (foundation): `bus_send({ channel: "workers", body })` publishes
  to a channel; subscribers receive it.
- **Direct** (sugar): `to: sessionID` or `to: agentName`. Agent names resolve
  through the live session registry; ambiguity returns an error listing
  candidates rather than guessing.
- `replyTo` records the message id a reply answers, so the sender can
  correlate without remembering ids.

### Delivery semantics

- `queue` (default): lands at the next step boundary via
  `session.prompt({ delivery: "queue" })`.
- `steer`: injected mid-turn via `session.prompt({ delivery: "steer" })` —
  this is the "force push into context" mode.
- Messages are delivered once per recipient; the inbox marks them delivered in
  storage before/after the call (at-least-once with id dedupe on the receiver
  side).

### Orchestrator → worker flow

1. Orchestrator calls
   `bus_send({ channel: "workers", to: "reviewer", kind: "task", body })`.
2. Bus resolves the reviewer session and delivers with the requested mode.
3. It appends a `receipt` message to the sender's inbox.
4. Worker finishes and calls
   `bus_send({ to: <sender sessionID>, kind: "result", replyTo: <task id>, body })`.
5. Orchestrator reads its inbox (`bus_inbox`) or subscribes.

### Per-message model routing

`bus_send` accepts an optional `model: "provider/model-id"` (only the first `/`
splits provider from id). Delivery calls `session.switchModel` on each target
before `session.prompt`, so an orchestrator can put different workers on
different providers. The switch persists in the target session and is re-applied
when a pending message is retried. A malformed reference fails that delivery
instead of prompting with the wrong model.

### Loop guard

- A message whose `from` equals its recipient is dropped.
- Per (session, channel) rate cap (default 10 messages/minute) and an
  max-chain-depth field; exceeding either converts delivery to a single
  `receipt` error instead of a message.
- Agent-generated messages are delivered as prompt metadata marked
  `source: "agent-bus"` so they can be told apart from human input.

## Persistence

`ctx.storage` keys:

- `bus/channel/<name>/history` — capped list (default 200).
- `bus/inbox/<sessionID>` — pending and recent messages.
- `bus/registry` — last known session → agent mapping (rebuilt from the API on
  startup).

On restart: history and pending inboxes reload; already-delivered messages are
not re-delivered (dedupe by message id).

## Failure handling

- Unknown recipient → tool error with candidate list.
- Delivery failure → message stays pending in the inbox, error returned to the
  sender, retried on next `bus_inbox` or subscription tick.
- Slow consumer → transport is fire-and-forget; delivery runs in the plugin's
  async context, never blocking the sender's turn.
- Broker down (later) → adapter reports disconnected; in-process traffic keeps
  working if configured as fallback.

## Plugin options (`opencode.jsonc`)

```jsonc
{
  "plugins": [
    { "package": "./plugins/agent-bus", "options": {
      "transport": "in-process",
      "historyLimit": 200,
      "rateLimitPerMinute": 10
    } }
  ]
}
```

## External agents later

Codex and Hermes join by speaking the transport protocol (Redis adapter:
channel as pub/sub topic, history as a list). They are just participants with an
ID; no special-casing in the bus core. Their adapter publishes and subscribes
like the in-process one.

## Testing

- Unit tests for bus core with a fake transport: routing, direct addressing
  resolution, ambiguity errors, loop guard, dedupe.
- Storage tests with a mock `ctx.storage`.
- One integration test in a scratch OpenCode server: two sessions, task out,
  result back, receipt present.

## Risks

1. **Location scoping** — plugin instances are per location. Sessions in
   different locations/workspaces may not share the in-process bus; the Redis
   adapter is the answer when that matters.
2. **Experimental API churn** — some session/instruction APIs are marked
   experimental; pin `@opencode/plugin` versions and keep delivery behind
   `src/delivery.ts` so a change is one file.
3. **Context flooding** — a chatty bus can bloat a worker's context; history
   caps, rate limits, and `queue` as default mitigate.

## Builder-check resolutions

Checked against the V2 SDK on this machine
(`@opencode-ai/sdk/dist/v2/gen/types.gen.d.ts`):

- **Session discovery**: `ctx.session.list({ directory, limit, cursor })`
  enumerates sessions, so the registry is rebuilt at startup and kept fresh
  through `ctx.event.subscribe`. No handshake protocol needed.
- **Waking**: `session.prompt` "durably admit[s] one session input and
  schedule[s] agent-loop execution unless resume is false", so delivering a
  task wakes an idle worker. `steer` mid-turn and `queue` at the boundary share
  this admission path.
- **Targeting**: the prompt endpoint takes any `sessionID` path parameter in
  the same server. `PromptInput` is only `{ text, files?, agents? }`, so there is
  no source field: agent-origin messages are prefixed in the text
  (`[agent-bus <id> from=<sessionID> kind=<kind>]`) and the plugin's prompt hook
  can tag metadata on admission.
- **Reply correlation**: `replyTo` is always a message id. Receipts are stored
  in the sender's inbox and returned in the `bus_send` tool result; they are
  not delivered as prompts, so they cannot wake an agent or start a reply loop.
- **Subscriptions**: pushed messages are capped (body 8 KB by default,
  truncated with a notice; per-minute rate limit) and subscription state is
  persisted, reloaded on restart.
- **Version**: pin `@opencode/plugin` to the version installed at build time;
  delivery calls stay isolated in `src/delivery.ts`.

Resolved: v1 targets one OpenCode server process for one workspace (sessions
differ, workspace and server are shared), so the in-process adapter is the v1
transport and the broker adapter is v2 scope for Codex/Hermes.

## Left to the builder

- Exact tool input schemas and output text.
- Whether `bus_subscribe` is a tool, a plugin event listener, or both.
- Ring-buffer details, retention defaults.
- Redis adapter details (pub/sub vs streams).
