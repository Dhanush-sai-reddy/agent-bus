# Agent Bus Integration

## Load the plugin

Add it to `~/.config/opencode/opencode.json` (or a project `opencode.json`):

```jsonc
{
  "$schema": "https://opencode.ai/config.json",
  "plugins": [
    { "package": "/home/dhanushsr/agent_bus", "options": { "transport": "in-process" } }
  ]
}
```

Options: `transport` (only `"in-process"` in v1), `historyLimit` (default 200),
`rateLimitPerMinute` (default 10, per session and channel), `maxBodyBytes`
(default 8192, notice included).

Tools: `bus_send`, `bus_inbox`, `bus_subscribe`, `bus_unsubscribe`.
The session registry is persisted under `bus/registry` and refreshed from
`session.*` events, so agent-name addressing survives a restart.

Tool contract note: the plugin uses the Promise flavour of `@opencode/plugin`,
so `execute` is an async function returning `{ content }` (not an Effect), and
every tool sets `options.codemode = true` so Code Mode can call it.

## Live check (two sessions, one workspace)

1. Start OpenCode in the workspace and open two sessions (A and B).
2. Note B's session id (`ses_...`).
3. In session A, ask the agent to call:
   `bus_send({ to: "<B id>", body: "ping", delivery: "steer" })`
4. Expected: A's tool result says `sent <msg id> on default; delivered to <B id>`.
5. Expected: B's context shows `[agent_bus <msg id> from=<A id> kind=note] ping`.
6. In B: `bus_inbox({})` lists the message.
7. In B: `bus_subscribe({ channel: "workers" })`, then from A:
   `bus_send({ channel: "workers", body: "broadcast" })` reaches B.
   `bus_unsubscribe({ channel: "workers" })` stops it again.
8. Optional: `bus_send({ to: "<B id>", body: "ping", model: "groq/openai/gpt-oss-120b" })`
   switches B's model before the prompt lands.

Observed output (2026-12-08, one background service, two sessions):

- A (`ses_dae554e0...`) called
  `bus_send({ to: "ses_daaa8bc2...", body: "live two-session check: reply with the word ACK", kind: "task", delivery: "queue" })`.
- A's tool result: `sent f3185e15-... on default; delivered to ses_daaa8bc2...`.
- B's exported session contained
  `[agent_bus f3185e15-... from=ses_dae554e0... kind=task] live two-session check: reply with the word ACK`
  and B replied `ACK — sent to ses_dae554e0... on the bus`.
- A's `bus_inbox` then held both the receipt and
  `d11edc69-... [result] from ses_daaa8bc2...: ACK`.

Code Mode contract confirmed in the same run: `tools.bus_inbox()` resolved to
the string `inbox empty` / the message list, not `undefined`.

## Per-message model routing

`bus_send` takes an optional `model: "provider/model-id"`. Delivery calls
`session.switchModel` on the target before `session.prompt`, so one orchestrator
can run workers on different providers.

- Only the first `/` splits provider from model id, so `groq/openai/gpt-oss-120b`
  means provider `groq`, model `openai/gpt-oss-120b`.
- The switch persists in the target session; it is not restored after the turn.
- It is applied on retry too, so a message left pending keeps its intended model.
- An invalid reference fails the delivery (`failed: <id> (invalid model ...)`)
  and the message stays pending instead of being sent to the wrong model.

## Limitations (v1)

- One OpenCode server process and one workspace; sessions in another
  workspace/location need the (not yet built) broker adapter.
- Codex and Hermes are not participants yet; they join through the transport
  seam later.
- Messages are agent-origin and prefixed `[agent_bus ...]`; they are not human
  input.
