# Agent Bus Integration

## Load the plugin

Add it to `~/.config/opencode/opencode.json` (or a project `opencode.json`):

```jsonc
{
  "$schema": "https://opencode.ai/config.json",
  "plugins": [
    { "package": "/home/dhanushsr/agent-bus", "options": { "transport": "in-process" } }
  ]
}
```

Options: `transport` (only `"in-process"` in v1), `historyLimit` (default 200),
`rateLimitPerMinute` (default 10), `maxBodyBytes` (default 8192).

## Live check (two sessions, one workspace)

1. Start OpenCode in the workspace and open two sessions (A and B).
2. Note B's session id (`ses_...`).
3. In session A, ask the agent to call:
   `bus_send({ to: "<B id>", body: "ping", delivery: "steer" })`
4. Expected: A's tool result says `sent <msg id> on default; delivered to <B id>`.
5. Expected: B's context shows `[agent-bus <msg id> from=<A id> kind=note] ping`.
6. In B: `bus_inbox({})` lists the message.
7. In B: `bus_subscribe({ channel: "workers" })`, then from A:
   `bus_send({ channel: "workers", body: "broadcast" })` reaches B.

Observed output: _record it here after running the steps on a live server._

## Limitations (v1)

- One OpenCode server process and one workspace; sessions in another
  workspace/location need the (not yet built) broker adapter.
- Codex and Hermes are not participants yet; they join through the transport
  seam later.
- Messages are agent-origin and prefixed `[agent-bus ...]`; they are not human
  input.
