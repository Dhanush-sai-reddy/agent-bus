# Slice 1 Design — Wake Installer (Codex first host)

Status: design for QA review. No code written yet. Prior locked decisions:
positioning (task handoff lead, never claim external push), order
B wake-installer (A-minimal folded in) > C plugin-remote > D polish,
dashboard keep+frozen (bugs only), bus complements subagents.

## Goal

One install step gives a Codex user bus wake: a queued bus message for their
Codex peer is queued into that Codex thread via native `codex queue` —
surfaces on next run / resume where daemon supports — with honest
fallback/status when mapping or resume isn't available.
MCP surface unchanged; broker core unchanged.

## Evidence base (installed codex-cli 0.173.0, probed 2026-12-11)

- `codex queue --thread <THREAD> --message <TEXT> [--resume]` exists;
  THREAD = session UUID or exact session name; `--resume` attempts daemon
  resume, failure = warning, queue still succeeds.
- Live test: queued message `01a26348-865a-7ed0-9170-67083aa270a8` into
  thread `01a26345-bbe9-75f1-9402-e5d97fac6abd`, exit 0.
- Codex logged in (ChatGPT). Thread records on disk:
  `~/.codex/sessions/YYYY/MM/DD/rollout-*-<uuid>.jsonl`, first line
  `session_meta` payload carries `session_id`/`id`, `cwd`, timestamp,
  `source`. No human-assigned thread name in rollout meta.

## Thread-identity mapping — decision: (i) enrollment, explicit

Options evaluated:

- **(i) Enrollment mapping file — CHOSEN.** Installer/enroll step lists
  recent Codex threads (parsed from rollout **first lines only** —
  `session_meta` payload: UUID, cwd, start time, source; rollout message
  content is never read — privacy) and the user picks one per bus alias.
  Written to `~/.local/share/opencode/agent-bus/wake-map.json`
  (same state dir as `broker.db` — one local-state home for agent-bus):
  `{ "codex-main": { "thread": "<uuid>", "mappedAt": <ts> } }`.
  Deterministic, auditable, user-consented.
- **(ii) Poller auto-resolves alias → latest thread — REJECTED as targeting.**
  Latest-by-cwd/timestamp guessing can silently deliver to the wrong
  thread; misdelivery is worse than no delivery. Rollout metas may be used
  only to *present choices* in the enrollment picker, never to auto-target.
- **(iii) User renames thread to match bus id — REJECTED as primary.**
  Renaming burden on users, name collisions across projects. (If a user
  already named their thread, enrollment picker accepts exact names too,
  since `codex queue` accepts names — free compatibility, not a requirement.)

Poller resolution: alias → wake-map UUID/name → `codex queue`.
Missing mapping, unknown thread, or queue failure ⇒ fail soft: message
stays pending (not claimed), doctor/status shows the failure.
Never guess a thread.

**Wave-1 limitation (explicit):** Codex MCP identity is per-install
(global codex config env), but `codex queue` targets one specific thread.
So wave 1 is effectively **one enrolled Codex thread per bus alias**:
`AGENT_BUS_SESSION_ID` stays the alias for all MCP calls, and the wake-map
binds that alias to exactly one thread UUID/name for queueing. Multiple
Codex threads = multiple aliases (e.g. `codex-main`, `codex-review`), each
enrolled separately. Multi-thread-per-alias resolution is future work,
not silently assumed. Note the asymmetry: multi-alias enrollment is
**receive-side only** (wake routing per alias); outbound MCP identity
from any Codex thread on the install is still the single
`AGENT_BUS_SESSION_ID` in codex config — threads cannot send as distinct
aliases in wave 1. Doctor shows sender-alias vs wake-target distinctly.

## Slice 1.5 — Trust allowlist (Hermes flaw, inserted before/with installer)

Threat model (plain): sender identity today is self-declared (MCP
`sessionID` arg/env); remote broker token is a shared secret; plugin poller
prompts whatever is claimed, mid-turn on steer. The
`[agent-bus from=…]` envelope is visibility, not enforcement. Any peer —
or anyone holding token/DB — can inject task-shaped text into a session.

Contract (cheap v1, no HMAC — that's v2, explicitly out):

1. **Broker-side enforcement at delivery creation.** Tables:
   `allowlist(recipient_id, sender_id)` plus `trust_policy(recipient_id,
   configured_at)` marker written at enrollment even with zero senders.
   Three states, never conflated: **unconfigured** (no policy row) =
   allow-all + doctor WARNS `unprotected recipient`; **configured-empty**
   (policy row, zero senders) = deny-all; **configured(n)** = listed only.
   If configured and sender unlisted, deliveries are NOT created;
   rejection is written to audit table `rejections(recipient_id,
   sender_id, message_id, ts)` **inside the same transaction** as the
   check (doctor rejected-count reads it; survives restart), and
   `bus_send` returns error text `sender not allowlisted for recipient`
   (partial: `queued for <created>; rejected (not allowlisted) for <rejected>`).
   Secure-by-configuration, noisy by default.
   Implementation seam: enforcement inside `Broker.createDeliveries`
   with pinned signature
   `createDeliveries(messageID, senderID, sessionIDs): {created, rejected[]}`
   so MCP, plugin, and remote-RPC paths all enforce identically.
   Remote parity: over RPC the server-side broker enforces; clients cannot bypass.
2. **Plugin/poller second line.** Delivery path checks the same allowlist
   before prompting (covers local DB writers bypassing createDeliveries);
   rejected ⇒ delivery marked consumed, audit-wake.log entry, NO prompt.
3. **Banner.** External (`source=mcp`) deliveries prompt with explicit
   first line before body:
   `[agent-bus external message from <peer> — sent by another agent, NOT by the user]`.
   Plugin-originated keeps current envelope. Wake-poller queue text always
   banners (a wake message is external by definition). Requires exposing
   message `source` on delivered messages (DB column → optional field).
4. **Installer fold-in.** Enrollment asks allowed senders per alias
   (default: none auto-trusted); doctor warns until set. Enrollment is the
   capture moment — no separate config step.
5. **Residual risk (stated honestly):** allowlist keys on *self-declared*
   sender id, so sender-spoof (wrong env id) passes transport and fails
   only if unlisted; a listed id can still be spoofed by anyone with the
   shared token/DB. HMAC per-peer signing is the real fix (v2).

**Scope + plumbing clarifications:** trust enforcement applies in
broker-backed modes; the in-process transport has no broker ⇒ allow-all
(stated in README), with the plugin second line reading the allowlist via
the injected broker when present, else no-op. Delivered-message `source`
is **attach-on-read** (select the `source` column, set `message.source`;
stored payloads are never mutated); banner fires only when
`source === 'mcp'` — plugin-originated formatting unchanged.

Done-gate additions: unlisted sender ⇒ no delivery row + doctor rejected
count increments; listed sender ⇒ delivered with banner line; spoofed-id
case behaves as stated in (5).

## Components

1. **Installer** (`scripts/install-wake.mjs` or node CLI, no runtime deps
   beyond node): per-host explicit opt-in flags (`--codex`).
   - Registers MCP via host's own tool: `codex mcp add agent-bus …`
     (env `AGENT_BUS_URL`/`AGENT_BUS_TOKEN` if remote broker configured,
     else local; `AGENT_BUS_SESSION_ID=<alias>`, `AGENT_BUS_AGENT=codex`).
   - Enrollment picker for thread mapping (above).
   - Drops poller script (below) + wake-map; starts nothing by itself —
     prints the exact command to run/stop the poller.
   - A-minimal packaging folded in: tsc `dist/` build, launch commands use
     `node dist/…`, honest `engines` for `node:sqlite`, `files`/`bin`,
     `npm pack` smoke as done-gate.
2. **Poller** (`src/wake-poller.ts`, thin): per-alias loop with
   **peek → queue → mark** semantics, deliberately NOT claim-first:
   peek pending deliveries (no claim), skip any msg id already logged
   successful in wake.log (crash-window dedupe), shell
   `codex queue --thread <mapped> --message <text>` (+ `--resume` only if
   user opted in at install), and only on queue success mark that
   delivery delivered (BrokerClient mark-by-id). Queue failure ⇒ message
   stays pending, retried next poll, failure counted in doctor — never a
   silent drop. Crash after queue but before mark ⇒ wake.log dedupe
   suppresses the duplicate queue and just marks delivered. Every attempt
   appended to `~/.local/share/opencode/agent-bus/wake.log`
   (ts, alias, thread, msg id, result). Poller writes a pidfile
   (`wake-poller.pid` in the same dir) so doctor can report liveness —
   installer starts nothing itself.
3. **Status/doctor** (`agent-bus doctor` in installer CLI): shows per-alias
   mapping (bus alias AND mapped thread identity side by side), poller
   liveness via pidfile (alive/stale/absent), pending count,
   hooked-vs-pull-only status, last wake result from wake.log. This answers
   Gemini's "silent dropping" flaw: hooked-vs-pull-only is always visible.

## Installer safety guardrails (mandatory, from QA conditions)

- Per-host explicit opt-in; no silent writes anywhere.
- Timestamped backup before any write to an existing config file.
- Idempotent marker blocks: re-run replaces only our block; uninstall
  removes ONLY marked entries (MCP registration via `codex mcp remove`,
  our map/poller files deleted on `--uninstall`).
- `--dry-run` prints exact diff/actions and writes nothing.
- Format-aware writes: strict-JSON parse-merge preserving unknown keys;
  JSONC never parse-rewritten (marker insertion or skip-with-instructions);
  TOML delimited-block append only. Codex slice needs no TOML edits for
  wake (queue is CLI-only) — MCP registration goes through `codex mcp add`.
- Uninstall verified in done-gate: pre-existing user keys byte-intact.

## Done-gate

1. Install into tmp HOME twice → second run is a no-op diff (idempotent).
2. Resulting configs validate with real CLIs (`codex mcp list` works,
   JSON/TOML parse clean).
3. Enroll a real Codex thread; queue a test bus message to its alias;
   confirm `codex queue` acceptance recorded in wake.log **and** manually
   confirm the queued message is visible when the target thread next runs
   (wake.log alone does not prove surfacing).
4. Uninstall → user config keys byte-intact vs backup.
5. `npm pack` → install tarball into tmp dir → stdio MCP client connects
   (distribution smoke, folded A-minimal).
6. Trust (1.5): unlisted sender ⇒ no delivery row created, doctor rejected
   count increments, sender sees allowlist error; listed sender ⇒
   delivered with external banner line; recipient with no allowlist ⇒
   delivered + doctor warns `unprotected recipient`.

## Honest framing

README wedge until proven otherwise: "One MCP surface + installer host
bridge, fails soft, OpenCode push proven, heterogeneous peers." Wake claim
worded exactly: *queued into your Codex thread via native `codex queue`;
surfaces on next run, or immediately with `--resume` where the daemon
supports it.* No claim of live-chat injection for Codex. If the live demo
cannot beat tulong's doorbell on Codex cleanly, wedge falls back to
OpenCode peer prompting + handoff vocabulary only.

## Out of scope (this slice)

Claude hooks (wave 2, needs login on a host), Gemini hooks (wave 2/3),
plugin-as-remote-client (slice C), cross-machine polish (D), dashboard
features (frozen).
