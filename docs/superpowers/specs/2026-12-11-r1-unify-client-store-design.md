# R1 Design — Unify Client + Store (single BrokerClient seam)

Status: for QA. Locked frame: increment with one targeted refactor,
pre-publish. Steer-toggle (`621da5f`) stands; R1 absorbs it behind the
client seam with zero behavior change. MCP surface untouched (purity rule).

## Problem (dual store / triple access)

Today the same bus data lives in two stores reached three ways:

1. **Plugin (in-process)** — `Bus` over ctx.storage: subscriptions,
   inbox, history in `store.ts`/`inbox.ts`; `Delivery` prompts from there.
2. **Plugin (sqlite)** — `SqliteTransport` over a direct sync `Broker`;
   poller claims broker deliveries into the *plugin* inbox (second store).
3. **MCP server / wake poller** — `BrokerClient` (local sync wrapper or
   remote HTTP), already async-first.

Consequences already observed: inbox lost-update races, source
attach-on-read, allowlist needing a plugin second line, installer `.mjs`
duplicating TS wake-map logic, plugin-remote becoming a whole slice
instead of an env flip.

## Receipts in target state (explicit)

Today `tools.ts` appends a synthetic receipt (`<id>-receipt`, kind=receipt)
to the sender's plugin inbox; `retryPending` marks receipts delivered
without prompting. Target equivalent, broker-only: a receipt is a real
message row (`source=plugin`, kind=receipt, deterministic id
`<origId>-receipt` — PK dedupe) plus a delivery row to the sender.
`bus_inbox` lists it; consumption marks it delivered; the poller/
`retryPending` kind=receipt guard survives migration verbatim: receipts
are consumed-on-list, never prompted. Receipt routing rides the same
pendingDeliveries path as everything else — no parallel inbox semantics.

## Bus/Delivery interface sketch (locked)

`Bus` keeps its `BusTransport` seam. New `BrokerTransport` implements
`BusTransport` over `BrokerClient`: `publish` = broker `insertMessage`
(source=plugin) + process-local listener fan-out (unchanged);
`history` = client query; `subscribe` stays process-local listeners.
Subscriptions move to broker: `Bus.subscribers()` reads
`BrokerClient.subscribers(channel)` when a client is wired (store
fallback only in legacy tests). `Delivery` inbox operations become broker
operations when a client is wired: enqueue = `createDeliveries`
(trust-enforced, sender = message.from), pending = `pendingDeliveries`,
consume = `markDeliveries`. The storage-backed `Inbox` class is deleted
in step 3 only after the receipts path above is proven by tests.

## Target

- **Broker is the only store** for sessions, messages, deliveries,
  subscriptions, trust allowlist, steering policy, rejections.
  ctx.storage keeps ONLY the session registry cache (`bus/registry`).
- **One async `BrokerClient` interface** used by plugin, MCP server, and
  wake poller. Local adapter = embedded SQLite; remote adapter = HTTP RPC.
  Selection by env (`AGENT_BUS_URL`) — same code path both modes.
- **Decision times preserved** (locked semantics):
  trust enforced broker-side at delivery creation;
  steering resolved at prompt time in `Delivery` via BrokerClient
  (`getSteeringPolicy`/`getAllowlist`) — policy changes still apply to
  already-queued messages. Fail-safe pin moves with it: absent resolver
  (or resolver error) ⇒ `queue`, never honor steer.
- **Typed rows, opportunistically:** per-table migration from
  payload-JSON-plus-columns to typed columns, one table per PR/step,
  payload retained during transition where needed. No big-bang rewrite.
  (Step 4 is explicitly deferrable per-table; R1 core is steps 1–3 + 5.)
- **One compiled CLI** (`dist/cli.js`, subcommands `install|wake|doctor`)
  absorbs `scripts/install-wake.mjs` + wake-map TS duplication (R2).
  Installer `.mjs` deleted once CLI parity proven by tests.

## Migration steps (each step green: suite + typecheck)

1. **BrokerClient completeness:** add inbox/subscription/history queries
   to the interface (append-to-inbox replaced by broker deliveries;
   `subscribers(channel)`, `history(channel,limit)`), local + remote RPC
   parity, contract tests run against BOTH adapters (shared suite
   including receipts flow and steering-policy queries).
2. **Plugin onto BrokerClient (sqlite/local mode first):** plugin
   constructs `LocalBrokerClient` always (remove transport branching for
   data paths); `Bus` re-aimed at client queries; poller second-line
   check via client (thin, same logic via shared resolver helper).
3. **In-process transport retirement:** `createInProcessTransport` +
   storage-backed `Inbox` deleted; single-process plugin now uses the
   same local broker file. Existing in-process tests re-pointed at a
   `:memory:` local client. **Upgrade honesty:** existing installs lose
   ctx.storage subscriptions and any stranded storage-inbox pendings on
   migration — release notes must say "re-subscribe after upgrade"
   (subscriptions are cheap to re-declare; stranded pendings are not
   migrated in R1).
4. **Typed-row opportunist opportunistic migration** begins
   (`source` already column-backed; messages payload columns next).
5. **R2 CLI:** `src/cli.ts` with `install|wake|doctor` subcommands
   reusing wake-map/installer logic in TS; `.mjs` removed after parity
   tests (installer test suite re-pointed at compiled CLI via tsx in dev,
   node dist in pack smoke).

## Invariants (must not change)

- MCP tool names/schemas/texts; delivery/trust/steering semantics;
  exactly-once claim; fail-safe queue pin; envelope+banner formats;
  installer guardrails (opt-in/backup/idempotent/uninstall/dry-run);
  local-default behavior when `AGENT_BUS_URL` unset.

## Done-gate

1. Full suite green at every step; contract tests pass against both
   Local and Remote adapters.
2. Plugin in-process mode uses broker store (grep: no `inbox.append` to
   storage, no storage subscriptions in plugin data path).
3. Live demo unchanged: two OpenCode sessions prompt each other;
   external MCP → OpenCode push; Codex queue wake.
4. Pack smoke green on compiled CLI (`node dist/cli.js --doctor`).
5. Slice C collapses to env flip: plugin with `AGENT_BUS_URL` set prompts
   from remote broker with no other change (smoke-proven in tmp env).

## Out of scope

Ownership/coordinator (Slice 2), Claude/Gemini wake waves, HMAC (v2),
dashboard features (frozen; doctor CLI is the surface).
