# Steer Toggle Design (Slice 1.5 follow-up, Hermes demand)

Status: for QA. Locked context: purity rule (MCP surface = pure SDK, no
extensions), checklist order steer-toggle → C plugin-remote → Slice 2
ownership, publish owner-steps in parallel (never publish
steer-capable-by-sender-default as "the product").

## Problem

Today the *sender* chooses delivery mode (`steer` = prompt mid-turn now,
`queue` = at next step). Authority sits with the sender. A bus message can
therefore interrupt a recipient's live turn on a stranger's say-so
(allowlisted or not). Hermes' contract: bus content is always untrusted;
steer must be *recipient*-granted.

## Design

**Recipient-side steering policy**, stored broker-side:

- Table `steering_policy(recipient_id PRIMARY KEY, mode TEXT)` where
  mode ∈ `nobody | allowlist | all`.
- **Default when no policy row exists: `nobody`.** This is a deliberate
  behavior change from today (sender steer honored); release notes must
  say "updates may change steer default — recipients now control steering."
- Broker methods: `getSteeringPolicy(recipient): "nobody"|"allowlist"|"all"`
  (returns `"nobody"` when unconfigured), `setSteeringPolicy(recipient, mode)`,
  `resolveDeliveryMode(recipient, sender, requestedMode): "steer"|"queue"`:
  - requested `queue` → always `queue`.
  - requested `steer`: policy `all` → `steer`; `allowlist` → `steer` iff
    sender ∈ recipient allowlist (configured senders), else `queue`;
    `nobody` (incl. unconfigured) → `queue`.
  - Effective mode is decided **at delivery/prompt time**, not send time,
    so policy changes apply to already-queued messages too.
- Enforcement points (both, belt and braces):
  1. Plugin `Delivery` path (OpenCode prompt): resolve effective mode
     inside `Delivery.send()` (single point for deliver + retryPending)
     immediately before `gateway.prompt`; pass resolved mode.
     **Fail-safe pin:** the resolver is an optional `DeliveryDeps` field —
     when absent (in-process bug, future call site forgetting it), every
     delivery downgrades to `queue`. Never honor a steer request by default.
  2. Wake poller (Codex): `--resume` (the steer-equivalent) only when
     resolved mode is `steer`; otherwise plain `codex queue` (surfaces on
     next run). Queue text unchanged.
- MCP surface unchanged: `bus_send` keeps its `delivery` arg (sender
  *requests* steer); no new MCP methods/fields. Purity rule intact.
- BrokerClient parity: `getSteeringPolicy`/`setSteeringPolicy`/
  `resolveDeliveryMode` local + remote RPC (same seam as trust methods).
  In-process transport: no broker ⇒ policy source is plugin options
  (`steeringFrom`, default `nobody`); same resolution logic, stated scope.
- Doctor visibility: per-recipient policy shown next to trust state
  (`steering: nobody|allowlist|all`), so "silent steer" is impossible to
  misread.

## Semantics ladder (honest)

- `queue` (default everywhere): message surfaces at recipient's next step.
  Safe, always available. This is the product's baseline delivery.
- `steer` (recipient-granted only): mid-turn prompt. Requires recipient
  opt-in (`all`, or `allowlist` + sender listed). Even then the external
  banner applies and content remains untrusted input (Hermes contract) —
  steer is attention, never authority.

## Done-gate

1. Policy `nobody`: sender `steer` request → delivered as `queue`
   (prompt call asserts mode), banner intact.
2. Policy `all`: sender `steer` → `steer` honored.
3. Policy `allowlist`: listed sender `steer` honored; unlisted → `queue`.
   Allowlist here is the existing trust allowlist; sender not in it also
   fails delivery creation earlier (1.5) — steering check is second line.
4. Policy change applies to already-queued steers (decision at prompt time).
5. Remote parity: policy set/get/resolve over RPC round-trips; wrong token
   rejected on new methods.
6. Wake poller: `--resume` passed only when resolved mode is `steer`.
7. Full suite + typecheck green; pack smoke still green.

## Out of scope

HMAC signing (v2 gate before any "trusted steer" claim), per-sender-pair
steer granularity beyond allowlist membership, dashboard controls
(dashboard frozen — doctor CLI only).
