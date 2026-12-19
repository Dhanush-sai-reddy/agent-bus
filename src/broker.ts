import { DatabaseSync } from "node:sqlite"
import { createHash, randomBytes, timingSafeEqual } from "node:crypto"
import { homedir } from "node:os"
import { dirname, join } from "node:path"
import { mkdirSync } from "node:fs"
import type { BusMessage } from "./types.js"
import { resolveSteeringMode, type DeliveryMode, type SteeringMode } from "./steering.js"

export type { SteeringMode, DeliveryMode }

/** Broker file location: explicit arg, then $AGENT_BUS_DB, then the default under ~/.local/share. */
export function resolveBrokerPath(explicit?: string): string {
  const path =
    explicit ??
    process.env.AGENT_BUS_DB ??
    join(homedir(), ".local/share/opencode/agent-bus/broker.db")
  if (path !== ":memory:") mkdirSync(dirname(path), { recursive: true })
  return path
}

export interface BrokerSession {
  sessionID: string
  agent?: string
  title?: string
  model?: string
  workspace?: string
  seenAt: number
}

export type MessageSource = "plugin" | "mcp"

const SCHEMA = `
CREATE TABLE IF NOT EXISTS sessions (
  session_id TEXT PRIMARY KEY,
  agent TEXT,
  title TEXT,
  model TEXT,
  workspace TEXT,
  seen_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS messages (
  id TEXT PRIMARY KEY,
  ts INTEGER NOT NULL,
  channel TEXT NOT NULL,
  from_session TEXT NOT NULL,
  kind TEXT NOT NULL,
  source TEXT NOT NULL,
  payload TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS messages_channel_ts ON messages(channel, ts);
CREATE TABLE IF NOT EXISTS subscriptions (
  channel TEXT NOT NULL,
  session_id TEXT NOT NULL,
  PRIMARY KEY (channel, session_id)
);
CREATE TABLE IF NOT EXISTS deliveries (
  message_id TEXT NOT NULL,
  session_id TEXT NOT NULL,
  delivered_at INTEGER,
  PRIMARY KEY (message_id, session_id)
);
CREATE TABLE IF NOT EXISTS allowlist (
  recipient_id TEXT NOT NULL,
  sender_id TEXT NOT NULL,
  PRIMARY KEY (recipient_id, sender_id)
);
CREATE TABLE IF NOT EXISTS trust_policy (
  recipient_id TEXT PRIMARY KEY,
  configured_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS steering_policy (
  recipient_id TEXT PRIMARY KEY,
  mode TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS tasks (
  task_id TEXT PRIMARY KEY,
  channel TEXT NOT NULL,
  goal TEXT NOT NULL,
  owner_id TEXT,
  state TEXT NOT NULL,
  result TEXT,
  lease_expires_at INTEGER,
  created_at INTEGER NOT NULL,
  updated_at INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS config (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS peer_tokens (
  peer_id TEXT PRIMARY KEY,
  token_hash TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS rejections (
  recipient_id TEXT NOT NULL,
  sender_id TEXT NOT NULL,
  message_id TEXT,
  ts INTEGER NOT NULL
);
`

interface SessionRow {
  session_id: string
  agent: string | null
  title: string | null
  model: string | null
  workspace: string | null
  seen_at: number
}

const toSession = (row: SessionRow): BrokerSession => ({
  sessionID: row.session_id,
  agent: row.agent ?? undefined,
  title: row.title ?? undefined,
  model: row.model ?? undefined,
  workspace: row.workspace ?? undefined,
  seenAt: row.seen_at,
})

export class Broker {
  private readonly db: DatabaseSync

  constructor(path: string) {
    this.db = new DatabaseSync(path)
    this.db.exec("PRAGMA journal_mode = WAL;")
    this.db.exec("PRAGMA busy_timeout = 5000;")
    this.db.exec(SCHEMA)
    // Migration for pre-1.5 DBs: rejections gains message_id.
    const rejCols = this.db.prepare("PRAGMA table_info(rejections)").all() as unknown as { name: string }[]
    if (!rejCols.some((c) => c.name === "message_id")) {
      this.db.exec("ALTER TABLE rejections ADD COLUMN message_id TEXT")
    }
  }

  close(): void {
    this.db.close()
  }

  upsertSession(input: Omit<BrokerSession, "seenAt">, seenAt: number = Date.now()): void {
    this.db
      .prepare(
        `INSERT INTO sessions (session_id, agent, title, model, workspace, seen_at)
         VALUES (?, ?, ?, ?, ?, ?)
         ON CONFLICT(session_id) DO UPDATE SET
           agent = COALESCE(excluded.agent, sessions.agent),
           title = COALESCE(excluded.title, sessions.title),
           model = COALESCE(excluded.model, sessions.model),
           workspace = COALESCE(excluded.workspace, sessions.workspace),
           seen_at = excluded.seen_at`,
      )
      .run(
        input.sessionID,
        input.agent ?? null,
        input.title ?? null,
        input.model ?? null,
        input.workspace ?? null,
        seenAt,
      )
  }

  listSessions(): BrokerSession[] {
    const rows = this.db
      .prepare("SELECT * FROM sessions ORDER BY seen_at DESC")
      .all() as unknown as SessionRow[]
    return rows.map(toSession)
  }

  /** Sessions seen within the window; the peer/dashboard view of "active". */
  listActiveSessions(withinMs: number = 15 * 60_000, now: number = Date.now()): BrokerSession[] {
    return this.listSessions().filter((s) => now - s.seenAt <= withinMs)
  }

  deleteSession(sessionID: string): void {
    this.db.prepare("DELETE FROM sessions WHERE session_id = ?").run(sessionID)
  }

  insertMessage(message: BusMessage, source: MessageSource): void {
    this.db
      .prepare(
        `INSERT OR IGNORE INTO messages (id, ts, channel, from_session, kind, source, payload)
         VALUES (?, ?, ?, ?, ?, ?, ?)`,
      )
      .run(
        message.id,
        message.ts,
        message.channel,
        message.from.sessionID,
        message.kind,
        source,
        JSON.stringify(message),
      )
    // Slice 2: task-kind messages auto-create an unclaimed ownership row.
    if (message.kind === "task") {
      this.db.prepare(
        `INSERT OR IGNORE INTO tasks (task_id, channel, goal, owner_id, state, result, lease_expires_at, created_at, updated_at)
         VALUES (?, ?, ?, NULL, 'unclaimed', NULL, NULL, ?, ?)`,
      ).run(message.id, message.channel, message.body.slice(0, 500), message.ts, message.ts)
    }
  }

  // ---- Slice 2: task ownership (atomic claim, owner-only completion,
  // coordinator-approved steal; claim alone is the minimum, coordinator
  // arbitration handles stale/deadlock - see spec). ----

  claimTask(taskID: string, ownerID: string): { ok: boolean; error?: string; owner?: string; state?: string } {
    const now = Date.now()
    const row = this.db.prepare("SELECT owner_id, state, lease_expires_at FROM tasks WHERE task_id = ?").get(taskID) as unknown as { owner_id: string | null; state: string; lease_expires_at: number | null } | undefined
    if (!row) return { ok: false, error: `unknown task ${taskID}` }
    if (row.state === "completed" || row.state === "failed") return { ok: false, error: `task ${taskID} is ${row.state}`, owner: row.owner_id ?? undefined, state: row.state }
    // Expired-lease takeover: a task whose owner's lease lapsed is claimable
    // by anyone (dead-owner recovery without a coordinator). A live lease
    // still blocks everyone else; the UPDATE below stays atomic.
    const res = this.db.prepare(
      `UPDATE tasks SET owner_id = ?, state = 'accepted', lease_expires_at = ?, updated_at = ?
       WHERE task_id = ? AND (owner_id IS NULL OR owner_id = ? OR (lease_expires_at IS NOT NULL AND lease_expires_at < ?))`,
    ).run(ownerID, now + 900_000, now, taskID, ownerID, now)
    if (!res.changes) return { ok: false, error: `task ${taskID} already owned by ${row.owner_id} (state ${row.state}, lease valid)`, owner: row.owner_id ?? undefined, state: row.state }
    return { ok: true, owner: ownerID, state: "accepted" }
  }

  completeTask(taskID: string, ownerID: string, result: string): { ok: boolean; error?: string } {
    const res = this.db.prepare(
      "UPDATE tasks SET state = 'completed', result = ?, updated_at = ? WHERE task_id = ? AND owner_id = ? AND state = 'accepted'",
    ).run(result, Date.now(), taskID, ownerID)
    return res.changes ? { ok: true } : { ok: false, error: `task ${taskID} not completable by ${ownerID} (not owner or not accepted)` }
  }

  failTask(taskID: string, ownerID: string): { ok: boolean; error?: string } {
    const res = this.db.prepare(
      "UPDATE tasks SET state = 'failed', updated_at = ? WHERE task_id = ? AND owner_id = ? AND state = 'accepted'",
    ).run(Date.now(), taskID, ownerID)
    return res.changes ? { ok: true } : { ok: false, error: `task ${taskID} not failable by ${ownerID} (not owner or not accepted)` }
  }

  getCoordinator(): string | null {
    const row = this.db.prepare("SELECT value FROM config WHERE key = 'coordinator'").get() as unknown as { value: string } | undefined
    return row?.value ?? null
  }

  setCoordinator(sessionID: string): void {
    this.db.prepare("INSERT INTO config (key, value) VALUES ('coordinator', ?) ON CONFLICT(key) DO UPDATE SET value = excluded.value").run(sessionID)
  }

  /** Coordinator-approved transfer. No silent takeover; stale expiry is coordinator-invoked only. */
  stealTask(taskID: string, coordinatorID: string, newOwnerID: string): { ok: boolean; error?: string } {
    const coord = this.getCoordinator()
    if (coord !== coordinatorID) return { ok: false, error: `only coordinator ${coord ?? "(unset)"} may steal tasks` }
    const res = this.db.prepare(
      "UPDATE tasks SET owner_id = ?, state = 'accepted', lease_expires_at = ?, updated_at = ? WHERE task_id = ? AND state NOT IN ('completed', 'failed')",
    ).run(newOwnerID, Date.now() + 900_000, Date.now(), taskID)
    return res.changes ? { ok: true } : { ok: false, error: `task ${taskID} not stealable (unknown or terminal)` }
  }

  /** Create a per-peer bearer token (plaintext returned once; SHA-256 hash stored). */
  createPeerToken(peerID: string): string {
    const token = `abp_${randomBytes(24).toString("hex")}`
    const hash = createHash("sha256").update(token).digest("hex")
    this.db.prepare("INSERT INTO peer_tokens (peer_id, token_hash) VALUES (?, ?) ON CONFLICT(peer_id) DO UPDATE SET token_hash = excluded.token_hash").run(peerID, hash)
    return token
  }

  revokePeerToken(peerID: string): boolean {
    const res = this.db.prepare("DELETE FROM peer_tokens WHERE peer_id = ?").run(peerID)
    return res.changes > 0
  }

  /** Resolve a plaintext peer token to its peer id, or null. Constant-time hash compare. */
  resolvePeerToken(token: string): string | null {
    if (!token) return null
    const hash = createHash("sha256").update(token).digest("hex")
    const rows = this.db.prepare("SELECT peer_id, token_hash FROM peer_tokens").all() as unknown as { peer_id: string; token_hash: string }[]
    for (const r of rows) {
      const a = Buffer.from(hash, "hex"); const b = Buffer.from(r.token_hash, "hex")
      if (a.length === b.length && timingSafeEqual(a, b)) return r.peer_id
    }
    return null
  }

  listTasks(filter: { state?: string; ownerID?: string } = {}): { taskID: string; channel: string; goal: string; ownerID: string | null; state: string; leaseExpiresAt: number | null; updatedAt: number }[] {
    const rows = this.db
      .prepare("SELECT task_id, channel, goal, owner_id, state, lease_expires_at, updated_at FROM tasks ORDER BY updated_at DESC")
      .all() as unknown as { task_id: string; channel: string; goal: string; owner_id: string | null; state: string; lease_expires_at: number | null; updated_at: number }[]
    return rows
      .filter((r) => (!filter.state || r.state === filter.state) && (!filter.ownerID || r.owner_id === filter.ownerID))
      .map((r) => ({ taskID: r.task_id, channel: r.channel, goal: r.goal, ownerID: r.owner_id, state: r.state, leaseExpiresAt: r.lease_expires_at, updatedAt: r.updated_at }))
  }

  history(channel: string, limit: number = 200): BusMessage[] {
    const rows = this.db
      .prepare("SELECT payload, source FROM messages WHERE channel = ? ORDER BY ts DESC, rowid DESC LIMIT ?")
      .all(channel, limit) as unknown as { payload: string; source: "plugin" | "mcp" }[]
    return rows.map((r) => ({ ...(JSON.parse(r.payload) as BusMessage), source: r.source })).reverse()
  }

  recentMessages(limit: number): BusMessage[] {
    const rows = this.db
      .prepare("SELECT payload, source FROM messages ORDER BY ts DESC, rowid DESC LIMIT ?")
      .all(limit) as unknown as { payload: string; source: "plugin" | "mcp" }[]
    return rows.map((r) => ({ ...(JSON.parse(r.payload) as BusMessage), source: r.source }))
  }

  upsertSubscription(channel: string, sessionID: string, active: boolean): void {
    if (active) {
      this.db
        .prepare("INSERT OR IGNORE INTO subscriptions (channel, session_id) VALUES (?, ?)")
        .run(channel, sessionID)
    } else {
      this.db
        .prepare("DELETE FROM subscriptions WHERE channel = ? AND session_id = ?")
        .run(channel, sessionID)
    }
  }

  subscribers(channel: string): string[] {
    const rows = this.db
      .prepare("SELECT session_id FROM subscriptions WHERE channel = ? ORDER BY session_id")
      .all(channel) as unknown as { session_id: string }[]
    return rows.map((r) => r.session_id)
  }

  listSubscriptions(): { channel: string; sessionID: string }[] {
    const rows = this.db
      .prepare("SELECT channel, session_id FROM subscriptions ORDER BY channel, session_id")
      .all() as unknown as { channel: string; session_id: string }[]
    return rows.map((r) => ({ channel: r.channel, sessionID: r.session_id }))
  }

  /** Recipient session ids for a message: direct session, agent name, or channel subscribers. */
  resolve(input: { to?: BusMessage["to"]; channel: string }): string[] {
    if (!input.to) return this.subscribers(input.channel)
    if ("sessionID" in input.to) {
      const row = this.db
        .prepare("SELECT session_id FROM sessions WHERE session_id = ?")
        .get(input.to.sessionID) as unknown as { session_id: string } | undefined
      return row ? [row.session_id] : []
    }
    const rows = this.db
      .prepare("SELECT session_id FROM sessions WHERE agent = ? ORDER BY session_id")
      .all(input.to.agent) as unknown as { session_id: string }[]
    return rows.map((r) => r.session_id)
  }

  /**
   * Replace a recipient's sender allowlist AND mark trust configured.
   * Empty array = configured-empty (deny-all). Unconfigured (no policy
   * row) is the distinct allow-all state - never conflate the two.
   */
  setAllowlist(recipientID: string, senderIDs: readonly string[]): void {
    this.db.prepare("DELETE FROM allowlist WHERE recipient_id = ?").run(recipientID)
    const stmt = this.db.prepare("INSERT OR IGNORE INTO allowlist (recipient_id, sender_id) VALUES (?, ?)")
    for (const s of senderIDs) stmt.run(recipientID, s)
    this.db.prepare(
      "INSERT INTO trust_policy (recipient_id, configured_at) VALUES (?, ?) ON CONFLICT(recipient_id) DO UPDATE SET configured_at = excluded.configured_at",
    ).run(recipientID, Date.now())
  }

  /** null = unconfigured (allow-all); [] = configured-empty (deny-all); else the configured senders. */
  getAllowlist(recipientID: string): string[] | null {
    const pol = this.db.prepare("SELECT recipient_id FROM trust_policy WHERE recipient_id = ?").get(recipientID)
    if (!pol) return null
    const rows = this.db
      .prepare("SELECT sender_id FROM allowlist WHERE recipient_id = ? ORDER BY sender_id")
      .all(recipientID) as unknown as { sender_id: string }[]
    return rows.map((r) => r.sender_id)
  }

  /**
   * True when sender may deliver to recipient (allow-all when unconfigured).
   * Self-delivery (receipts/system notes to own session) is always allowed.
   */
  isAllowlisted(recipientID: string, senderID: string): boolean {
    if (recipientID === senderID) return true
    const allow = this.getAllowlist(recipientID)
    return allow === null || allow.includes(senderID)
  }

  recordRejection(recipientID: string, senderID: string, messageID?: string): void {
    this.db.prepare("INSERT INTO rejections (recipient_id, sender_id, message_id, ts) VALUES (?, ?, ?, ?)").run(recipientID, senderID, messageID ?? null, Date.now())
  }

  /** Rejected-delivery counts per recipient (doctor visibility, never silent). */
  rejectionCounts(): Record<string, number> {
    const rows = this.db
      .prepare("SELECT recipient_id, COUNT(*) AS n FROM rejections GROUP BY recipient_id")
      .all() as unknown as { recipient_id: string; n: number }[]
    return Object.fromEntries(rows.map((r) => [r.recipient_id, r.n]))
  }

  /** Recipient steering policy; unconfigured defaults to "nobody" (queue-only). */
  getSteeringPolicy(recipientID: string): SteeringMode {
    const row = this.db.prepare("SELECT mode FROM steering_policy WHERE recipient_id = ?").get(recipientID) as unknown as { mode: SteeringMode } | undefined
    return row?.mode ?? "nobody"
  }

  setSteeringPolicy(recipientID: string, mode: SteeringMode): void {
    this.db.prepare(
      "INSERT INTO steering_policy (recipient_id, mode) VALUES (?, ?) ON CONFLICT(recipient_id) DO UPDATE SET mode = excluded.mode",
    ).run(recipientID, mode)
  }

  /** Effective delivery mode for (recipient, sender, requested) under current policy+allowlist. */
  resolveDeliveryMode(recipientID: string, senderID: string, requested: DeliveryMode): DeliveryMode {
    return resolveSteeringMode(this.getSteeringPolicy(recipientID), this.getAllowlist(recipientID), senderID, requested)
  }

  /**
   * Create deliveries, enforcing per-recipient sender allowlists.
   * Pinned contract: (messageID, senderID, sessionIDs) -> {created, rejected[]}.
   * Check + rejection audit write happen in ONE transaction, so the
   * rejected-count doctor shows can never diverge from enforcement.
   * Rejected recipients get NO delivery row.
   */
  createDeliveries(
    messageID: string,
    senderID: string,
    sessionIDs: readonly string[],
  ): { created: string[]; rejected: string[] } {
    const stmt = this.db.prepare(
      "INSERT OR IGNORE INTO deliveries (message_id, session_id, delivered_at) VALUES (?, ?, NULL)",
    )
    const created: string[] = []
    const rejected: string[] = []
    this.db.exec("BEGIN IMMEDIATE")
    try {
      for (const sessionID of sessionIDs) {
        if (!this.isAllowlisted(sessionID, senderID)) {
          this.recordRejection(sessionID, senderID, messageID)
          rejected.push(sessionID)
          continue
        }
        stmt.run(messageID, sessionID)
        created.push(sessionID)
      }
      this.db.exec("COMMIT")
    } catch (e) {
      this.db.exec("ROLLBACK")
      throw e
    }
    return { created, rejected }
  }

  /** Recent messages delivered (or pending) to a session, newest first — inbox listing parity with legacy storage inbox (includes already-delivered). */
  listSessionMessages(sessionID: string, limit: number = 200): BusMessage[] {
    const rows = this.db
      .prepare(
        `SELECT m.payload, m.source FROM deliveries d JOIN messages m ON m.id = d.message_id
         WHERE d.session_id = ? ORDER BY m.ts DESC, m.rowid DESC LIMIT ?`,
      )
      .all(sessionID, limit) as unknown as { payload: string; source: "plugin" | "mcp" }[]
    return rows.map((r) => ({ ...(JSON.parse(r.payload) as BusMessage), source: r.source }))
  }

  pendingDeliveries(sessionID: string): BusMessage[] {
    const rows = this.db
      .prepare(
        `SELECT m.payload, m.source FROM deliveries d JOIN messages m ON m.id = d.message_id
         WHERE d.session_id = ? AND d.delivered_at IS NULL
         ORDER BY m.ts ASC, m.rowid ASC`,
      )
      .all(sessionID) as unknown as { payload: string; source: "plugin" | "mcp" }[]
    return rows.map((r) => ({ ...(JSON.parse(r.payload) as BusMessage), source: r.source }))
  }

  /**
   * Atomically claim all pending deliveries for a session: returns them and
   * marks them delivered in one transaction, so two pollers (or a poller and
   * a bus_inbox pull) in different processes cannot prompt twice.
   */
  claimDeliveries(sessionID: string, at: number = Date.now()): BusMessage[] {
    this.db.exec("BEGIN IMMEDIATE")
    try {
      const pending = this.pendingDeliveries(sessionID)
      if (pending.length > 0) {
        this.markDeliveries(
          pending.map((m) => m.id),
          sessionID,
          at,
        )
      }
      this.db.exec("COMMIT")
      return pending
    } catch (error) {
      this.db.exec("ROLLBACK")
      throw error
    }
  }

  markDeliveries(messageIDs: readonly string[], sessionID: string, at: number = Date.now()): void {
    const stmt = this.db.prepare(
      "UPDATE deliveries SET delivered_at = ? WHERE message_id = ? AND session_id = ?",
    )
    for (const id of messageIDs) stmt.run(at, id, sessionID)
  }

  counts(): { sessions: number; messages: number; pendingDeliveries: number } {
    const one = (sql: string) =>
      (this.db.prepare(sql).get() as unknown as { n: number }).n
    return {
      sessions: one("SELECT COUNT(*) AS n FROM sessions"),
      messages: one("SELECT COUNT(*) AS n FROM messages"),
      pendingDeliveries: one("SELECT COUNT(*) AS n FROM deliveries WHERE delivered_at IS NULL"),
    }
  }
}
