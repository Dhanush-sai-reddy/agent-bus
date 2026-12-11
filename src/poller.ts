import { appendFileSync, mkdirSync } from "node:fs"
import { homedir } from "node:os"
import { join } from "node:path"
import type { Broker } from "./broker.js"
import type { BrokerClient } from "./broker-client.js"
import type { Inbox } from "./inbox.js"

function auditRejection(recipientID: string, senderID: string, messageID: string) {
  try {
    const dir = process.env.AGENT_BUS_STATE_DIR || join(homedir(), ".local/share/opencode/agent-bus")
    mkdirSync(dir, { recursive: true })
    appendFileSync(join(dir, "wake.log"), JSON.stringify({
      ts: Date.now(), alias: recipientID, thread: "", id: messageID,
      result: "error", error: `allowlist rejected sender ${senderID} (plugin second line)`,
    }) + "\n")
  } catch { /* audit is best-effort; rejection itself already recorded in broker */ }
}

/**
 * Bus prompt for externally queued mail.
 *
 * Messages arriving over MCP (or another process) sit in the broker as
 * pending deliveries. Without this poller the recipient session would only
 * see them when it next called bus_inbox — a mailbox, not a bus. The poller
 * claims deliveries for sessions this process knows, appends them to the
 * plugin inbox, and hands prompting to `deliverPending` (the same guarded
 * retry path bus_inbox uses, so a message is never prompted twice).
 */

export interface PollerDeps {
  broker: Broker
  inbox: Inbox
  deliverPending: (sessionID: string) => Promise<unknown>
  sessions: readonly string[]
  /**
   * Broker-mode path: peek pending via client, trust-check, then let
   * deliverPending (Delivery.retryPending in broker mode) prompt + mark.
   * Absent = legacy claim-into-storage-inbox path.
   */
  brokerClient?: BrokerClient
}

export async function pollBrokerDeliveries(deps: PollerDeps): Promise<void> {
  if (deps.brokerClient) {
    const client = deps.brokerClient
    for (const sessionID of deps.sessions) {
      let pending
      try {
        pending = await client.pendingDeliveries(sessionID)
      } catch (error) {
        console.error("[agent-bus] broker pending failed", sessionID, error)
        continue
      }
      if (pending.length === 0) continue
      // Second line (broker creation is first): reject unallowlisted here too.
      const allow = await client.getAllowlist(sessionID).catch(() => null)
      let acceptedAny = false
      for (const message of pending) {
        if (message.kind === "receipt") { acceptedAny = true; continue } // consumed silently by retryPending
        if (allow !== null && !allow.includes(message.from.sessionID)) {
          await client.recordRejection(sessionID, message.from.sessionID, message.id).catch(() => {})
          await client.markDeliveries([message.id], sessionID).catch(() => {})
          auditRejection(sessionID, message.from.sessionID, message.id)
          continue
        }
        acceptedAny = true
      }
      if (!acceptedAny) continue
      try {
        await deps.deliverPending(sessionID)
      } catch (error) {
        console.error("[agent-bus] broker prompt failed", sessionID, error)
      }
    }
    return
  }
  for (const sessionID of deps.sessions) {
    let claimed
    try {
      claimed = deps.broker.claimDeliveries(sessionID)
    } catch (error) {
      console.error("[agent-bus] broker claim failed", sessionID, error)
      continue
    }
    if (claimed.length === 0) continue
    // Second line of trust enforcement: broker createDeliveries is the first;
    // this catches local writers that bypassed it. Rejected = consumed
    // (already claimed), recorded, never prompted.
    const allow = typeof deps.broker.getAllowlist === "function" ? deps.broker.getAllowlist(sessionID) : null
    const accepted = []
    for (const message of claimed) {
      if (allow !== null && !allow.includes(message.from.sessionID)) {
        deps.broker.recordRejection?.(sessionID, message.from.sessionID, message.id)
        auditRejection(sessionID, message.from.sessionID, message.id)
        continue
      }
      accepted.push(message)
    }
    for (const message of accepted) {
      await deps.inbox.append(sessionID, message)
    }
    if (accepted.length === 0) continue
    try {
      await deps.deliverPending(sessionID)
    } catch (error) {
      // Messages stay pending in the plugin inbox; the next bus_inbox or
      // poll tick retries them. The broker claim already happened once.
      console.error("[agent-bus] broker prompt failed", sessionID, error)
    }
  }
}

/** Run the poller on an interval until stopped. Returns the stop function. */
export function startBrokerPoller(
  deps: Omit<PollerDeps, "sessions"> & { sessions: () => readonly string[] },
  intervalMs: number = 3000,
): () => void {
  let running = false
  const tick = async () => {
    if (running) return
    running = true
    try {
      await pollBrokerDeliveries({ ...deps, sessions: deps.sessions() })
    } catch (error) {
      console.error("[agent-bus] broker poll failed", error)
    } finally {
      running = false
    }
  }
  const timer = setInterval(() => void tick(), intervalMs)
  timer.unref()
  void tick()
  return () => clearInterval(timer)
}
