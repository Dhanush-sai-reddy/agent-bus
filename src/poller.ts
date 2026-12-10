import type { Broker } from "./broker.js"
import type { Inbox } from "./inbox.js"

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
}

export async function pollBrokerDeliveries(deps: PollerDeps): Promise<void> {
  for (const sessionID of deps.sessions) {
    let claimed
    try {
      claimed = deps.broker.claimDeliveries(sessionID)
    } catch (error) {
      console.error("[agent-bus] broker claim failed", sessionID, error)
      continue
    }
    if (claimed.length === 0) continue
    for (const message of claimed) {
      await deps.inbox.append(sessionID, message)
    }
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
