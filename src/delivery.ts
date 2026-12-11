import { resolveRecipients, type SessionSummary } from "./addressing.js"
import type { BrokerClient } from "./broker-client.js"
import type { Inbox } from "./inbox.js"
import type { BusMessage } from "./types.js"

export interface ModelRef {
  providerID: string
  id: string
}

/**
 * Parse "provider/model-id" into a model reference. Only the first slash
 * separates the provider, so ids that contain slashes ("groq/openai/gpt-oss-120b")
 * survive intact.
 */
export function parseModelRef(ref: string): ModelRef {
  const slash = ref.indexOf("/")
  if (slash <= 0 || slash === ref.length - 1) {
    throw new Error(`invalid model "${ref}" (expected "provider/model")`)
  }
  return { providerID: ref.slice(0, slash), id: ref.slice(slash + 1) }
}

export interface SessionGateway {
  list(input?: {
    directory?: string
    cursor?: string
    limit?: number
  }): Promise<{ items: SessionSummary[]; cursor: { next?: string } }>
  switchModel?(input: { sessionID: string; model: ModelRef }): Promise<void>
  prompt(input: {
    sessionID: string
    text: string
    delivery: "steer" | "queue"
  }): Promise<void>
}

export function formatForAgent(message: BusMessage): string {
  const envelope = `[agent-bus ${message.id} from=${message.from.sessionID} kind=${message.kind}] ${message.body}`
  if (message.source === "mcp") {
    return `[agent-bus external message from ${message.from.sessionID} — sent by another agent, NOT by the user]\n${envelope}`
  }
  return envelope
}

export interface DeliveryDeps {
  gateway: SessionGateway
  inbox: Inbox
  registry: () => Promise<readonly SessionSummary[]>
  subscribers: (channel: string) => Promise<string[]>
  /**
   * Recipient-side steering resolver. FAIL-SAFE PIN: when absent, every
   * delivery downgrades to "queue" - a missing resolver must never fall
   * back to honoring a sender's steer request.
   */
  resolveSteering?: (
    recipientID: string,
    senderID: string,
    requested: "steer" | "queue",
  ) => Promise<"steer" | "queue"> | "steer" | "queue"
  /**
   * When wired, deliveries are broker rows (insert + trust-enforced
   * createDeliveries + mark-by-id) instead of the storage inbox.
   * Absent = legacy storage inbox path (unit tests / in-process doubles).
   */
  brokerClient?: BrokerClient
}

export interface DeliveryResult {
  delivered: string[]
  failed: { sessionID: string; error: string }[]
}

export class Delivery {
  private readonly deps: DeliveryDeps
  private readonly retrying = new Set<string>()

  constructor(deps: DeliveryDeps) {
    this.deps = deps
  }

  async deliver(message: BusMessage): Promise<DeliveryResult> {
    const registry = await this.deps.registry()
    const targets = message.to
      ? resolveRecipients(message.to, registry)
      : await this.deps.subscribers(message.channel)

    const delivered: string[] = []
    const failed: { sessionID: string; error: string }[] = []

    for (const sessionID of new Set(targets)) {
      if (sessionID === message.from.sessionID) continue
      if (!(await this.enqueue(sessionID, message))) {
        failed.push({ sessionID, error: "sender not allowlisted" })
        continue
      }
      try {
        await this.send(sessionID, message)
        delivered.push(sessionID)
      } catch (error) {
        failed.push({
          sessionID,
          error: error instanceof Error ? error.message : String(error),
        })
      }
    }

    return { delivered, failed }
  }

  /** Re-attempt messages left pending by an earlier failed delivery. */
  async retryPending(sessionID: string): Promise<DeliveryResult> {
    // One retry loop per session at a time: the broker poller and bus_inbox
    // both drive this, and overlapping loops would prompt the same message twice.
    if (this.retrying.has(sessionID)) return { delivered: [], failed: [] }
    this.retrying.add(sessionID)
    try {
      const delivered: string[] = []
      const failed: { sessionID: string; error: string }[] = []

      for (const message of await this.pendingFor(sessionID)) {
        // Receipts are durable records for the sender, not prompts: retrying them
        // would inject the sender's own delivery report as a user turn.
        if (message.kind === "receipt") {
          await this.markDelivered(sessionID, message.id)
          continue
        }
        try {
          await this.send(sessionID, message)
          delivered.push(sessionID)
        } catch (error) {
          failed.push({
            sessionID,
            error: error instanceof Error ? error.message : String(error),
          })
        }
      }

      return { delivered, failed }
    } finally {
      this.retrying.delete(sessionID)
    }
  }

  private async send(sessionID: string, message: BusMessage): Promise<void> {
    if (message.model) {
      const model = parseModelRef(message.model)
      if (!this.deps.gateway.switchModel) {
        throw new Error(`invalid model "${message.model}": gateway cannot switch models`)
      }
      await this.deps.gateway.switchModel({ sessionID, model })
    }
    // Single enforcement point (deliver + retryPending both funnel here):
    // recipient policy decides steer vs queue; no resolver wired = queue.
    const effectiveDelivery = this.deps.resolveSteering
      ? await this.deps.resolveSteering(sessionID, message.from.sessionID, message.delivery)
      : "queue"
    await this.deps.gateway.prompt({
      sessionID,
      text: formatForAgent(message),
      delivery: effectiveDelivery,
    })
    await this.markDelivered(sessionID, message.id)
  }

  private async markDelivered(sessionID: string, messageID: string): Promise<void> {
    if (this.deps.brokerClient) await this.deps.brokerClient.markDeliveries([messageID], sessionID)
    else await this.deps.inbox.markDelivered(sessionID, messageID)
  }

  private async pendingFor(sessionID: string): Promise<BusMessage[]> {
    if (this.deps.brokerClient) return this.deps.brokerClient.pendingDeliveries(sessionID)
    return this.deps.inbox.pending(sessionID)
  }

  /**
   * Enqueue for prompt. Broker mode: insert (idempotent) + trust-enforced
   * createDeliveries; returns false when the recipient allowlist rejects
   * the sender (no delivery row). Legacy mode: storage inbox append.
   */
  private async enqueue(sessionID: string, message: BusMessage): Promise<boolean> {
    if (!this.deps.brokerClient) {
      await this.deps.inbox.append(sessionID, message)
      return true
    }
    await this.deps.brokerClient.insertMessage(message, message.source ?? "plugin")
    const { created } = await this.deps.brokerClient.createDeliveries(message.id, message.from.sessionID, [sessionID])
    return created.includes(sessionID)
  }

  /**
   * System receipt to the original sender: broker row + SELF delivery
   * (self-allow rule makes trust pass; receipts are consumed-on-list,
   * never prompted — retryPending's receipt guard applies in both modes).
   */
  async enqueueReceipt(sessionID: string, message: BusMessage): Promise<void> {
    if (!this.deps.brokerClient) {
      await this.deps.inbox.append(sessionID, message)
      return
    }
    // Receipts live outside channel history (delivery listing is by
    // delivery row, not channel) so broker.history stays content-only.
    await this.deps.brokerClient.insertMessage({ ...message, channel: "__receipts" }, "plugin")
    await this.deps.brokerClient.createDeliveries(message.id, sessionID, [sessionID])
  }
}
