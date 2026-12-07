import { resolveRecipients, type SessionSummary } from "./addressing.js"
import type { Inbox } from "./inbox.js"
import type { BusMessage } from "./types.js"

export interface SessionGateway {
  list(input?: {
    directory?: string
    cursor?: string
    limit?: number
  }): Promise<{ items: SessionSummary[]; cursor: { next?: string } }>
  prompt(input: {
    sessionID: string
    text: string
    delivery: "steer" | "queue"
  }): Promise<void>
}

export function formatForAgent(message: BusMessage): string {
  return `[agent-bus ${message.id} from=${message.from.sessionID} kind=${message.kind}] ${message.body}`
}

export interface DeliveryDeps {
  gateway: SessionGateway
  inbox: Inbox
  registry: () => Promise<readonly SessionSummary[]>
  subscribers: (channel: string) => Promise<string[]>
}

export interface DeliveryResult {
  delivered: string[]
  failed: { sessionID: string; error: string }[]
}

export class Delivery {
  private readonly deps: DeliveryDeps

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
      await this.deps.inbox.append(sessionID, message)
      try {
        await this.deps.gateway.prompt({
          sessionID,
          text: formatForAgent(message),
          delivery: message.delivery,
        })
        await this.deps.inbox.markDelivered(sessionID, message.id)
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
    const delivered: string[] = []
    const failed: { sessionID: string; error: string }[] = []

    for (const message of await this.deps.inbox.pending(sessionID)) {
      try {
        await this.deps.gateway.prompt({
          sessionID,
          text: formatForAgent(message),
          delivery: message.delivery,
        })
        await this.deps.inbox.markDelivered(sessionID, message.id)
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
}
