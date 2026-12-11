import type { BrokerClient } from "../broker-client.js"
import type { BusMessage, BusTransport } from "../types.js"

/**
 * BusTransport over the BrokerClient seam (local SQLite or remote RPC).
 * History/deliveries live in the broker (only store); listeners remain
 * process-local, matching prior transports' semantics.
 */
export class BrokerTransport implements BusTransport {
  private readonly listeners = new Map<string, Set<(m: BusMessage) => void>>()

  constructor(
    private readonly client: BrokerClient,
    private readonly opts: { historyLimit?: number } = {},
  ) {}

  async publish(channel: string, message: BusMessage): Promise<void> {
    await this.client.insertMessage(message, "plugin")
    for (const handler of this.listeners.get(channel) ?? []) handler(message)
  }

  subscribe(channel: string, handler: (m: BusMessage) => void): () => void {
    const set = this.listeners.get(channel) ?? new Set()
    set.add(handler)
    this.listeners.set(channel, set)
    return () => { set.delete(handler) }
  }

  async history(channel: string, limit?: number): Promise<BusMessage[]> {
    return this.client.history(channel, limit ?? this.opts.historyLimit ?? 200)
  }
}
