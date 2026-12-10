import type { Broker } from "../broker.js"
import type { BusMessage, BusTransport } from "../types.js"

/**
 * BusTransport over the shared SQLite broker. History is durable and visible
 * to other processes; listeners remain process-local, exactly like the
 * in-process adapter.
 */
export class SqliteTransport implements BusTransport {
  private readonly broker: Broker
  private readonly historyLimit: number
  private readonly listeners = new Map<string, Set<(m: BusMessage) => void>>()

  constructor(broker: Broker, opts: { historyLimit?: number } = {}) {
    this.broker = broker
    this.historyLimit = opts.historyLimit ?? 200
  }

  async publish(channel: string, message: BusMessage): Promise<void> {
    this.broker.insertMessage(message, "plugin")
    for (const handler of this.listeners.get(channel) ?? []) handler(message)
  }

  subscribe(channel: string, handler: (m: BusMessage) => void): () => void {
    const set = this.listeners.get(channel) ?? new Set()
    set.add(handler)
    this.listeners.set(channel, set)
    return () => {
      set.delete(handler)
    }
  }

  async history(channel: string, limit?: number): Promise<BusMessage[]> {
    return this.broker.history(channel, limit ?? this.historyLimit)
  }
}
