import type { BusMessage, BusTransport, JsonStore } from "../types.js"

/**
 * Legacy in-process transport (storage-backed history).
 * Retained as a unit-test double; the plugin no longer wires it (R1:
 * plugin is always broker-backed via BrokerTransport).
 */
export function createInProcessTransport(
  store: JsonStore,
  opts: { historyLimit?: number } = {},
): BusTransport {
  const historyLimit = opts.historyLimit ?? 200
  const listeners = new Map<string, Set<(m: BusMessage) => void>>()
  const historyKey = (channel: string) => `bus/channel/${channel}/history`
  const queues = new Map<string, Promise<unknown>>()

  // History is read-modify-write, so publishes for one channel run in order.
  const serialize = <T>(channel: string, task: () => Promise<T>): Promise<T> => {
    const previous = queues.get(channel) ?? Promise.resolve()
    const next = previous.then(task, task)
    queues.set(
      channel,
      next.catch(() => {}),
    )
    return next
  }

  const readHistory = async (channel: string): Promise<BusMessage[]> => {
    return ((await store.get(historyKey(channel))) as BusMessage[] | undefined) ?? []
  }

  return {
    async publish(channel, message) {
      await serialize(channel, async () => {
        const next = [...(await readHistory(channel)), message].slice(-historyLimit)
        await store.set(historyKey(channel), next)
      })
      for (const handler of listeners.get(channel) ?? []) handler(message)
    },
    subscribe(channel, handler) {
      const set = listeners.get(channel) ?? new Set()
      set.add(handler)
      listeners.set(channel, set)
      return () => { set.delete(handler) }
    },
    async history(channel, limit) {
      const existing = await readHistory(channel)
      return existing.slice(-(limit ?? historyLimit))
    },
  }
}
