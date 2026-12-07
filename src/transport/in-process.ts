import type { BusMessage, BusTransport, JsonStore } from "../types.js"

export function createInProcessTransport(
  store: JsonStore,
  opts: { historyLimit?: number } = {},
): BusTransport {
  const historyLimit = opts.historyLimit ?? 200
  const listeners = new Map<string, Set<(m: BusMessage) => void>>()
  const historyKey = (channel: string) => `bus/channel/${channel}/history`

  const readHistory = async (channel: string): Promise<BusMessage[]> => {
    return ((await store.get(historyKey(channel))) as BusMessage[] | undefined) ?? []
  }

  return {
    async publish(channel, message) {
      const next = [...(await readHistory(channel)), message].slice(-historyLimit)
      await store.set(historyKey(channel), next)
      for (const handler of listeners.get(channel) ?? []) handler(message)
    },
    subscribe(channel, handler) {
      const set = listeners.get(channel) ?? new Set()
      set.add(handler)
      listeners.set(channel, set)
      return () => {
        set.delete(handler)
      }
    },
    async history(channel, limit) {
      const existing = await readHistory(channel)
      return existing.slice(-(limit ?? historyLimit))
    },
  }
}
