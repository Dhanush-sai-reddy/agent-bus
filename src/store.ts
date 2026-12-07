import type { JsonStore } from "./types.js"

/** The subset of `ctx.storage` the plugin uses; mirrors the OpenCode plugin storage API. */
export interface StorageLike {
  get(key: string): Promise<unknown | undefined>
  set(key: string, value: unknown): Promise<void>
  remove(key: string): Promise<void>
  scan(options: {
    prefix: string
    after?: string
    limit?: number
  }): Promise<{ entries: readonly { key: string; value: unknown }[]; next?: string }>
}

export function createStorageStore(storage: StorageLike): JsonStore {
  return {
    get: (key) => storage.get(key),
    set: (key, value) => storage.set(key, value),
    remove: (key) => storage.remove(key),
    scan: async (opts) => {
      const page = await storage.scan(opts)
      return { entries: [...page.entries], next: page.next }
    },
  }
}
