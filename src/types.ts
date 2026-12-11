export interface BusMessage {
  id: string
  ts: number
  channel: string
  from: { sessionID: string; agent?: string }
  to?: { sessionID: string } | { agent: string }
  replyTo?: string
  kind: "task" | "result" | "note" | "receipt"
  body: string
  delivery: "steer" | "queue"
  /** Origin transport, attached by the broker on read (not in payload). */
  source?: "plugin" | "mcp"
  /** Switch the recipient's model before prompting, as "provider/model-id". */
  model?: string
}

export interface BusTransport {
  publish(channel: string, message: BusMessage): Promise<void>
  subscribe(channel: string, handler: (m: BusMessage) => void): () => void
  history(channel: string, limit?: number): Promise<BusMessage[]>
}

export interface JsonStore {
  get(key: string): Promise<unknown | undefined>
  set(key: string, value: unknown): Promise<void>
  remove(key: string): Promise<void>
  scan(opts: { prefix: string; limit?: number }): Promise<{
    entries: { key: string; value: unknown }[]
    next?: string
  }>
}

export interface Limits {
  historyLimit: number
  ratePerMinute: number
  maxBodyBytes: number
}

export const DEFAULT_LIMITS: Limits = {
  historyLimit: 200,
  ratePerMinute: 10,
  maxBodyBytes: 8192,
}
