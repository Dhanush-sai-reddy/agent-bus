import { DEFAULT_LIMITS, type BusMessage, type JsonStore } from "./types.js"

export type InboxEntry = BusMessage & { deliveredAt?: number }
interface InboxRecord {
  messages: InboxEntry[]
}

export class Inbox {
  private readonly store: JsonStore
  private readonly limit: number

  constructor(store: JsonStore, limit: number = DEFAULT_LIMITS.historyLimit) {
    this.store = store
    this.limit = limit
  }

  async append(sessionID: string, message: BusMessage): Promise<void> {
    const record = await this.read(sessionID)
    if (record.messages.some((m) => m.id === message.id)) return
    record.messages.push({ ...message })
    await this.write(sessionID, this.trim(record))
  }

  async list(sessionID: string): Promise<InboxEntry[]> {
    return (await this.read(sessionID)).messages
  }

  async pending(sessionID: string): Promise<InboxEntry[]> {
    return (await this.read(sessionID)).messages.filter((m) => m.deliveredAt === undefined)
  }

  async markDelivered(sessionID: string, messageID: string): Promise<void> {
    const record = await this.read(sessionID)
    const entry = record.messages.find((m) => m.id === messageID)
    if (!entry || entry.deliveredAt !== undefined) return
    entry.deliveredAt = Date.now()
    await this.write(sessionID, record)
  }

  private key(sessionID: string): string {
    return `bus/inbox/${sessionID}`
  }

  private async read(sessionID: string): Promise<InboxRecord> {
    return ((await this.store.get(this.key(sessionID))) as InboxRecord | undefined) ?? { messages: [] }
  }

  private async write(sessionID: string, record: InboxRecord): Promise<void> {
    await this.store.set(this.key(sessionID), record)
  }

  /** Cap the record, dropping the oldest delivered entries first and never a pending one. */
  private trim(record: InboxRecord): InboxRecord {
    const messages = [...record.messages]
    while (messages.length > this.limit) {
      const index = messages.findIndex((m) => m.deliveredAt !== undefined)
      if (index === -1) break
      messages.splice(index, 1)
    }
    return { messages: messages.slice(-this.limit) }
  }
}
