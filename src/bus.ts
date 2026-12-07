import {
  DEFAULT_LIMITS,
  type BusMessage,
  type BusTransport,
  type JsonStore,
  type Limits,
} from "./types.js"

export interface BusDeps {
  transport: BusTransport
  store: JsonStore
  limits?: Limits
  now?: () => number
  newID?: () => string
  onMessage?: (message: BusMessage) => Promise<void>
}

export interface PublishInput {
  channel: string
  from: BusMessage["from"]
  body: string
  kind?: BusMessage["kind"]
  to?: BusMessage["to"]
  replyTo?: string
  delivery?: BusMessage["delivery"]
}

type Subscriptions = Record<string, string[]>

export class Bus {
  readonly limits: Limits
  private readonly transport: BusTransport
  private readonly store: JsonStore
  private readonly now: () => number
  private readonly newID: () => string
  private readonly onMessage?: (message: BusMessage) => Promise<void>

  constructor(deps: BusDeps) {
    this.transport = deps.transport
    this.store = deps.store
    this.limits = deps.limits ?? DEFAULT_LIMITS
    this.now = deps.now ?? Date.now
    this.newID = deps.newID ?? (() => crypto.randomUUID())
    this.onMessage = deps.onMessage
  }

  async publish(input: PublishInput): Promise<BusMessage> {
    const ts = this.now()
    const message: BusMessage = {
      id: this.newID(),
      ts,
      channel: input.channel,
      from: input.from,
      to: input.to,
      replyTo: input.replyTo,
      kind: input.kind ?? "note",
      body: input.body,
      delivery: input.delivery ?? "queue",
    }
    await this.transport.publish(message.channel, message)
    await this.onMessage?.(message)
    return message
  }

  async subscribe(channel: string, sessionID: string): Promise<() => Promise<void>> {
    const subscriptions = await this.readSubscriptions()
    const members = new Set(subscriptions[channel] ?? [])
    members.add(sessionID)
    subscriptions[channel] = [...members]
    await this.store.set("bus/subscriptions", subscriptions)

    return async () => {
      const current = await this.readSubscriptions()
      const remaining = new Set(current[channel] ?? [])
      remaining.delete(sessionID)
      current[channel] = [...remaining]
      await this.store.set("bus/subscriptions", current)
    }
  }

  async subscribers(channel: string): Promise<string[]> {
    return (await this.readSubscriptions())[channel] ?? []
  }

  async history(channel: string, limit?: number): Promise<BusMessage[]> {
    return this.transport.history(channel, limit)
  }

  private async readSubscriptions(): Promise<Subscriptions> {
    return ((await this.store.get("bus/subscriptions")) as Subscriptions | undefined) ?? {}
  }
}
