import type { BrokerClient } from "./broker-client.js"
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
  /** Notified after subscriptions change, so adapters can mirror them (e.g. into the broker). */
  onSubscribe?: (channel: string, sessionID: string, active: boolean) => void | Promise<void>
  /**
   * When wired, subscriptions live in the broker (single store via
   * BrokerClient) instead of ctx.storage.
   */
  brokerClient?: Pick<BrokerClient, "subscribers" | "upsertSubscription">
}

export interface PublishInput {
  channel: string
  from: BusMessage["from"]
  body: string
  kind?: BusMessage["kind"]
  to?: BusMessage["to"]
  replyTo?: string
  delivery?: BusMessage["delivery"]
  model?: string
}

type Subscriptions = Record<string, string[]>

export class SelfSendError extends Error {
  constructor(sessionID: string) {
    super(`SelfSendError: session ${sessionID} cannot send to itself`)
    this.name = "SelfSendError"
  }
}

export class RateLimitError extends Error {
  constructor(sessionID: string, channel: string, perMinute: number) {
    super(
      `RateLimitError: session ${sessionID} exceeded ${perMinute} messages/minute on channel "${channel}"`,
    )
    this.name = "RateLimitError"
  }
}

function cutToBytes(text: string, max: number): string {
  let out = ""
  let used = 0
  for (const ch of text) {
    const size = Buffer.byteLength(ch, "utf8")
    if (used + size > max) break
    out += ch
    used += size
  }
  return out
}

export function truncateToBytes(text: string, max: number): string {
  const total = Buffer.byteLength(text, "utf8")
  if (total <= max) return text

  // Worst-case notice width, so one cut is enough and the result always fits.
  const reserve = Buffer.byteLength("… [truncated 1000000000 bytes]", "utf8")
  if (max <= reserve) return cutToBytes(text, max)

  let cut = cutToBytes(text, max - reserve)
  let notice = `… [truncated ${total - Buffer.byteLength(cut, "utf8")} bytes]`
  cut = cutToBytes(text, max - Buffer.byteLength(notice, "utf8"))
  notice = `… [truncated ${total - Buffer.byteLength(cut, "utf8")} bytes]`
  return cut + notice
}

export class Bus {
  readonly limits: Limits
  private readonly transport: BusTransport
  private readonly store: JsonStore
  private readonly now: () => number
  private readonly newID: () => string
  private readonly onSubscribe?: BusDeps["onSubscribe"]
  private readonly brokerClient?: BusDeps["brokerClient"]
  private readonly sentAt = new Map<string, number[]>()

  constructor(deps: BusDeps) {
    this.transport = deps.transport
    this.store = deps.store
    this.limits = deps.limits ?? DEFAULT_LIMITS
    this.now = deps.now ?? Date.now
    this.newID = deps.newID ?? (() => crypto.randomUUID())
    this.onSubscribe = deps.onSubscribe
    this.brokerClient = deps.brokerClient
  }

  async publish(input: PublishInput): Promise<BusMessage> {
    const ts = this.now()
    if (input.to && "sessionID" in input.to && input.to.sessionID === input.from.sessionID) {
      throw new SelfSendError(input.from.sessionID)
    }
    this.checkRate(input.from.sessionID, input.channel, ts)
    const message: BusMessage = {
      id: this.newID(),
      ts,
      channel: input.channel,
      from: input.from,
      to: input.to,
      replyTo: input.replyTo,
      kind: input.kind ?? "note",
      body: truncateToBytes(input.body, this.limits.maxBodyBytes),
      delivery: input.delivery ?? "queue",
      ...(input.model ? { model: input.model } : {}),
    }
    await this.transport.publish(message.channel, message)
    this.recordSend(input.from.sessionID, input.channel, ts)
    return message
  }

  async subscribe(channel: string, sessionID: string): Promise<() => Promise<void>> {
    if (this.brokerClient) {
      await this.brokerClient.upsertSubscription(channel, sessionID, true)
    } else {
      const subscriptions = await this.readSubscriptions()
      const members = new Set(subscriptions[channel] ?? [])
      members.add(sessionID)
      subscriptions[channel] = [...members]
      await this.store.set("bus/subscriptions", subscriptions)
      await this.onSubscribe?.(channel, sessionID, true)
    }

    return () => this.unsubscribe(channel, sessionID)
  }

  async unsubscribe(channel: string, sessionID: string): Promise<void> {
    if (this.brokerClient) {
      await this.brokerClient.upsertSubscription(channel, sessionID, false)
      return
    }
    const subscriptions = await this.readSubscriptions()
    const remaining = new Set(subscriptions[channel] ?? [])
    remaining.delete(sessionID)
    subscriptions[channel] = [...remaining]
    await this.store.set("bus/subscriptions", subscriptions)
    await this.onSubscribe?.(channel, sessionID, false)
  }

  async subscribers(channel: string): Promise<string[]> {
    if (this.brokerClient) return this.brokerClient.subscribers(channel)
    return (await this.readSubscriptions())[channel] ?? []
  }

  async history(channel: string, limit?: number): Promise<BusMessage[]> {
    return this.transport.history(channel, limit)
  }

  private async readSubscriptions(): Promise<Subscriptions> {
    return ((await this.store.get("bus/subscriptions")) as Subscriptions | undefined) ?? {}
  }

  private checkRate(sessionID: string, channel: string, now: number): void {
    const recent = this.recentSends(sessionID, channel, now)
    if (recent.length >= this.limits.ratePerMinute) {
      throw new RateLimitError(sessionID, channel, this.limits.ratePerMinute)
    }
  }

  /** Only a message that reached the transport counts against the cap. */
  private recordSend(sessionID: string, channel: string, now: number): void {
    this.sentAt.set(this.rateKey(sessionID, channel), [...this.recentSends(sessionID, channel, now), now])
  }

  private recentSends(sessionID: string, channel: string, now: number): number[] {
    return (this.sentAt.get(this.rateKey(sessionID, channel)) ?? []).filter((t) => now - t < 60_000)
  }

  private rateKey(sessionID: string, channel: string): string {
    return `${sessionID}\u0000${channel}`
  }
}
