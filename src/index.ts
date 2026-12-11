import { Plugin } from "@opencode/plugin"
import type { SessionSummary } from "./addressing.js"
import { Bus } from "./bus.js"
import { Delivery } from "./delivery.js"
import { Inbox } from "./inbox.js"
import { startBrokerPoller } from "./poller.js"
import { applyRegistryEvent, buildRegistry } from "./registry.js"
import { createStorageStore } from "./store.js"
import { Broker, resolveBrokerPath } from "./broker.js"
import { busInboxTool, busSendTool, busSubscribeTool, busUnsubscribeTool } from "./tools.js"
import { resolveSteeringMode, type SteeringMode } from "./steering.js"
import { createInProcessTransport } from "./transport/in-process.js"
import { SqliteTransport } from "./transport/sqlite.js"
import { DEFAULT_LIMITS } from "./types.js"

interface AgentBusOptions {
  transport?: string
  brokerPath?: string
  pollIntervalMs?: number
  historyLimit?: number
  rateLimitPerMinute?: number
  maxBodyBytes?: number
  /** In-process steering policy (broker-backed modes read steering_policy instead). Default nobody. */
  steeringFrom?: SteeringMode
  /** In-process allowlist senders used when steeringFrom is "allowlist". */
  allowSenders?: string[]
}

export default Plugin.define({
  id: "agent-bus",
  async setup(ctx) {
    const options = (ctx.options ?? {}) as AgentBusOptions
    const transportName = options.transport ?? "in-process"
    if (transportName !== "in-process" && transportName !== "sqlite") {
      throw new Error(
        `agent-bus: unsupported transport "${transportName}" (supported: "in-process", "sqlite")`,
      )
    }

    const limits = {
      historyLimit: options.historyLimit ?? DEFAULT_LIMITS.historyLimit,
      ratePerMinute: options.rateLimitPerMinute ?? DEFAULT_LIMITS.ratePerMinute,
      maxBodyBytes: options.maxBodyBytes ?? DEFAULT_LIMITS.maxBodyBytes,
    }

    const store = createStorageStore(ctx.storage)
    const broker =
      transportName === "sqlite" ? new Broker(resolveBrokerPath(options.brokerPath)) : undefined
    const transport = broker
      ? new SqliteTransport(broker, { historyLimit: limits.historyLimit })
      : createInProcessTransport(store, { historyLimit: limits.historyLimit })
    const inbox = new Inbox(store, limits.historyLimit)
    const registry = new Map<string, SessionSummary>()

    const gateway = {
      list: async (input?: { directory?: string; cursor?: string; limit?: number }) => {
        const page = await ctx.session.list(input)
        return {
          items: page.data.map((s) => ({
            sessionID: s.id,
            agent: s.agent,
            title: s.title,
            updatedAt: (s as any).time?.updated as number | undefined,
          })),
          cursor: { next: page.cursor.next ?? undefined },
        }
      },
      prompt: async (input: { sessionID: string; text: string; delivery: "steer" | "queue" }) => {
        await ctx.session.prompt({ ...input, metadata: { source: "agent-bus" } })
      },
      switchModel: async (input: { sessionID: string; model: { providerID: string; id: string } }) => {
        await ctx.session.switchModel(input as never)
      },
    }

    const directSessions = await buildRegistry(gateway, ctx.location.directory)
    for (const session of directSessions) {
      registry.set(session.sessionID, session)
    }

    const saved = (await store.get("bus/registry")) as SessionSummary[] | undefined
    if (Array.isArray(saved)) {
      for (const session of saved) {
        if (!registry.has(session.sessionID)) registry.set(session.sessionID, session)
      }
    }

    const persistRegistry = async () => {
      try {
        await store.set("bus/registry", [...registry.values()])
      } catch {
        // Persistence is best effort; the in-memory registry stays authoritative.
      }
    }
    await persistRegistry()

    const mirrorSession = (session: SessionSummary, seenAt?: number) => {
      try {
        broker?.upsertSession(
          {
            sessionID: session.sessionID,
            agent: session.agent,
            title: session.title,
            workspace: ctx.location.directory,
          },
          seenAt ?? session.updatedAt ?? Date.now(),
        )
      } catch {
        // The broker is a mirror for visibility; never break the bus over it.
      }
    }
    // Only sessions from the live list are mirrored (with their real updated
    // times); saved-registry-only entries are historical and stay out of the
    // broker's peer view.
    for (const session of directSessions) mirrorSession(session)

    let bus: Bus
    const delivery = new Delivery({
      gateway,
      inbox,
      registry: async () => [...registry.values()],
      subscribers: (channel) => bus.subscribers(channel),
      // Recipient authority: broker-backed modes read steering_policy +
      // trust allowlist; in-process uses plugin options. Default nobody.
      resolveSteering: broker
        ? (recipientID, senderID, requested) => broker.resolveDeliveryMode(recipientID, senderID, requested)
        : (_recipientID, senderID, requested) =>
            resolveSteeringMode(options.steeringFrom ?? "nobody", options.allowSenders ?? null, senderID, requested),
    })
    bus = new Bus({
      transport,
      store,
      limits,
      onSubscribe: (channel, sessionID, active) => {
        try {
          broker?.upsertSubscription(channel, sessionID, active)
        } catch {
          // Mirror only; subscriptions in ctx.storage stay authoritative.
        }
      },
    })

    const controller = new AbortController()
    void (async () => {
      for await (const event of ctx.event.subscribe({ signal: controller.signal })) {
        const e = event as { type: string; data?: Record<string, unknown> }
        const data = e.data ?? {}
        applyRegistryEvent(registry, {
          type: e.type,
          sessionID: data.sessionID as string | undefined,
          agent: data.agent as string | undefined,
          title: data.title as string | undefined,
        })
        await persistRegistry()
        const sid = data.sessionID as string | undefined
        if (sid && broker) {
          try {
            if (e.type === "session.deleted") broker.deleteSession(sid)
            else {
              const known = registry.get(sid)
              if (known) mirrorSession(known)
            }
          } catch {
            // Mirror only.
          }
        }
      }
    })().catch((error) => {
      console.error("[agent-bus] session event subscription failed", error)
    })

    await ctx.tool.transform((editor) => {
      editor.add(
        busSendTool({
          bus,
          delivery,
          inbox,
          onSend: (sessionID) => mirrorSession({ sessionID, ...registry.get(sessionID) }, Date.now()),
        }) as never,
      )
      editor.add(
        busInboxTool({
          inbox,
          retry: (sessionID) => delivery.retryPending(sessionID),
          pull: async (sessionID) => {
            if (!broker) return []
            mirrorSession({ sessionID, ...registry.get(sessionID) }, Date.now())
            const pending = broker.pendingDeliveries(sessionID)
            if (pending.length > 0) {
              broker.markDeliveries(
                pending.map((m) => m.id),
                sessionID,
              )
            }
            return pending
          },
        }) as never,
      )
      editor.add(busSubscribeTool({ bus }) as never)
      editor.add(busUnsubscribeTool({ bus }) as never)
    })

    // Bus prompt for externally queued mail: MCP/other-process messages are
    // claimed from the broker and prompted into their sessions, so delivery
    // does not wait for the recipient to call bus_inbox.
    const stopPoller = broker
      ? startBrokerPoller(
          {
            broker,
            inbox,
            deliverPending: (sessionID) => delivery.retryPending(sessionID),
            sessions: () => [...registry.keys()],
          },
          options.pollIntervalMs ?? 3000,
        )
      : undefined

    return () => {
      controller.abort()
      stopPoller?.()
      try {
        broker?.close()
      } catch {
        // Already closed.
      }
    }
  },
})
