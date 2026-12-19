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
import { LocalBrokerClient } from "./broker-client.js"
import type { SteeringMode } from "./steering.js"
import { BrokerTransport } from "./transport/broker.js"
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
  id: "agent_bus",
  async setup(ctx) {
    const options = (ctx.options ?? {}) as AgentBusOptions
    const transportName = options.transport ?? "in-process"
    if (transportName !== "in-process" && transportName !== "sqlite") {
      throw new Error(
        `agent_bus: unsupported transport "${transportName}" (supported: "in-process", "sqlite")`,
      )
    }

    const limits = {
      historyLimit: options.historyLimit ?? DEFAULT_LIMITS.historyLimit,
      ratePerMinute: options.rateLimitPerMinute ?? DEFAULT_LIMITS.ratePerMinute,
      maxBodyBytes: options.maxBodyBytes ?? DEFAULT_LIMITS.maxBodyBytes,
    }

    const store = createStorageStore(ctx.storage)
    // R1 unification: plugin is always broker-backed (local SQLite adapter
    // via BrokerClient). "in-process" remains accepted as a legacy alias
    // and now also uses the local broker — ctx.storage keeps registry only.
    if (transportName === "in-process") {
      console.warn("[agent_bus] transport 'in-process' deprecated: using local broker store (re-subscribe after upgrade; see README)")
    }
    const broker = new Broker(resolveBrokerPath(options.brokerPath))
    const brokerClient = new LocalBrokerClient(broker)
    const transport = new BrokerTransport(brokerClient, { historyLimit: limits.historyLimit })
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
        await ctx.session.prompt({ ...input, metadata: { source: "agent_bus" } })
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
      // Recipient authority: steering policy + trust allowlist via the
      // BrokerClient seam (prompt-time resolution, fail-safe queue in
      // Delivery when no resolver is wired). Plugin options
      // steeringFrom/allowSenders seed nothing here — broker policy is
      // authoritative; options kept for compat, broker wins when present.
      brokerClient,
      resolveSteering: (recipientID, senderID, requested) =>
        brokerClient.resolveDeliveryMode(recipientID, senderID, requested),
    })
    bus = new Bus({
      transport,
      store,
      limits,
      brokerClient,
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
      console.error("[agent_bus] session event subscription failed", error)
    })

    await ctx.tool.transform((editor) => {
      editor.add(
        busSendTool({
          bus,
          delivery,
          inbox,
          enqueueReceipt: (sessionID, message) => delivery.enqueueReceipt(sessionID, message),
          onSend: (sessionID) => mirrorSession({ sessionID, ...registry.get(sessionID) }, Date.now()),
        }) as never,
      )
      editor.add(
        busInboxTool({
          inbox,
          retry: (sessionID) => delivery.retryPending(sessionID),
          brokerClient,
        }) as never,
      )
      editor.add(busSubscribeTool({ bus }) as never)
      editor.add(busUnsubscribeTool({ bus }) as never)
    })

    // Bus prompt for externally queued mail: MCP/other-process messages are
    // claimed from the broker and prompted into their sessions, so delivery
    // does not wait for the recipient to call bus_inbox.
    const stopPoller = startBrokerPoller(
      {
        broker,
        inbox,
        brokerClient,
        deliverPending: (sessionID) => delivery.retryPending(sessionID),
        sessions: () => [...registry.keys()],
      },
      options.pollIntervalMs ?? 3000,
    )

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
