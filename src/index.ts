import { Plugin } from "@opencode/plugin"
import type { SessionSummary } from "./addressing.js"
import { Bus } from "./bus.js"
import { Delivery } from "./delivery.js"
import { Inbox } from "./inbox.js"
import { applyRegistryEvent, buildRegistry } from "./registry.js"
import { createStorageStore } from "./store.js"
import { busInboxTool, busSendTool, busSubscribeTool, busUnsubscribeTool } from "./tools.js"
import { createInProcessTransport } from "./transport/in-process.js"
import { DEFAULT_LIMITS } from "./types.js"

interface AgentBusOptions {
  transport?: string
  historyLimit?: number
  rateLimitPerMinute?: number
  maxBodyBytes?: number
}

export default Plugin.define({
  id: "agent-bus",
  async setup(ctx) {
    const options = (ctx.options ?? {}) as AgentBusOptions
    if (options.transport && options.transport !== "in-process") {
      throw new Error(
        `agent-bus: unsupported transport "${options.transport}" (v1 supports "in-process")`,
      )
    }

    const limits = {
      historyLimit: options.historyLimit ?? DEFAULT_LIMITS.historyLimit,
      ratePerMinute: options.rateLimitPerMinute ?? DEFAULT_LIMITS.ratePerMinute,
      maxBodyBytes: options.maxBodyBytes ?? DEFAULT_LIMITS.maxBodyBytes,
    }

    const store = createStorageStore(ctx.storage)
    const transport = createInProcessTransport(store, { historyLimit: limits.historyLimit })
    const inbox = new Inbox(store, limits.historyLimit)
    const registry = new Map<string, SessionSummary>()

    const gateway = {
      list: async (input?: { directory?: string; cursor?: string; limit?: number }) => {
        const page = await ctx.session.list(input)
        return {
          items: page.data.map((s) => ({ sessionID: s.id, agent: s.agent, title: s.title })),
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

    for (const session of await buildRegistry(gateway, ctx.location.directory)) {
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

    let bus: Bus
    const delivery = new Delivery({
      gateway,
      inbox,
      registry: async () => [...registry.values()],
      subscribers: (channel) => bus.subscribers(channel),
    })
    bus = new Bus({ transport, store, limits })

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
      }
    })().catch((error) => {
      console.error("[agent-bus] session event subscription failed", error)
    })

    await ctx.tool.transform((editor) => {
      editor.add(busSendTool({ bus, delivery, inbox }) as never)
      editor.add(busInboxTool({ inbox, retry: (sessionID) => delivery.retryPending(sessionID) }) as never)
      editor.add(busSubscribeTool({ bus }) as never)
      editor.add(busUnsubscribeTool({ bus }) as never)
    })

    return () => controller.abort()
  },
})
