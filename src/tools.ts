import type { BrokerClient } from "./broker-client.js"
import type { Delivery } from "./delivery.js"
import type { Inbox } from "./inbox.js"
import type { Bus, PublishInput } from "./bus.js"
import type { BusMessage } from "./types.js"

export interface ToolContext {
  sessionID: string
}

export interface ToolDefinition {
  name: string
  description: string
  input: Record<string, unknown>
  options: { codemode: true }
  execute(input: any, context: ToolContext): Promise<{ content: string }>
}

const errorText = (error: unknown): string =>
  `error: ${error instanceof Error ? error.message : String(error)}`

const ok = (content: string) => ({ content })

export function busSendTool(deps: {
  bus: Pick<Bus, "publish">
  delivery: Pick<Delivery, "deliver">
  inbox: Pick<Inbox, "append">
  /** Called with the sender's session id before publishing (e.g. broker heartbeat). */
  onSend?: (sessionID: string) => void | Promise<void>
  /** Broker-mode receipt enqueue (message row + self delivery). Falls back to inbox.append. */
  enqueueReceipt?: (sessionID: string, message: BusMessage) => Promise<void>
}): ToolDefinition {
  return {
    name: "bus_send",
    options: { codemode: true },
    description: "Send a message to another agent session or a channel.",
    input: {
      type: "object",
      properties: {
        body: { type: "string", description: "Message body" },
        channel: { type: "string", description: "Channel name (default: default)" },
        to: { type: "string", description: "Target session id (ses_...) or agent name" },
        kind: { type: "string", enum: ["task", "result", "note", "receipt"] },
        replyTo: { type: "string", description: "Message id this replies to" },
        delivery: { type: "string", enum: ["steer", "queue"], description: "steer = mid-turn, queue = next step boundary" },
        model: {
          type: "string",
          description:
            'Switch the recipient\'s model before delivering, as "provider/model-id" (e.g. "groq/openai/gpt-oss-120b"). Persists for that session.',
        },
      },
      required: ["body"],
      additionalProperties: false,
    },
    async execute(input, context) {
        try {
          const to: BusMessage["to"] = input.to
            ? input.to.startsWith("ses_")
              ? { sessionID: input.to }
              : { agent: input.to }
            : undefined
          const publish: PublishInput = {
            channel: input.channel ?? "default",
            from: { sessionID: context.sessionID },
            body: input.body,
            to,
            kind: input.kind,
            replyTo: input.replyTo,
            delivery: input.delivery,
            model: input.model,
          }
          await deps.onSend?.(context.sessionID)
          const message = await deps.bus.publish(publish)
          const result = await deps.delivery.deliver(message)
          const parts = [`sent ${message.id} on ${message.channel}`]
          if (result.delivered.length > 0) parts.push(`delivered to ${result.delivered.join(", ")}`)
          if (result.failed.length > 0) {
            parts.push(`failed: ${result.failed.map((f) => `${f.sessionID} (${f.error})`).join(", ")}`)
          }
          const summary = parts.join("; ")
          const receiptMsg: BusMessage = {
            id: `${message.id}-receipt`,
            ts: Date.now(),
            channel: message.channel,
            from: { sessionID: "agent_bus" },
            to: { sessionID: context.sessionID },
            replyTo: message.id,
            kind: "receipt",
            body: summary,
            delivery: "queue",
          }
          if (deps.enqueueReceipt) await deps.enqueueReceipt(context.sessionID, receiptMsg)
          else await deps.inbox.append(context.sessionID, receiptMsg)
          return ok(summary)
        } catch (error) {
          return ok(errorText(error))
        }
    },
  }
}

export function busInboxTool(deps: {
  inbox: Inbox
  retry?: (sessionID: string) => Promise<{ delivered: string[]; failed: { sessionID: string; error: string }[] }>
  /** Fetch externally queued messages (e.g. broker deliveries) into the inbox before listing. */
  pull?: (sessionID: string) => Promise<BusMessage[]>
  /** Broker-mode: pending reads/marks go straight to the broker (single store). */
  brokerClient?: Pick<BrokerClient, "pendingDeliveries" | "markDeliveries" | "listSessionMessages">
}): ToolDefinition {
  return {
    name: "bus_inbox",
    options: { codemode: true },
    description: "List messages in your agent bus inbox.",
    input: {
      type: "object",
      properties: {
        consume: { type: "boolean", description: "Mark listed messages as delivered" },
      },
      additionalProperties: false,
    },
    async execute(input, context) {
        try {
          if (deps.brokerClient) {
            const retried = deps.retry ? await deps.retry(context.sessionID) : undefined
            // Listing parity with legacy storage inbox: includes already-delivered.
            const messages = await deps.brokerClient.listSessionMessages(context.sessionID)
            if (input.consume && messages.length) {
              await deps.brokerClient.markDeliveries(messages.map((m) => m.id), context.sessionID)
            }
            if (messages.length === 0) return ok("inbox empty")
            const lines = messages.map((m) => `${m.id} [${m.kind}] from ${m.from.sessionID}: ${m.body}`)
            if (retried && retried.failed.length > 0) {
              lines.unshift(`retry failed: ${retried.failed.map((f) => `${f.sessionID} (${f.error})`).join(", ")}`)
            }
            return ok(lines.join("\n"))
          }
          if (deps.pull) {
            for (const message of await deps.pull(context.sessionID)) {
              await deps.inbox.append(context.sessionID, message)
            }
          }
          const retried = deps.retry ? await deps.retry(context.sessionID) : undefined
          const messages = await deps.inbox.list(context.sessionID)
          if (input.consume) {
            for (const m of messages) await deps.inbox.markDelivered(context.sessionID, m.id)
          }
          if (messages.length === 0) return ok("inbox empty")
          const lines = messages.map((m) => `${m.id} [${m.kind}] from ${m.from.sessionID}: ${m.body}`)
          if (retried && retried.failed.length > 0) {
            lines.unshift(
              `retry failed: ${retried.failed.map((f) => `${f.sessionID} (${f.error})`).join(", ")}`,
            )
          }
          return ok(lines.join("\n"))
        } catch (error) {
          return ok(errorText(error))
        }
    },
  }
}

export function busUnsubscribeTool(deps: { bus: Pick<Bus, "unsubscribe"> }): ToolDefinition {
  return {
    name: "bus_unsubscribe",
    options: { codemode: true },
    description: "Stop channel messages from being delivered to your session.",
    input: {
      type: "object",
      properties: { channel: { type: "string" } },
      required: ["channel"],
      additionalProperties: false,
    },
    async execute(input, context) {
        try {
          await deps.bus.unsubscribe(input.channel, context.sessionID)
          return ok(`unsubscribed ${context.sessionID} from ${input.channel}`)
        } catch (error) {
          return ok(errorText(error))
        }
    },
  }
}

export function busSubscribeTool(deps: { bus: Pick<Bus, "subscribe"> }): ToolDefinition {
  return {
    name: "bus_subscribe",
    options: { codemode: true },
    description: "Subscribe your session to a channel so its messages are delivered to you.",
    input: {
      type: "object",
      properties: { channel: { type: "string" } },
      required: ["channel"],
      additionalProperties: false,
    },
    async execute(input, context) {
        try {
          await deps.bus.subscribe(input.channel, context.sessionID)
          return ok(`subscribed ${context.sessionID} to ${input.channel}`)
        } catch (error) {
          return ok(errorText(error))
        }
    },
  }
}
