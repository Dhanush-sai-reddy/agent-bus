import type { SessionSummary } from "./addressing.js"
import type { SessionGateway } from "./delivery.js"

export interface RegistryEvent {
  type: string
  sessionID?: string
  agent?: string
  title?: string
}

export async function buildRegistry(
  gateway: Pick<SessionGateway, "list">,
  directory: string,
): Promise<SessionSummary[]> {
  const sessions: SessionSummary[] = []
  let cursor: string | undefined
  do {
    const page = await gateway.list({ directory, cursor, limit: 100 })
    sessions.push(...page.items)
    cursor = page.cursor.next
  } while (cursor)
  return sessions
}

export function applyRegistryEvent(
  registry: Map<string, SessionSummary>,
  event: RegistryEvent,
): void {
  const sessionID = event.sessionID
  if (!sessionID) return
  if (event.type === "session.created" || event.type === "session.updated") {
    const existing = registry.get(sessionID)
    registry.set(sessionID, {
      sessionID,
      agent: event.agent ?? existing?.agent,
      title: event.title ?? existing?.title,
    })
  } else if (event.type === "session.deleted") {
    registry.delete(sessionID)
  }
}
