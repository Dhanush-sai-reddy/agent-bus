import type { BusMessage } from "./types.js"

export interface SessionSummary {
  sessionID: string
  agent?: string
  title?: string
  updatedAt?: number
}

export class AmbiguousRecipientError extends Error {
  readonly candidates: SessionSummary[]
  constructor(query: string, candidates: SessionSummary[]) {
    super(`Recipient "${query}" is ambiguous: ${candidates.map((c) => c.sessionID).join(", ")}`)
    this.name = "AmbiguousRecipientError"
    this.candidates = candidates
  }
}

export class UnknownRecipientError extends Error {
  readonly query: string
  constructor(query: string) {
    super(`No session matches recipient "${query}"`)
    this.name = "UnknownRecipientError"
    this.query = query
  }
}

export function resolveRecipients(
  to: BusMessage["to"],
  registry: readonly SessionSummary[],
): string[] {
  if (!to) return registry.map((s) => s.sessionID)

  if ("sessionID" in to) {
    const match = registry.find((s) => s.sessionID === to.sessionID)
    if (!match) throw new UnknownRecipientError(to.sessionID)
    return [match.sessionID]
  }

  const matches = registry.filter((s) => s.agent === to.agent)
  if (matches.length === 0) throw new UnknownRecipientError(to.agent)
  if (matches.length > 1) {
    throw new AmbiguousRecipientError(
      to.agent,
      [...matches].sort((a, b) => a.sessionID.localeCompare(b.sessionID)),
    )
  }
  return [matches[0].sessionID]
}
