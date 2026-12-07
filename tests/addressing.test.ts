import { describe, expect, it } from "vitest"
import {
  AmbiguousRecipientError,
  resolveRecipients,
  UnknownRecipientError,
} from "../src/addressing.js"

const registry = [
  { sessionID: "s1", agent: "reviewer" },
  { sessionID: "s2", agent: "reviewer" },
  { sessionID: "s3", agent: "builder" },
]

describe("resolveRecipients", () => {
  it("resolves an exact session id", () => {
    expect(resolveRecipients({ sessionID: "s1" }, registry)).toEqual(["s1"])
  })

  it("resolves a unique agent name", () => {
    expect(resolveRecipients({ agent: "builder" }, registry)).toEqual(["s3"])
  })

  it("errors on an ambiguous agent name", () => {
    try {
      resolveRecipients({ agent: "reviewer" }, registry)
      expect.unreachable()
    } catch (e) {
      expect(e).toBeInstanceOf(AmbiguousRecipientError)
      expect((e as AmbiguousRecipientError).candidates.map((c) => c.sessionID)).toEqual(["s1", "s2"])
    }
  })

  it("errors on an unknown recipient", () => {
    expect(() => resolveRecipients({ sessionID: "nope" }, registry)).toThrow(UnknownRecipientError)
  })

  it("broadcasts to everyone for channel-only messages", () => {
    expect(resolveRecipients(undefined, registry)).toEqual(["s1", "s2", "s3"])
  })
})
