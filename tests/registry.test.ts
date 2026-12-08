import { describe, expect, it } from "vitest"
import { applyRegistryEvent, buildRegistry } from "../src/registry.js"

describe("registry", () => {
  it("pages through the session list", async () => {
    const pages: any = {
      p1: { items: [{ sessionID: "s1" }], cursor: { next: "p2" } },
      p2: { items: [{ sessionID: "s2" }], cursor: {} },
    }
    const gateway = {
      list: async (i: any) => pages[i?.cursor ?? "p1"],
      prompt: async () => {},
    }
    expect((await buildRegistry(gateway, "/ws")).map((s) => s.sessionID)).toEqual(["s1", "s2"])
  })

  it("applies lifecycle events", () => {
    const registry = new Map()
    applyRegistryEvent(registry, { type: "session.created", sessionID: "s1", agent: "builder" } as any)
    expect(registry.get("s1")).toMatchObject({ agent: "builder" })
    applyRegistryEvent(registry, { type: "session.deleted", sessionID: "s1" } as any)
    expect(registry.has("s1")).toBe(false)
  })

  it("keeps known fields when an update omits them", () => {
    const registry = new Map()
    applyRegistryEvent(registry, {
      type: "session.created",
      sessionID: "s1",
      agent: "builder",
      title: "Builder",
    } as any)
    applyRegistryEvent(registry, { type: "session.updated", sessionID: "s1", title: "Renamed" } as any)
    expect(registry.get("s1")).toEqual({ sessionID: "s1", agent: "builder", title: "Renamed" })
  })

  it("fills in the agent when a later update provides it", () => {
    const registry = new Map()
    applyRegistryEvent(registry, { type: "session.created", sessionID: "s1" } as any)
    applyRegistryEvent(registry, { type: "session.updated", sessionID: "s1", agent: "reviewer" } as any)
    expect(registry.get("s1")).toEqual({ sessionID: "s1", agent: "reviewer", title: undefined })
  })
})
