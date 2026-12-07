import { describe, expect, it } from "vitest"
import plugin from "../src/index.js"

describe("plugin entry", () => {
  it("declares the agent-bus id and a setup function", () => {
    expect(plugin.id).toBe("agent-bus")
    expect(typeof plugin.setup).toBe("function")
  })
})
