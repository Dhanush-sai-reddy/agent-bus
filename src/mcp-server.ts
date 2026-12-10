import { createInterface } from "node:readline"
import { Broker, resolveBrokerPath } from "./broker.js"
import { handleRpc } from "./mcp.js"

const broker = new Broker(resolveBrokerPath())
const rl = createInterface({ input: process.stdin })

rl.on("line", (line) => {
  if (!line.trim()) return
  let response: unknown
  try {
    response = handleRpc(broker, JSON.parse(line))
  } catch (error) {
    response = {
      jsonrpc: "2.0",
      id: null,
      error: {
        code: -32700,
        message: `parse error: ${error instanceof Error ? error.message : String(error)}`,
      },
    }
  }
  if (response !== null && response !== undefined) {
    process.stdout.write(`${JSON.stringify(response)}\n`)
  }
})

const shutdown = () => {
  broker.close()
  process.exit(0)
}
rl.on("close", shutdown)
process.on("SIGINT", shutdown)
process.on("SIGTERM", shutdown)
