// Recipient-side steering policy (pure logic, shared by broker, plugin
// Delivery, and wake poller). Sender *requests* steer; recipient policy
// decides. Default is nobody: no policy configured = queue-only.
export type SteeringMode = "nobody" | "allowlist" | "all"
export type DeliveryMode = "steer" | "queue"

/**
 * Resolve effective delivery mode.
 * - requested queue -> always queue
 * - requested steer: policy all -> steer; allowlist -> steer iff sender in
 *   allowlist (null/unconfigured allowlist lists nobody); nobody -> queue
 */
export function resolveSteeringMode(
  policy: SteeringMode,
  allowlist: readonly string[] | null,
  senderID: string,
  requested: DeliveryMode,
): DeliveryMode {
  if (requested === "queue") return "queue"
  if (policy === "all") return "steer"
  if (policy === "allowlist" && allowlist !== null && allowlist.includes(senderID)) return "steer"
  return "queue"
}
