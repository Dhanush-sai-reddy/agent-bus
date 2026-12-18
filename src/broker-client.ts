// Broker client abstraction: local (sync SQLite) or remote (HTTP RPC to a
// broker server). MCP server depends only on this interface, so the same
// stdio server works single-machine (default) or cross-machine
// (AGENT_BUS_URL + AGENT_BUS_TOKEN set).
import { Broker, resolveBrokerPath, type BrokerSession, type MessageSource } from "./broker.js"
import type { BusMessage } from "./types.js"

export interface TaskInfo {
  taskID: string; channel: string; goal: string; ownerID: string | null;
  state: string; leaseExpiresAt: number | null; updatedAt: number
}

export interface BrokerClient {
  upsertSession(input: Omit<BrokerSession, "seenAt">): Promise<void>
  listActiveSessions(): Promise<BrokerSession[]>
  listSessions(): Promise<BrokerSession[]>
  resolve(input: { to?: BusMessage["to"]; channel: string }): Promise<string[]>
  insertMessage(message: BusMessage, source: MessageSource): Promise<void>
  createDeliveries(messageID: string, senderID: string, sessionIDs: readonly string[]): Promise<{ created: string[]; rejected: string[] }>
  getAllowlist(recipientID: string): Promise<string[] | null>
  setAllowlist(recipientID: string, senderIDs: readonly string[]): Promise<void>
  rejectionCounts(): Promise<Record<string, number>>
  getSteeringPolicy(recipientID: string): Promise<"nobody" | "allowlist" | "all">
  setSteeringPolicy(recipientID: string, mode: "nobody" | "allowlist" | "all"): Promise<void>
  resolveDeliveryMode(recipientID: string, senderID: string, requested: "steer" | "queue"): Promise<"steer" | "queue">
  claimTask(taskID: string, ownerID: string): Promise<{ ok: boolean; error?: string; owner?: string; state?: string }>
  completeTask(taskID: string, ownerID: string, result: string): Promise<{ ok: boolean; error?: string }>
  failTask(taskID: string, ownerID: string): Promise<{ ok: boolean; error?: string }>
  stealTask(taskID: string, coordinatorID: string, newOwnerID: string): Promise<{ ok: boolean; error?: string }>
  listTasks(filter?: { state?: string; ownerID?: string }): Promise<TaskInfo[]>
  getCoordinator(): Promise<string | null>
  setCoordinator(sessionID: string): Promise<void>
  createPeerToken(peerID: string): Promise<string>
  revokePeerToken(peerID: string): Promise<boolean>
  subscribers(channel: string): Promise<string[]>
  history(channel: string, limit?: number): Promise<BusMessage[]>
  recordRejection(recipientID: string, senderID: string, messageID?: string): Promise<void>
  claimDeliveries(sessionID: string): Promise<BusMessage[]>
  pendingDeliveries(sessionID: string): Promise<BusMessage[]>
  listSessionMessages(sessionID: string, limit?: number): Promise<BusMessage[]>
  markDeliveries(messageIDs: readonly string[], sessionID: string): Promise<void>
  upsertSubscription(channel: string, sessionID: string, active: boolean): Promise<void>
  close(): Promise<void>
}

export class LocalBrokerClient implements BrokerClient {
  constructor(private readonly broker: Broker) {}
  async upsertSession(input: Omit<BrokerSession, "seenAt">) { this.broker.upsertSession(input) }
  async listActiveSessions() { return this.broker.listActiveSessions() }
  async listSessions() { return this.broker.listSessions() }
  async resolve(input: { to?: BusMessage["to"]; channel: string }) { return this.broker.resolve(input) }
  async insertMessage(message: BusMessage, source: MessageSource) { this.broker.insertMessage(message, source) }
  async createDeliveries(messageID: string, senderID: string, sessionIDs: readonly string[]) { return this.broker.createDeliveries(messageID, senderID, sessionIDs) }
  async getAllowlist(recipientID: string) { return this.broker.getAllowlist(recipientID) }
  async setAllowlist(recipientID: string, senderIDs: readonly string[]) { this.broker.setAllowlist(recipientID, senderIDs) }
  async rejectionCounts() { return this.broker.rejectionCounts() }
  async getSteeringPolicy(recipientID: string) { return this.broker.getSteeringPolicy(recipientID) }
  async setSteeringPolicy(recipientID: string, mode: "nobody" | "allowlist" | "all") { this.broker.setSteeringPolicy(recipientID, mode) }
  async resolveDeliveryMode(recipientID: string, senderID: string, requested: "steer" | "queue") { return this.broker.resolveDeliveryMode(recipientID, senderID, requested) }
  async claimTask(taskID: string, ownerID: string) { return this.broker.claimTask(taskID, ownerID) }
  async completeTask(taskID: string, ownerID: string, result: string) { return this.broker.completeTask(taskID, ownerID, result) }
  async failTask(taskID: string, ownerID: string) { return this.broker.failTask(taskID, ownerID) }
  async stealTask(taskID: string, coordinatorID: string, newOwnerID: string) { return this.broker.stealTask(taskID, coordinatorID, newOwnerID) }
  async listTasks(filter?: { state?: string; ownerID?: string }): Promise<TaskInfo[]> { return this.broker.listTasks(filter) }
  async getCoordinator() { return this.broker.getCoordinator() }
  async setCoordinator(sessionID: string) { this.broker.setCoordinator(sessionID) }
  async createPeerToken(peerID: string) { return this.broker.createPeerToken(peerID) }
  async revokePeerToken(peerID: string) { return this.broker.revokePeerToken(peerID) }
  async subscribers(channel: string) { return this.broker.subscribers(channel) }
  async history(channel: string, limit?: number) { return this.broker.history(channel, limit) }
  async recordRejection(recipientID: string, senderID: string, messageID?: string) { this.broker.recordRejection(recipientID, senderID, messageID) }
  async claimDeliveries(sessionID: string) { return this.broker.claimDeliveries(sessionID) }
  async pendingDeliveries(sessionID: string) { return this.broker.pendingDeliveries(sessionID) }
  async listSessionMessages(sessionID: string, limit?: number) { return this.broker.listSessionMessages(sessionID, limit) }
  async markDeliveries(messageIDs: readonly string[], sessionID: string) { this.broker.markDeliveries(messageIDs, sessionID) }
  async upsertSubscription(channel: string, sessionID: string, active: boolean) { this.broker.upsertSubscription(channel, sessionID, active) }
  async close() { this.broker.close() }
}

export class RemoteBrokerClient implements BrokerClient {
  constructor(
    private readonly baseUrl: string,
    private readonly token: string,
    private readonly peerToken?: string,
  ) {}

  private async rpc<T>(method: string, args: unknown[]): Promise<T> {
    // Peer token (when configured) is used for ALL calls from this client -
    // scoped per-peer access. Admin operations (create/revoke peer tokens,
    // allowlist/steering/coordinator writes) require a separate shared-token
    // client instance; the server enforces this (403), the client must not
    // silently upgrade itself by swapping headers.
    const usePeer = !!this.peerToken
    const res = await fetch(`${this.baseUrl.replace(/\/$/, "")}/rpc`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        ...(usePeer ? { "x-agent-bus-peer-token": this.peerToken! } : { "x-agent-bus-token": this.token }),
      },
      body: JSON.stringify({ method, args }),
    })
    if (!res.ok) throw new Error(`broker rpc ${method} failed: HTTP ${res.status} ${await res.text()}`)
    const body = (await res.json()) as { result?: T; error?: string }
    if (body.error) throw new Error(`broker rpc ${method} failed: ${body.error}`)
    return body.result as T
  }

  upsertSession(input: Omit<BrokerSession, "seenAt">) { return this.rpc<void>("upsertSession", [input]) }
  listActiveSessions() { return this.rpc<BrokerSession[]>("listActiveSessions", []) }
  listSessions() { return this.rpc<BrokerSession[]>("listSessions", []) }
  resolve(input: { to?: BusMessage["to"]; channel: string }) { return this.rpc<string[]>("resolve", [input]) }
  insertMessage(message: BusMessage, source: MessageSource) { return this.rpc<void>("insertMessage", [message, source]) }
  createDeliveries(messageID: string, senderID: string, sessionIDs: readonly string[]) { return this.rpc<{ created: string[]; rejected: string[] }>("createDeliveries", [messageID, senderID, [...sessionIDs]]) }
  getAllowlist(recipientID: string) { return this.rpc<string[] | null>("getAllowlist", [recipientID]) }
  setAllowlist(recipientID: string, senderIDs: readonly string[]) { return this.rpc<void>("setAllowlist", [recipientID, [...senderIDs]]) }
  rejectionCounts() { return this.rpc<Record<string, number>>("rejectionCounts", []) }
  getSteeringPolicy(recipientID: string) { return this.rpc<"nobody" | "allowlist" | "all">("getSteeringPolicy", [recipientID]) }
  setSteeringPolicy(recipientID: string, mode: "nobody" | "allowlist" | "all") { return this.rpc<void>("setSteeringPolicy", [recipientID, mode]) }
  resolveDeliveryMode(recipientID: string, senderID: string, requested: "steer" | "queue") { return this.rpc<"steer" | "queue">("resolveDeliveryMode", [recipientID, senderID, requested]) }
  claimTask(taskID: string, ownerID: string) { return this.rpc<{ ok: boolean; error?: string; owner?: string; state?: string }>("claimTask", [taskID, ownerID]) }
  completeTask(taskID: string, ownerID: string, result: string) { return this.rpc<{ ok: boolean; error?: string }>("completeTask", [taskID, ownerID, result]) }
  failTask(taskID: string, ownerID: string) { return this.rpc<{ ok: boolean; error?: string }>("failTask", [taskID, ownerID]) }
  stealTask(taskID: string, coordinatorID: string, newOwnerID: string) { return this.rpc<{ ok: boolean; error?: string }>("stealTask", [taskID, coordinatorID, newOwnerID]) }
  listTasks(filter?: { state?: string; ownerID?: string }) { return this.rpc<TaskInfo[]>("listTasks", filter ? [filter] : []) }
  getCoordinator() { return this.rpc<string | null>("getCoordinator", []) }
  setCoordinator(sessionID: string) { return this.rpc<void>("setCoordinator", [sessionID]) }
  createPeerToken(peerID: string) { return this.rpc<string>("createPeerToken", [peerID]) }
  revokePeerToken(peerID: string) { return this.rpc<boolean>("revokePeerToken", [peerID]) }
  subscribers(channel: string) { return this.rpc<string[]>("subscribers", [channel]) }
  history(channel: string, limit?: number) { return this.rpc<BusMessage[]>("history", limit === undefined ? [channel] : [channel, limit]) }
  recordRejection(recipientID: string, senderID: string, messageID?: string) { return this.rpc<void>("recordRejection", [recipientID, senderID, messageID]) }
  claimDeliveries(sessionID: string) { return this.rpc<BusMessage[]>("claimDeliveries", [sessionID]) }
  pendingDeliveries(sessionID: string) { return this.rpc<BusMessage[]>("pendingDeliveries", [sessionID]) }
  listSessionMessages(sessionID: string, limit?: number) { return this.rpc<BusMessage[]>("listSessionMessages", limit === undefined ? [sessionID] : [sessionID, limit]) }
  markDeliveries(messageIDs: readonly string[], sessionID: string) { return this.rpc<void>("markDeliveries", [[...messageIDs], sessionID]) }
  upsertSubscription(channel: string, sessionID: string, active: boolean) { return this.rpc<void>("upsertSubscription", [channel, sessionID, active]) }
  async close() { /* stateless HTTP client */ }
}

/** AGENT_BUS_URL set ⇒ remote broker; otherwise the local SQLite broker. */
export function createBrokerClientFromEnv(): BrokerClient {
  const url = process.env.AGENT_BUS_URL
  if (url) {
    const token = process.env.AGENT_BUS_TOKEN
    const peerToken = process.env.AGENT_BUS_PEER_TOKEN || undefined
    if (!token && !peerToken) throw new Error("AGENT_BUS_TOKEN (or AGENT_BUS_PEER_TOKEN) is required when AGENT_BUS_URL is set (cross-machine mode)")
    return new RemoteBrokerClient(url, token ?? "", peerToken)
  }
  return new LocalBrokerClient(new Broker(resolveBrokerPath()))
}
