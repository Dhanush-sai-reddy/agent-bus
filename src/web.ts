import { createServer, type Server } from "node:http"
import { Broker, resolveBrokerPath } from "./broker.js"

/**
 * Read-only localhost dashboard over the broker: active sessions, recent
 * messages, subscriptions. It never writes the broker and never prompts a
 * session. Bind is loopback-only; set AGENT_BUS_TOKEN to gate /api/state.
 */

const PAGE = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>Agent Bus</title>
<style>
  :root { color-scheme: dark; }
  body { font-family: system-ui, sans-serif; margin: 2rem auto; max-width: 960px; padding: 0 1rem; background: #111318; color: #e6e9ef; }
  h1 { font-size: 1.4rem; } h2 { font-size: 1.05rem; margin-top: 2rem; }
  table { border-collapse: collapse; width: 100%; font-size: 0.9rem; }
  th, td { border-bottom: 1px solid #2a2f3a; padding: 0.4rem 0.6rem; text-align: left; vertical-align: top; }
  th { color: #9aa3b2; font-weight: 600; }
  .muted { color: #9aa3b2; } .body { white-space: pre-wrap; word-break: break-word; }
  .kind { color: #7dd3a8; } .err { color: #f87171; }
</style>
</head>
<body>
<h1>Agent Bus <span class="muted" id="counts"></span></h1>
<p class="muted">Read-only view of the shared broker. Refreshes every 3 seconds.</p>
<p class="err" id="error"></p>
<h2>Sessions</h2>
<table><thead><tr><th>Session</th><th>Agent</th><th>Title</th><th>Model</th><th>Channel</th><th>Last seen</th></tr></thead>
<tbody id="sessions"></tbody></table>
<h2>Messages</h2>
<table><thead><tr><th>Time</th><th>Channel</th><th>From → To</th><th>Kind</th><th>Body</th></tr></thead>
<tbody id="messages"></tbody></table>
<script>
const token = new URLSearchParams(location.search).get("token");
async function load() {
  try {
    const headers = token ? { "x-agent-bus-token": token } : {};
    const res = await fetch("/api/state", { headers });
    if (!res.ok) throw new Error("state request failed: " + res.status);
    const state = await res.json();
    document.getElementById("error").textContent = "";
    const c = state.counts;
    document.getElementById("counts").textContent =
      "(" + c.sessions + " sessions · " + c.messages + " messages · " + c.pendingDeliveries + " queued)";
    const channels = {};
    for (const s of state.subscriptions) (channels[s.sessionID] ||= []).push(s.channel);
    const row = (cells) => { const tr = document.createElement("tr");
      for (const v of cells) { const td = document.createElement("td"); td.textContent = v ?? ""; tr.appendChild(td); }
      return tr; };
    const sessions = document.getElementById("sessions");
    sessions.replaceChildren(...state.sessions.map((s) =>
      row([s.sessionID, s.agent, s.title, s.model, (channels[s.sessionID] || []).join(", "),
           s.seenAt ? new Date(s.seenAt).toLocaleTimeString() : ""])));
    const messages = document.getElementById("messages");
    messages.replaceChildren(...state.messages.map((m) => {
      const tr = row([new Date(m.ts).toLocaleTimeString(), m.channel,
        m.from.sessionID + " → " + (m.to ? (m.to.sessionID || m.to.agent || "") : "(channel)"), m.kind, m.body]);
      tr.lastChild.className = "body";
      tr.children[3].className = "kind";
      return tr;
    }));
  } catch (e) {
    document.getElementById("error").textContent = String(e);
  }
}
load();
setInterval(load, 3000);
</script>
</body>
</html>
`

export interface WebOptions {
  token?: string
  messageLimit?: number
}

export function createWebServer(broker: Broker, opts: WebOptions = {}): Server {
  const token = opts.token ?? process.env.AGENT_BUS_TOKEN ?? undefined
  const messageLimit = opts.messageLimit ?? 100

  const authorized = (req: import("node:http").IncomingMessage): boolean => {
    if (!token) return true
    if (req.headers["x-agent-bus-token"] === token) return true
    const url = new URL(req.url ?? "/", "http://localhost")
    return url.searchParams.get("token") === token
  }

  return createServer((req, res) => {
    const url = new URL(req.url ?? "/", "http://localhost")

    if (req.method === "GET" && url.pathname === "/") {
      res.writeHead(200, { "content-type": "text/html; charset=utf-8" })
      res.end(PAGE)
      return
    }

    if (req.method === "GET" && url.pathname === "/api/state") {
      if (!authorized(req)) {
        res.writeHead(401, { "content-type": "application/json" })
        res.end(JSON.stringify({ error: "unauthorized" }))
        return
      }
      const state = {
        sessions: broker.listActiveSessions(),
        messages: broker.recentMessages(messageLimit),
        subscriptions: broker.listSubscriptions(),
        counts: broker.counts(),
      }
      res.writeHead(200, { "content-type": "application/json" })
      res.end(JSON.stringify(state))
      return
    }

    res.writeHead(404, { "content-type": "application/json" })
    res.end(JSON.stringify({ error: "not found" }))
  })
}

const isMain = process.argv[1] && import.meta.url === `file://${process.argv[1]}`
if (isMain) {
  const broker = new Broker(resolveBrokerPath())
  const port = Number(process.env.AGENT_BUS_WEB_PORT ?? 8787)
  const server = createWebServer(broker)
  server.listen(port, "127.0.0.1", () => {
    console.log(`agent-bus dashboard http://127.0.0.1:${port} (broker ${resolveBrokerPath()})`)
  })
  const shutdown = () => server.close(() => process.exit(0))
  process.on("SIGINT", shutdown)
  process.on("SIGTERM", shutdown)
}
