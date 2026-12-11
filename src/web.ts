// Read-only web dashboard (spec: docs/superpowers/specs/2026-12-10-agent-bus-broker-mcp-web-design.md).
// Binds loopback only; never writes the broker, never prompts a session.
import { createServer, type Server } from "node:http"
import { Broker, resolveBrokerPath } from "./broker.js"

export interface WebOptions {
  token?: string
  port?: number
  host?: string
}

const PAGE = `<!doctype html>
<html lang="en"><head><meta charset="utf-8"><title>agent-bus</title>
<style>body{font-family:system-ui,sans-serif;margin:2rem;background:#0b0e14;color:#d6deeb}
h1{font-size:1.2rem}table{border-collapse:collapse;margin:.5rem 0 1.5rem}td,th{border:1px solid #26304a;padding:.3rem .6rem;text-align:left}
pre{background:#111827;padding:1rem;overflow:auto;max-height:40vh}code{color:#82aaff}</style></head>
<body><h1>agent-bus <span id="counts"></span></h1>
<h2>Sessions</h2><div id="sessions">loading…</div>
<h2>Latest messages</h2><div id="messages">loading…</div>
<h2>Subscriptions</h2><div id="subs"></div>
<script>
const token = new URLSearchParams(location.search).get("token") || localStorage.getItem("agent-bus-token") || "";
if (token) localStorage.setItem("agent-bus-token", token);
const esc = (s) => String(s ?? "").replace(/[&<>"']/g, (c) => ({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;","'":"&#39;"}[c]));
async function tick() {
  try {
    const r = await fetch("/api/state", { headers: token ? { "x-agent-bus-token": token } : {} });
    if (!r.ok) { document.getElementById("sessions").textContent = "unauthorized (set ?token=… in URL)"; return; }
    const s = await r.json();
    document.getElementById("counts").textContent = JSON.stringify(s.counts);
    document.getElementById("sessions").innerHTML = "<table>" + s.sessions.map((x) =>
      "<tr><td><code>" + esc(x.sessionID) + "</code></td><td>" + esc(x.agent || "") + "</td><td>" + esc(x.title || "") + "</td><td>" + esc(new Date(x.seenAt).toLocaleString()) + "</td></tr>").join("") + "</table>";
    document.getElementById("messages").innerHTML = "<pre>" + esc(JSON.stringify(s.messages, null, 2)) + "</pre>";
    document.getElementById("subs").innerHTML = "<pre>" + esc(JSON.stringify(s.subscriptions, null, 2)) + "</pre>";
  } catch (e) { document.getElementById("sessions").textContent = "error: " + e; }
}
tick(); setInterval(tick, 3000);
</script></body></html>`

export function createWebServer(broker: Broker, opts: WebOptions = {}): Server {
  const token = opts.token ?? process.env.AGENT_BUS_TOKEN ?? ""
  const server = createServer((req, res) => {
    const url = new URL(req.url ?? "/", "http://127.0.0.1")
    if (req.method !== "GET") { res.writeHead(405).end("method not allowed"); return }
    if (url.pathname === "/") {
      res.writeHead(200, { "content-type": "text/html; charset=utf-8" }).end(PAGE)
      return
    }
    if (url.pathname === "/api/state") {
      if (token) {
        const given = req.headers["x-agent-bus-token"] ?? url.searchParams.get("token") ?? ""
        if (given !== token) { res.writeHead(401, { "content-type": "application/json" }).end(JSON.stringify({ error: "unauthorized" })); return }
      }
      const now = Date.now()
      const body = {
        sessions: broker.listSessions().map((s) => ({ ...s, stale: now - s.seenAt >= 15 * 60_000 })),
        messages: broker.recentMessages(100),
        subscriptions: broker.listSubscriptions(),
        counts: broker.counts(),
      }
      res.writeHead(200, { "content-type": "application/json" }).end(JSON.stringify(body))
      return
    }
    res.writeHead(404).end("not found")
  })
  return server
}

export function listenWeb(broker: Broker, opts: WebOptions = {}): Promise<Server> {
  const server = createWebServer(broker, opts)
  const port = opts.port ?? Number(process.env.AGENT_BUS_WEB_PORT || 8787)
  const host = opts.host ?? "127.0.0.1"
  return new Promise((resolve) => server.listen(port, host, () => resolve(server)))
}

// Entrypoint: `npm run web` (tsx src/web.ts)
if (import.meta.url === `file://${process.argv[1]}`) {
  const broker = new Broker(resolveBrokerPath())
  const port = Number(process.env.AGENT_BUS_WEB_PORT || 8787)
  await listenWeb(broker, { port })
  console.log(`agent-bus dashboard on http://127.0.0.1:${port} (read-only)`)
  const shutdown = () => { broker.close(); process.exit(0) }
  process.on("SIGINT", shutdown)
  process.on("SIGTERM", shutdown)
}
