import pg from "pg";

const { Client } = pg;
const HUB_NAME = "atlas-primary";
const ALARM_INTERVAL_MS = 1000;
const FALLBACK_RETRY_MS = 5000;

function json(data, status = 200, headers = {}) {
  return new Response(JSON.stringify(data), {
    status,
    headers: { "Content-Type": "application/json; charset=utf-8", ...headers }
  });
}

function decodeBase64Url(value) {
  const normalized = value.replace(/-/g, "+").replace(/_/g, "/");
  const padded = normalized + "=".repeat((4 - normalized.length % 4) % 4);
  const binary = atob(padded);
  return Uint8Array.from(binary, (character) => character.charCodeAt(0));
}

async function verifyTicket(ticket, secret) {
  if (!ticket || !secret) return null;
  const parts = ticket.split(".");
  if (parts.length !== 2) return null;

  let payload;
  try {
    payload = JSON.parse(new TextDecoder().decode(decodeBase64Url(parts[0])));
  } catch {
    return null;
  }

  if (!payload || typeof payload.uid !== "string" || !Number.isInteger(payload.exp)) return null;
  if (payload.exp <= Math.floor(Date.now() / 1000)) return null;

  const key = await crypto.subtle.importKey(
    "raw",
    new TextEncoder().encode(secret),
    { name: "HMAC", hash: "SHA-256" },
    false,
    ["verify"]
  );

  const valid = await crypto.subtle.verify(
    "HMAC",
    key,
    decodeBase64Url(parts[1]),
    new TextEncoder().encode(parts[0])
  );

  return valid ? payload : null;
}

function constantTimeEqual(left, right) {
  if (typeof left !== "string" || typeof right !== "string") return false;
  const a = new TextEncoder().encode(left);
  const b = new TextEncoder().encode(right);
  if (a.length !== b.length) return false;
  let difference = 0;
  for (let i = 0; i < a.length; i += 1) difference |= a[i] ^ b[i];
  return difference === 0;
}

function hubStub(env) {
  const id = env.ATLAS_HUB.idFromName(HUB_NAME);
  return env.ATLAS_HUB.get(id);
}

function getBankAudience(data) {
  if (data?.user?.id != null) return [String(data.user.id)];
  if (data?.from?.id != null || data?.to?.id != null) {
    return [data.from?.id, data.to?.id].filter((id) => id != null).map(String);
  }
  return null;
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const origin = request.headers.get("Origin");
    const expectedOrigin = env.ATLAS_FRONTEND_ORIGIN;

    if (request.method === "OPTIONS") {
      if (origin !== expectedOrigin) return new Response(null, { status: 403 });
      return new Response(null, {
        status: 204,
        headers: {
          "Access-Control-Allow-Origin": expectedOrigin,
          "Access-Control-Allow-Methods": "GET, POST, OPTIONS",
          "Access-Control-Allow-Headers": "Content-Type, Authorization",
          "Access-Control-Max-Age": "86400",
          "Vary": "Origin"
        }
      });
    }

    if (url.pathname === "/health" && request.method === "GET") {
      return json({ ok: true, service: "atlas-cloud-worker" });
    }

    if (url.pathname === "/connect" && request.method === "GET") {
      if (origin !== expectedOrigin) return json({ error: "origin not allowed" }, 403);
      if (request.headers.get("Upgrade")?.toLowerCase() !== "websocket") {
        return json({ error: "websocket upgrade required" }, 426);
      }

      const payload = await verifyTicket(url.searchParams.get("ticket"), env.ATLAS_REALTIME_SECRET);
      if (!payload) return json({ error: "invalid or expired realtime ticket" }, 401);

      const headers = new Headers(request.headers);
      headers.set("X-Atlas-User-Id", payload.uid);
      return hubStub(env).fetch(new Request(request, { headers }));
    }

    if (url.pathname === "/internal/publish" && request.method === "POST") {
      const supplied = request.headers.get("Authorization") || "";
      const expected = `Bearer ${env.ATLAS_INTERNAL_PUBLISH_SECRET || ""}`;
      if (!env.ATLAS_INTERNAL_PUBLISH_SECRET || !constantTimeEqual(supplied, expected)) {
        return json({ error: "unauthorized" }, 401);
      }

      let message;
      try {
        message = await request.json();
      } catch {
        return json({ error: "invalid JSON body" }, 400);
      }

      if (!message || typeof message.event !== "string" || !message.event) {
        return json({ error: "event is required" }, 400);
      }

      const audienceUserIds = message.event === "bank"
        ? getBankAudience(message.data)
        : null;

      const result = await hubStub(env).fetch("https://atlas-hub/publish", {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          event: message.event,
          data: message.data ?? {},
          audienceUserIds
        })
      });

      return new Response(result.body, {
        status: result.status,
        headers: { "Content-Type": "application/json; charset=utf-8" }
      });
    }

    return json({ error: "not found" }, 404);
  },

  async scheduled(_event, env) {
    await hubStub(env).fetch("https://atlas-hub/start", { method: "POST" });
  }
};

export class AtlasRealtimeHub {
  constructor(ctx, env) {
    this.ctx = ctx;
    this.env = env;
  }

  async fetch(request) {
    const url = new URL(request.url);

    if (url.pathname === "/start" && request.method === "POST") {
      const currentAlarm = await this.ctx.storage.getAlarm();
      if (currentAlarm === null) {
        await this.ctx.storage.setAlarm(Date.now() + ALARM_INTERVAL_MS);
      }
      return json({ ok: true, scheduled: true });
    }

    if (url.pathname === "/connect" && request.method === "GET") {
      const userId = request.headers.get("X-Atlas-User-Id");
      if (!userId || request.headers.get("Upgrade")?.toLowerCase() !== "websocket") {
        return json({ error: "invalid websocket request" }, 400);
      }

      const pair = new WebSocketPair();
      const client = pair[0];
      const server = pair[1];
      this.ctx.acceptWebSocket(server, [String(userId)]);
      server.send(JSON.stringify({
        event: "hello",
        data: { ok: true, connectedAt: Date.now() }
      }));

      return new Response(null, { status: 101, webSocket: client });
    }

    if (url.pathname === "/publish" && request.method === "POST") {
      const message = await request.json();
      if (!message || typeof message.event !== "string") {
        return json({ error: "invalid event" }, 400);
      }
      this.broadcast(message.event, message.data ?? {}, message.audienceUserIds ?? null);
      return json({ ok: true });
    }

    return json({ error: "not found" }, 404);
  }

  async alarm() {
    try {
      const client = new Client({
        connectionString: this.env.ATLAS_DB.connectionString,
        max: 1,
        connectionTimeoutMillis: 10000
      });

      let result;
      try {
        await client.connect();
        const query = await client.query("SELECT atlas_process_billing_tick() AS result");
        result = query.rows[0]?.result;
      } finally {
        await client.end().catch(() => {});
      }

      if (typeof result === "string") result = JSON.parse(result);
      if (!result || typeof result.powered !== "boolean") {
        throw new Error("Billing routine returned an invalid result");
      }

      if (result.balanceChanged) {
        this.broadcast("bank", {
          type: "balances_updated",
          source: "database",
          balanceHash: result.balanceHash
        });
      }

      for (const account of result.affectedBalances || []) {
        if (account?.id == null) continue;
        this.broadcast("bank", {
          type: "balance",
          user: { id: account.id, balance: String(account.balance) },
          source: "billing"
        }, [String(account.id)]);
      }

      if (result.processed) {
        this.broadcast("billing", {
          powered: result.powered,
          totalKW: result.totalKW,
          chargePerSecond: result.chargePerSecond,
          chargeTotal: result.chargeTotal,
          systemBalance: result.systemBalance,
          elapsedSeconds: result.elapsedSeconds
        });
      }
    } catch (error) {
      console.error("Atlas billing alarm failed:", error?.message || String(error));
      await this.ctx.storage.setAlarm(Date.now() + FALLBACK_RETRY_MS);
      return;
    }

    await this.ctx.storage.setAlarm(Date.now() + ALARM_INTERVAL_MS);
  }

  broadcast(event, data, audienceUserIds = null) {
    const allowed = audienceUserIds ? new Set(audienceUserIds.map(String)) : null;

    for (const socket of this.ctx.getWebSockets()) {
      if (allowed) {
        const tags = this.ctx.getTags(socket);
        if (!tags.some((tag) => allowed.has(tag))) continue;
      }

      try {
        socket.send(JSON.stringify({ event, data }));
      } catch (error) {
        console.error("Realtime socket send failed:", error?.message || String(error));
      }
    }
  }

  webSocketMessage(socket, message) {
    if (message === "ping") {
      try { socket.send(JSON.stringify({ event: "pong", data: { at: Date.now() } })); } catch {}
    }
  }

  webSocketClose() {}
  webSocketError() {}
}
