"use strict";

const http = require("http");
const crypto = require("crypto");
const { WebSocketServer, WebSocket } = require("ws");

const PORT = Number(process.env.PORT || 8787);
const CODE_ALPHABET = "0123456789ABCDEFGHJKMNPQRSTVWXYZ";
const DEFAULT_MAX_PILOTS = 8;
const MAX_REPORT_BYTES = 4 * 1024 * 1024;
const REPORT_MIN_INTERVAL_MS = 25 * 1000;
const REPORT_WINDOW_MS = 5 * 60 * 1000;
const REPORT_MAX_PER_WINDOW = 3;

/** @type {Map<string, { code: string, hostName: string, build: string, maxPilots: number, state: string, hostWs: WebSocket, peers: Map<number, WebSocket> }>} */
const rooms = new Map();
/** @type {Map<string, { last: number, times: number[] }>} */
const reportLimits = new Map();

function randomCode(len = 8) {
  for (let tries = 0; tries < 64; tries++) {
    let code = "";
    const bytes = crypto.randomBytes(len);
    for (let i = 0; i < len; i++) {
      code += CODE_ALPHABET[bytes[i] % CODE_ALPHABET.length];
    }
    if (!rooms.has(code)) return code;
  }
  return "";
}

function allocPeerId(room) {
  for (let tries = 0; tries < 64; tries++) {
    const id = 2 + (crypto.randomBytes(4).readUInt32LE(0) % 2147483645);
    if (!room.peers.has(id)) return id;
  }
  return 0;
}

function sendJson(ws, obj) {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(obj));
  }
}

function normalizeCode(raw) {
  return String(raw || "")
    .toUpperCase()
    .replace(/[^0-9A-Z]/g, "")
    .replace(/O/g, "0")
    .replace(/[IL]/g, "1")
    .slice(0, 8);
}

function getDiscordWebhook() {
  const url = String(process.env.DISCORD_WEBHOOK_URL || "").trim();
  if (
    url.startsWith("https://discord.com/api/webhooks/") ||
    url.startsWith("https://discordapp.com/api/webhooks/") ||
    url.startsWith("http://127.0.0.1:") ||
    url.startsWith("http://localhost:")
  ) {
    return url;
  }
  return "";
}

function checkReportRateLimit(ip) {
  const now = Date.now();
  for (const [k, v] of reportLimits.entries()) {
    if (now - v.last > REPORT_WINDOW_MS) {
      reportLimits.delete(k);
    }
  }
  let entry = reportLimits.get(ip);
  if (!entry) {
    entry = { last: 0, times: [] };
    reportLimits.set(ip, entry);
  }
  entry.times = entry.times.filter((t) => now - t < REPORT_WINDOW_MS);
  if (entry.last && now - entry.last < REPORT_MIN_INTERVAL_MS) {
    return false;
  }
  if (entry.times.length >= REPORT_MAX_PER_WINDOW) {
    return false;
  }
  entry.last = now;
  entry.times.push(now);
  return true;
}

const server = http.createServer(async (req, res) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Methods", "GET, POST, OPTIONS");
  res.setHeader("Access-Control-Allow-Headers", "Content-Type");

  if (req.method === "OPTIONS") {
    res.writeHead(204);
    res.end();
    return;
  }

  const url = new URL(req.url || "/", `http://${req.headers.host || "localhost"}`);

  if (req.method === "GET" && url.pathname === "/health") {
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({ ok: true, rooms: rooms.size }));
    return;
  }

  if (req.method === "GET" && url.pathname.startsWith("/session/")) {
    const code = normalizeCode(url.pathname.slice("/session/".length));
    const room = rooms.get(code);
    if (!room || room.state === "CLOSED") {
      res.writeHead(404, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ error: "not_found" }));
      return;
    }
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify({
      code: room.code,
      state: room.state,
      pilots: room.peers.size,
      max_pilots: room.maxPilots,
      build: room.build,
    }));
    return;
  }

  if (req.method === "GET" && url.pathname === "/sessions") {
    const buildFilter = url.searchParams.get("build") || "";
    const list = [];
    for (const room of rooms.values()) {
      if (room.state === "CLOSED" || room.peers.size >= room.maxPilots) continue;
      if (buildFilter && room.build && room.build !== buildFilter) continue;
      list.push({
        code: room.code,
        host: room.hostName,
        pilots: room.peers.size,
        max_pilots: room.maxPilots,
        state: room.state,
        host_id: room.code,
      });
    }
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify(list));
    return;
  }

  if (req.method === "POST" && url.pathname === "/report") {
    const webhook = getDiscordWebhook();
    if (!webhook) {
      res.writeHead(503, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ error: "reports_disabled" }));
      return;
    }

    const fwd = String(req.headers["x-forwarded-for"] || "");
    const ip = (fwd ? fwd.split(",")[0].trim() : "") || req.socket.remoteAddress || "unknown";
    if (!checkReportRateLimit(ip)) {
      res.writeHead(429, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ error: "rate_limited" }));
      return;
    }

    const contentType = String(req.headers["content-type"] || "");
    if (!contentType.toLowerCase().startsWith("multipart/form-data;")) {
      res.writeHead(400, { "Content-Type": "application/json" });
      res.end(JSON.stringify({ error: "invalid_content_type" }));
      return;
    }

    const chunks = [];
    let total = 0;
    let tooBig = false;
    await new Promise((resolve) => {
      req.on("data", (chunk) => {
        if (tooBig) return;
        total += chunk.length;
        if (total > MAX_REPORT_BYTES) {
          tooBig = true;
          req.destroy();
          resolve();
          return;
        }
        chunks.push(chunk);
      });
      req.on("end", resolve);
      req.on("error", resolve);
    });

    if (tooBig) {
      if (!res.writableEnded) {
        res.writeHead(413, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ error: "payload_too_large" }));
      }
      return;
    }

    const body = Buffer.concat(chunks);
    const targetUrl = webhook.includes("?") ? webhook : `${webhook}?wait=true`;
    try {
      const upstream = await fetch(targetUrl, {
        method: "POST",
        headers: { "Content-Type": contentType },
        body,
        signal: AbortSignal.timeout(30000),
      });
      if (upstream.ok) {
        res.writeHead(200, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ ok: true }));
      } else if (upstream.status === 429) {
        res.writeHead(429, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ error: "rate_limited" }));
      } else {
        res.writeHead(502, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ error: "upstream_failed" }));
      }
    } catch (_) {
      if (!res.writableEnded) {
        res.writeHead(502, { "Content-Type": "application/json" });
        res.end(JSON.stringify({ error: "upstream_failed" }));
      }
    }
    return;
  }

  res.writeHead(404, { "Content-Type": "application/json" });
  res.end(JSON.stringify({ error: "not_found" }));
});

const wss = new WebSocketServer({ server, maxPayload: 1024 * 1024 });

function cleanupSocket(ws) {
  const room = ws.room;
  if (!room) return;
  ws.room = null;

  if (ws.peerId === 1) {
    rooms.delete(room.code);
    for (const [id, peerWs] of room.peers.entries()) {
      if (id !== 1) {
        peerWs.room = null;
        try {
          peerWs.close(1000, "host_closed");
        } catch (_) {}
      }
    }
    room.peers.clear();
    return;
  }

  if (ws.peerId && room.peers.get(ws.peerId) === ws) {
    room.peers.delete(ws.peerId);
    sendJson(room.hostWs, { t: "peer_out", id: ws.peerId });
  }
}

wss.on("connection", (ws) => {
  ws.isAlive = true;
  ws.room = null;
  ws.peerId = 0;

  ws.on("pong", () => {
    ws.isAlive = true;
  });

  ws.on("message", (data, isBinary) => {
    if (!isBinary) {
      let msg;
      try {
        msg = JSON.parse(data.toString("utf8"));
      } catch (_) {
        return;
      }
      if (!msg || typeof msg.t !== "string") return;

      if (msg.t === "host") {
        if (ws.room) return;
        const code = randomCode(8);
        if (!code) {
          sendJson(ws, { t: "error", reason: "Relay capacity reached. Try again shortly." });
          ws.close(1013, "no_code");
          return;
        }
        const maxPilots = Math.max(2, Math.min(16, Number(msg.max) || DEFAULT_MAX_PILOTS));
        const room = {
          code,
          hostName: String(msg.host || "Pilot").slice(0, 32),
          build: String(msg.build || "").slice(0, 64),
          maxPilots,
          state: "LOBBY",
          hostWs: ws,
          peers: new Map([[1, ws]]),
        };
        rooms.set(code, room);
        ws.room = room;
        ws.peerId = 1;
        sendJson(ws, { t: "hosted", code });
        return;
      }

      if (msg.t === "join") {
        if (ws.room) return;
        const code = normalizeCode(msg.code);
        const room = rooms.get(code);
        if (!room || room.state === "CLOSED") {
          sendJson(ws, { t: "error", reason: "No session has that code. It may have closed." });
          ws.close(1000, "no_room");
          return;
        }
        const guestBuild = String(msg.build || "").slice(0, 64);
        if (room.build && guestBuild && room.build !== guestBuild) {
          sendJson(ws, { t: "error", reason: "That session uses another version of the game." });
          ws.close(1000, "build_mismatch");
          return;
        }
        if (room.peers.size >= room.maxPilots) {
          sendJson(ws, { t: "error", reason: "That session is full." });
          ws.close(1000, "room_full");
          return;
        }
        const peerId = allocPeerId(room);
        if (!peerId) {
          sendJson(ws, { t: "error", reason: "Couldn't join that session. Try again." });
          ws.close(1013, "no_peer_id");
          return;
        }
        room.peers.set(peerId, ws);
        ws.room = room;
        ws.peerId = peerId;
        sendJson(ws, { t: "joined", id: peerId });
        sendJson(room.hostWs, { t: "peer_in", id: peerId });
        return;
      }

      if (msg.t === "update" && ws.room && ws.peerId === 1) {
        const state = String(msg.state || "");
        if (state === "LOBBY" || state === "MATCH" || state === "CLOSED") {
          ws.room.state = state;
        }
        return;
      }

      if (msg.t === "kick" && ws.room && ws.peerId === 1) {
        const targetId = Number(msg.peer || 0);
        if (targetId > 1) {
          const targetWs = ws.room.peers.get(targetId);
          if (targetWs) {
            cleanupSocket(targetWs);
            try {
              targetWs.close(1000, "kicked");
            } catch (_) {}
          }
        }
      }
      return;
    }

    const room = ws.room;
    if (!room || !ws.peerId) return;
    const buf = Buffer.isBuffer(data) ? data : Buffer.from(data);
    if (buf.length < 6) return;

    const target = buf.readInt32LE(0);
    // Stamp sender peer ID into the 4-byte header before forwarding.
    buf.writeInt32LE(ws.peerId, 0);

    if (target === 0) {
      for (const [id, peerWs] of room.peers.entries()) {
        if (id !== ws.peerId && peerWs.readyState === WebSocket.OPEN) {
          peerWs.send(buf, { binary: true });
        }
      }
    } else if (target > 0) {
      const peerWs = room.peers.get(target);
      if (peerWs && peerWs.readyState === WebSocket.OPEN) {
        peerWs.send(buf, { binary: true });
      }
    } else {
      const skip = -target;
      for (const [id, peerWs] of room.peers.entries()) {
        if (id !== ws.peerId && id !== skip && peerWs.readyState === WebSocket.OPEN) {
          peerWs.send(buf, { binary: true });
        }
      }
    }
  });

  ws.on("close", () => cleanupSocket(ws));
  ws.on("error", () => cleanupSocket(ws));
});

const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) {
      cleanupSocket(ws);
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }
}, 25000);

wss.on("close", () => clearInterval(heartbeat));

server.listen(PORT, () => {
  console.log(`Ironreach relay listening on :${PORT}`);
});
