import http from "node:http";
import { URL } from "node:url";
import { WebSocketServer, WebSocket } from "ws";
import crypto from "node:crypto";

const PORT = Number(process.env.PORT || 10000);
const DEVICE_TOKEN = process.env.DEVICE_TOKEN || "";
const MAX_AUDIO_BYTES = 12 + 160 * 2;
const HEARTBEAT_TIMEOUT_MS = 45_000;
const clients = new Map(); // ws -> client state
const rooms = new Map();   // room -> current floor holder

function json(res, status, body) {
  res.writeHead(status, { "content-type": "application/json; charset=utf-8", "cache-control": "no-store" });
  res.end(JSON.stringify(body));
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url || "/", `http://${req.headers.host || "localhost"}`);
  if (req.method === "GET" && (url.pathname === "/" || url.pathname === "/health")) {
    return json(res, 200, {
      ok: true,
      service: "linkwin-wss-relay",
      uptimeSeconds: Math.floor(process.uptime()),
      connectedDevices: clients.size,
      activeRooms: rooms.size,
      timestamp: new Date().toISOString()
    });
  }
  if (req.method === "GET" && url.pathname === "/metrics") {
    return json(res, 200, {
      connectedDevices: clients.size,
      activeRooms: rooms.size,
      activeTalkers: [...rooms.entries()].filter(([, c]) => c).length
    });
  }
  return json(res, 404, { ok: false, error: "not_found" });
});

const wss = new WebSocketServer({
  noServer: true,
  maxPayload: MAX_AUDIO_BYTES,
  perMessageDeflate: false
});

server.on("upgrade", (req, socket, head) => {
  const url = new URL(req.url || "/", `http://${req.headers.host || "localhost"}`);
  if (url.pathname !== "/ws") {
    socket.write("HTTP/1.1 404 Not Found\r\nConnection: close\r\n\r\n");
    socket.destroy();
    return;
  }
  const auth = req.headers.authorization || "";
  const token = auth.startsWith("Bearer ") ? auth.slice(7) : "";
  if (!DEVICE_TOKEN || !safeEqual(token, DEVICE_TOKEN)) {
    socket.write("HTTP/1.1 401 Unauthorized\r\nConnection: close\r\n\r\n");
    socket.destroy();
    return;
  }
  wss.handleUpgrade(req, socket, head, (ws) => wss.emit("connection", ws, req));
});

function safeEqual(a, b) {
  const aa = Buffer.from(String(a));
  const bb = Buffer.from(String(b));
  return aa.length === bb.length && crypto.timingSafeEqual(aa, bb);
}

function sendJson(ws, value) {
  if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(value));
}

function releaseFloor(ws, reason = "released") {
  const state = clients.get(ws);
  if (!state || !state.hasFloor) return;
  state.hasFloor = false;
  if (rooms.get(state.room) === ws) rooms.delete(state.room);
  for (const [peer, peerState] of clients) {
    if (peerState.room === state.room && peer !== ws) {
      sendJson(peer, { type: "floor", state: "free", deviceId: state.deviceId, reason });
    }
  }
  sendJson(ws, { type: "floor", state: "released", reason });
}

wss.on("connection", (ws) => {
  const state = {
    deviceId: "",
    room: "default",
    registered: false,
    hasFloor: false,
    lastSeen: Date.now()
  };
  clients.set(ws, state);
  sendJson(ws, { type: "hello", protocol: "LINKWIN/1", audio: "PCM16LE", sampleRate: 8000, frameSamples: 160 });

  ws.on("message", (data, isBinary) => {
    state.lastSeen = Date.now();

    if (isBinary) {
      if (!state.registered || !state.hasFloor) return;
      const packet = Buffer.from(data);
      if (packet.length !== MAX_AUDIO_BYTES || packet.toString("ascii", 0, 4) !== "LWA1") return;
      // Fixed-size, bounded audio frame; forward only to registered peers in same room.
      for (const [peer, peerState] of clients) {
        if (peer !== ws && peerState.registered && peerState.room === state.room && peer.readyState === WebSocket.OPEN) {
          peer.send(packet, { binary: true });
        }
      }
      return;
    }

    let message;
    try { message = JSON.parse(data.toString()); } catch { return; }
    if (!message || typeof message.type !== "string") return;

    if (message.type === "register") {
      const id = String(message.deviceId || "").trim();
      const room = String(message.room || "default").trim();
      if (!/^[A-Za-z0-9_-]{1,32}$/.test(id) || !/^[A-Za-z0-9_-]{1,32}$/.test(room)) {
        sendJson(ws, { type: "error", code: "invalid_identity" });
        ws.close(1008, "invalid identity");
        return;
      }
      state.deviceId = id;
      state.room = room;
      state.registered = true;
      sendJson(ws, { type: "registered", deviceId: id, room });
      return;
    }

    if (message.type === "heartbeat") {
      sendJson(ws, { type: "heartbeat_ack", at: Date.now() });
      return;
    }

    if (message.type === "ptt" && state.registered) {
      if (message.state === "start") {
        const holder = rooms.get(state.room);
        if (holder && holder !== ws) {
          sendJson(ws, { type: "floor", state: "busy" });
          return;
        }
        rooms.set(state.room, ws);
        state.hasFloor = true;
        sendJson(ws, { type: "floor", state: "granted" });
        for (const [peer, peerState] of clients) {
          if (peer !== ws && peerState.registered && peerState.room === state.room) {
            sendJson(peer, { type: "talking", deviceId: state.deviceId });
          }
        }
      } else if (message.state === "stop") {
        releaseFloor(ws);
      }
    }
  });

  ws.on("close", () => {
    releaseFloor(ws, "disconnected");
    clients.delete(ws);
  });
  ws.on("error", (err) => console.error("[ws] client error:", err.message));
});

const staleSweep = setInterval(() => {
  const now = Date.now();
  for (const [ws, state] of clients) {
    if (now - state.lastSeen > HEARTBEAT_TIMEOUT_MS) {
      releaseFloor(ws, "heartbeat_timeout");
      ws.terminate();
      clients.delete(ws);
    }
  }
}, 10_000);
staleSweep.unref();

server.listen(PORT, "0.0.0.0", () => {
  console.log(`[linkwin] HTTP + WSS listening on 0.0.0.0:${PORT}`);
  if (!DEVICE_TOKEN) console.warn("[linkwin] WARNING: DEVICE_TOKEN is empty; WS upgrades will be rejected.");
});

function shutdown(signal) {
  console.log(`[linkwin] ${signal}: closing connections`);
  clearInterval(staleSweep);
  for (const ws of wss.clients) ws.close(1001, "server shutdown");
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(1), 25_000).unref();
}
process.on("SIGTERM", () => shutdown("SIGTERM"));
process.on("SIGINT", () => shutdown("SIGINT"));
