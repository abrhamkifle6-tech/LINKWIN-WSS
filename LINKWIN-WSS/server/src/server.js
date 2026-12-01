import http from "node:http";
import crypto from "node:crypto";
import { URL } from "node:url";
import { WebSocketServer, WebSocket } from "ws";

export const PROTOCOL = Object.freeze({
  name: "LINKWIN/1", magic: "LWA1", headerBytes: 12, sampleRate: 8000,
  frameSamples: 160, sampleBytes: 2, frameDurationMs: 20,
  get frameBytes() { return this.headerBytes + this.frameSamples * this.sampleBytes; }
});
export const DEFAULTS = Object.freeze({
  port: Number(process.env.PORT || 10000), host: "0.0.0.0",
  deviceToken: process.env.DEVICE_TOKEN || "", heartbeatTimeoutMs: 45000,
  staleSweepMs: 5000, maxClients: 32, maxControlBytes: 1024,
  maxControlMessagesPerWindow: 30, controlWindowMs: 10000,
  maxAudioFramesPerWindow: 75, audioWindowMs: 1000, maxAudioBurst: 100,
  maxBufferedAudioBytes: PROTOCOL.frameBytes * 50
});
const safeEqual = (a, b) => { const x = Buffer.from(String(a)), y = Buffer.from(String(b)); return x.length === y.length && crypto.timingSafeEqual(x, y); };
const validIdentity = (v) => typeof v === "string" && /^[A-Za-z0-9_-]{1,32}$/.test(v);
const json = (res, status, body) => { res.writeHead(status, {"content-type":"application/json; charset=utf-8","cache-control":"no-store","x-content-type-options":"nosniff"}); res.end(JSON.stringify(body)); };
export function validateFrame(packet) {
  if (!Buffer.isBuffer(packet) || packet.length !== PROTOCOL.frameBytes) return "invalid_frame_size";
  if (packet.toString("ascii", 0, 4) !== PROTOCOL.magic) return "invalid_frame_magic";
  if (packet.readUInt16LE(8) !== PROTOCOL.frameSamples) return "invalid_frame_sample_count";
  if (packet.readUInt16LE(10) !== PROTOCOL.sampleRate) return "invalid_frame_sample_rate";
  return null;
}
const sequenceAdvanced = (previous, current) => previous === null || (((current - previous) >>> 0) > 0 && ((current - previous) >>> 0) < 0x80000000);

export function createRelayServer(options = {}) {
  const config = {...DEFAULTS, ...options}, clients = new Map(), rooms = new Map();
  let shuttingDown = false;
  const metrics = () => ({
    connectedDevices: [...clients.values()].filter(c => c.registered).length,
    activeRooms: new Set([...clients.values()].filter(c => c.registered).map(c => c.room)).size,
    activeTalkers: [...rooms.values()].filter(Boolean).length
  });
  const server = http.createServer((req, res) => {
    const u = new URL(req.url || "/", `http://${req.headers.host || "localhost"}`);
    if (req.method === "GET" && (u.pathname === "/" || u.pathname === "/health")) return json(res, 200, {ok:true, service:"linkwin-wss-relay", uptimeSeconds:Math.floor(process.uptime()), ...metrics(), timestamp:new Date().toISOString()});
    if (req.method === "GET" && u.pathname === "/metrics") return json(res, 200, metrics());
    return json(res, 404, {ok:false, error:"not_found"});
  });
  const wss = new WebSocketServer({noServer:true, maxPayload:Math.max(config.maxControlBytes, PROTOCOL.frameBytes), perMessageDeflate:false});
  const send = (ws, message) => { if (ws.readyState !== WebSocket.OPEN) return false; try { ws.send(JSON.stringify(message)); return true; } catch { return false; } };
  const notify = (room, message, exclude) => { for (const [peer, state] of clients) if (peer !== exclude && state.registered && state.room === room) send(peer, message); };
  const release = (ws, reason = "released") => {
    const state = clients.get(ws); if (!state?.hasFloor) return;
    state.hasFloor = false; if (rooms.get(state.room) === ws) rooms.delete(state.room);
    notify(state.room, {type:"floor", state:"free", deviceId:state.deviceId, reason}, ws);
    send(ws, {type:"floor", state:"released", reason});
  };
  const fail = (ws, code, reason = code) => { send(ws, {type:"error", code}); ws.close(1008, reason); };
  const remove = (ws, reason = "disconnected") => {
    const state = clients.get(ws); if (!state) return;
    release(ws, reason); if (state.registered) notify(state.room, {type:"presence", state:"left", deviceId:state.deviceId}, ws);
    clients.delete(ws);
  };
  server.on("upgrade", (req, socket, head) => {
    const u = new URL(req.url || "/", `http://${req.headers.host || "localhost"}`);
    const auth = req.headers.authorization || "", token = auth.startsWith("Bearer ") ? auth.slice(7) : "";
    if (shuttingDown || u.pathname !== "/ws") { socket.write("HTTP/1.1 404 Not Found\r\nConnection: close\r\n\r\n"); return socket.destroy(); }
    if (!config.deviceToken || !safeEqual(token, config.deviceToken)) { socket.write("HTTP/1.1 401 Unauthorized\r\nConnection: close\r\n\r\n"); return socket.destroy(); }
    if (clients.size >= config.maxClients) { socket.write("HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\n\r\n"); return socket.destroy(); }
    wss.handleUpgrade(req, socket, head, ws => wss.emit("connection", ws));
  });
  wss.on("connection", ws => {
    const now = Date.now();
    const state = {deviceId:"", room:"", registered:false, hasFloor:false, lastSeen:now, controlWindowStart:now, controlCount:0, audioTokens:config.maxAudioBurst, audioRefillAt:now, lastAudioSequence:null, droppedAudio:0};
    clients.set(ws, state);
    send(ws, {type:"hello", protocol:PROTOCOL.name, audio:"PCM16LE", sampleRate:PROTOCOL.sampleRate, frameSamples:PROTOCOL.frameSamples, frameBytes:PROTOCOL.frameBytes});
    ws.on("message", (data, isBinary) => {
      const at = Date.now(); state.lastSeen = at;
      if (isBinary) {
        if (!state.registered || !state.hasFloor) return fail(ws, "audio_not_permitted");
        const elapsed = Math.max(0, at - state.audioRefillAt);
        state.audioTokens = Math.min(config.maxAudioBurst, state.audioTokens + elapsed * config.maxAudioFramesPerWindow / config.audioWindowMs);
        state.audioRefillAt = at;
        if (state.audioTokens < 1) return fail(ws, "audio_rate_limited");
        state.audioTokens -= 1;
        const packet = Buffer.from(data), invalid = validateFrame(packet);
        if (invalid) return fail(ws, invalid);
        const sequence = packet.readUInt32LE(4);
        if (!sequenceAdvanced(state.lastAudioSequence, sequence)) return fail(ws, "invalid_sequence");
        state.lastAudioSequence = sequence;
        for (const [peer, receiver] of clients) {
          if (peer === ws || !receiver.registered || receiver.room !== state.room || peer.readyState !== WebSocket.OPEN) continue;
          if (peer.bufferedAmount + packet.length > config.maxBufferedAudioBytes) { receiver.droppedAudio++; continue; }
          try { peer.send(packet, {binary:true}); } catch { receiver.droppedAudio++; }
        }
        return;
      }
      if (at - state.controlWindowStart >= config.controlWindowMs) { state.controlWindowStart = at; state.controlCount = 0; }
      if (++state.controlCount > config.maxControlMessagesPerWindow) return fail(ws, "control_rate_limited");
      if (Buffer.byteLength(data) > config.maxControlBytes) return fail(ws, "control_message_too_large");
      let message; try { message = JSON.parse(data.toString()); } catch { return fail(ws, "invalid_json"); }
      if (!message || typeof message.type !== "string") return fail(ws, "invalid_message");
      if (message.type === "register") {
        if (!validIdentity(message.deviceId) || !validIdentity(message.room)) return fail(ws, "invalid_identity");
        if (state.registered && (state.deviceId !== message.deviceId || state.room !== message.room)) return fail(ws, "registration_immutable");
        if ([...clients.values()].some(other => other !== state && other.registered && other.deviceId === message.deviceId && other.room === message.room)) return fail(ws, "duplicate_device");
        state.deviceId = message.deviceId; state.room = message.room; state.registered = true;
        send(ws, {type:"registered", deviceId:state.deviceId, room:state.room}); notify(state.room, {type:"presence", state:"joined", deviceId:state.deviceId}, ws); return;
      }
      if (message.type === "heartbeat") return send(ws, {type:"heartbeat_ack", at});
      if (message.type === "ptt") {
        if (!state.registered || !["start","stop"].includes(message.state)) return fail(ws, "invalid_ptt");
        if (message.state === "start") {
          const holder = rooms.get(state.room);
          if (holder && holder !== ws) return send(ws, {type:"floor", state:"busy"});
          rooms.set(state.room, ws); state.hasFloor = true; state.lastAudioSequence = null;
          send(ws, {type:"floor", state:"granted"}); notify(state.room, {type:"talking", deviceId:state.deviceId}, ws);
        } else release(ws);
        return;
      }
      return fail(ws, "unknown_message");
    });
    ws.on("close", () => remove(ws));
    ws.on("error", error => console.error("[ws] client error:", error.message));
  });
  const sweep = setInterval(() => { const now = Date.now(); for (const [ws, state] of clients) if (now - state.lastSeen > config.heartbeatTimeoutMs) { remove(ws, "heartbeat_timeout"); ws.terminate(); } }, config.staleSweepMs);
  sweep.unref();
  async function start() { await new Promise((resolve, reject) => { server.once("error", reject); server.listen(config.port, config.host, resolve); }); const address = server.address(); console.log(`[linkwin] HTTP + WSS listening on ${config.host}:${typeof address === "object" ? address.port : config.port}`); if (!config.deviceToken) console.warn("[linkwin] WARNING: DEVICE_TOKEN is empty; WS upgrades will be rejected."); return address; }
  async function close() { shuttingDown = true; clearInterval(sweep); for (const ws of wss.clients) ws.close(1001, "server shutdown"); if (server.listening) await new Promise(resolve => server.close(resolve)); }
  return {server, wss, start, close, metrics, clients, rooms, config};
}
const isMain = process.argv[1] && new URL(`file://${process.argv[1].replaceAll("\\","/")}`).href === import.meta.url;
if (isMain) { const relay = createRelayServer(); relay.start().catch(error => { console.error("[linkwin] startup failed:", error); process.exitCode = 1; }); const shutdown = signal => { console.log(`[linkwin] ${signal}: closing connections`); relay.close().finally(() => process.exit(0)); }; process.once("SIGTERM", () => shutdown("SIGTERM")); process.once("SIGINT", () => shutdown("SIGINT")); }
