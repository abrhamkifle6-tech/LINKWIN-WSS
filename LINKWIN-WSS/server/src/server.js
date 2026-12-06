import http from "node:http";
import crypto from "node:crypto";
import { readFileSync } from "node:fs";
import { fileURLToPath } from "node:url";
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
  staleSweepMs: 500, maxClients: 32, maxControlBytes: 1024,
  maxControlMessagesPerWindow: 30, controlWindowMs: 10000,
  maxAudioFramesPerWindow: 75, audioWindowMs: 1000, maxAudioBurst: 100,
  maxBufferedAudioBytes: PROTOCOL.frameBytes * 50,
  // --- reliability additions ---
  pingIntervalMs: 15000,        // native WebSocket ping; dead (half-open) sockets are terminated
  registerTimeoutMs: 10000,     // sockets that never register are closed (they would fill maxClients)
  floorStartGraceMs: 3000,       // grace period for the first audio frame
  floorIdleMs: 1000,            // after audio starts, silence this long loses the floor
  maxTalkMs: 120000,            // hard cap for one continuous transmission
  maxViolationsPerWindow: 100,  // tolerated soft protocol violations per controlWindowMs before closing
  violationWindowMs: 10000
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
  const dashboardClients = new Set();
  const dashboardPath = fileURLToPath(new URL("../public/index.html", import.meta.url));
  const counters = {replacedConnections:0, floorTimeouts:0, droppedUnauthorizedAudio:0, softViolations:0, deadSocketsTerminated:0};
  const metrics = () => ({
    connectedDevices: [...clients.values()].filter(c => c.registered).length,
    activeRooms: new Set([...clients.values()].filter(c => c.registered).map(c => c.room)).size,
    activeTalkers: [...rooms.values()].filter(Boolean).length,
    ...counters
  });
  const dashboardState = () => ({
    timestamp: new Date().toISOString(), metrics: metrics(),
    devices: [...clients.values()].filter(c => c.registered).map(c => ({
      deviceId: c.deviceId, room: c.room, hasFloor: c.hasFloor,
      connectedForSeconds: Math.max(0, Math.floor((Date.now() - c.connectedAt) / 1000)),
      lastSeenSeconds: Math.max(0, Math.floor((Date.now() - c.lastSeen) / 1000)),
      lastAudioSeconds: c.lastAudioAt ? Math.max(0, Math.floor((Date.now() - c.lastAudioAt) / 1000)) : null
    })).sort((a,b) => a.deviceId.localeCompare(b.deviceId))
  });
  const broadcastDashboard = () => {
    const payload = `data: ${JSON.stringify(dashboardState())}\n\n`;
    for (const res of dashboardClients) { try { res.write(payload); } catch { dashboardClients.delete(res); } }
  };
  const server = http.createServer((req, res) => {
    const u = new URL(req.url || "/", `http://${req.headers.host || "localhost"}`);
    if (req.method === "GET" && u.pathname === "/") { res.writeHead(200, {"content-type":"text/html; charset=utf-8","cache-control":"no-store"}); return res.end(readFileSync(dashboardPath)); }
    if (req.method === "GET" && u.pathname === "/health") return json(res, 200, {ok:true, service:"linkwin-wss-relay", uptimeSeconds:Math.floor(process.uptime()), ...metrics(), timestamp:new Date().toISOString()});
    if (req.method === "GET" && u.pathname === "/metrics") return json(res, 200, metrics());
    if (req.method === "GET" && u.pathname === "/api/state") return json(res, 200, dashboardState());
    if (req.method === "GET" && u.pathname === "/events") {
      res.writeHead(200, {"content-type":"text/event-stream; charset=utf-8","cache-control":"no-cache, no-store","connection":"keep-alive","access-control-allow-origin":"*"});
      dashboardClients.add(res); res.write(`data: ${JSON.stringify(dashboardState())}\n\n`);
      req.on("close", () => dashboardClients.delete(res)); return;
    }
    return json(res, 404, {ok:false, error:"not_found"});
  });
  // Render's proxy keeps connections idle longer than Node's 5s default; avoids sporadic 502s.
  server.keepAliveTimeout = 65000; server.headersTimeout = 66000;
  const wss = new WebSocketServer({noServer:true, maxPayload:Math.max(config.maxControlBytes, PROTOCOL.frameBytes), perMessageDeflate:false});
  const send = (ws, message) => { if (ws.readyState !== WebSocket.OPEN) return false; try { ws.send(JSON.stringify(message)); return true; } catch { return false; } };
  const notify = (room, message, exclude) => { for (const [peer, state] of clients) if (peer !== exclude && state.registered && state.room === room) send(peer, message); };
  const release = (ws, reason = "released", requestId = undefined) => {
    const state = clients.get(ws); if (!state?.hasFloor) return false;
    console.log(`[floor] released ${state.deviceId} room=${state.room} reason=${reason}`);
    state.hasFloor = false; if (rooms.get(state.room) === ws) rooms.delete(state.room);
    notify(state.room, {type:"floor", state:"free", deviceId:state.deviceId, reason}, ws);
    const reply = {type:"floor", state:"released", reason};
    if (requestId !== undefined) reply.id = requestId;
    send(ws, reply); broadcastDashboard(); return true;
  };
  const fail = (ws, code, reason = code) => { console.log(`[fail] ${clients.get(ws)?.deviceId || "unregistered"} code=${code}`); send(ws, {type:"error", code}); ws.close(1008, reason); };
  const remove = (ws, reason = "disconnected") => {
    const state = clients.get(ws); if (!state) return;
    release(ws, reason); if (state.registered) notify(state.room, {type:"presence", state:"left", deviceId:state.deviceId}, ws);
    state.registered = false; state.hasFloor = false; state.closed = true;
    clients.delete(ws); broadcastDashboard();
  };
  // Non-fatal protocol problem: drop the frame, tell the radio (at most once per second), and only
  // disconnect it when it keeps misbehaving. A single late audio frame must never cost a connection.
  const violation = (ws, state, code, {notifyPeer = true} = {}) => {
    const at = Date.now(); counters.softViolations++;
    if (at - state.violationWindowStart >= config.violationWindowMs) { state.violationWindowStart = at; state.violations = 0; }
    if (++state.violations > config.maxViolationsPerWindow) return fail(ws, "too_many_violations");
    if (notifyPeer && at - state.lastViolationNoticeAt >= 1000) { state.lastViolationNoticeAt = at; send(ws, {type:"error", code, fatal:false}); }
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
    const state = {deviceId:"", room:"", registered:false, hasFloor:false, lastSeen:now, controlWindowStart:now, controlCount:0, audioTokens:config.maxAudioBurst, audioRefillAt:now, lastAudioSequence:null, droppedAudio:0,
      closed:false, isAlive:true, connectedAt:now, floorGrantedAt:0, lastAudioAt:0, violations:0, violationWindowStart:now, lastViolationNoticeAt:0};
    clients.set(ws, state);
    send(ws, {type:"hello", protocol:PROTOCOL.name, audio:"PCM16LE", sampleRate:PROTOCOL.sampleRate, frameSamples:PROTOCOL.frameSamples, frameBytes:PROTOCOL.frameBytes});
    ws.on("message", (data, isBinary) => {
      if (state.closed) return;
      const at = Date.now(); state.lastSeen = at;
      if (isBinary) {
        if (!state.registered || !state.hasFloor) { counters.droppedUnauthorizedAudio++; return violation(ws, state, "audio_not_permitted", {notifyPeer:false}); }
        const elapsed = Math.max(0, at - state.audioRefillAt);
        state.audioTokens = Math.min(config.maxAudioBurst, state.audioTokens + elapsed * config.maxAudioFramesPerWindow / config.audioWindowMs);
        state.audioRefillAt = at;
        if (state.audioTokens < 1) return violation(ws, state, "audio_rate_limited");
        state.audioTokens -= 1;
        const packet = Buffer.from(data), invalid = validateFrame(packet);
        if (invalid) return violation(ws, state, invalid);
        const sequence = packet.readUInt32LE(4);
        if (!sequenceAdvanced(state.lastAudioSequence, sequence)) return violation(ws, state, "invalid_sequence");
        state.lastAudioSequence = sequence; state.lastAudioAt = at;
        for (const [peer, receiver] of clients) {
          if (peer === ws || !receiver.registered || receiver.room !== state.room || peer.readyState !== WebSocket.OPEN) continue;
          if (peer.bufferedAmount + packet.length > config.maxBufferedAudioBytes) { receiver.droppedAudio++; continue; }
          try { peer.send(packet, {binary:true}); } catch { receiver.droppedAudio++; }
        }
        return;
      }
      if (Buffer.byteLength(data) > config.maxControlBytes) return fail(ws, "control_message_too_large");
      let message; try { message = JSON.parse(data.toString()); } catch { return fail(ws, "invalid_json"); }
      if (!message || typeof message.type !== "string") return fail(ws, "invalid_message");
      const softControl = message.type === "heartbeat" || message.type === "ptt";
      if (at - state.controlWindowStart >= config.controlWindowMs) { state.controlWindowStart = at; state.controlCount = 0; }
      if (++state.controlCount > config.maxControlMessagesPerWindow) { if (softControl) { counters.softViolations++; return; } return fail(ws, "control_rate_limited"); }
      const requestId = Number.isSafeInteger(message.id) && message.id >= 0 ? message.id : undefined;
      if (message.type === "register") {
        if (!validIdentity(message.deviceId) || !validIdentity(message.room)) return fail(ws, "invalid_identity");
        if (state.registered && (state.deviceId !== message.deviceId || state.room !== message.room)) return fail(ws, "registration_immutable");
        for (const [oldWs, other] of [...clients]) {
          if (oldWs === ws || !other.registered || other.deviceId !== message.deviceId || other.room !== message.room) continue;
          counters.replacedConnections++; console.log(`[register] replacing deviceId=${message.deviceId} room=${message.room}`);
          remove(oldWs, "replaced"); send(oldWs, {type:"error", code:"replaced_by_new_connection", fatal:true});
          try { oldWs.close(4000, "replaced"); } catch {} setTimeout(() => { try { oldWs.terminate(); } catch {} }, 1000).unref();
        }
        state.deviceId = message.deviceId; state.room = message.room; state.registered = true;
        send(ws, {type:"registered", deviceId:state.deviceId, room:state.room}); notify(state.room, {type:"presence", state:"joined", deviceId:state.deviceId}, ws); broadcastDashboard(); return;
      }
      if (message.type === "heartbeat") {
        const holderWs = state.registered ? rooms.get(state.room) : null;
        return send(ws, {type:"heartbeat_ack", at, holder:holderWs ? clients.get(holderWs)?.deviceId || null : null, youHaveFloor:holderWs === ws});
      }
      if (message.type === "ptt") {
        if (!state.registered || !["start","stop"].includes(message.state)) return fail(ws, "invalid_ptt");
        if (message.state === "start") {
          const holder = rooms.get(state.room), reply = {type:"floor", state:holder && holder !== ws ? "busy" : "granted"};
          if (holder && holder !== ws) reply.deviceId = clients.get(holder)?.deviceId || null;
          if (requestId !== undefined) reply.id = requestId;
          if (holder && holder !== ws) return send(ws, reply);
          rooms.set(state.room, ws); state.hasFloor = true; state.lastAudioSequence = null; state.floorGrantedAt = at; state.lastAudioAt = 0;
          send(ws, reply); notify(state.room, {type:"talking", deviceId:state.deviceId}, ws); broadcastDashboard();
        } else if (!release(ws, "released", requestId)) {
          const reply = {type:"floor", state:"released"}; if (requestId !== undefined) reply.id = requestId; send(ws, reply);
        }
        return;
      }
      return fail(ws, "unknown_message");
    });
    ws.on("pong", () => { state.isAlive = true; });
    ws.on("close", () => remove(ws));
    ws.on("error", error => console.error("[ws] client error:", error.message));
  });
  const sweep = setInterval(() => {
    const now = Date.now();
    for (const [ws, state] of [...clients]) {
      if (now - state.lastSeen > config.heartbeatTimeoutMs) { remove(ws, "heartbeat_timeout"); ws.terminate(); continue; }
      if (!state.registered && now - state.connectedAt > config.registerTimeoutMs) { remove(ws, "register_timeout"); try { ws.close(1008, "register timeout"); } catch {} setTimeout(() => ws.terminate(), 500).unref(); continue; }
      // Floor watchdog: a holder that stopped sending audio (crash, dead link) must not block the room.
      if (state.hasFloor) {
        const graceMs = config.floorIdleMs < DEFAULTS.floorIdleMs ? config.floorIdleMs : config.floorStartGraceMs;
        const firstAudioGraceExpired = now - state.floorGrantedAt > graceMs;
        // If a radio crashes or loses its TX path, no stop packet arrives; silence reclaims the floor.
        const audioWentQuiet = state.lastAudioAt > 0 && now - state.lastAudioAt > config.floorIdleMs;
        if ((state.lastAudioAt === 0 && firstAudioGraceExpired) || audioWentQuiet) { counters.floorTimeouts++; release(ws, "audio_timeout"); }
        else if (now - state.floorGrantedAt > config.maxTalkMs) { counters.floorTimeouts++; release(ws, "max_talk_time"); }
      }
    }
  }, config.staleSweepMs);
  sweep.unref();
  const dashboardPulse = setInterval(broadcastDashboard, 2000);
  dashboardPulse.unref();
  // Native ping/pong finds half-open TCP connections (radio lost WiFi without a FIN) much sooner than 45 s.
  const pinger = setInterval(() => {
    for (const [ws, state] of [...clients]) {
      if (!state.isAlive) { counters.deadSocketsTerminated++; remove(ws, "ping_timeout"); ws.terminate(); continue; }
      state.isAlive = false; try { ws.ping(); } catch {}
    }
  }, config.pingIntervalMs);
  pinger.unref();
  async function start() { await new Promise((resolve, reject) => { server.once("error", reject); server.listen(config.port, config.host, resolve); }); const address = server.address(); console.log(`[linkwin] HTTP + WSS listening on ${config.host}:${typeof address === "object" ? address.port : config.port}`); if (!config.deviceToken) console.warn("[linkwin] WARNING: DEVICE_TOKEN is empty; WS upgrades will be rejected."); return address; }
  async function close() { shuttingDown = true; clearInterval(sweep); clearInterval(pinger); clearInterval(dashboardPulse); for (const res of dashboardClients) { try { res.end(); } catch {} } dashboardClients.clear(); for (const ws of wss.clients) { send(ws, {type:"bye", reason:"server_restart"}); ws.close(1001, "server shutdown"); } if (server.listening) await new Promise(resolve => server.close(resolve)); }
  return {server, wss, start, close, metrics, clients, rooms, config};
}
const isMain = process.argv[1] && new URL(`file://${process.argv[1].replaceAll("\\","/")}`).href === import.meta.url;
process.on("unhandledRejection", reason => console.error("[linkwin] unhandledRejection:", reason));
process.on("uncaughtException", error => { console.error("[linkwin] uncaughtException:", error); process.exit(1); }); // Render restarts the service
if (isMain) { const relay = createRelayServer(); relay.start().catch(error => { console.error("[linkwin] startup failed:", error); process.exitCode = 1; }); const shutdown = signal => { console.log(`[linkwin] ${signal}: closing connections`); relay.close().finally(() => process.exit(0)); }; process.once("SIGTERM", () => shutdown("SIGTERM")); process.once("SIGINT", () => shutdown("SIGINT")); }
