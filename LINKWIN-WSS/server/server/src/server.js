import http from "node:http";
import crypto from "node:crypto";
import { URL } from "node:url";
import { WebSocketServer, WebSocket } from "ws";

// LINKWIN relay v3 - floor control and audio forwarding for half-duplex PTT radios.
//
// Design rules (each one fixes a real failure mode seen on the radios):
//  1. A PTT "stop" is ALWAYS honoured, immediately, even when the radio is over its control budget.
//     Rate limiting a stop is what leaves a room "stuck talking".
//  2. Floor replies echo the radio's optional request id, so a radio can ignore a stale "granted"/
//     "released" that belongs to an earlier press (fast press/release/press races).
//  3. Audio latency is bounded end to end. A radio with a poor uplink delivers audio in TCP bursts
//     after every stall; forwarding those bursts verbatim makes listeners hear speech seconds after
//     the talker released PTT. The relay paces bursts at real time and keeps only the newest maxUplinkBacklogMs,
//     and never queues more than maxBufferedAudioBytes towards a slow listener.
//  4. The floor watchdog runs on its own fast timer, so a dead talker frees the room in about
//     floorIdleMs (not floorIdleMs + a 5 s sweep).
//  5. Every transmission ends with a one-line summary (frames, drops, worst backlog) so a bad link
//     can be identified from the Render log instead of guessed.

export const PROTOCOL = Object.freeze({
  name: "LINKWIN/1", magic: "LWA1", headerBytes: 12, sampleRate: 8000,
  frameSamples: 160, sampleBytes: 2, frameDurationMs: 20,
  get frameBytes() { return this.headerBytes + this.frameSamples * this.sampleBytes; }
});

export const DEFAULTS = Object.freeze({
  port: Number(process.env.PORT || 10000), host: "0.0.0.0",
  deviceToken: process.env.DEVICE_TOKEN || "",
  heartbeatTimeoutMs: 45000, staleSweepMs: 5000, maxClients: 32, maxControlBytes: 1024,
  maxControlMessagesPerWindow: 60, controlWindowMs: 10000,   // soft limit; "stop" is exempt
  hardControlMultiplier: 3,                                   // only a flood this many times over the limit disconnects
  maxAudioFramesPerWindow: 75, audioWindowMs: 1000, maxAudioBurst: 100,
  maxBufferedAudioBytes: PROTOCOL.frameBytes * 8,             // <= ~160 ms queued towards any one listener
  maxUplinkBacklogMs: 200,                                    // newest audio kept from a delayed burst
  forwardLeadMs: 60,                                          // forward at once while listeners are < this ahead of real time
  pingIntervalMs: 15000,
  registerTimeoutMs: 10000,
  floorIdleMs: 3000,                                          // talker that sends no audio this long loses the floor
  maxTalkMs: 120000,
  floorTickMs: 0,                                             // 0 = derived: min(250, floorIdleMs / 4)
  maxViolationsPerWindow: 100, violationWindowMs: 10000
});

const safeEqual = (a, b) => {
  const x = Buffer.from(String(a)), y = Buffer.from(String(b));
  return x.length === y.length && crypto.timingSafeEqual(x, y);
};
const validIdentity = (v) => typeof v === "string" && /^[A-Za-z0-9_-]{1,32}$/.test(v);
const validRequestId = (v) => Number.isInteger(v) && v >= 0 && v <= 0xffffffff;
const json = (res, status, body) => {
  res.writeHead(status, { "content-type": "application/json; charset=utf-8", "cache-control": "no-store", "x-content-type-options": "nosniff" });
  res.end(JSON.stringify(body));
};

export function validateFrame(packet) {
  if (!Buffer.isBuffer(packet) || packet.length !== PROTOCOL.frameBytes) return "invalid_frame_size";
  if (packet.toString("ascii", 0, 4) !== PROTOCOL.magic) return "invalid_frame_magic";
  if (packet.readUInt16LE(8) !== PROTOCOL.frameSamples) return "invalid_frame_sample_count";
  if (packet.readUInt16LE(10) !== PROTOCOL.sampleRate) return "invalid_frame_sample_rate";
  return null;
}
const seqDelta = (previous, current) => (current - previous) >>> 0;
const sequenceAdvanced = (previous, current) => previous === null || (seqDelta(previous, current) > 0 && seqDelta(previous, current) < 0x80000000);

export function createRelayServer(options = {}) {
  const config = { ...DEFAULTS, ...options };
  const floorTickMs = config.floorTickMs > 0 ? config.floorTickMs : Math.max(10, Math.min(250, Math.floor(config.floorIdleMs / 4)));
  const clients = new Map();   // ws -> client state
  const rooms = new Map();     // room -> active talk (only rooms with a talker)
  let shuttingDown = false, nextTalkId = 1;
  const counters = {
    replacedConnections: 0, floorTimeouts: 0, droppedUnauthorizedAudio: 0, softViolations: 0, deadSocketsTerminated: 0,
    talks: 0, staleFramesDropped: 0, listenerFramesDropped: 0, rateLimitedPtt: 0
  };
  const metrics = () => {
    const registered = [...clients.values()].filter(c => c.registered);
    return {
      connectedDevices: registered.length,
      activeRooms: new Set(registered.map(c => c.room)).size,
      activeTalkers: rooms.size,
      ...counters
    };
  };

  const server = http.createServer((req, res) => {
    const u = new URL(req.url || "/", `http://${req.headers.host || "localhost"}`);
    if (req.method === "GET" && (u.pathname === "/" || u.pathname === "/health")) {
      return json(res, 200, { ok: true, service: "linkwin-wss-relay", uptimeSeconds: Math.floor(process.uptime()), ...metrics(), timestamp: new Date().toISOString() });
    }
    if (req.method === "GET" && u.pathname === "/metrics") return json(res, 200, metrics());
    return json(res, 404, { ok: false, error: "not_found" });
  });
  // Render's proxy keeps connections idle longer than Node's 5 s default; avoids sporadic 502s.
  server.keepAliveTimeout = 65000; server.headersTimeout = 66000;

  const wss = new WebSocketServer({ noServer: true, maxPayload: Math.max(config.maxControlBytes, PROTOCOL.frameBytes), perMessageDeflate: false });

  const send = (ws, message) => {
    if (ws.readyState !== WebSocket.OPEN) return false;
    try { ws.send(JSON.stringify(message)); return true; } catch { return false; }
  };
  const notify = (room, message, exclude) => {
    for (const [peer, state] of clients) if (peer !== exclude && state.registered && state.room === room) send(peer, message);
  };
  const withId = (message, id) => (id === undefined ? message : { ...message, id });

  // ---------------------------------------------------------------- audio forwarding
  const forward = (talk, packet) => {
    for (const [peer, listener] of clients) {
      if (peer === talk.ws || !listener.registered || listener.room !== talk.room || peer.readyState !== WebSocket.OPEN) continue;
      // A listener whose link cannot keep up gets fresh audio with gaps, never an ever-growing delay.
      if (peer.bufferedAmount + packet.length > config.maxBufferedAudioBytes) { listener.droppedAudio++; counters.listenerFramesDropped++; continue; }
      try { peer.send(packet, { binary: true }); } catch { listener.droppedAudio++; counters.listenerFramesDropped++; }
    }
  };

  // Uplink latency guard. Each talk has a small paced queue in front of the listeners: a frame is
  // forwarded immediately as long as the listeners are less than forwardLeadMs ahead of real time, so a
  // healthy link adds no delay. When a talker's uplink stalls and then delivers a burst, the burst is
  // released at real-time pace and anything older than maxUplinkBacklogMs is discarded (oldest first),
  // so listeners hear what is being said now, never what was said seconds ago.
  const pumpTalk = (talk) => {
    talk.timer = null;
    if (rooms.get(talk.room) !== talk) { talk.queue.length = 0; return; }
    const now = Date.now();
    if (talk.playhead < now) talk.playhead = now;
    while (talk.queue.length && talk.playhead - now < config.forwardLeadMs) {
      forward(talk, talk.queue.shift()); talk.forwarded++;
      talk.playhead += PROTOCOL.frameDurationMs;
    }
    talk.maxBacklogMs = Math.max(talk.maxBacklogMs, talk.playhead - now + talk.queue.length * PROTOCOL.frameDurationMs);
    if (talk.queue.length) talk.timer = setTimeout(pumpTalk, Math.max(1, talk.playhead - config.forwardLeadMs - now + 1), talk);
  };
  const enqueueAudio = (talk, packet) => {
    talk.queue.push(packet);
    const maxQueued = Math.max(1, Math.floor(config.maxUplinkBacklogMs / PROTOCOL.frameDurationMs));
    while (talk.queue.length > maxQueued) { talk.queue.shift(); talk.staleDropped++; counters.staleFramesDropped++; }
    if (!talk.timer) pumpTalk(talk);
  };
  const endTalk = (talk) => {
    if (talk.timer) { clearTimeout(talk.timer); talk.timer = null; }
    talk.discarded = talk.queue.length; talk.queue.length = 0;   // backlog is stale once the talker let go
  };

  // ---------------------------------------------------------------- floor control
  const grant = (ws, state, id, at) => {
    const talk = {
      id: nextTalkId++, ws, room: state.room, deviceId: state.deviceId, reqId: id,
      grantedAt: at, lastAudioAt: 0, lastSequence: null, playhead: 0, queue: [], timer: null, discarded: 0,
      frames: 0, forwarded: 0, staleDropped: 0, seqGaps: 0, maxBacklogMs: 0
    };
    rooms.set(state.room, talk); state.talk = talk; counters.talks++;
    console.log(`[floor] granted ${state.deviceId} room=${state.room} talk=${talk.id}`);
    send(ws, withId({ type: "floor", state: "granted", talkId: talk.id }, id));
    notify(state.room, { type: "talking", deviceId: state.deviceId, talkId: talk.id }, ws);
  };

  const release = (ws, reason = "released") => {
    const state = clients.get(ws), talk = state?.talk;
    if (!talk) return false;
    endTalk(talk);
    state.talk = null;
    if (rooms.get(talk.room) === talk) rooms.delete(talk.room);
    const at = Date.now();
    console.log(`[floor] released ${talk.deviceId} room=${talk.room} talk=${talk.id} reason=${reason} ` +
      `dur=${at - talk.grantedAt}ms frames=${talk.frames} fwd=${talk.forwarded} stale=${talk.staleDropped} ` +
      `discarded=${talk.discarded} gaps=${talk.seqGaps} maxBacklog=${talk.maxBacklogMs}ms sinceLastAudio=${talk.lastAudioAt ? at - talk.lastAudioAt : -1}ms`);
    notify(talk.room, { type: "floor", state: "free", deviceId: talk.deviceId, reason, talkId: talk.id }, ws);
    send(ws, withId({ type: "floor", state: "released", reason, talkId: talk.id }, talk.reqId));
    return true;
  };

  const fail = (ws, code, reason = code) => {
    console.log(`[fail] ${clients.get(ws)?.deviceId || "unregistered"} code=${code}`);
    send(ws, { type: "error", code });
    ws.close(1008, reason);
  };

  const remove = (ws, reason = "disconnected") => {
    const state = clients.get(ws);
    if (!state) return;
    release(ws, reason);
    if (state.registered) notify(state.room, { type: "presence", state: "left", deviceId: state.deviceId }, ws);
    state.registered = false; state.closed = true;
    clients.delete(ws);
  };

  // Non-fatal protocol problem: drop the item, tell the radio (at most once per second), and only
  // disconnect it when it keeps misbehaving. A single late audio frame must never cost a connection.
  const violation = (ws, state, code, { notifyPeer = true } = {}) => {
    const at = Date.now(); counters.softViolations++;
    if (at - state.violationWindowStart >= config.violationWindowMs) { state.violationWindowStart = at; state.violations = 0; }
    if (++state.violations > config.maxViolationsPerWindow) return fail(ws, "too_many_violations");
    if (notifyPeer && at - state.lastViolationNoticeAt >= 1000) { state.lastViolationNoticeAt = at; send(ws, { type: "error", code, fatal: false }); }
  };

  // ---------------------------------------------------------------- connections
  server.on("upgrade", (req, socket, head) => {
    const u = new URL(req.url || "/", `http://${req.headers.host || "localhost"}`);
    const auth = req.headers.authorization || "", token = auth.startsWith("Bearer ") ? auth.slice(7) : "";
    if (shuttingDown || u.pathname !== "/ws") { socket.write("HTTP/1.1 404 Not Found\r\nConnection: close\r\n\r\n"); return socket.destroy(); }
    if (!config.deviceToken || !safeEqual(token, config.deviceToken)) { socket.write("HTTP/1.1 401 Unauthorized\r\nConnection: close\r\n\r\n"); return socket.destroy(); }
    if (clients.size >= config.maxClients) { socket.write("HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\n\r\n"); return socket.destroy(); }
    wss.handleUpgrade(req, socket, head, ws => wss.emit("connection", ws));
  });

  const handleAudio = (ws, state, data, at) => {
    const talk = state.talk;
    // Frames from a radio that just released PTT (or was replaced) are normal races: drop silently.
    if (!state.registered || !talk) { counters.droppedUnauthorizedAudio++; return violation(ws, state, "audio_not_permitted", { notifyPeer: false }); }
    const elapsed = Math.max(0, at - state.audioRefillAt);
    state.audioTokens = Math.min(config.maxAudioBurst, state.audioTokens + elapsed * config.maxAudioFramesPerWindow / config.audioWindowMs);
    state.audioRefillAt = at;
    if (state.audioTokens < 1) return violation(ws, state, "audio_rate_limited");
    state.audioTokens -= 1;
    const packet = Buffer.isBuffer(data) ? data : Buffer.from(data);
    const invalid = validateFrame(packet);
    if (invalid) return violation(ws, state, invalid);
    const sequence = packet.readUInt32LE(4);
    if (!sequenceAdvanced(talk.lastSequence, sequence)) return violation(ws, state, "invalid_sequence");
    if (talk.lastSequence !== null) talk.seqGaps += seqDelta(talk.lastSequence, sequence) - 1;
    talk.lastSequence = sequence; talk.lastAudioAt = at; talk.frames++;
    enqueueAudio(talk, packet);
  };

  const handlePtt = (ws, state, message, at, overBudget) => {
    if (!state.registered || !["start", "stop"].includes(message.state)) return fail(ws, "invalid_ptt");
    const id = validRequestId(message.id) ? message.id : undefined;
    if (message.state === "stop") {
      // Always honoured, never rate limited.
      if (!release(ws, "released")) send(ws, withId({ type: "floor", state: "released", reason: "not_holder" }, id));
      return;
    }
    if (overBudget) { counters.rateLimitedPtt++; return send(ws, withId({ type: "floor", state: "busy", reason: "rate_limited" }, id)); }
    const holder = rooms.get(state.room);
    if (holder && holder.ws !== ws) return send(ws, withId({ type: "floor", state: "busy", deviceId: holder.deviceId }, id));
    if (holder) {   // repeated start from the current talker (request retry): keep the talk, adopt the new id
      holder.reqId = id;
      return send(ws, withId({ type: "floor", state: "granted", talkId: holder.id }, id));
    }
    grant(ws, state, id, at);
  };

  wss.on("connection", ws => {
    const now = Date.now();
    const state = {
      deviceId: "", room: "", registered: false, talk: null, closed: false, isAlive: true, connectedAt: now, lastSeen: now,
      controlWindowStart: now, controlCount: 0, audioTokens: config.maxAudioBurst, audioRefillAt: now, droppedAudio: 0,
      violations: 0, violationWindowStart: now, lastViolationNoticeAt: 0
    };
    clients.set(ws, state);
    send(ws, { type: "hello", protocol: PROTOCOL.name, audio: "PCM16LE", sampleRate: PROTOCOL.sampleRate, frameSamples: PROTOCOL.frameSamples, frameBytes: PROTOCOL.frameBytes });

    ws.on("message", (data, isBinary) => {
      if (state.closed) return;
      const at = Date.now(); state.lastSeen = at;
      if (isBinary) return handleAudio(ws, state, data, at);

      if (Buffer.byteLength(data) > config.maxControlBytes) return fail(ws, "control_message_too_large");
      if (at - state.controlWindowStart >= config.controlWindowMs) { state.controlWindowStart = at; state.controlCount = 0; }
      const count = ++state.controlCount;
      if (count > config.maxControlMessagesPerWindow * config.hardControlMultiplier) return fail(ws, "control_rate_limited");
      const overBudget = count > config.maxControlMessagesPerWindow;

      let message;
      try { message = JSON.parse(data.toString()); } catch { return fail(ws, "invalid_json"); }
      if (!message || typeof message.type !== "string") return fail(ws, "invalid_message");

      if (message.type === "ptt") return handlePtt(ws, state, message, at, overBudget);
      if (message.type === "heartbeat") return send(ws, { type: "heartbeat_ack", at });
      if (overBudget) return violation(ws, state, "control_rate_limited");
      if (message.type === "register") {
        if (!validIdentity(message.deviceId) || !validIdentity(message.room)) return fail(ws, "invalid_identity");
        if (state.registered && (state.deviceId !== message.deviceId || state.room !== message.room)) return fail(ws, "registration_immutable");
        // Newest connection wins: a radio that reconnects after a network drop must not be locked out
        // by its own half-open zombie socket.
        for (const [oldWs, other] of [...clients]) {
          if (oldWs === ws || !other.registered || other.deviceId !== message.deviceId || other.room !== message.room) continue;
          counters.replacedConnections++;
          console.log(`[register] replacing deviceId=${message.deviceId} room=${message.room}`);
          remove(oldWs, "replaced");
          send(oldWs, { type: "error", code: "replaced_by_new_connection", fatal: true });
          try { oldWs.close(4000, "replaced"); } catch {}
          setTimeout(() => { try { oldWs.terminate(); } catch {} }, 1000).unref();
        }
        const fresh = !state.registered;
        state.deviceId = message.deviceId; state.room = message.room; state.registered = true;
        send(ws, { type: "registered", deviceId: state.deviceId, room: state.room });
        if (fresh) {
          console.log(`[register] ${state.deviceId} room=${state.room}`);
          notify(state.room, { type: "presence", state: "joined", deviceId: state.deviceId }, ws);
          const talk = rooms.get(state.room);   // late joiner learns who is talking right now
          if (talk) send(ws, { type: "talking", deviceId: talk.deviceId, talkId: talk.id });
        }
        return;
      }
      return fail(ws, "unknown_message");
    });
    ws.on("pong", () => { state.isAlive = true; });
    ws.on("close", () => remove(ws));
    ws.on("error", error => console.error("[ws] client error:", error.message));
  });

  // ---------------------------------------------------------------- timers
  // Floor watchdog: a talker that stopped sending audio (crash, dead link) must not block the room.
  const floorTimer = setInterval(() => {
    const now = Date.now();
    for (const talk of [...rooms.values()]) {
      const quietSince = Math.max(talk.grantedAt, talk.lastAudioAt);
      if (now - quietSince > config.floorIdleMs) { counters.floorTimeouts++; release(talk.ws, "audio_timeout"); }
      else if (now - talk.grantedAt > config.maxTalkMs) { counters.floorTimeouts++; release(talk.ws, "max_talk_time"); }
    }
  }, floorTickMs);
  floorTimer.unref();

  const sweep = setInterval(() => {
    const now = Date.now();
    for (const [ws, state] of [...clients]) {
      if (now - state.lastSeen > config.heartbeatTimeoutMs) { remove(ws, "heartbeat_timeout"); ws.terminate(); continue; }
      if (!state.registered && now - state.connectedAt > config.registerTimeoutMs) {
        remove(ws, "register_timeout");
        try { ws.close(1008, "register timeout"); } catch {}
        setTimeout(() => ws.terminate(), 500).unref();
      }
    }
  }, config.staleSweepMs);
  sweep.unref();

  // Native ping/pong finds half-open TCP connections (radio lost WiFi without a FIN) much sooner than 45 s.
  const pinger = setInterval(() => {
    for (const [ws, state] of [...clients]) {
      if (!state.isAlive) { counters.deadSocketsTerminated++; remove(ws, "ping_timeout"); ws.terminate(); continue; }
      state.isAlive = false;
      try { ws.ping(); } catch {}
    }
  }, config.pingIntervalMs);
  pinger.unref();

  async function start() {
    await new Promise((resolve, reject) => { server.once("error", reject); server.listen(config.port, config.host, resolve); });
    const address = server.address();
    console.log(`[linkwin] HTTP + WSS listening on ${config.host}:${typeof address === "object" ? address.port : config.port}`);
    if (!config.deviceToken) console.warn("[linkwin] WARNING: DEVICE_TOKEN is empty; WS upgrades will be rejected.");
    return address;
  }
  async function close() {
    shuttingDown = true;
    clearInterval(floorTimer); clearInterval(sweep); clearInterval(pinger);
    for (const ws of wss.clients) { send(ws, { type: "bye", reason: "server_restart" }); ws.close(1001, "server shutdown"); }
    if (server.listening) await new Promise(resolve => server.close(resolve));
  }
  return { server, wss, start, close, metrics, clients, rooms, config };
}

const isMain = process.argv[1] && new URL(`file://${process.argv[1].replaceAll("\\", "/")}`).href === import.meta.url;
process.on("unhandledRejection", reason => console.error("[linkwin] unhandledRejection:", reason));
process.on("uncaughtException", error => { console.error("[linkwin] uncaughtException:", error); process.exit(1); }); // Render restarts the service
if (isMain) {
  const relay = createRelayServer();
  relay.start().catch(error => { console.error("[linkwin] startup failed:", error); process.exitCode = 1; });
  const shutdown = signal => { console.log(`[linkwin] ${signal}: closing connections`); relay.close().finally(() => process.exit(0)); };
  process.once("SIGTERM", () => shutdown("SIGTERM"));
  process.once("SIGINT", () => shutdown("SIGINT"));
}
