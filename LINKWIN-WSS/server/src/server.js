import http from "node:http";
import crypto from "node:crypto";
import { URL } from "node:url";
import { WebSocketServer, WebSocket } from "ws";

// LINKWIN bridge relay: authentication, room membership and packet forwarding only.
// Floor ownership and PTT arbitration are intentionally local to the radios.
export const PROTOCOL = Object.freeze({
  name: "LINKWIN/1", magic: "LWA1", headerBytes: 12, sampleRate: 8000,
  frameSamples: 160, sampleBytes: 2, frameDurationMs: 20,
  get frameBytes() { return this.headerBytes + this.frameSamples * this.sampleBytes; }
});
export const DEFAULTS = Object.freeze({
  port: Number(process.env.PORT || 10000), host: "0.0.0.0",
  deviceToken: process.env.DEVICE_TOKEN || "", heartbeatTimeoutMs: 45000,
  staleSweepMs: 5000, maxClients: 32, maxControlBytes: 1024,
  maxControlMessagesPerWindow: 60, controlWindowMs: 10000,
  maxAudioFramesPerWindow: 100, audioWindowMs: 1000, maxAudioBurst: 120,
  maxBufferedAudioBytes: PROTOCOL.frameBytes * 50,
  pingIntervalMs: 15000, registerTimeoutMs: 10000,
  maxViolationsPerWindow: 100, violationWindowMs: 10000
});
const safeEqual = (a, b) => { const x = Buffer.from(String(a)), y = Buffer.from(String(b)); return x.length === y.length && crypto.timingSafeEqual(x, y); };
const validIdentity = v => typeof v === "string" && /^[A-Za-z0-9_-]{1,32}$/.test(v);
const json = (res, status, body) => { res.writeHead(status, {"content-type":"application/json; charset=utf-8", "cache-control":"no-store", "x-content-type-options":"nosniff"}); res.end(JSON.stringify(body)); };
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
  const counters = {replacedConnections:0, forwardedFrames:0, droppedAudio:0, softViolations:0, deadSocketsTerminated:0};
  const metrics = () => ({
    connectedDevices: [...clients.values()].filter(c => c.registered).length,
    activeRooms: new Set([...clients.values()].filter(c => c.registered).map(c => c.room)).size,
    activeTalkers: [...clients.values()].filter(c => c.registered && c.talking).length,
    ...counters
  });
  const stateSnapshot = () => ({
    ok:true, service:"linkwin-bridge-relay", uptimeSeconds:Math.floor(process.uptime()),
    devices:[...clients.values()].filter(c => c.registered).map(c => ({deviceId:c.deviceId, room:c.room, talking:c.talking, connectedSeconds:Math.floor((Date.now()-c.connectedAt)/1000)})),
    rooms:[...rooms.entries()].map(([room, members]) => ({room, devices:[...members].map(ws => clients.get(ws)?.deviceId).filter(Boolean)})),
    ...metrics(), timestamp:new Date().toISOString()
  });
  const server = http.createServer((req, res) => {
    const u = new URL(req.url || "/", `http://${req.headers.host || "localhost"}`);
    if (req.method === "GET" && (u.pathname === "/" || u.pathname === "/health")) return json(res, 200, {ok:true, service:"linkwin-bridge-relay", uptimeSeconds:Math.floor(process.uptime()), ...metrics(), timestamp:new Date().toISOString()});
    if (req.method === "GET" && u.pathname === "/state") return json(res, 200, stateSnapshot());
    if (req.method === "GET" && u.pathname === "/metrics") return json(res, 200, metrics());
    return json(res, 404, {ok:false, error:"not_found"});
  });
  server.keepAliveTimeout = 65000; server.headersTimeout = 66000;
  const wss = new WebSocketServer({noServer:true, maxPayload:Math.max(config.maxControlBytes, PROTOCOL.frameBytes), perMessageDeflate:false});
  const send = (ws, message) => { if (ws.readyState !== WebSocket.OPEN) return false; try { ws.send(JSON.stringify(message)); return true; } catch { return false; } };
  const broadcast = (room, message, exclude) => { for (const [peer, state] of clients) if (peer !== exclude && state.registered && state.room === room) send(peer, message); };
  const addRoom = (ws, room) => { if (!rooms.has(room)) rooms.set(room, new Set()); rooms.get(room).add(ws); };
  const removeRoom = (ws, room) => { const members=rooms.get(room); if (!members) return; members.delete(ws); if (!members.size) rooms.delete(room); };
  const fail = (ws, code, reason=code) => { console.log(`[fail] ${clients.get(ws)?.deviceId || "unregistered"} code=${code}`); send(ws,{type:"error",code}); try { ws.close(1008, reason); } catch {} };
  const violation = (ws, state, code, {notifyPeer=true}={}) => {
    const at=Date.now(); counters.softViolations++;
    if (at-state.violationWindowStart >= config.violationWindowMs) { state.violationWindowStart=at; state.violations=0; }
    if (++state.violations > config.maxViolationsPerWindow) return fail(ws,"too_many_violations");
    if (notifyPeer && at-state.lastViolationNoticeAt >= 1000) { state.lastViolationNoticeAt=at; send(ws,{type:"error",code,fatal:false}); }
  };
  const remove = (ws, reason="disconnected") => {
    const state=clients.get(ws); if (!state) return;
    if (state.registered) {
      removeRoom(ws,state.room); state.talking=false;
      broadcast(state.room,{type:"ptt",state:"stop",deviceId:state.deviceId,reason},ws);
      broadcast(state.room,{type:"presence",state:"left",deviceId:state.deviceId},ws);
    }
    state.closed=true; clients.delete(ws);
  };
  server.on("upgrade", (req,socket,head) => {
    const u=new URL(req.url || "/",`http://${req.headers.host || "localhost"}`), auth=req.headers.authorization || "", token=auth.startsWith("Bearer ") ? auth.slice(7) : "";
    if (shuttingDown || u.pathname !== "/ws") { socket.write("HTTP/1.1 404 Not Found\r\nConnection: close\r\n\r\n"); return socket.destroy(); }
    if (!config.deviceToken || !safeEqual(token,config.deviceToken)) { socket.write("HTTP/1.1 401 Unauthorized\r\nConnection: close\r\n\r\n"); return socket.destroy(); }
    if (clients.size >= config.maxClients) { socket.write("HTTP/1.1 503 Service Unavailable\r\nConnection: close\r\n\r\n"); return socket.destroy(); }
    wss.handleUpgrade(req,socket,head,ws=>wss.emit("connection",ws));
  });
  wss.on("connection", ws => {
    const now=Date.now();
    const state={deviceId:"",room:"",registered:false,talking:false,lastSeen:now,controlWindowStart:now,controlCount:0,audioTokens:config.maxAudioBurst,audioRefillAt:now,lastAudioSequence:null,droppedAudio:0,closed:false,isAlive:true,connectedAt:now,violations:0,violationWindowStart:now,lastViolationNoticeAt:0};
    clients.set(ws,state);
    send(ws,{type:"hello",protocol:PROTOCOL.name,audio:"PCM16LE",sampleRate:PROTOCOL.sampleRate,frameSamples:PROTOCOL.frameSamples,frameBytes:PROTOCOL.frameBytes,mode:"bridge"});
    ws.on("message",(data,isBinary) => {
      if (state.closed) return;
      const at=Date.now(); state.lastSeen=at;
      if (isBinary) {
        if (!state.registered) { counters.droppedAudio++; return violation(ws,state,"audio_not_registered",{notifyPeer:false}); }
        const elapsed=Math.max(0,at-state.audioRefillAt); state.audioTokens=Math.min(config.maxAudioBurst,state.audioTokens+elapsed*config.maxAudioFramesPerWindow/config.audioWindowMs); state.audioRefillAt=at;
        if (state.audioTokens < 1) { counters.droppedAudio++; return violation(ws,state,"audio_rate_limited"); }
        state.audioTokens--;
        const packet=Buffer.from(data), invalid=validateFrame(packet); if (invalid) return violation(ws,state,invalid);
        const sequence=packet.readUInt32LE(4); if (!sequenceAdvanced(state.lastAudioSequence,sequence)) return violation(ws,state,"invalid_sequence"); state.lastAudioSequence=sequence;
        for (const peer of rooms.get(state.room) || []) {
          const receiver=clients.get(peer); if (peer===ws || !receiver || peer.readyState!==WebSocket.OPEN) continue;
          if (peer.bufferedAmount+packet.length > config.maxBufferedAudioBytes) { receiver.droppedAudio++; counters.droppedAudio++; continue; }
          try { peer.send(packet,{binary:true}); counters.forwardedFrames++; } catch { receiver.droppedAudio++; counters.droppedAudio++; }
        }
        return;
      }
      if (Buffer.byteLength(data)>config.maxControlBytes) return fail(ws,"control_message_too_large");
      let message; try { message=JSON.parse(data.toString()); } catch { return fail(ws,"invalid_json"); }
      if (!message || typeof message.type!=="string") return fail(ws,"invalid_message");
      if (message.type!=="heartbeat" && message.type!=="ptt") {
        if (at-state.controlWindowStart>=config.controlWindowMs) { state.controlWindowStart=at; state.controlCount=0; }
        if (++state.controlCount>config.maxControlMessagesPerWindow) return fail(ws,"control_rate_limited");
      }
      if (message.type==="register") {
        if (!validIdentity(message.deviceId)||!validIdentity(message.room)) return fail(ws,"invalid_identity");
        if (state.registered && (state.deviceId!==message.deviceId || state.room!==message.room)) return fail(ws,"registration_immutable");
        for (const [oldWs,other] of [...clients]) {
          if (oldWs===ws || !other.registered || other.deviceId!==message.deviceId || other.room!==message.room) continue;
          counters.replacedConnections++; console.log(`[register] replacing deviceId=${message.deviceId} room=${message.room}`);
          remove(oldWs,"replaced"); send(oldWs,{type:"error",code:"replaced_by_new_connection",fatal:true}); try { oldWs.close(4000,"replaced"); } catch {} setTimeout(()=>{try{oldWs.terminate();}catch{}},1000).unref();
        }
        state.deviceId=message.deviceId; state.room=message.room; state.registered=true; addRoom(ws,state.room);
        send(ws,{type:"registered",deviceId:state.deviceId,room:state.room,mode:"bridge"}); broadcast(state.room,{type:"presence",state:"joined",deviceId:state.deviceId},ws); return;
      }
      if (!state.registered) return fail(ws,"not_registered");
      if (message.type==="heartbeat") return send(ws,{type:"heartbeat_ack",at,mode:"bridge"});
      if (message.type==="ptt") {
        if (!["start","stop"].includes(message.state)) return fail(ws,"invalid_ptt");
        state.talking=message.state==="start";
        broadcast(state.room,{type:"ptt",state:message.state,deviceId:state.deviceId,reason:message.reason},ws);
        return;
      }
      return fail(ws,"unknown_message");
    });
    ws.on("pong",()=>{state.isAlive=true;}); ws.on("close",()=>remove(ws)); ws.on("error",error=>console.error("[ws] client error:",error.message));
  });
  const sweep=setInterval(()=>{
    const now=Date.now();
    for (const [ws,state] of [...clients]) {
      if (now-state.lastSeen>config.heartbeatTimeoutMs) { remove(ws,"heartbeat_timeout"); try{ws.terminate();}catch{}; continue; }
      if (!state.registered && now-state.connectedAt>config.registerTimeoutMs) { remove(ws,"register_timeout"); try{ws.close(1008,"register timeout");}catch{}; setTimeout(()=>{try{ws.terminate();}catch{}},500).unref(); }
    }
  },config.staleSweepMs); sweep.unref();
  const pinger=setInterval(()=>{ for (const [ws,state] of [...clients]) { if(!state.isAlive){counters.deadSocketsTerminated++;remove(ws,"ping_timeout");try{ws.terminate();}catch{};continue;} state.isAlive=false;try{ws.ping();}catch{} } },config.pingIntervalMs); pinger.unref();
  async function start(){ await new Promise((resolve,reject)=>{server.once("error",reject);server.listen(config.port,config.host,resolve);}); const address=server.address(); console.log(`[linkwin] bridge listening on ${config.host}:${typeof address==="object"?address.port:config.port}`); if(!config.deviceToken) console.warn("[linkwin] WARNING: DEVICE_TOKEN is empty; WS upgrades will be rejected."); return address; }
  async function close(){ shuttingDown=true;clearInterval(sweep);clearInterval(pinger);for(const ws of wss.clients){send(ws,{type:"bye",reason:"server_restart"});ws.close(1001,"server shutdown");}if(server.listening)await new Promise(resolve=>server.close(resolve)); }
  return {server,wss,start,close,metrics,clients,rooms,config};
}
const isMain=process.argv[1]&&new URL(`file://${process.argv[1].replaceAll("\\","/")}`).href===import.meta.url;
process.on("unhandledRejection",reason=>console.error("[linkwin] unhandledRejection:",reason));
process.on("uncaughtException",error=>{console.error("[linkwin] uncaughtException:",error);process.exit(1);});
if(isMain){const relay=createRelayServer();relay.start().catch(error=>{console.error("[linkwin] startup failed:",error);process.exitCode=1;});const shutdown=signal=>{console.log(`[linkwin] ${signal}: closing connections`);relay.close().finally(()=>process.exit(0));};process.once("SIGTERM",()=>shutdown("SIGTERM"));process.once("SIGINT",()=>shutdown("SIGINT"));}