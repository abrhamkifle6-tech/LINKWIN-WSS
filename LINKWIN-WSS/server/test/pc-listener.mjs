import { WebSocket } from "ws";
import { spawn } from "node:child_process";

const token = process.env.DEVICE_TOKEN;
const host = process.env.LINKWIN_HOST || "10.135.238.22";
const room = process.env.LINKWIN_ROOM || "default";
const protocol = process.env.LINKWIN_TLS === "1" ? "wss" : "ws";
const port = process.env.LINKWIN_PORT || "10000";
const deviceId = process.env.LINKWIN_DEVICE_ID || "pc-listener";
if (!token || token.includes("PASTE_")) throw new Error("Set DEVICE_TOKEN first.");

const pythonCode = `import sys, sounddevice as sd, numpy as np
s=sd.OutputStream(samplerate=8000,channels=1,dtype='int16',blocksize=160)
s.start()
while True:
 d=sys.stdin.buffer.read(320)
 if len(d)!=320: break
 s.write(np.frombuffer(d,dtype=np.int16).reshape(-1,1))
`;
const audio = spawn("C:\\Python314\\python.exe", ["-u", "-c", pythonCode], { stdio: ["pipe", "inherit", "inherit"] });
audio.on("error", (e) => console.error("Audio output error:", e.message));

const ws = new WebSocket(`${protocol}://${host}:${port}/ws`, { headers: { Authorization: `Bearer ${token}` } });
let heartbeat;
let receivedFrames = 0;
ws.on("open", () => {
  console.log(`Connected as ${deviceId} in room ${room}`);
  ws.send(JSON.stringify({ type: "register", deviceId, room }));
  heartbeat = setInterval(() => ws.send(JSON.stringify({ type: "heartbeat" })), 10000);
});
ws.on("message", (data, isBinary) => {
  if (isBinary) {
    const frame = Buffer.from(data);
    if (frame.length === 332 && frame.toString("ascii", 0, 4) === "LWA1") { receivedFrames++; audio.stdin.write(frame.subarray(12)); if (receivedFrames % 50 === 0) console.log(`Received audio frames: ${receivedFrames}`); }
    return;
  }
  console.log("SERVER:", data.toString());
});
ws.on("unexpected-response", (_, res) => console.error(`HTTP ${res.statusCode}`));
ws.on("error", (e) => console.error("WebSocket error:", e.message));
ws.on("close", () => { clearInterval(heartbeat); audio.stdin.end(); console.log("Disconnected"); });
process.on("SIGINT", () => { ws.close(); audio.kill(); });
