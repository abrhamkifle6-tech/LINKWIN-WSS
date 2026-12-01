import { WebSocket } from "ws";

// Paste the exact DEVICE_TOKEN from Render between the quotes.
const DEVICE_TOKEN = process.env.DEVICE_TOKEN || "PASTE_RENDER_DEVICE_TOKEN_HERE";
const HOST = process.env.LINKWIN_HOST || "linkwin-wss-1.onrender.com";
const URL = `wss://${HOST}/ws`;
const ROOM = process.env.LINKWIN_ROOM || "default";
const FRAME_COUNT = 100;
const FRAME_INTERVAL_MS = 20;
const FRAME_BYTES = 332;

if (DEVICE_TOKEN.includes("PASTE_")) {
  console.error("Paste your Render DEVICE_TOKEN into DEVICE_TOKEN before running.");
  process.exit(1);
}

function connect(deviceId) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(URL, { headers: { Authorization: `Bearer ${DEVICE_TOKEN}` } });
    const messages = [];
    const received = [];
    ws.on("message", (data, isBinary) => {
      const value = isBinary ? Buffer.from(data) : JSON.parse(data.toString());
      messages.push(value);
      if (isBinary && value.length === FRAME_BYTES) received.push({ frame: value, receivedAt: performance.now() });
    });
    ws.once("open", () => resolve({ ws, deviceId, messages, received }));
    ws.once("error", reject);
    ws.once("unexpected-response", (_, response) => reject(new Error(`${deviceId}: HTTP ${response.statusCode}`)));
  });
}

function waitFor(client, predicate, timeoutMs = 10000) {
  const start = Date.now();
  return new Promise((resolve, reject) => {
    const poll = () => {
      const found = client.messages.find(predicate);
      if (found) return resolve(found);
      if (Date.now() - start >= timeoutMs) return reject(new Error(`${client.deviceId}: timed out waiting for server response`));
      setTimeout(poll, 25);
    };
    poll();
  });
}

function sendJson(client, value) { client.ws.send(JSON.stringify(value)); }
function makeFrame(sequence) {
  const frame = Buffer.alloc(FRAME_BYTES);
  frame.write("LWA1", 0, "ascii");
  frame.writeUInt32LE(sequence >>> 0, 4);
  frame.writeUInt16LE(160, 8);
  frame.writeUInt16LE(8000, 10);
  for (let i = 0; i < 160; i++) frame.writeInt16LE(Math.round(Math.sin(i / 8) * 4000), 12 + i * 2);
  return frame;
}

async function register(client) {
  sendJson(client, { type: "register", deviceId: client.deviceId, room: ROOM });
  await waitFor(client, (m) => m.type === "registered");
  console.log(`${client.deviceId}: registered in room ${ROOM}`);
}

async function acquire(client) {
  sendJson(client, { type: "ptt", state: "start" });
  const response = await waitFor(client, (m) => m.type === "floor" && (m.state === "granted" || m.state === "busy"));
  if (response.state !== "granted") throw new Error(`${client.deviceId}: floor was busy`);
  console.log(`${client.deviceId}: PTT granted`);
}

async function release(client) {
  sendJson(client, { type: "ptt", state: "stop" });
  await waitFor(client, (m) => m.type === "floor" && m.state === "released");
  console.log(`${client.deviceId}: PTT released`);
}

function sequenceOf(frame) { return frame.readUInt32LE(4); }
function percentile(values, p) {
  const sorted = [...values].sort((x, y) => x - y);
  return sorted[Math.min(sorted.length - 1, Math.floor((sorted.length - 1) * p))];
}
function reportStream(label, sender, receiver, sentAt) {
  const delivered = receiver.received.filter((item) => sentAt.has(sequenceOf(item.frame)));
  const sequences = delivered.map((item) => sequenceOf(item.frame));
  const unique = [...new Set(sequences)].sort((x, y) => x - y);
  const latencies = delivered.map((item) => item.receivedAt - sentAt.get(sequenceOf(item.frame)));
  const expected = [...sentAt.keys()];
  const receivedSet = new Set(unique);
  const dropped = expected.filter((sequence) => !receivedSet.has(sequence)).length;
  const duplicateCount = sequences.length - unique.length;
  const deliveryPercent = (delivered.length / expected.length) * 100;
  const jitter = latencies.length > 1 ? latencies.slice(1).map((value, i) => Math.abs(value - latencies[i])).reduce((sum, value) => sum + value, 0) / (latencies.length - 1) : 0;
  if (!latencies.length) throw new Error(`${label}: no frames received`);
  console.log(`${label}: ${delivered.length}/${expected.length} frames (${deliveryPercent.toFixed(1)}%), dropped=${dropped}, duplicates=${duplicateCount}`);
  console.log(`${label}: latency ms min=${Math.min(...latencies).toFixed(1)} avg=${(latencies.reduce((a, b) => a + b, 0) / latencies.length).toFixed(1)} p95=${percentile(latencies, 0.95).toFixed(1)} max=${Math.max(...latencies).toFixed(1)} jitter(avg abs delta)=${jitter.toFixed(1)}`);
}

async function stream(sender, receiver, label) {
  const sentAt = new Map();
  const start = performance.now();
  for (let i = 0; i < FRAME_COUNT; i++) {
    const target = start + i * FRAME_INTERVAL_MS;
    while (performance.now() < target) await new Promise((resolve) => setTimeout(resolve, 1));
    sentAt.set(i, performance.now());
    sender.ws.send(makeFrame(i));
  }
  const deadline = Date.now() + 10000;
  while (receiver.received.filter((item) => sentAt.has(sequenceOf(item.frame))).length < FRAME_COUNT && Date.now() < deadline) await new Promise((resolve) => setTimeout(resolve, 25));
  reportStream(label, sender, receiver, sentAt);
}
let a, b;
try {
  console.log(`Connecting to ${URL}`);
  [a, b] = await Promise.all([connect("pc-radio-a"), connect("pc-radio-b")]);
  await Promise.all([register(a), register(b)]);

  await acquire(a);
  await stream(a, b, "A -> B");
  if (a.received.length !== 0) throw new Error("sender received its own audio");
  console.log("Sender exclusion: PASS");
  await release(a);

  await acquire(b);
  await stream(b, a, "B -> A");
  await release(b);
  console.log("LIVE WSS TEST: PASS");
} catch (error) {
  console.error(`LIVE WSS TEST: FAIL - ${error.message}`);
  process.exitCode = 1;
} finally {
  for (const client of [a, b]) if (client?.ws.readyState === WebSocket.OPEN) client.ws.close();
}





