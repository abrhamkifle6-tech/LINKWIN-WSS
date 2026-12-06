import test from "node:test";
import assert from "node:assert/strict";
import { WebSocket } from "ws";
import { createRelayServer } from "../src/server.js";

const token = "test-secret";
const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
function open(url) { return new Promise((resolve, reject) => { const ws = new WebSocket(url, {headers:{Authorization:`Bearer ${token}`}}); const messages=[]; ws.on("message", d => messages.push(JSON.parse(d.toString()))); ws.once("open", () => resolve({ws,messages})); ws.once("error", reject); }); }
async function waitFor(c, predicate, timeout=1500) { const until=Date.now()+timeout; while(Date.now()<until){const m=c.messages.find(predicate); if(m)return m; await sleep(5);} throw new Error("message timeout"); }
function send(c, message) { c.ws.send(JSON.stringify(message)); }
function register(c, id, room) { send(c,{type:"register",deviceId:id,room}); }

 test("correlated floor replies, unconditional stop ack, and heartbeat resync", async () => {
  const relay=createRelayServer({port:0,host:"127.0.0.1",deviceToken:token,staleSweepMs:20,heartbeatTimeoutMs:60000});
  const address=await relay.start(); const url=`ws://127.0.0.1:${address.port}/ws`;
  const a=await open(url), b=await open(url); register(a,"resync-a","resync"); register(b,"resync-b","resync");
  await waitFor(a,m=>m.type==="registered"); await waitFor(b,m=>m.type==="registered");
  send(a,{type:"ptt",state:"start",id:41}); assert.equal((await waitFor(a,m=>m.state==="granted")).id,41);
  send(b,{type:"ptt",state:"start",id:42}); const busy=await waitFor(b,m=>m.state==="busy"); assert.equal(busy.id,42); assert.equal(busy.deviceId,"resync-a");
  send(b,{type:"heartbeat"}); const bAck=await waitFor(b,m=>m.type==="heartbeat_ack"); assert.equal(bAck.holder,"resync-a"); assert.equal(bAck.youHaveFloor,false);
  send(a,{type:"heartbeat"}); const aAck=await waitFor(a,m=>m.type==="heartbeat_ack"); assert.equal(aAck.holder,"resync-a"); assert.equal(aAck.youHaveFloor,true);
  send(b,{type:"ptt",state:"stop",id:99}); assert.equal((await waitFor(b,m=>m.state==="released")).id,99);
  send(a,{type:"ptt",state:"stop",id:43}); await waitFor(a,m=>m.state==="released");
  assert.equal(relay.metrics().activeTalkers,0); a.ws.close(); b.ws.close(); await relay.close();
 });

class FirmwareModel {
  constructor(ws, id, send) { this.ws=ws; this.id=id; this.send=send; this.next=0; this.startId=0; this.stopId=0; this.floorRequested=false; this.floorGranted=false; this.floorDenied=false; this.txActive=false; this.stopPending=false; this.want=false; }
  press() { this.want=true; this.floorDenied=false; this.startId=++this.next; this.floorRequested=true; this.send(this.ws,{type:"ptt",state:"start",id:this.startId}); }
  release() { this.want=false; this.floorRequested=false; this.floorGranted=false; this.floorDenied=false; this.txActive=false; this.startId=0; this.stopId=++this.next; this.stopPending=true; this.send(this.ws,{type:"ptt",state:"stop",id:this.stopId}); }
  on(m) { if(m.type!=="floor")return; if(m.state==="granted" && m.id===this.startId && this.want){this.floorRequested=false;this.floorGranted=true;this.txActive=true;} else if(m.state==="busy" && m.id===this.startId){this.floorRequested=false;this.floorDenied=true;this.txActive=false;} else if(m.state==="released" && m.id===this.stopId){this.stopPending=false;this.floorRequested=false;this.floorGranted=false;this.floorDenied=false;this.txActive=false;} else if(m.state==="free"){this.floorGranted=false;this.txActive=false;} }
}

test("ordered-latency PTT fuzz regression leaves both models idle", async () => {
  const relay=createRelayServer({port:0,host:"127.0.0.1",deviceToken:token,staleSweepMs:20,heartbeatTimeoutMs:60000}); const address=await relay.start(); const url=`ws://127.0.0.1:${address.port}/ws`;
  const a=await open(url), b=await open(url); const queue=(ws,msg,delay)=>setTimeout(()=>ws.send(JSON.stringify(msg)),delay); const models=[new FirmwareModel(a.ws,"fuzz-a",queue),new FirmwareModel(b.ws,"fuzz-b",queue)];
  register(a,"fuzz-a","fuzz"); register(b,"fuzz-b","fuzz"); await waitFor(a,m=>m.type==="registered"); await waitFor(b,m=>m.type==="registered");
  for(const c of [a,b]) c.ws.on("message",d=>{const m=JSON.parse(d.toString()); const model=models.find(x=>x.ws===c.ws); setTimeout(()=>model.on(m),150+((m.id||0)*37)%300);});
  models[0].press(); await sleep(500); models[1].press(); await sleep(180); models[1].release(); await sleep(400); models[0].release();
  await sleep(10000); assert.equal(relay.metrics().activeTalkers,0); for(const model of models) assert.deepEqual({floorRequested:model.floorRequested,floorGranted:model.floorGranted,floorDenied:model.floorDenied,txActive:model.txActive,stopPending:model.stopPending},{floorRequested:false,floorGranted:false,floorDenied:false,txActive:false,stopPending:false});
  a.ws.close(); b.ws.close(); await relay.close();
});