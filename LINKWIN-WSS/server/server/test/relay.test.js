import test from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import { WebSocket } from "ws";
import { createRelayServer, PROTOCOL } from "../src/server.js";

const token="test-secret";
let relay, base;
test.before(async()=>{relay=createRelayServer({port:0,host:"127.0.0.1",deviceToken:token,staleSweepMs:20,heartbeatTimeoutMs:1000,maxControlMessagesPerWindow:100});const a=await relay.start();base=`http://127.0.0.1:${a.port}`;});
test.after(async()=>relay.close());
function httpGet(path){return new Promise((resolve,reject)=>http.get(base+path,res=>{let b="";res.on("data",x=>b+=x);res.on("end",()=>resolve({status:res.statusCode,body:JSON.parse(b)}));}).on("error",reject));}
function client(auth=token){return new Promise((resolve,reject)=>{const ws=new WebSocket(base.replace("http","ws")+"/ws",{headers:{Authorization:`Bearer ${auth}`}});const messages=[];ws.on("message",(d,b)=>messages.push(b?Buffer.from(d):JSON.parse(d.toString())));ws.once("open",()=>resolve({ws,messages}));ws.once("unexpected-response",(_,res)=>reject(new Error(`HTTP ${res.statusCode}`)));ws.once("error",reject);});}
function waitFor(c,p){return new Promise((resolve,reject)=>{const end=Date.now()+1000;const tick=()=>{const m=c.messages.find(p);if(m)return resolve(m);if(Date.now()>end)return reject(new Error("timeout"));setTimeout(tick,5);};tick();});}
function register(c,id,room="alpha"){c.ws.send(JSON.stringify({type:"register",deviceId:id,room}));}
function frame(sequence=7){const b=Buffer.alloc(PROTOCOL.frameBytes);b.write("LWA1",0,"ascii");b.writeUInt32LE(sequence >>> 0,4);b.writeUInt16LE(160,8);b.writeUInt16LE(8000,10);return b;}
test("health and metrics endpoints",async()=>{assert.equal((await httpGet("/health")).status,200);assert.equal((await httpGet("/metrics")).body.connectedDevices,0);});
test("unauthorized and authorized WebSocket",async()=>{await assert.rejects(client("wrong"));const c=await client();assert.equal((await waitFor(c,m=>m.type==="hello")).frameBytes,PROTOCOL.frameBytes);c.ws.close();});
test("registration validation; a reconnecting radio replaces its own zombie socket",async()=>{
  const a=await client();register(a,"radio-a");assert.equal((await waitFor(a,m=>m.type==="registered")).deviceId,"radio-a");
  const aClosed=new Promise(r=>a.ws.once("close",r));
  const b=await client();register(b,"radio-a");
  assert.equal((await waitFor(b,m=>m.type==="registered")).deviceId,"radio-a");   // newest connection wins, no lock-out
  assert.equal((await waitFor(a,m=>m.type==="error")).code,"replaced_by_new_connection");
  await aClosed;
  assert.equal(relay.metrics().connectedDevices>=1,true);
  const c=await client();c.ws.send(JSON.stringify({type:"register",deviceId:"bad id",room:"alpha"}));assert.equal((await waitFor(c,m=>m.type==="error")).code,"invalid_identity");
  b.ws.close();c.ws.close();
});
test("heartbeat, floor arbitration, release and binary forwarding",async()=>{const a=await client(),b=await client(),other=await client();register(a,"a");register(b,"b");register(other,"c","beta");await waitFor(a,m=>m.type==="registered");await waitFor(b,m=>m.type==="registered");await waitFor(other,m=>m.type==="registered");a.ws.send(JSON.stringify({type:"heartbeat"}));assert.equal((await waitFor(a,m=>m.type==="heartbeat_ack")).type,"heartbeat_ack");a.ws.send(JSON.stringify({type:"ptt",state:"start"}));assert.equal((await waitFor(a,m=>m.state==="granted")).state,"granted");b.ws.send(JSON.stringify({type:"ptt",state:"start"}));assert.equal((await waitFor(b,m=>m.state==="busy")).state,"busy");a.ws.send(frame());assert.equal((await waitFor(b,m=>Buffer.isBuffer(m))).length,PROTOCOL.frameBytes);assert.equal(a.messages.some(m=>Buffer.isBuffer(m)),false);assert.equal(other.messages.some(m=>Buffer.isBuffer(m)),false);a.ws.send(JSON.stringify({type:"ptt",state:"stop"}));await waitFor(a,m=>m.state==="released");b.ws.send(JSON.stringify({type:"ptt",state:"start"}));assert.equal((await waitFor(b,m=>m.state==="granted")).state,"granted");a.ws.close();b.ws.close();other.ws.close();});
test("ptt stop broadcasts free to peers",async()=>{
  const a=await client(),b=await client();register(a,"stop-a","stop-room");register(b,"stop-b","stop-room");
  await waitFor(a,m=>m.type==="registered");await waitFor(b,m=>m.type==="registered");
  a.ws.send(JSON.stringify({type:"ptt",state:"start"}));await waitFor(a,m=>m.type==="floor"&&m.state==="granted");
  a.ws.send(JSON.stringify({type:"ptt",state:"stop"}));
  const free=await waitFor(b,m=>m.type==="floor"&&m.state==="free"&&m.deviceId==="stop-a");
  assert.equal(free.reason,"released");
  assert.equal((await waitFor(a,m=>m.type==="floor"&&m.state==="released")).reason,"released");
  a.ws.close();b.ws.close();
});

test("duplicate device replacement releases its floor",async()=>{
  const old=await client(),peer=await client();register(old,"duplicate-radio","replace-room");register(peer,"replace-peer","replace-room");
  await waitFor(old,m=>m.type==="registered");await waitFor(peer,m=>m.type==="registered");
  old.ws.send(JSON.stringify({type:"ptt",state:"start"}));await waitFor(old,m=>m.type==="floor"&&m.state==="granted");
  const replacement=await client();register(replacement,"duplicate-radio","replace-room");
  await waitFor(replacement,m=>m.type==="registered");
  const free=await waitFor(peer,m=>m.type==="floor"&&m.state==="free"&&m.deviceId==="duplicate-radio");
  assert.equal(free.reason,"replaced");
  assert.equal((await waitFor(old,m=>m.type==="error"&&m.code==="replaced_by_new_connection")).fatal,true);
  assert.equal(relay.metrics().activeTalkers,0);
  old.ws.close();peer.ws.close();replacement.ws.close();
});
test("malformed JSON/frame and room isolation",async()=>{const a=await client();a.ws.send("{");assert.equal((await waitFor(a,m=>m.type==="error")).code,"invalid_json");const b=await client();register(b,"d","x");await waitFor(b,m=>m.type==="registered");b.ws.send(JSON.stringify({type:"ptt",state:"start"}));await waitFor(b,m=>m.state==="granted");const bad=frame();bad.writeUInt16LE(159,8);b.ws.send(bad);assert.equal((await waitFor(b,m=>m.type==="error")).code,"invalid_frame_sample_count");a.ws.close();b.ws.close();});
test("heartbeat timeout and floor cleanup",async()=>{const a=await client();register(a,"timeout");await waitFor(a,m=>m.type==="registered");a.ws.send(JSON.stringify({type:"ptt",state:"start"}));await waitFor(a,m=>m.state==="granted");await new Promise(r=>setTimeout(r,1200));assert.equal(relay.metrics().activeTalkers,0);});

test("sustained 30-second audio, validation, receiver isolation and sequence handling",async()=>{
 const sender=await client(), receiver=await client(), secondReceiver=await client(), otherRoom=await client();
 register(sender,"long-sender","long");register(receiver,"long-receiver","long");register(secondReceiver,"long-receiver-2","long");register(otherRoom,"other-room","other");
 for(const c of [sender,receiver,secondReceiver,otherRoom]) await waitFor(c,m=>m.type==="registered");
 sender.ws.send(JSON.stringify({type:"ptt",state:"start"}));await waitFor(sender,m=>m.state==="granted");
 const bad=await client();register(bad,"invalid-header","invalid");await waitFor(bad,m=>m.type==="registered");bad.ws.send(JSON.stringify({type:"ptt",state:"start"}));await waitFor(bad,m=>m.state==="granted");const malformed=frame(0);malformed.write("BAD!",0,"ascii");bad.ws.send(malformed);
 assert.equal((await waitFor(bad,m=>m.type==="error")).code,"invalid_frame_magic");bad.ws.close();
 const fresh=await client();register(fresh,"invalid-size","invalid");await waitFor(fresh,m=>m.type==="registered");fresh.ws.send(JSON.stringify({type:"ptt",state:"start"}));await waitFor(fresh,m=>m.state==="granted");
 fresh.ws.send(Buffer.alloc(4));assert.equal((await waitFor(fresh,m=>m.type==="error")).code,"invalid_frame_size");fresh.ws.close();
 const start=Date.now();let received=0;
 const onMessage=(data,isBinary)=>{if(isBinary&&Buffer.from(data).length===PROTOCOL.frameBytes)received++};
 receiver.ws.on("message",onMessage);secondReceiver.ws.on("message",onMessage);
 for(let i=0;i<1500;i++){sender.ws.send(frame(i)); if(i%25===0) for(const c of [sender,receiver,secondReceiver,otherRoom]) c.ws.send(JSON.stringify({type:"heartbeat"})); await new Promise(r=>setTimeout(r,20));}
 assert.ok(Date.now()-start>=29000);
 await new Promise(r=>setTimeout(r,300));
 assert.equal(sender.ws.readyState,WebSocket.OPEN);
 assert.ok(received>=1400,"received "+received+" sustained frames");
 assert.equal(otherRoom.messages.some(m=>Buffer.isBuffer(m)),false);
 sender.ws.send(frame(1499));assert.equal((await waitFor(sender,m=>m.type==="error")).code,"invalid_sequence");
 await new Promise(r=>setTimeout(r,50));
 for(const c of [sender,receiver,secondReceiver,otherRoom]) if(c.ws.readyState===WebSocket.OPEN)c.ws.close();
});

test("late audio after PTT release is dropped without disconnecting the radio",async()=>{
  const a=await client(),b=await client();register(a,"late-a","late");register(b,"late-b","late");
  await waitFor(a,m=>m.type==="registered");await waitFor(b,m=>m.type==="registered");
  a.ws.send(JSON.stringify({type:"ptt",state:"start"}));await waitFor(a,m=>m.state==="granted");
  a.ws.send(frame(1));await waitFor(b,m=>Buffer.isBuffer(m));
  a.ws.send(JSON.stringify({type:"ptt",state:"stop"}));await waitFor(a,m=>m.state==="released");
  for(let i=2;i<10;i++)a.ws.send(frame(i));            // in-flight frames that lose the race with "stop"
  await new Promise(r=>setTimeout(r,150));
  assert.equal(a.ws.readyState,WebSocket.OPEN);
  assert.equal(b.messages.filter(m=>Buffer.isBuffer(m)).length,1);   // none of the late frames were relayed
  a.ws.send(JSON.stringify({type:"ptt",state:"start"}));assert.equal((await waitFor(a,m=>m.state==="granted"&&m!==undefined)).state,"granted");
  a.ws.close();b.ws.close();
});

test("a floor holder that goes silent loses the floor; sockets that never register are closed; max talk time",async()=>{
  const r=createRelayServer({port:0,host:"127.0.0.1",deviceToken:token,staleSweepMs:20,heartbeatTimeoutMs:60000,floorIdleMs:200,registerTimeoutMs:300,maxTalkMs:600});
  const addr=await r.start();const url=`ws://127.0.0.1:${addr.port}/ws`;
  const open=()=>new Promise((res,rej)=>{const ws=new WebSocket(url,{headers:{Authorization:`Bearer ${token}`}});const messages=[];ws.on("message",(d,b)=>messages.push(b?Buffer.from(d):JSON.parse(d.toString())));ws.once("open",()=>res({ws,messages}));ws.once("error",rej);});
  const a=await open(),b=await open(),idle=await open();
  const idleClosed=new Promise(res=>idle.ws.once("close",res));
  a.ws.send(JSON.stringify({type:"register",deviceId:"a",room:"r"}));b.ws.send(JSON.stringify({type:"register",deviceId:"b",room:"r"}));
  await waitFor(a,m=>m.type==="registered");await waitFor(b,m=>m.type==="registered");
  a.ws.send(JSON.stringify({type:"ptt",state:"start"}));await waitFor(a,m=>m.state==="granted");
  await waitFor(b,m=>m.type==="floor"&&m.state==="free"&&m.reason==="audio_timeout");   // silent holder timed out
  assert.equal(r.metrics().activeTalkers,0);
  b.ws.send(JSON.stringify({type:"ptt",state:"start"}));await waitFor(b,m=>m.state==="granted");
  for(let i=0;i<40;i++){b.ws.send(frame(i));await new Promise(x=>setTimeout(x,20));}  // keeps sending past maxTalkMs
  await waitFor(a,m=>m.type==="floor"&&m.state==="free"&&m.reason==="max_talk_time");
  await idleClosed;                                                                     // never registered
  assert.equal(r.metrics().floorTimeouts>=2,true);
  a.ws.close();b.ws.close();await r.close();
});

test("half-open sockets are detected by native ping/pong",async()=>{
  const r=createRelayServer({port:0,host:"127.0.0.1",deviceToken:token,staleSweepMs:1000,heartbeatTimeoutMs:60000,pingIntervalMs:100});
  const addr=await r.start();
  const ws=new WebSocket(`ws://127.0.0.1:${addr.port}/ws`,{headers:{Authorization:`Bearer ${token}`},autoPong:false});
  await new Promise((res,rej)=>{ws.once("open",res);ws.once("error",rej);});
  ws.send(JSON.stringify({type:"register",deviceId:"zombie",room:"z"}));
  await new Promise(x=>setTimeout(x,50));assert.equal(r.metrics().connectedDevices,1);
  await new Promise(x=>setTimeout(x,450));                       // peer never answers pings
  assert.equal(r.metrics().connectedDevices,0);
  assert.ok(r.metrics().deadSocketsTerminated>=1);
  ws.terminate();await r.close();
});

test("floor replies echo the radio's request id so stale replies can be ignored",async()=>{
  const a=await client(),b=await client();register(a,"id-a","id-room");register(b,"id-b","id-room");
  await waitFor(a,m=>m.type==="registered");await waitFor(b,m=>m.type==="registered");
  a.ws.send(JSON.stringify({type:"ptt",state:"start",id:41}));
  assert.equal((await waitFor(a,m=>m.state==="granted")).id,41);
  b.ws.send(JSON.stringify({type:"ptt",state:"start",id:7}));
  const busy=await waitFor(b,m=>m.state==="busy");assert.equal(busy.id,7);assert.equal(busy.deviceId,"id-a");
  b.ws.send(JSON.stringify({type:"ptt",state:"stop",id:7}));
  const notHolder=await waitFor(b,m=>m.state==="released");assert.equal(notHolder.reason,"not_holder");assert.equal(notHolder.id,7);
  a.ws.send(JSON.stringify({type:"ptt",state:"stop",id:41}));
  assert.equal((await waitFor(a,m=>m.state==="released")).id,41);
  a.ws.close();b.ws.close();
});

test("ptt stop is honoured even when the radio is over its control budget",async()=>{
  const r=createRelayServer({port:0,host:"127.0.0.1",deviceToken:token,maxControlMessagesPerWindow:4});
  const addr=await r.start();
  const open=()=>new Promise((res,rej)=>{const ws=new WebSocket(`ws://127.0.0.1:${addr.port}/ws`,{headers:{Authorization:`Bearer ${token}`}});const messages=[];ws.on("message",(d,b)=>messages.push(b?Buffer.from(d):JSON.parse(d.toString())));ws.once("open",()=>res({ws,messages}));ws.once("error",rej);});
  const a=await open(),b=await open();
  a.ws.send(JSON.stringify({type:"register",deviceId:"rl-a",room:"rl"}));b.ws.send(JSON.stringify({type:"register",deviceId:"rl-b",room:"rl"}));
  await waitFor(a,m=>m.type==="registered");await waitFor(b,m=>m.type==="registered");
  a.ws.send(JSON.stringify({type:"ptt",state:"start"}));await waitFor(a,m=>m.state==="granted");
  for(let i=0;i<4;i++)a.ws.send(JSON.stringify({type:"heartbeat"}));        // now over budget
  a.ws.send(JSON.stringify({type:"ptt",state:"stop"}));
  assert.equal((await waitFor(b,m=>m.type==="floor"&&m.state==="free")).reason,"released");
  assert.equal(r.metrics().activeTalkers,0);
  a.ws.send(JSON.stringify({type:"ptt",state:"start",id:3}));
  const limited=await waitFor(a,m=>m.state==="busy");assert.equal(limited.reason,"rate_limited");
  assert.equal(a.ws.readyState,WebSocket.OPEN);
  a.ws.close();b.ws.close();await r.close();
});

test("a delayed burst of audio is trimmed to its newest frames and stop is never stuck behind it",async()=>{
  const a=await client(),b=await client();register(a,"burst-a","burst");register(b,"burst-b","burst");
  await waitFor(a,m=>m.type==="registered");await waitFor(b,m=>m.type==="registered");
  a.ws.send(JSON.stringify({type:"ptt",state:"start"}));await waitFor(a,m=>m.state==="granted");
  const before=relay.metrics().staleFramesDropped;
  for(let i=0;i<60;i++)a.ws.send(frame(1000+i));                         // 1.2 s of audio arriving at once
  await new Promise(r=>setTimeout(r,400));                               // backlog drains at real-time pace
  a.ws.send(JSON.stringify({type:"ptt",state:"stop"}));
  await waitFor(b,m=>m.type==="floor"&&m.state==="free");
  const got=b.messages.filter(m=>Buffer.isBuffer(m));
  const limit=(relay.config.maxUplinkBacklogMs+relay.config.forwardLeadMs)/20+1;
  assert.ok(got.length<=limit,"forwarded "+got.length);
  assert.ok(got.length>=1);
  assert.equal(got[got.length-1].readUInt32LE(4),1059);                    // the newest audio is the one kept
  assert.ok(relay.metrics().staleFramesDropped-before>=60-limit);
  const freeIndex=b.messages.findIndex(m=>m.type==="floor"&&m.state==="free");
  assert.ok(b.messages.slice(freeIndex+1).every(m=>!Buffer.isBuffer(m)));  // nothing arrives after "free"
  a.ws.close();b.ws.close();
});

test("a late joiner is told who is talking",async()=>{
  const a=await client();register(a,"talk-a","join");await waitFor(a,m=>m.type==="registered");
  a.ws.send(JSON.stringify({type:"ptt",state:"start"}));await waitFor(a,m=>m.state==="granted");
  const b=await client();register(b,"talk-b","join");
  assert.equal((await waitFor(b,m=>m.type==="talking")).deviceId,"talk-a");
  a.ws.close();b.ws.close();
});

test("stop while a backlog is queued silences listeners at once",async()=>{
  const a=await client(),b=await client();register(a,"cut-a","cut");register(b,"cut-b","cut");
  await waitFor(a,m=>m.type==="registered");await waitFor(b,m=>m.type==="registered");
  a.ws.send(JSON.stringify({type:"ptt",state:"start"}));await waitFor(a,m=>m.state==="granted");
  for(let i=0;i<60;i++)a.ws.send(frame(i));
  a.ws.send(JSON.stringify({type:"ptt",state:"stop"}));
  await waitFor(b,m=>m.type==="floor"&&m.state==="free");
  await new Promise(r=>setTimeout(r,300));
  const freeIndex=b.messages.findIndex(m=>m.type==="floor"&&m.state==="free");
  assert.ok(b.messages.slice(freeIndex+1).every(m=>!Buffer.isBuffer(m)),"audio after free");
  assert.ok(b.messages.filter(m=>Buffer.isBuffer(m)).length<=relay.config.forwardLeadMs/20+1);
  a.ws.close();b.ws.close();
});
