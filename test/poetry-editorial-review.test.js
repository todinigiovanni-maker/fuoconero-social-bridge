import test from "node:test";
import assert from "node:assert/strict";
import {parseReviewRequest,reviewTransition,reviewGate,reviewMessages,reviewKeyboard,poemDigest,reviewWrite,REVIEW_KEY} from "../poetry-editorial-review.js";

const original="Questo è il testo originale.\nUna seconda riga.";
const proposed="Questo è il testo rivisto.\nUna seconda riga più chiara.";
const make=(id="123456789abc",post_id=1943)=>({...parseReviewRequest({id,post_id,original,proposed}),title:"Poesia di prova",link:"https://example.com/poesia"});
const submit=(state,proposal=make())=>reviewTransition(state,{type:"submit",proposal,now:1});
const decision=(state,id,decision)=>reviewTransition(state,{type:"decide",id,decision,now:2});
test("una sola revisione e callback distinti",()=>{
 const a=submit(null);assert.equal(a.result,"submitted");
 assert.equal(submit(a.state).result,"duplicate");
 assert.equal(submit(a.state,make("aaaaaaaaaaaa",999)).result,"busy");
 assert.equal(reviewGate(a.state,1943,original).allow,false);
 assert.equal(reviewKeyboard(a.state.active).flat().length,3);
 assert.ok(reviewKeyboard(a.state.active).flat().every(b=>b.callback_data.startsWith("reviewtext:")));
});
test("approvazione non autorizza il vecchio testo né una pubblicazione",()=>{
 const a=submit(null),b=decision(a.state,a.state.active,"approved");
 assert.equal(b.result,"approved");
 assert.equal(reviewGate(b.state,1943,original).reason,"awaiting_wordpress_update");
 assert.equal(reviewGate(b.state,1943,proposed).allow,true);
 assert.equal(decision(b.state,a.state.active,"kept").result,"stale");
 assert.equal(reviewTransition(b.state,{type:"applied",id:a.state.active,hash:poemDigest(original)}).result,"not_applied");
 const c=reviewTransition(b.state,{type:"applied",id:a.state.active,hash:poemDigest(proposed),now:3});
 assert.equal(c.result,"applied");assert.equal(c.state.active,null);
 assert.equal(reviewGate(c.state,1943,proposed).alreadyApplied,true);
 assert.equal(reviewGate(c.state,1943,original).allow,false);
});
test("mantieni originale e modifica solo su proposta successiva",()=>{
 const a=submit(null),b=decision(a.state,a.state.active,"kept");
 assert.equal(reviewGate(b.state,1943,original).allow,true);
 assert.equal(reviewGate(b.state,1943,proposed).allow,false);
 const c=decision(a.state,a.state.active,"changes_requested");
 const d=reviewTransition(c.state,{type:"feedback",id:a.state.active,note:"Conserva la metafora.",now:3});
 assert.equal(d.result,"feedback_received");
 const e=submit(d.state,make("bbbbbbbbbbbb"));
 assert.equal(e.result,"submitted");
 assert.equal(e.state.records[a.state.active].status,"superseded");
 assert.equal(decision(e.state,a.state.active,"approved").result,"stale");
});
test("testo lungo diviso entro il limite Telegram e input validato",()=>{
 const a={...make(),proposed:"à".repeat(4990)};
 const msgs=reviewMessages(a);
 assert.ok(msgs.every(x=>x.length<=3500));
 assert.ok(msgs.length>=3);
 assert.throws(()=>parseReviewRequest({id:"oops",post_id:0,original,proposed}));
 assert.equal(poemDigest(" A \r\n B "),poemDigest("A\nB"));
});
test("Redis CAS impedisce doppie decisioni",async()=>{
 let raw=null;
 const redis={status:"ready",get:async k=>{assert.equal(k,REVIEW_KEY);return raw;},eval:async(_script,_n,key,expected,next)=>{assert.equal(key,REVIEW_KEY);if((raw||"")!==expected)return 0;raw=next;return 1;}};
 const p=make();await reviewWrite(redis,{type:"submit",proposal:p,now:1});
 const results=await Promise.all(["approved","kept"].map(decision=>reviewWrite(redis,{type:"decide",id:p.id,decision,now:2})));
 assert.equal(results.filter(x=>x.result==="stale").length,1);
});

import {readFileSync} from "node:fs";
import vm from "node:vm";

// Exercise the actual production scanner in isolation: no server boot, network, or audio.
function scannerFixture({active=null, records={}, pipeline={}, rendered=[], posts=[], poems={}, audio={}, history=[], failAudio=false}={}){
 const source=readFileSync(new URL("../server.js",import.meta.url),"utf8");
 const start=source.indexOf("let editorialScanBusy=false");
 const end=source.indexOf("setInterval(()=>void editorialDiscoveryTick()",start);
 assert.ok(start>=0&&end>start,"production scanner must exist");
 const logs=[],calls=[],writes=[];
 const context=vm.createContext({
  editorialReviewRequired:()=>true,redisState:()=>({}),
  reviewRead:async()=>({active,records}),
  reviewWrite:async(_r,event)=>{writes.push(event);return {result:"applied"};},
  reviewGate,poemDigest,
  autoState:async()=>({poetry_pipeline:pipeline,poetry_rendered:rendered}),
  recentPublishedPoems:async(page,order)=>{calls.push(["page",page,order]);return posts;},
  publishedPoemText:async(id,options)=>{calls.push(["text",id,options.strict]);return poems[id]??original;},
  poetryAudioStatus:async(id,options)=>{calls.push(["audio",id,options.strict]);if(failAudio)throw Error("unavailable");return audio[id]??{status:"missing",audio_url:"",drive_file_id:""};},
  AUTO_POETRY_MANUAL_DONE:new Set([777]),
  poetryHistoryEvidence:(_s,p)=>history.includes(p.id),
  console:{log:(...args)=>logs.push(args),warn:(...args)=>logs.push(args)}
 });
 vm.runInContext(source.slice(start,end),context);
 return {tick:()=>vm.runInContext("editorialDiscoveryTick()",context),logs,calls,writes};
}
test("scanner selects oldest eligible poem independently of blocked audio and skips prior work",async()=>{
 const ids=[10770,1943,777,11,12,13,14,15,16,17];
 const s=scannerFixture({posts:ids.map(id=>({id})),pipeline:{10770:{status:"official_uncertain"},11:{status:"running"}},rendered:[12],history:[13],audio:{14:{status:"approved",audio_url:"existing"}},poems:{15:""},records:{old:{post_id:16,status:"applied"}}});
 await s.tick();
 assert.deepEqual(s.calls[0],["page",1,"asc"]);
 assert.deepEqual(s.logs.find(x=>x[0]==="POETRY_REVIEW candidate")?.slice(1),[17,poemDigest(original),"needs_review"]);
 assert.equal(s.writes.length,0);
});
test("scanner preserves a pending editorial decision and does not search for another",async()=>{
 const s=scannerFixture({active:"abc",records:{abc:{post_id:11,status:"pending"}}});
 await s.tick();assert.equal(s.calls.length,0);assert.equal(s.writes.length,0);
});
test("scanner applies only the exact approved text and never starts audio",async()=>{
 const p=make("123456789abc",11);
 const s=scannerFixture({active:p.id,records:{[p.id]:{...p,status:"approved"}},poems:{11:proposed}});
 await s.tick();assert.equal(s.writes.length,1);assert.equal(s.writes[0].hash,poemDigest(proposed));assert.equal(s.calls.length,1);
 const mismatch=scannerFixture({active:p.id,records:{[p.id]:{...p,status:"approved"}},poems:{11:original}});
 await mismatch.tick();assert.equal(mismatch.writes.length,0);
});
test("scanner fails closed on unavailable audio status",async()=>{
 const s=scannerFixture({posts:[{id:11}],failAudio:true});
 await s.tick();assert.ok(s.logs.some(x=>x[0]==="POETRY_REVIEW discovery failed"));assert.ok(!s.logs.some(x=>x[0]==="POETRY_REVIEW candidate"));
});
