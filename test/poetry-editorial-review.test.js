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
