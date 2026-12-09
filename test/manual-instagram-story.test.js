import test from "node:test";
import assert from "node:assert/strict";
import {planManualInstagramStory,notifyManualInstagramStory} from "../manual-instagram-story.js";
const input={enabled:true,targets:["ig_story","fb_story"],articleUrl:"https://fuoconero.com/2026/12/09/articolo/",driveFileId:"drive_abc-12",title:"Articolo",category:"dossier"};
test("manual Instagram keeps Facebook and gives real permalink and file",()=>{
 const p=planManualInstagramStory(input);
 assert.equal(p.manual,true);assert.deepEqual(p.targets,["fb_story"]);assert.ok(p.message.includes(input.articleUrl));assert.ok(p.message.includes("Dossier"));assert.ok(p.keyboard[0][0].url.includes(input.driveFileId));
});
test("disabled or Facebook-only workflow remains untouched",()=>{
 assert.deepEqual(planManualInstagramStory({...input,enabled:false}),{manual:false,targets:input.targets});
 assert.deepEqual(planManualInstagramStory({...input,targets:["fb_story"]}),{manual:false,targets:["fb_story"]});
});
test("Instagram only sends notification without auto destination",()=>assert.deepEqual(planManualInstagramStory({...input,targets:["ig_story"]}).targets,[]));
test("missing or unsafe links and media are rejected",()=>{
 for(const articleUrl of [null,"https://fuoconero.com/","https://fuoconero.com.evil.example/post","http://fuoconero.com/post"])assert.throws(()=>planManualInstagramStory({...input,articleUrl}),/permalink/);
 assert.throws(()=>planManualInstagramStory({...input,driveFileId:null}),/Drive/);
});
function mockRedis(){
 const map=new Map();return {status:"ready",async get(k){return map.get(k)||null;},async set(k,v,...args){if(args.includes("NX")&&map.has(k))return null;map.set(k,v);return "OK";},async del(k){return map.delete(k);}};
}
test("a confirmed handoff is deduplicated across retries",async()=>{
 const redis=mockRedis();let count=0;const args={redis,renderJobId:"job1",plan:planManualInstagramStory(input),notify:async()=>{count++;return true;}};
 assert.equal(await notifyManualInstagramStory(args),true);assert.equal(await notifyManualInstagramStory(args),true);assert.equal(count,1);
});
test("a failed notification can be retried",async()=>{
 const redis=mockRedis();const args={redis,renderJobId:"job2",plan:planManualInstagramStory(input),notify:async()=>false};
 await assert.rejects(notifyManualInstagramStory(args),/non confermata/);
 assert.equal(await notifyManualInstagramStory({...args,notify:async()=>true}),true);
});
