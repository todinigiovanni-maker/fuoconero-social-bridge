import test from "node:test";
import assert from "node:assert/strict";
import {seal,unseal,createPilot} from "./suno-render-pilot.js";
const secret="ab".repeat(32);
const issuer="https://studio-api-prod.suno.com/api/v2/external/oauth",resource="https://api.suno.com/mcp";
const scope="api:v0 offline_access profile:read library:read";
function fixture(grantedScope=scope,{requestedScope=scope,handle="fuoconero78",credits=2440,downloads=23,poetryTools=false,existingTitle=null,downloadNeedsCredit=false}={}){
 const db=new Map(),requests=[];
 const redis={status:"ready",get:async k=>db.get(k)||null,set:async(k,v,...args)=>{if(args.includes("NX")&&db.has(k))return null;db.set(k,v);return "OK";},eval:async(script,n,k,id)=>{const v=db.get(k);if(id!==undefined){if(v===id)db.delete(k);return 1;}db.delete(k);return v||null;}};
 const json=(x,h={})=>new Response(JSON.stringify(x),{headers:{"content-type":"application/json",...h}});
 const fetcher=async(url,init)=>{
 requests.push({url,init});
 if(url.includes("oauth-protected-resource"))return json({resource,authorization_servers:[issuer],scopes_supported:requestedScope.split(" ")});
 if(url.includes("well-known/oauth-authorization-server"))return json({issuer,authorization_endpoint:issuer+"/authorize/",token_endpoint:issuer+"/token/",registration_endpoint:issuer+"/register/",code_challenge_methods_supported:["S256"],grant_types_supported:["authorization_code","refresh_token"],token_endpoint_auth_methods_supported:["none"],scopes_supported:requestedScope.split(" ")});
 if(url.endsWith("/register/")){assert.equal(JSON.parse(init.body).scope,requestedScope);return json({client_id:"client-test",token_endpoint_auth_method:"none"});}
 if(url.endsWith("/token/")){const p=new URLSearchParams(init.body);assert.equal(p.get("client_id"),"client-test");assert.equal(p.get("resource"),resource);return json({access_token:"access-test",refresh_token:"refresh-test",expires_in:3600,scope:grantedScope});}
 if(url===resource){assert.equal(init.headers.Authorization,"Bearer access-test");const p=JSON.parse(init.body);
 if(p.method==="notifications/initialized")return new Response(null,{status:202});
 if(p.method==="initialize")return json({jsonrpc:"2.0",id:p.id,result:{protocolVersion:"2025-06-18"}},{"mcp-session-id":"session-test"});
 assert.equal(init.headers["Mcp-Session-Id"],"session-test");
 if(p.method==="tools/call"){
 let data=p.params.name==="account-me"?{handle}:p.params.name==="account-usage"?{suno_account:{plan:{name:"Pro Plan"},credits_remaining:credits,download_credits_remaining:downloads}}:null;
 if(poetryTools){
 const ids=["71743136-e1b0-4c31-81ea-32aa4a342065","d141eaa4-e120-4807-b7c8-be458caf7e05"];
 if(p.params.name==="library-list")data={items:existingTitle?[{title:existingTitle}]:[],next_cursor:null};
 if(p.params.name==="speech-create")data={clip_ids:ids};
 if(p.params.name==="audio-wait")data={clips:p.params.arguments.ids.map(id=>({id,status:"complete",song_url:"https://suno.com/song/"+id,metadata:{duration:100}}))};
 if(p.params.name==="audio-download")data=downloadNeedsCredit&&!p.params.arguments.confirm?{status:"requires_credit"}:{url:"https://cdn1.suno.ai/test.mp3"};
 }
 assert.ok(data,"only allowed tools permitted");return json({jsonrpc:"2.0",id:p.id,result:{content:[{type:"text",text:JSON.stringify(data)}]}});
 }
 assert.equal(p.method,"tools/list");return json({jsonrpc:"2.0",id:p.id,result:{tools:[{name:"account-me"},{name:"account-usage"},{name:"speech-create"},...(poetryTools?[{name:"library-list"},{name:"audio-wait"},{name:"audio-download"}]:[])]}});
 }throw new Error("Unexpected request");
 };
 return {db,requests,pilot:createPilot({redis:()=>redis,secret,fetcher})};
}
test("encrypted state round-trip and AAD separation",()=>{const v=seal({token:"dummy"},secret,"token");assert.ok(!v.includes("dummy"));assert.deepEqual(unseal(v,secret,"token"),{token:"dummy"});assert.throws(()=>unseal(v,secret,"state"));assert.throws(()=>unseal(v,"cd".repeat(32),"token"));});
test("no Redis or weak key fails closed",async()=>{await assert.rejects(createPilot({redis:()=>null,secret}).begin(),/Redis required/);await assert.rejects(createPilot({redis:()=>null,secret:"weak"}).begin(),/storage unavailable/);});
test("registration, one-use OAuth state, refresh and MCP discovery",async()=>{const f=fixture();const url=new URL(await f.pilot.begin());assert.equal(url.searchParams.get("scope"),scope);assert.equal(url.searchParams.get("code_challenge_method"),"S256");const state=url.searchParams.get("state");await f.pilot.complete({state,code:"test-code"});await assert.rejects(f.pilot.complete({state,code:"test-code"}),/Expired or used/);assert.ok(![...f.db.values()].some(v=>v.includes("access-test")||v.includes("refresh-test")));assert.deepEqual(await f.pilot.mcpCheck(true),{toolCount:3,readAccountTool:true,speechTool:true});const tokenCalls=f.requests.filter(x=>x.url.endsWith("/token/"));assert.equal(tokenCalls.length,2);assert.equal(new URLSearchParams(tokenCalls[1].init.body).get("grant_type"),"refresh_token");assert.ok(f.requests.every(x=>x.init.redirect==="error"));});
test("unconnected MCP rejects without network",async()=>{const f=fixture();await assert.rejects(f.pilot.mcpCheck(),/not connected/);assert.equal(f.requests.length,0);});
test("bad callback rejected before network",async()=>{const f=fixture();await assert.rejects(f.pilot.complete({state:"bad",code:"test"}),/Invalid callback/);assert.equal(f.requests.length,0);});

test("scope formatting whitespace is accepted",async()=>{const f=fixture("  "+scope+"  ");const u=new URL(await f.pilot.begin());await f.pilot.complete({state:u.searchParams.get("state"),code:"test-code"});});
test("additional write and spend permissions remain rejected",async()=>{const f=fixture(scope+" credits:spend library:write");const u=new URL(await f.pilot.begin());await assert.rejects(f.pilot.complete({state:u.searchParams.get("state"),code:"test-code"}),/Unexpected OAuth permission/);await assert.rejects(f.pilot.mcpCheck(),/not connected/);});

test("comma formatted scopes accepted only if every permission was requested",async()=>{const f=fixture(scope.replaceAll(" ",","));const u=new URL(await f.pilot.begin());await f.pilot.complete({state:u.searchParams.get("state"),code:"test-code"});});
test("comma formatted extra spend scope still rejected",async()=>{const f=fixture(scope.replaceAll(" ",",")+",credits:spend");const u=new URL(await f.pilot.begin());await assert.rejects(f.pilot.complete({state:u.searchParams.get("state"),code:"test-code"}),/Unexpected OAuth permission/);});

test("observed Suno response with approved visuals grant supports login and refresh",async()=>{const f=fixture(scope+" visuals");const u=new URL(await f.pilot.begin());assert.equal(u.searchParams.get("scope"),scope);await f.pilot.complete({state:u.searchParams.get("state"),code:"test-code"});assert.deepEqual(await f.pilot.mcpCheck(true),{toolCount:3,readAccountTool:true,speechTool:true});assert.ok(f.requests.filter(x=>x.url===resource).every(x=>["initialize","notifications/initialized","tools/list"].includes(JSON.parse(x.init.body).method)));});
test("visuals approval does not authorize other additional grants",async()=>{for(const extra of ["credits:spend","library:write","download","visuals:write"]){const f=fixture(scope+" visuals "+extra);const u=new URL(await f.pilot.begin());await assert.rejects(f.pilot.complete({state:u.searchParams.get("state"),code:"test-code"}),/Unexpected OAuth permission/);await assert.rejects(f.pilot.mcpCheck(),/not connected/);}});

test("verified Pro handle and account balance are read directly from Suno",async()=>{const f=fixture();const u=new URL(await f.pilot.begin());await f.pilot.complete({state:u.searchParams.get("state"),code:"test-code"});const v=await f.pilot.mcpCheck(true,{verifyProfile:true});assert.equal(v.handle,"fuoconero78");assert.equal(v.credits,2440);assert.equal(v.downloads,23);});
test("wrong Suno account cannot pass profile check",async()=>{const f=fixture(scope,{handle:"wrong-account"});const u=new URL(await f.pilot.begin());await f.pilot.complete({state:u.searchParams.get("state"),code:"test-code"});await assert.rejects(f.pilot.mcpCheck(true,{verifyProfile:true}),/profile mismatch/);});
test("poetry consent separately requests spend and download without generating",async()=>{const pScope=scope+" credits:spend download";const f=fixture(pScope+" visuals",{requestedScope:pScope});const u=new URL(await f.pilot.begin("poetry"));assert.equal(u.searchParams.get("scope"),pScope);await f.pilot.complete({state:u.searchParams.get("state"),code:"test-code"});await assert.rejects(f.pilot.mcpCheck(),/not connected/);assert.equal((await f.pilot.mcpCheck(true,{mode:"poetry",verifyProfile:true})).handle,"fuoconero78");assert.ok(f.requests.filter(x=>x.url===resource&&JSON.parse(x.init.body).method==="tools/call").every(x=>["account-me","account-usage"].includes(JSON.parse(x.init.body).params.name)));});

const poetryScope=scope+" credits:spend download";
const sample={postId:12345,title:"Una poesia",script:"Una poesia di prova\ncon quattro versi\nche non viene pubblicata\nné generata davvero."};
async function poetryFixture(options={}){const f=fixture(poetryScope+" visuals",{requestedScope:poetryScope,poetryTools:true,...options});const u=new URL(await f.pilot.begin("poetry"));await f.pilot.complete({state:u.searchParams.get("state"),code:"test-code"});return f;}
function invoked(f,name){return f.requests.filter(x=>x.url===resource&&JSON.parse(x.init.body).method==="tools/call"&&JSON.parse(x.init.body).params.name===name).map(x=>JSON.parse(x.init.body).params.arguments);}
test("official poetry generation submits verbatim script with a stable idempotency key",async()=>{const f=await poetryFixture();const result=await f.pilot.createPoetry(sample);assert.equal(result.ids.length,2);const args=invoked(f,"speech-create")[0];assert.equal(args.script,sample.script);assert.equal(args.backing_music,true);assert.equal(args.idempotency_key,"fuoconero-wp-poetry-v1-12345");const clips=await f.pilot.waitPoetry(result.ids);assert.equal(clips.length,2);assert.equal(clips[0].status,"complete");});
test("an existing library title avoids spending credits",async()=>{const f=await poetryFixture({existingTitle:"UNA POESIA…"});assert.deepEqual(await f.pilot.createPoetry(sample),{existing:true});assert.equal(invoked(f,"speech-create").length,0);});
test("low balances and wrong accounts cannot generate",async()=>{for(const options of [{credits:29},{downloads:0},{handle:"different"}]){const f=await poetryFixture(options);await assert.rejects(f.pilot.createPoetry(sample));assert.equal(invoked(f,"speech-create").length,0);}});
test("download credit needs explicit confirmation",async()=>{const f=await poetryFixture({downloadNeedsCredit:true});const id="71743136-e1b0-4c31-81ea-32aa4a342065";assert.deepEqual(await f.pilot.downloadPoetry(id),{status:"requires_credit"});assert.equal(invoked(f,"audio-download")[0].confirm,undefined);assert.equal((await f.pilot.downloadPoetry(id,true)).status,"ready");assert.equal(invoked(f,"audio-download")[1].confirm,true);});
