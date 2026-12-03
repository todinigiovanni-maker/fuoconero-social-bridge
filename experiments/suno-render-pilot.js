// Suno MCP OAuth pilot and restricted poetry operations. No publication tools.
import { randomBytes, createHash, createCipheriv, createDecipheriv } from "node:crypto";
const issuer = "https://studio-api-prod.suno.com/api/v2/external/oauth";
const resource = "https://api.suno.com/mcp";
const callback = "https://fuoconero-social-bridge.onrender.com/oauth/suno/callback";
const scope = "api:v0 offline_access profile:read library:read";
const poetryScope = scope+" credits:spend download";
const prefix = "fuoconero:suno:oauth:pilot:v1:";
const enc = x => Buffer.from(x).toString("base64url");
const dec = x => Buffer.from(x, "base64url");
const hash = x => createHash("sha256").update(x).digest("hex");
const ttl = 600;
function key(secret) {
 if (!/^[a-f0-9]{64}$/i.test(secret || "")) throw new Error("OAuth storage unavailable");
 return createHash("sha256").update("fuoconero-suno-pilot-v1:").update(Buffer.from(secret,"hex")).digest();
}
export function seal(value, secret, purpose) {
 const iv=randomBytes(12), c=createCipheriv("aes-256-gcm",key(secret),iv);
 c.setAAD(Buffer.from(purpose));
 const data=Buffer.concat([c.update(JSON.stringify(value)),c.final()]);
 return [enc(iv),enc(c.getAuthTag()),enc(data)].join(".");
}
export function unseal(value, secret, purpose) {
 const [iv,tag,data]=value.split(".");
 const c=createDecipheriv("aes-256-gcm",key(secret),dec(iv));
 c.setAAD(Buffer.from(purpose));c.setAuthTag(dec(tag));
 return JSON.parse(Buffer.concat([c.update(dec(data)),c.final()]).toString("utf8"));
}
async function request(url, init={}, fetcher=fetch, timeout=20000) {
 const r=await fetcher(url,{...init,redirect:"error",signal:AbortSignal.timeout(timeout)});
 if(!r.ok) throw new Error("Suno HTTP "+r.status);
 return r;
}
async function postForm(url, fields, fetcher) {
 const r=await request(url,{method:"POST",headers:{"content-type":"application/x-www-form-urlencoded"},body:new URLSearchParams(fields)},fetcher);
 return r.json();
}
export async function discovery(fetcher=fetch,requestedScope=scope) {
 const p=await (await request("https://api.suno.com/.well-known/oauth-protected-resource/mcp",{},fetcher)).json();
 const m=await (await request("https://studio-api-prod.suno.com/.well-known/oauth-authorization-server/api/v2/external/oauth",{},fetcher)).json();
 if(p.resource!==resource||!p.authorization_servers?.includes(issuer)||m.issuer!==issuer||
 m.authorization_endpoint!==issuer+"/authorize/"||m.token_endpoint!==issuer+"/token/"||
 m.registration_endpoint!==issuer+"/register/"||!m.code_challenge_methods_supported?.includes("S256")||
 !m.grant_types_supported?.includes("refresh_token")||!m.grant_types_supported?.includes("authorization_code")||
 !m.token_endpoint_auth_methods_supported?.includes("none")||
 !requestedScope.split(" ").every(x=>p.scopes_supported?.includes(x)&&m.scopes_supported?.includes(x)))throw new Error("Suno discovery incompatible");
 return m;
}
function validateToken(t,previous,requestedScope=scope) {
 if(typeof t?.access_token!=="string"||!t.access_token||String(t.token_type||"Bearer").toLowerCase()!=="bearer")throw new Error("Invalid token response");
 // OAuth scope is space-delimited; trim formatting whitespace and reject unknown grants.
 if(t.scope!==undefined&&t.scope!==null){
  if(typeof t.scope!=="string")throw new Error("Unexpected OAuth permission");
  const granted=t.scope.trim().split(/[\s,]+/).filter(Boolean);
  // Suno appends the visuals grant to the requested scopes; owner approved
  // accepting this exact additional grant. No visuals tools are called here.
  const permitted=new Set([...requestedScope.split(" "), "visuals"]);
  const extras=[...new Set(granted.filter(x=>!permitted.has(x)))];
  if(extras.length){
   // Only report recognized, non-secret scope identifiers. Never log raw token data.
   const known=new Set(["read_profile","read_music","library:search","library:write","credits:spend","download","generate_music","profile:write","create:read","create:search","create:generate","create:upload","create:playback","catalog:read","catalog:sync","catalog:link","studio:write","telemetry:write","session:create","openid","profile","email","offline","api","read","write","suno","mcp","user:read","account:read"]);
   // Scope names are permission metadata, not credentials. Only emit bounded,
   // plain lowercase identifiers; do not log arbitrary scope response data.
   const safeNames=extras.map(x=>known.has(x)||/^[a-z][a-z0-9:_-]{0,23}$/.test(x)?x:"[unrecognized-format]");
   console.warn("SUNO OAuth unexpected scope names:",safeNames.join(" "),"recognized requested:",granted.filter(x=>permitted.has(x)).join(" "));

   throw new Error("Unexpected OAuth permission");
  }
 }
 const refreshToken=t.refresh_token||previous?.refresh_token;
 if(!refreshToken)throw new Error("Offline token unavailable");
 return {access_token:t.access_token,refresh_token:refreshToken,expires_at:Date.now()+1000*(Number(t.expires_in)||300)};
}
export function createPilot({redis,secret,fetcher=fetch}) {
 async function store() {
  key(secret);
  const r=redis();if(!r)throw new Error("Redis required for OAuth");
  if(r.status==="wait")await r.connect();return r;
 }
 async function client(r,requestedScope) {
  const clientKey=prefix+(requestedScope===poetryScope?"client:poetry":"client");
  const saved=await r.get(clientKey);
  if(saved)return unseal(saved,secret,"client");
  await discovery(fetcher,requestedScope);
  const response=await request(issuer+"/register/",{method:"POST",headers:{"content-type":"application/json"},body:JSON.stringify({
   client_name:requestedScope===poetryScope?"Fuoconero Social – poetry":"Fuoconero Social – read-only pilot",redirect_uris:[callback],
   token_endpoint_auth_method:"none",grant_types:["authorization_code","refresh_token"],response_types:["code"],scope:requestedScope
  })},fetcher);
  const c=await response.json();
  if(typeof c.client_id!=="string"||!c.client_id||c.client_secret|| (c.token_endpoint_auth_method&&c.token_endpoint_auth_method!=="none"))throw new Error("Unsupported Suno client registration");
  const v=seal({client_id:c.client_id},secret,"client");
  if(!(await r.set(clientKey,v,"NX")))return unseal(await r.get(clientKey),secret,"client");
  return {client_id:c.client_id};
 }
 async function consume(r,k) {
  return r.eval("local v=redis.call('get',KEYS[1]);if v then redis.call('del',KEYS[1]) end;return v",1,k);
 }
 async function locked(r,fn) {
  const k=prefix+"lock",id=randomBytes(24).toString("hex");
  if(!(await r.set(k,id,"NX","EX",120)))throw new Error("Suno OAuth busy");
  try{return await fn();}finally{await r.eval("if redis.call('get',KEYS[1])==ARGV[1] then return redis.call('del',KEYS[1]) end",1,k,id);}
 }
 async function begin(mode="read") {
  if(!["read","poetry"].includes(mode))throw new Error("Invalid OAuth mode");
  const requestedScope=mode==="poetry"?poetryScope:scope;
  const r=await store();
  return locked(r,async()=>{
   const c=await client(r,requestedScope),state=randomBytes(32).toString("base64url"),verifier=randomBytes(48).toString("base64url");
   await r.set(prefix+"state:"+hash(state),seal({verifier,client_id:c.client_id,mode},secret,"state"),"EX",ttl,"NX");
   const u=new URL(issuer+"/authorize/");
   u.search=new URLSearchParams({response_type:"code",client_id:c.client_id,redirect_uri:callback,scope:requestedScope,state,code_challenge:createHash("sha256").update(verifier).digest("base64url"),code_challenge_method:"S256",resource});
   return u.href;
  });
 }
 async function complete({state,code}) {
  if(!/^[A-Za-z0-9_-]{43}$/.test(state||"")||typeof code!=="string"||!code||code.length>4096)throw new Error("Invalid callback");
  const r=await store();
  return locked(r,async()=>{
   const saved=await consume(r,prefix+"state:"+hash(state));
   if(!saved)throw new Error("Expired or used authorization");
   const {verifier,client_id,mode="read"}=unseal(saved,secret,"state");
   if(!["read","poetry"].includes(mode))throw new Error("Invalid OAuth mode");
   const requestedScope=mode==="poetry"?poetryScope:scope;
   const t=validateToken(await postForm(issuer+"/token/",{grant_type:"authorization_code",client_id,code,code_verifier:verifier,redirect_uri:callback,resource},fetcher),null,requestedScope);
   await r.set(prefix+(mode==="poetry"?"token:poetry":"token"),seal({...t,client_id},secret,"token"));
   return true;
  });
 }
 async function refreshAccess(force=false,mode="read") {
  if(!["read","poetry"].includes(mode))throw new Error("Invalid OAuth mode");
  const tokenKey=prefix+(mode==="poetry"?"token:poetry":"token");
  const requestedScope=mode==="poetry"?poetryScope:scope;
  const r=await store();
  return locked(r,async()=>{
   const saved=await r.get(tokenKey);
   if(!saved)throw new Error("Suno not connected");
   const old=unseal(saved,secret,"token");
   if(!force&&old.expires_at>Date.now()+60000)return old.access_token;
   const t=validateToken(await postForm(issuer+"/token/",{grant_type:"refresh_token",client_id:old.client_id,refresh_token:old.refresh_token,resource},fetcher),old,requestedScope);
   await r.set(tokenKey,seal({...t,client_id:old.client_id},secret,"token"));
   return t.access_token;
  });
 }
 async function mcpSession(forceRefresh=false,{mode="read",verifyProfile=false,operation=null}={}) {
  const token=await refreshAccess(forceRefresh,mode);
  let session,version="2025-06-18",id=0;
  async function call(method,params,notification=false) {
   const headers={Authorization:"Bearer "+token,"Content-Type":"application/json",Accept:"application/json, text/event-stream","MCP-Protocol-Version":version};
   if(session)headers["Mcp-Session-Id"]=session;
   const msg={jsonrpc:"2.0",method,params};if(!notification)msg.id=++id;
   const res=await request(resource,{method:"POST",headers,body:JSON.stringify(msg)},fetcher,method==="tools/call"?65000:20000);
   session=res.headers.get("mcp-session-id")||session;
   if(notification){await res.body?.cancel();return null;}
   let body;
   if((res.headers.get("content-type")||"").includes("text/event-stream")){
    const reader=res.body.getReader(),decoder=new TextDecoder();let buf="",size=0;
    try{while(true){const {done,value}=await reader.read();if(done)break;size+=value.length;if(size>1000000)throw new Error("MCP response too large");buf+=decoder.decode(value,{stream:true});let i;
     while((i=buf.search(/\r?\n\r?\n/))>=0){const m=buf.slice(i).match(/^\r?\n\r?\n/)[0];const event=buf.slice(0,i);buf=buf.slice(i+m.length);const data=event.split(/\r?\n/).filter(x=>x.startsWith("data:")).map(x=>x.slice(5).trim()).join("\n");if(!data)continue;const x=JSON.parse(data);if(x.id===msg.id){body=x;break;}}
     if(body)break;
    }}finally{await reader.cancel().catch(()=>{});}
   }else body=await res.json();
   if(!body||body.id!==msg.id||body.error||!body.result)throw new Error("MCP request failed: "+method);
   return body.result;
  }
  const hello=await call("initialize",{protocolVersion:version,capabilities:{},clientInfo:{name:"Fuoconero Social pilot",version:"0.1.0"}});
  if(typeof hello.protocolVersion!=="string")throw new Error("MCP negotiation failed");
  version=hello.protocolVersion;
  await call("notifications/initialized",{},true);
  const names=[];let cursor;for(let p=0;p<10;p++){const page=await call("tools/list",cursor?{cursor}:{});if(!Array.isArray(page.tools))throw new Error("MCP tools list invalid");names.push(...page.tools.map(x=>x.name));cursor=page.nextCursor;if(!cursor)break;}
  const summary={toolCount:names.length,readAccountTool:names.some(n=>/account[-_]usage/i.test(n)),speechTool:names.some(n=>/speech[-_]create/i.test(n))};
  if(!verifyProfile&&!operation)return summary;
  function findTool(pattern){const name=names.find(n=>pattern.test(n));if(!name)throw new Error("Required Suno tool missing");return name;}
  function unpack(result){
   if(result.structuredContent&&typeof result.structuredContent==="object")return result.structuredContent;
   for(const item of result.content||[]){if(item.type==="text"){try{return JSON.parse(item.text);}catch{}}}
   throw new Error("Unrecognized Suno read response");
  }
  const me=unpack(await call("tools/call",{name:findTool(/^(?:suno[-_])?account[-_]me$/i),arguments:{}}));
  const handle=String(me.handle||"").replace(/^@/,"").toLowerCase();
  if(handle!=="fuoconero78")throw new Error("Suno profile mismatch");
  const usage=unpack(await call("tools/call",{name:findTool(/^(?:suno[-_])?account[-_]usage$/i),arguments:{}}));
  const a=usage.suno_account;
  if(!a||a.plan?.name!=="Pro Plan")throw new Error("Expected Suno Pro plan missing");
  if(!Number.isFinite(a.credits_remaining)||!Number.isFinite(a.download_credits_remaining))throw new Error("Suno credit balance unavailable");
  const profile={...summary,handle,plan:a.plan.name,credits:a.credits_remaining,downloads:a.download_credits_remaining,mode};
  if(!operation)return profile;
  if(mode!=="poetry")throw new Error("Poetry consent required");
  const invoke=async(name,args)=>{
   const pattern=new RegExp("^(?:suno[-_])?"+name.replaceAll("-","[-_]")+"$","i");
   const result=await call("tools/call",{name:findTool(pattern),arguments:args});
   const data=unpack(result);
   if(result.isError&&data.status!=="requires_credit"&&data.reason!=="requires_credit")throw new Error("Suno poetry tool failed: "+name);
   return data;
  };
  return operation({profile,invoke});

 }
 async function mcpCheck(forceRefresh=false,options={}) {
  return mcpSession(forceRefresh,{mode:options.mode||"read",verifyProfile:options.verifyProfile===true});
 }
 function clipId(value){if(typeof value!=="string"||!/^([0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})$/i.test(value))throw new Error("Invalid Suno clip ID");return value;}
 function titleKey(value){return String(value||"").normalize("NFKD").replace(/\p{M}/gu,"").toLowerCase().replace(/[^\p{L}\p{N}]+/gu," ").trim();}
 async function createPoetry({postId,title,script}){
  if(!Number.isSafeInteger(postId)||postId<1||typeof title!=="string"||!title.trim()||title.length>256||typeof script!=="string"||script.length<20||script.length>4800)throw new Error("Invalid poetry input");
  return mcpSession(false,{mode:"poetry",verifyProfile:true,operation:async({profile,invoke})=>{
   // A conservative floor; never buy credits or proceed if download quota is exhausted.
   if(profile.credits<30||profile.downloads<1)throw new Error("Suno credits below safety reserve");
   const target=titleKey(title);let cursor;const visited=new Set();
   for(let n=0;n<100;n++){
    const page=await invoke("library-list",{limit:50,...(cursor?{cursor}:{})});
    if(!Array.isArray(page.items))throw new Error("Suno library response invalid");
    if(page.items.some(x=>titleKey(x.title)===target))return {existing:true};
    cursor=page.next_cursor;if(!cursor)break;
    if(visited.has(cursor)||n===99)throw new Error("Suno library scan incomplete");
    visited.add(cursor);
   }
   const result=await invoke("speech-create",{title,script,backing_music:true,style:"Italian spoken-word poetry, mature warm male narrator, clear diction, natural pauses, restrained emotion, subtle instrumental music, no singing",idempotency_key:"fuoconero-wp-poetry-v1-"+postId});
   const ids=(Array.isArray(result.clip_ids)?result.clip_ids:result.id?[result.id]:[]).map(clipId);
   if(!ids.length||ids.length>2||new Set(ids).size!==ids.length)throw new Error("Unexpected Suno generation response; review library before retry");
   return {ids};
  }});
 }
 async function waitPoetry(ids){
  if(!Array.isArray(ids)||!ids.length||ids.length>2)throw new Error("Invalid Suno clip list");ids=ids.map(clipId);
  return mcpSession(false,{mode:"poetry",verifyProfile:true,operation:async({invoke})=>{
   const result=await invoke("audio-wait",{ids,until:"complete"});
   const clips=Array.isArray(result.clips)?result.clips:ids.length===1?[result]:[];
   if(clips.length!==ids.length||clips.some((c,i)=>c.id!==ids[i]))throw new Error("Unexpected Suno clip status");
   return clips.map(c=>({id:c.id,status:String(c.status||"pending"),song_url:typeof c.song_url==="string"&&c.song_url==="https://suno.com/song/"+c.id?c.song_url:null,duration:Number(c.metadata?.duration)||null}));
  }});
 }
 async function downloadPoetry(id,confirm=false){
  id=clipId(id);
  return mcpSession(false,{mode:"poetry",verifyProfile:true,operation:async({invoke})=>{
   const result=await invoke("audio-download",{id,format:"mp3",...(confirm===true?{confirm:true}:{})});
   if(result.status==="requires_credit"||result.reason==="requires_credit")return {status:"requires_credit"};
   if(result.status==="processing")return {status:"processing"};
   const url=new URL(result.url||"");
   if(url.protocol!=="https:"||url.username||url.password||!/(^|\.)suno\.(ai|com)$/.test(url.hostname)&&!/(^|\.)amazonaws\.com$/.test(url.hostname))throw new Error("Unexpected Suno download URL");
   return {status:"ready",url:url.href};
  }});
 }
 return {begin,complete,mcpCheck,createPoetry,waitPoetry,downloadPoetry};
}
