import http from "node:http";
import {worker} from "./worker.js";
import {planManualInstagramStory,notifyManualInstagramStory} from "./manual-instagram-story.js";
import {appendArticleLink,createBufferPublisher} from "./buffer-publisher.js";
import crypto from "node:crypto";
import {readFile,writeFile,mkdtemp,rm,stat} from "node:fs/promises";
import {createReadStream,createWriteStream} from "node:fs";
import {pipeline} from "node:stream/promises";
import {Readable} from "node:stream";
import {tmpdir} from "node:os";
import {join} from "node:path";
import {spawn} from "node:child_process";
import ffmpegPath from "ffmpeg-static";
import Redis from "ioredis";
import {isExistingRender} from "./render-status.js";
import {poetryRenderAudio} from "./poetry-render-audio.js";
import {createPilot as createSunoPilot} from "./experiments/suno-render-pilot.js";
import {parseReviewRequest,poemDigest,reviewGate,reviewMessages,reviewKeyboard,reviewRead,reviewWrite} from "./poetry-editorial-review.js";

const PORT=process.env.PORT||10000;
const BASE=(process.env.FNS_BASE_URL||"https://fuoconero.com").replace(/\/$/,"");
const REST="/wp-json/fuoconero-social/v2";
const SIGN="/fuoconero-social/v2";
const GENERIC_ARCHIVE_MUSIC_ID="1Tf5mgp47tL7Gx1DB_yh0j39p06xIl62B"; // Existing Fuoconero Rock backing track.
const genericArchivePending=new Set();
const CATEGORY_LIBRARY={
  "ani-male":"animale",
  "fisica-mente":"fisicamente",
  "natural-mente":"naturalmente",
  "il-mondo-visto-dal-nero":"mondo",
  "poesie":"poesie",
  "canzoni":"canzoni",
  "dossier-fuoconero":"dossier"
};


function json(res,status,data){res.writeHead(status,{"content-type":"application/json; charset=utf-8"});res.end(JSON.stringify(data));}
function body(req){return new Promise((resolve,reject)=>{let s="";req.on("data",c=>{s+=c;if(s.length>2_000_000)req.destroy();});req.on("end",()=>resolve(s));req.on("error",reject);});}
function auth(method,signRoute,raw){
 const key=process.env.FNS_KEY, secret=process.env.FNS_SECRET;
 if(!key||!secret) throw new Error("FNS credentials not configured");
 if(!/^[0-9a-fA-F]{64}$/.test(secret)) throw new Error("FNS_SECRET must be 64 hex chars");
 const ts=Math.floor(Date.now()/1000).toString(), nonce=crypto.randomBytes(16).toString("hex");
 const hash=crypto.createHash("sha256").update(raw).digest("hex");
 const canonical=[BASE,method,signRoute,ts,nonce,hash].join("\n");
 const sig=crypto.createHmac("sha256",Buffer.from(secret,"hex")).update(canonical).digest("hex");
 return {"Content-Type":"application/json","X-FNS-Key":key,"X-FNS-Timestamp":ts,"X-FNS-Nonce":nonce,"X-FNS-Signature":sig};
}
function officialPoetryEnabled(){return process.env.FNS_SUNO_POETRY_PROVIDER==="official";}
function officialPoetryClient(){return createSunoPilot({redis:redisState,secret:process.env.FNS_SECRET});}
async function sunoCredits(){
 const apiKey=process.env.SUNO_API_KEY;
 if(!apiKey) throw new Error("SUNO_API_KEY not configured");
 const r=await fetch("https://api.aimusicapi.ai/api/v1/get-credits",{
  headers:{Authorization:"Bearer "+apiKey},
  signal:AbortSignal.timeout(30000)
 });
 let data;try{data=await r.json();}catch{data={};}
 if(!r.ok) throw new Error("AI Music API credits check failed HTTP "+r.status);
 return data;
}
async function sunoCreateMusic({title,prompt,tags,mv="chirp-v6"}){
 const apiKey=process.env.SUNO_API_KEY;
 if(!apiKey) throw new Error("SUNO_API_KEY not configured");
 const safeTitle=String(title||"Fuoconero").replace(/\s+/g," ").trim().slice(0,79);
 const payload={task_type:"create_music",custom_mode:true,mv,title:safeTitle,prompt,tags};
 const r=await fetch("https://api.aimusicapi.ai/api/v1/sonic/create",{
  method:"POST",
  headers:{Authorization:"Bearer "+apiKey,"Content-Type":"application/json"},
  body:JSON.stringify(payload),
  signal:AbortSignal.timeout(30000)
 });
 let data;try{data=await r.json();}catch{data={};}
 if(!r.ok||!data?.task_id) throw new Error("AI Music API create failed HTTP "+r.status+": "+JSON.stringify(data).slice(0,500));
 return data;
}
async function sunoTask(taskId){
 const apiKey=process.env.SUNO_API_KEY;
 if(!apiKey) throw new Error("SUNO_API_KEY not configured");
 const r=await fetch("https://api.aimusicapi.ai/api/v1/sonic/task/"+encodeURIComponent(taskId),{
  headers:{Authorization:"Bearer "+apiKey},
  signal:AbortSignal.timeout(30000)
 });
 let data;try{data=await r.json();}catch{data={};}
 if(!r.ok&&r.status!==202) throw new Error("AI Music API task failed HTTP "+r.status);
 return {status:r.status,data};
}
async function verifySunoApi(){
 if(!process.env.SUNO_API_KEY){console.log("SUNO API not configured");return;}
 try{
  const data=await sunoCredits();
  console.log("SUNO API ready credits="+String(data?.credits??"?")+" extra="+String(data?.extra_credits??0));
 }catch(e){console.error("SUNO API check failed",e.message);}
}

async function forward(req,path,raw){
 const headers={"Content-Type":"application/json"};
 for(const name of ["X-FNS-Key","X-FNS-Timestamp","X-FNS-Nonce","X-FNS-Signature"]){
  const value=req.headers[name.toLowerCase()];
  if(typeof value!=="string"||!value||value.length>160) return {status:401,data:{error:"authentication_required"}};
  headers[name]=value;
 }
 // Preserve caller identity, raw body and signature. WordPress validates HMAC,
 // host/route binding, timestamp, durable nonce, scopes and rate limit.
 const r=await fetch(BASE+REST+path,{method:req.method,headers,body:req.method==="GET"?undefined:raw,signal:AbortSignal.timeout(90000),redirect:"error"});
 let data;try{data=await r.json();}catch{data={error:"invalid_upstream_response"};}
 return {status:r.status,data};
}
async function wp(method,path,payload){
 const raw=payload===undefined?"":JSON.stringify(payload), restRoute=REST+path, signRoute=SIGN+path;
 const r=await fetch(BASE+restRoute,{method,headers:auth(method,signRoute,raw),body:method==="GET"?undefined:raw,signal:AbortSignal.timeout(180000),redirect:"error"});
 const t=await r.text(); let data; try{data=JSON.parse(t)}catch{data={raw:t}};
 return {status:r.status,data};
}
function yesNo(value, fallback="no"){
 if(value===true||value==="yes") return "yes";
 if(value===false||value==="no") return "no";
 return fallback;
}
const sleep=ms=>new Promise(resolve=>setTimeout(resolve,ms));
function allDestinationsSucceeded(job){
 const d=Array.isArray(job?.destinations)?job.destinations:[];
 return d.length>0 && d.every(x=>x?.status==='success');
}
async function noteInstagramCooldownFromJob(jobData){
 const destinations=Array.isArray(jobData?.destinations)?jobData.destinations:[];
 const hit=destinations.find(x=>/^ig_/.test(String(x?.target||""))&&x?.status==="error"&&/2207042|performing too many actions/i.test(String(x?.detail||"")));
 if(!hit)return false;
 const state=await autoState();
 const now=Date.now(),until=now+3*60*60*1000;
 const previous=Number(state.instagram_cooldown_until)||0;
 state.instagram_cooldown_until=Math.max(previous,until);
 state.instagram_cooldown_reason="Meta 2207042: User is performing too many actions";
 const shouldNotify=previous<=now;
 await saveAutoState(state);
 console.warn("INSTAGRAM cooldown active until",new Date(state.instagram_cooldown_until).toISOString(),hit.detail);
 if(shouldNotify)await telegramNotify("⏸️ Fuoconero Social\nInstagram messo automaticamente in pausa per 3 ore: Meta sta rispondendo 2207042 (troppe azioni). Facebook e YouTube continueranno normalmente.");
 return true;
}
async function targetsRespectingInstagramCooldown(targets=[]){
 const original=Array.isArray(targets)?targets.filter(Boolean):[];
 if(!original.some(t=>/^ig_/.test(t)))return original;
 const state=await autoState();
 const until=Number(state.instagram_cooldown_until)||0;
 if(until<=Date.now())return original;
 const filtered=original.filter(t=>!/^ig_/.test(t));
 console.log("INSTAGRAM cooldown skip",new Date(until).toISOString(),"targets",JSON.stringify(original),"->",JSON.stringify(filtered));
 return filtered;
}
function verifiedAccountsForTargets(prepData,targets=[]){
 const snapshot=prepData?.payload?.accounts;
 const accounts=snapshot?.accounts;
 if(!snapshot||!Number(snapshot.checked_at)||!accounts||Array.isArray(accounts)) return {ok:false,missing:["verification"]};
 const required=new Set();
 for(const t of targets||[]){
  if(/^ig_/.test(t))required.add("instagram");
  else if(/^fb_/.test(t))required.add("facebook");
  else if(t==="youtube_short")required.add("youtube");
 }
 const missing=[...required].filter(name=>accounts?.[name]?.ok!==true);
 return {ok:missing.length===0,missing,checked_at:Number(snapshot.checked_at)||0};
}
async function ensureFreshSocialConnections(targets=[]){
 const now=Math.floor(Date.now()/1000);
 const diag=await wp("GET","/reel-maker/diagnostics");
 let snapshot=diag.status===200?diag.data?.connections:null;
 let verified=verifiedAccountsForTargets({payload:{accounts:snapshot}},targets);
 const age=verified.checked_at?Math.max(0,now-verified.checked_at):Infinity;
 if(verified.ok&&age<20*60*60)return snapshot;
 const refreshed=await wp("POST","/connections/check",{});
 console.log("CONNECTIONS refresh",refreshed.status,JSON.stringify(refreshed.data));
 if(refreshed.status<200||refreshed.status>=300){
  throw new Error("social verification refresh failed HTTP "+refreshed.status);
 }
 snapshot=refreshed.data;
 verified=verifiedAccountsForTargets({payload:{accounts:snapshot}},targets);
 if(!verified.ok){
  throw new Error("social verification failed: "+(verified.missing.join(",")||"verification"));
 }
 return snapshot;
}
let publishWorkerTickBusy=false;
let lastPublishWorkerTickAt=0;
async function safePublishWorkerTick(label=""){
 if(publishWorkerTickBusy){
  console.log("PUBLISH tick deferred busy",label);
  return {status:202,data:{deferred:true,reason:"busy"}};
 }
 publishWorkerTickBusy=true;
 try{
  const minGap=15000;
  const wait=Math.max(0,minGap-(Date.now()-lastPublishWorkerTickAt));
  if(wait)await sleep(wait);
  const tick=await wp("POST","/publish-worker/tick",{});
  lastPublishWorkerTickAt=Date.now();
  console.log("PUBLISH tick safe",label,tick.status,JSON.stringify(tick.data));
  if(tick.status===429)console.warn("PUBLISH tick rate limited; leaving approved jobs for backoff",label);
  return tick;
 }finally{publishWorkerTickBusy=false;}
}
// Only a confirmed, successful Instagram destination can trigger the sticker alert.
function instagramStoryLink(destination){
 const fallback="https://www.instagram.com/stories/fuoconero/";
 try{
  const u=new URL(String(destination?.result_url||""));
  if(u.protocol==="https:"&&["instagram.com","www.instagram.com"].includes(u.hostname)&&!u.username&&!u.password&&/^\/stories\/fuoconero\/\d+\/?$/i.test(u.pathname)){
   return {url:u.origin+u.pathname,exact:true};
  }
 }catch{}
 return {url:fallback,exact:false};
}
async function notifyPublishedInstagramStory(destination,meta){
 const story=instagramStoryLink(destination);
 const url=meta.articleUrl;
 if(!url)return false;
 const publishedAt=Number(destination.updated_at);
 const age=publishedAt>0?Math.max(0,Date.now()-publishedAt*1000):null;
 const timing=age!==null&&age>=15*60*1000
  ?"⚠️ La finestra di modifica potrebbe essere già scaduta: verifica nell’app."
  :"⏳ Apri subito: Instagram consente modifiche entro 15 minuti dalla pubblicazione, se disponibili sul tuo account.";
 const msg=["✅ Fuoconero — Story Instagram pubblicata",String(meta.title||"Fuoconero"),"",story.exact?"Apri direttamente questa storia.":"Link esatto non restituito da Instagram: apri le tue storie e seleziona quella indicata.",timing,"","Copia il link e aggiungi l’adesivo Link: ",url,"","Testo adesivo: Leggi su Fuoconero","Se non puoi modificare la storia, puoi recuperare il video e, se necessario, sostituirla manualmente."].join("\n");
 const keyboard=[[{text:story.exact?"📱 APRI QUESTA STORIA":"📱 APRI LE TUE STORIE",url:story.url}],[{text:"📋 COPIA LINK ARTICOLO",copy_text:{text:url}}],[{text:"🔗 APRI ARTICOLO",url}]];
 if(meta.storyDriveId)keyboard.push([{text:"⬇️ VIDEO DI RISERVA",url:"https://drive.google.com/uc?export=download&id="+encodeURIComponent(meta.storyDriveId)}]);
 // Telegram copy_text is limited to 256 characters; retain plain text and link for long URLs.
 if(url.length>256)keyboard.splice(1,1);
 let sent=await telegramNotify(msg,keyboard);
 if(!sent)sent=await telegramNotify(msg,keyboard.filter(row=>!row.some(button=>button.copy_text)));
 return sent;
}
async function cleanupPublishedJob(jobId,storageId,meta={}){
 if(!jobId||!storageId)return false;
 // Meta can confirm publication more than an hour after accepting the upload.
 // 241 checks at 15s + 240*30s give at least a two-hour window.
 // A definitive destination error still exits immediately; no upload is retried.
 const maxConfirmationChecks=241;
 let storyNoticeSent=false;
 let storyFallbackSent=false;
 async function checkStoryNotice(destinations){
  if(!meta.storyPlan||meta.notify===false)return;
  const ig=destinations.find(x=>x.target==="ig_story");
  if(ig?.status==="success"&&!storyNoticeSent){
   try{
    storyNoticeSent=await notifyPublishedInstagramStory(ig,meta);
   }catch(e){console.warn("IG story sticker notification failed",jobId,e.message);}
  }else if(ig?.status==="error"&&!storyFallbackSent){
   try{
    storyFallbackSent=await notifyManualInstagramStory({redis:redisState(),renderJobId:meta.renderJobId,plan:meta.storyPlan,notify:telegramNotify});
   }catch(e){console.warn("IG story manual fallback failed",jobId,e.message);}
  }
 }
 console.log("CLEANUP confirmation window",jobId,"at least 120 minutes");
 for(let attempt=0;attempt<maxConfirmationChecks;attempt++){
  await sleep(attempt===0?15000:30000);
  const job=await wp("GET","/jobs/"+encodeURIComponent(jobId));
  if(job.status===429){console.warn("CLEANUP status rate limited",jobId);continue;}
  if(job.status!==200){console.warn("CLEANUP status unavailable",jobId,job.status);continue;}
  const destinations=Array.isArray(job.data?.destinations)?job.data.destinations:[];
  // Do not wait for Facebook or the media cleanup grace period to alert the owner.
  await checkStoryNotice(destinations);
  if(destinations.some(x=>x?.status==='error')){
   const ig=destinations.find(x=>x.target==="ig_story");
   if(meta.storyPlan&&ig&&!["success","error"].includes(ig.status))continue;
   await noteInstagramCooldownFromJob(job.data);
   console.warn("CLEANUP retained after publication error",jobId);
   if(meta.notify!==false)await telegramNotify("⚠️ Fuoconero Social\\nPubblicazione incompleta: "+(meta.title||jobId)+" ("+(meta.kind||"media")+").\\nIl file resta su Drive.");
   return false;
  }
  if(!allDestinationsSucceeded(job.data)){
   const destinations=Array.isArray(job.data?.destinations)?job.data.destinations:[];
   const hasQueued=destinations.length===0||destinations.some(x=>x?.status==="queued");
   if(hasQueued&&attempt%2===0)void safePublishWorkerTick("cleanup-"+jobId);
   continue;
  }
  // Keep successful media alive briefly: another confirmed attempt may still
  // be finishing against the same storage reference. Cleanup is allowed only
  // after a second success check at the end of the stabilization window.
  const cleanupGraceMs=Math.max(60000,Number(process.env.FNS_CLEANUP_GRACE_MS)||5*60*1000);
  console.log("CLEANUP success confirmed; holding media before cleanup",jobId,cleanupGraceMs);
  await sleep(cleanupGraceMs);
  const stable=await wp("GET","/jobs/"+encodeURIComponent(jobId));
  if(stable.status!==200||!allDestinationsSucceeded(stable.data)){
   console.warn("CLEANUP cancelled after stabilization recheck",jobId,stable.status,JSON.stringify(stable.data?.destinations||[]));
   if(meta.notify!==false)await telegramNotify("⚠️ Fuoconero Social\\nPubblicazione non ancora stabile per "+(meta.title||jobId)+". Il file resta su Drive.");
   return false;
  }
  await checkStoryNotice(stable.data.destinations||[]);
  if(meta.notify!==false){
   const channelNames={ig_reel:"Instagram",ig_story:"Instagram",fb_reel:"Facebook",fb_story:"Facebook",youtube_short:"YouTube"};
   const channels=[...new Set((stable.data.destinations||[]).filter(x=>x.status==="success").map(x=>channelNames[x.target]||x.target).filter(Boolean))];
   const published=(stable.data.destinations||[]).filter(x=>x.status==="success");
   let message="✅ Fuoconero Social\n"+(meta.kind==="story"?"Story":"Reel")+" pubblicat"+(meta.kind==="story"?"a":"o")+": "+(meta.title||"Fuoconero")+"\n"+channels.join(", ");
   const keyboard=[];
   const article=meta.articleUrl;
   if(article&&published.some(x=>x.target==="fb_story")){
    message+="\n\nFacebook: il link si aggiunge durante la creazione in Meta Business Suite. La storia automatica è già pubblicata: non ricondividerla senza verificare, per evitare doppioni.";
    keyboard.push([{text:"📘 META BUSINESS SUITE",url:"https://business.facebook.com/latest/"}]);
    if(meta.keepDrive&&meta.storyDriveId)keyboard.push([{text:"⬇️ VIDEO STORY",url:"https://drive.google.com/uc?export=download&id="+encodeURIComponent(meta.storyDriveId)}]);
   }
   if(article&&published.some(x=>x.target==="youtube_short")){
    message+="\n\nYouTube: i link nelle descrizioni Shorts non sono cliccabili. Usa il link del profilo del canale; verificane la presenza in YouTube Studio.";
    keyboard.push([{text:"▶️ YOUTUBE STUDIO",url:"https://studio.youtube.com/"}]);
   }
   if(article&&keyboard.length){
    message+="\n\nArticolo: "+article;
    if(article.length<=256)keyboard.push([{text:"📋 COPIA LINK ARTICOLO",copy_text:{text:article}}]);
    keyboard.push([{text:"🔗 APRI ARTICOLO",url:article}]);
   }
   let sent=await telegramNotify(message,keyboard);
   if(!sent&&keyboard.some(row=>row.some(button=>button.copy_text)))await telegramNotify(message,keyboard.filter(row=>!row.some(button=>button.copy_text)));
  }
  if(meta.kind==="reel"){
   const arc=await wp("POST","/storage/archive-tiktok",{request_id:"archive-tiktok-"+jobId,storage_id:storageId});
   console.log("CLEANUP TikTok archive",jobId,arc.status,JSON.stringify(arc.data));
   if(arc.status<200||arc.status>=300||arc.data?.archived!==true){
    console.warn("CLEANUP TikTok archive failed; retained in temporary Drive folder",jobId,storageId);
    if(meta.notify!==false)await telegramNotify("⚠️ Fuoconero Social\\nReel pubblicato, ma non sono riuscito a spostarlo nella cartella TikTok. Il file resta nei temporanei — "+(meta.title||jobId)+".");
    return false;
   }
   if(meta.notify!==false)await telegramNotify("📦 Fuoconero Social\\nReel spostato in “TikTok - Da pubblicare” — "+(meta.title||jobId)+".");
   return true;
  }
  if(meta.kind==="story"&&meta.keepDrive){
   console.log("CLEANUP retained for manual Instagram Story",jobId);
   return true;
  }
  const del=await wp("POST","/storage/delete",{request_id:"cleanup-"+jobId,storage_id:storageId});
  console.log("CLEANUP result",jobId,del.status,JSON.stringify(del.data));
  if(del.status<200||del.status>=300){
   await telegramNotify("⚠️ Fuoconero Social\\nPubblicazione riuscita, ma non sono riuscito a eliminare il file temporaneo da Drive: "+(meta.title||jobId)+".");
   return false;
  }
  if(meta.notify!==false)await telegramNotify("🧹 Fuoconero Social\\nCleanup completato: Story eliminata da Drive — "+(meta.title||jobId)+".");
  return true;
 }
 console.warn("CLEANUP retained after timeout",jobId);
 if(meta.notify!==false)await telegramNotify("⚠️ Fuoconero Social\\nDopo almeno due ore manca ancora la conferma finale di uno o più social per "+(meta.title||jobId)+". Il file resta su Drive.");
 return false;
}

const scheduledTimers=new Map();
function findDriveFileId(output,kind){
 const roots=[output?.[kind],output?.outputs?.[kind],output?.data?.[kind],output?.data?.outputs?.[kind]];
 for(const x of roots){
  const id=x?.drive_file_id||x?.drive?.file_id||x?.file_id;
  if(typeof id==="string"&&id)return id;
 }
 return null;
}
function findStorageId(output,kind){
 const roots=[output?.[kind],output?.outputs?.[kind],output?.data?.[kind],output?.data?.outputs?.[kind]];
 for(const x of roots){
  const id=x?.storage_id;
  if(typeof id==="string"&&id)return id;
 }
 return null;
}
async function prepareAndConfirmScheduled(spec,driveFileId,suffix,existingStorageId=""){
 const id=spec.id+"-"+suffix;
 const targets=await targetsRespectingInstagramCooldown(spec.targets||[]);
 if(spec.storyPlan&&(spec.targets||[]).includes("ig_story")&&!targets.includes("ig_story")){
  try{await notifyManualInstagramStory({redis:redisState(),renderJobId:spec.render_job_id,plan:spec.storyPlan,notify:telegramNotify});}
  catch(e){console.warn("IG story cooldown manual fallback failed",id,e.message);}
 }
 if(!targets.length){
  console.log("SCHEDULE skipped: all requested targets are in cooldown",id);
  await telegramNotify("⏸️ Fuoconero Social\n"+(suffix==="story"?"Story":"Reel")+" non inviato: Instagram è ancora in pausa temporanea. "+(spec.title||""));
  return null;
 }
 await ensureFreshSocialConnections(targets);
 let storageId=String(existingStorageId||"");
 if(storageId){
  console.log("SCHEDULE using render storage",id,storageId);
 }else{
  const st=await wp("POST","/storage/drive",{request_id:"drive-"+id,drive_file_id:driveFileId});
  console.log("SCHEDULE storage",id,st.status,JSON.stringify(st.data));
  if(st.status<200||st.status>=300||!st.data?.storage_id)throw new Error("storage import failed "+id+" HTTP "+st.status+" "+JSON.stringify(st.data));
  storageId=st.data.storage_id;
 }
 let prep=await wp("POST","/prepare",{
  request_id:"prepare-"+id,storage_id:storageId,title:String(spec.title||"Fuoconero").slice(0,100),
  caption:spec.caption||"",facebook_caption:spec.facebook_caption||spec.caption||"",
  targets,youtube_privacy:spec.youtube_privacy||"public",
  made_for_kids:yesNo(spec.made_for_kids),synthetic_media:yesNo(spec.synthetic_media)
 });
 console.log("SCHEDULE prepare",id,prep.status,JSON.stringify(prep.data));
 // Render storage references can expire while a scheduled item waits in queue.
 // If /prepare rejects the cached storage_id, recover from the durable Drive file
 // instead of retrying forever with the same dead reference.
 const staleStorage=prep.status===400&&driveFileId&&/Riferimento video scaduto o assente/i.test(String(prep.data?.message||""));
 if(staleStorage){
  console.warn("SCHEDULE stale render storage; reimporting from Drive",id,storageId,driveFileId);
  const st=await wp("POST","/storage/drive",{request_id:"drvrec-"+String(spec.id||id).replace(/[^a-zA-Z0-9_-]/g,"").slice(-48)+"-"+Date.now().toString(36),drive_file_id:driveFileId});
  console.log("SCHEDULE storage recovery",id,st.status,JSON.stringify(st.data));
  if(st.status<200||st.status>=300||!st.data?.storage_id){
   const missingDriveMp4=st.status===400&&/file deve essere un MP4 nella cartella Video temporanei/i.test(String(st.data?.message||""));
   if(missingDriveMp4)throw new Error("media source expired "+id);
   throw new Error("storage recovery failed "+id+" HTTP "+st.status+" "+JSON.stringify(st.data));
  }
  storageId=st.data.storage_id;
  prep=await wp("POST","/prepare",{
   request_id:"prprec-"+String(spec.id||id).replace(/[^a-zA-Z0-9_-]/g,"").slice(-48)+"-"+Date.now().toString(36),storage_id:storageId,title:String(spec.title||"Fuoconero").slice(0,100),
   caption:spec.caption||"",facebook_caption:spec.facebook_caption||spec.caption||"",
   targets,youtube_privacy:spec.youtube_privacy||"public",
   made_for_kids:yesNo(spec.made_for_kids),synthetic_media:yesNo(spec.synthetic_media)
  });
  console.log("SCHEDULE prepare recovery",id,prep.status,JSON.stringify(prep.data));
 }
 if(prep.status<200||prep.status>=300||!prep.data?.job_id)throw new Error("prepare failed "+id);
 if(prep.data?.status!=="prepared"||!prep.data?.digest)throw new Error("prepared job unavailable "+id);
 // WordPress /prepare + /confirm remain the authoritative publication gate.
 // Do not require the optional accounts snapshot here: current plugin versions may
 // return accounts:[]/checked_at:0 even when the configured publishers are usable.
 if(process.env.FNS_ALLOW_CONFIRM!=="1")throw new Error("FNS_ALLOW_CONFIRM is disabled");
 const conf=await wp("POST","/jobs/"+encodeURIComponent(prep.data.job_id)+"/confirm",{confirmed:true,digest:prep.data.digest});
 console.log("SCHEDULE confirm",id,conf.status,JSON.stringify(conf.data));
 if(conf.status<200||conf.status>=300)throw new Error("confirm failed "+id);
 const tick=await safePublishWorkerTick(id);
 if(tick.status<200||tick.status>=300){
  // The publication job is already confirmed at this point. Never rebuild the
  // whole Reel/Story package because a worker kick was rate-limited: doing so
  // can duplicate the destinations that have already succeeded.
  console.warn("SCHEDULE publish kick deferred after confirm",id,tick.status);
 }
 await sleep(3000);
 const postTick=await wp("GET","/jobs/"+encodeURIComponent(prep.data.job_id));
 if(postTick.status===429){
  console.warn("SCHEDULE status rate limited after confirm",id);
 }else if(postTick.status!==200||!allDestinationsSucceeded(postTick.data)){
  console.warn("SCHEDULE publication pending after confirm",id,postTick.status,JSON.stringify(postTick.data?.destinations||[]));
 }
 const finalStorageId=conf.data?.payload?.storage_id||prep.data?.payload?.storage_id||storageId;
 if(finalStorageId)void cleanupPublishedJob(prep.data.job_id,finalStorageId,{title:spec.title,kind:suffix,notify:true,keepDrive:spec.keep_story_drive===true,storyPlan:suffix==="story"&&targets.includes("ig_story")?spec.storyPlan:null,articleUrl:reelSourceArticleUrl(spec),storyDriveId:driveFileId,renderJobId:spec.render_job_id});
 return prep.data.job_id;
}
function reelSourceArticleUrl(item){
 const candidates=[item?.article_url,item?.articleUrl,item?.post_url,item?.postUrl,item?.permalink,item?.url,item?.link,item?.reel?.article_url,item?.reel?.post_url,item?.reel?.permalink,item?.reel?.url,item?.reel?.link];
 for(const value of candidates){
  if(typeof value!=="string")continue;
  try{const u=new URL(value);if(u.protocol==="https:"&&["fuoconero.com","www.fuoconero.com"].includes(u.hostname)&&!u.username&&!u.password&&!u.port&&(u.pathname!=="/"||/^\d+$/.test(u.searchParams.get("p")||"")))return u.toString();}catch{}
 }
 return null;
}
function reelTextForArticle(item){
 const url=reelSourceArticleUrl(item);
 if(!url)return null; // Never publish a home-page URL as though it were the article.
 const title=String(item?.title||item?.reel?.title||"Nuovo articolo su Fuoconero").trim();
 const caption=String(item?.reel?.caption||item?.caption||"").replace(/https?:\/\/\S+/g,"").trim();
 const intro=caption?caption.slice(0,Math.max(0,490-url.length-title.length-12)):title;
 const text=(intro||title)+"\n\n🔥 Leggi l’articolo completo: "+url;
 return text.slice(0,500);
}
function reelTextForX(item){
 const url=reelSourceArticleUrl(item);
 if(!url)return null;
 const title=String(item?.title||item?.reel?.title||"Nuovo articolo su Fuoconero").trim();
 const budget=Math.max(0,270-url.length);
 return title.slice(0,budget)+"\n🔥 "+url;
}
async function executeScheduledPublication(item){
 console.log("SCHEDULE execute",item.id,item.render_job_id);
 const attemptId=item.attempt_id||item.id;
 const out=await wp("GET","/reel-maker/render-jobs/"+encodeURIComponent(item.render_job_id)+"/output");
 if(out.status!==200)throw new Error("render output unavailable "+item.id);
 const reelId=findDriveFileId(out.data,"reel"),storyId=findDriveFileId(out.data,"story");
 const reelStorageId=findStorageId(out.data,"reel"),storyStorageId=findStorageId(out.data,"story");
 const explicitKinds=Object.prototype.hasOwnProperty.call(item,"reel")||Object.prototype.hasOwnProperty.call(item,"story");
 const wantsReel=explicitKinds?!!item.reel:!!(reelId||reelStorageId);
 const wantsStory=explicitKinds?!!item.story:!!(storyId||storyStorageId);
 // Resolve the published WordPress permalink when a scheduled render omits it.
 const postId=Number(item.post_id||item.postId||item.reel?.post_id||out.data?.post_id||out.data?.postId);
 if(!reelSourceArticleUrl(item)){
  if(Number.isInteger(postId)&&postId>0){
   try{
    const post=await publishedPostById(postId);
    if(post?.link)item={...item,article_url:post.link};
   }catch(e){console.warn("BUFFER article lookup failed",postId,e.message);}
  }
 }
 const articleUrl=reelSourceArticleUrl(item);
 const shortArticleUrl=Number.isSafeInteger(postId)&&postId>0&&articleUrl?"https://fuoconero.com/?p="+postId:null;
 // Article-based Reel jobs must not silently lose their destination.
 if(wantsReel&&Number.isSafeInteger(postId)&&postId>0&&!articleUrl){
  await telegramNotify("⚠️ Fuoconero: Reel non inviato, permalink articolo non verificato (post "+postId+").");
  throw new Error("Article permalink unavailable for Reel "+item.id);
 }
 if(wantsReel&&!reelId&&!reelStorageId)throw new Error("approved Reel media unavailable "+item.id);
 if(wantsStory&&!storyId&&!storyStorageId)throw new Error("approved Story media unavailable "+item.id);
 if(!wantsReel&&!wantsStory)throw new Error("approved media unavailable "+item.id);
 const storyTargets=item.story?.targets||["ig_story","fb_story"];
 const manualStory=wantsStory?planManualInstagramStory({enabled:item.manual_instagram_story===true,targets:storyTargets,articleUrl:reelSourceArticleUrl(item),driveFileId:storyId,title:item.title,category:item.category}):{manual:false,targets:storyTargets};
 // Prefer automatic Instagram Stories with a prompt to add the Link sticker.
 // Keep manual delivery for cooldowns, existing handoffs and the explicit rollback switch.
 let autoInstagramStory=false;
 if(manualStory.manual&&process.env.FNS_IG_STORY_MANUAL_ONLY!=="1"){
  try{
   const redis=redisState();
   if(redis&&redis.status==="wait")await redis.connect();
   const existingHandoff=redis?await redis.get("fns:manual-ig-story:v1:"+item.render_job_id):"unknown";
   const permitted=await targetsRespectingInstagramCooldown(storyTargets);
   // Explicit owner-authorized recovery of a missing Instagram Story only. Never replay a Reel or Facebook Story.
   const missingStoryRecovery=item.retry_missing_ig_story===true&&!wantsReel&&storyTargets.length===1&&storyTargets[0]==="ig_story";
   autoInstagramStory=(!existingHandoff||missingStoryRecovery)&&permitted.includes("ig_story");
  }catch(e){console.warn("IG story mode check failed; keeping manual mode",e.message);}
 }
 if(manualStory.manual&&!autoInstagramStory)await notifyManualInstagramStory({redis:redisState(),renderJobId:item.render_job_id,plan:manualStory,notify:telegramNotify});
 if(wantsReel&&bufferPublisher.configured&&item.buffer_tiktok!==false){
  try{
   if(!reelId)throw new Error("Buffer: manca il file pubblico Drive del Reel");
   const bufferResult=await bufferPublisher.publish({renderJobId:item.render_job_id,videoUrl:"https://drive.usercontent.google.com/download?id="+encodeURIComponent(reelId)+"&export=download&confirm=t",text:item.reel?.caption||item.caption||item.title||"Fuoconero",poetry:out.data.poetry_publication,articleUrl,shortArticleUrl,aiGenerated:item.synthetic_media==="yes"});
   console.log("BUFFER TikTok result",item.render_job_id,bufferResult.status||"disabled",bufferResult.postId||"",bufferResult.existing?"existing":"new");
   // Inform the owner of the optional native link workflow without claiming a Buffer ID is a TikTok video URL.
   const article=reelSourceArticleUrl(item);
   if(article&&bufferResult.postId&&!bufferResult.existing){
    const status=bufferResult.status==="sent"?"Video confermato da Buffer.":"Video inviato a Buffer: attendi la conferma prima di modificarlo.";
    const msg=["🎵 Fuoconero — TikTok",String(item.title||"Fuoconero"),status,"Se il tuo account mostra Aggiungi link / Destination Link, puoi collegare il video all’articolo dopo la pubblicazione. Altrimenti usa il link del profilo. Nessuna seconda pubblicazione automatica.",article].join("\n");
    const keys=[[{text:"🎵 APRI PROFILO TIKTOK",url:"https://www.tiktok.com/@fuoconero78"}],[{text:"🔗 APRI ARTICOLO",url:article}]];
    if(article.length<=256)keys.push([{text:"📋 COPIA LINK ARTICOLO",copy_text:{text:article}}]);
    let sent=await telegramNotify(msg,keys);
    if(!sent&&keys.length===3)await telegramNotify(msg,keys.slice(0,2));
   }
  }catch(e){console.warn("BUFFER TikTok failed; other destinations continue",item.render_job_id,e.message);}
 }
 if(wantsReel){
  const reelSpec={...item,...item.reel,id:attemptId,targets:item.reel?.targets||["ig_reel","fb_reel","youtube_short"]};
  if(articleUrl){
   reelSpec.caption=appendArticleLink(reelSpec.caption||reelSpec.title||"Fuoconero",articleUrl,2200,shortArticleUrl);
   reelSpec.facebook_caption=appendArticleLink(reelSpec.facebook_caption||reelSpec.caption,articleUrl,2200,shortArticleUrl);
  }
  await prepareAndConfirmScheduled(reelSpec,reelId,"reel",reelStorageId);
 }
 const finalStoryTargets=autoInstagramStory?storyTargets:manualStory.targets;
 if(wantsStory&&finalStoryTargets.length)await prepareAndConfirmScheduled({...item,...item.story,id:attemptId,targets:finalStoryTargets,keep_story_drive:manualStory.manual,storyPlan:autoInstagramStory?manualStory:null},storyId,"story",storyStorageId);
 console.log("SCHEDULE complete",item.id);
}
function schedulePublicationItem(item){
 if(!item?.id||!item?.render_job_id||!item?.publish_at||!item?.title)return false;
 const when=Date.parse(item.publish_at);if(!Number.isFinite(when))return false;
 const run=()=>executeScheduledPublication(item).catch(e=>console.error("SCHEDULE failed",item.id,e.message));
 const delay=Math.max(0,when-Date.now());
 const t=setTimeout(run,delay);scheduledTimers.set(item.id,t);
 console.log("SCHEDULE queued",item.id,item.publish_at,"in_ms",delay);
 return true;
}
function keepScheduledServiceAwake(){
 // AutoReel also depends on this process staying alive: keep the free Render
 // instance warm even when there are no scheduled social publications.
 const url=process.env.RENDER_EXTERNAL_URL||process.env.FNS_SELF_URL||"https://fuoconero-social-bridge.onrender.com";
 if(url)fetch(url.replace(/\/$/,"")+"/health",{signal:AbortSignal.timeout(15000)}).catch(()=>{});
}
setInterval(keepScheduledServiceAwake,240000).unref();


async function telegramChatId(){
 if(telegramKnownChatId)return telegramKnownChatId;
 try{const st=await autoState();if(st?.telegram_chat_id){telegramKnownChatId=String(st.telegram_chat_id);console.log("TELEGRAM chat restored");return telegramKnownChatId;}}catch(e){console.warn("TELEGRAM chat restore failed",e.message);}
 const token=process.env.FNS_TELEGRAM_BOT_TOKEN;if(!token)return null;
 try{
  const r=await fetch("https://api.telegram.org/bot"+token+"/getUpdates",{signal:AbortSignal.timeout(15000)});
  const j=await r.json();const updates=Array.isArray(j?.result)?j.result:[];
  for(let i=updates.length-1;i>=0;i--){const id=updates[i]?.message?.chat?.id||updates[i]?.callback_query?.message?.chat?.id;if(id){telegramKnownChatId=String(id);try{const st=await autoState();st.telegram_chat_id=telegramKnownChatId;await saveAutoState(st);console.log("TELEGRAM chat persisted");}catch(e){console.warn("TELEGRAM chat persist failed",e.message);}return telegramKnownChatId;}}
 }catch(e){console.warn("TELEGRAM chat lookup failed",e.message);}
 return null;
}
async function telegramNotify(message,inlineKeyboard=null){
 const token=process.env.FNS_TELEGRAM_BOT_TOKEN;if(!token)return false;
 // Older callers stored literal "\\n" sequences. Normalize them so Telegram
 // renders real line breaks instead of showing backslash-n in the message.
 message=String(message??"").replace(/\\\\n/g,"\n");
 const chatId=process.env.FNS_TELEGRAM_CHAT_ID||await telegramChatId();
 if(!chatId){console.warn("TELEGRAM no chat id — send /start to the bot");return false;}
 try{
  const body={chat_id:chatId,text:message,disable_web_page_preview:true};
  if(Array.isArray(inlineKeyboard)&&inlineKeyboard.length)body.reply_markup={inline_keyboard:inlineKeyboard};
  const r=await fetch("https://api.telegram.org/bot"+token+"/sendMessage",{
   method:"POST",headers:{"content-type":"application/json"},
   body:JSON.stringify(body),
   signal:AbortSignal.timeout(15000)
  });
  if(!r.ok){console.warn("TELEGRAM send failed",r.status);return false;}
  console.log("TELEGRAM notification sent");return true;
 }catch(e){console.warn("TELEGRAM send failed",e.message);return false;}
}
async function telegramSend(chatId,message,inlineKeyboard=null){
 const token=process.env.FNS_TELEGRAM_BOT_TOKEN;if(!token||!chatId)return false;
 try{
  const body={chat_id:chatId,text:String(message??""),disable_web_page_preview:true};
  if(Array.isArray(inlineKeyboard)&&inlineKeyboard.length)body.reply_markup={inline_keyboard:inlineKeyboard};
  const r=await fetch("https://api.telegram.org/bot"+token+"/sendMessage",{method:"POST",headers:{"content-type":"application/json"},body:JSON.stringify(body),signal:AbortSignal.timeout(15000)});
  if(!r.ok)console.warn("TELEGRAM direct send failed",r.status);
  return r.ok;
 }catch(e){console.warn("TELEGRAM direct send failed",e.message);return false;}
}

function editorialReviewRequired(){return process.env.FNS_POETRY_REVIEW_REQUIRED==="1";}
function editorialOwner(chat,from,type){
 const owner=String(process.env.FNS_TELEGRAM_CHAT_ID||"");
 return Boolean(owner&&String(chat)===owner&&String(from)===owner&&type==="private");
}
async function sendEditorialReview(rec){
 const owner=String(process.env.FNS_TELEGRAM_CHAT_ID||"");
 if(!owner)return false;
 const messages=reviewMessages(rec);
 for(let i=0;i<messages.length;i++){
  const sent=await telegramSend(owner,messages[i],i===messages.length-1?reviewKeyboard(rec.id):null);
  if(!sent)return false;
 }
 await reviewWrite(redisState(),{type:"sent",id:rec.id,now:Date.now()});
 console.log("POETRY_REVIEW delivered",rec.post_id,rec.id);
 return true;
}
async function importEditorialReview(raw=process.env.FNS_POETRY_REVIEW_REQUEST){
 if(!editorialReviewRequired()||!raw)return;
 if(!process.env.FNS_TELEGRAM_CHAT_ID)throw new Error("Editorial review owner chat not configured");
 const proposal=parseReviewRequest(raw);
 const state=await reviewRead(redisState());
 if(state.records[proposal.id]){
  console.log("POETRY_REVIEW known",proposal.post_id,proposal.id,state.records[proposal.id].status);
  return;
 }
 const post=await publishedPostById(proposal.post_id);
 if(!post||!Array.isArray(post.categories)||!post.categories.includes(14831))throw new Error("Editorial review requires published poem");
 const original=await publishedPoemText(proposal.post_id,{strict:true});
 if(!original||poemDigest(original)!==proposal.original_hash)throw new Error("Editorial review original text mismatch or ambiguous poem");
 const saved=await reviewWrite(redisState(),{type:"submit",proposal:{...proposal,title:String(post.title).slice(0,200),link:post.link},now:Date.now()});
 console.log("POETRY_REVIEW import",proposal.post_id,proposal.id,saved.result);
 if(saved.result==="submitted"&&!await sendEditorialReview(saved.state.records[proposal.id]))console.warn("POETRY_REVIEW delivery unconfirmed",proposal.post_id,proposal.id);
 return saved.result;
}
let editorialInboxBusy=false,editorialInboxReady=false,editorialInboxHandled="";
async function editorialInboxTick(){
 const key=process.env.FNS_POETRY_INBOX_KEY;
 if(!editorialReviewRequired()||!key||editorialInboxBusy)return;
 editorialInboxBusy=true;
 try{
  if(!/^[a-f0-9]{64}$/.test(key))throw new Error("invalid inbox configuration");
  const response=await fetch(BASE+"/wp-json/fns-poetry-inbox/v1/read",{
   method:"POST",headers:{"X-FNS-Poetry-Inbox-Key":key,"Content-Type":"application/json","Cache-Control":"no-store"},
   body:"{}",redirect:"error",signal:AbortSignal.timeout(20000)
  });
  if(!response.ok)throw new Error("inbox HTTP "+response.status);
  const {payload}=await response.json();
  if(typeof payload!=="string"||payload.length>60000||!(payload==="EMPTY"||/^[A-Za-z0-9+/]+={0,2}$/.test(payload)))throw new Error("invalid inbox response");
  if(!editorialInboxReady){console.log("POETRY_REVIEW inbox ready");editorialInboxReady=true;}
  if(payload==="EMPTY"||payload===editorialInboxHandled)return;
  const raw=Buffer.from(payload,"base64").toString("utf8");
  const result=await importEditorialReview(raw);
  if(result!=="busy")editorialInboxHandled=payload;
 }catch(e){console.warn("POETRY_REVIEW inbox failed",/^inbox HTTP [0-9]{3}$/.test(e.message)?e.message:"validation or transport error");}
 finally{editorialInboxBusy=false;}
}
setInterval(()=>void editorialInboxTick(),60*1000).unref();
async function editorialReviewMessage(chat,text){
 const state=await reviewRead(redisState()),rec=state.records[state.active];
 if(/^\/revisioni(?:@\w+)?$/i.test(text)){
  if(!rec)return telegramSend(chat,"Non ci sono revisioni in attesa.");
  if(rec.status==="pending")return sendEditorialReview(rec);
  return telegramSend(chat,"Revisione "+rec.post_id+" · "+rec.id+"\nStato: "+({approved:"testo approvato; attende aggiornamento del blog",kept:"originale confermato",changes_requested:"in attesa di indicazioni",feedback_received:"indicazioni ricevute"}[rec.status]||rec.status)+(rec.status==="changes_requested"?"\nScrivi /modifiche "+rec.id+" seguito dalle indicazioni.":""));
 }
 const m=text.match(/^\/modifiche(?:@\w+)?\s+([a-f0-9]{12,32})\s+([\s\S]+)$/i);
 if(!m)return telegramSend(chat,"Scrivi /modifiche seguito dall’identificativo della revisione e dalle indicazioni.");
 const result=await reviewWrite(redisState(),{type:"feedback",id:m[1].toLowerCase(),note:m[2],now:Date.now()});
 if(result.result!=="feedback_received")return telegramSend(chat,"Revisione non più attiva. Usa /revisioni.");
 const item=result.state.records[m[1].toLowerCase()];
 // Private service logs carry the owner's requested corrections to the scheduled editorial agent.
 // Never log drafts, credentials, or raw request payloads.
 console.log("POETRY_REVIEW feedback",item.post_id,item.id,JSON.stringify(item.feedback));
 return telegramSend(chat,"Indicazioni salvate per "+item.title+". Attendo la prossima proposta; non ho modificato il blog.");
}
async function editorialReviewCallback(token,q,chat,data){
 const m=data.match(/^reviewtext:([a-f0-9]{12,32}):(approved|kept|changes_requested)$/);
 if(!m||!editorialOwner(chat,q?.from?.id,q?.message?.chat?.type))return;
 const result=await reviewWrite(redisState(),{type:"decide",id:m[1],decision:m[2],now:Date.now()});
 if(result.result==="stale"){await telegramAnswerCallback(token,q.id,"Scelta non più disponibile.");return;}
 if(result.result!==m[2]){await telegramAnswerCallback(token,q.id,"Scelta non registrata.");return;}
 const rec=result.state.records[m[1]];
 console.log("POETRY_REVIEW decision",rec.post_id,rec.id,rec.status,rec.status==="approved"?rec.proposed_hash:rec.original_hash);
 await telegramAnswerCallback(token,q.id,"Scelta registrata.");
 if(rec.status==="changes_requested"){
  return telegramSend(chat,"✏️ "+rec.title+"\nScrivi /modifiche "+rec.id+" seguito dalle indicazioni, anche su più righe. Non verrà generato audio né modificato il blog.");
 }
 void advanceApprovedPoetry().catch(()=>{});
 return telegramSend(chat,(rec.status==="approved"?"✅ Testo approvato: ":"📜 Mantieni originale: ")+rec.title+"\nLa scelta è salvata. Verifico il blog e la coda Suno. Ti avviso quando parte la recitazione.");
}

async function telegramConfigureCommands(){
 const token=process.env.FNS_TELEGRAM_BOT_TOKEN;if(!token)return;
 try{
  const r=await fetch("https://api.telegram.org/bot"+token+"/setMyCommands",{method:"POST",headers:{"content-type":"application/json"},body:JSON.stringify({commands:[
   {command:"reel",description:"Crea un Reel da un vecchio contenuto"},
   {command:"archivio",description:"Cerca contenuti vecchi da trasformare in Reel"},
   {command:"revisioni",description:"Mostra la revisione poetica in attesa"}
  ]}),signal:AbortSignal.timeout(15000)});
  console.log(r.ok?"TELEGRAM commands configured":"TELEGRAM commands config failed "+r.status);
 }catch(e){console.warn("TELEGRAM commands config failed",e.message);}
}
async function publishedPostById(postId){
 const id=Number(postId);if(!Number.isInteger(id)||id<1)return null;
 const u=new URL(BASE+"/wp-json/wp/v2/posts/"+id);
 u.searchParams.set("context","view");u.searchParams.set("_fields","id,date,date_gmt,link,title,excerpt,categories,status");
 const r=await fetch(u,{headers:{"user-agent":"FuoconeroSocialBridge/0.4.23"},signal:AbortSignal.timeout(30000)});
 if(r.status===404)return null;if(!r.ok)throw new Error("WordPress post lookup HTTP "+r.status);
 const p=await r.json();if(String(p?.status||"publish")!=="publish")return null;
 return {...p,title:decodeHtml(p?.title?.rendered||p?.title||""),excerpt:decodeHtml(p?.excerpt?.rendered||p?.excerpt||"")};
}
async function recentPublishedPosts(){
 const u=new URL(BASE+"/wp-json/wp/v2/posts");
 u.searchParams.set("status","publish");u.searchParams.set("per_page","50");u.searchParams.set("orderby","date");u.searchParams.set("order","desc");
 u.searchParams.set("_fields","id,date,date_gmt,link,title,excerpt,categories");
 const r=await fetch(u,{headers:{"user-agent":"FuoconeroSocialBridge/0.4.8"},signal:AbortSignal.timeout(30000)});
 if(!r.ok)throw new Error("WordPress posts feed HTTP "+r.status);
 const a=await r.json();
 return (Array.isArray(a)?a:[]).map(p=>({
  ...p,title:decodeHtml(p?.title?.rendered||p?.title||""),
  excerpt:decodeHtml(p?.excerpt?.rendered||p?.excerpt||"")
 }));
}
async function searchPublishedPosts(query){
 const q=String(query||"").trim();
 if(!q)return [];
 if(/^\d+$/.test(q)){
  const p=await publishedPostById(Number(q));
  return p?[p]:[];
 }
 const u=new URL(BASE+"/wp-json/wp/v2/posts");
 u.searchParams.set("status","publish");u.searchParams.set("search",q);u.searchParams.set("per_page","8");u.searchParams.set("orderby","relevance");u.searchParams.set("order","desc");
 u.searchParams.set("_fields","id,date,date_gmt,link,title,excerpt,categories");
 const r=await fetch(u,{headers:{"user-agent":"FuoconeroSocialBridge/0.5.0"},signal:AbortSignal.timeout(30000)});
 if(!r.ok)throw new Error("WordPress archive search HTTP "+r.status);
 const a=await r.json();
 return (Array.isArray(a)?a:[]).map(p=>({
  ...p,title:decodeHtml(p?.title?.rendered||p?.title||""),
  excerpt:decodeHtml(p?.excerpt?.rendered||p?.excerpt||"")
 }));
}
async function archivePublishedPage(page=1){
 const u=new URL(BASE+"/wp-json/wp/v2/posts");
 u.searchParams.set("status","publish");u.searchParams.set("per_page","50");u.searchParams.set("page",String(Math.max(1,Number(page)||1)));u.searchParams.set("orderby","date");u.searchParams.set("order","desc");
 u.searchParams.set("_fields","id,date,date_gmt,link,title,excerpt,categories");
 const r=await fetch(u,{headers:{"user-agent":"FuoconeroSocialBridge/0.5.2"},signal:AbortSignal.timeout(30000)});
 if(r.status===400)return [];
 if(!r.ok)throw new Error("WordPress archive feed HTTP "+r.status);
 const a=await r.json();
 return (Array.isArray(a)?a:[]).map(p=>({...p,title:decodeHtml(p?.title?.rendered||p?.title||""),excerpt:decodeHtml(p?.excerpt?.rendered||p?.excerpt||"")}));
}

async function recentPublishedPoems(page=1,order="desc"){
 const u=new URL(BASE+"/wp-json/wp/v2/posts");
 u.searchParams.set("status","publish");u.searchParams.set("categories","14831");
 u.searchParams.set("per_page","50");u.searchParams.set("page",String(Math.max(1,Number(page)||1)));u.searchParams.set("orderby","date");u.searchParams.set("order",order==="asc"?"asc":"desc");
 u.searchParams.set("_fields","id,date,date_gmt,link,title,excerpt,categories");
 const r=await fetch(u,{headers:{"user-agent":"FuoconeroSocialBridge/0.4.29"},signal:AbortSignal.timeout(30000)});
 if(r.status===400)return [];
 if(!r.ok)throw new Error("WordPress poetry feed HTTP "+r.status);
 const a=await r.json();
 return (Array.isArray(a)?a:[]).map(p=>({
  ...p,title:decodeHtml(p?.title?.rendered||p?.title||""),
  excerpt:decodeHtml(p?.excerpt?.rendered||p?.excerpt||"")
 }));
}
function poetryHtmlFromPost(html=""){
 const raw=String(html||"");
 const marked=raw.match(/<div\b[^>]*class=(["'])[^"']*\bfuoconero-poesia\b[^"']*\1[^>]*>([\s\S]*?)<\/div>/i);
 if(marked?.[2]){
  console.log("AUTO_POETRY marked poem block detected");
  return marked[2].replace(/<h[1-6]\b[^>]*>[\s\S]*?<\/h[1-6]>/i,"");
 }
 return raw;
}
function poemTextFromHtml(html=""){
 return String(html||"")
  .replace(/<!--[^]*?-->/g,"")
  .replace(/<(?:script|style)[^>]*>[^]*?<\/(?:script|style)>/gi,"")
  .replace(/<br\s*\/?>/gi,"\n")
  .replace(/<\/(?:p|div|blockquote|li|h[1-6])>/gi,"\n")
  .replace(/<[^>]+>/g," ")
  .replace(/&nbsp;/gi," ")
  .replace(/&#8230;|&hellip;/gi,"…")
  .replace(/&#8211;|&ndash;/gi,"–")
  .replace(/&#8212;|&mdash;/gi,"—")
  .replace(/&#8217;|&rsquo;/gi,"’")
  .replace(/&amp;/gi,"&")
  .replace(/&quot;/gi,'"')
  .replace(/&#39;|&apos;/gi,"'")
  .replace(/&#(\d+);/g,(_,n)=>{try{return String.fromCodePoint(Number(n));}catch{return " ";}})
  .replace(/[ \t]+\n/g,"\n")
  .replace(/\n[ \t]+/g,"\n")
  .replace(/[ \t]{2,}/g," ")
  .replace(/\n{3,}/g,"\n\n")
  .trim();
}
async function publishedPoemText(postId,{strict=false}={}){
 const u=new URL(BASE+"/wp-json/wp/v2/posts/"+encodeURIComponent(postId));
 u.searchParams.set("context","view");u.searchParams.set("_fields","id,status,content");
 // Editorial/audio gates must see the current public version, not a cached pre-approval response.
 if(strict)u.searchParams.set("_fns_review_fresh",crypto.randomUUID());
 const r=await fetch(u,{headers:{"user-agent":"FuoconeroSocialBridge/0.4.25",...(strict?{"cache-control":"no-cache, no-store, max-age=0","pragma":"no-cache"}:{})},...(strict?{cache:"no-store"}:{}),signal:AbortSignal.timeout(30000)});
 if(!r.ok)throw new Error("WordPress poem content HTTP "+r.status);
 const p=await r.json();
 const html=p?.content?.rendered||p?.content||"";
 if(strict){
  // Media anywhere in the post can be a legacy recording, not just official metadata.
  if(/<audio\b|<video\b|wp:audio|wp:video|\.(?:mp3|wav|m4a|ogg|mp4)(?:[?&#"'<\s]|$)|(?:suno\.com|suno\.ai|soundcloud\.com|spotify\.com|youtu\.be|youtube\.com|audio\.com|vimeo\.com|archive\.org|bandcamp\.com)/i.test(String(html)))return null;
  // Do not narrate an editorial note, caption, or a non-poem accidentally filed as poetry.
  const marked=poetryHtmlFromPost(html);
  const candidate=poemTextFromHtml(marked);
  if(marked===html&&(/<iframe\b|<embed\b|<object\b|<figcaption\b|<a\b|<h[1-6]\b|<table\b/i.test(String(html))||candidate.split("\n").filter(x=>x.trim()).length<4||candidate.split("\n").some(x=>x.length>180)))return null;
 }
 const poemHtml=poetryHtmlFromPost(html);
 const text=poemTextFromHtml(poemHtml);
 console.log("AUTO_POETRY extracted chars",postId,text.length,poemHtml!==html?"marked-block":"full-post");
 return text;
}
async function poetryAudioStatus(postId,{strict=false}={}){
 try{
  const r=await wp("GET","/reel-maker/article/"+encodeURIComponent(postId)+"/audio");
  if(strict&&(r.status<200||r.status>=300||!r?.data?.poetry_audio||typeof r.data.poetry_audio.status!=="string"))throw new Error("Poetry audio status unavailable");
  const a=r?.data?.poetry_audio||{};
  return {status:String(a.status||"missing").toLowerCase(),audio_url:String(a.audio_url||""),drive_file_id:String(a.drive_file_id||""),revision:String(a.revision||"")};
 }catch(e){
  console.warn("AUTO_POETRY audio lookup failed",postId,e.message);
  if(strict)throw e;
  return {status:"missing",audio_url:"",drive_file_id:"",revision:""};
 }
}
function poetryTitleKey(title=""){
 return decodeHtml(title||"").toLocaleLowerCase("it-IT").normalize("NFKD").replace(/[\u0300-\u036f]/g,"").replace(/[^\p{L}\p{N}]+/gu," ").replace(/\s+/g," ").trim();
}
function rememberPoetryHistory(state,postId,title,status,extra={}){
 const id=String(postId),key=poetryTitleKey(title);
 const history=(state.poetry_history&&typeof state.poetry_history==="object")?state.poetry_history:{};
 history[id]={...(history[id]||{}),post_id:Number(postId),title:String(title||history[id]?.title||""),title_key:key,status,updated_at:Date.now(),...extra};
 state.poetry_history=history;
 if(key){
  const keys=new Set(Array.isArray(state.poetry_title_history)?state.poetry_title_history:[]);
  keys.add(key);
  state.poetry_title_history=[...keys].slice(-2000);
 }
}
function poetryHistoryEvidence(state,post){
 const id=String(post?.id||""),key=poetryTitleKey(post?.title||"");
 const history=(state.poetry_history&&typeof state.poetry_history==="object")?state.poetry_history:{};
 const h=history[id];
 if(h&&["running","generated","approved","rendered","published","manual_done","existing_audio"].includes(String(h.status||"")))return {source:"history",status:h.status};
 const titleHistory=new Set(Array.isArray(state.poetry_title_history)?state.poetry_title_history:[]);
 if(key&&titleHistory.has(key))return {source:"title_history",status:"done"};
 const spoken=(state.spoken_commands&&typeof state.spoken_commands==="object")?state.spoken_commands:{};
 for(const rec of Object.values(spoken)){
  const st=String(rec?.status||"").toLowerCase();
  if(!["running","succeeded"].includes(st))continue;
  if(key&&poetryTitleKey(rec?.title||"")===key)return {source:"spoken_commands",status:st};
 }
 return null;
}
const AUTO_POETRY_MANUAL_DONE=new Set([2293,4796,4820,5261,6800,6816,6990,7053,7248,7359,7443]);

const AUTO_REEL_CATEGORY_IDS={
 "789517870":"animale","577762893":"fisicamente","790278878":"naturalmente",
 "790278776":"mondo","14831":"poesie","11817":"canzoni","790178670":"dossier",
 "425887":"sala-stampa" // Sala stampa: categoria specifica per eventi e comunicazioni
};
function publicationCategory(post){
 const cats=(post?.categories||[]).map(String);
 const known=cats.map(x=>AUTO_REEL_CATEGORY_IDS[x]).find(Boolean);
 if(known)return known;
 const title=String(post?.title||"").toLowerCase();
 if(title.includes("dossier"))return "dossier";
 return "fuoconero";
}
const AUTO_STATE_URL=new URL("./auto-reel-state.json",import.meta.url);
const AUTO_RETRY_DELAY_MS=2*60*1000;
const CATEGORY_HASHTAGS={"sala-stampa":"#SalaStampa",animale:"#AniMALE",fisicamente:"#FisicaMENTE",naturalmente:"#NaturalMENTE",mondo:"#IlMondoVistoDalNero",poesie:"#Poesie",canzoni:"#Canzoni",dossier:"#DossierFuoconero",fuoconero:"#Fuoconero"};
function autoPublicationMeta(post,category){
 const title=cleanAutoTitle(post.title);
 const tag=CATEGORY_HASHTAGS[category]||"#Fuoconero";
 const hashtags=tag==="#Fuoconero"?["#Fuoconero"]:["#Fuoconero",tag];
 const credit=Number(post.id)===10811?"\n\nMontaggio: Erika Fiacchi (@erikartemozioni). Presentazione organizzata da @aps_artisticdefense.":"";
 const facebookCredit=Number(post.id)===10811?"\n\nMontaggio: Erika Fiacchi. Presentazione organizzata da Artistic Defense.":"";
 const link=post.link||BASE+"/?p="+post.id;
 const caption=appendArticleLink((title+credit+"\n\n"+hashtags.join(" ")).trim(),link,2200,"https://fuoconero.com/?p="+post.id);
 return {title,article_url:link,caption,facebook_caption:(title+facebookCredit+"\n\n"+link+"\n\n"+hashtags.join(" ")).trim(),hashtags};
}
const autoRetryTimers=new Map();
let autoReelBusy=false;
function decodeHtml(s=""){return String(s).replace(/<[^>]*>/g," ").replace(/&#8230;|&hellip;/g,"…").replace(/&#8211;|&ndash;/g,"–").replace(/&#8212;|&mdash;/g,"—").replace(/&#8217;|&rsquo;/g,"’").replace(/&amp;/g,"&").replace(/&quot;/g,'"').replace(/&#\d+;/g," ").replace(/\s+/g," ").trim();}
function shortText(s,max=118){s=decodeHtml(s);if(s.length<=max)return s;const x=s.slice(0,max-1);return x.slice(0,Math.max(40,x.lastIndexOf(" ")))+"…";}
function sceneSentence(text,maxWords=13){
 const clean=decodeHtml(text||"").replace(/\s+/g," ").trim().replace(/[.…]+$/,"");
 if(!clean)return "";
 const words=clean.split(" ");
 if(words.length<=maxWords)return clean;
 // Never leave an automatic sentence visibly truncated: keep a complete,
 // compact clause. Ellipses are reserved for text that already uses them
 // intentionally, not as a character-limit marker.
 const clauses=clean.split(/[,;:—–-]\s+/).map(s=>s.trim()).filter(Boolean);
 const complete=clauses.find(s=>s.split(/\s+/).length>=5&&s.split(/\s+/).length<=maxWords);
 if(complete)return complete.replace(/[.…]+$/,"");
 return words.slice(0,maxWords).join(" ").replace(/[,;:]$/,"")+".";
}
function cleanAutoTitle(title){
 return decodeHtml(title||"").replace(/^\s*(?:ANI[.…]*MALE|NATURAL[.…]*MENTE|FISICA[.…]*MENTE|IL MONDO VISTO DAL NERO|DOSSIER FUOCONERO|CANZONI)\\s*[-—–:]+\\s*/i,"").trim();
}
function autoScenes(post){
 const rawTitle=cleanAutoTitle(post.title), excerpt=decodeHtml(post.excerpt||"");
 const bits=excerpt.split(/(?<=[.!?])\s+/).filter(Boolean);
 const title=sceneSentence(rawTitle,11);
 const middle=sceneSentence(bits[0]||excerpt||rawTitle,13);
 const second=sceneSentence(bits[1]||"Scopri la storia completa.",13);
 return {
  reel:[title,middle,second,"Scopri di più su fuoconero.com"],
  story:[title,middle,"Continua su fuoconero.com"]
 };
}

// Conservative Italian spell-check for automatically generated Reel/Story overlays.
// Only typo/misspelling rules are applied: grammar/style suggestions are ignored,
// and the render continues unchanged if LanguageTool is unavailable or rate-limited.
// Protect editorial names from Italian spellcheck and repair known bad variants.
function protectEditorialNames(value){
 return String(value??"")
  .replace(/\bartistic(?:a)?\s+def(?:e|u)n[cs]e\b/gi,"Artistic Defense")
  .replace(/\beri[ck]a\s+fiacchi\b/gi,"Erika Fiacchi");
}
function reelRenderCategory(category){
 return category==="sala-stampa"||category==="fuoconero"?"dossier":category;
}
const SPELLCHECK_CACHE=new Map();
const SPELLCHECK_SKIP=/^(?:https?:\/\/|www\.|#)|fuoconero|ani…?male|fisica…?mente|natural…?mente|tiktok|instagram|youtube/i;
async function spellcheckItalianText(text){
 const original=protectEditorialNames(text);
 // A spellcheck match may cover only one word of a proper name.
 if(!original.trim()||process.env.FNS_SPELLCHECK==="0"||/\b(?:Artistic|Defense|Erika|Fiacchi)\b/i.test(original))return original;
 const cached=SPELLCHECK_CACHE.get(original);if(cached)return cached;
 try{
  const form=new URLSearchParams({text:original,language:"it"});
  const r=await fetch("https://api.languagetool.org/v2/check",{
   method:"POST",
   headers:{"content-type":"application/x-www-form-urlencoded","user-agent":"Fuoconero-Social/0.4"},
   body:form,
   signal:AbortSignal.timeout(5000)
  });
  if(!r.ok)throw new Error("HTTP "+r.status);
  const data=await r.json();
  const matches=(Array.isArray(data?.matches)?data.matches:[])
   .filter(m=>{
    const issue=String(m?.rule?.issueType||"").toLowerCase();
    const cat=String(m?.rule?.category?.id||"").toUpperCase();
    if(issue!=="misspelling"&&issue!=="typographical"&&cat!=="TYPOS")return false;
    if(!Array.isArray(m?.replacements)||!m.replacements[0]?.value)return false;
    const bad=original.slice(Number(m.offset)||0,(Number(m.offset)||0)+(Number(m.length)||0));
    if(!bad||SPELLCHECK_SKIP.test(bad))return false;
    return true;
   })
   .sort((a,b)=>(Number(b.offset)||0)-(Number(a.offset)||0));
  let corrected=original;
  for(const m of matches){
   const off=Number(m.offset)||0,len=Number(m.length)||0,repl=String(m.replacements[0].value||"");
   corrected=corrected.slice(0,off)+repl+corrected.slice(off+len);
  }
  if(corrected!==original)console.log("ORTHOGRAPHY corrected",JSON.stringify(original),"->",JSON.stringify(corrected));
  SPELLCHECK_CACHE.set(original,corrected);
  if(SPELLCHECK_CACHE.size>500)SPELLCHECK_CACHE.delete(SPELLCHECK_CACHE.keys().next().value);
  return corrected;
 }catch(e){
  console.warn("ORTHOGRAPHY check skipped",e.message);
  return original;
 }
}
async function checkedAutoPackage(post,category,preparedPoem=null){
 // Editorial override for the approved quote from article 10796 only.
 if(Number(post.id)===10796){
  const first="Un essere davvero superiore…";
  const second="…dovrebbe essere superiore anche al bisogno di sentirsi superiore.";
  const title="Una religione senza buchi di trama";
  return {scenes:{reel:[title,first,second,"Non smettere di farti domande.\nfuoconero.com"],story:[title,first+"\n"+second,"Leggi su fuoconero.com"]},publication:autoPublicationMeta(post,category)};
 }
 if(category==="poesie"){
  const poem=preparedPoem??await publishedPoemText(post.id);
  if(!poem)throw new Error("Testo poesia non disponibile");
  const title=cleanAutoTitle(post.title);
  const titleKey=poetryTitleKey(title);
  const lines=poem.split(/\r?\n/).map(x=>x.trim()).filter(Boolean);
  if(lines.length&&poetryTitleKey(lines[0])===titleKey)lines.shift();
  const verseLines=lines.filter(x=>!/^by\s+black\s+blaze\b/i.test(x)&&!/^ascolta la poesia$/i.test(x));
  if(verseLines.length<2)throw new Error("Versi poesia insufficienti");
  // Select real lines, never rewrite the author's verses. Preview stays short.
  const first=verseLines.slice(0,2).join("\n");
  const second=verseLines.slice(2,4).join("\n")||first;
  return {scenes:{reel:[title,first,second,"Leggi la poesia su fuoconero.com"],story:[title,first,"Leggi la poesia su fuoconero.com"]},publication:autoPublicationMeta(post,category)};
 }
 const scenes=autoScenes(post),publication=autoPublicationMeta(post,category);
 const all=[...scenes.reel,...scenes.story],unique=[...new Set(all)];
 const corrected=new Map();
 for(const s of unique){
  // Fixed CTAs and URLs do not need an external check.
  if(/fuoconero\.com/i.test(s)){corrected.set(s,s);continue;}
  corrected.set(s,await spellcheckItalianText(s));
 }
 scenes.reel=scenes.reel.map(s=>corrected.get(s)||s);
 scenes.story=scenes.story.map(s=>corrected.get(s)||s);
 return {scenes,publication};
}
const STATE_REDIS_KEY="fuoconero:social:state:v1";
let stateRedis=null;
function redisState(){
 if(!process.env.REDIS_URL)return null;
 if(!stateRedis){
  stateRedis=new Redis(process.env.REDIS_URL,{lazyConnect:true,maxRetriesPerRequest:2,enableReadyCheck:true});
  stateRedis.on("error",e=>console.warn("STATE Redis error",e.message));
 }
 return stateRedis;
}
async function autoState(){
 const r=redisState();
 if(r)try{
  if(r.status==="wait")await r.connect();
  const raw=await r.get(STATE_REDIS_KEY);
  if(raw)return JSON.parse(raw);
 }catch(e){console.warn("STATE Redis read failed; using local fallback",e.message);}
 try{return JSON.parse(await readFile(AUTO_STATE_URL,"utf8"));}catch{return {seen:[]};}
}
async function saveAutoState(state){
 const raw=JSON.stringify(state);
 const r=redisState();
 if(r)try{
  if(r.status==="wait")await r.connect();
  await r.set(STATE_REDIS_KEY,raw);
 }catch(e){console.warn("STATE Redis write failed; using local fallback",e.message);}
 try{await writeFile(AUTO_STATE_URL,raw);}catch(e){console.warn("AUTO_REEL state write failed",e.message);}
}
const bufferPublisher=createBufferPublisher({redis:redisState,notify:telegramNotify});
const threadsPublisher=createBufferPublisher({redis:redisState,notify:async msg=>telegramNotify(msg.replace(/TikTok/g,"Threads")),env:{...process.env,BUFFER_TIKTOK_CHANNEL_ID:"6900bdcc669affb4c98cc170"},service:"threads"});
const xPublisher=createBufferPublisher({redis:redisState,notify:telegramNotify,service:"twitter"});
setTimeout(()=>{void bufferPublisher.check().then(s=>console.log("BUFFER connection",JSON.stringify(s))).catch(e=>console.warn("BUFFER connection failed",e.message));},12000);
setInterval(()=>{void bufferPublisher.poll().catch(e=>console.warn("BUFFER status failed",e.message));},5*60*1000).unref();
setTimeout(()=>{void bufferPublisher.poll().catch(e=>console.warn("BUFFER status failed",e.message));},30000);
setTimeout(()=>{void xPublisher.check().then(v=>console.log("BUFFER X connection",JSON.stringify(v))).catch(e=>console.warn("BUFFER X check failed",e.message));},16000);
setInterval(()=>{void xPublisher.poll().catch(e=>console.warn("BUFFER X status failed",e.message));},5*60*1000).unref();

/* Published article feed for X and Threads.
   Use each post's UTC publication time, not its WordPress ID: a previously
   scheduled draft can be published after posts with higher IDs.
   Record a separate acceptance per article/channel, only after Buffer
   returns a post ID. Buffer's existing durable claim also prevents
   duplicate submissions after an ambiguous response. */
const articleFeedBootAt=Date.now();
function articlePublishedAtMs(post){
 const utc=String(post?.date_gmt||"").trim();
 if(!utc)return NaN;
 return Date.parse(/(?:Z|[+-]\d\d:\d\d)$/.test(utc)?utc:utc+"Z");
}
let articleSocialPollBusy=false;
async function publishNewArticlesToTextSocials(){
 if(articleSocialPollBusy||(!xPublisher.configured&&!threadsPublisher.configured))return;
 articleSocialPollBusy=true;
 let r,lock;
 const lockKey="fuoconero:buffer:articles:poll:lock:v1";
 const startKey="fuoconero:buffer:articles:started_at:v2";
 try{
  r=redisState();if(!r)return;if(r.status==="wait")await r.connect();
  lock=crypto.randomUUID();
  if(!(await r.set(lockKey,lock,"NX","EX",180)))return;
  // Initialize a new date-based feed without reposting the historical archive.
  // Keep the start time in Redis across process restarts.
  const initialized=await r.set(startKey,String(articleFeedBootAt),"NX");
  const startedAt=Number(await r.get(startKey))||articleFeedBootAt;
  if(initialized)console.log("BUFFER ARTICLES v2 initialized, no historical backfill",new Date(startedAt).toISOString());
  const posts=await recentPublishedPosts();
  const now=Date.now();
  const fresh=posts
   .map(p=>({...p,articlePublishedAt:articlePublishedAtMs(p)}))
   .filter(p=>p.id&&p.link&&Number.isFinite(p.articlePublishedAt)&&p.articlePublishedAt>=startedAt&&p.articlePublishedAt<=now)
   .sort((a,b)=>a.articlePublishedAt-b.articlePublishedAt||Number(a.id)-Number(b.id));
  for(const p of fresh){
   const source={title:p.title,excerpt:p.excerpt,article_url:p.link};
   const id="article-"+p.id;
   const intro=String(p.excerpt||"").slice(0,240).trim();
   const threadsText=(String(p.title||"Nuovo articolo").trim()+"\n\n"+(intro?intro+"\n\n":"")+"🔥 Leggi qui: "+p.link).slice(0,500);
   const xText=reelTextForX(source);
   for(const [service,publisher,text] of [["threads",threadsPublisher,threadsText],["twitter",xPublisher,xText]]){
    if(!publisher.configured||!text)continue;
    const acceptedKey="fuoconero:buffer:articles:accepted:v2:"+service+":"+p.id;
    if(await r.get(acceptedKey))continue;
    try{
     const result=await publisher.publish({renderJobId:id,text});
     const status=String(result?.status||"").toLowerCase();
     if(result?.postId&&!["uncertain","submitting","error","failed"].includes(status)){
      // A successful Buffer acceptance is not necessarily a published post.
      // Buffer's poller will separately confirm sent/error status.
      await r.set(acceptedKey,String(result.postId),"NX");
      console.log("BUFFER ARTICLE accepted",service,p.id,status,result.existing?"existing":"new");
     }else{
      // An unknown outcome must be reconciled, never blindly resubmitted:
      // createBufferPublisher retains its durable claim for this article.
      const noticeKey="fuoconero:buffer:articles:review:v2:"+service+":"+p.id;
      if(await r.set(noticeKey,status||"no_post_id","NX","EX",21600)){
       console.warn("BUFFER ARTICLE requires review",service,p.id,status||"no_post_id",result?.existing?"existing":"new");
      }
     }
    }catch(e){
     // Do not advance a global watermark: other channels and future polls
     // must still be able to process this article independently.
     console.warn("BUFFER ARTICLE submission failed",service,p.id,e.message);
    }
   }
  }
 }catch(e){console.warn("BUFFER ARTICLES poll failed",e.message);}
 finally{
  if(r&&lock)try{await r.eval("if redis.call('get',KEYS[1]) == ARGV[1] then return redis.call('del',KEYS[1]) else return 0 end",1,lockKey,lock);}catch{}
  articleSocialPollBusy=false;
 }
}
setInterval(()=>void publishNewArticlesToTextSocials(),2*60*1000).unref();
setTimeout(()=>void publishNewArticlesToTextSocials(),30000);
async function enqueueApprovedPublication(renderJobId,postId){
 const state=await autoState(),queue=Array.isArray(state.approval_queue)?state.approval_queue:[];
 const existing=queue.find(x=>x.render_job_id===renderJobId&&x.status!=="done");
 if(existing)return {position:queue.filter(x=>x.status==="queued"&&Number(x.due_at)<=Number(existing.due_at)).length,due_at:existing.due_at,existing:true};
 const now=Date.now(),last=queue.filter(x=>x.status==="queued").reduce((m,x)=>Math.max(m,Number(x.due_at)||0),0);
 const nextHour=Math.ceil(now/3600000)*3600000;
 const dueAt=Math.max(nextHour,last?last+3600000:0);
 queue.push({render_job_id:renderJobId,post_id:Number(postId),due_at:dueAt,status:"queued",created_at:now});
 state.approval_queue=queue.slice(-100);await saveAutoState(state);
 const ordered=queue.filter(x=>x.status==="queued").sort((a,b)=>a.due_at-b.due_at);
 return {position:ordered.findIndex(x=>x.render_job_id===renderJobId)+1,due_at:dueAt,existing:false};
}
function isMixedPublicationError(message=""){
 const s=String(message||"");
 return /publication failed/i.test(s)&&/"status":"success"/.test(s)&&/"status":"error"/.test(s);
}
let approvalQueueBusy=false;
async function approvalQueueTick(){
 if(approvalQueueBusy)return;approvalQueueBusy=true;
 try{
  const state=await autoState(),queue=Array.isArray(state.approval_queue)?state.approval_queue:[];
  const stalePostConfirm=queue.filter(x=>x.status==="queued"&&/(?:publish tick failed|publication failed)/i.test(String(x.last_error||"")));
  if(stalePostConfirm.length){
   const ids=new Set(stalePostConfirm.map(x=>x.render_job_id));
   state.approval_queue=queue.filter(x=>!ids.has(x.render_job_id));
   await saveAutoState(state);
   for(const x of stalePostConfirm)await telegramNotify("🛑 Fuoconero Social\nBloccato un vecchio retry completo dopo una pubblicazione già confermata. Non ripubblico Reel/Story per evitare doppioni. Render: "+x.render_job_id+".");
   return;
  }
  const orphaned=queue.filter(x=>x.status==="publishing"&&Number(x.publishing_at)>0&&Date.now()-Number(x.publishing_at)>20*60*1000);
  if(orphaned.length){
   const ids=new Set(orphaned.map(x=>x.render_job_id));
   state.approval_queue=queue.filter(x=>!ids.has(x.render_job_id));
   await saveAutoState(state);
   for(const x of orphaned)await telegramNotify("🛑 Fuoconero Social\nTrovata una pubblicazione rimasta in stato incerto dopo un riavvio. Non la ritento automaticamente per evitare doppioni. Render: "+x.render_job_id+".");
   return;
  }
  const mixed=(state.approval_queue||[]).filter(x=>x.status==="queued"&&isMixedPublicationError(x.last_error));
  if(mixed.length){
   const mixedIds=new Set(mixed.map(x=>x.render_job_id));
   state.approval_queue=queue.filter(x=>!mixedIds.has(x.render_job_id));
   await saveAutoState(state);
   for(const x of mixed)await telegramNotify("⚠️ Fuoconero Social\nPubblicazione parziale già avvenuta. Blocco il retry completo per evitare duplicati sui canali riusciti. Render: "+x.render_job_id+".");
   return;
  }
  const item=queue.filter(x=>x.status==="queued"&&Number(x.due_at)<=Date.now()).sort((a,b)=>a.due_at-b.due_at)[0];
  if(!item)return;
  item.status="publishing";item.publishing_at=Date.now();await saveAutoState(state);
  try{
   const post=await publishedPostById(item.post_id);if(!post)throw new Error("articolo pubblicato non disponibile su WordPress");
   const category=publicationCategory(post);
   const publication=autoPublicationMeta(post,category);
   const out=await wp("GET","/reel-maker/render-jobs/"+encodeURIComponent(item.render_job_id)+"/output");
   if(out.status!==200)throw new Error("render output unavailable");
   const hasReel=!!findDriveFileId(out.data,"reel"),hasStory=!!findDriveFileId(out.data,"story");
   if(!hasReel&&!hasStory)throw new Error("approved Drive media unavailable");
   const mediaLabel=hasReel&&hasStory?"Reel + Story":hasReel?"Reel":"Story";
   await telegramNotify("🚀 Fuoconero Social\nÈ arrivato il suo turno in coda. Pubblico "+mediaLabel+": "+publication.title);
   await executeScheduledPublication({id:"queue-"+item.render_job_id,attempt_id:"queue-"+item.render_job_id+"-"+Date.now(),render_job_id:item.render_job_id,post_id:item.post_id,category,article_url:publication.article_url,manual_instagram_story:true,publish_at:new Date().toISOString(),title:publication.title,caption:publication.caption,facebook_caption:publication.facebook_caption,youtube_privacy:"public",made_for_kids:"no",synthetic_media:"no"});
   state.approval_queue=(state.approval_queue||[]).filter(x=>x.render_job_id!==item.render_job_id);await saveAutoState(state);
  }catch(e){
   if(isMixedPublicationError(e.message)){
    state.approval_queue=(state.approval_queue||[]).filter(x=>x.render_job_id!==item.render_job_id);
    await saveAutoState(state);
    await telegramNotify("⚠️ Fuoconero Social\nPubblicazione parziale: almeno un canale è riuscito e almeno uno ha fallito. Non riprovo l'intero pacchetto per evitare duplicati.\n"+e.message);
   }else if(/media source expired/i.test(String(e.message||""))){
    // The approved render is no longer recoverable: remove the zombie queue item
    // and create one fresh render from the WordPress article. Never retry the dead
    // storage/Drive references every ten minutes.
    state.approval_queue=(state.approval_queue||[]).filter(x=>x.render_job_id!==item.render_job_id);
    const recoveryKey="queue_media_recovery_"+item.render_job_id;
    if(!state[recoveryKey]){
     const post=await publishedPostById(item.post_id);
     if(!post)throw new Error("media source expired and article unavailable");
     const category=publicationCategory(post),{scenes,publication}=await checkedAutoPackage(post,category);
     const songTitle=category==="canzoni"?cleanAutoTitle(post.title):null;
     const musicTitleOverride=autoMusicTitleOverride(post.id),musicIdOverride=autoMusicIdOverride(post.id);
     const payload={
      request_id:"fuoconero-queue-recovery-"+item.post_id+"-"+Date.now().toString(36),
      post_id:Number(post.id),category,
      ...(musicIdOverride?{music_id:musicIdOverride}:musicTitleOverride?{music_title:musicTitleOverride}:category==="canzoni"?{music_title:songTitle}:{music_id:process.env.FNS_AUTO_MUSIC_ID||"1Tf5mgp47tL7Gx1DB_yh0j39p06xIl62B"}),
      outputs:{reel:{preset:"articolo",scene_texts:scenes.reel},story:{preset:"story",scene_texts:scenes.story}},
      publication,publication_authorized:false
     };
     const created=await wp("POST","/reel-maker/render-jobs",payload);
     console.log("APPROVAL_QUEUE fresh media recovery",item.render_job_id,created.status,JSON.stringify(created.data));
     if(created.status<200||created.status>=300||!created.data?.render_job_id)throw new Error("fresh media recovery render failed HTTP "+created.status);
     state[recoveryKey]=created.data.render_job_id;
     state.approval_queue.push({render_job_id:created.data.render_job_id,post_id:Number(item.post_id),due_at:Date.now()+10*60*1000,status:"queued",created_at:Date.now(),recovered_from:item.render_job_id});
     void pump();
     await telegramNotify("♻️ Fuoconero Social\nIl vecchio file temporaneo non esiste più. Sto rigenerando Reel + Story e li ho rimessi automaticamente in coda: "+publication.title);
    }
    await saveAutoState(state);
   }else{
    item.status="queued";item.publishing_at=0;
    const rateLimited=/HTTP 429|rate.?limit/i.test(String(e.message||""));
    item.due_at=Date.now()+(rateLimited?30:10)*60*1000;item.last_error=e.message;await saveAutoState(state);
    await telegramNotify("⚠️ Fuoconero Social\nPubblicazione dalla coda non riuscita: "+e.message+"\n"+(rateLimited?"Rate limit rilevato: riprovo tra 30 minuti.":"Riprovo automaticamente tra 10 minuti."));
   }
  }
 }catch(e){console.warn("APPROVAL_QUEUE tick failed",e.message);}
 finally{approvalQueueBusy=false;}
}
setInterval(()=>void approvalQueueTick(),30000).unref();
setTimeout(()=>void approvalQueueTick(),5000);
function isArticleNotReady(created){
 return created?.status===400 && /articolo pubblicato e non protetto/i.test(String(created?.data?.message||""));
}
function scheduleAutoRetry(post){
 const key=String(post.id);
 if(autoRetryTimers.has(key))return;
 const t=setTimeout(()=>{autoRetryTimers.delete(key);void autoReelTick();},AUTO_RETRY_DELAY_MS);
 autoRetryTimers.set(key,t);
 console.log("AUTO_REEL retry scheduled",post.id,"in_ms",AUTO_RETRY_DELAY_MS);
}
function autoMusicTitleOverride(postId){
 const raw=String(process.env.FNS_AUTO_MUSIC_TITLE_BY_POST||"");
 for(const item of raw.split(";")){
  const i=item.indexOf(":");if(i<1)continue;
  if(Number(item.slice(0,i).trim())===Number(postId)){
   const title=item.slice(i+1).trim();
   return title||null;
  }
 }
 return null;
}
function autoMusicIdOverride(postId){
 const raw=String(process.env.FNS_AUTO_MUSIC_ID_BY_POST||"");
 for(const item of raw.split(";")){
  const i=item.indexOf(":");if(i<1)continue;
  if(Number(item.slice(0,i).trim())===Number(postId)){
   const id=item.slice(i+1).trim();
   return id||null;
  }
 }
 return null;
}
let autoPoetryPollBusy=false;
// Audio notification is an independent, durable delivery step. Never recreate clips on send failure.
async function deliverGeneratedPoetryControls(postId,rec){
 const redis=redisState();
 if(!redis||!process.env.FNS_TELEGRAM_CHAT_ID)return false;
 if(redis.status==="wait")await redis.connect();
 const songs=Array.isArray(rec.songs)?rec.songs.slice(0,2):[];
 if(songs.length!==2||songs.some(s=>!s.id||!/^https:\/\//i.test(String(s.audio_url||""))))return false;
 const key="fuoconero:poetry:audio-notify:v1:"+postId+":"+songs.map(s=>s.id).join(":");
 if(await redis.get(key)==="sent")return true;
 if(!await redis.set(key,"sending","EX",90,"NX"))return false;
 const current=(await autoState()).poetry_pipeline?.[postId];
 if(current?.status!=="generated"||current.songs?.slice(0,2).map(s=>s.id).join(":")!==songs.map(s=>s.id).join(":"))return false;
 const post=await publishedPostById(Number(postId)).catch(()=>null);
 const poemLink=post?.link||"";
 const lines=songs.map((s,i)=>"Versione "+(i+1)+" ("+(s.duration?Number(s.duration).toFixed(1)+" s":"durata n/d")+"): "+s.audio_url);
 const buttons=[songs.map((s,i)=>({text:"✅ VERSIONE "+(i+1),callback_data:"poetrypick:"+postId+":"+(i+1)})),poemLink?[{text:"🔗 APRI POESIA",url:poemLink}]:[],[{text:"❌ SCARTA POESIA",callback_data:"poetryskip:"+postId}]].filter(row=>row.length);
 const sent=await telegramSend(String(process.env.FNS_TELEGRAM_CHAT_ID),"🎙️ Fuoconero Social — poesia pronta\n"+(rec.title||("Post "+postId))+(poemLink?"\n"+poemLink:"")+"\n\n"+lines.join("\n")+"\n\nScegli direttamente qui sotto quale audio approvare.",buttons);
 if(sent){await redis.set(key,"sent");console.log("AUTO_POETRY audio notification delivered",postId);}
 else console.warn("AUTO_POETRY audio notification retry pending",postId);
 return sent;
}
async function autoPoetryPollTick(){
 if(autoPoetryPollBusy)return;autoPoetryPollBusy=true;
 try{
  const state=await autoState(),pipeline=(state.poetry_pipeline&&typeof state.poetry_pipeline==="object")?state.poetry_pipeline:{};
  // Recover the documented missed delivery for post 23, and retry future generated jobs.
  for(const [id,pending] of Object.entries(pipeline)){
   if(pending?.status==="generated"&&(pending.audio_notify_required===true||id==="23")){
    await deliverGeneratedPoetryControls(id,pending).catch(()=>console.warn("AUTO_POETRY audio notification retry error",id));
   }
  }
  const entry=Object.entries(pipeline).find(([,x])=>x&&x.status==="running"&&x.task_id);
  if(!entry)return;
  const [postId,rec]=entry;
  let payload;
  if(rec.provider==="official"){
   const clips=await officialPoetryClient().waitPoetry(rec.clip_ids);
   payload={data:clips.map(c=>({clip_id:c.id,state:c.status==="complete"?"succeeded":c.status==="error"?"failed":"running",audio_url:c.song_url,duration:c.duration}))};
   if(clips.some(c=>c.status==="complete"&&!c.song_url))throw new Error("Official preview URL missing");
  }else payload=(await sunoTask(rec.task_id)).data;
  const rawSongs=Array.isArray(payload?.data)?payload.data:[];
  const states=rawSongs.map(s=>String(s?.state||"").toLowerCase()).filter(Boolean);
  const status=states.length?(states.every(s=>s==="succeeded")?"succeeded":states.some(s=>s==="failed")?"failed":"running"):String(payload?.state||payload?.status||"").toLowerCase();
  console.log("AUTO_POETRY poll",postId,"state="+status,"clips="+rawSongs.length);
  if(status==="running"||!status)return;
  if(status!=="succeeded"){
   rec.status="failed";rec.last_error="spoken task ended with state "+status;rec.updated_at=Date.now();
   state.poetry_pipeline=pipeline;await saveAutoState(state);
   await telegramNotify("❌ Fuoconero Social — poesia\nGenerazione audio fallita: "+(rec.title||("post "+postId))+".");
   return;
  }
  rec.songs=rawSongs.map(s=>({id:s.clip_id||s.id||null,audio_url:s.audio_url||s.stream_audio_url||null,duration:s.duration||null})).filter(s=>s.audio_url);
  rec.status="generated";rec.audio_notify_required=true;rec.updated_at=Date.now();
  state.poetry_pipeline=pipeline;await saveAutoState(state);
  await deliverGeneratedPoetryControls(postId,rec);
 }catch(e){console.warn("AUTO_POETRY poll failed",e.message);}
 finally{autoPoetryPollBusy=false;}
}
setInterval(()=>void autoPoetryPollTick(),30000).unref();

async function resendPendingPoetryControls(){
 try{
  const state=await autoState();
  if(Number(state.poetry_skip_button_version||0)>=1)return;
  const pipeline=(state.poetry_pipeline&&typeof state.poetry_pipeline==="object")?state.poetry_pipeline:{};
  const pending=Object.entries(pipeline).find(([,x])=>x&&x.status==="generated"&&Array.isArray(x.songs)&&x.songs.length);
  state.poetry_skip_button_version=1;
  await saveAutoState(state);
  if(!pending)return;
  const [postId,rec]=pending;
  const lines=rec.songs.map((s,i)=>"Versione "+(i+1)+" ("+(s.duration?Number(s.duration).toFixed(1)+" s":"durata n/d")+"): "+s.audio_url);
  const post=await publishedPostById(Number(postId)).catch(()=>null);
  const poemLink=post?.link||"";
  const buttons=[
   rec.songs.slice(0,2).map((s,i)=>({text:"✅ VERSIONE "+(i+1),callback_data:"poetrypick:"+postId+":"+(i+1)})),
   poemLink?[{text:"🔗 APRI POESIA",url:poemLink}]:[],
   [{text:"❌ SCARTA POESIA",callback_data:"poetryskip:"+postId}]
  ].filter(row=>row.length);
  await telegramNotify("🎙️ Fuoconero Social — poesia in attesa\n"+(rec.title||("Post "+postId))+(poemLink?"\n"+poemLink:"")+"\n\n"+lines.join("\n")+"\n\nOra puoi scegliere una versione oppure scartare la poesia senza bloccare il flusso.",buttons);
  console.log("AUTO_POETRY pending controls resent",postId);
 }catch(e){console.warn("AUTO_POETRY resend controls failed",e.message);}
}
setTimeout(()=>void resendPendingPoetryControls(),7000);

async function resendFiondeOnce(){
 try{
  const state=await autoState();
  if(Number(state.fionde_resend_version||0)>=1)return;
  const rec=state?.poetry_pipeline?.["5227"];
  state.fionde_resend_version=1;
  await saveAutoState(state);
  if(!rec||!Array.isArray(rec.songs)||!rec.songs.length)return;
  const post=await publishedPostById(5227).catch(()=>null);
  const poemLink=post?.link||"";
  const lines=rec.songs.map((s,i)=>"Versione "+(i+1)+" ("+(s.duration?Number(s.duration).toFixed(1)+" s":"durata n/d")+"): "+s.audio_url);
  const buttons=[
   rec.songs.slice(0,2).map((s,i)=>({text:"✅ VERSIONE "+(i+1),callback_data:"poetrypick:5227:"+(i+1)})),
   poemLink?[{text:"🔗 APRI POESIA",url:poemLink}]:[],
   [{text:"❌ SCARTA POESIA",callback_data:"poetryskip:5227"}]
  ].filter(row=>row.length);
  await telegramNotify("🎙️ Fuoconero Social — riprova Fionde…"+(poemLink?"\n"+poemLink:"")+"\n\n"+lines.join("\n")+"\n\nRiproponiamo la poesia con il flusso aggiornato.",buttons);
  console.log("AUTO_POETRY Fionde controls resent");
 }catch(e){console.warn("AUTO_POETRY Fionde resend failed",e.message);}
}
setTimeout(()=>void resendFiondeOnce(),10000);

const pendingPoetryStatuses=new Set(["running","generated","approved","approving","render_queued","official_starting","official_uncertain"]);
async function pendingPoetryQueue(){
 const r=redisState();if(!r)throw new Error("Redis non disponibile");
 if(r.status==="wait")await r.connect();
 const raw=await r.get(STATE_REDIS_KEY);if(!raw)throw new Error("Coda non disponibile");
 const state=JSON.parse(raw);
 return Object.entries(state.poetry_pipeline||{}).filter(([id,x])=>/^\d+$/.test(id)&&x&&pendingPoetryStatuses.has(String(x.status)));
}
async function showPendingPoetry(chatId){
 const entries=await pendingPoetryQueue();
 if(!entries.length){await telegramSend(chatId,"Coda audio libera. /revisioni mostra lo stato del testo.");return;}
 for(const [id,rec] of entries.slice(0,10)){
  const title=String(rec.title||("Post "+id)).slice(0,200);
  const label={running:"generazione in corso",generated:"attende scelta audio",approved:"audio approvato, attende Reel",approving:"salvataggio audio in corso",render_queued:"Reel accodato",official_starting:"avvio generazione",official_uncertain:"richiede verifica"}[rec.status];
  const post=await publishedPostById(Number(id)).catch(()=>null);
  const songs=rec.status==="generated"&&Array.isArray(rec.songs)?rec.songs.slice(0,2).map((song,i)=>({song,i})).filter(x=>typeof x.song?.audio_url==="string"&&/^https:\/\//i.test(x.song.audio_url)):[];
  const lines=songs.map(({song,i})=>"Versione "+(i+1)+": "+song.audio_url);
  const buttons=songs.length?[songs.map(({i})=>({text:"✅ VERSIONE "+(i+1),callback_data:"poetrypick:"+id+":"+(i+1)})),[{text:"❌ SCARTA POESIA",callback_data:"poetryskip:"+id}]]:[];
  if(post?.link)buttons.push([{text:"🔗 APRI POESIA",url:post.link}]);
  await telegramSend(chatId,"Coda poesie — "+title+"\nID "+id+" · "+label+(rec.provider==="official"?" · Suno ufficiale":" · flusso precedente")+(lines.length?"\n\n"+lines.join("\n"):""),buttons.length?buttons:null);
 }
 if(entries.length>10)await telegramSend(chatId,"Altre "+(entries.length-10)+" poesie in attesa.");
}
// Read-only diagnostic: IDs and status only, no credentials or audio URLs.
setTimeout(async()=>{try{const entries=await pendingPoetryQueue();console.log("SUNO POETRY QUEUE",JSON.stringify(entries.map(([id,r])=>({id,status:r.status,provider:r.provider==="official"?"official":"legacy",songs:Array.isArray(r.songs)?r.songs.length:0}))));}catch{console.warn("SUNO POETRY QUEUE unavailable");}},14000).unref();

async function startOfficialPoetry(state,post,poem){
 const id=String(post.id),pipeline=state.poetry_pipeline??{},rendered=new Set((state.poetry_rendered||[]).map(String));
  // Reserve durably before the metered call. Never replay an uncertain creation automatically.
  const r=redisState();if(!r)throw new Error("Redis required for official poetry");
  if(r.status==="wait")await r.connect();
  const reservation="fuoconero:suno:poetry:reservation:v1:"+id;
  if(!(await r.set(reservation,"reserved","NX")))return;
  pipeline[id]={post_id:Number(post.id),title:post.title,provider:"official",status:"official_starting",created_at:Date.now(),updated_at:Date.now()};
  state.poetry_pipeline=pipeline;await saveAutoState(state);
  try{
   const result=await officialPoetryClient().createPoetry({postId:Number(post.id),title:post.title,script:poem});
   if(result.existing){
    pipeline[id].status="existing_audio";rendered.add(id);
    rememberPoetryHistory(state,post.id,post.title,"existing_audio",{dedupe_source:"official_suno_library"});
    state.poetry_rendered=[...rendered].slice(-1000);await saveAutoState(state);return;
   }
   Object.assign(pipeline[id],{status:"running",task_id:"official:"+id,clip_ids:result.ids,updated_at:Date.now()});
   rememberPoetryHistory(state,post.id,post.title,"running",{source:"official_suno",clip_ids:result.ids});
   await saveAutoState(state);
   await telegramNotify("🎙️ Suno ufficiale — "+post.title+"\nRecitazione in preparazione. Nessuna pubblicazione senza approvazione.");
  }catch(e){
   pipeline[id].status="official_uncertain";pipeline[id].last_error="Verifica manuale necessaria";await saveAutoState(state);
   console.warn("Official Suno poetry stopped for review",id);
   await telegramNotify("⚠️ Suno ufficiale — "+post.title+"\nGenerazione bloccata per verifica. Non ritento automaticamente per evitare doppioni o spese.");
  }

}

// Advance only confirmed editorial decisions; never resubmit a metered request.
let approvalBusy=false;
async function advanceApprovedPoetry(){
 if(approvalBusy||!editorialReviewRequired())return;
 approvalBusy=true;
 let rec;
 try{
  const redis=redisState();
  const review=await reviewRead(redis);
  rec=review.records[review.active];
  if(rec&&["approved","kept"].includes(rec.status)){
   let poem=await publishedPoemText(rec.post_id,{strict:true});
   const hash=rec.status==="approved"?rec.proposed_hash:rec.original_hash;
   if(!poem)throw Error("source");
   if(poemDigest(poem)!==hash){
    if(rec.status!=="approved"||poemDigest(poem)!==rec.original_hash)throw Error("changed");
    const result=await wp("POST","/poetry-review/confirm",{id:rec.id,post_id:rec.post_id,original_hash:rec.original_hash,hash});
    if(result.status!==200||!result.data?.revision)throw Error("backup");
    poem=await publishedPoemText(rec.post_id,{strict:true});
    if(!poem||poemDigest(poem)!==hash)throw Error("verify");
   }
   const done=await reviewWrite(redis,{type:"applied",id:rec.id,hash,now:Date.now()});
   if(done.result==="applied")console.log("POETRY_REVIEW applied",rec.post_id,rec.id);
  }
  const fresh=await reviewRead(redis);
  const state=await autoState(), pipeline=state.poetry_pipeline||{};
  const jobs=Object.values(fresh.records).filter(x=>x.status==="applied"&&(x.id==="dec140000015a846df0c"||x.decided_at>=Date.UTC(2026,11,14,15,18))&&
   ![10770,1943,2293].includes(x.post_id)&&!pipeline[x.post_id]&&!AUTO_POETRY_MANUAL_DONE.has(x.post_id)&&
   !(state.poetry_rendered||[]).map(Number).includes(x.post_id)).sort((a,b)=>a.decided_at-b.decided_at);
  rec=jobs[0];
  if(!rec||autoReelBusy||autoPoetryPollBusy||Object.values(pipeline).some(x=>pendingPoetryStatuses.has(x?.status)))return;
  // Owner-confirmed requests use the same Suno OAuth path as the private command. Leave unattended scans unchanged.
  if(process.env.FNS_SUNO_OAUTH_PILOT!=="1"||!process.env.FNS_TELEGRAM_CHAT_ID)throw Error("configuration");
  const now=Date.now(), fmt=new Intl.DateTimeFormat("en-GB",{timeZone:"Europe/Rome",hour:"2-digit",hourCycle:"h23"});
  if(Number(fmt.format(now))<8||now-Number(state.poetry_last_proposal_at||0)<7200000)return;
  const day=new Intl.DateTimeFormat("en-GB",{timeZone:"Europe/Rome"});
  if(Object.values(pipeline).filter(x=>x?.created_at&&day.format(x.created_at)===day.format(now)).length>=6)return;
  if(await redis.get("fuoconero:suno:poetry:reservation:v1:"+rec.post_id))throw Error("reserved");
  await testOfficialPoetry(rec.post_id,rec.applied_hash);
  console.log("POETRY_REVIEW audio",rec.post_id,rec.id,(await autoState()).poetry_pipeline?.[rec.post_id]?.status||"reserved");
 }catch(e){
  const reason=/not connected/i.test(e.message)?"Suno non collegato":/profile mismatch|plan missing/i.test(e.message)?"profilo Suno":/cronologia|Audio già/.test(e.message)?"audio o storico già presente":["reserved","source","changed","backup","verify","configuration"].includes(e.message)?e.message:"preflight";
  console.warn("POETRY_REVIEW blocked",rec?.post_id,reason);
  if(rec&&await redisState().set("fuoconero:review:warn:"+rec.id+":"+reason,"1","EX",86400,"NX").catch(()=>false))
   await telegramNotify("Verifica richiesta per "+rec.title+" ("+reason+"). Nessun reinvio automatico di richieste Suno incerte.");
 }finally{approvalBusy=false;}
}
setInterval(()=>void advanceApprovedPoetry().catch(()=>{}),60000).unref();
async function testOfficialPoetry(postId,expectedHash=null){
 if(autoReelBusy||autoPoetryPollBusy)throw new Error("Coda occupata: nessuna generazione avviata");
 autoReelBusy=true;
 try{
  const state=await autoState(),pipeline=state.poetry_pipeline??{};
  if(Object.values(pipeline).some(x=>x&&pendingPoetryStatuses.has(String(x.status))))throw new Error("Esiste una poesia in lavorazione o in attesa: invia /suno_queue per vedere quale e recuperare i pulsanti.");
  const post=await publishedPostById(postId);
  if(!post||!(post.categories||[]).map(Number).includes(14831))throw new Error("Poesia pubblicata non trovata");
  if(pipeline[String(postId)]||(state.poetry_rendered||[]).map(String).includes(String(postId))||AUTO_POETRY_MANUAL_DONE.has(postId)||poetryHistoryEvidence(state,post))throw new Error("Poesia già presente nella cronologia: test annullato per evitare doppioni");
  const audio=await poetryAudioStatus(postId,{strict:true});
  if(audio.status!=="missing"||audio.audio_url||audio.drive_file_id)throw new Error("Audio già presente o stato non certo");
  const poem=await publishedPoemText(postId,{strict:true});
  if(!poem||poem.length<20||poem.length>4800)throw new Error("Testo non adatto o contiene media");
  if(expectedHash&&poemDigest(poem)!==expectedHash)throw Error("changed");
  await officialPoetryClient().mcpCheck(false,{mode:"poetry",verifyProfile:true});
  state.poetry_pipeline=pipeline;state.poetry_last_proposal_at=Date.now();
  await startOfficialPoetry(state,post,poem);
 }finally{autoReelBusy=false;}
}

// Editorial discovery is deliberately independent of the audio/render queue.
// Read-only candidate scan; the private request import remains the only submit path.
let editorialScanBusy=false,editorialPage=1,editorialOffset=0;
async function editorialDiscoveryTick(){
 if(!editorialReviewRequired()||editorialScanBusy)return;
 editorialScanBusy=true;
 try{
  const review=await reviewRead(redisState());
  const active=review.records[review.active];
  if(active){
   if(["approved","kept"].includes(active.status)){
    const poem=await publishedPoemText(active.post_id,{strict:true});
    if(poem){
     const gate=reviewGate(review,active.post_id,poem);
     if(gate.allow&&!gate.alreadyApplied){
      const applied=await reviewWrite(redisState(),{type:"applied",id:active.id,hash:poemDigest(poem),now:Date.now()});
      if(applied.result==="applied")console.log("POETRY_REVIEW applied",active.post_id,active.id);
     }
    }
   }
   return; // Never queue a second outstanding editorial decision.
  }
  const state=await autoState();
  const pipeline=state.poetry_pipeline||{};
  const rendered=new Set((state.poetry_rendered||[]).map(String));
  const reviewed=new Set(Object.values(review.records).filter(x=>x.status==="applied").map(x=>String(x.post_id)));
  const batch=await recentPublishedPoems(editorialPage,"asc");
  if(!batch.length){editorialPage=1;editorialOffset=0;return;}
  let checked=0;
  while(editorialOffset<batch.length&&checked<5){
   const post=batch[editorialOffset],id=String(post.id);
   if([10770,1943].includes(Number(id))||rendered.has(id)||reviewed.has(id)||pipeline[id]||AUTO_POETRY_MANUAL_DONE.has(Number(id))||poetryHistoryEvidence(state,post)){editorialOffset++;continue;}
   checked++;
   const poem=await publishedPoemText(post.id,{strict:true});
   if(!poem||poem.length<20||poem.length>4800){editorialOffset++;continue;}
   const audio=await poetryAudioStatus(post.id,{strict:true});
   if(audio.status!=="missing"||audio.audio_url||audio.drive_file_id){editorialOffset++;continue;}
   const fresh=await reviewRead(redisState());
   if(fresh.active)return;
   const gate=reviewGate(fresh,post.id,poem);
   if(!gate.allow&&gate.reason==="needs_review"){
    console.log("POETRY_REVIEW candidate",post.id,poemDigest(poem),gate.reason);
    return; // Keep offering the same candidate until a private proposal is imported.
   }
   editorialOffset++;
  }
  if(editorialOffset>=batch.length){editorialPage=batch.length<50?1:editorialPage+1;editorialOffset=0;}
 }catch(e){console.warn("POETRY_REVIEW discovery failed",e.message);}
 finally{editorialScanBusy=false;}
}
setInterval(()=>void editorialDiscoveryTick(),15*60*1000).unref();

async function autoPoetryBranch(state){
 const pipeline=(state.poetry_pipeline&&typeof state.poetry_pipeline==="object")?state.poetry_pipeline:{};
 const rendered=new Set(Array.isArray(state.poetry_rendered)?state.poetry_rendered.map(String):[]);
 let manualCleanup=false;
 for(const doneId of AUTO_POETRY_MANUAL_DONE){
  const key=String(doneId);
  if(pipeline[key]){delete pipeline[key];manualCleanup=true;}
  rendered.add(key);
 }
 if(manualCleanup)state.poetry_last_scan=0;
 state.poetry_pipeline=pipeline;
 state.poetry_rendered=[...rendered].slice(-1000);
 if(Number(state.poetry_resume_version||0)<1){
  state.poetry_last_scan=0;
  state.poetry_resume_version=1;
  await saveAutoState(state);
  console.log("AUTO_POETRY resume migration applied");
 }
 if(Number(state.poetry_extractor_version||0)<2){
  for(const [id,rec] of Object.entries(pipeline)){
   if(rec?.status==="skipped_too_long"){delete pipeline[id];rendered.delete(String(id));}
  }
  state.poetry_extractor_version=2;
  state.poetry_pipeline=pipeline;
  state.poetry_rendered=[...rendered].slice(-1000);
  await saveAutoState(state);
  console.log("AUTO_POETRY extractor migration v2 applied");
 }
 if(Number(state.poetry_pagination_version||0)<2){
  state.poetry_pagination_version=2;
  if(!Number(state.poetry_archive_page))state.poetry_archive_page=2;
  state.poetry_archive_exhausted=false;
  state.poetry_last_scan=0;
  await saveAutoState(state);
  console.log("AUTO_POETRY pagination migration v2 applied");
 }
 const now=Date.now();
 const lastScan=Number(state.poetry_last_scan||0);
 if(now-lastScan<15*60*1000){console.log("AUTO_POETRY throttled",Math.round((15*60*1000-(now-lastScan))/1000),"s");return;}
 state.poetry_last_scan=now;

 let poems;
 try{poems=await recentPublishedPoems(1);}
 catch(e){
  if(/HTTP 429/.test(String(e.message||""))){
   console.warn("AUTO_POETRY WordPress rate limited — retry next scheduled scan");
   state.poetry_pipeline=pipeline;state.poetry_rendered=[...rendered].slice(-1000);return;
  }
  throw e;
 }

 // If one poem is already in-flight or awaiting approval, only inspect that one.
 const waitingEntry=Object.entries(pipeline).find(([,x])=>x&&(["running","generated","approved"].includes(String(x.status||""))||(x.provider==="official"&&["approving","render_queued","official_starting","official_uncertain"].includes(String(x.status||"")))));
 if(waitingEntry){
  const [id,rec]=waitingEntry;
  if(rec.status==="approved"&&/^https:\/\//i.test(String(rec.selected_audio_url||""))){
   const post=await publishedPostById(Number(id)).catch(()=>null);
   if(post){
    const {scenes,publication}=await checkedAutoPackage(post,"poesie");
    const payload={
     request_id:"fuoconero-auto-poetry-v2-post-"+post.id+"-reel-story",
     post_id:Number(post.id),category:"poesie",
     music_id:process.env.FNS_AUTO_MUSIC_ID||"1Tf5mgp47tL7Gx1DB_yh0j39p06xIl62B",
     outputs:{reel:{preset:"poesia",scene_texts:scenes.reel},story:{preset:"story",scene_texts:scenes.story}},
     publication,publication_authorized:false
    };
    const created=await wp("POST","/reel-maker/render-jobs",payload);
    console.log("AUTO_POETRY enqueue Telegram-approved",post.id,created.status,JSON.stringify(created.data));
    if(created.status>=200&&created.status<300||isExistingRender(created)){
     rendered.add(String(post.id));rec.status="rendered";rec.updated_at=Date.now();
     state.poetry_rendered=[...rendered].slice(-1000);
     if(created.status>=200&&created.status<300){
      await telegramNotify("🖋️ Fuoconero Social\nRecitazione approvata:\n"+post.title+"\n\n⚙️ Reel + Story accodati automaticamente.");
      void pump();
     }
    }
   }
  }else if(rec.status==="generated"){
   const audio=await poetryAudioStatus(Number(id));
   if(audio.status==="approved"&&/^https:\/\//i.test(audio.audio_url)){
    const post=await publishedPostById(Number(id)).catch(()=>null);
    if(post){
     const {scenes,publication}=await checkedAutoPackage(post,"poesie");
     const payload={
      request_id:"fuoconero-auto-poetry-v1-post-"+post.id+"-reel-story",
      post_id:Number(post.id),category:"poesie",
      music_id:process.env.FNS_AUTO_MUSIC_ID||"1Tf5mgp47tL7Gx1DB_yh0j39p06xIl62B",
      outputs:{reel:{preset:"poesia",scene_texts:scenes.reel},story:{preset:"story",scene_texts:scenes.story}},
      publication,publication_authorized:false
     };
     const created=await wp("POST","/reel-maker/render-jobs",payload);
     console.log("AUTO_POETRY enqueue approved",post.id,created.status,JSON.stringify(created.data));
     if(created.status>=200&&created.status<300||isExistingRender(created)){
      rendered.add(String(post.id));rec.status="rendered";rec.updated_at=Date.now();
      state.poetry_rendered=[...rendered].slice(-1000);
      if(created.status>=200&&created.status<300){
       await telegramNotify("🖋️ Fuoconero Social\nAudio poesia approvato:\n"+post.title+"\n\n⚙️ Reel + Story accodati con la recitazione scelta.");
       void pump();
      }
     }
    }
   }
  }
  state.poetry_pipeline=pipeline;state.poetry_rendered=[...rendered].slice(-1000);
  console.log("AUTO_POETRY waiting",id,rec.status,rec.title||"");
  // A generated poem is only waiting for Gianni's choice on Telegram.
  // It must not block the next hourly proposal; dedupe guards prevent repeats.
  if(rec.status!=="generated"||officialPoetryEnabled()||rec.provider==="official")return;
  console.log("AUTO_POETRY generated pending choice — allowing next hourly proposal");
 }

 // Human-friendly pacing: new poetry proposals are at most hourly and sleep overnight.
 // Existing approvals/renders can still be processed immediately; this gate only affects NEW poems.
 const poetryMinIntervalMs=(officialPoetryEnabled()?120:Math.max(30,Number(process.env.FNS_AUTO_POETRY_MIN_INTERVAL_MINUTES)||60))*60*1000;
 const romeHour=Number(new Intl.DateTimeFormat("en-GB",{timeZone:"Europe/Rome",hour:"2-digit",hourCycle:"h23"}).format(new Date()));
 const quietStart=officialPoetryEnabled()?0:Math.max(0,Math.min(23,Number(process.env.FNS_AUTO_POETRY_QUIET_START_HOUR)||23));
 const quietEnd=officialPoetryEnabled()?8:Math.max(0,Math.min(23,Number(process.env.FNS_AUTO_POETRY_QUIET_END_HOUR)||8));
 const inQuietHours=quietStart>quietEnd?(romeHour>=quietStart||romeHour<quietEnd):(romeHour>=quietStart&&romeHour<quietEnd);
 if(inQuietHours){
  console.log("AUTO_POETRY quiet hours",romeHour,"Europe/Rome — no new poetry proposal");
  return;
 }
 const lastProposal=Number(state.poetry_last_proposal_at||0);
 if(lastProposal&&now-lastProposal<poetryMinIntervalMs){
  console.log("AUTO_POETRY proposal cooldown",Math.ceil((poetryMinIntervalMs-(now-lastProposal))/60000),"min");
  return;
 }

 // Process exactly one new poem per scan to avoid hammering WordPress and the audio API.
 // Multi-source duplicate guard: durable history + previous manual spoken commands + current pipeline.
 const pickCandidate=(batch)=>{
  for(const candidate of batch||[]){
   const candidateId=String(candidate.id);
   if(rendered.has(candidateId)||AUTO_POETRY_MANUAL_DONE.has(Number(candidate.id))||pipeline[candidateId])continue;
   // A Suno player is already published. A pending video must not trigger
   // another Suno request or turn into a false manual_done render.
   if(state.poetry_history?.[candidateId]?.source==="published_suno_player")continue;
   if(officialPoetryEnabled()&&poetryTitleKey(candidate.title)==="l ultimo graffio")continue;
   const evidence=poetryHistoryEvidence(state,candidate);
   if(evidence){
    rendered.add(candidateId);
    rememberPoetryHistory(state,candidate.id,candidate.title,"manual_done",{dedupe_source:evidence.source,dedupe_status:evidence.status});
    console.log("AUTO_POETRY duplicate guard skip",candidate.id,evidence.source,evidence.status,candidate.title);
    continue;
   }
   return candidate;
  }
  return null;
 };

 let post=pickCandidate(poems);
 if(!post&&!state.poetry_archive_exhausted){
  let page=Math.max(2,Number(state.poetry_archive_page)||2);
  const maxPages=Math.max(1,Math.min(10,Number(process.env.FNS_AUTO_POETRY_PAGES_PER_SCAN)||5));
  for(let scanned=0;scanned<maxPages&&!post;scanned++,page++){
   let batch;
   await sleep(1500);
   try{batch=await recentPublishedPoems(page);}
   catch(e){
    if(/HTTP 429/.test(String(e.message||""))){
     state.poetry_last_scan=Date.now()-10*60*1000;
     console.warn("AUTO_POETRY WordPress archive rate limited — retry in about 5 minutes");
     break;
    }
    throw e;
   }
   console.log("AUTO_POETRY archive page",page,"items",batch.length);
   post=pickCandidate(batch);
   if(post){
    state.poetry_archive_page=page;
    break;
   }
   if(batch.length<50){
    state.poetry_archive_exhausted=true;
    state.poetry_archive_page=page;
    console.log("AUTO_POETRY archive exhausted",page);
    break;
   }
   state.poetry_archive_page=page+1;
  }
 }
 if(!post){
  state.poetry_pipeline=pipeline;state.poetry_rendered=[...rendered].slice(-1000);await saveAutoState(state);
  console.log("AUTO_POETRY no candidate",state.poetry_archive_exhausted?"archive-exhausted":"archive-page="+String(state.poetry_archive_page||2));
  return;
 }

 const id=String(post.id);
 // Reserve this hourly slot as soon as a candidate is selected, even if it is later skipped.
 state.poetry_last_proposal_at=now;
 const audio=await poetryAudioStatus(post.id,{strict:officialPoetryEnabled()});
 if(audio.status==="approved"&&/^https:\/\//i.test(audio.audio_url)){
  const {scenes,publication}=await checkedAutoPackage(post,"poesie");
  const payload={
   request_id:"fuoconero-auto-poetry-v1-post-"+post.id+"-reel-story",
   post_id:Number(post.id),category:"poesie",
   music_id:process.env.FNS_AUTO_MUSIC_ID||"1Tf5mgp47tL7Gx1DB_yh0j39p06xIl62B",
   outputs:{reel:{preset:"poesia",scene_texts:scenes.reel},story:{preset:"story",scene_texts:scenes.story}},
   publication,publication_authorized:false
  };
  const created=await wp("POST","/reel-maker/render-jobs",payload);
  console.log("AUTO_POETRY enqueue existing approved",post.id,created.status,JSON.stringify(created.data));
  if(created.status>=200&&created.status<300||isExistingRender(created)){
   rendered.add(id);state.poetry_rendered=[...rendered].slice(-1000);
   if(created.status>=200&&created.status<300){await telegramNotify("🖋️ Fuoconero Social\nPoesia con audio approvato rilevata:\n"+post.title+"\n\n⚙️ Reel + Story accodati.");void pump();}
  }
  state.poetry_pipeline=pipeline;return;
 }

 if(officialPoetryEnabled()&&(audio.status!=="missing"||audio.audio_url||audio.drive_file_id)){
  console.warn("AUTO_POETRY existing or uncertain audio skipped",post.id);
  return;
 }
 const poem=await publishedPoemText(post.id,{strict:officialPoetryEnabled()});
 if(!poem||poem.length<20){
  console.warn("AUTO_POETRY empty poem",post.id);
  rendered.add(id);state.poetry_rendered=[...rendered].slice(-1000);state.poetry_pipeline=pipeline;return;
 }
 if(poem.length>4800){
  console.warn("AUTO_POETRY poem too long",post.id,"chars",poem.length,post.title);
  pipeline[id]={post_id:Number(post.id),title:post.title,status:"skipped_too_long",chars:poem.length,updated_at:Date.now()};
  rendered.add(id);state.poetry_pipeline=pipeline;state.poetry_rendered=[...rendered].slice(-1000);await saveAutoState(state);
  await telegramNotify("⏭️ Fuoconero Social — poesia saltata\n"+post.title+"\n\nTesto troppo lungo per la generazione automatica ("+poem.length+" caratteri; limite API 5000). Cercherò automaticamente la prossima poesia adatta.");
  return;
 }
 if(editorialReviewRequired()){
  const gate=reviewGate(await reviewRead(redisState()),post.id,poem);
  if(!gate.allow){
   console.log("AUTO_POETRY editorial gate",post.id,gate.reason);
   return;
  }
  if(!gate.alreadyApplied){
   const applied=await reviewWrite(redisState(),{type:"applied",id:gate.id,hash:poemDigest(poem),now:Date.now()});
   if(applied.result!=="applied")return;
   console.log("POETRY_REVIEW applied",post.id,gate.id);
  }
 }
 if(officialPoetryEnabled()){await startOfficialPoetry(state,post,poem);return;}
 const created=await sunoCreateMusic({
  title:post.title,prompt:poem,
  tags:"spoken word, Italian male voice, poetry recital, dark ambient, intimate, slow, expressive narration, no singing, no melodic vocal, natural pauses, emotional but restrained",
  mv:"chirp-v6"
 });
 pipeline[id]={post_id:Number(post.id),title:post.title,task_id:created.task_id,status:"running",created_at:Date.now(),updated_at:Date.now()};
 state.poetry_pipeline=pipeline;state.poetry_rendered=[...rendered].slice(-1000);await saveAutoState(state);
 console.log("AUTO_POETRY generation started",post.id,created.task_id,post.title);
 await telegramNotify("🖋️ Fuoconero Social\nPoesia trovata automaticamente:\n"+post.title+"\n"+(post.link||"")+"\n\n🎙️ Sto preparando 2 recitazioni. Nessun Reel verrà creato prima della tua scelta.");
}

// A newly published poem with its chosen Suno player is already editorially
// complete. Route only the video preview through the shared signature path;
// do not create or download any audio, and do not touch the historical review.
const publishedPoetryVideoBusy=new Set();
function publishedSunoPoemFromHtml(html){
 const raw=String(html||"");
 const player=raw.match(/<div\b[^>]*class=(["'])[^"']*\bfuoconero-poem-audio\b[^"']*\1[^>]*>([\s\S]*?)<\/div>/i);
 const marked=poetryHtmlFromPost(raw);
 // Require the standard dedicated player (or a separately marked poem)
 // and an actual Suno embed, not merely a hyperlink or mention of Suno.
 if(!player&&marked===raw)return null;
 const embed=(player?.[2]||raw).match(/<iframe\b[^>]*\bsrc\s*=\s*(["'])https:\/\/suno\.com\/embed\/([a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12})(?:\?[^"']*)?\1/i);
 if(!embed)return null;
 const poemHtml=marked!==raw?marked:raw.replace(player[0],"");
 const poem=poemTextFromHtml(poemHtml.replace(/<p\b[^>]*>\s*<em>\s*Giovanni Todini\s*·[\s\S]*?<\/em>\s*<\/p>/gi,""));
 const lines=poem.split(/\r?\n/).map(x=>x.trim()).filter(Boolean);
 if(lines.length<4||poem.length<20||poem.length>4800)return null;
 return {poem,clip:embed[2].toLowerCase()};
}
async function publishedSunoPoem(postId){
 const u=new URL(BASE+"/wp-json/wp/v2/posts/"+encodeURIComponent(postId));
 u.searchParams.set("context","view");u.searchParams.set("_fields","id,status,content");
 u.searchParams.set("_fns_video_fresh",crypto.randomUUID());
 const r=await fetch(u,{headers:{"user-agent":"FuoconeroSocialBridge/manual-poetry-video-v1","cache-control":"no-cache, no-store, max-age=0"},cache:"no-store",signal:AbortSignal.timeout(30000)});
 if(!r.ok)throw Error("WordPress manual poetry lookup HTTP "+r.status);
 const p=await r.json();
 if(Number(p?.id)!==Number(postId)||p?.status!=="publish")return null;
 return publishedSunoPoemFromHtml(p?.content?.rendered||p?.content||"");
}
function publishedPoetryVideoHandled(state,id){
 const record=state?.poetry_pipeline?.[id];
 const history=state?.poetry_history?.[id];
 // Match by post ID, not title: a newly written poem may share a title
 // with an unrelated older poem.
 return AUTO_POETRY_MANUAL_DONE.has(Number(id))||
  (state?.poetry_rendered||[]).map(String).includes(id)||
  ["rendered","published","manual_done"].includes(String(record?.status||""))||
  ["rendered","published","manual_done"].includes(String(history?.status||""))||
  (state?.approval_queue||[]).some(x=>String(x?.post_id)===id)||
  Object.entries(state?.telegram_archive_history||{}).some(([key,value])=>key.split(":")[0]===id&&(!!value?.render_job_id||value?.status==="requested"));
}
// A duplicate/uncertain response is NOT a successful render without a job ID.
// Reserve before contacting WordPress: if the request times out, do not replay
// an uncertain upload or mark the poem as seen. The worker keeps the poetry sigla.
const publishedPoetryRequestId=id=>"fuoconero-auto-poetry-v4-post-"+id+"-reel-story";
async function confirmedPublishedPoetryJob(created,postId){
 const jobId=String(created?.data?.render_job_id||"").trim();
 if(!jobId||String(created?.data?.status||"").toLowerCase()==="failed")return "";
 if(created?.data?.post_id!=null&&Number(created.data.post_id)!==Number(postId))return "";
 if(created.status>=200&&created.status<300)return jobId;
 if(!isExistingRender(created))return "";
 const check=await wp("GET","/reel-maker/render-jobs/"+encodeURIComponent(jobId));
 return check.status===200&&Number(check.data?.post_id)===Number(postId)&&
  String(check.data?.status||"").toLowerCase()!=="failed"?jobId:"";
}
async function requestPublishedPoetryVideo(state,postId,scenes,publication){
 const id=String(postId);
 const holds=state.poetry_video_unconfirmed||(state.poetry_video_unconfirmed={});
 if(holds[id])return {created:null,jobId:""};
 const requestId=publishedPoetryRequestId(id);
 holds[id]={request_id:requestId,status:"requesting",updated_at:Date.now()};
 await saveAutoState(state);
 let created,jobId="";
 try{
  created=await wp("POST","/reel-maker/render-jobs",{
   request_id:requestId,post_id:Number(postId),category:"poesie",
   music_id:process.env.FNS_AUTO_MUSIC_ID||"1Tf5mgp47tL7Gx1DB_yh0j39p06xIl62B",
   outputs:{reel:{preset:"poesia",scene_texts:scenes.reel},story:{preset:"story",scene_texts:scenes.story}},
   publication,publication_authorized:false
  });
  jobId=await confirmedPublishedPoetryJob(created,postId);
 }catch(e){console.warn("AUTO_POETRY published video request uncertain",id,String(e?.name||"error"));}
 if(jobId){
  // The caller persists the confirmed job together with removal of this hold.
  delete holds[id];
  return {created,jobId};
 }
 const code=String(created?.data?.code||created?.data?.error||"").replace(/[^a-zA-Z0-9_-]/g,"").slice(0,100);
 holds[id]={...holds[id],status:"unconfirmed",http_status:created?.status||null,error_code:code,updated_at:Date.now()};
 await saveAutoState(state);
 console.warn("AUTO_POETRY published video unconfirmed",id,created?.status||"no response",code);
 await telegramNotify("⚠️ Fuoconero Social\nReel + Story della poesia "+id+" non confermati. Nessun doppione automatico; verifica della coda necessaria. Nessuna pubblicazione social.");
 return {created,jobId:""};
}
// Recover only the two known false positives from the legacy v3 route.
// Never remove a genuine job or an independent approval/archive record.
function repairPublishedPoetryFalsePositives(state){
 const repaired=[];
 for(const id of ["11615","11619"]){
  const h=state.poetry_history?.[id],p=state.poetry_pipeline?.[id];
  if(h?.source!=="published_suno_player"||h.status!=="rendered"||h.render_job_id)continue;
  if(p&&(p.render_job_id||["rendered","published","manual_done"].includes(String(p.status||""))))continue;
  if((state.approval_queue||[]).some(x=>String(x?.post_id)===id))continue;
  if(Object.entries(state.telegram_archive_history||{}).some(([key,x])=>key.split(":")[0]===id&&(x?.render_job_id||x?.status==="requested")))continue;
  state.seen=(state.seen||[]).filter(x=>String(x)!==id);
  state.poetry_rendered=(state.poetry_rendered||[]).filter(x=>String(x)!==id);
  state.poetry_history[id]={...h,status:"existing_audio",video_recovery:"v4",updated_at:Date.now()};
  repaired.push(id);
 }
 return repaired;
}
async function queuePublishedPoetryPreview(state,post,age){
 const id=String(post.id);
 // A 48-hour window catches a fresh post and retries, not the historical archive.
 if(age<0||age>48*60*60*1000||publishedPoetryVideoBusy.has(id))return false;
 publishedPoetryVideoBusy.add(id);
 try{
  const fresh=await autoState();
  if(publishedPoetryVideoHandled(state,id)||publishedPoetryVideoHandled(fresh,id)){
   // Preserve the fresh same-post duplicate evidence when an archive action
   // just completed after this automatic scan loaded its state.
   state.poetry_rendered=[...new Set([...(state.poetry_rendered||[]).map(String),...(fresh.poetry_rendered||[]).map(String)])].slice(-1000);
   state.telegram_archive_history={...(state.telegram_archive_history||{}),...(fresh.telegram_archive_history||{})};
   state.poetry_history={...(state.poetry_history||{}),...(fresh.poetry_history||{})};
   return true;
  }
  const pipeline=state.poetry_pipeline?.[id]||fresh.poetry_pipeline?.[id];
  // The other flow owns recordings which are still awaiting a Telegram decision.
  if(pipeline&&pendingPoetryStatuses.has(String(pipeline.status||"")))return false;
  const published=await publishedSunoPoem(post.id);
  if(!published||!poetryRenderAudio(post.id,"poesie"))return false;
  // Existing published Suno audio is independent of the video job. Keep
  // generation deduplicated even if video submission is unconfirmed.
  state.poetry_history={...(state.poetry_history||{}),[id]:{...(state.poetry_history?.[id]||{}),
   post_id:Number(post.id),title:post.title,title_key:poetryTitleKey(post.title),status:"existing_audio",
   source:"published_suno_player",selected_audio_id:published.clip,updated_at:Date.now()}};
  const hold=state.poetry_video_unconfirmed?.[id]||fresh.poetry_video_unconfirmed?.[id];
  if(hold){
   state.poetry_video_unconfirmed={...(state.poetry_video_unconfirmed||{}),[id]:hold};
   console.log("AUTO_POETRY published video held for verification",id,hold.status);
   return false;
  }
  const {scenes,publication}=await checkedAutoPackage(post,"poesie",published.poem);
  const {created,jobId}=await requestPublishedPoetryVideo(state,id,scenes,publication);
  if(!jobId)return false;
  const successful=created.status>=200&&created.status<300;
  state.poetry_rendered=[...new Set([...(state.poetry_rendered||[]).map(String),id])].slice(-1000);
  state.poetry_history={...(state.poetry_history||{}),[id]:{...(state.poetry_history?.[id]||{}),
   post_id:Number(post.id),title:post.title,title_key:poetryTitleKey(post.title),status:"rendered",updated_at:Date.now(),
   source:"published_suno_player",selected_audio_id:published.clip,render_job_id:jobId}};
  // Persist the post-specific evidence before notifications; the deterministic
  // request ID also makes retry after an interrupted save safe.
  await saveAutoState(state);
  console.log("AUTO_POETRY published player video queued",id,created.status,jobId);
  const createdAt=Number(created?.data?.created_at)||0;
  if(successful&&(!createdAt||Date.now()-createdAt*1000<=120000)){
   await telegramNotify("🖋️ Fuoconero Social\nNuova poesia con recitazione già pubblicata:\n"+post.title+"\n\n⚙️ Reel + Story accodati con la sigla Non sono un poeta. Nessuna pubblicazione social senza approvazione.");
  }
  void pump();
  return true;
 }catch(e){console.warn("AUTO_POETRY published player video check failed",id,e.message);return false;}
 finally{publishedPoetryVideoBusy.delete(id);}
}

async function autoReelTick(){
 if(autoReelBusy)return;autoReelBusy=true;
 try{
  const postTime=p=>new Date((p.date_gmt||p.date)+"Z").getTime();
  const posts=(await recentPublishedPosts()).sort((a,b)=>postTime(a)-postTime(b));
  console.log("AUTO_REEL scan",posts.length,posts.map(p=>({id:p.id,date:p.date,date_gmt:p.date_gmt,categories:p.categories,title:p.title})));
  const state=await autoState();
  const repaired=repairPublishedPoetryFalsePositives(state);
  if(repaired.length){
   await saveAutoState(state);
   console.log("POETRY_RECOVERY cleared unconfirmed legacy render",repaired.join(","));
  }
  const seen=new Set((state.seen||[]).map(String));
  // One-shot recovery for the poisoned legacy 7945 render job. A distinct
  // request id creates a fresh durable job; anti-duplicate protection then
  // resumes normally instead of re-enqueuing the zombie every scan.
  const recoverNonce=String(process.env.FNS_RECOVER_NONCE||"default");
  const recoverExtraPostIds=String(process.env.FNS_RECOVER_EXTRA_POST_IDS||"")
   .split(",").map(x=>Number(x.trim())).filter(Boolean);
  // Recovery isolato del post Livorno 10531, in seguito al vecchio filtro categorie.
  // Questa strada è non pubblicante e resta una tantum grazie alla chiave Redis recovered_*.
  if(!recoverExtraPostIds.includes(10531))recoverExtraPostIds.push(10531);
  // One-shot, non-publishing recovery for the 2026-11-08 Reel Worker wp_tempnam() upload failure.
  if(!recoverExtraPostIds.includes(8720))recoverExtraPostIds.push(8720);
  const recoverPostIds=[...new Set([
   ...String(process.env.FNS_RECOVER_POST_IDS||process.env.FNS_RECOVER_POST_ID||"")
    .split(",").map(x=>Number(x.trim())).filter(Boolean),
   ...recoverExtraPostIds
  ])];
  const recoveryFor=postId=>{
   const id=Number(postId),nonce=id===8720?"wp-tempnam-repair-20261108":recoverNonce;
   const key="recovered_"+id+"_"+nonce;
   return recoverPostIds.includes(id)&&!state[key]?{id,key,nonce}:null;
  };
  const now=Date.now(),firstRun=!state.initialized;
  for(const post of posts){
   const recovery=recoveryFor(post.id);
   if(seen.has(String(post.id))&&!recovery){console.log("AUTO_REEL skip seen",post.id,post.title);continue;}
   const age=now-postTime(post);
   // On first startup ignore future/scheduled posts WITHOUT marking them seen,
   // otherwise a post discovered a few minutes before its publish time would
   // never be rendered when it actually becomes public.
   if(firstRun&&age<0){console.log("AUTO_REEL skip future first-run",post.id,Math.round(age/60000),post.title);continue;}
   // Old archive posts are marked seen to prevent backfill.
   if(firstRun&&age>120*60*1000){console.log("AUTO_REEL skip first-run age",post.id,Math.round(age/60000),post.title);seen.add(String(post.id));continue;}
   const cats=(post.categories||[]).map(String),category=cats.map(x=>AUTO_REEL_CATEGORY_IDS[x]).find(Boolean);
   if(!category){console.log("AUTO_REEL skip category",post.id,cats,post.title);seen.add(String(post.id));continue;}
   if(category==="poesie"){
    if(await queuePublishedPoetryPreview(state,post,age))seen.add(String(post.id));
    else console.log("AUTO_REEL poetry delegated",post.id,post.title);
    continue;
   }
   console.log("AUTO_REEL eligible",post.id,category,Math.round(age/60000),post.title);
   const {scenes,publication}=await checkedAutoPackage(post,category);
   const songTitle=category==="canzoni"?cleanAutoTitle(post.title):null;
   const musicTitleOverride=autoMusicTitleOverride(post.id);
   const musicIdOverride=autoMusicIdOverride(post.id);
   const renderCategory=reelRenderCategory(category); // WP post mantiene Sala stampa; Reel Maker richiede una sua categoria supportata
   const payload={
    request_id:(recovery&&Number(post.id)===10531?"fuoconero-auto-livorno-rock-v3-post-10531-reel-story":recovery?"fuoconero-auto-v6-recovery-"+(recovery.nonce||recoverNonce)+"-post-"+post.id+"-reel-story":"fuoconero-auto-v5-post-"+post.id+"-reel-story"),post_id:Number(post.id),category:renderCategory,
    ...(Number(post.id)===10531?{music_id:"1Tf5mgp47tL7Gx1DB_yh0j39p06xIl62B"}:musicIdOverride?{music_id:musicIdOverride}:musicTitleOverride?{music_title:musicTitleOverride}:category==="canzoni"?{music_title:songTitle}:{music_id:process.env.FNS_AUTO_MUSIC_ID||"1Tf5mgp47tL7Gx1DB_yh0j39p06xIl62B"}),
    outputs:(recovery&&process.env.FNS_RECOVER_REEL_ONLY==="1"
      ?{reel:{preset:"articolo",scene_texts:scenes.reel}}
      :{reel:{preset:"articolo",scene_texts:scenes.reel},story:{preset:"story",scene_texts:scenes.story}}),
    publication,
    publication_authorized:!!(recovery&&!recoverExtraPostIds.includes(Number(post.id))&&process.env.FNS_RECOVER_AUTO_PUBLISH==="1")
   };
   const created=await wp("POST","/reel-maker/render-jobs",payload);
   console.log("AUTO_REEL enqueue",post.id,created.status,JSON.stringify(created.data));
   if(recovery&&created.status>=200&&created.status<300){
    state[recovery.key]=true;
    state["recovery_job_"+post.id]=created?.data?.render_job_id||"";
    console.log("AUTO_REEL recovery job created",post.id,created?.data?.render_job_id||"",recoverNonce);
   }
   if(created.status>=200&&created.status<300){
    const createdStatus=String(created?.data?.status||"").toLowerCase();
    if(createdStatus==="failed"){
     console.log("AUTO_REEL existing job failed — retry eligible",post.id,created?.data?.render_job_id||"");
     scheduleAutoRetry(post);
     void pump();
     continue;
    }
    seen.add(String(post.id));
    const jobCreatedAt=Number(created?.data?.created_at)||0;
    const jobAgeMs=jobCreatedAt?Date.now()-jobCreatedAt*1000:0;
    const isExistingSuccessfulJob=jobCreatedAt&&jobAgeMs>120000;
    if(isExistingSuccessfulJob){
     console.log("AUTO_REEL existing successful job — suppress duplicate notification",post.id,created?.data?.render_job_id||"",Math.round(jobAgeMs/1000));
    }else{
     await telegramNotify("🔥 Fuoconero Social\nNuovo articolo rilevato:\n"+post.title+"\n\n⚙️ Reel + Story accodati. Nessuna pubblicazione social senza approvazione.");
    }
    void pump();
   }else if(isExistingRender(created)||/request_id gi[aà] usato per contenuto diverso/i.test(String(created?.data?.message||""))){
    // A deterministic request_id collision also proves this post has already
    // entered the render pipeline. Mark it seen and never notify/retry it.
    console.log("AUTO_REEL skip existing/colliding render",post.id,post.title);
    seen.add(String(post.id));
   }else if(isArticleNotReady(created)){
    console.log("AUTO_REEL article not ready yet",post.id,"— retry without marking seen");
    scheduleAutoRetry(post);
   }else{
    if(category==="canzoni"){
     await telegramNotify("🎵 Fuoconero Social\nNuovo singolo rilevato, ma non trovo il suo audio nella cartella Canzoni:\n"+post.title+"\n\nCarica il file con un nome corrispondente al titolo del singolo. Non userò Fuoconero (rock) come ripiego.");
    }else{
     await telegramNotify("⚠️ Fuoconero Social\nNon sono riuscito ad accodare Reel + Story per:\n"+post.title);
    }
   }
  }
  // Poetry audio generation is opt-in, to prevent repeated AI Music API calls when credits are exhausted.
  if(process.env.FNS_AUTO_POETRY_ENABLED==="1") await autoPoetryBranch(state);
  state.initialized=true;state.seen=[...seen].slice(-1000);await saveAutoState(state);
 }catch(e){console.warn("AUTO_REEL tick failed",e.message);await telegramNotify("⚠️ Fuoconero Social\nControllo nuovi articoli/poesie fallito: "+e.message);}
 finally{autoReelBusy=false;}
}
setInterval(()=>void autoReelTick(),300000).unref();

let archiveSuggestionBusy=false;
function archiveAlreadyWorkedIds(state){
 const ids=new Set();
 // 'seen' only means the new-post scanner examined the article, not that a reel was made.
 // Archive suggestions must rely on actual render/approval history instead.
 for(const x of Array.isArray(state?.poetry_rendered)?state.poetry_rendered:[])ids.add(String(x));
 for(const item of Array.isArray(state?.approval_queue)?state.approval_queue:[]){
  if(item?.post_id)ids.add(String(item.post_id));
 }
 const archiveHist=(state?.telegram_archive_history&&typeof state.telegram_archive_history==="object")?state.telegram_archive_history:{};
 for(const k of Object.keys(archiveHist))ids.add(String(k).split(":")[0]);
 const poetryHist=(state?.poetry_history&&typeof state.poetry_history==="object")?state.poetry_history:{};
 for(const k of Object.keys(poetryHist))ids.add(String(k).split(":")[0]);
 const pipeline=(state?.poetry_pipeline&&typeof state.poetry_pipeline==="object")?state.poetry_pipeline:{};
 for(const k of Object.keys(pipeline))ids.add(String(k));
 return ids;
}
async function nextArchiveSuggestion(chatId,{force=false,excludeId=null}={}){
 if(archiveSuggestionBusy)return false;
 archiveSuggestionBusy=true;
 try{
  const state=await autoState(),now=Date.now();
  const pending=state.archive_pending_suggestion;
  if(!force&&pending?.post_id){
   const age=now-Number(pending.created_at||0);
   if(age>=0&&age<12*60*60*1000)return false;
   // A stale Telegram proposal must not block archive discovery indefinitely.
   state.archive_pending_suggestion=null;
   await saveAutoState(state);
   console.log("ARCHIVE stale pending suggestion cleared",pending.post_id);
  }
  const last=Number(state.archive_last_suggestion_at||0);
  if(!force&&last&&now-last<6*60*60*1000)return false;

  const proposed=new Set(Array.isArray(state.archive_suggested_ids)?state.archive_suggested_ids.map(String):[]);
  if(excludeId)proposed.add(String(excludeId));
  const archiveHist=(state.telegram_archive_history&&typeof state.telegram_archive_history==="object")?state.telegram_archive_history:{};
  const alreadyRequested=new Set(Object.keys(archiveHist).map(k=>String(k).split(":")[0]));
  const alreadyWorked=archiveAlreadyWorkedIds(state);
  let page=Math.max(1,Number(state.archive_page_cursor||1));
  let posts=await archivePublishedPage(page);
  if(!posts.length&&page>1){page=1;posts=await archivePublishedPage(page);}
  const cutoff=now-7*24*60*60*1000;

  let candidate=null;
  for(const post of posts){
   const id=String(post.id),ts=new Date((post.date_gmt||post.date)+"Z").getTime();
   const category=publicationCategory(post);
   if(!category||ts>cutoff||proposed.has(id)||alreadyRequested.has(id)||alreadyWorked.has(id))continue;
   if(category==="poesie"){
    if(AUTO_POETRY_MANUAL_DONE.has(Number(post.id))||poetryHistoryEvidence(state,post))continue;
    const pipe=(state.poetry_pipeline&&typeof state.poetry_pipeline==="object")?state.poetry_pipeline:{};
    if(pipe[id])continue;
   }
   candidate=post;break;
  }
  if(!candidate){
   state.archive_page_cursor=page+1;
   state.archive_last_suggestion_at=force?0:now;
   await saveAutoState(state);
   if(force)await telegramSend(chatId,"📚 In questa parte dell’archivio non ho trovato candidati nuovi. Al prossimo giro passo alla pagina successiva.");
   return false;
  }

  state.archive_page_cursor=page;
  const id=String(candidate.id),category=publicationCategory(candidate);
  proposed.add(id);
  state.archive_suggested_ids=[...proposed].slice(-2000);
  state.archive_pending_suggestion={post_id:Number(candidate.id),title:candidate.title,category,created_at:now};
  state.archive_last_suggestion_at=now;
  await saveAutoState(state);

  const label=category==="poesie"?"🖋️ POESIA DA RECUPERARE":"📚 DAL VECCHIO ARCHIVIO";
  const body=label+"\n\n"+candidate.title+"\n\nQuesto non risulta ancora lavorato dal nuovo sistema. Lo trasformiamo in Reel?";
  const buttons=[
   [{text:category==="poesie"?"🎙️ RECITA + REEL":"🎬 CREA REEL",callback_data:"archiverender:"+candidate.id+":reel"}],
   [{text:category==="poesie"?"🎙️ RECITA + REEL + STORY":"🎬 + 📱 REEL + STORY",callback_data:"archiverender:"+candidate.id+":both"}],
   [{text:"⏭️ SALTA",callback_data:"archiveskip:"+candidate.id},{text:"🔄 DAMMENE UN ALTRO",callback_data:"archivenext:"+candidate.id}]
  ];
  await telegramSend(chatId,body,buttons);
  console.log("ARCHIVE suggestion sent",candidate.id,category,candidate.title);
  return true;
 }catch(e){
  console.warn("ARCHIVE suggestion failed",e.message);
  return false;
 }finally{archiveSuggestionBusy=false;}
}
async function archiveSuggestionTick(){
 const chatId=process.env.FNS_TELEGRAM_CHAT_ID||await telegramChatId();
 if(!chatId)return;
 await nextArchiveSuggestion(chatId);
}
// Generic is an editorial choice, using the existing WordPress dossier
// render preset solely for API compatibility.
async function isGenericArchiveJob(job){
 const id=String(job?.render_job_id||"");
 if(!id)return false;
 if(genericArchivePending.has(String(job?.post_id)))return true;
 const state=await autoState();
 return (state.archive_generic_render_ids||[]).includes(id)||
  Object.values(state.telegram_archive_history||{}).some(x=>x?.category==="fuoconero"&&String(x.render_job_id)===id);
}
function rememberGenericArchiveJob(state,id){
 if(id)state.archive_generic_render_ids=[...new Set([...(state.archive_generic_render_ids||[]),String(id)])].slice(-3000);
}
async function telegramArchiveRender(post,mode,chatId,selectedCategory=null){
 const inferredCategory=publicationCategory(post);
 const category=selectedCategory|| (inferredCategory==="sala-stampa"?"dossier":inferredCategory);
 const videoLockId=category==="poesie"?String(post.id):null;
 if(videoLockId&&publishedPoetryVideoBusy.has(videoLockId)){
  await telegramSend(chatId,"⚙️ Questa poesia è già in preparazione. Attendi l’anteprima su Telegram.");return;
 }
 if(videoLockId)publishedPoetryVideoBusy.add(videoLockId);
 try{
 const state=await autoState(),key=String(post.id)+":"+mode;
 if(Number(state.archive_pending_suggestion?.post_id)===Number(post.id))state.archive_pending_suggestion=null;
 const hist=(state.telegram_archive_history&&typeof state.telegram_archive_history==="object")?state.telegram_archive_history:{};
 const previous=hist[key];
 const alreadyWorked=archiveAlreadyWorkedIds(state);
 if(alreadyWorked.has(String(post.id))&&!previous?.render_job_id){
  await telegramSend(chatId,"♻️ Questo contenuto risulta già lavorato dal sistema Reel:\n"+post.title+"\n\nNon creo un doppione. Cerco il prossimo candidato.");
  await nextArchiveSuggestion(chatId,{force:true,excludeId:post.id});
  return;
 }
 if(previous?.render_job_id){
  const out=await wp("GET","/reel-maker/render-jobs/"+encodeURIComponent(previous.render_job_id)+"/output");
  const reelId=findDriveFileId(out.data,"reel"),storyId=findDriveFileId(out.data,"story"),buttons=[];
  if(reelId)buttons.push({text:"🎬 APRI REEL",url:"https://drive.google.com/file/d/"+encodeURIComponent(reelId)+"/preview"});
  if(storyId)buttons.push({text:"📱 APRI STORY",url:"https://drive.google.com/file/d/"+encodeURIComponent(storyId)+"/preview"});
  await telegramSend(chatId,"♻️ Questo contenuto era già stato richiesto dal Reel Maker archivio:\n"+post.title+"\n\nNon creo un doppione.",buttons.length?[buttons]:null);
  return;
 }
 if((category==="fuoconero"&&!selectedCategory)||!["animale","fisicamente","naturalmente","mondo","poesie","canzoni","dossier","fuoconero"].includes(category)){
  await telegramSend(chatId,"📂 Reel Maker archivio\n\n"+post.title+
   "\n\nQuesto articolo non ha una categoria Reel Maker valida. Scegli esplicitamente quale usare:",[
   [{text:"🔥 FUOCONERO — Rock",callback_data:"archivecat:"+post.id+":"+mode+":fuoconero"}],
   [{text:"🐾 ANI…MALE",callback_data:"archivecat:"+post.id+":"+mode+":animale"},
    {text:"⚛️ FISICA…MENTE",callback_data:"archivecat:"+post.id+":"+mode+":fisicamente"}],
   [{text:"🌱 NATURAL…MENTE",callback_data:"archivecat:"+post.id+":"+mode+":naturalmente"},
    {text:"🌍 IL MONDO VISTO DAL NERO",callback_data:"archivecat:"+post.id+":"+mode+":mondo"}],
   [{text:"📁 DOSSIER",callback_data:"archivecat:"+post.id+":"+mode+":dossier"}]
  ]);
  return;
 }
 // The archive render does not need a downloaded individual recital anymore.
 // The worker chooses the shared signature or the approved Graffio exception.
 if(category==="poesie"&&!poetryRenderAudio(post.id,category))throw new Error("Sigla poesia non disponibile");
 const {scenes,publication}=await checkedAutoPackage(post,category);
 const outputs=mode==="reel"?{reel:{preset:category==="poesie"?"poesia":"articolo",scene_texts:scenes.reel}}:{reel:{preset:category==="poesie"?"poesia":"articolo",scene_texts:scenes.reel},story:{preset:"story",scene_texts:scenes.story}};
 const musicTitleOverride=autoMusicTitleOverride(post.id),musicIdOverride=autoMusicIdOverride(post.id);
 const payload={
  request_id:"fuoconero-telegram-archive-v1-post-"+post.id+"-"+mode,
  post_id:Number(post.id),category:category==="fuoconero"?"dossier":category,
  ...(category==="fuoconero"?{music_id:GENERIC_ARCHIVE_MUSIC_ID}:musicIdOverride?{music_id:musicIdOverride}:musicTitleOverride?{music_title:musicTitleOverride}:category==="canzoni"?{music_title:cleanAutoTitle(post.title)}:{music_id:process.env.FNS_AUTO_MUSIC_ID||"1Tf5mgp47tL7Gx1DB_yh0j39p06xIl62B"}),
  outputs,publication,publication_authorized:false
 };
 if(category==="fuoconero")genericArchivePending.add(String(post.id));
 try{
  const created=await wp("POST","/reel-maker/render-jobs",payload);
  if(!(created.status>=200&&created.status<300)&&!isExistingRender(created))throw new Error(String(created?.data?.message||created?.data?.error||"render non creato"));
  const jobId=created?.data?.render_job_id||previous?.render_job_id||null;
  hist[key]={post_id:Number(post.id),title:post.title,mode,category,render_job_id:jobId,status:"requested",created_at:Date.now()};
  if(category==="fuoconero")rememberGenericArchiveJob(state,jobId);
  state.telegram_archive_history=hist;await saveAutoState(state);
 }finally{genericArchivePending.delete(String(post.id));}
 await telegramSend(chatId,"⚙️ Reel Maker archivio\n\n"+post.title+"\n\n"+(mode==="reel"?"Creo il Reel.":"Creo Reel + Story.")+" Ti mando l’anteprima su Telegram appena il render è pronto.");
 void pump();
 }finally{if(videoLockId)publishedPoetryVideoBusy.delete(videoLockId);}
}
async function telegramCorrectionRender(postId,renderJobId,chatId,mode="normalize",sceneIndex=null,replacement="",requestId=null){
 const post=await publishedPostById(Number(postId)); if(!post)throw new Error("articolo non disponibile");
 const generic=await isGenericArchiveJob({render_job_id:renderJobId,post_id:post.id});
 const state=await autoState();
 const previousSelection=Object.values(state.telegram_archive_history||{}).find(x=>String(x?.render_job_id)===String(renderJobId))?.category;
 const category=generic?"fuoconero":previousSelection||publicationCategory(post),publication=autoPublicationMeta(post,category);
 let scenes=autoScenes(post),sourceMusic=null;
 // Corrections must preserve the exact original render text whenever possible.
 // Read the source job first; only fall back to freshly generated article scenes for legacy jobs.
 try{
  const source=await wp("GET","/reel-maker/render-jobs/"+encodeURIComponent(renderJobId));
  const src=source?.data||{};
  for(const candidate of [src.request,src.payload,src]){
   if(typeof candidate?.music_id==="string"&&candidate.music_id){sourceMusic={music_id:candidate.music_id};break;}
   if(typeof candidate?.music_title==="string"&&candidate.music_title){sourceMusic={music_title:candidate.music_title};break;}
  }
  const reel=src?.outputs?.reel?.scene_texts||src?.request?.outputs?.reel?.scene_texts||src?.payload?.outputs?.reel?.scene_texts;
  const story=src?.outputs?.story?.scene_texts||src?.request?.outputs?.story?.scene_texts||src?.payload?.outputs?.story?.scene_texts;
  if(Array.isArray(reel)&&reel.length)scenes.reel=[...reel];
  if(Array.isArray(story)&&story.length)scenes.story=[...story];
 }catch(e){console.warn("TELEGRAM correction source fallback",renderJobId,e.message);}
 if(mode==="scene"&&Number.isInteger(sceneIndex)){
  const clean=String(replacement||"").replace(/\s+/g," ").trim(); if(!clean)throw new Error("testo correzione vuoto");
  if(sceneIndex<0||sceneIndex>=scenes.reel.length)throw new Error("numero scena non valido");
  scenes.reel[sceneIndex]=clean; if(sceneIndex<scenes.story.length)scenes.story[sceneIndex]=clean;
 }
 // Keep original wording and scene order, apart from known incorrect editorial names.
 if(category!=="poesie"){scenes.reel=scenes.reel.map(protectEditorialNames);scenes.story=scenes.story.map(protectEditorialNames);}
 const outputs={reel:{preset:category==="poesie"?"poesia":"articolo",scene_texts:scenes.reel},story:{preset:"story",scene_texts:scenes.story}};
 const musicTitleOverride=autoMusicTitleOverride(post.id),musicIdOverride=autoMusicIdOverride(post.id);
 const payload={request_id:requestId||"fuoconero-telegram-correction-"+post.id+"-"+Date.now(),post_id:Number(post.id),category:reelRenderCategory(category),
  ...(sourceMusic|| (category==="fuoconero"?{music_id:GENERIC_ARCHIVE_MUSIC_ID}:musicIdOverride?{music_id:musicIdOverride}:musicTitleOverride?{music_title:musicTitleOverride}:category==="canzoni"?{music_title:cleanAutoTitle(post.title)}:{music_id:process.env.FNS_AUTO_MUSIC_ID||"1Tf5mgp47tL7Gx1DB_yh0j39p06xIl62B"})),
  outputs,publication,publication_authorized:false};
 let created;
 if(category==="fuoconero")genericArchivePending.add(String(post.id));
 try{
  created=await wp("POST","/reel-maker/render-jobs",payload);
  if(!(created.status>=200&&created.status<300)&&!isExistingRender(created))throw new Error(String(created?.data?.message||created?.data?.error||"render corretto non creato"));
  if(category==="fuoconero"&&created?.data?.render_job_id){
   const current=await autoState();rememberGenericArchiveJob(current,created.data.render_job_id);await saveAutoState(current);
  }
 }finally{genericArchivePending.delete(String(post.id));}
 await telegramSend(chatId,"🔧 Correzione ricevuta. Mantengo testi e scene originali, applico solo la modifica richiesta e ti mando la nuova anteprima.");
 void pump(); return created?.data?.render_job_id||null;
}
async function setTelegramCorrectionPending(chatId,value){
 const state=await autoState();
 state.telegram_correction_pending=value||null;
 await saveAutoState(state);
}
async function getTelegramCorrectionPending(chatId){
 const state=await autoState(),p=state?.telegram_correction_pending;
 return p&&String(p.chat_id)===String(chatId)?p:null;
}
let telegramOffset=null,telegramApprovalBusy=false,telegramKnownChatId=process.env.FNS_TELEGRAM_CHAT_ID||null;
let telegramOffsetLoaded=false,telegramPollFailures=0;
const telegramHandled=new Set();
async function loadTelegramOffset(){
 if(telegramOffsetLoaded)return;
 telegramOffsetLoaded=true;
 try{
  const st=await autoState();
  const saved=Number(st?.telegram_update_offset);
  if(Number.isInteger(saved)&&saved>=0){telegramOffset=saved;console.log("TELEGRAM offset restored",saved);}
 }catch(e){console.warn("TELEGRAM offset restore failed",e.message);}
}
async function saveTelegramOffset(){
 if(telegramOffset===null)return;
 try{
  const st=await autoState();
  if(Number(st?.telegram_update_offset)===telegramOffset)return;
  st.telegram_update_offset=telegramOffset;
  await saveAutoState(st);
 }catch(e){console.warn("TELEGRAM offset persist failed",e.message);}
}
async function telegramGetUpdates(url,attempts=3){
 let lastError=null;
 for(let attempt=1;attempt<=attempts;attempt++){
  try{
   const r=await fetch(url,{signal:AbortSignal.timeout(12000)});
   if(!r.ok){
    const body=await r.text().catch(()=>"");
    throw new Error("HTTP "+r.status+(body?" "+body.slice(0,180):""));
   }
   const j=await r.json();
   if(j?.ok===false)throw new Error("Telegram "+String(j?.error_code||"API")+" "+String(j?.description||"error"));
   telegramPollFailures=0;
   return j;
  }catch(e){
   lastError=e;
   if(attempt<attempts)await new Promise(r=>setTimeout(r,500*attempt));
  }
 }
 telegramPollFailures++;
 throw new Error((lastError?.message||"getUpdates failed")+" (after "+attempts+" attempts, consecutive failures "+telegramPollFailures+")");
}
async function telegramAnswerCallback(token,id,textValue){
 try{await fetch("https://api.telegram.org/bot"+token+"/answerCallbackQuery",{method:"POST",headers:{"content-type":"application/json"},body:JSON.stringify({callback_query_id:id,text:textValue,show_alert:false}),signal:AbortSignal.timeout(15000)});}catch(e){console.warn("TELEGRAM callback answer failed",e.message);}
}
async function telegramApprovalTick(){
 if(telegramApprovalBusy)return;telegramApprovalBusy=true;
 try{
  const token=process.env.FNS_TELEGRAM_BOT_TOKEN;if(!token)return;
  await loadTelegramOffset();
  const qs=new URLSearchParams({timeout:"0",limit:"20",allowed_updates:JSON.stringify(["message","callback_query"])});
  if(telegramOffset!==null)qs.set("offset",String(telegramOffset));
  const j=await telegramGetUpdates("https://api.telegram.org/bot"+token+"/getUpdates?"+qs),updates=Array.isArray(j?.result)?j.result:[];
  if(!telegramKnownChatId){for(let i=updates.length-1;i>=0;i--){const id=updates[i]?.message?.chat?.id||updates[i]?.callback_query?.message?.chat?.id;if(id){telegramKnownChatId=String(id);console.log("TELEGRAM chat learned");try{const st=await autoState();st.telegram_chat_id=telegramKnownChatId;await saveAutoState(st);console.log("TELEGRAM chat persisted");}catch(e){console.warn("TELEGRAM chat persist failed",e.message);}break;}}}
  const allowed=String(process.env.FNS_TELEGRAM_CHAT_ID||telegramKnownChatId||"");
  if(telegramOffset===null){
   telegramOffset=updates.length?Math.max(...updates.map(x=>Number(x.update_id)||0))+1:0;
   await saveTelegramOffset();
   return;
  }
  for(const update of updates){
   telegramOffset=Math.max(telegramOffset,(Number(update.update_id)||0)+1);
   const msg=update?.message,msgChat=String(msg?.chat?.id||""),msgText=String(msg?.text||"").trim();
   if(msg&&msgChat===allowed){
    if(/^\/(?:revisioni|modifiche)(?:@\w+)?(?:\s|$)/i.test(msgText)){
     if(editorialReviewRequired()&&editorialOwner(msgChat,msg?.from?.id,msg?.chat?.type))try{await editorialReviewMessage(msgChat,msgText);}catch{await telegramSend(msgChat,"Revisione non disponibile. Nessun testo modificato.");}
     continue;
    }
    if(/^\/suno_queue(?:@\w+)?$/i.test(msgText)){
     const owner=String(process.env.FNS_TELEGRAM_CHAT_ID||"");
     if(process.env.FNS_SUNO_OAUTH_PILOT!=="1"||!owner||msg?.chat?.type!=="private"||msgChat!==owner||String(msg?.from?.id||"")!==owner)continue;
     try{await showPendingPoetry(msgChat);}catch{await telegramSend(msgChat,"Coda poesie non disponibile. Nessun lavoro modificato.");}
     continue;
    }
    const testCmd=msgText.match(/^\/suno_test(?:@\w+)?\s+5384$/i);
    if(testCmd){
     const owner=String(process.env.FNS_TELEGRAM_CHAT_ID||"");
     if(process.env.FNS_SUNO_OAUTH_PILOT!=="1"||!owner||msg?.chat?.type!=="private"||msgChat!==owner||String(msg?.from?.id||"")!==owner)continue;
     try{
      await testOfficialPoetry(5384);
     }catch(e){
      const msg=String(e?.message||"");
      const safe=/^(Coda occupata|Esiste una poesia|Poesia pubblicata|Poesia già|Audio già|Testo non|Suno not connected|Suno profile mismatch|Expected Suno Pro plan missing)/.test(msg)?msg:"Controllo non riuscito. Nessun nuovo tentativo automatico.";
      await telegramSend(msgChat,"Test poesia: "+safe);
     }
     continue;
    }
    const sunoCmd=msgText.match(/^\/suno_(connect|check|poetry|poetry_check)(?:@\w+)?$/i);
    if(sunoCmd){
     const owner=String(process.env.FNS_TELEGRAM_CHAT_ID||"");
     if(process.env.FNS_SUNO_OAUTH_PILOT!=="1"||!owner||msg?.chat?.type!=="private"||msgChat!==owner||String(msg?.from?.id||"")!==owner)continue;
     try{
      const pilot=createSunoPilot({redis:redisState,secret:process.env.FNS_SECRET});
      const cmd=sunoCmd[1].toLowerCase();
      if(cmd==="connect"||cmd==="poetry"){
       const poetry=cmd==="poetry";
       const url=await pilot.begin(poetry?"poetry":"read");
       await telegramSend(msgChat,poetry?"Suno — autorizza recitazione e download. Il collaudo non genera né scarica audio. Autorizza entro 10 minuti. Non inoltrare il pulsante.":"Suno — collegamento di sola lettura. Autorizza entro 10 minuti. Non inoltrare il pulsante.",[[{text:poetry?"Autorizza poesie Suno":"Collega Suno",url}]]);
      }else{
       const check=await pilot.mcpCheck(true,{mode:cmd==="poetry_check"?"poetry":"read",verifyProfile:true});
       await telegramSend(msgChat,"Suno — rinnovo OAuth e MCP verificati.\nProfilo: @"+check.handle+"\nPiano: "+check.plan+"\nCrediti: "+check.credits+"\nDownload: "+check.downloads+"\nStrumenti: "+check.toolCount+". Speech: "+(check.speechTool?"sì":"no")+".\nNessuna generazione o download avviati.");
      }
     }catch(e){await telegramSend(msgChat,"Suno — verifica non riuscita. Nessuna generazione avviata. "+(/^(Suno HTTP \d{3}|Suno discovery incompatible|Suno not connected|Suno OAuth busy|Unsupported Suno client registration|Suno profile mismatch|Expected Suno Pro plan missing|Suno credit balance unavailable|Required Suno read tool missing|Unrecognized Suno read response|Suno read tool failed)$/.test(e.message)?e.message:"Controllo tecnico non riuscito."));}
     continue;
    }
    const pendingScene=msgText.match(/^([1-4])\s*:\s*([\s\S]+)$/);
    if(pendingScene){
     const pending=await getTelegramCorrectionPending(msgChat);
     if(pending){
      try{
       await telegramCorrectionRender(pending.post_id,pending.render_job_id,msgChat,"scene",Number(pendingScene[1])-1,pendingScene[2]);
       await setTelegramCorrectionPending(msgChat,null);
      }catch(e){console.warn("TELEGRAM scene correction failed",e.message);await telegramSend(msgChat,"⚠️ Correzione non riuscita: "+e.message);}
      continue;
     }
    }
    const reelCmd=msgText.match(/^\/(?:reel|archivio)(?:@\w+)?(?:\s+(.+))?$/i);
    if(reelCmd){
     const query=String(reelCmd[1]||"").trim();
     if(!query){
      await telegramSend(msgChat,"🎬 Reel Maker archivio\n\nScrivi:\n/reel titolo o parole da cercare\n\noppure:\n/reel 1234\n\nse conosci l’ID del post.");
     }else{
      try{
       const hits=await searchPublishedPosts(query);
       if(!hits.length)await telegramSend(msgChat,"🔎 Non ho trovato contenuti pubblicati per: “"+query+"”.");
       else{
        const rows=hits.slice(0,6).map(p=>[{text:"🎬 "+String(p.title||("Post "+p.id)).slice(0,52),callback_data:"archivepick:"+p.id}]);
        await telegramSend(msgChat,"🔎 Ho trovato "+hits.length+" risultat"+(hits.length===1?"o":"i")+" per “"+query+"”.\nScegli cosa vuoi trasformare in Reel:",rows);
       }
      }catch(e){console.warn("TELEGRAM archive search failed",e.message);await telegramSend(msgChat,"⚠️ Ricerca archivio non riuscita: "+e.message);}
     }
     continue;
    }
   }

   const q=update?.callback_query,data=String(q?.data||""),chat=String(q?.message?.chat?.id||"");
   if(!q||chat!==allowed)continue;
   if(data.startsWith("reviewtext:")){
    if(editorialReviewRequired())try{await editorialReviewCallback(token,q,chat,data);}catch{await telegramAnswerCallback(token,q.id,"Revisione non disponibile.");}
    continue;
   }
   if(telegramHandled.has(data))continue;

   const archivePick=data.match(/^archivepick:(\d+)$/);
   if(archivePick){
    telegramHandled.add(data);
    try{
     const post=await publishedPostById(Number(archivePick[1]));
     if(!post)throw new Error("contenuto non trovato o non pubblicato");
     await telegramAnswerCallback(token,q.id,"Selezionato.");
     await telegramSend(chat,"🎬 Reel Maker archivio\n\n"+post.title+"\n\nCosa preparo?",[
      [{text:"🎬 SOLO REEL",callback_data:"archiverender:"+post.id+":reel"}],
      [{text:"🎬 + 📱 REEL + STORY",callback_data:"archiverender:"+post.id+":both"}]
     ]);
    }catch(e){await telegramAnswerCallback(token,q.id,"Non disponibile.");await telegramSend(chat,"⚠️ "+e.message);}
    continue;
   }

   const archiveSkip=data.match(/^archiveskip:(\d+)$/);
   if(archiveSkip){
    telegramHandled.add(data);
    try{
     const state=await autoState();
     if(Number(state.archive_pending_suggestion?.post_id)===Number(archiveSkip[1]))state.archive_pending_suggestion=null;
     const skipped=new Set(Array.isArray(state.archive_skipped_ids)?state.archive_skipped_ids.map(String):[]);
     skipped.add(String(archiveSkip[1]));state.archive_skipped_ids=[...skipped].slice(-2000);
     await saveAutoState(state);
     await telegramAnswerCallback(token,q.id,"Saltato.");
     await telegramSend(chat,"⏭️ Saltato. Non te lo ripropongo.");
    }catch(e){await telegramAnswerCallback(token,q.id,"Errore.");}
    continue;
   }

   const archiveNext=data.match(/^archivenext:(\d+)$/);
   if(archiveNext){
    telegramHandled.add(data);
    try{
     const state=await autoState();
     if(Number(state.archive_pending_suggestion?.post_id)===Number(archiveNext[1]))state.archive_pending_suggestion=null;
     await saveAutoState(state);
     await telegramAnswerCallback(token,q.id,"Cerco il prossimo.");
     await nextArchiveSuggestion(chat,{force:true,excludeId:Number(archiveNext[1])});
    }catch(e){console.warn("ARCHIVE next failed",e.message);await telegramAnswerCallback(token,q.id,"Errore.");}
    continue;
   }

   const archiveRender=data.match(/^archiverender:(\d+):(reel|both)$/);
   if(archiveRender){
    telegramHandled.add(data);
    try{
     const post=await publishedPostById(Number(archiveRender[1]));
     if(!post)throw new Error("contenuto non trovato o non pubblicato");
     await telegramAnswerCallback(token,q.id,"Avvio il render.");
     await telegramArchiveRender(post,archiveRender[2],chat);
    }catch(e){console.warn("TELEGRAM archive render failed",e.message);await telegramAnswerCallback(token,q.id,"Render non avviato.");await telegramSend(chat,"⚠️ Reel Maker archivio: "+e.message);}
    continue;
   }


   const archiveCategoryChoice=data.match(/^archivecat:(\d+):(reel|both):(animale|fisicamente|naturalmente|mondo|dossier|fuoconero)$/);
   if(archiveCategoryChoice){
    telegramHandled.add(data);
    try{
     const post=await publishedPostById(Number(archiveCategoryChoice[1]));
     if(!post)throw new Error("contenuto non trovato o non pubblicato");
     await telegramAnswerCallback(token,q.id,"Categoria selezionata.");
     await telegramArchiveRender(post,archiveCategoryChoice[2],chat,archiveCategoryChoice[3]);
    }catch(e){console.warn("TELEGRAM archive category failed",e.message);await telegramAnswerCallback(token,q.id,"Render non avviato.");await telegramSend(chat,"⚠️ Reel Maker archivio: "+e.message);}
    continue;
   }

   const poetrySkip=data.match(/^poetryskip:(\d+)$/);
   if(poetrySkip){
    const postId=Number(poetrySkip[1]);
    try{
     const state=await autoState();
     const pipeline=(state.poetry_pipeline&&typeof state.poetry_pipeline==="object")?state.poetry_pipeline:{};
     const rec=pipeline[String(postId)];
     const title=rec?.title||("Post "+postId);
     delete pipeline[String(postId)];
     const rendered=new Set(Array.isArray(state.poetry_rendered)?state.poetry_rendered.map(String):[]);
     rendered.add(String(postId));
     state.poetry_pipeline=pipeline;
     state.poetry_rendered=[...rendered].slice(-1000);
     state.poetry_last_scan=0;
     rememberPoetryHistory(state,postId,title,"skipped_by_user",{source:"telegram",skipped_at:Date.now()});
     await saveAutoState(state);
     telegramHandled.add(data);
     await telegramAnswerCallback(token,q.id,"Poesia scartata.");
     await telegramNotify("⏭️ Fuoconero Social — poesia scartata\n"+title+"\n\nNon la ripropongo. Cerco la prossima poesia.");
     setTimeout(()=>void autoReelTick(),1000);
    }catch(e){
     await telegramAnswerCallback(token,q.id,"Non sono riuscito a scartarla.");
     console.warn("TELEGRAM poetry skip failed",postId,e.message);
    }
    continue;
   }

   const poetryPick=data.match(/^(poetrypick|poetrydl):(\d+):([12])$/);
   if(poetryPick){
    const creditConsent=poetryPick[1]==="poetrydl",postId=Number(poetryPick[2]),choice=Number(poetryPick[3]);
    try{
     const state=await autoState();
     const pipeline=(state.poetry_pipeline&&typeof state.poetry_pipeline==="object")?state.poetry_pipeline:{};
     const rec=pipeline[String(postId)];
     if(!rec||!Array.isArray(rec.songs)||!rec.songs[choice-1]?.audio_url)throw new Error("versione audio non disponibile");
     const selected=rec.songs[choice-1];
     if(creditConsent){
      await telegramAnswerCallback(token,q.id,"Download disattivato. Scegli VERSIONE 1 o 2 per il player.");
      continue;
     }
     if(rec.provider==="official"){
      if(!editorialOwner(chat,q.from?.id,q.message?.chat?.type)||rec.status!=="generated")throw Error("Scelta non disponibile");
      const clip=String(selected.id||"").toLowerCase();
      if(!/^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/.test(clip))throw Error("ID Suno non valido");
      await telegramAnswerCallback(token,q.id,"Salvo il player Suno senza scaricare audio.");
      try{
       const post=await publishedPostById(postId);
       if(!post||!post.categories.includes(14831))throw Error("post");
       const poem=await publishedPoemText(postId);
       if(!poem||!reviewGate(await reviewRead(redisState()),postId,poem).allow)throw Error("review");
       const text_hash=crypto.createHash("sha256").update(poem.replace(/\s+/gu," ").trim()).digest("hex");
       const saved=await wp("POST","/poetry-player/confirm",{post_id:postId,clip,text_hash});
       if(saved.status!==200||saved.data?.clip!==clip||saved.data?.post_id!==postId)throw Error("player");
       delete rec.download_credit_pending;
       Object.assign(rec,{selected_index:choice,selected_audio_id:clip,selected_duration:selected.duration||null,
        selected_at:Date.now(),player_url:saved.data.url,status:"generated"});
       await saveAutoState(state);
       console.log("POETRY_PLAYER saved",postId,choice);
       const {scenes,publication}=await checkedAutoPackage(post,"poesie");
       const {jobId}=await requestPublishedPoetryVideo(state,postId,scenes,publication);
       if(!jobId)throw Error("render_unconfirmed");
       rec.status="rendered";rec.updated_at=Date.now();rec.render_job_id=jobId;
       state.poetry_rendered=[...new Set([...(state.poetry_rendered||[]).map(String),String(postId)])].slice(-1000);
       rememberPoetryHistory(state,postId,post.title,"rendered",{render_job_id:rec.render_job_id,selected_audio_id:clip});
       await saveAutoState(state);
       telegramHandled.add(data);
       await telegramNotify("✅ "+post.title+" · Versione "+choice+"\nPlayer Suno inserito senza download.\n"+post.link+"\nReel e Story in coda con la sigla Non sono un poeta.");
       void pump();
      }catch(e){
       telegramHandled.delete(data);
       console.warn("POETRY_PLAYER check",postId,choice);
       await telegramSend(chat,rec.player_url?"Player già salvato. Il Reel non è confermato: verifica della coda necessaria. Nessuna nuova generazione Suno.":"Non ho potuto confermare il player. Nessun download. Riprova la stessa versione con /suno_queue.");
      }
      continue;
     }
     const sourceUrl=selected.audio_url;
     rec.selected_index=choice;
     rec.selected_audio_url=selected.audio_url;
     rec.selected_audio_id=selected.id||null;
     rec.selected_duration=selected.duration||null;
     rec.selected_at=Date.now();
     rec.status="approving";
     pipeline[String(postId)]=rec;
     state.poetry_pipeline=pipeline;
     await saveAutoState(state);
     try{
      const saved=await wp("POST","/reel-maker/article/"+encodeURIComponent(postId)+"/audio",{
       approved:true,audio_url:sourceUrl,drive_file_id:"",audio_source:"suno"
      });
      const official=saved?.data?.poetry_audio;
      if(saved.status<200||saved.status>=300||official?.status!=="approved"||!/^https:\/\//i.test(String(official?.audio_url||""))){
       throw new Error(String(saved?.data?.message||saved?.data?.error||"salvataggio audio ufficiale non riuscito"));
      }
      rec.selected_audio_url=official.audio_url;
      rec.official_audio_url=official.audio_url;
      rec.official_audio_revision=official.revision||null;
      rec.status="render_queued";
      pipeline[String(postId)]=rec;state.poetry_pipeline=pipeline;await saveAutoState(state);
      telegramHandled.add(data);
      await telegramAnswerCallback(token,q.id,"Versione "+choice+" approvata. Audio salvato nel blog; creo Reel + Story.");
      const post=await publishedPostById(postId);
      if(!post)throw new Error("poesia pubblicata non disponibile");
      const {scenes,publication}=await checkedAutoPackage(post,"poesie");
      const payload={
       request_id:"fuoconero-auto-poetry-v3-post-"+post.id+"-reel-story",
       post_id:Number(post.id),category:"poesie",
       music_id:process.env.FNS_AUTO_MUSIC_ID||"1Tf5mgp47tL7Gx1DB_yh0j39p06xIl62B",
       outputs:{reel:{preset:"poesia",scene_texts:scenes.reel},story:{preset:"story",scene_texts:scenes.story}},
       publication,publication_authorized:false
      };
      const created=await wp("POST","/reel-maker/render-jobs",payload);
      if(!(created.status>=200&&created.status<300)&&!isExistingRender(created))throw new Error(String(created?.data?.message||created?.data?.error||"render non creato"));
      rec.status="rendered";rec.updated_at=Date.now();rec.render_job_id=created?.data?.render_job_id||rec.render_job_id||null;
      const rendered=new Set(Array.isArray(state.poetry_rendered)?state.poetry_rendered.map(String):[]);
      rendered.add(String(postId));
      state.poetry_rendered=[...rendered].slice(-1000);
      rememberPoetryHistory(state,postId,post.title,"rendered",{render_job_id:rec.render_job_id,selected_audio_id:rec.selected_audio_id||null});
      await saveAutoState(state);
      await telegramNotify("✅ Fuoconero Social — poesia\nVersione "+choice+" approvata per:\n"+post.title+"\n\n⚙️ Reel + Story accodati subito con questa recitazione.");
      void pump();
     }catch(renderError){
      const official=await poetryAudioStatus(postId).catch(()=>({status:"missing"}));
      rec.status=official?.status==="approved"?"approved":"generated";
      rec.updated_at=Date.now();rec.last_error=renderError.message;
      state.poetry_last_scan=0;state.poetry_pipeline=pipeline;await saveAutoState(state);
      if(rec.status==="approved"){
       telegramHandled.add(data);
       await telegramAnswerCallback(token,q.id,"Audio salvato; render da riprovare.");
       await telegramNotify("⚠️ Fuoconero Social — poesia\nL’audio scelto è già nel blog, ma il render non è partito subito: "+renderError.message+"\nRiproverò automaticamente.");
      }else{
       telegramHandled.delete(data);
       await telegramAnswerCallback(token,q.id,"Salvataggio audio non riuscito. Puoi riprovare.");
       await telegramNotify("⚠️ Fuoconero Social — poesia\nNon sono riuscito a salvare la recitazione nel blog: "+renderError.message+"\nPuoi premere di nuovo VERSIONE "+choice+".");
      }
      console.warn("TELEGRAM poetry approval/render failed",postId,renderError.message);
     }
    }catch(e){
     await telegramAnswerCallback(token,q.id,"Non sono riuscito a registrare la scelta.");
     console.warn("TELEGRAM poetry pick failed",postId,choice,e.message);
    }
    continue;
   }

   if(q)console.log("TELEGRAM callback received",data||"(empty)");
   const correction=data.match(/^correct:([a-f0-9-]{36}):(\d+)$/);
   if(correction){
    telegramHandled.add(data); const renderJobId=correction[1],postId=Number(correction[2]);
    await telegramAnswerCallback(token,q.id,"Correzione.");
    await telegramSend(chat,"✏️ CORREGGI — cosa vuoi modificare?",[
     [{text:"SPAZI / FORMATTAZIONE",callback_data:"correctnormalize:"+renderJobId+":"+postId}],
     [{text:"TESTO DI UNA SCENA",callback_data:"correctscene:"+renderJobId+":"+postId}],
     [{text:"RIFAI TUTTI I TESTI",callback_data:"correctregen:"+renderJobId+":"+postId}],
     [{text:"ANNULLA",callback_data:"correctcancel:"+renderJobId+":"+postId}]
    ]); continue;
   }
   const correctionAction=data.match(/^correct(normalize|scene|regen|cancel):([a-f0-9-]{36}):(\d+)$/);
   if(correctionAction){
    telegramHandled.add(data); const mode=correctionAction[1],renderJobId=correctionAction[2],postId=Number(correctionAction[3]);
    if(mode==="cancel"){await setTelegramCorrectionPending(chat,null);await telegramAnswerCallback(token,q.id,"Annullato.");await telegramSend(chat,"↩️ Correzione annullata.");continue;}
    if(mode==="scene"){await setTelegramCorrectionPending(chat,{chat_id:chat,post_id:postId,render_job_id:renderJobId});await telegramAnswerCallback(token,q.id,"Scrivi la correzione.");await telegramSend(chat,"Scrivimi il numero della scena e il nuovo testo così:\n2: Questo è il nuovo testo\n\nScene disponibili: 1–4.");continue;}
    try{await telegramAnswerCallback(token,q.id,"Rigenero.");await telegramCorrectionRender(postId,renderJobId,chat,mode==="normalize"?"normalize":"regen");}
    catch(e){telegramHandled.delete(data);console.warn("TELEGRAM correction failed",e.message);await telegramSend(chat,"⚠️ Correzione non riuscita: "+e.message);} continue;
   }
   const rejectAction=data.match(/^reject(final|regen):([a-f0-9-]{36}):(\d+)$/);
   if(rejectAction){
    telegramHandled.add(data); const mode=rejectAction[1],renderJobId=rejectAction[2],postId=Number(rejectAction[3]);
    if(mode==="final"){await telegramAnswerCallback(token,q.id,"Scartato.");await telegramSend(chat,"🗑️ Anteprima scartata. Nessuna pubblicazione autorizzata.");continue;}
    try{await telegramAnswerCallback(token,q.id,"Rigenero.");await telegramCorrectionRender(postId,renderJobId,chat,"regen");}
    catch(e){telegramHandled.delete(data);await telegramSend(chat,"⚠️ Rigenerazione non riuscita: "+e.message);} continue;
   }

   const m=data.match(/^(approve|queue|reject):([a-f0-9-]{36}):(\d+)$/);if(!m)continue;
   const [,action,renderJobId,postIdRaw]=m,postId=Number(postIdRaw);
   telegramHandled.add(data);
   if(action==="reject"){
    await telegramAnswerCallback(token,q.id,"Scegli cosa fare.");
    await telegramSend(chat,"Anteprima rifiutata. Cosa vuoi fare?",[
     [{text:"SCARTA DEFINITIVAMENTE",callback_data:"rejectfinal:"+renderJobId+":"+postId}],
     [{text:"RIGENERA CON IL SISTEMA NUOVO",callback_data:"rejectregen:"+renderJobId+":"+postId}]
    ]);
    continue;
   }
   if(action==="queue"){
    try{
     const queued=await enqueueApprovedPublication(renderJobId,postId);
     const when=new Date(queued.due_at).toLocaleString("it-IT",{timeZone:"Europe/Rome",hour:"2-digit",minute:"2-digit",day:"2-digit",month:"2-digit"});
     await telegramAnswerCallback(token,q.id,queued.existing?"Era già in coda.":"Approvato e accodato.");
     await telegramNotify("🕒 Fuoconero Social\n"+(queued.existing?"Era già":"Approvato e inserito")+" in coda.\nPosizione: "+queued.position+"\nPubblicazione prevista: "+when+".");
    }catch(e){telegramHandled.delete(data);await telegramNotify("⚠️ Fuoconero Social\\nNon sono riuscito ad accodarlo: "+e.message);}
    continue;
   }
   await telegramAnswerCallback(token,q.id,"Approvato. Pubblico ora.");
   try{
    const out=await wp("GET","/reel-maker/render-jobs/"+encodeURIComponent(renderJobId)+"/output");
    if(out.status!==200)throw new Error("render output unavailable");
    const post=await publishedPostById(postId);
    if(!post)throw new Error("articolo pubblicato non disponibile su WordPress");
    const category=publicationCategory(post);
    const publication=autoPublicationMeta(post,category);
    const hasReel=!!findDriveFileId(out.data,"reel"),hasStory=!!findDriveFileId(out.data,"story");
    if(!hasReel&&!hasStory)throw new Error("approved Drive media unavailable");
    const mediaLabel=hasReel&&hasStory?"Reel + Story":hasReel?"Reel":"Story";
    await telegramNotify("🚀 Fuoconero Social\\nApprovazione ricevuta da Telegram. Pubblico "+mediaLabel+": "+publication.title);
    await executeScheduledPublication({
     id:"telegram-"+renderJobId,attempt_id:"telegram-"+renderJobId+"-"+Date.now(),render_job_id:renderJobId,post_id:postId,category,article_url:publication.article_url,manual_instagram_story:true,publish_at:new Date().toISOString(),
     title:publication.title,caption:publication.caption,facebook_caption:publication.facebook_caption,
     youtube_privacy:"public",made_for_kids:"no",synthetic_media:"no"
    });
   }catch(e){
    telegramHandled.delete(data);
    console.error("TELEGRAM approval failed",renderJobId,e.message);
    await telegramNotify("⚠️ Fuoconero Social\\nApprovazione ricevuta, ma la pubblicazione non è partita: "+e.message);
   }
  }
  await saveTelegramOffset();
 }catch(e){console.warn("TELEGRAM approval poll failed",e.message);}
 finally{telegramApprovalBusy=false;}
}
setInterval(()=>void telegramApprovalTick(),5000).unref();
setTimeout(()=>void telegramApprovalTick(),3000);
setTimeout(()=>void telegramConfigureCommands(),5000);
setInterval(()=>void archiveSuggestionTick(),15*60*1000).unref();
setTimeout(()=>void archiveSuggestionTick(),15000);

async function runCommand(){
 let c; try{c=JSON.parse(await readFile(new URL("./command.json",import.meta.url),"utf8"));}catch(e){console.error("COMMAND read error",e.message);return;}
 if(!c||c.action==="noop"){console.log("COMMAND idle",c?.id||"none");return;}
 if(!c.id){console.error("COMMAND invalid: missing id");return;}

 if(c.action==="publish_text_socials"){
  if(c.confirmed!==true||!Array.isArray(c.targets)||!c.targets.length||c.targets.some(t=>!["threads","twitter"].includes(t))){console.error("COMMAND invalid text publication",c.id);return;}
  for(const target of [...new Set(c.targets)]){
   const publisher=target==="threads"?threadsPublisher:xPublisher;
   const content=String(c.texts?.[target]||"").trim();
   if(!publisher.configured||!content||content.length>(target==="threads"?500:280)){console.error("COMMAND text social unavailable",c.id,target);continue;}
   try{
    const result=await publisher.publish({renderJobId:c.id,text:content});
    console.log("COMMAND text social result",c.id,target,JSON.stringify({postId:result?.postId||"",status:result?.status||"",existing:result?.existing===true,dueAt:result?.dueAt||""}));
   }catch(e){console.warn("COMMAND text social failed",c.id,target,e.message);}
  }
  return;
 }

 if(c.action==="suno_spoken_test"||c.action==="suno_poll_existing"){
  const title=String(c.title||"Spoken poem").trim();
  const state=await autoState();
  const spoken=(state.spoken_commands&&typeof state.spoken_commands==="object")?state.spoken_commands:{};
  let record=(spoken[c.id]&&typeof spoken[c.id]==="object")?spoken[c.id]:{};
  const persist=async patch=>{
   record={...record,...patch,updated_at:Date.now()};
   spoken[c.id]=record;
   const entries=Object.entries(spoken).sort((a,b)=>Number(b[1]?.updated_at||0)-Number(a[1]?.updated_at||0)).slice(0,100);
   state.spoken_commands=Object.fromEntries(entries);
   await saveAutoState(state);
  };
  try{
   let taskId=String(c.task_id||record.task_id||"").trim();
   let songs=Array.isArray(record.songs)?record.songs:[];
   if(record.status==="succeeded"&&songs.length){
    console.log("COMMAND spoken already completed",c.id,"task",taskId||"stored");
    if(!record.notified){
     const lines=songs.map((s,i)=>"Versione "+(i+1)+": "+(s.audio_url||"(audio URL mancante)"));
     await telegramNotify("🎙️ Poesia recitata pronta\n"+title+"\n\n"+lines.join("\n"));
     await persist({notified:true});
    }
    return;
   }
   if(c.action==="suno_spoken_test"&&!taskId){
    const poem=String(c.poem||"").trim();
    if(!poem){console.error("COMMAND suno_spoken_test missing poem");return;}
    console.log("COMMAND suno_spoken_test creating",title);
    const created=await sunoCreateMusic({
     title,
     prompt:poem,
     tags:String(c.tags||"spoken word, Italian male vocal, poetry recital, dark ambient, cinematic, slow, intimate, expressive narration, no singing, no melodic vocal"),
     mv:String(c.mv||"chirp-v6")
    });
    taskId=created.task_id;
    await persist({task_id:taskId,status:"running",title,created_at:record.created_at||Date.now(),notified:false});
    console.log("SUNO SPOKEN task_id="+taskId);
   }else{
    console.log("COMMAND spoken resume",c.id,taskId,title);
    if(taskId&&!record.task_id)await persist({task_id:taskId,status:"running",title,created_at:record.created_at||Date.now(),notified:false});
   }
   if(!taskId)throw new Error("missing task id");
   let payload=null;
   for(let i=0;i<36;i++){
    await new Promise(r=>setTimeout(r,15000));
    const t=await sunoTask(taskId);
    payload=t.data;
    const rawSongs=Array.isArray(payload?.data)?payload.data:[];
    songs=rawSongs.map(s=>({
     id:s.clip_id||s.id||null,
     audio_url:s.audio_url||s.stream_audio_url||null,
     title:s.title||title,
     duration:s.duration||null,
     state:s.state||null
    }));
    const states=rawSongs.map(s=>String(s?.state||"").toLowerCase()).filter(Boolean);
    const stateName=states.length?(states.every(s=>s==="succeeded")?"succeeded":states.some(s=>s==="failed")?"failed":"running"):String(payload?.state||payload?.status||"").toLowerCase();
    console.log("SUNO SPOKEN poll",i+1,"state="+stateName,"clips="+rawSongs.length);
    if(stateName==="succeeded"||stateName==="failed")break;
   }
   const finalStates=songs.map(s=>String(s?.state||"").toLowerCase()).filter(Boolean);
   const finalState=finalStates.length?(finalStates.every(s=>s==="succeeded")?"succeeded":finalStates.some(s=>s==="failed")?"failed":"running"):String(payload?.state||payload?.status||"").toLowerCase();
   if(finalState!=="succeeded")throw new Error("spoken task ended with state "+finalState);
   songs=songs.map(({state,...s})=>s);
   await persist({task_id:taskId,status:"succeeded",songs,notified:false});
   console.log("SUNO SPOKEN success "+JSON.stringify(songs));
   const lines=songs.map((s,i)=>"Versione "+(i+1)+": "+(s.audio_url||"(audio URL mancante)"));
   await telegramNotify("🎙️ Poesia recitata pronta\n"+title+"\n\n"+lines.join("\n"));
   await persist({notified:true});
  }catch(e){
   console.error("COMMAND "+c.action+" failed",e.message);
   await persist({status:"failed",last_error:e.message});
   await telegramNotify("❌ Poesia recitata fallita\n"+title+"\n"+e.message);
  }
  return;
 }
 if(c.action==="metricool_watch_batch"){
  const items=Array.isArray(c.items)?c.items:[];
  if(!items.length||items.length>50){console.error("COMMAND invalid metricool_watch_batch");return;}
  let ok=0;
  for(const item of items){
   try{await registerMetricoolWatch(item);ok++;}
   catch(e){console.error("COMMAND metricool_watch_batch item failed",item?.id||"unknown",e.message);}
  }
  console.log("COMMAND metricool_watch_batch",c.id,"registered",ok,"of",items.length);
  void metricoolWatchTick();
  return;
 }
 if(c.action==="metricool_watch"){
  try{await registerMetricoolWatch(c.watch||c);console.log("COMMAND metricool_watch registered",c.id);void metricoolWatchTick();}
  catch(e){console.error("COMMAND metricool_watch failed",c.id,e.message);}
  return;
 }
 if(c.action==="buffer_backlog_load"){
  const r=redisState();if(!r)throw new Error("Redis required for backlog");if(r.status==="wait")await r.connect();
  const marker="fuoconero:buffer:backlog:import:"+c.id;
  const items=Array.isArray(c.items)?c.items:[];
  const result=await r.eval("if redis.call('exists',KEYS[1]) == 1 then return 0 end; for i=1,#ARGV do redis.call('rpush',KEYS[2],ARGV[i]) end; redis.call('set',KEYS[1],'1'); return #ARGV",2,marker,"fuoconero:buffer:backlog:queue:v1",...items.map(x=>JSON.stringify(x)));
  console.log("BUFFER BACKLOG imported",result);
  if(await r.set("fuoconero:buffer:hourly-config:"+c.id,"1","NX")){
   if(c.nextDue)await r.set("fuoconero:buffer:backlog:next_due:v1",String(Date.parse(c.nextDue)));
   for(const update of c.rescheduled||[]){const key="fuoconero:buffer:render:v1:"+process.env.BUFFER_TIKTOK_CHANNEL_ID+":"+update.render;const raw=await r.get(key);if(raw){const rec=JSON.parse(raw);rec.dueAt=update.dueAt;await r.set(key,JSON.stringify(rec));}}
  }
  if(c.threadsItems?.length){
   const added=await r.eval("if redis.call('exists',KEYS[1]) == 1 then return 0 end; for i=1,#ARGV do redis.call('rpush',KEYS[2],ARGV[i]) end; redis.call('set',KEYS[1],'1'); return #ARGV",2,"fuoconero:buffer:threads:backlog:import:"+c.id,"fuoconero:buffer:threads:backlog:queue:v1",...c.threadsItems.map(x=>JSON.stringify(x)));
   console.log("THREADS BACKLOG imported",added);
   await r.set("fuoconero:buffer:threads:backlog:next_due:v1",String(Date.parse("2026-10-08T12:00:00Z")),"NX");
  }
  await bufferBacklogTick();await threadsBacklogTick();return;
 }
 if(c.action==="buffer_backlog_inspect"){
  const rows=[];
  for(const item of (c.items||[]).slice(0,200)){
   const job=await wp("GET","/reel-maker/render-jobs/"+encodeURIComponent(item.render_job_id));
   const j=job.data,media=j?.outputs?.reel;
   const row={file:item.drive_file_id,render:item.render_job_id,status:job.status,post_id:j?.post_id||0,hash:media?.sha256||"",duration:media?.duration||0,created_at:item.created_at||0};
   rows.push(row);console.log("BUFFER BACKLOG ROW",JSON.stringify(row));await sleep(500);
  }
  const r=redisState();if(r){if(r.status==="wait")await r.connect();await r.set("fuoconero:buffer:backlog:manifest:v1",JSON.stringify(rows));}
  console.log("BUFFER BACKLOG INSPECTION COMPLETE",rows.length);
  return;
 }
 if(c.action==="recover_failed_story_only"){
  const postId=Number(c.post_id),sourceId=String(c.source_render_job_id||"");
  if(postId!==8071||sourceId!=="24f58895-7bb7-49fb-a27f-a4f958a0edc9"){
   console.error("COMMAND recover_failed_story_only unexpected source");return;
  }
  const state=await autoState(),key="recovery_story_8071_drive_confirmed_missing_v1";
  if(state[key]){console.log("COMMAND story recovery already handled",state[key]);return;}
  const prior=await wp("GET","/reel-maker/render-jobs/"+encodeURIComponent(sourceId)+"/output");
  const outputs=prior.data?.outputs||{};
  if(prior.status!==200||prior.data?.status!=="failed"||outputs.reel?.status!=="completed"||
    !outputs.reel?.drive_file_id||outputs.story?.status!=="failed"){
   console.error("COMMAND story recovery safety check failed",prior.status,
    JSON.stringify({status:prior.data?.status,reel:outputs.reel?.status,story:outputs.story?.status}));return;
  }
  // Original Drive folder inspected: failed Story absent. Never regenerate completed Reel.
  const post=await publishedPostById(postId);
  if(!post){console.error("COMMAND story recovery post missing",postId);return;}
  const category=publicationCategory(post),{scenes,publication}=await checkedAutoPackage(post,category);
  const musicTitleOverride=autoMusicTitleOverride(postId),musicIdOverride=autoMusicIdOverride(postId);
  const payload={
   request_id:"fuoconero-story-only-recovery-8071-20261111-v1",
   post_id:postId,category,
   ...(musicIdOverride?{music_id:musicIdOverride}:musicTitleOverride?{music_title:musicTitleOverride}:
     {music_id:process.env.FNS_AUTO_MUSIC_ID||"1Tf5mgp47tL7Gx1DB_yh0j39p06xIl62B"}),
   outputs:{story:{preset:"story",scene_texts:scenes.story}},
   publication,publication_authorized:false
  };
  const created=await wp("POST","/reel-maker/render-jobs",payload);
  console.log("COMMAND story-only recovery",postId,created.status,JSON.stringify(created.data));
  if(created.status>=200&&created.status<300&&created.data?.render_job_id){
   state[key]=created.data.render_job_id;await saveAutoState(state);
   await telegramNotify("🔧 Fuoconero Social\\nRecupero soltanto la Story dell'articolo "+postId+
    ". Il Reel è già salvato e non sarà rigenerato. Nessuna pubblicazione social senza approvazione.");
   void pump();
  }
  return;
 }
 if(c.action==="inspect_render_output"){
  if(!c.render_job_id){console.error("COMMAND invalid inspect_render_output");return;}
  const out=await wp("GET","/reel-maker/render-jobs/"+encodeURIComponent(c.render_job_id)+"/output");
  console.log("COMMAND inspect_render_output",c.id,c.render_job_id,out.status,JSON.stringify(out.data));
  return;
 }
 if(c.action==="resend_render_ready_batch"){
  const items=Array.isArray(c.items)?c.items:[];
  if(!items.length||items.length>25){console.error("COMMAND invalid resend_render_ready_batch");return;}
  for(const item of items){
   if(!item?.render_job_id||!Number.isInteger(item.post_id)){console.error("COMMAND resend_render_ready_batch invalid item");continue;}
   const out=await wp("GET","/reel-maker/render-jobs/"+encodeURIComponent(item.render_job_id)+"/output");
   if(out.status!==200){console.error("COMMAND resend_render_ready_batch output unavailable",item.render_job_id,out.status);continue;}
   const reelId=findDriveFileId(out.data,"reel"),storyId=findDriveFileId(out.data,"story");
   if(!reelId&&!storyId){console.error("COMMAND resend_render_ready_batch missing Drive IDs",item.render_job_id);continue;}
   const token=process.env.FNS_TELEGRAM_BOT_TOKEN,chatId=process.env.FNS_TELEGRAM_CHAT_ID||await telegramChatId();
   if(!token||!chatId){console.error("COMMAND resend_render_ready_batch Telegram unavailable");continue;}
   const posts=await recentPublishedPosts(),post=posts.find(x=>Number(x.id)===item.post_id);
   const title=post?.title||item.title||("Articolo "+item.post_id);
   const buttons=[];
   if(reelId)buttons.push({text:"APRI REEL",url:"https://drive.google.com/file/d/"+encodeURIComponent(reelId)+"/preview"});
   if(storyId)buttons.push({text:"APRI STORY",url:"https://drive.google.com/file/d/"+encodeURIComponent(storyId)+"/preview"});
   const label=reelId&&storyId?"Reel + Story pronti":reelId?"Reel pronto":"Story pronta";
   const keyboard=[buttons,[{text:"✏️ CORREGGI",callback_data:"correct:"+item.render_job_id+":"+item.post_id}],[{text:"APPROVA E ACCODA",callback_data:"queue:"+item.render_job_id+":"+item.post_id}],[{text:"PUBBLICA ORA",callback_data:"approve:"+item.render_job_id+":"+item.post_id},{text:"RIFIUTA",callback_data:"reject:"+item.render_job_id+":"+item.post_id}]];
   const tr=await fetch("https://api.telegram.org/bot"+token+"/sendMessage",{method:"POST",headers:{"content-type":"application/json"},body:JSON.stringify({chat_id:chatId,text:"Fuoconero Social\n"+label+" su Drive.\n\n"+title+"\n\nApri l'anteprima, poi scegli se accodare, pubblicare subito o rifiutare.",disable_web_page_preview:true,reply_markup:{inline_keyboard:keyboard}}),signal:AbortSignal.timeout(15000)});
   console.log(tr.ok?"COMMAND resend_render_ready_batch sent":"COMMAND resend_render_ready_batch failed "+tr.status,item.render_job_id);
  }
  return;
 }
 if(c.action==="resend_render_ready"){
  if(!c.render_job_id||!Number.isInteger(c.post_id)){console.error("COMMAND invalid resend_render_ready");return;}
  const out=await wp("GET","/reel-maker/render-jobs/"+encodeURIComponent(c.render_job_id)+"/output");
  if(out.status!==200){console.error("COMMAND resend_render_ready output unavailable",c.render_job_id,out.status);return;}
  const reelId=findDriveFileId(out.data,"reel"),storyId=findDriveFileId(out.data,"story");
  if(!reelId||!storyId){console.error("COMMAND resend_render_ready missing Drive IDs",c.render_job_id);return;}
  const reelPreview=out.data?.outputs?.reel?.preview_url||out.data?.reel?.preview_url;
  const storyPreview=out.data?.outputs?.story?.preview_url||out.data?.story?.preview_url;
  const token=process.env.FNS_TELEGRAM_BOT_TOKEN,chatId=process.env.FNS_TELEGRAM_CHAT_ID||await telegramChatId();
  if(!token||!chatId){console.error("COMMAND resend_render_ready Telegram unavailable");return;}
  const posts=await recentPublishedPosts(),post=posts.find(x=>Number(x.id)===c.post_id);
  const title=post?.title||c.title||("Articolo "+c.post_id);
  const reelLink="https://drive.google.com/file/d/"+encodeURIComponent(reelId)+"/preview";
  const storyLink="https://drive.google.com/file/d/"+encodeURIComponent(storyId)+"/preview";
  const message="✅ Fuoconero Social\nReel + Story pronti su Drive.\n\n"+title+"\n\nApri le anteprime dai pulsanti qui sotto, poi approva o rifiuta.";
  const r=await fetch("https://api.telegram.org/bot"+token+"/sendMessage",{method:"POST",headers:{"content-type":"application/json"},body:JSON.stringify({chat_id:chatId,text:message,disable_web_page_preview:true,reply_markup:{inline_keyboard:[[{text:"🎬 APRI REEL",url:reelLink},{text:"📱 APRI STORY",url:storyLink}],[{text:"✏️ CORREGGI",callback_data:"correct:"+c.render_job_id+":"+c.post_id}],[{text:"🕒 APPROVA E ACCODA",callback_data:"queue:"+c.render_job_id+":"+c.post_id}],[{text:"🚀 PUBBLICA ORA",callback_data:"approve:"+c.render_job_id+":"+c.post_id},{text:"❌ RIFIUTA",callback_data:"reject:"+c.render_job_id+":"+c.post_id}]]}}),signal:AbortSignal.timeout(15000)});
  console.log(r.ok?"COMMAND resend_render_ready sent":"COMMAND resend_render_ready failed "+r.status,c.render_job_id);
  return;
 }
 if(c.action==="drivecheck"){
  if(!c.drive_file_id){console.error("COMMAND invalid drivecheck");return;}
  // Read-only/import diagnostic against an already existing Drive MP4.
  // It never prepares, confirms or publishes.
  const r=await wp("POST","/storage/drive",{request_id:"drivecheck-"+c.id,drive_file_id:c.drive_file_id});
  console.log("COMMAND drivecheck result",c.id,r.status,JSON.stringify(r.data));
  return;
 }
 if(c.action==="inspect"){
  const ids=Array.isArray(c.job_ids)?c.job_ids:[c.job_id].filter(Boolean);
  for(const id of ids){const j=await wp("GET","/jobs/"+encodeURIComponent(id));console.log("COMMAND inspect",c.id,id,j.status,JSON.stringify(j.data));}
  return;
 }
 if(c.action==="set_instagram_cooldown"){
  const hours=Math.max(1,Math.min(12,Number(c.hours)||3));
  const st=await autoState();
  st.instagram_cooldown_until=Date.now()+hours*60*60*1000;
  st.instagram_cooldown_reason=String(c.reason||"manual cooldown");
  await saveAutoState(st);
  console.log("COMMAND set_instagram_cooldown",c.id,new Date(st.instagram_cooldown_until).toISOString(),st.instagram_cooldown_reason);
  await telegramNotify("⏸️ Fuoconero Social\nInstagram in pausa per "+hours+" ore. Facebook e YouTube restano attivi.");
  const items=Array.isArray(c.items)?c.items:[];
  let accepted=0;
  for(const item of items)if(schedulePublicationItem(item))accepted++;
  if(items.length)console.log("COMMAND set_instagram_cooldown scheduled",accepted,"of",items.length);
  return;
 }
 if(c.action==="scheduled_publish_batch"){
  const items=Array.isArray(c.items)?c.items:[];
  if(!items.length||items.length>25){console.error("COMMAND invalid scheduled_publish_batch");return;}
  let accepted=0;for(const item of items)if(schedulePublicationItem(item))accepted++;
  console.log("COMMAND scheduled_publish_batch",c.id,"accepted",accepted,"of",items.length);
  // Optional archive backfill: enqueue render-only items in the same startup command,
  // so deploying the hourly publication schedule does not need a second restart.
  const renderItems=Array.isArray(c.render_items)?c.render_items:[];
  if(renderItems.length){
   if(renderItems.length>25){console.error("COMMAND invalid render_items");return;}
   console.log("COMMAND scheduled_publish_batch render_items",c.id,renderItems.length);
   for(const item of renderItems){
    const p={...(item?.payload||item)};
    if(p.category&&CATEGORY_LIBRARY[p.category]) p.category=CATEGORY_LIBRARY[p.category];
    if(!p||typeof p!=="object"||!p.request_id||!Number.isInteger(p.post_id)||!p.category||(!p.music_title&&!p.music_id)||!p.outputs||typeof p.outputs!=="object"){
     console.error("COMMAND render_items invalid item",p?.request_id||"unknown");continue;
    }
    const created=await wp("POST","/reel-maker/render-jobs",p);
    console.log("COMMAND render_items result",c.id,p.request_id,created.status,JSON.stringify(created.data));
   }
   void pump();
  }
  return;
 }
 if(c.action==="render_batch_by_slug"){
  const items=Array.isArray(c.items)?c.items:[];
  if(!items.length||items.length>25){console.error("COMMAND invalid render_batch_by_slug");return;}
  console.log("COMMAND render_batch_by_slug requested",c.id,"items",items.length);
  for(const item of items){
   const p={...(item?.payload||item)};
   const slug=typeof p.slug==="string"?p.slug.trim():"";
   if(!slug){console.error("COMMAND render_batch_by_slug missing slug",p?.request_id||"unknown");continue;}
   const lookup=await fetch(BASE+"/wp-json/wp/v2/posts?slug="+encodeURIComponent(slug)+"&_fields=id,slug,status",{signal:AbortSignal.timeout(90000)});
   let matches=[]; try{matches=await lookup.json();}catch{}
   const post=Array.isArray(matches)?matches.find(x=>x?.slug===slug&&x?.status==="publish"):null;
   if(!post?.id){console.error("COMMAND render_batch_by_slug unresolved",slug,lookup.status);continue;}
   p.post_id=Number(post.id); delete p.slug;
   if(p.category&&CATEGORY_LIBRARY[p.category]) p.category=CATEGORY_LIBRARY[p.category];
   if(!p.request_id||!Number.isInteger(p.post_id)||!p.category||(!p.music_title&&!p.music_id)||!p.outputs||typeof p.outputs!=="object"){
    console.error("COMMAND render_batch_by_slug invalid item",p?.request_id||"unknown");continue;
   }
   console.log("COMMAND render_batch_by_slug resolved",slug,"post",p.post_id);
   const created=await wp("POST","/reel-maker/render-jobs",p);
   console.log("COMMAND render_batch_by_slug result",c.id,p.request_id,created.status,JSON.stringify(created.data));
  }
  void pump();
  return;
 }
 if(c.action==="render_batch"){
  const items=Array.isArray(c.items)?c.items:[];
  if(!items.length||items.length>25){console.error("COMMAND invalid render_batch");return;}
  console.log("COMMAND render_batch requested",c.id,"items",items.length);
  for(const item of items){
   const p={...(item?.payload||item)};
   if(p.category&&CATEGORY_LIBRARY[p.category]) p.category=CATEGORY_LIBRARY[p.category];
   if(!p||typeof p!=="object"||!p.request_id||!Number.isInteger(p.post_id)||!p.category||(!p.music_title&&!p.music_id)||!p.outputs||typeof p.outputs!=="object"){
    console.error("COMMAND render_batch invalid item",p?.request_id||"unknown");continue;
   }
   const created=await wp("POST","/reel-maker/render-jobs",p);
   console.log("COMMAND render_batch result",c.id,p.request_id,created.status,JSON.stringify(created.data));
  }
  void pump();
  return;
 }
 if(c.action==="render"){
  const p={...c.payload};
  if(p.category&&CATEGORY_LIBRARY[p.category]) p.category=CATEGORY_LIBRARY[p.category];
  if(!p||typeof p!=="object"||!p.request_id||!Number.isInteger(p.post_id)||!p.category||(!p.music_title&&!p.music_id)||!p.outputs||typeof p.outputs!=="object"){
   console.error("COMMAND invalid render");return;
  }
  // Repository-triggered render is deliberately render-only. It uses the existing
  // server-side max-render identity and cannot prepare, confirm or publish.
  console.log("COMMAND render requested",c.id,"post",p.post_id);
  const created=await wp("POST","/reel-maker/render-jobs",p);
  console.log("COMMAND render result",c.id,created.status,JSON.stringify(created.data));
  if(created.status>=200&&created.status<300) void pump();
  return;
 }
 if(c.action==="confirm"){
  if(!c.job_id||!c.digest||c.confirmed!==true){console.error("COMMAND invalid confirm");return;}
  console.log("COMMAND confirm requested",c.id,"job",c.job_id);
  const job=await wp("GET","/jobs/"+encodeURIComponent(c.job_id));
  console.log("COMMAND confirm precheck",c.id,job.status,JSON.stringify(job.data));
  if(job.status!==200||job.data?.status!=="prepared"||job.data?.digest!==c.digest){console.error("COMMAND confirm blocked: job not prepared or digest mismatch");return;}
  if(process.env.FNS_ALLOW_CONFIRM!=="1"){console.log("COMMAND confirm dry-run OK",c.id,"— server-side confirm disabled");return;}
  const conf=await wp("POST","/jobs/"+encodeURIComponent(c.job_id)+"/confirm",{confirmed:true,digest:c.digest});
  console.log("COMMAND confirm result",c.id,conf.status,JSON.stringify(conf.data));
  if(conf.status>=200&&conf.status<300){
   const storageId=conf.data?.payload?.storage_id||job.data?.payload?.storage_id;
   if(storageId) void cleanupPublishedJob(c.job_id,storageId);
  }
  return;
 }
 if(c.action!=="prepare"){console.error("COMMAND rejected action",c.action);return;}
 if(!c.drive_file_id||!c.title||!Array.isArray(c.targets)||!c.targets.length){console.error("COMMAND invalid prepare");return;}
 console.log("COMMAND start",c.id);
 const st=await wp("POST","/storage/drive",{request_id:"drive-"+c.id,drive_file_id:c.drive_file_id});
 console.log("COMMAND storage",c.id,st.status,JSON.stringify(st.data));
 if(st.status<200||st.status>=300||!st.data?.storage_id) return;
 const prepPayload={
  request_id:"prepare-"+c.id,
  storage_id:st.data.storage_id,
  title:String(c.title||"Fuoconero").slice(0,100),
  caption:c.caption||"",
  facebook_caption:c.facebook_caption||c.caption||"",
  targets:c.targets,
  youtube_privacy:c.youtube_privacy||"private",
  made_for_kids:yesNo(c.made_for_kids),
  synthetic_media:yesNo(c.synthetic_media)
 };
 const prep=await wp("POST","/prepare",prepPayload);
 console.log("COMMAND prepare",c.id,prep.status,JSON.stringify(prep.data));
 if(prep.data?.job_id){const job=await wp("GET","/jobs/"+encodeURIComponent(prep.data.job_id));console.log("COMMAND status",c.id,job.status,JSON.stringify(job.data));}
 console.log("COMMAND end",c.id,"— no publication");
}

const TIKTOK_REDIRECT_URI=process.env.TIKTOK_REDIRECT_URI||"https://social.fuoconero.com/oauth/callback";
function cookieValue(req,name){
 const raw=String(req.headers.cookie||"");
 for(const part of raw.split(";")){
  const [k,...rest]=part.trim().split("=");
  if(k===name)return decodeURIComponent(rest.join("="));
 }
 return "";
}
function html(res,status,title,message){
 res.writeHead(status,{"content-type":"text/html; charset=utf-8","cache-control":"no-store"});
 res.end("<!doctype html><html><head><meta charset=\"utf-8\"><meta name=\"viewport\" content=\"width=device-width,initial-scale=1\"><title>"+title+"</title></head><body style=\"font-family:system-ui;max-width:720px;margin:60px auto;padding:0 20px\"><h1>"+title+"</h1><p>"+message+"</p></body></html>");
}
async function saveTikTokOauth(tokens){
 const st=await autoState();
 st.tiktok_oauth={
  access_token:tokens.access_token,
  refresh_token:tokens.refresh_token,
  open_id:tokens.open_id||"",
  scope:tokens.scope||"",
  token_type:tokens.token_type||"Bearer",
  access_expires_at:Date.now()+Math.max(60,Number(tokens.expires_in)||86400)*1000,
  refresh_expires_at:Date.now()+Math.max(60,Number(tokens.refresh_expires_in)||31536000)*1000,
  updated_at:Date.now()
 };
 await saveAutoState(st);
 return st.tiktok_oauth;
}
async function tiktokOauthToken(){
 const key=process.env.TIKTOK_CLIENT_KEY,secret=process.env.TIKTOK_CLIENT_SECRET;
 if(!key||!secret)throw new Error("TikTok client credentials not configured");
 const st=await autoState();let tok=st?.tiktok_oauth;
 if(!tok?.refresh_token)throw new Error("TikTok account not connected");
 if(tok.access_token&&Number(tok.access_expires_at)>Date.now()+5*60*1000)return tok.access_token;
 const form=new URLSearchParams({client_key:key,client_secret:secret,grant_type:"refresh_token",refresh_token:tok.refresh_token});
 const r=await fetch("https://open.tiktokapis.com/v2/oauth/token/",{method:"POST",headers:{"content-type":"application/x-www-form-urlencoded","cache-control":"no-cache"},body:form,signal:AbortSignal.timeout(30000)});
 const data=await r.json();
 if(!r.ok||!data?.access_token)throw new Error("TikTok token refresh failed: "+(data?.error_description||data?.error||r.status));
 tok=await saveTikTokOauth(data);return tok.access_token;
}
async function tiktokCreatorInfo(){
 const token=await tiktokOauthToken();
 const r=await fetch("https://open.tiktokapis.com/v2/post/publish/creator_info/query/",{method:"POST",headers:{authorization:"Bearer "+token,"content-type":"application/json; charset=UTF-8"},body:"{}",signal:AbortSignal.timeout(30000)});
 const data=await r.json();
 if(!r.ok||(data?.error?.code&&data.error.code!=="ok"))throw new Error("TikTok creator info failed: "+(data?.error?.message||data?.error?.code||r.status));
 return data?.data||data;
}


const METRICOOL_WATCH_WINDOW_BEFORE_MS=15*60*1000;
const METRICOOL_WATCH_WINDOW_AFTER_MS=3*60*60*1000;
const METRICOOL_WATCH_EXPIRE_MS=24*60*60*1000;
let metricoolWatchBusy=false;

function normalizeMetricoolText(value=""){
 return decodeHtml(value).toLowerCase().normalize("NFD").replace(/\p{Diacritic}/gu,"").replace(/https?:\/\/\S+/g," ").replace(/[^a-z0-9#]+/g," ").replace(/\s+/g," ").trim();
}
function metricoolTextTokens(value=""){
 const stop=new Set(["fuoconero","com","www","https","http","reel","tiktok","video"]);
 return normalizeMetricoolText(value).split(" ").map(x=>x.replace(/^#/,"")).filter(x=>x.length>=3&&!stop.has(x));
}
function metricoolTextScore(expected,actual){
 const e=[...new Set(metricoolTextTokens(expected))],a=new Set(metricoolTextTokens(actual));
 if(!e.length)return 0;
 let hit=0;for(const x of e)if(a.has(x))hit++;
 return hit/e.length;
}
async function tiktokListRecentVideos(){
 const token=await tiktokOauthToken();
 const url=new URL("https://open.tiktokapis.com/v2/video/list/");
 url.searchParams.set("fields","id,create_time,title,video_description,duration,share_url");
 const r=await fetch(url,{
  method:"POST",
  headers:{authorization:"Bearer "+token,"content-type":"application/json; charset=UTF-8"},
  body:JSON.stringify({max_count:20}),
  signal:AbortSignal.timeout(30000)
 });
 const data=await r.json();
 if(!r.ok||(data?.error?.code&&data.error.code!=="ok")){
  throw new Error("TikTok video.list failed: "+(data?.error?.message||data?.error?.code||r.status));
 }
 return Array.isArray(data?.data?.videos)?data.data.videos:[];
}
async function registerMetricoolWatch(input){
 if(!input||typeof input!=="object")throw new Error("watch payload missing");
 const id=String(input.id||"").trim();
 const scheduledAt=Date.parse(input.scheduled_at||input.publish_at||"");
 if(!id||!Number.isFinite(scheduledAt))throw new Error("watch id/scheduled_at invalid");
 const st=await autoState();
 if(!Array.isArray(st.metricool_tiktok_watches))st.metricool_tiktok_watches=[];
 const existing=st.metricool_tiktok_watches.find(x=>x?.id===id);
 const next={
  id,
  title:String(input.title||"Fuoconero").slice(0,180),
  caption:String(input.caption||input.title||"").slice(0,2200),
  scheduled_at:new Date(scheduledAt).toISOString(),
  drive_file_id:input.drive_file_id?String(input.drive_file_id):"",
  storage_id:input.storage_id?String(input.storage_id):"",
  metricool_post_id:input.metricool_post_id?String(input.metricool_post_id):"",
  status:"pending",
  created_at:existing?.created_at||new Date().toISOString(),
  updated_at:new Date().toISOString(),
  matched_video_id:existing?.matched_video_id||"",
  matched_share_url:existing?.matched_share_url||"",
  published_notified:existing?.published_notified===true,
  deleted_notified:existing?.deleted_notified===true,
  expiry_notified:existing?.expiry_notified===true,
  cleanup_attempted_at:existing?.cleanup_attempted_at||"",
  last_error:""
 };
 if(existing)Object.assign(existing,next);
 else st.metricool_tiktok_watches.push(next);
 // Keep completed history bounded but long enough to prevent duplicate matching.
 st.metricool_tiktok_watches=st.metricool_tiktok_watches
  .sort((a,b)=>Date.parse(b?.scheduled_at||0)-Date.parse(a?.scheduled_at||0))
  .slice(0,120);
 await saveAutoState(st);
 console.log("METRICOOL watch registered",id,next.scheduled_at,next.title);
 return next;
}
function metricoolVideoMatch(watch,videos,claimed){
 const scheduled=Date.parse(watch.scheduled_at);
 const expected=watch.caption||watch.title||"";
 const titleNorm=normalizeMetricoolText(watch.title||"");
 const ranked=[];
 for(const v of videos){
  if(!v?.id||claimed.has(String(v.id)))continue;
  const created=Number(v.create_time||0)*1000;
  const delta=created-scheduled;
  if(!created||delta<-METRICOOL_WATCH_WINDOW_BEFORE_MS||delta>METRICOOL_WATCH_WINDOW_AFTER_MS)continue;
  const actual=[v.title,v.video_description].filter(Boolean).join(" ");
  const score=metricoolTextScore(expected,actual);
  const actualNorm=normalizeMetricoolText(actual);
  const titleHit=titleNorm.length>=12&&(actualNorm.includes(titleNorm)||titleNorm.includes(actualNorm.slice(0,Math.min(60,actualNorm.length))));
  const prefix=normalizeMetricoolText(expected).slice(0,42);
  const prefixHit=prefix.length>=18&&actualNorm.includes(prefix);
  const strong=titleHit||prefixHit||score>=0.55;
  ranked.push({v,delta,score,strong,rank:(strong?10:0)+score-Math.abs(delta)/(6*60*60*1000)});
 }
 const strong=ranked.filter(x=>x.strong).sort((a,b)=>b.rank-a.rank);
 if(strong.length)return strong[0].v;
 // Conservative fallback: only accept a single post very close to the expected time.
 const near=ranked.filter(x=>Math.abs(x.delta)<=45*60*1000);
 return near.length===1?near[0].v:null;
}
async function deleteMetricoolWatchFile(watch){
 let storageId=watch.storage_id||"";
 if(!storageId&&watch.drive_file_id){
  const imp=await wp("POST","/storage/drive",{
   request_id:"metricool-watch-import-"+watch.id,
   drive_file_id:watch.drive_file_id
  });
  if(imp.status<200||imp.status>=300||!imp.data?.storage_id)throw new Error("Drive file resolve failed HTTP "+imp.status);
  storageId=String(imp.data.storage_id);
  watch.storage_id=storageId;
 }
 if(!storageId)throw new Error("No storage_id or drive_file_id for cleanup");
 const del=await wp("POST","/storage/delete",{request_id:"metricool-watch-delete-"+watch.id,storage_id:storageId});
 if(del.status<200||del.status>=300)throw new Error("Drive delete failed HTTP "+del.status);
 return true;
}
async function metricoolWatchTick(){
 if(metricoolWatchBusy)return;metricoolWatchBusy=true;
 try{
  const st=await autoState();
  const watches=Array.isArray(st.metricool_tiktok_watches)?st.metricool_tiktok_watches:[];
  if(!watches.length)return;
  const now=Date.now();
  let dirty=false;
  // Retry cleanup independently of TikTok listing.
  for(const w of watches){
   if(!["published","cleanup_failed"].includes(w?.status))continue;
   const last=Date.parse(w.cleanup_attempted_at||0)||0;
   if(last&&now-last<15*60*1000)continue;
   w.cleanup_attempted_at=new Date().toISOString();dirty=true;
   try{
    await deleteMetricoolWatchFile(w);
    w.status="done";w.updated_at=new Date().toISOString();w.last_error="";
    if(!w.deleted_notified){
     await telegramNotify("🧹 Fuoconero Social\nFile TikTok eliminato da Drive dopo pubblicazione confermata — "+(w.title||w.id)+".");
     w.deleted_notified=true;
    }
   }catch(e){
    w.status="cleanup_failed";w.updated_at=new Date().toISOString();w.last_error=e.message;
    console.warn("METRICOOL cleanup failed",w.id,e.message);
   }
  }
  const due=watches.filter(w=>w?.status==="pending"&&Number.isFinite(Date.parse(w.scheduled_at))&&now>=Date.parse(w.scheduled_at)-2*60*1000);
  if(due.length){
   let videos=[];
   try{videos=await tiktokListRecentVideos();}
   catch(e){
    console.warn("METRICOOL TikTok list failed",e.message);
    for(const w of due){w.last_error=e.message;w.updated_at=new Date().toISOString();dirty=true;}
    if(dirty)await saveAutoState(st);
    return;
   }
   const claimed=new Set(watches.map(w=>w?.matched_video_id).filter(Boolean).map(String));
   for(const w of due){
    const scheduled=Date.parse(w.scheduled_at);
    if(now>scheduled+METRICOOL_WATCH_EXPIRE_MS){
     w.status="expired";w.updated_at=new Date().toISOString();w.last_error="TikTok post not safely matched within 24h";dirty=true;
     if(!w.expiry_notified){
      await telegramNotify("⚠️ Fuoconero Social\nNon ho trovato con certezza su TikTok il reel programmato: "+(w.title||w.id)+".\nIl file resta su Drive: nessuna cancellazione automatica.");
      w.expiry_notified=true;
     }
     continue;
    }
    const match=metricoolVideoMatch(w,videos,claimed);
    if(!match)continue;
    claimed.add(String(match.id));
    w.matched_video_id=String(match.id);
    w.matched_share_url=String(match.share_url||"");
    w.status="published";w.updated_at=new Date().toISOString();w.last_error="";dirty=true;
    if(!w.published_notified){
     const link=w.matched_share_url?("\n"+w.matched_share_url):"";
     await telegramNotify("✅ Fuoconero Social\nTikTok conferma la pubblicazione: "+(w.title||w.id)+link);
     w.published_notified=true;
    }
    w.cleanup_attempted_at=new Date().toISOString();
    try{
     await deleteMetricoolWatchFile(w);
     w.status="done";w.last_error="";
     if(!w.deleted_notified){
      await telegramNotify("🧹 Fuoconero Social\nFile TikTok eliminato da Drive dopo pubblicazione confermata — "+(w.title||w.id)+".");
      w.deleted_notified=true;
     }
    }catch(e){
     w.status="cleanup_failed";w.last_error=e.message;
     console.warn("METRICOOL cleanup failed",w.id,e.message);
    }
   }
  }
  if(dirty)await saveAutoState(st);
 }catch(e){console.warn("METRICOOL watch tick failed",e.message);}
 finally{metricoolWatchBusy=false;}
}
setInterval(()=>void metricoolWatchTick(),3*60*1000).unref();
setTimeout(()=>void metricoolWatchTick(),20000);

function tiktokAdminCookie(openId){
 const secret=process.env.TIKTOK_CLIENT_SECRET||"";
 return crypto.createHmac("sha256",secret).update(String(openId||"")).digest("hex");
}
function isTikTokAdmin(req,st){
 const got=cookieValue(req,"tiktok_admin_session");
 const openId=st?.tiktok_oauth?.open_id||"";
 if(!got||!openId)return false;
 try{return crypto.timingSafeEqual(Buffer.from(got),Buffer.from(tiktokAdminCookie(openId)));}catch{return false;}
}
function driveDownloadUrl(input){
 const u=new URL(input);
 if(!["drive.google.com","drive.usercontent.google.com"].includes(u.hostname))throw new Error("Only Google Drive video URLs are allowed");
 let id=u.searchParams.get("id");
 if(!id){
  const m=u.pathname.match(/\/file\/d\/([^/]+)/);
  if(m)id=m[1];
 }
 if(!id)throw new Error("Google Drive file ID not found");
 return "https://drive.usercontent.google.com/download?id="+encodeURIComponent(id)+"&export=download&confirm=t";
}
async function prepareTikTokVideo(inputUrl){
 const dir=await mkdtemp(join(tmpdir(),"fns-tiktok-"));
 const input=join(dir,"input.mp4"),output=join(dir,"output.mp4");
 try{
  const url=driveDownloadUrl(inputUrl);
  const r=await fetch(url,{redirect:"follow",signal:AbortSignal.timeout(120000)});
  if(!r.ok)throw new Error("Drive download failed HTTP "+r.status);
  const ct=(r.headers.get("content-type")||"").toLowerCase();
  if(ct.includes("text/html"))throw new Error("Drive returned an HTML page instead of the MP4");
  if(!r.body)throw new Error("Drive download returned no body");
  await pipeline(Readable.fromWeb(r.body),createWriteStream(input));
  const inputStat=await stat(input);
  if(inputStat.size<1000)throw new Error("Downloaded file is unexpectedly small");
  if(inputStat.size>128*1024*1024)throw new Error("Video exceeds 128 MB test limit");
  await runProcess(ffmpegPath,[
   "-y","-i",input,
   "-vf","fps=30,scale='min(1080,iw)':-2:force_original_aspect_ratio=decrease,pad=ceil(iw/2)*2:ceil(ih/2)*2",
   "-c:v","libx264","-preset","ultrafast","-crf","21","-pix_fmt","yuv420p","-r","30","-vsync","cfr",
   "-threads","1",
   "-c:a","aac","-b:a","128k","-ar","48000",
   "-movflags","+faststart",output
  ],{timeoutMs:240000});
  const outStat=await stat(output);
  if(outStat.size<1000)throw new Error("Normalized TikTok video is unexpectedly small");
  console.log("TIKTOK normalize",inputStat.size,"->",outStat.size,"bytes CFR 30fps H264/AAC disk-streamed");
  return {path:output,size:outStat.size,contentType:"video/mp4",cleanup:()=>rm(dir,{recursive:true,force:true}).catch(()=>{})};
 }catch(e){
  await rm(dir,{recursive:true,force:true}).catch(()=>{});
  throw e;
 }
}

async function runProcess(cmd,args,{timeoutMs=120000}={}){
 return await new Promise((resolve,reject)=>{
  const p=spawn(cmd,args,{stdio:["ignore","pipe","pipe"]});
  let out="",err="";const timer=setTimeout(()=>{p.kill("SIGKILL");reject(new Error("Process timed out"));},timeoutMs);
  p.stdout.on("data",d=>{if(out.length<4000)out+=d.toString();});
  p.stderr.on("data",d=>{err=(err+d.toString()).slice(-8000);});
  p.on("error",e=>{clearTimeout(timer);reject(e);});
  p.on("close",code=>{clearTimeout(timer);code===0?resolve({out,err}):reject(new Error("Process failed "+code+": "+err.slice(-1200)));});
 });
}

async function tiktokPublishStatus(publishId){
 const token=await tiktokOauthToken();
 const r=await fetch("https://open.tiktokapis.com/v2/post/publish/status/fetch/",{
  method:"POST",headers:{authorization:"Bearer "+token,"content-type":"application/json; charset=UTF-8"},
  body:JSON.stringify({publish_id:publishId}),signal:AbortSignal.timeout(30000)
 });
 const data=await r.json();
 if(!r.ok||(data?.error?.code&&data.error.code!=="ok"))throw new Error("TikTok status failed: "+(data?.error?.message||data?.error?.code||r.status));
 return data?.data||data;
}
async function tiktokDirectPostFromUrl({videoUrl,title="",privacyLevel,allowComment=false,allowDuet=false,allowStitch=false,brandOrganic=false,brandContent=false,musicConsent=false}){
 const creator=await tiktokCreatorInfo();
 const options=Array.isArray(creator?.privacy_level_options)?creator.privacy_level_options:[];
 if(!privacyLevel||!options.includes(privacyLevel))throw new Error("Seleziona manualmente una privacy valida tra quelle offerte da TikTok.");
 if(privacyLevel!=="SELF_ONLY")throw new Error("Finché il client non è auditato, il test deve essere pubblicato come SELF_ONLY.");
 if(!musicConsent)throw new Error("Devi accettare la Music Usage Confirmation prima di pubblicare.");
 if(brandContent&&privacyLevel==="SELF_ONLY"){
  // Kept explicit for clarity: TikTok may further restrict branded content according to account settings.
 }
 const prepared=await prepareTikTokVideo(videoUrl);
 const contentType=prepared.contentType;
 const token=await tiktokOauthToken();
 const size=prepared.size;
 const postInfo={
  title:String(title||"").slice(0,2200),
  privacy_level:privacyLevel,
  disable_comment:creator?.comment_disabled?true:!allowComment,
  disable_duet:creator?.duet_disabled?true:!allowDuet,
  disable_stitch:creator?.stitch_disabled?true:!allowStitch,
  brand_organic_toggle:!!brandOrganic,
  brand_content_toggle:!!brandContent
 };
 const init=await fetch("https://open.tiktokapis.com/v2/post/publish/video/init/",{
  method:"POST",
  headers:{authorization:"Bearer "+token,"content-type":"application/json; charset=UTF-8"},
  body:JSON.stringify({
   post_info:postInfo,
   source_info:{source:"FILE_UPLOAD",video_size:size,chunk_size:size,total_chunk_count:1}
  }),
  signal:AbortSignal.timeout(30000)
 });
 const data=await init.json();
 if(!init.ok||(data?.error?.code&&data.error.code!=="ok")||!data?.data?.upload_url||!data?.data?.publish_id){
  throw new Error("TikTok init failed: "+(data?.error?.message||data?.error?.code||init.status));
 }
 const uploadUrl=data.data.upload_url;
 const uploadMeta=(()=>{try{const x=new URL(uploadUrl);return x.origin+x.pathname;}catch{return "invalid_upload_url";}})();
 console.log("TIKTOK init ok",data.data.publish_id,uploadMeta,data?.error?.log_id||data?.error?.logid||"");
 let up;
 try{
  up=await fetch(uploadUrl,{
   method:"PUT",
   redirect:"manual",
   headers:{"Content-Type":contentType,"Content-Length":String(size),"Content-Range":"bytes 0-"+(size-1)+"/"+size},
   body:createReadStream(prepared.path),
   duplex:"half",
   signal:AbortSignal.timeout(120000)
  });
 }finally{
  await prepared.cleanup();
 }
 const upText=await up.text().catch(()=> "");
 console.log("TIKTOK upload response",up.status,up.headers.get("location")||"",up.headers.get("content-range")||"",upText.slice(0,500));
 if([301,302,303,307,308].includes(up.status)&&up.headers.get("location")){
  throw new Error("TikTok upload redirected HTTP "+up.status+" to "+up.headers.get("location"));
 }
 if(![200,201,206].includes(up.status)){
  let statusAfter=null;try{statusAfter=await tiktokPublishStatus(data.data.publish_id);}catch(e){statusAfter={error:e.message};}
  console.log("TIKTOK status after upload failure",JSON.stringify(statusAfter));
  throw new Error("TikTok upload failed HTTP "+up.status+(upText?" — "+upText.slice(0,220):""));
 }
 await sleep(2500);
 let status=null;try{status=await tiktokPublishStatus(data.data.publish_id);}catch(e){status={status:"unknown",error:e.message};}
 return {publish_id:data.data.publish_id,privacy_level:privacyLevel,video_size:size,status,creator};
}

const pump=worker(async(method,path,payload)=>{
 const response=await wp(method,path,payload);
 if(method==="POST"&&path==="/reel-maker/render-worker/claim"){
  const job=response?.data?.job;
  if(job&&await isGenericArchiveJob(job)){
   job.category="fuoconero";
   for(const plan of Object.values(job.plans||{})){
    plan.category="fuoconero";plan.category_label="FUOCONERO";
   }
   console.log("RENDER universal Fuoconero archive",job.render_job_id);
  }
 }
 return response;
},{
 getTelegramChatId:async()=>process.env.FNS_TELEGRAM_CHAT_ID||telegramKnownChatId||await telegramChatId()||null,
 afterRender:async(job,readyOutput)=>{
  const recoverId=Number(process.env.FNS_RECOVER_POST_ID||0);
  if(process.env.FNS_RECOVER_AUTO_PUBLISH!=="1"||!recoverId||Number(job?.post_id)!==recoverId)return;
  const st=await autoState(),doneKey="recovery_published_"+recoverId;
  if(st[doneKey]){console.log("RECOVERY publish already completed",recoverId);return;}
  const post=await publishedPostById(recoverId);if(!post)throw new Error("recovery article unavailable");
  const category=publicationCategory(post),pub=autoPublicationMeta(post,category);
  const reelId=findDriveFileId(readyOutput,"reel");if(!reelId)throw new Error("recovery reel output unavailable");
  await telegramNotify("🚀 Fuoconero Social\nReel rigenerato. Pubblico ora: "+pub.title);
  await executeScheduledPublication({
   id:"recovery-"+job.render_job_id,
   attempt_id:"recovery-"+job.render_job_id+"-"+Date.now(),
   render_job_id:job.render_job_id,
   publish_at:new Date().toISOString(),
   post_id:recoverId,article_url:pub.article_url,title:pub.title,caption:pub.caption,facebook_caption:pub.facebook_caption,
   reel:{targets:["ig_reel","fb_reel","youtube_short"]},
   story:false,
   youtube_privacy:"public",made_for_kids:"no",synthetic_media:"no"
  });
  st[doneKey]=true;st["recovery_published_job_"+recoverId]=job.render_job_id;await saveAutoState(st);
  await telegramNotify("✅ Fuoconero Social\nReel pubblicato: "+pub.title);
 }
});
const server=http.createServer(async(req,res)=>{
 try{
  const u=new URL(req.url,"http://localhost");
  if(req.method==="GET"&&u.pathname==="/oauth/suno/callback"){
   const reply=(status,message)=>{res.writeHead(status,{"content-type":"text/plain; charset=utf-8","cache-control":"no-store","referrer-policy":"no-referrer","x-content-type-options":"nosniff","content-security-policy":"default-src 'none'"});res.end(message);};
   if(process.env.FNS_SUNO_OAUTH_PILOT!=="1"||!process.env.FNS_TELEGRAM_CHAT_ID)return reply(404,"Non disponibile.");
   try{
    if(u.searchParams.has("error")){
     const e=u.searchParams.get("error");
     const reason=["access_denied","invalid_request","invalid_scope","unauthorized_client","unsupported_response_type","server_error","temporarily_unavailable","login_required","consent_required"].includes(e)?e:"provider_error";
     console.warn("SUNO OAuth callback rejected:",reason);
     return reply(400,"Autorizzazione Suno non completata ("+reason+"). Riparti da Telegram.");
    }
    const pilot=createSunoPilot({redis:redisState,secret:process.env.FNS_SECRET});
    await pilot.complete({state:u.searchParams.get("state"),code:u.searchParams.get("code")});
    return reply(200,"Collegamento Suno salvato. Torna su Telegram e invia /suno_check per il profilo di lettura oppure /suno_poetry_check per i permessi poesie. Nessuna generazione è stata avviata.");
   }catch(e){
    const message=String(e?.message||"");
    const reason=/^Suno HTTP [1-5][0-9]{2}$/.test(message)?message:
     ["Invalid callback","Expired or used authorization","Suno OAuth busy","Invalid token response","Unexpected OAuth permission","Offline token unavailable","Redis required for OAuth","OAuth storage unavailable"].includes(message)?message:"internal_error";
    console.warn("SUNO OAuth callback failed:",reason);
    return reply(400,"Autorizzazione Suno non completata ("+reason+"). Riparti da Telegram.");
   }
  }
  if(req.method==="GET"&&u.pathname==="/oauth/tiktok"){
   const key=process.env.TIKTOK_CLIENT_KEY,secret=process.env.TIKTOK_CLIENT_SECRET;
   if(!key||!secret)return html(res,503,"TikTok non configurato","Mancano le credenziali TikTok sul server.");
   const reset=u.searchParams.get("reset")==="1";
   if(reset){
    try{
     const st=await autoState();
     delete st.tiktok_oauth;
     await saveAutoState(st);
     console.log("TIKTOK OAuth reset requested");
    }catch(e){console.warn("TIKTOK OAuth reset failed",e.message);}
   }
   const state=crypto.randomBytes(24).toString("hex");
   const authUrl=new URL("https://www.tiktok.com/v2/auth/authorize/");
   authUrl.searchParams.set("client_key",key);
   authUrl.searchParams.set("response_type","code");
   authUrl.searchParams.set("scope","user.info.basic,video.publish,video.upload,video.list");
   authUrl.searchParams.set("redirect_uri",TIKTOK_REDIRECT_URI);
   authUrl.searchParams.set("state",state);
   if(reset)authUrl.searchParams.set("disable_auto_auth","1");
   const cookies=["tiktok_oauth_state="+encodeURIComponent(state)+"; Path=/; HttpOnly; Secure; SameSite=Lax; Max-Age=600"];
   if(reset)cookies.push("tiktok_admin_session=; Path=/; HttpOnly; Secure; SameSite=Lax; Max-Age=0");
   res.writeHead(302,{location:authUrl.toString(),"set-cookie":cookies,"cache-control":"no-store"});
   return res.end();
  }
  if(req.method==="GET"&&u.pathname==="/oauth/callback"){
   try{
    const state=u.searchParams.get("state")||"",expected=cookieValue(req,"tiktok_oauth_state");
    if(!state||!expected||state!==expected)return html(res,400,"Collegamento TikTok non riuscito","Controllo di sicurezza OAuth non valido. Riapri il collegamento TikTok e riprova.");
    if(u.searchParams.get("error"))return html(res,400,"Autorizzazione TikTok annullata",String(u.searchParams.get("error_description")||u.searchParams.get("error")));
    const code=u.searchParams.get("code");if(!code)return html(res,400,"Collegamento TikTok non riuscito","TikTok non ha restituito il codice di autorizzazione.");
    const form=new URLSearchParams({client_key:process.env.TIKTOK_CLIENT_KEY||"",client_secret:process.env.TIKTOK_CLIENT_SECRET||"",code,grant_type:"authorization_code",redirect_uri:TIKTOK_REDIRECT_URI});
    const tr=await fetch("https://open.tiktokapis.com/v2/oauth/token/",{method:"POST",headers:{"content-type":"application/x-www-form-urlencoded","cache-control":"no-cache"},body:form,signal:AbortSignal.timeout(30000)});
    const td=await tr.json();
    if(!tr.ok||!td?.access_token)throw new Error(td?.error_description||td?.error||("HTTP "+tr.status));
    await saveTikTokOauth(td);
    const creator=await tiktokCreatorInfo();
    console.log("TIKTOK OAuth connected",creator?.creator_username||creator?.creator_nickname||"creator",td.scope||"");
    res.setHeader("set-cookie",["tiktok_oauth_state=; Path=/; HttpOnly; Secure; SameSite=Lax; Max-Age=0","tiktok_admin_session="+encodeURIComponent(tiktokAdminCookie(td.open_id||""))+"; Path=/; HttpOnly; Secure; SameSite=Lax; Max-Age=86400"]);
    return html(res,200,"TikTok collegato ✅","Fuoconero Social è ora autorizzato sul tuo account TikTok. <a href=\"/tiktok/test\">Apri il test di pubblicazione</a>.");
   }catch(e){console.error("TIKTOK OAuth callback failed",e.message);return html(res,500,"Collegamento TikTok non riuscito","Errore durante l'autorizzazione. Controlla i log del bridge e riprova.");}
  }
  if(req.method==="GET"&&u.pathname==="/oauth/tiktok/status"){
   try{
    const st=await autoState(),tok=st?.tiktok_oauth||null;
    if(!tok?.refresh_token)return json(res,200,{configured:!!(process.env.TIKTOK_CLIENT_KEY&&process.env.TIKTOK_CLIENT_SECRET),connected:false});
    const creator=await tiktokCreatorInfo();
    return json(res,200,{configured:true,connected:true,scope:tok.scope||"",creator:{username:creator?.creator_username||null,nickname:creator?.creator_nickname||null,privacy_level_options:creator?.privacy_level_options||[]}});
   }catch(e){return json(res,200,{configured:!!(process.env.TIKTOK_CLIENT_KEY&&process.env.TIKTOK_CLIENT_SECRET),connected:false,error:e.message});}
  }
  if(req.method==="GET"&&u.pathname==="/tiktok/test"){
   const st=await autoState();
   if(!isTikTokAdmin(req,st))return html(res,403,"Accesso negato","Ricollega TikTok da /oauth/tiktok per aprire questa pagina.");
   try{
    const creator=await tiktokCreatorInfo();
    const nickname=String(creator?.creator_nickname||creator?.creator_username||"Account TikTok").replace(/[<>&"]/g,"");
    const username=String(creator?.creator_username||"").replace(/[<>&"]/g,"");
    const options=Array.isArray(creator?.privacy_level_options)?creator.privacy_level_options:[];
    const optHtml=['<option value="">— Seleziona manualmente —</option>',...options.map(v=>'<option value="'+v+'">'+v+'</option>')].join("");
    const accountLooksPrivate=!options.includes("PUBLIC_TO_EVERYONE");
    const blocked=creator?.creator_username?false:true;
    res.writeHead(200,{"content-type":"text/html; charset=utf-8","cache-control":"no-store"});
    return res.end(`<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Test TikTok</title>
<style>body{font-family:system-ui;max-width:860px;margin:42px auto;padding:0 20px;line-height:1.45}label{display:block;margin:14px 0 6px}input[type=text],textarea,select{width:100%;box-sizing:border-box;padding:9px}textarea{height:110px}.box{border:1px solid #ddd;border-radius:10px;padding:16px;margin:16px 0}.muted{color:#666}.warn{background:#fff7dc;border:1px solid #e6c55a;padding:12px;border-radius:8px}.ok{background:#edf9ef;border:1px solid #8fd19e;padding:12px;border-radius:8px}iframe{width:100%;height:380px;border:1px solid #ddd;border-radius:8px}.row{display:flex;gap:18px;flex-wrap:wrap}.row label{display:inline-block;margin:6px 0}button{padding:10px 16px;font-weight:700}</style></head><body>
<h1>Test pubblicazione TikTok</h1>
<div class="box"><b>Account:</b> ${nickname}${username?" (@"+username+")":""}<br><b>Durata massima video:</b> ${creator?.max_video_post_duration_sec??"?"} s</div>
${accountLooksPrivate?'<div class="ok">✅ L’account risulta privato secondo le opzioni restituite da TikTok.</div>':'<div class="warn">⚠️ Il tuo account risulta pubblico. Per un client non auditato TikTok richiede un account privato e il post deve essere SELF_ONLY.</div>'}
<p class="muted">Questa pagina ricarica sempre le informazioni più recenti del creator prima del test.</p>
<form method="post" action="/tiktok/test" onsubmit="return confirm('Confermi di voler inviare questo video a TikTok come post privato di test?')">
<label>Link Google Drive MP4</label><input id="video_url" name="video_url" type="text" required oninput="previewDrive(this.value)">
<div class="box"><b>Anteprima</b><br><iframe id="preview" title="Anteprima video"></iframe></div>
<label>Caption / hashtag</label><textarea name="title" maxlength="2200">#Fuoconero test API TikTok</textarea>
<label>Privacy</label><select name="privacy_level" required>${optHtml}</select>
<div class="box"><b>Interazioni</b><p class="muted">Nessuna è attiva per impostazione predefinita.</p>
<div class="row">
<label><input type="checkbox" name="allow_comment" value="1" ${creator?.comment_disabled?"disabled":""}> Consenti commenti ${creator?.comment_disabled?"(disabilitati dal tuo account)":""}</label>
<label><input type="checkbox" name="allow_duet" value="1" ${creator?.duet_disabled?"disabled":""}> Consenti Duet ${creator?.duet_disabled?"(non disponibile)":""}</label>
<label><input type="checkbox" name="allow_stitch" value="1" ${creator?.stitch_disabled?"disabled":""}> Consenti Stitch ${creator?.stitch_disabled?"(non disponibile)":""}</label>
</div></div>
<div class="box"><b>Contenuto commerciale</b><p class="muted">Lascia tutto spento se il video non promuove un’attività, un prodotto o un marchio.</p>
<label><input type="checkbox" id="commercial" onchange="document.getElementById('commercial_opts').style.display=this.checked?'block':'none'"> Questo contenuto promuove me, un brand, un prodotto o un servizio</label>
<div id="commercial_opts" style="display:none">
<label><input type="checkbox" name="brand_organic" value="1"> Il mio brand / la mia attività <span class="muted">(etichetta “Promotional content”)</span></label>
<label><input type="checkbox" name="brand_content" value="1"> Brand o terza parte <span class="muted">(etichetta “Paid partnership”)</span></label>
</div></div>
<div class="box"><label><input type="checkbox" name="music_consent" value="1" required> By posting, you agree to TikTok's Music Usage Confirmation</label></div>
<button type="submit" ${blocked?"disabled":""}>Pubblica test privato</button>
</form>
<script>
function previewDrive(v){const m=v.match(/\\/file\\/d\\/([^/]+)/)||v.match(/[?&]id=([^&]+)/);document.getElementById('preview').src=m?'https://drive.google.com/file/d/'+m[1]+'/preview':'';}
</script></body></html>`);
   }catch(e){console.error("TIKTOK test page failed",e.message);return html(res,500,"Pagina test TikTok non disponibile",String(e.message).replace(/</g,"&lt;"));}
  }
  if(req.method==="POST"&&u.pathname==="/tiktok/test"){
   const st=await autoState();
   if(!isTikTokAdmin(req,st))return html(res,403,"Accesso negato","Ricollega TikTok e riprova.");
   try{
    const raw=await body(req),form=new URLSearchParams(raw);
    const result=await tiktokDirectPostFromUrl({
     videoUrl:form.get("video_url")||"",
     title:form.get("title")||"",
     privacyLevel:form.get("privacy_level")||"",
     allowComment:form.get("allow_comment")==="1",
     allowDuet:form.get("allow_duet")==="1",
     allowStitch:form.get("allow_stitch")==="1",
     brandOrganic:form.get("brand_organic")==="1",
     brandContent:form.get("brand_content")==="1",
     musicConsent:form.get("music_consent")==="1"
    });
    return html(res,200,"Test TikTok inviato ✅","Publish ID: <code>"+result.publish_id+"</code><br>Privacy: <b>"+result.privacy_level+"</b><br>Stato iniziale: <pre>"+JSON.stringify(result.status,null,2).replace(/</g,"&lt;")+"</pre>");
   }catch(e){console.error("TIKTOK test publish failed",e.message);return html(res,500,"Test TikTok non riuscito",String(e.message).replace(/</g,"&lt;"));}
  }
  if(req.method==="GET"&&u.pathname==="/tiktok/status"){
   const publishId=u.searchParams.get("publish_id")||"";
   if(!publishId)return html(res,400,"Publish ID mancante","Aggiungi ?publish_id=... all'URL.");
   try{
    const status=await tiktokPublishStatus(publishId);
    const safe=JSON.stringify(status,null,2).replace(/</g,"&lt;");
    return html(res,200,"Stato pubblicazione TikTok","<p>Publish ID: <code>"+publishId.replace(/</g,"&lt;")+"</code></p><pre>"+safe+"</pre>");
   }catch(e){
    console.error("TIKTOK status page failed",publishId,e.message);
    return html(res,500,"Controllo stato TikTok non riuscito",String(e.message).replace(/</g,"&lt;"));
   }
  }
  if(req.method==="GET"&&u.pathname==="/health"){void pump();void bufferPublisher.poll().catch(e=>console.warn("BUFFER status failed",e.message));return json(res,200,{ok:true,service:"fuoconero-social-bridge",version:"0.4.29",mode:"authenticated-remote-render"});}
  if(u.search) return json(res,400,{error:"query_not_allowed"});
  const renderPath=/^\/reel-maker\/(?:render-jobs(?:\/[a-f0-9-]{36}(?:\/output)?)?|presets|article\/[0-9]+)$/.test(u.pathname);
  if(renderPath && ((req.method==="POST"&&u.pathname==="/reel-maker/render-jobs")||(req.method==="GET"&&u.pathname!=="/reel-maker/render-jobs"))){
   const raw=req.method==="POST"?await body(req):"";const x=await forward(req,u.pathname,raw);json(res,x.status,x.data);if(x.status>=200&&x.status<300)void pump();return;
  }
  if(req.method==="GET"&&u.pathname==="/capabilities"){const x=await forward(req,"/capabilities","");return json(res,x.status,x.data);}
  if(req.method==="POST"&&u.pathname==="/storage/drive"){const raw=await body(req);const x=await forward(req,"/storage/drive",raw);return json(res,x.status,x.data);}
  if(req.method==="POST"&&u.pathname==="/prepare"){const raw=await body(req);const x=await forward(req,"/prepare",raw);return json(res,x.status,x.data);}
  const m=u.pathname.match(/^\/jobs\/([^/]+)$/);
  if(req.method==="GET"&&m){const x=await forward(req,"/jobs/"+encodeURIComponent(m[1]),"");return json(res,x.status,x.data);}
  return json(res,404,{error:"not_found"});
 }catch(e){return json(res,500,{error:"bridge_error",message:e.message});}
});
for(const signal of ['SIGTERM','SIGINT']){
 process.on(signal,()=>{console.warn('PROCESS signal',signal,'— active render will be recovered from durable job state');});
}
server.listen(PORT,()=>{
 console.log("Fuoconero Social Bridge listening on",PORT);
 void verifySunoApi();
 void pump();
 setTimeout(()=>void autoReelTick(),15000);
 runCommand().catch(e=>console.error("COMMAND error",e.message));
 // One-time preview repair authorized by the owner; never authorize publication.
 setTimeout(async()=>{
  const requestId="fuoconero-correction-10811-editorial-names-v1";
  try{
   const st=await autoState();if(st[requestId])return;
   const chat=process.env.FNS_TELEGRAM_CHAT_ID||await telegramChatId();
   if(!chat){console.warn("PRESS correction missing Telegram chat");return;}
   const job=await telegramCorrectionRender(10811,"24aeb16e-c29d-4d69-822c-c2268dc0f10b",chat,"normalize",null,"",requestId);
   if(!job)throw new Error("missing correction job id");
   const fresh=await autoState();fresh[requestId]=job;await saveAutoState(fresh);
   console.log("PRESS correction preview queued",job);
  }catch(e){console.warn("PRESS correction preview failed",e.message);}
 },30000);
 if(process.env.FNS_POETRY_INBOX_KEY)void editorialInboxTick();
 else importEditorialReview().catch(()=>console.warn("POETRY_REVIEW import failed; no automatic retry or publication"));
 setTimeout(()=>void editorialDiscoveryTick(),60000);
});


let bufferBacklogBusy=false;
async function bufferBacklogTick(){
 if(!bufferPublisher.configured||bufferBacklogBusy)return;
 bufferBacklogBusy=true;let r,lock;
 const listKey="fuoconero:buffer:backlog:queue:v1",lockKey="fuoconero:buffer:backlog:lock:v1";
 try{
  r=redisState();if(!r)return;if(r.status==="wait")await r.connect();
  if(!(await r.llen(listKey)))return;
  lock=crypto.randomUUID();if(!(await r.set(lockKey,lock,"NX","EX",600)))return;
  const next=Number(await r.get("fuoconero:buffer:backlog:next_due:v1"))||0;if(next>Date.now()+8*3600000)return;
  const queued=await bufferPublisher.queueInfo();
  const capacity=Math.max(0,8-queued.length);
  const step=3600000,offset=0;
  let due=Math.max(Math.ceil((Date.now()+5*60000-offset)/step)*step+offset,Number(await r.get("fuoconero:buffer:backlog:next_due:v1"))||0,...queued.map(x=>(Date.parse(x.dueAt)||0)+step));
  let submitted=0;
  for(let n=0;n<capacity;n++){
   const raw=await r.lindex(listKey,0);if(!raw)break;const item=JSON.parse(raw);
   try{
    const result=await bufferPublisher.publish({renderJobId:item.render,videoUrl:"https://drive.usercontent.google.com/download?id="+encodeURIComponent(item.file)+"&export=download&confirm=t",text:item.caption,mode:"customScheduled",dueAt:new Date(due).toISOString(),aiGenerated:item.aiGenerated===true});
    if(result.existing&&["uncertain","submitting"].includes(result.status)){
     await r.rpush("fuoconero:buffer:backlog:review:v1",raw);
     console.warn("BUFFER BACKLOG requires manual review",item.render,result.status);
    }else if(!result.existing){
     due+=step;await r.set("fuoconero:buffer:backlog:next_due:v1",String(due));submitted++;
     console.log("BUFFER BACKLOG scheduled",JSON.stringify({render:item.render,title:item.title,postId:result.postId,dueAt:result.dueAt,status:result.status}));
    }
    await r.lpop(listKey);
   }catch(e){
    await r.rpush("fuoconero:buffer:backlog:review:v1",raw);await r.lpop(listKey);
    console.warn("BUFFER BACKLOG stopped",item.render,e.message);break;
   }
  }
  console.log("BUFFER BACKLOG queue",JSON.stringify({submitted,remaining:await r.llen(listKey),review:await r.llen("fuoconero:buffer:backlog:review:v1")}));
 }catch(e){console.warn("BUFFER BACKLOG feeder failed",e.message);}
 finally{
  if(r&&lock)try{await r.eval("if redis.call('get',KEYS[1]) == ARGV[1] then return redis.call('del',KEYS[1]) else return 0 end",1,lockKey,lock);}catch{}
  bufferBacklogBusy=false;
 }
}
setInterval(()=>void bufferBacklogTick(),5*60*1000).unref();
setTimeout(()=>void bufferBacklogTick(),45000);

let threadsBacklogBusy=false;
async function threadsBacklogTick(){
 // Legacy backlog consists of video reels. Keep it in Redis without posting it to the text-only Threads channel.
 if(true)return;
 if(!threadsPublisher.configured||threadsBacklogBusy)return;
 threadsBacklogBusy=true;let r,lock;
 const listKey="fuoconero:buffer:threads:backlog:queue:v1",lockKey="fuoconero:buffer:threads:backlog:lock:v1";
 try{
  r=redisState();if(!r)return;if(r.status==="wait")await r.connect();
  if(!(await r.llen(listKey)))return;
  lock=crypto.randomUUID();if(!(await r.set(lockKey,lock,"NX","EX",600)))return;
  const next=Number(await r.get("fuoconero:buffer:threads:backlog:next_due:v1"))||0;if(next>Date.now()+8*3600000)return;
  const queued=await threadsPublisher.queueInfo();
  const capacity=Math.max(0,8-queued.length);
  const step=3600000,offset=0;
  let due=Math.max(Math.ceil((Date.now()+5*60000-offset)/step)*step+offset,Number(await r.get("fuoconero:buffer:threads:backlog:next_due:v1"))||0,...queued.map(x=>(Date.parse(x.dueAt)||0)+step));
  let submitted=0;
  for(let n=0;n<capacity;n++){
   const raw=await r.lindex(listKey,0);if(!raw)break;const item=JSON.parse(raw);
   try{
    const result=await threadsPublisher.publish({renderJobId:item.render,videoUrl:"https://drive.usercontent.google.com/download?id="+encodeURIComponent(item.file)+"&export=download&confirm=t",text:item.caption,mode:"customScheduled",dueAt:new Date(due).toISOString(),aiGenerated:item.aiGenerated===true});
    if(result.existing&&["uncertain","submitting"].includes(result.status)){
     await r.rpush("fuoconero:buffer:threads:backlog:review:v1",raw);
     console.warn("THREADS BACKLOG requires manual review",item.render,result.status);
    }else if(!result.existing){
     due+=step;await r.set("fuoconero:buffer:threads:backlog:next_due:v1",String(due));submitted++;
     console.log("THREADS BACKLOG scheduled",JSON.stringify({render:item.render,title:item.title,postId:result.postId,dueAt:result.dueAt,status:result.status}));
    }
    await r.lpop(listKey);
   }catch(e){
    await r.rpush("fuoconero:buffer:threads:backlog:review:v1",raw);await r.lpop(listKey);
    console.warn("THREADS BACKLOG stopped",item.render,e.message);break;
   }
  }
  console.log("THREADS BACKLOG queue",JSON.stringify({submitted,remaining:await r.llen(listKey),review:await r.llen("fuoconero:buffer:threads:backlog:review:v1")}));
 }catch(e){console.warn("THREADS BACKLOG feeder failed",e.message);}
 finally{
  if(r&&lock)try{await r.eval("if redis.call('get',KEYS[1]) == ARGV[1] then return redis.call('del',KEYS[1]) else return 0 end",1,lockKey,lock);}catch{}
  threadsBacklogBusy=false;
 }
}
setInterval(()=>void threadsBacklogTick(),5*60*1000).unref();
setTimeout(()=>void threadsBacklogTick(),45000);
