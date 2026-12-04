import crypto from "node:crypto";

export const REVIEW_KEY="fuoconero:poetry:editorial-review:v1";
export const normalizePoem=s=>String(s??"").normalize("NFC").replace(/\r\n?/g,"\n").split("\n").map(x=>x.trim()).join("\n").replace(/\n{3,}/g,"\n\n").trim();
export const poemDigest=s=>crypto.createHash("sha256").update(normalizePoem(s)).digest("hex");
export function parseReviewRequest(raw){
 const x=typeof raw==="string"?JSON.parse(raw):raw;
 if(!x||!Number.isSafeInteger(x.post_id)||x.post_id<1||!/^[a-f0-9]{12,32}$/.test(String(x.id||"")))throw new Error("Invalid review identifier");
 if(typeof x.original!=="string"||typeof x.proposed!=="string")throw new Error("Missing poem text");
 const original=normalizePoem(x.original),proposed=normalizePoem(x.proposed);
 if(original.length<20||proposed.length<20||original.length>5000||proposed.length>5000)throw new Error("Invalid poem length");
 return {id:x.id,post_id:x.post_id,original,proposed,original_hash:poemDigest(original),proposed_hash:poemDigest(proposed),reason:String(x.reason||"").trim().slice(0,600)};
}
export function reviewTransition(state,event){
 const s=structuredClone(state||{active:null,records:{}});
 s.records??={};
 const active=s.active?s.records[s.active]:null;
 if(event.type==="submit"){
  const p=event.proposal;
  if(s.records[p.id])return {state:s,result:"duplicate"};
  if(active){
   if(active.post_id!==p.post_id||!["changes_requested","feedback_received"].includes(active.status)||active.original_hash!==p.original_hash)return {state:s,result:"busy"};
   active.status="superseded";
  }
  s.records[p.id]={...p,status:"pending",sent:false,created_at:event.now};
  s.active=p.id;
  return {state:s,result:"submitted"};
 }
 const r=s.records[event.id];
 if(!r||s.active!==r.id)return {state:s,result:"stale"};
 if(event.type==="sent"){
  if(r.status!=="pending")return {state:s,result:"stale"};
  r.sent=true;return {state:s,result:"sent"};
 }
 if(event.type==="decide"){
  if(r.status!=="pending")return {state:s,result:"stale"};
  if(!["approved","kept","changes_requested"].includes(event.decision))return {state:s,result:"invalid"};
  r.status=event.decision;r.decided_at=event.now;return {state:s,result:r.status};
 }
 if(event.type==="feedback"){
  if(!["changes_requested","feedback_received"].includes(r.status))return {state:s,result:"stale"};
  const note=String(event.note||"").trim().slice(0,2000);
  if(!note)return {state:s,result:"invalid"};
  r.feedback=note;r.status="feedback_received";return {state:s,result:r.status};
 }
 if(event.type==="applied"){
  const expected=r.status==="approved"?r.proposed_hash:r.status==="kept"?r.original_hash:null;
  if(!expected||expected!==event.hash)return {state:s,result:"not_applied"};
  r.status="applied";r.applied_hash=expected;r.applied_at=event.now;s.active=null;
  return {state:s,result:"applied"};
 }
 return {state:s,result:"invalid"};
}
export function reviewGate(state,postId,poem){
 const hash=poemDigest(poem);
 const records=Object.values(state?.records||{}).filter(x=>x.post_id===Number(postId));
 const applied=records.find(x=>x.status==="applied"&&x.applied_hash===hash);
 if(applied)return {allow:true,id:applied.id,alreadyApplied:true};
 const active=state?.records?.[state?.active];
 if(!active)return {allow:false,reason:"needs_review"};
 if(active.post_id!==Number(postId))return {allow:false,reason:"another_review_pending"};
 const expected=active.status==="approved"?active.proposed_hash:active.status==="kept"?active.original_hash:null;
 if(expected&&expected===hash)return {allow:true,id:active.id,alreadyApplied:false};
 return {allow:false,reason:expected?"awaiting_wordpress_update":active.status};
}
export function reviewMessages(rec){
 const header="🖋️ Fuoconero — revisione poesia\n"+rec.title+"\nPost "+rec.post_id+" · "+rec.id+"\n"+rec.link+"\n\n"+(rec.reason?rec.reason+"\n\n":"")+"Versione proposta:";
 const chunks=[];let current=header;
 for(const line of rec.proposed.split("\n")){
  const pieces=Array.from(line.matchAll(/[\s\S]{1,2500}/gu),x=>x[0]);if(!pieces.length)pieces.push("");
  for(const p of pieces){if(current.length+p.length+1>3500){chunks.push(current);current="";}current+=(current?"\n":"")+p;}
 }
 if(current)chunks.push(current);
 chunks.push("Scegli per il testo appena letto. Nessun aggiornamento del blog o pubblicazione social viene eseguito da questi pulsanti.");
 return chunks;
}
export function reviewKeyboard(id){return [[{text:"✅ APPROVA TESTO",callback_data:"reviewtext:"+id+":approved"}],[{text:"✏️ RICHIEDI MODIFICHE",callback_data:"reviewtext:"+id+":changes_requested"}],[{text:"📜 MANTIENI ORIGINALE",callback_data:"reviewtext:"+id+":kept"}]];}
export async function reviewRead(redis){
 if(!redis)throw new Error("Redis required for editorial review");
 if(redis.status==="wait")await redis.connect();
 const raw=await redis.get(REVIEW_KEY);return raw?JSON.parse(raw):{active:null,records:{}};
}
export async function reviewWrite(redis,event){
 if(!redis)throw new Error("Redis required for editorial review");
 if(redis.status==="wait")await redis.connect();
 for(let i=0;i<8;i++){
  const raw=await redis.get(REVIEW_KEY);
  const old=raw?JSON.parse(raw):{active:null,records:{}};
  const {state,result}=reviewTransition(old,event);
  if(JSON.stringify(old)===JSON.stringify(state))return {state,result};
  const ok=await redis.eval("local v=redis.call('GET',KEYS[1]); if (v or '') ~= ARGV[1] then return 0 end; redis.call('SET',KEYS[1],ARGV[2]); return 1",1,REVIEW_KEY,raw||"",JSON.stringify(state));
  if(Number(ok)===1)return {state,result};
 }
 throw new Error("Editorial review state contention");
}
