// Route Instagram Stories through the owner's Telegram workflow when a real link is required.
const highlights = {poesie:"Poesie",animale:"Ani…MALE",fisicamente:"Fisica…MENTE",naturalmente:"Natural…MENTE",dossier:"Dossier",canzoni:"Musica",fuoconero:"Romanzo",mondo:"Il mondo visto dal nero","sala-stampa":"Sala stampa"};
export function planManualInstagramStory({enabled,targets,articleUrl,driveFileId,title,category}){
 const original=Array.isArray(targets)?targets:[];
 if(!enabled||!original.includes("ig_story"))return {targets:original,manual:false};
 let url;
 try{url=new URL(articleUrl);if(url.protocol!=="https:"||!["fuoconero.com","www.fuoconero.com"].includes(url.hostname)||url.username||url.password||url.pathname==="/")throw new Error();}catch{throw new Error("Story Instagram manuale: permalink dell'articolo non disponibile");}
 if(typeof driveFileId!=="string"||! /^[A-Za-z0-9_-]+$/.test(driveFileId))throw new Error("Story Instagram manuale: file Drive non disponibile");
 const preview="https://drive.google.com/file/d/"+encodeURIComponent(driveFileId)+"/view";
 const download="https://drive.google.com/uc?export=download&id="+encodeURIComponent(driveFileId);
 const highlight=highlights[category]||"Fuoconero";
 const message=["📱 Fuoconero — Story Instagram pronta","",String(title||"Fuoconero").slice(0,200),"","Scarica il video, apri Instagram → Storia → adesivi → Link e incolla questo indirizzo:",url.href,"","Testo adesivo: Leggi su Fuoconero","Raccolta in evidenza: "+highlight,"","Instagram non viene pubblicato automaticamente: aggiungi tu il link e pubblica. Il file resta su Drive."].join("\n");
 return {manual:true,targets:original.filter(t=>t!=="ig_story"),message,keyboard:[[{text:"📱 APRI STORY",url:preview},{text:"⬇️ SCARICA",url:download}],[{text:"🔗 APRI ARTICOLO",url:url.href}]]};
}
export async function notifyManualInstagramStory({redis,renderJobId,plan,notify}){
 if(!plan.manual)return false;
 if(!redis||!renderJobId)throw new Error("Story Instagram manuale: registro Redis non disponibile");
 if(redis.status==="wait")await redis.connect();
 const key="fns:manual-ig-story:v1:"+renderJobId;
 if(await redis.get(key)==="sent")return true;
 const claimed=await redis.set(key,"sending","EX",120,"NX");
 if(!claimed){if(await redis.get(key)==="sent")return true;throw new Error("Story Instagram manuale: notifica già in corso");}
 let sent=false;
 try{sent=await notify(plan.message,plan.keyboard);if(!sent)throw new Error("Story Instagram manuale: notifica Telegram non confermata");
 await redis.set(key,"sent","EX",90*86400);return true;
 }catch(e){if(!sent)await redis.del(key);throw e;}
}
