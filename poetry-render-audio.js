// Shared render-only audio policy. Never use these URLs as the poem's blog player.
export const POETRY_SIGNATURE_URL="https://fuoconero.com/wp-content/uploads/2026/12/non-sono-un-poeta-sigla.mp3";
export const LAST_SCRATCH_POST=10770;
export const LAST_SCRATCH_URL="https://fuoconero.com/wp-content/uploads/2026/12/lultimo-graffio-recitazione.mp3";
export function poetryRenderAudio(postId,category,plans=[]){
 const id=Number(postId);
 if(id===LAST_SCRATCH_POST)return {url:LAST_SCRATCH_URL,source:"poetry_audio",audio_source:"approved_individual_recitation"};
 const isPoetry=String(category||"").trim().toLowerCase()==="poesie"||plans.some(p=>["poesia","poesie"].includes(String(p?.preset?.id||p?.preset?.slug||p?.preset||"").toLowerCase()));
 if(!isPoetry)return null;
 return {url:POETRY_SIGNATURE_URL,source:"poetry_signature",audio_source:"shared_poetry_signature"};
}
