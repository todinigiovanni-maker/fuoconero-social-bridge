import test from "node:test";
import assert from "node:assert/strict";
import {poetryRenderAudio,POETRY_SIGNATURE_URL,LAST_SCRATCH_URL} from "../poetry-render-audio.js";
test("poetry social soundtrack is independent of individual recording",()=>{
 assert.equal(poetryRenderAudio(22,"poesie").url,POETRY_SIGNATURE_URL);
 assert.equal(poetryRenderAudio(22,"poesie").source,"poetry_signature");
 assert.equal(poetryRenderAudio(22,"",[{preset:{id:"poesia"}}]).url,POETRY_SIGNATURE_URL);
});
test("Graffio always uses its approved original recording",()=>{
 assert.equal(poetryRenderAudio(10770,"poesie").url,LAST_SCRATCH_URL);
 assert.equal(poetryRenderAudio(10770,"").source,"poetry_audio");
});
test("non poetry categories preserve existing music handling",()=>{
 for(const category of ["canzoni","dossier","animale","fisicamente",""])assert.equal(poetryRenderAudio(22,category),null);
});
