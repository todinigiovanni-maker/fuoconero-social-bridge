import test from 'node:test';
import assert from 'node:assert/strict';
import {createBufferPublisher,tiktokPoetryText} from '../buffer-publisher.js';

const renderJobId='00000000-0000-4000-8000-000000000001';
const videoUrl='https://drive.usercontent.google.com/download?id=approved-file&export=download&confirm=t';
const caption='Terre Fredde…\n\nDopo tutta la strada,\ni caselli,\n\nGiovanni Todini – Fuoconero\n\nhttps://fuoconero.com/2009/11/13/terre-fredde/\n\n#Fuoconero #Poesie #PoesiaItaliana';
function metadata(overrides={}){return {schema:'fns-poetry-tiktok-v1',category_id:14831,render_job_id:renderJobId,drive_file_id:'approved-file',sha256:'a'.repeat(64),status:'ready',caption,caption_utf16_units:caption.length,requires_full_text_video:false,full_text_video_verified:false,...overrides};}
function setup(){
 const records=new Map(),calls=[];
 const redis={status:'ready',async set(k,v,nx){if(nx==='NX'&&records.has(k))return null;records.set(k,v);return 'OK';},async get(k){return records.get(k);},async sadd(){}};
 const publisher=createBufferPublisher({redis:()=>redis,notify:async()=>{},env:{BUFFER_API_KEY:'test',BUFFER_TIKTOK_CHANNEL_ID:'test-channel'},fetchFn:async(url,options)=>{calls.push(JSON.parse(options.body));return {ok:true,json:async()=>({data:{createPost:{post:{id:'test-post',status:'sending'}}}})};}});
 return {publisher,calls,records};
}
test('full caption reaches Buffer intact and concurrent retries submit once',async()=>{
 const s=setup();const input={renderJobId,videoUrl,text:'Old short caption',poetry:metadata()};
 await Promise.all([s.publisher.publish(input),s.publisher.publish(input)]);
 assert.equal(s.calls.length,1);assert.equal(s.calls[0].variables.input.text,caption);
 assert.equal(s.calls[0].variables.input.assets[0].video.url,videoUrl);
 await s.publisher.publish(input);assert.equal(s.calls.length,1);
});
test('long poem requires confirmed full text in the video',async()=>{
 const s=setup();const base={renderJobId,videoUrl,text:'Old caption'};
 await assert.rejects(s.publisher.publish({...base,poetry:metadata({requires_full_text_video:true})}),/poesia completa/);
 assert.equal(s.calls.length,0);assert.equal(s.records.size,0);
 const short='Testo integrale nel video.\n\nGiovanni Todini – Fuoconero';
 await s.publisher.publish({...base,poetry:metadata({requires_full_text_video:true,full_text_video_verified:true,caption:short,caption_utf16_units:short.length})});
 assert.equal(s.calls[0].variables.input.text,short);
});
test('incomplete old output blocks before any Buffer claim or API call',async()=>{
 const s=setup();await assert.rejects(s.publisher.publish({renderJobId,videoUrl,poetry:metadata({status:'blocked',reason:'Nuova anteprima richiesta'})}),/Nuova anteprima/);
 assert.equal(s.calls.length,0);assert.equal(s.records.size,0);
});
test('UTF-16 caption overflow never truncates an emoji or a verse',()=>{
 const text='🔥'.repeat(1101);assert.equal([...text].length,1101);
 assert.throws(()=>tiktokPoetryText({renderJobId,videoUrl,poetry:metadata({caption:text,caption_utf16_units:text.length})}),/oltre il limite/);
});
test('mismatched render or Drive file never receives the poem caption',()=>{
 for(const changes of [{render_job_id:'other-render'},{drive_file_id:'other-file'}]){
  assert.throws(()=>tiktokPoetryText({renderJobId,videoUrl,poetry:metadata(changes)}),/non corrisponde/);
 }
});
test('other rubrics retain their existing caption',()=>{
 assert.equal(tiktokPoetryText({renderJobId,videoUrl,text:'Rubrica originale',poetry:null}),'Rubrica originale');
});
