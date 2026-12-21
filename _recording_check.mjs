import fs from 'node:fs';
const env={};
for(const raw of fs.readFileSync('.env','utf8').split(/\r?\n/)){
  const m=raw.match(/^\s*([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(.*)\s*$/);
  if(!m||raw.trim().startsWith('#'))continue;
  env[m[1]]=m[2].replace(/^"(.*)"$/,'$1').replace(/^'(.*)'$/,'$1').trim();
}
const SB=env.SUPABASE_URL.replace(/\/+$/,'');
const H={apikey:env.SUPABASE_API_KEY,Authorization:`Bearer ${env.SUPABASE_API_KEY}`,'Content-Type':'application/json'};
async function sb(table,q){const r=await fetch(`${SB}/rest/v1/${table}?${q}`,{headers:H});if(!r.ok)throw new Error(`${table} ${r.status} ${(await r.text()).slice(0,200)}`);return r.json();}
async function probe(base,path,ms=15000){const c=new AbortController();const t=setTimeout(()=>c.abort(),ms);const t0=Date.now();try{const r=await fetch(base+path,{signal:c.signal,headers:{'User-Agent':'rec-check'}});const txt=await r.text();clearTimeout(t);let j=null;try{j=JSON.parse(txt)}catch{}return{ok:r.ok,status:r.status,ms:Date.now()-t0,json:j,body:txt}}catch(e){clearTimeout(t);return{ok:false,status:0,ms:Date.now()-t0,err:(e.cause?.message||e.message).slice(0,120)}}}
const nodes=await sb('nodes','select=node_id,status,current_load,last_heartbeat,web_url&order=node_id.asc');
const assigns=await sb('channel_assignments','select=username,site,assigned_node,status,is_live,last_heartbeat,live_checked_at&order=assigned_node.asc,username.asc&limit=5000');
const now=Date.now();
const recByNode={};
for(const a of assigns){if(a.status==='recording'||a.status==='claimed'){(recByNode[a.assigned_node]||=[]).push(a)}}
console.log(`CHECK_AT ${new Date().toISOString()}`);
console.log(`nodes_total=${nodes.length} assigns_total=${assigns.length} recording_or_claimed=${assigns.filter(a=>['recording','claimed'].includes(a.status)).length}`);
for(const n of nodes){
  const mine=(recByNode[n.node_id]||[]);
  const rec=mine.filter(a=>a.status==='recording');
  const claimed=mine.filter(a=>a.status==='claimed');
  const live=rec.filter(a=>a.is_live);
  const fresh=rec.filter(a=>a.last_heartbeat&&(now-Date.parse(a.last_heartbeat))<120000);
  console.log(`\nNODE ${n.node_id} status=${n.status} load=${n.current_load} hb_age_min=${n.last_heartbeat?Math.round((now-Date.parse(n.last_heartbeat))/60000):'never'} tunnel=${n.web_url?'yes':'NO'}`);
  console.log(`  DB recording=${rec.length} (is_live_true=${live.length} is_live_false=${rec.length-live.length} fresh_hb<2m=${fresh.length}) claimed=${claimed.length}`);
  if(rec.length) console.log(`  recording_usernames=${rec.map(a=>`${a.username}${a.is_live?'':'(not_live)'}`).join(', ')}`);
  if(!n.web_url){console.log('  TUNNEL none - cannot probe live runtime'); continue;}
  const base=n.web_url.replace(/\/+$/,'');
  const [pool,orphans,files,logs]=await Promise.all([probe(base,'/api/pool'),probe(base,'/api/orphans'),probe(base,'/api/files'),probe(base,'/api/logs?after=0')]);
  if(pool.ok&&pool.json){
    const minePool=(pool.json.assignments||[]).filter(a=>a.assigned_node===n.node_id);
    const recP=minePool.filter(a=>a.status==='recording');
    const paused=recP.filter(a=>a.paused);
    const upload=recP.filter(a=>a.uploading);
    const pend=recP.filter(a=>a.pending);
    console.log(`  /api/pool mode=${pool.json.mode} mine=${minePool.length} recording=${recP.length} paused=${paused.length}${paused.length?` [${paused.map(a=>a.username+':'+(a.pause_reason||'?')).join(', ')}]`:''} uploading=${upload.length} pending=${pend.length}`);
  } else console.log(`  /api/pool FAIL ${pool.status} ${pool.err||''}`);
  if(orphans.ok&&orphans.json){
    const list=Array.isArray(orphans.json)?orphans.json:(orphans.json.orphans||orphans.json.files||[]);
    const zero=list.filter(f=>(f.size??f.Size??0)===0);
    console.log(`  /api/orphans total=${list.length} zeroByte=${zero.length}`);
    for(const z of zero.slice(0,15)) console.log(`    0B ${z.filename||z.path||z.name||'?'} age=${z.age||z.Age||'?'} mtime=${z.modified_at||z.mtime||z.ModTime||''}`);
    const nonZero=list.filter(f=>(f.size??f.Size??0)>0);
    if(nonZero.length) console.log(`    nonzero sample: ${nonZero.slice(0,3).map(f=>`${f.filename||f.path||'?'} ${Math.round((f.size||f.Size)/1024)}KB`).join(' | ')}`);
  } else console.log(`  /api/orphans FAIL ${orphans.status} ${orphans.err||''}`);
  if(files.ok&&files.json){
    let arr=Array.isArray(files.json)?files.json:(files.json.files||files.json.videos||[]);
    console.log(`  /api/files count=${arr.length} sample=${JSON.stringify(arr[0]||{}).slice(0,300)}`);
  } else console.log(`  /api/files FAIL ${files.status} ${files.err||''} body=${(files.body||'').slice(0,120)}`);
  if(logs.ok&&logs.json){
    const lines=(logs.json.lines||[]).map(l=>typeof l==='string'?l:`${l.line||''}`);
    const recent=[...lines].slice(-400);
    const recLines=recent.filter(l=>/\brecording\b/i.test(l)&&!/api\/logs/i.test(l));
    const liveLines=recent.filter(l=>/session|started recording|downloading|segment/i.test(l));
    console.log(`  /api/logs total=${logs.json.total??lines.length} recent400: recording_lines=${recLines.length} session/seg_lines=${liveLines.length}`);
    for(const l of [...recLines,...liveLines].slice(-4)) console.log(`    L ${l.slice(0,180)}`);
  } else console.log(`  /api/logs FAIL ${logs.status} ${logs.err||''}`);
}
