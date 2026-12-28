// INK졸준위 – Supabase 연결부. 화면 코드(index.html)가 쓰는 db / assets / room / user 모양을 그대로 흉내 낸다.
(function(){
const C=window.INK_CONFIG||{};
const ready=!!(C.url&&C.anonKey&&window.supabase);
const sb=ready?window.supabase.createClient(C.url,C.anonKey,{auth:{persistSession:true,autoRefreshToken:true}}):null;
const BUCKET=C.bucket||'files';
const uuid=()=>(crypto.randomUUID?crypto.randomUUID():Date.now().toString(36)+Math.random().toString(36).slice(2)).replace(/[^A-Za-z0-9_-]/g,'');
const ls={get(k){try{return localStorage.getItem(k)}catch(e){return null}},set(k,v){try{localStorage.setItem(k,v)}catch(e){}}};
// 브라우저마다 고정된 사용자 id (닉네임과 연결)
let me=ls.get('ink.uid');if(!me){me='u'+uuid().slice(0,20);ls.set('ink.uid',me)}
const tab='t'+uuid().slice(0,12);

// ---------- db ----------
const store={};            // coll -> Map(id -> data)
const subs={};             // coll -> Set(cb)
const docSubs={};          // 'coll/id' -> Set(cb)
const loaded=new Set();
const snapOf=(id,data)=>({id,exists:data!==undefined,data:()=>data,metadata:{fromCache:false,hasPendingWrites:false}});
function emit(coll){
  const m=store[coll]||new Map();
  const docs=[...m.entries()].map(([id,d])=>snapOf(id,d));
  (subs[coll]||[]).forEach(cb=>{try{cb({docs,size:docs.length,empty:!docs.length,metadata:{fromCache:false,hasPendingWrites:false},docChanges:()=>[]})}catch(e){console.error(e)}});
  for(const [k,set] of Object.entries(docSubs)){const [c,id]=k.split('/');if(c!==coll)continue;set.forEach(cb=>{try{cb(snapOf(id,m.get(id)))}catch(e){console.error(e)}})}
}
async function load(coll){
  if(loaded.has(coll))return;loaded.add(coll);
  const {data,error}=await sb.from('items').select('id,data').eq('coll',coll);
  if(error){loaded.delete(coll);throw {code:'unavailable',message:error.message}}
  const m=new Map();for(const r of data)m.set(r.id,r.data);store[coll]=m;emit(coll);
}
let rt=null;
function realtime(){
  if(rt)return;
  rt=sb.channel('items-feed').on('postgres_changes',{event:'*',schema:'public',table:'items'},p=>{
    const row=p.eventType==='DELETE'?p.old:p.new;if(!row||!row.coll)return;
    const m=store[row.coll]||(store[row.coll]=new Map());
    if(p.eventType==='DELETE')m.delete(row.id);else m.set(row.id,row.data);
    emit(row.coll);
  }).subscribe(s=>{if(s==='SUBSCRIBED'){const cs=[...loaded];for(const c of cs){loaded.delete(c);load(c).catch(()=>{})}}});
}
function docRef(coll,id){
  return{id,path:coll+'/'+id,
    async get(){await load(coll);return snapOf(id,(store[coll]||new Map()).get(id))},
    async set(data){const clean=JSON.parse(JSON.stringify(data));
      const {error}=await sb.from('items').upsert({coll,id,data:clean,updated_at:new Date().toISOString()});
      if(error)throw {code:/row-level|permission|JWT/i.test(error.message)?'invalid_argument':'unavailable',message:error.message};
      (store[coll]||(store[coll]=new Map())).set(id,clean);emit(coll)},
    async update(data){const cur=(store[coll]||new Map()).get(id)||{};return this.set(Object.assign({},cur,data))},
    async delete(){const {error}=await sb.from('items').delete().eq('coll',coll).eq('id',id);
      if(error)throw {code:'unavailable',message:error.message};
      (store[coll]||new Map()).delete(id);emit(coll)},
    onSnapshot(cb,err){const k=coll+'/'+id;(docSubs[k]=docSubs[k]||new Set()).add(cb);realtime();
      load(coll).then(()=>cb(snapOf(id,(store[coll]||new Map()).get(id)))).catch(e=>err&&err(e));return()=>docSubs[k].delete(cb)}
  };
}
const db={
  collection(coll){return{path:coll,doc:id=>docRef(coll,id||uuid()),
    onSnapshot(cb,err){(subs[coll]=subs[coll]||new Set()).add(cb);realtime();
      if(loaded.has(coll))emit(coll);else load(coll).catch(e=>err&&err(e));return()=>subs[coll].delete(cb)}}},
  doc(path){const [c,id]=path.split('/');return docRef(c,id)}
};

// ---------- files ----------
const publicUrl=id=>sb?sb.storage.from(BUCKET).getPublicUrl(id).data.publicUrl:'';
const assets={
  async upload(file,opt){const id=uuid();const type=(opt&&opt.type)||file.type||'application/octet-stream';
    if(file.size>50*1024*1024)throw {code:'too_large',message:'50MB를 넘는 파일입니다.'};
    const {error}=await sb.storage.from(BUCKET).upload(id,file,{contentType:type,upsert:false});
    if(error)throw {code:/size|large/i.test(error.message)?'too_large':'upstream_error',message:error.message};
    return{id,url:publicUrl(id),sizeBytes:file.size,contentType:type}},
  async delete(id){const {error}=await sb.storage.from(BUCKET).remove([id]);if(error)throw {code:'upstream_error',message:error.message};return{deleted:true}},
  url:publicUrl
};

// ---------- 실시간 접속 ----------
let pch=null,myState={},peerCbs=new Set();
function peerList(){
  if(!pch)return[];const st=pch.presenceState();const out=[];
  for(const [key,metas] of Object.entries(st)){const m=metas[metas.length-1]||{};const pr=m.p||{};
    out.push({peer:key,by:pr.uid||null,isMe:pr.uid===me,sameTab:key===tab,kind:'viewer',guest:false,presence:pr,updatedAt:Date.now()})}
  return out;
}
let pushT=null;
function push(){clearTimeout(pushT);pushT=setTimeout(()=>{if(pch)pch.track({p:myState}).catch(()=>{})},150)}
const room={
  presence(patch){for(const [k,v] of Object.entries(patch||{})){if(v===null)delete myState[k];else myState[k]=v}push();return Promise.resolve()},
  peers:peerList,
  onPeers(cb){peerCbs.add(cb);const go=()=>{const ps=peerList();cb({peers:ps,joined:[],left:[],updated:[]})};
    if(!pch){pch=sb.channel(C.room||'ink-room',{config:{presence:{key:tab}}});
      pch.on('presence',{event:'sync'},()=>peerCbs.forEach(f=>{const ps=peerList();f({peers:ps,joined:[],left:[],updated:[]})}))
        .subscribe(s=>{if(s==='SUBSCRIBED')pch.track({p:myState}).catch(()=>{})})}
    setTimeout(go,0);return()=>peerCbs.delete(cb)},
  connected:()=>!!pch
};

// ---------- 사용자 ----------
const user={id:async()=>me,can:async()=>true,isOwner:async()=>false,canEdit:async()=>true,profiles:async()=>({})};

// ---------- 입장 ----------
async function session(){if(!sb)return null;const {data}=await sb.auth.getSession();return data&&data.session}
async function signIn(pw){const {error}=await sb.auth.signInWithPassword({email:C.sharedEmail,password:pw});if(error)throw error}
async function signOut(){await sb.auth.signOut()}

window.INK={ready,me,db,assets,room,user,session,signIn,signOut,publicUrl};
})();
