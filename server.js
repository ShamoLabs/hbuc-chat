// HBUC Chat server: matching, relay, archive, cases, admin API, analytics.
// Single-process on purpose (queue and live sessions are in memory). Run ONE instance.
const express=require("express"),http=require("http"),{Server}=require("socket.io"),fs=require("fs"),path=require("path"),crypto=require("crypto");
const PORT=process.env.PORT||3000,ADMIN_PASSWORD=process.env.ADMIN_PASSWORD,RET=(+process.env.RETENTION_DAYS||180)*864e5;
if(!ADMIN_PASSWORD||ADMIN_PASSWORD.length<10){console.error("Set ADMIN_PASSWORD (10+ characters)");process.exit(1)}
const DATA=path.join(__dirname,"data");fs.mkdirSync(DATA,{recursive:true});
const F=n=>path.join(DATA,n),J=f=>{try{return fs.readFileSync(f,"utf8").split("\n").filter(Boolean).map(x=>JSON.parse(x))}catch(e){return[]}};
const ap=(f,o)=>fs.appendFile(f,JSON.stringify(o)+"\n",()=>{}),rj=(f,d)=>{try{return JSON.parse(fs.readFileSync(f,"utf8"))}catch(e){return d}};
const sv=(n,o)=>fs.writeFile(F(n),JSON.stringify(o),()=>{});
let messages=J(F("messages.ndjson")).filter(m=>Date.now()-m.t<RET);
fs.writeFileSync(F("messages.ndjson"),messages.map(m=>JSON.stringify(m)+"\n").join(""));
const sessions=new Map(J(F("sessions.ndjson")).filter(s=>Date.now()-s.start<RET).map(s=>[s.id,s]));
let cases=rj(F("cases.json"),[]),bans=rj(F("bans.json"),{});
const audit=J(F("audit.ndjson"));let last=audit.length?audit[audit.length-1].h:"";
function log(admin,action,detail){const e={t:Date.now(),admin,action,detail};e.h=crypto.createHash("sha256").update(last+JSON.stringify(e)).digest("hex");last=e.h;audit.push(e);ap(F("audit.ndjson"),e)}
const app=express();app.set("trust proxy",true);
app.use((q,r,n)=>{r.set({"X-Content-Type-Options":"nosniff","Referrer-Policy":"no-referrer","X-Frame-Options":"DENY"});n()});
app.use(express.json({limit:"20kb"}));
const server=http.createServer(app),io=new Server(server,{maxHttpBufferSize:1e5});
const NAMES=["Blue Owl","Last Bench","Canteen Cat","Night Bird","Exam Owl","Campus Fox","Quiet Moon","Chalk Dust","Tea Cup","Rain Check"];
const queue=[],live=new Map(),rid=n=>crypto.randomBytes(n).toString("hex");
const ipOf=s=>(s.handshake.headers["x-forwarded-for"]||"").split(",")[0].trim()||s.handshake.address;
const other=(ss,did)=>ss.p.find(x=>x.did!==did);
function dq(s){const i=queue.indexOf(s);if(i>=0)queue.splice(i,1)}
function pair(x,y){const id=rid(4),n=[...NAMES].sort(()=>Math.random()-.5);
 const ss={id,start:Date.now(),n:0,p:[{sock:x,did:x.data.did,alias:n[0],ip:ipOf(x)},{sock:y,did:y.data.did,alias:n[1],ip:ipOf(y)}]};
 live.set(id,ss);x.data.sid=y.data.sid=id;
 ss.p.forEach(q=>q.sock.emit("matched",{sessionId:id,alias:other(ss,q.did).alias}))}
function endSess(ss,by,why){if(!live.has(ss.id))return;live.delete(ss.id);ss.p.forEach(q=>clearTimeout(q.t));
 const rec={id:ss.id,start:ss.start,end:Date.now(),n:ss.n,dids:ss.p.map(q=>q.did),ips:ss.p.map(q=>q.ip),by,why};sessions.set(ss.id,rec);ap(F("sessions.ndjson"),rec);
 ss.p.forEach(q=>{if(q.sock){q.sock.data.sid=null;if(q.did!==by)q.sock.emit("peer_left")}})}
function leave(s,why){dq(s);const ss=live.get(s.data.sid);if(ss)endSess(ss,s.data.did,why||"left");s.data.sid=null}
io.on("connection",s=>{s.data.hits=[];
 s.on("join",({did}={})=>{if(typeof did!=="string"||did.length<8||did.length>64)return;leave(s,"skip");s.data.did=did;
  const b=bans[did];if(b&&b.type!=="SHADOW"&&(!b.until||b.until>Date.now()))return s.emit("banned",{until:b.until||null});
  s.data.shadow=!!(b&&b.type==="SHADOW");
  const i=queue.findIndex(q=>q.connected&&q.data.did!==did&&q.data.shadow===s.data.shadow);
  if(i>=0)pair(queue.splice(i,1)[0],s);else queue.push(s)});
 s.on("leave_queue",()=>dq(s));
 s.on("leave_chat",()=>leave(s,"left"));
 s.on("msg",({text,st}={})=>{const ss=live.get(s.data.sid);if(!ss||typeof text!=="string")return;
  const now=Date.now();s.data.hits=s.data.hits.filter(h=>now-h<1e4);if(s.data.hits.length>=15)return;s.data.hits.push(now);
  text=text.slice(0,2000);if(!text.trim())return;const m={t:now,s:ss.id,f:s.data.did,text,st:!!st};
  messages.push(m);ap(F("messages.ndjson"),m);ss.n++;const o=other(ss,s.data.did);if(o&&o.sock)o.sock.emit("msg",{text,st:!!st})});
 s.on("resume",({did,sid}={})=>{const ss=live.get(sid),q=ss&&ss.p.find(x=>x.did===did);if(!q)return s.emit("resume_failed");
  clearTimeout(q.t);q.sock=s;s.data.did=did;s.data.sid=sid;s.emit("resumed")});
 s.on("report",({reason,sid}={},ack)=>{if(typeof ack!=="function")return;sid=sid||s.data.sid;
  const ss=live.get(sid),rec=sessions.get(sid),dids=ss?ss.p.map(x=>x.did):rec&&rec.dids;
  if(!dids||!dids.includes(s.data.did))return ack({error:"no session"});
  const R=["spam","bot","abuse","unsafe","help"].includes(reason)?reason:"other",subj=dids.find(d=>d!==s.data.did);
  const c={id:"C-"+(1000+cases.length+1),code:"HB-"+rid(2).toUpperCase(),reason:R,sid,reporter:s.data.did,subject:subj,
   priority:["abuse","unsafe","help"].includes(R)?"High":R==="spam"?"Medium":"Low",status:"Open",t:Date.now(),thread:[],log:[]};
  cases.push(c);sv("cases.json",cases);if(ss)endSess(ss,s.data.did,"report");ack({code:c.code})});
 s.on("disconnect",()=>{dq(s);const ss=live.get(s.data.sid);if(!ss)return;const q=ss.p.find(x=>x.did===s.data.did);if(!q||q.sock!==s)return;
  q.sock=null;q.t=setTimeout(()=>endSess(ss,s.data.did,"disconnect"),30000)})});
/* public support thread */
const cByCode=c=>cases.find(x=>x.code===String(c).toUpperCase());
app.get("/api/case/:code",(q,r)=>{const c=cByCode(q.params.code);if(!c)return r.status(404).json({});r.json({status:c.status,thread:c.thread})});
app.post("/api/case/:code/message",(q,r)=>{const c=cByCode(q.params.code),t=String(q.body.text||"").slice(0,1000);if(!c||!t.trim())return r.status(400).json({});c.thread.push({from:"user",t:Date.now(),text:t});sv("cases.json",cases);r.json({ok:1})});
/* admin */
const tokens=new Map(),tries=new Map();
app.post("/api/admin/login",(q,r)=>{const ip=q.ip,n=(tries.get(ip)||0)+1;tries.set(ip,n);setTimeout(()=>tries.delete(ip),9e5);if(n>8)return r.status(429).json({error:"Too many attempts"});
 const a=Buffer.from(String(q.body.password||"")),b=Buffer.from(ADMIN_PASSWORD);
 if(a.length!==b.length||!crypto.timingSafeEqual(a,b)){log("?","Login failed",ip);return r.status(401).json({error:"Wrong password"})}
 const t=rid(24);tokens.set(t,Date.now()+432e5);log("admin","Login",ip);r.json({token:t})});
const adm=(q,r,n)=>{const t=(q.get("authorization")||"").replace("Bearer ","");if((tokens.get(t)||0)<Date.now())return r.status(401).json({error:"auth"});n()};
app.use("/api/admin",(q,r,n)=>q.path==="/login"?n():adm(q,r,n));
app.get("/api/admin/overview",(q,r)=>{const m=Date.now()-6e4;r.json({online:io.engine.clientsCount,queue:queue.length,active:live.size,mpm:messages.filter(x=>x.t>m).length,open:cases.filter(c=>c.status!=="Closed").length})});
const hit=(t,q,ex)=>{t=t.toLowerCase();return ex?t.includes(q):q.split(/\s+/).every(w=>t.includes(w))};
app.get("/api/admin/search",(q,r)=>{const s=String(q.query.q||"").trim().toLowerCase();if(!s)return r.json([]);
 const ex=q.query.exact==="1",f=+q.query.from||0,to=+q.query.to||Infinity,by={};
 for(const m of messages){if(m.t<f||m.t>to||!hit(m.text,s,ex))continue;(by[m.s]=by[m.s]||[]).push(m)}
 log("admin","Archive search",s+(ex?" (exact)":""));
 r.json(Object.entries(by).map(([id,a])=>({id,start:(sessions.get(id)||live.get(id)||{}).start||a[0].t,hits:a.length,sample:a.slice(0,3).map(x=>x.text.slice(0,140))})).sort((a,b)=>b.start-a.start).slice(0,100))});
app.get("/api/admin/session/:id",(q,r)=>{log("admin","Transcript view",q.params.id);r.json({id:q.params.id,msgs:messages.filter(m=>m.s===q.params.id).map(m=>({t:m.t,f:m.f.slice(0,6),text:m.text,st:m.st})),rec:sessions.get(q.params.id)?{start:sessions.get(q.params.id).start,end:sessions.get(q.params.id).end}:null})});
app.post("/api/admin/session/:id/ip",(q,r)=>{const why=String(q.body.reason||"").trim();if(why.length<5)return r.status(400).json({error:"Reason required"});
 const ss=sessions.get(q.params.id);if(!ss)return r.status(404).json({});log("admin","IP view",q.params.id+" | "+why);r.json({ips:ss.ips})});
app.get("/api/admin/cases",(q,r)=>r.json(cases.slice().reverse().map(c=>({...c,reporter:undefined,subject:c.subject&&c.subject.slice(0,6)}))));
app.post("/api/admin/case/:id",(q,r)=>{const c=cases.find(x=>x.id===q.params.id);if(!c)return r.status(404).json({});const a=q.body.action,d=Date.now();
 const S={shadow:["SHADOW",0],temp24:["TEMP",864e5],temp7:["TEMP",6048e5],perm:["PERMANENT",0]};
 if(S[a]){bans[c.subject]={type:S[a][0],until:S[a][1]?d+S[a][1]:0};sv("bans.json",bans);c.status="Closed"}
 else if(a==="dismiss"||a==="warn")c.status="Closed";else if(a==="review")c.status="In review";else if(a==="reply"&&q.body.text)c.thread.push({from:"admin",t:d,text:String(q.body.text).slice(0,1000)});
 c.log.push({t:d,a}); sv("cases.json",cases);log("admin","Case "+c.id,a+" (device token, never IP)");r.json({ok:1})});
app.get("/api/admin/audit",(q,r)=>r.json(audit.slice(-200).reverse()));
const STOP=new Set("the and you for are but not what with this that have from your can just how why who will was all any".split(" "));
app.get("/api/admin/analytics",(q,r)=>{const day=864e5,z=6*36e5,days=[...Array(14)].map((_,i)=>{const d=new Date(Date.now()+z-(13-i)*day);return d.toISOString().slice(0,10)}),k=t=>new Date(t+z).toISOString().slice(0,10);
 const S=[...sessions.values()],sd=Object.fromEntries(days.map(d=>[d,0])),md={...sd},dv=Object.fromEntries(days.map(d=>[d,new Set()])),hr=Array(24).fill(0);
 S.forEach(s=>{const d=k(s.start);if(d in sd)sd[d]++;hr[new Date(s.start+z).getUTCHours()]++;s.dids.forEach(x=>dv[d]&&dv[d].add(x))});
 messages.forEach(m=>{const d=k(m.t);if(d in md)md[d]++});
 const dur=S.filter(s=>s.end),cnt={},w={};S.forEach(s=>s.dids.forEach(x=>cnt[x]=(cnt[x]||0)+1));const dev=Object.keys(cnt);
 messages.slice(-20000).forEach(m=>{if(!m.st)(m.text.toLowerCase().match(/[\p{L}\p{N}]{3,}/gu)||[]).forEach(x=>{if(!STOP.has(x))w[x]=(w[x]||0)+1})});
 const rc={};cases.forEach(c=>rc[c.reason]=(rc[c.reason]||0)+1);
 r.json({days,sessions:days.map(d=>sd[d]),messages:days.map(d=>md[d]),devices:days.map(d=>dv[d].size),hours:hr,
  totals:{sessions:S.length,messages:messages.length,devices:dev.length,cases:cases.length,banned:Object.keys(bans).length},
  avgSec:dur.length?Math.round(dur.reduce((a,s)=>a+(s.end-s.start),0)/dur.length/1e3):0,avgMsgs:S.length?+(S.reduce((a,s)=>a+s.n,0)/S.length).toFixed(1):0,
  shortPct:dur.length?Math.round(100*dur.filter(s=>s.end-s.start<3e4).length/dur.length):0,reportPct:S.length?+(100*cases.length/S.length).toFixed(1):0,
  returningPct:dev.length?Math.round(100*dev.filter(x=>cnt[x]>1).length/dev.length):0,
  topWords:Object.entries(w).sort((a,b)=>b[1]-a[1]).slice(0,15),reasons:rc})});
app.get("/admin",(q,r)=>r.sendFile(path.join(__dirname,"public/admin.html")));
app.use(express.static(path.join(__dirname,"public"),{index:"index.html",extensions:["html"]}));
server.listen(PORT,()=>console.log("HBUC Chat on :"+PORT));
