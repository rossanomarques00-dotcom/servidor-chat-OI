const express = require('express');
const http = require('http');
const WebSocket = require('ws');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const multer = require('multer');

const PORT = Number(process.env.PORT || 3000);
const DATA_DIR = process.env.DATA_DIR || path.join(__dirname, 'data');
const UPLOAD_DIR = path.join(DATA_DIR, 'uploads');
const DATA_FILE = path.join(DATA_DIR, 'chat-data.json');
const MAX_UPLOAD_MB = Number(process.env.MAX_UPLOAD_MB || 50);
const MAX_CLIENTS = Number(process.env.MAX_CLIENTS || 1000);
fs.mkdirSync(UPLOAD_DIR, { recursive: true });

function loadDB() {
  try {
    const d = JSON.parse(fs.readFileSync(DATA_FILE, 'utf8'));
    return { users:d.users||{}, messages:d.messages||[], groups:d.groups||{}, channels:d.channels||{}, statuses:d.statuses||{} };
  } catch { return { users:{}, messages:[], groups:{}, channels:{}, statuses:{} }; }
}
let db = loadDB();
let saveQueue = Promise.resolve();
function saveDB() {
  saveQueue = saveQueue.then(async()=>{
    const tmp = DATA_FILE+'.tmp';
    await fs.promises.writeFile(tmp, JSON.stringify(db), 'utf8');
    await fs.promises.rename(tmp, DATA_FILE);
  }).catch(e=>console.error('DB save error:',e.message));
  return saveQueue;
}
const app = express();
app.disable('x-powered-by');
app.use(express.json({limit:'1mb'}));
app.use('/uploads', express.static(UPLOAD_DIR, { maxAge:'7d', immutable:true }));
app.get('/', (_q,r)=>r.json({service:'CHAT-OI Server',status:'online',version:'2.0.0',users:Object.keys(db.users).length,groups:Object.keys(db.groups).length,channels:Object.keys(db.channels).length,uptime_seconds:Math.floor(process.uptime())}));
app.get('/health', (_q,r)=>r.json({ok:true,service:'CHAT-OI',time:new Date().toISOString()}));

const storage = multer.diskStorage({
  destination: (_req,_file,cb)=>cb(null,UPLOAD_DIR),
  filename: (_req,file,cb)=>cb(null, crypto.randomUUID()+path.extname(file.originalname).slice(0,12).toLowerCase())
});
const upload = multer({storage, limits:{fileSize:MAX_UPLOAD_MB*1024*1024, files:5}});
app.post('/api/upload', upload.array('files',5), async (req,res)=>{
  const code = normalizeCode(req.header('x-chat-code'));
  const user = db.users[code];
  if (!user) { for(const f of (req.files||[])) fs.unlink(f.path,()=>{}); return res.status(401).json({error:'Conta não reconhecida. Liga-te ao CHAT-OI primeiro.'}); }
  const toCode = normalizeCode(req.body.toCode || '');
  const groupId = String(req.body.groupId||'');
  if (toCode && !db.users[toCode] && !db.groups[toCode]) return res.status(404).json({error:'Destino não encontrado.'});
  const files = (req.files||[]).map(f=>({id:path.basename(f.filename),name:f.originalname,type:f.mimetype,size:f.size,url:'/uploads/'+encodeURIComponent(f.filename)}));
  res.json({ok:true,files,fromCode:code,toCode,groupId});
});

const server = http.createServer(app);
const wss = new WebSocket.Server({server,maxPayload:1024*1024});
const online = new Map();
const clientCodes = new WeakMap();
const rooms = new Map();
const clean = (v,n=5000)=>String(v??'').replace(/[\u0000-\u0008\u000B\u000C\u000E-\u001F]/g,'').trim().slice(0,n);
const normalizeCode = v=>clean(v,20).toUpperCase().replace(/^OI(\d{6})$/,'OI-$1');
const validCode = v=>/^OI-\d{6}$/.test(v||'');
const send=(ws,o)=>{if(ws&&ws.readyState===WebSocket.OPEN)ws.send(JSON.stringify(o));};
const error=(ws,message,requestType)=>send(ws,{type:'error',message,requestType:requestType||null});
const userPublic=code=>db.users[code]?{code,name:db.users[code].name,online:online.has(code),createdAt:db.users[code].createdAt}:null;
function broadcastAll(o){for(const c of wss.clients)send(c,o);}
function membersOf(group){return group.members||[];}
function broadcastGroup(id,o){const g=db.groups[id];if(!g)return;for(const code of membersOf(g))send(online.get(code),o);}
function broadcastChannel(id,o){const c=db.channels[id];if(!c)return;for(const code of (c.members||[]))send(online.get(code),o);}
function safeName(v){return clean(v,80).replace(/[<>]/g,'');}

wss.on('connection',ws=>{
  if(wss.clients.size>MAX_CLIENTS){ws.close(1013,'Servidor cheio');return;}
  ws.isAlive=true;ws.on('pong',()=>ws.isAlive=true);
  ws.on('message',async raw=>{
    let d;try{d=JSON.parse(raw.toString());}catch{return error(ws,'JSON inválido');}
    if(!d||typeof d.type!=='string')return error(ws,'Pedido inválido');
    const type=d.type;
    if(type==='register'){
      const code=normalizeCode(d.code),name=safeName(d.name);
      if(!validCode(code)||!name)return error(ws,'Código ou nome inválido.',type);
      if(db.users[code]&&db.users[code].name.toLowerCase()!==name.toLowerCase())return error(ws,'Este código pertence a outro nome.',type);
      const old=online.get(code);if(old&&old!==ws){clientCodes.delete(old);try{old.close(4001,'Sessão substituída');}catch{}}
      if(!db.users[code])db.users[code]={name,createdAt:new Date().toISOString()};else db.users[code].name=name;
      online.set(code,ws);clientCodes.set(ws,code);await saveDB();
      send(ws,{type:'registered',user:userPublic(code)});
      send(ws,{type:'bootstrap',groups:Object.values(db.groups).filter(g=>g.members.includes(code)),channels:Object.values(db.channels).filter(c=>c.members.includes(code)),statuses:db.statuses});
      broadcastAll({type:'presence',code,online:true});return;
    }
    const from=clientCodes.get(ws);if(!from||online.get(from)!==ws)return error(ws,'Regista a tua conta primeiro.',type);
    if(type==='lookup_user'){
      const code=normalizeCode(d.code),u=validCode(code)&&userPublic(code);
      return send(ws,u?{type:'user_found',user:u}:{type:'user_not_found',code});
    }
    if(type==='private_message'){
      const to=normalizeCode(d.toCode),text=clean(d.message?.text,5000);
      if(!validCode(to)||!db.users[to])return error(ws,'Utilizador não encontrado.',type);
      if(!text)return error(ws,'A mensagem está vazia.',type);
      const packet={type:'private_message',id:crypto.randomUUID(),fromCode:from,fromName:db.users[from].name,toCode:to,message:{...d.message,text,sentAt:new Date().toISOString()}};
      db.messages.push(packet);if(db.messages.length>100000)db.messages.splice(0,db.messages.length-100000);await saveDB();
      send(ws,{...packet,delivered:online.has(to)});if(to!==from)send(online.get(to),packet);return;
    }
    if(type==='open_conversation'){
      const peer=normalizeCode(d.withCode||d.peerCode||d.code);
      const history=db.messages.filter(m=>(m.fromCode===from&&m.toCode===peer)||(m.fromCode===peer&&m.toCode===from)).slice(-100);
      return send(ws,{type:'conversation_history',withCode:peer,messages:history});
    }
    if(type==='create_group'){
      const name=safeName(d.name);if(!name)return error(ws,'Dá um nome ao grupo.',type);
      const id='GR-'+crypto.randomBytes(4).toString('hex').toUpperCase();
      const g={id,name,owner:from,members:[from],createdAt:new Date().toISOString()};db.groups[id]=g;await saveDB();
      send(ws,{type:'group_created',group:g});return;
    }
    if(type==='join_group'){
      const id=clean(d.groupId,40),g=db.groups[id];if(!g)return error(ws,'Grupo não encontrado.',type);
      if(!g.members.includes(from))g.members.push(from);await saveDB();
      send(ws,{type:'group_joined',group:g,history:db.messages.filter(m=>m.groupId===id).slice(-100)});broadcastGroup(id,{type:'group_member',groupId:id,code:from,name:db.users[from].name});return;
    }
    if(type==='group_message'){
      const id=clean(d.groupId,40),g=db.groups[id],text=clean(d.message?.text,5000);
      if(!g||!g.members.includes(from))return error(ws,'Não pertences a este grupo.',type);
      if(!text)return error(ws,'Mensagem vazia.',type);
      const packet={type:'group_message',id:crypto.randomUUID(),groupId:id,fromCode:from,fromName:db.users[from].name,message:{...d.message,text,sentAt:new Date().toISOString()}};
      db.messages.push(packet);await saveDB();broadcastGroup(id,packet);return;
    }
    if(type==='create_channel'){
      const name=safeName(d.name),description=clean(d.description,240);if(!name)return error(ws,'Dá um nome ao canal.',type);
      const id='CH-'+crypto.randomBytes(4).toString('hex').toUpperCase();const c={id,name,description,owner:from,members:[from],createdAt:new Date().toISOString()};db.channels[id]=c;await saveDB();send(ws,{type:'channel_created',channel:c});return;
    }
    if(type==='join_channel'){
      const id=clean(d.channelId,40),c=db.channels[id];if(!c)return error(ws,'Canal não encontrado.',type);
      if(!c.members.includes(from))c.members.push(from);await saveDB();send(ws,{type:'channel_joined',channel:c,history:db.messages.filter(m=>m.channelId===id).slice(-100)});return;
    }
    if(type==='channel_message'){
      const id=clean(d.channelId,40),c=db.channels[id],text=clean(d.message?.text,5000);
      if(!c||c.owner!==from)return error(ws,'Só o administrador pode publicar neste canal.',type);
      if(!text)return error(ws,'Mensagem vazia.',type);
      const packet={type:'channel_message',id:crypto.randomUUID(),channelId:id,fromCode:from,fromName:db.users[from].name,message:{...d.message,text,sentAt:new Date().toISOString()}};
      db.messages.push(packet);await saveDB();broadcastChannel(id,packet);return;
    }
    if(type==='call_signal'){
      const to=normalizeCode(d.toCode);if(!validCode(to)||!db.users[to])return error(ws,'Pessoa da chamada não encontrada.',type);
      const payload={type:'call_signal',fromCode:from,fromName:db.users[from].name,signal:d.signal,callId:clean(d.callId,80),media:d.media==='video'?'video':'audio'};
      send(online.get(to),payload);send(ws,{type:'call_signal_sent',toCode:to,callId:payload.callId});return;
    }
    if(type==='status_publish'){
      const text=clean(d.text,180);if(!text)return error(ws,'Estado vazio.',type);
      db.statuses[from]={code:from,name:db.users[from].name,text,createdAt:new Date().toISOString(),expiresAt:Date.now()+86400000};await saveDB();
      broadcastAll({type:'status_update',status:db.statuses[from]});return;
    }
    if(type==='ping')return send(ws,{type:'pong',time:new Date().toISOString()});
    return error(ws,'Função desconhecida: '+type,type);
  });
  ws.on('close',()=>{const code=clientCodes.get(ws);if(code&&online.get(code)===ws){online.delete(code);broadcastAll({type:'presence',code,online:false});}});
  ws.on('error',e=>console.error('WS:',e.message));
});
const heartbeat=setInterval(()=>{for(const ws of wss.clients){if(!ws.isAlive){ws.terminate();continue;}ws.isAlive=false;ws.ping();}},30000);
server.listen(PORT,'0.0.0.0',()=>console.log(`CHAT-OI V2 online na porta ${PORT}`));
function shutdown(){clearInterval(heartbeat);for(const ws of wss.clients)ws.close(1001,'Servidor a reiniciar');server.close(()=>process.exit(0));setTimeout(()=>process.exit(0),4000).unref();}
process.on('SIGTERM',shutdown);process.on('SIGINT',shutdown);
