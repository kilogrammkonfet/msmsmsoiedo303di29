'use strict';
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { DatabaseSync } = require('node:sqlite');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = Number(process.env.PORT || 3000);
const BOT_TOKEN = process.env.BOT_TOKEN || '';
const YOUTUBE_API_KEY = process.env.YOUTUBE_API_KEY || '';
const VK_ACCESS_TOKEN = process.env.VK_ACCESS_TOKEN || '';
const SESSION_SECRET = process.env.SESSION_SECRET ||
  (BOT_TOKEN ? crypto.createHmac('sha256', 'session').update(BOT_TOKEN).digest('hex') : crypto.randomBytes(32).toString('hex'));
if (!process.env.SESSION_SECRET) console.warn('SESSION_SECRET не задан: задайте длинную случайную строку в .env');
// Гостевой вход выключен по умолчанию и никогда не работает в production.
const ALLOW_GUESTS = process.env.NODE_ENV !== 'production' && (process.env.ALLOW_GUESTS === '1' || process.argv.includes('--allow-guests'));
const DB_PATH = process.env.DB_PATH || path.join(__dirname, 'data', 'watch-together.sqlite');
fs.mkdirSync(path.dirname(DB_PATH), { recursive: true });
const db = new DatabaseSync(DB_PATH);
db.exec(`PRAGMA journal_mode=WAL;
CREATE TABLE IF NOT EXISTS users(id TEXT PRIMARY KEY, name TEXT NOT NULL, username TEXT, photo TEXT, created_at INTEGER NOT NULL, last_seen INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS friendships(user_id TEXT NOT NULL, friend_id TEXT NOT NULL, status TEXT NOT NULL CHECK(status IN ('pending','accepted')), created_at INTEGER NOT NULL, PRIMARY KEY(user_id,friend_id));
CREATE TABLE IF NOT EXISTS messages(id INTEGER PRIMARY KEY AUTOINCREMENT, room_id TEXT, sender_id TEXT NOT NULL, recipient_id TEXT, body TEXT NOT NULL, created_at INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS messages_dm_idx ON messages(sender_id,recipient_id,created_at);
CREATE INDEX IF NOT EXISTS messages_room_idx ON messages(room_id,created_at);
CREATE TABLE IF NOT EXISTS rooms(id TEXT PRIMARY KEY, state_json TEXT, updated_at INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS room_videos(id INTEGER PRIMARY KEY AUTOINCREMENT, room_id TEXT NOT NULL, source TEXT NOT NULL, video_id TEXT NOT NULL, title TEXT, thumbnail TEXT, by_user TEXT, created_at INTEGER NOT NULL, UNIQUE(room_id,source,video_id));`);
const q = (sql, ...args) => db.prepare(sql).run(...args);
const one = (sql, ...args) => db.prepare(sql).get(...args);
const all = (sql, ...args) => db.prepare(sql).all(...args);
const now = () => Date.now();
const clean = (v,n=200) => String(v ?? '').trim().slice(0,n);
const json = (res,status,data) => { res.writeHead(status, {'content-type':'application/json; charset=utf-8','cache-control':'no-store'}); res.end(JSON.stringify(data)); };
const readBody = req => new Promise((resolve,reject)=>{let raw='';req.on('data',c=>{raw+=c;if(raw.length>100_000)req.destroy()});req.on('end',()=>{try{resolve(raw?JSON.parse(raw):{})}catch{reject(new Error('Некорректный JSON'))}});req.on('error',reject)});
const THUMB_HOSTS = ['userapi.com', 'vk.com', 'vk.ru', 'vkuser.net', 'vkvideo.ru'];
// Обложку определяет сервер: YouTube строится только из ID, VK принимается только с доменов VK по https.
function safeThumb(src, vid, url) {
  if (src === 'yt') return /^[\w-]{11}$/.test(vid) ? `https://i.ytimg.com/vi/${vid}/hqdefault.jpg` : '';
  try {
    const u = new URL(String(url || ''));
    if (u.protocol !== 'https:' || u.username || u.password || u.port) return '';
    const h = u.hostname.toLowerCase();
    return THUMB_HOSTS.some(d => h === d || h.endsWith('.' + d)) ? u.href.slice(0, 1000) : '';
  } catch { return ''; }
}
const fetchT = (u, ms = 5000) => fetch(u, { signal: AbortSignal.timeout(ms) });
async function resolveMeta(src, vid) {
  const meta = { title: src === 'vk' ? 'Видео VK' : 'Видео с YouTube', thumbnail: safeThumb(src, vid, '') };
  try {
    if (src === 'yt') {
      const r = await fetchT('https://www.youtube.com/oembed?format=json&url=' + encodeURIComponent('https://www.youtube.com/watch?v=' + vid));
      if (r.ok) { const d = await r.json(); if (d.title) meta.title = clean(d.title, 180); }
    } else if (VK_ACCESS_TOKEN) {
      const api = new URL('https://api.vk.com/method/video.get');
      api.search = new URLSearchParams({ videos: vid, access_token: VK_ACCESS_TOKEN, v: '5.199' }).toString();
      const d = await (await fetchT(api)).json(); const x = d.response?.items?.[0];
      if (x) {
        meta.title = clean(x.title, 180) || meta.title;
        const best = (x.image || []).slice().sort((a, b) => (b.width || 0) - (a.width || 0))[0]?.url || x.first_frame?.[0]?.url;
        meta.thumbnail = safeThumb('vk', vid, best);
      }
    }
  } catch {}
  return meta;
}
function verifyTelegram(initData) {
  if (!BOT_TOKEN || !initData) return null;
  const p = new URLSearchParams(initData); const hash=p.get('hash'); if(!hash)return null; p.delete('hash');
  const check=[...p.entries()].sort(([a],[b])=>a.localeCompare(b)).map(([k,v])=>`${k}=${v}`).join('\n');
  const secret=crypto.createHmac('sha256','WebAppData').update(BOT_TOKEN).digest();
  const calculated=crypto.createHmac('sha256',secret).update(check).digest('hex');
  const a=Buffer.from(calculated,'hex'),b=Buffer.from(hash,'hex'); if(a.length!==b.length||!crypto.timingSafeEqual(a,b))return null;
  const authDate=Number(p.get('auth_date')||0); if(!authDate||Math.abs(Date.now()/1000-authDate)>86400)return null;
  try { return JSON.parse(p.get('user')||'{}'); } catch { return null; }
}
function sign(payload){const body=Buffer.from(JSON.stringify(payload)).toString('base64url');const sig=crypto.createHmac('sha256',SESSION_SECRET).update(body).digest('base64url');return `${body}.${sig}`;}
function authToken(token){if(!token)return null;const [body,sig]=token.split('.');if(!body||!sig)return null;const expected=crypto.createHmac('sha256',SESSION_SECRET).update(body).digest('base64url');const a=Buffer.from(sig),b=Buffer.from(expected);if(a.length!==b.length||!crypto.timingSafeEqual(a,b))return null;try{const p=JSON.parse(Buffer.from(body,'base64url').toString());return p.exp>Date.now()?p:null}catch{return null}}
function bearer(req){return authToken((req.headers.authorization||'').replace(/^Bearer\s+/i,''));}
function requireUser(req,res){const s=bearer(req);if(!s){json(res,401,{error:'Требуется авторизация'});return null;}const u=one('SELECT * FROM users WHERE id=?',s.id);if(!u){json(res,401,{error:'Пользователь не найден'});return null;}return u;}
function ensureUser(id,name,username='',photo=''){q(`INSERT INTO users(id,name,username,photo,created_at,last_seen) VALUES(?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET name=excluded.name, username=COALESCE(NULLIF(excluded.username,''),users.username), photo=COALESCE(NULLIF(excluded.photo,''),users.photo),last_seen=excluded.last_seen`,id,clean(name,50)||'Участник',clean(username,50),clean(photo,500),now(),now());return one('SELECT * FROM users WHERE id=?',id);}
function pair(a,b){return [a,b].sort();}
function isFriend(a,b){return !!one("SELECT 1 AS ok FROM friendships WHERE user_id=? AND friend_id=? AND status='accepted'",a,b);}
function roomSnapshot(id){const r=one('SELECT state_json FROM rooms WHERE id=?',id);const videos=all('SELECT source AS src,video_id AS vid,title,thumbnail,by_user AS by,created_at AS ts FROM room_videos WHERE room_id=? ORDER BY id DESC LIMIT 60',id).map(v=>({...v,thumbnail:safeThumb(v.src,v.vid,v.thumbnail)}));const chat=all('SELECT m.body AS text,u.name AS who,m.sender_id AS me,m.created_at AS at FROM messages m JOIN users u ON u.id=m.sender_id WHERE m.room_id=? ORDER BY m.id DESC LIMIT 100',id).reverse();return {state:r?.state_json?JSON.parse(r.state_json):null,feed:videos,chat};}
const rooms = new Map();
const server=http.createServer(async(req,res)=>{
  const url=new URL(req.url,'http://localhost');
  if(req.method==='GET'&&url.pathname==='/health')return json(res,200,{ok:true,database:'sqlite',rooms:rooms.size});
  if(req.method==='GET'&&(url.pathname==='/'||url.pathname==='/index.html')){res.writeHead(200,{'content-type':'text/html; charset=utf-8','cache-control':'no-store'});return fs.createReadStream(path.join(__dirname,'public','index.html')).pipe(res)}
  try {
    if(req.method==='POST'&&url.pathname==='/api/auth'){
      const b=await readBody(req);let tg=verifyTelegram(b.initData);let id,name,username,photo;
      if(tg){id=`tg:${tg.id}`;name=[tg.first_name,tg.last_name].filter(Boolean).join(' ')||'Участник';username=tg.username||'';photo=tg.photo_url||'';}
      else {if(!ALLOW_GUESTS)return json(res,401,{error:'Откройте приложение через Telegram'});const prev=bearer(req);id=(prev&&/^guest:[0-9a-f-]{36}$/.test(prev.id)&&one('SELECT 1 AS ok FROM users WHERE id=?',prev.id))?prev.id:`guest:${crypto.randomUUID()}`;name=clean(b.name,50)||'Гость';username='';photo='';}
      const u=ensureUser(id,name,username,photo);const token=sign({id:u.id,exp:Date.now()+30*86400*1000});return json(res,200,{token,user:u});
    }
    if(req.method==='GET'&&url.pathname==='/api/me'){const u=requireUser(req,res);if(!u)return;return json(res,200,{user:u});}
    if(url.pathname==='/api/video-info'&&req.method==='GET'){
      const u=requireUser(req,res);if(!u)return;const source=url.searchParams.get('source'),id=clean(url.searchParams.get('id'),40);
      if(!((source==='yt'&&/^[\w-]{11}$/.test(id))||(source==='vk'&&/^-?\d+_\d+(?:_\w{6,24})?$/.test(id))))return json(res,400,{error:'Некорректное видео'});
      const meta=await resolveMeta(source,id);return json(res,200,{title:meta.title,thumbnail:meta.thumbnail,channel:source==='yt'?'YouTube':'VK Видео'});
    }
    if(url.pathname==='/api/search'&&req.method==='GET'){
      const u=requireUser(req,res);if(!u)return;const provider=url.searchParams.get('provider');const term=clean(url.searchParams.get('q'),120);if(term.length<2)return json(res,400,{error:'Введите хотя бы 2 символа'});
      if(provider==='youtube'){
        if(!YOUTUBE_API_KEY)return json(res,503,{error:'Поиск YouTube не настроен. Добавьте YOUTUBE_API_KEY в .env'});
        const api=new URL('https://www.googleapis.com/youtube/v3/search');api.search=new URLSearchParams({part:'snippet',type:'video',maxResults:'18',q:term,key:YOUTUBE_API_KEY}).toString();const r=await fetchT(api);const d=await r.json();if(!r.ok)return json(res,502,{error:d.error?.message||'Ошибка YouTube API'});
        return json(res,200,{items:(d.items||[]).map(x=>({src:'yt',vid:x.id.videoId,title:x.snippet.title,description:x.snippet.description,thumbnail:safeThumb('yt',x.id.videoId,''),channel:x.snippet.channelTitle}))});
      }
      if(provider==='vk'){
        if(!VK_ACCESS_TOKEN)return json(res,503,{error:'Поиск VK Видео не настроен. Добавьте VK_ACCESS_TOKEN в .env'});
        const api=new URL('https://api.vk.com/method/video.search');for(const [k,v] of Object.entries({q:term,count:18,sort:2,adult:0,access_token:VK_ACCESS_TOKEN,v:'5.199'}))api.searchParams.set(k,String(v));const r=await fetchT(api);const d=await r.json();if(d.error)return json(res,502,{error:d.error.error_msg||'Ошибка VK API'});
        return json(res,200,{items:(d.response?.items||[]).map(x=>({src:'vk',vid:`${x.owner_id}_${x.id}`,title:x.title||'Видео VK',description:x.description||'',thumbnail:safeThumb('vk',`${x.owner_id}_${x.id}`,(x.image||[]).slice().sort((a,b)=>(b.width||0)-(a.width||0))[0]?.url||x.first_frame?.[0]?.url),channel:x.owner?.name||'VK Видео'}))});
      }
      return json(res,400,{error:'Неизвестный источник'});
    }
    if(url.pathname==='/api/users'&&req.method==='GET'){const u=requireUser(req,res);if(!u)return;const term=clean(url.searchParams.get('q'),60).replace(/^@/,'');if(term.length<2)return json(res,200,{items:[]});const like=`%${term}%`;const users=all(`SELECT id,name,username,photo FROM users WHERE id<>? AND (name LIKE ? OR username LIKE ?) ORDER BY last_seen DESC LIMIT 20`,u.id,like,like).map(x=>({...x,friend:isFriend(u.id,x.id),requestSent:!!one("SELECT 1 FROM friendships WHERE user_id=? AND friend_id=? AND status='pending'",u.id,x.id),requestReceived:!!one("SELECT 1 FROM friendships WHERE user_id=? AND friend_id=? AND status='pending'",x.id,u.id)}));return json(res,200,{items:users});}
    if(url.pathname==='/api/friends'&&req.method==='GET'){const u=requireUser(req,res);if(!u)return;const friends=all("SELECT DISTINCT u.id,u.name,u.username,u.photo,u.last_seen FROM friendships f JOIN users u ON u.id=CASE WHEN f.user_id=? THEN f.friend_id ELSE f.user_id END WHERE (f.user_id=? OR f.friend_id=?) AND f.status='accepted' ORDER BY u.name",u.id,u.id,u.id);const incoming=all("SELECT u.id,u.name,u.username,u.photo FROM friendships f JOIN users u ON u.id=f.user_id WHERE f.friend_id=? AND f.status='pending' ORDER BY f.created_at DESC",u.id);const outgoing=all("SELECT u.id,u.name,u.username,u.photo FROM friendships f JOIN users u ON u.id=f.friend_id WHERE f.user_id=? AND f.status='pending' ORDER BY f.created_at DESC",u.id);return json(res,200,{friends,incoming,outgoing});}
    if(url.pathname==='/api/friends/request'&&req.method==='POST'){const u=requireUser(req,res);if(!u)return;const b=await readBody(req),to=clean(b.userId,100);if(!to||to===u.id||!one('SELECT id FROM users WHERE id=?',to))return json(res,400,{error:'Пользователь не найден'});if(isFriend(u.id,to))return json(res,409,{error:'Вы уже друзья'});const reverse=one("SELECT 1 FROM friendships WHERE user_id=? AND friend_id=? AND status='pending'",to,u.id);if(reverse){q("UPDATE friendships SET status='accepted' WHERE user_id=? AND friend_id=?",to,u.id);q("INSERT OR REPLACE INTO friendships(user_id,friend_id,status,created_at) VALUES(?,?, 'accepted',?)",u.id,to,now());return json(res,200,{ok:true,accepted:true});}q("INSERT OR IGNORE INTO friendships(user_id,friend_id,status,created_at) VALUES(?,?, 'pending',?)",u.id,to,now());return json(res,200,{ok:true});}
    if(url.pathname==='/api/friends/accept'&&req.method==='POST'){const u=requireUser(req,res);if(!u)return;const b=await readBody(req),from=clean(b.userId,100);const r=one("SELECT 1 FROM friendships WHERE user_id=? AND friend_id=? AND status='pending'",from,u.id);if(!r)return json(res,404,{error:'Заявка не найдена'});q("UPDATE friendships SET status='accepted' WHERE user_id=? AND friend_id=?",from,u.id);q("INSERT OR REPLACE INTO friendships(user_id,friend_id,status,created_at) VALUES(?,?, 'accepted',?)",u.id,from,now());return json(res,200,{ok:true});}
    if(url.pathname==='/api/friends/remove'&&req.method==='POST'){const u=requireUser(req,res);if(!u)return;const b=await readBody(req),other=clean(b.userId,100);q('DELETE FROM friendships WHERE (user_id=? AND friend_id=?) OR (user_id=? AND friend_id=?)',u.id,other,other,u.id);return json(res,200,{ok:true});}
    if(url.pathname==='/api/dm'&&req.method==='GET'){const u=requireUser(req,res);if(!u)return;const other=clean(url.searchParams.get('userId'),100);if(!isFriend(u.id,other))return json(res,403,{error:'Личные сообщения доступны друзьям'});const messages=all(`SELECT id,sender_id AS senderId,body,created_at AS at FROM messages WHERE room_id IS NULL AND ((sender_id=? AND recipient_id=?) OR (sender_id=? AND recipient_id=?)) ORDER BY id DESC LIMIT 100`,u.id,other,other,u.id).reverse();return json(res,200,{messages});}
    if(url.pathname==='/api/dm'&&req.method==='POST'){const u=requireUser(req,res);if(!u)return;const b=await readBody(req),to=clean(b.userId,100),body=clean(b.text,2000);if(!isFriend(u.id,to))return json(res,403,{error:'Личные сообщения доступны друзьям'});if(!body)return json(res,400,{error:'Пустое сообщение'});const result=q('INSERT INTO messages(sender_id,recipient_id,body,created_at) VALUES(?,?,?,?)',u.id,to,body,now());const msg={id:Number(result.lastInsertRowid),senderId:u.id,body,at:now()};for(const c of wss.clients)if(c.readyState===WebSocket.OPEN&&c.userId===to)send(c,{t:'dm',message:msg,from:u.id});return json(res,200,{message:msg});}
    return json(res,404,{error:'Not found'});
  }catch(e){console.error(e);return json(res,500,{error:'Внутренняя ошибка сервера'});}
});
const wss=new WebSocketServer({server,maxPayload:16*1024});
function send(ws,data){if(ws.readyState===WebSocket.OPEN)ws.send(JSON.stringify(data));}
function roomFor(id){if(!rooms.has(id))rooms.set(id,{id,clients:new Map(),voice:new Set()});return rooms.get(id)}
function broadcast(room,data,except){for(const c of room.clients.keys())if(c!==except)send(c,data)}
function leave(ws){const room=ws.room;if(!room)return;room.clients.delete(ws);if(room.voice.delete(ws.id))broadcast(room,{t:'voice-left',id:ws.id,name:ws.name});broadcast(room,{t:'member-left',id:ws.id,name:ws.name});ws.room=null;}
wss.on('connection',ws=>{ws.id=crypto.randomUUID();ws.on('message',raw=>{let m;try{m=JSON.parse(raw)}catch{return}if(!m||typeof m.t!=='string')return;
  if(m.t==='join'){const session=authToken(m.token);if(!session){send(ws,{t:'auth-error'});return;}const u=one('SELECT * FROM users WHERE id=?',session.id);if(!u){send(ws,{t:'auth-error'});return;}ws.userId=u.id;ws.name=u.name;q('UPDATE users SET last_seen=? WHERE id=?',now(),u.id);if(ws.room)leave(ws);const id=clean(m.room,48).replace(/[^\w-]/g,'')||'lobby';const room=roomFor(id);ws.room=room;ws.name=u.name;const members=[...room.clients.keys()].map(c=>({id:c.id,name:c.name,inVoice:room.voice.has(c.id)}));room.clients.set(ws,u.name);const snap=roomSnapshot(id);send(ws,{t:'hello',id:ws.id,now:now(),...snap,members});broadcast(room,{t:'member-joined',id:ws.id,name:ws.name},ws);return;}
  const room=ws.room;if(!room)return;const id=room.id;
  if(m.t==='state'){const src=clean(m.src,4),vid=clean(m.vid,40);if(!((src==='yt'&&/^[\w-]{11}$/.test(vid))||(src==='vk'&&/^-?\d+_\d+(?:_\w{6,24})?$/.test(vid))))return;const pos=Number(m.pos);if(!Number.isFinite(pos)||pos<0||pos>2592000)return;const state={src,vid,playing:!!m.playing,pos,at:now(),by:ws.id};q('INSERT INTO rooms(id,state_json,updated_at) VALUES(?,?,?) ON CONFLICT(id) DO UPDATE SET state_json=excluded.state_json,updated_at=excluded.updated_at',id,JSON.stringify(state),now());broadcast(room,{t:'state',now:now(),state});}
  else if(m.t==='feed'){const it=m.item||{};const src=clean(it.src,4),vid=clean(it.vid,40);if(!((src==='yt'&&/^[\w-]{11}$/.test(vid))||(src==='vk'&&/^-?\d+_\d+(?:_\w{6,24})?$/.test(vid))))return;if(Date.now()-(ws.lastFeed||0)<1500)return;ws.lastFeed=Date.now();const by=ws.name;resolveMeta(src,vid).then(meta=>{try{q('INSERT OR IGNORE INTO room_videos(room_id,source,video_id,title,thumbnail,by_user,created_at) VALUES(?,?,?,?,?,?,?)',id,src,vid,meta.title,meta.thumbnail,by,now())}catch{}const item=all('SELECT source AS src,video_id AS vid,title,thumbnail,by_user AS by,created_at AS ts FROM room_videos WHERE room_id=? AND source=? AND video_id=?',id,src,vid)[0];if(item){item.thumbnail=safeThumb(item.src,item.vid,item.thumbnail);broadcast(room,{t:'feed',item})}})}
  else if(m.t==='ev'){const k=clean(m.k,10);if(!['react','mreact','typing'].includes(k))return;const tn=Date.now();if(tn-(ws.lastEv||0)<120)return;ws.lastEv=tn;broadcast(room,{t:'ev',k,from:ws.userId,who:ws.name,e:clean(m.e,8),mid:Number(m.mid)||0},ws);return}
if(m.t==='chat'){const body=clean(m.text,500);if(!body)return;const result=q('INSERT INTO messages(room_id,sender_id,body,created_at) VALUES(?,?,?,?)',id,ws.userId,body,now());const msg={who:ws.name,text:body,me:ws.userId,at:now(),id:Number(result.lastInsertRowid)};broadcast(room,{t:'chat',msg});}
  else if(m.t==='voice-join'){if(room.voice.has(ws.id))return;if(room.voice.size>=6){send(ws,{t:'voice-error',message:'В голосовой комнате максимум 6 участников'});return;}room.voice.add(ws.id);const peers=[...room.voice].filter(x=>x!==ws.id).map(pid=>{const c=[...room.clients.keys()].find(x=>x.id===pid);return{id:pid,name:c?.name||'Участник'}});send(ws,{t:'voice-peers',peers});broadcast(room,{t:'voice-joined',id:ws.id,name:ws.name},ws);}
  else if(m.t==='voice-leave'){if(room.voice.delete(ws.id))broadcast(room,{t:'voice-left',id:ws.id,name:ws.name});}
  else if(m.t==='rtc'){const to=clean(m.to,50),target=[...room.clients.keys()].find(c=>c.id===to&&room.voice.has(c.id));if(!target||!room.voice.has(ws.id))return;const signal=m.signal;if(!signal||!['offer','answer','candidate'].includes(signal.type))return;send(target,{t:'rtc',from:ws.id,signal});}
 });ws.on('close',()=>leave(ws));ws.on('error',()=>leave(ws));});
server.listen(PORT,()=>console.log(`Watch Together listening on ${PORT}; SQLite: ${DB_PATH}`));
