'use strict';
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { DatabaseSync } = require('node:sqlite');
const { WebSocketServer, WebSocket } = require('ws');
const { execFile } = require('child_process');
const { Readable } = require('stream');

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
// Миграции: владелец комнаты, права по умолчанию, участники комнаты
for (const sql of ["ALTER TABLE rooms ADD COLUMN owner_id TEXT", "ALTER TABLE rooms ADD COLUMN defaults_json TEXT"]) { try { db.exec(sql); } catch {} }
db.exec(`CREATE TABLE IF NOT EXISTS room_members(room_id TEXT NOT NULL, user_id TEXT NOT NULL, role TEXT NOT NULL DEFAULT 'member', perms_json TEXT, joined_at INTEGER NOT NULL, last_seen INTEGER NOT NULL, PRIMARY KEY(room_id,user_id));`);
const q = (sql, ...args) => db.prepare(sql).run(...args);
const one = (sql, ...args) => db.prepare(sql).get(...args);
const all = (sql, ...args) => db.prepare(sql).all(...args);
const now = () => Date.now();
const clean = (v,n=200) => String(v ?? '').trim().slice(0,n);
const json = (res,status,data) => { res.writeHead(status, {'content-type':'application/json; charset=utf-8','cache-control':'no-store'}); res.end(JSON.stringify(data)); };
const readBody = req => new Promise((resolve,reject)=>{let raw='';req.on('data',c=>{raw+=c;if(raw.length>100_000)req.destroy()});req.on('end',()=>{try{resolve(raw?JSON.parse(raw):{})}catch{reject(new Error('Некорректный JSON'))}});req.on('error',reject)});
const THUMB_HOSTS = ['userapi.com', 'vk.com', 'vk.ru', 'vkuser.net', 'vkvideo.ru', 'okcdn.ru', 'mycdn.me', 'vk-cdn.net', 'vkuserphoto.ru'];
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
    if (src === 'vk') { const c = vkMetaCache.get(vkKey(vid)); if (c && c.exp > Date.now()) { meta.title = c.title; const t = safeThumb('vk', vid, c.thumbnail); if (t) meta.thumbnail = t; return meta; } }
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
    } else {
      try {
        const it = await vkApiVideo(vid);
        if (it.title) {
          meta.title = clean(it.title, 180);
          const imgs = (it.image || it.thumbs || []).slice().sort((a, b) => (b.width || 0) - (a.width || 0));
          const th = safeThumb('vk', vid, (imgs[0] && imgs[0].url) || (it.first_frame && it.first_frame[0] && it.first_frame[0].url) || '');
          if (th) meta.thumbnail = th;
          return meta;
        }
      } catch (e) { if (VK_SEARCH_DEBUG) console.log('[meta] api не сработал, пробуем yt-dlp:', e.message); }
      const d = JSON.parse(await ytdlp(['--no-playlist', '--skip-download', '--dump-json', vkPageUrl(vid)], 20000));
      if (d.title) meta.title = clean(d.title, 180);
      const th = safeThumb('vk', vid, d.thumbnail); if (th) meta.thumbnail = th;
    }
  } catch {}
  return meta;
}
// ===== Прямое воспроизведение VK (как в Rave): yt-dlp достаёт ссылку, сервер отдаёт поток =====
const YTDLP = process.env.YTDLP_PATH || 'yt-dlp';
const YTDLP_COOKIES = process.env.YTDLP_COOKIES || '';
const MAX_STREAMS = Number(process.env.MAX_STREAMS || 20);
const STREAM_HOSTS = ['userapi.com', 'vkuser.net', 'vk.com', 'vk.ru', 'vkvideo.ru', 'mycdn.me', 'okcdn.ru', 'vk-cdn.net'];
const VKID_RE = /^-?\d+_\d+(?:_\w{6,24})?$/;
const UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36';
execFile(YTDLP, ['--version'], (e, o) => console.log(e ? 'yt-dlp не найден: прямое воспроизведение VK и поиск YouTube без ключа отключены (установите yt-dlp или задайте YTDLP_PATH)' : 'yt-dlp ' + String(o).trim()));
let ytActive = 0;
function ytdlp(args, ms = 25000) {
  return new Promise((resolve, reject) => {
    if (ytActive >= 4) return reject(new Error('Сервер занят, попробуйте через пару секунд'));
    ytActive++;
    const a = ['--no-warnings', '--socket-timeout', '10', ...(YTDLP_COOKIES ? ['--cookies', YTDLP_COOKIES] : []), ...args];
    execFile(YTDLP, a, { timeout: ms, maxBuffer: 8 * 1024 * 1024 }, (err, stdout, stderr) => {
      ytActive--;
      if (err) {
        if (/unable to extract|unsupported url|extractor error|cannot parse|http error 4\d\d|sign in|confirm you/i.test(String(stderr))) maybeUpdateYtdlp('сбой извлечения');
        return reject(new Error(clean(stderr || err.message, 300) || 'yt-dlp: ошибка'));
      }
      resolve(String(stdout));
    });
  });
}
// ===== Автообновление yt-dlp (бинарник обновляет сам себя): при старте, раз в 6 часов и после сбоя =====
// Отключить: YTDLP_AUTOUPDATE=0
const YTDLP_AUTOUPDATE = process.env.YTDLP_AUTOUPDATE !== '0';
let ytUpdating = false, ytLastUpdate = 0;
function maybeUpdateYtdlp(reason, force) {
  if (!YTDLP_AUTOUPDATE || ytUpdating) return;
  if (!force && Date.now() - ytLastUpdate < 3600e3) return; // после сбоя не чаще раза в час
  ytUpdating = true; ytLastUpdate = Date.now();
  execFile(YTDLP, ['-U'], { timeout: 120000 }, (err, out, errOut) => {
    ytUpdating = false;
    const msg = String((out || '') + ' ' + (errOut || '')).replace(/\s+/g, ' ').trim().slice(0, 300);
    console.log('[yt-dlp update] (' + reason + ')', err ? 'ошибка: ' + String(err.message).slice(0, 160) + ' |' : '', msg);
  });
}
if (YTDLP_AUTOUPDATE) {
  setTimeout(() => maybeUpdateYtdlp('старт', true), 20000);
  setInterval(() => maybeUpdateYtdlp('по расписанию', true), 6 * 3600e3);
}
// Самотест воспроизведения VK: задайте YTDLP_SELFTEST=1, результат появится в логах при старте.
if (process.env.YTDLP_SELFTEST === '1') {
  setTimeout(() => {
    const u = process.env.YTDLP_SELFTEST_URL || 'https://vkvideo.ru/video-228512875_456239081';
    ytdlp(['--no-playlist', '-f', 'best[protocol^=http][ext=mp4]/best[protocol^=http]/best', '-g', u], 40000)
      .then(o => { const first = String(o).split('\n').map(x => x.trim()).find(Boolean) || ''; let host = ''; try { host = new URL(first).hostname; } catch {} console.log('[selftest] OK, ссылка получена, хост:', host || '(не распознан)', 'hls=' + /\.m3u8/i.test(first)); })
      .catch(e => console.log('[selftest] ОШИБКА yt-dlp:', e.message));
  }, 3000);
}
// ===== Поиск VK Видео без токена (как гость). Если задан VK_ACCESS_TOKEN, используется официальный API =====
// Отладка: задайте VK_SEARCH_DEBUG=1, в логах Render появятся статусы ответов VK.
const VK_SEARCH_DEBUG = process.env.VK_SEARCH_DEBUG === '1';
function vkUnescape(t) {
  return String(t || '')
    .replace(/\\u([0-9a-fA-F]{4})/g, (_, h) => String.fromCharCode(parseInt(h, 16)))
    .replace(/\\\//g, '/')
    .replace(/&#(\d+);/g, (_, n) => String.fromCharCode(Number(n)))
    .replace(/&#x([0-9a-fA-F]+);/gi, (_, n) => String.fromCharCode(parseInt(n, 16)))
    .replace(/&quot;/g, '"').replace(/&amp;/g, '&').replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&#039;|&apos;/g, "'");
}
function vkParseSearchHtml(html) {
  const text = String(html || '');
  const hits = [];
  const re = /video(-?\d{1,12})_(\d{1,12})/g;
  let m;
  while ((m = re.exec(text))) hits.push({ vid: m[1] + '_' + m[2], at: m.index, end: m.index + m[0].length });
  const items = [], seen = new Set();
  for (let k = 0; k < hits.length && items.length < 18; k++) {
    const h = hits[k];
    if (seen.has(h.vid)) continue;
    seen.add(h.vid);
    // Окно ограничено соседними другими видео, чтобы не подхватить чужое название/обложку
    let prev = k - 1; while (prev >= 0 && hits[prev].vid === h.vid) prev--;
    let next = k + 1; while (next < hits.length && hits[next].vid === h.vid) next++;
    const start = Math.max(prev >= 0 ? hits[prev].end : 0, h.at - 400);
    const stop = Math.min(next < hits.length ? hits[next].at : text.length, h.at + 1400);
    const win = text.slice(start, stop);
    let title = '';
    const tm = win.match(/(?:title|alt|aria-label)=["']([^"']{2,200})["']/i)
      || win.match(/["']title["']\s*:\s*["']((?:[^"'\\]|\\.){2,200})["']/i);
    if (tm) title = clean(vkUnescape(tm[1]), 180);
    const th = win.match(/https?:\\?\/\\?\/[^"'\s<>\\]*?(?:userapi\.com|vkuser\.net|vkvideo\.ru)[^"'\s<>]*?\.(?:jpg|jpeg|png|webp)[^"'\s<>]*/i);
    const thumb = th ? safeThumb('vk', h.vid, vkUnescape(th[0])) : '';
    items.push({ src: 'vk', vid: h.vid, title: title || 'Видео VK', description: '', thumbnail: thumb, channel: 'VK Видео' });
  }
  return items;
}
// --- Анонимный токен VK и поиск через тот же API, что использует сайт vkvideo.ru (без входа) ---
// Константы взяты из реальных запросов сайта. Если VK их поменяет, переопределите через .env.
const VK_WEB_CLIENT_ID = process.env.VK_WEB_CLIENT_ID || '52461373';
const VK_WEB_CLIENT_SECRET = process.env.VK_WEB_CLIENT_SECRET || 'o557NLIkAErNhakXrQ7A';
const VK_WEB_APP_ID = process.env.VK_WEB_APP_ID || '6287487';
const VK_WEB_HEADERS = { 'User-Agent': UA, 'Origin': 'https://vkvideo.ru', 'Referer': 'https://vkvideo.ru/', 'Accept': 'application/json, text/plain, */*', 'Accept-Language': 'ru-RU,ru;q=0.9' };
let vkAnon = { token: '', exp: 0 };
async function vkAnonToken(force) {
  if (!force && vkAnon.token && vkAnon.exp > Date.now() + 60000) return vkAnon.token;
  const body = new URLSearchParams({
    client_secret: VK_WEB_CLIENT_SECRET, client_id: VK_WEB_CLIENT_ID,
    scopes: 'audio_anonymous,video_anonymous,photos_anonymous,profile_anonymous',
    isApiOauthAnonymEnabled: 'false', version: '1', app_id: VK_WEB_APP_ID,
  });
  const r = await fetch('https://login.vk.ru/?act=get_anonym_token', {
    method: 'POST', headers: { ...VK_WEB_HEADERS, 'Content-Type': 'application/x-www-form-urlencoded' },
    body, signal: AbortSignal.timeout(8000),
  });
  const text = await r.text();
  if (VK_SEARCH_DEBUG) console.log('[vk-search] anon token ->', r.status, text.replace(/"access_token":"[^"]+"/, '"access_token":"XXX"').slice(0, 200));
  let d; try { d = JSON.parse(text); } catch { throw new Error('VK: ответ токена не JSON (HTTP ' + r.status + ')'); }
  const t = d && d.data && d.data.access_token;
  if (d.type !== 'okay' || !t) throw new Error('VK не выдал анонимный токен');
  const expSec = Number(d.data.expired_at || d.data.expires || 0);
  vkAnon = { token: t, exp: expSec > 1e9 ? expSec * 1000 : Date.now() + 20 * 60000 };
  return t;
}
function vkParseCatalog(resp) {
  const byId = new Map();
  const addV = v => {
    if (!v) return; const x = v.video || v; let key = '';
    if (x.owner_id != null && x.id != null && !String(x.id).includes('_')) key = x.owner_id + '_' + x.id;
    else if (typeof x.id === 'string' && /^-?\d+_\d+/.test(x.id)) key = x.id.split('_').slice(0, 2).join('_');
    if (key) byId.set(key, x);
  };
  for (const v of (resp.videos || [])) addV(v);
  for (const v of (resp.catalog_videos || [])) addV(v);
  const owners = new Map();
  for (const g of (resp.groups || [])) owners.set(-Math.abs(g.id), g.name);
  for (const u of (resp.profiles || [])) owners.set(u.id, ((u.first_name || '') + ' ' + (u.last_name || '')).trim());
  const main = [], clips = [], seen = new Set();
  for (const sec of ((resp.catalog && resp.catalog.sections) || [])) {
    for (const b of (sec.blocks || [])) {
      if (!Array.isArray(b.videos_ids) || !['catalog_videos', 'videos'].includes(b.data_type)) continue;
      const isClip = b.layout && /short_video/.test(b.layout.name || '');
      for (const id of b.videos_ids) {
        if (!VKID_RE.test(id) || seen.has(id)) continue;
        seen.add(id); (isClip ? clips : main).push(id);
      }
    }
  }
  // Если блоков нет, но массив videos есть, берём его как есть
  if (!seen.size) for (const id of byId.keys()) if (!seen.has(id)) { seen.add(id); main.push(id); }
  return [...main, ...clips].slice(0, 18).map(id => {
    const v = byId.get(id.split('_').slice(0, 2).join('_')) || {};
    const imgs = (v.image || v.thumbs || []).slice().sort((a, b) => (b.width || 0) - (a.width || 0));
    const th = (imgs[0] && imgs[0].url) || (v.first_frame && v.first_frame[0] && v.first_frame[0].url) || v.photo_800 || v.photo_640 || v.photo_320 || '';
    const thumbOk = safeThumb('vk', id, th);
    if (VK_SEARCH_DEBUG && th && !thumbOk) { let h = ''; try { h = new URL(th).hostname; } catch {} console.log('[vk-search] обложка отклонена, хост:', h || th.slice(0, 80)); }
    if (VK_SEARCH_DEBUG && !th && byId.has(id.split('_').slice(0, 2).join('_'))) console.log('[vk-search] у видео нет обложки, поля:', Object.keys(v).join(','));
    return { src: 'vk', vid: id, title: clean(v.title, 180) || 'Видео VK', description: clean(v.description, 300), thumbnail: thumbOk, channel: clean(owners.get(Number(id.split('_')[0])) || 'VK Видео', 80) };
  });
}
// Кэш названий/обложек из поиска: добавление видео в комнату не должно ждать yt-dlp
const vkMetaCache = new Map();
const vkKey = vid => String(vid).split('_').slice(0, 2).join('_');
function vkCacheItems(items) {
  const exp = Date.now() + 3600e3;
  if (vkMetaCache.size > 2000) for (const [k, v] of vkMetaCache) if (v.exp < Date.now()) vkMetaCache.delete(k);
  for (const it of items) if (it.title && it.title !== 'Видео VK') vkMetaCache.set(vkKey(it.vid), { title: it.title, thumbnail: it.thumbnail || '', exp });
}
// Быстрое получение данных видео через API сайта (анонимный токен), вместо запуска yt-dlp
async function vkApiVideo(vid, retried) {
  const [o, i, h] = String(vid).split('_');
  const token = await vkAnonToken(!!retried);
  const body = new URLSearchParams({ videos: o + '_' + i + (h ? '_' + h : ''), access_token: token });
  const r = await fetch(`https://api.vkvideo.ru/method/video.getByIds?v=5.289&client_id=${VK_WEB_CLIENT_ID}`, {
    method: 'POST', headers: { ...VK_WEB_HEADERS, 'Content-Type': 'application/x-www-form-urlencoded' }, body, signal: AbortSignal.timeout(8000),
  });
  const d = await r.json();
  if (d.error) {
    if (!retried && (d.error.error_code === 5 || /token/i.test(d.error.error_msg || ''))) return vkApiVideo(vid, true);
    throw new Error('VK API: ' + clean(d.error.error_msg, 120));
  }
  const resp = d.response;
  const item = Array.isArray(resp) ? resp[0] : (resp && resp.items ? resp.items[0] : null);
  if (VK_SEARCH_DEBUG) console.log('[vk-api] video.getByIds', vid, '->', item ? 'поля: ' + Object.keys(item).join(',') + (item.files ? ' | files: ' + Object.keys(item.files).join(',') : ' | files: нет') : 'пусто');
  if (!item) throw new Error('VK не вернул видео');
  return item;
}
async function vkApiDirectUrl(vid) {
  const item = await vkApiVideo(vid);
  const f = item.files || {};
  const mp4 = Object.keys(f).map(k => { const m = k.match(/^mp4_(\d+)$/); return m ? { h: Number(m[1]), u: f[k] } : null; })
    .filter(x => x && typeof x.u === 'string' && streamHostOk(x.u)).sort((a, b) => b.h - a.h);
  if (!mp4.length) throw new Error('в ответе API нет mp4-ссылок');
  return (mp4.find(x => x.h <= 1080) || mp4[0]).u;
}
async function vkApiGuestSearch(term, retried) {
  const token = await vkAnonToken(!!retried);
  const body = new URLSearchParams({ screen_ref: 'search_video_service', input_method: 'preset_from_link', q: term, access_token: token });
  const url = `https://api.vkvideo.ru/method/catalog.getVideoSearchWeb2?v=5.289&client_id=${VK_WEB_CLIENT_ID}`;
  const r = await fetch(url, { method: 'POST', headers: { ...VK_WEB_HEADERS, 'Content-Type': 'application/x-www-form-urlencoded' }, body, signal: AbortSignal.timeout(10000) });
  const d = await r.json();
  if (VK_SEARCH_DEBUG) console.log('[vk-search] getVideoSearchWeb2 ->', r.status, 'keys=', Object.keys(d.response || d.error || d).join(','), d.error ? JSON.stringify(d.error).slice(0, 200) : '');
  if (d.error) {
    if (!retried && (d.error.error_code === 5 || /token/i.test(d.error.error_msg || ''))) return vkApiGuestSearch(term, true);
    throw new Error('VK API: ' + clean(d.error.error_msg, 120));
  }
  const items = vkParseCatalog(d.response || {});
  if (VK_SEARCH_DEBUG) {
    const rr = d.response || {}, cv = rr.catalog_videos || [];
    console.log('[vk-search] parsed items =', items.length, 'withTitle =', items.filter(x => x.title !== 'Видео VK').length, 'withThumb =', items.filter(x => x.thumbnail).length, 'videos =', (rr.videos || []).length, 'catalog_videos =', cv.length);
    if (cv[0]) console.log('[vk-search] catalog_videos[0] поля:', Object.keys(cv[0].video || cv[0]).join(','));
  }
  vkCacheItems(items);
  return items;
}
async function vkGuestSearch(term) {
  try {
    const items = await vkApiGuestSearch(term);
    if (items.length) return items;
  } catch (e) {
    if (VK_SEARCH_DEBUG) console.log('[vk-search] api error', e.message);
  }
  // Запасной путь: разбор HTML страниц поиска
  const q = encodeURIComponent(term);
  const targets = [
    `https://m.vk.com/video?q=${q}`,
    `https://vkvideo.ru/?q=${q}`,
    `https://vk.com/video?q=${q}`,
  ];
  const headers = { 'User-Agent': UA, 'Accept': 'text/html,application/xhtml+xml', 'Accept-Language': 'ru-RU,ru;q=0.9,en;q=0.5' };
  let blocked = false;
  for (const u of targets) {
    try {
      const r = await fetch(u, { headers, redirect: 'follow', signal: AbortSignal.timeout(8000) });
      const html = await r.text();
      if (VK_SEARCH_DEBUG) console.log('[vk-search]', u, '->', r.status, r.url, 'len=' + html.length);
      if (r.status === 429 || r.status === 403 || /captcha|капч/i.test(html.slice(0, 5000))) blocked = true;
      const items = vkParseSearchHtml(html);
      if (items.length) return items;
    } catch (e) {
      if (VK_SEARCH_DEBUG) console.log('[vk-search]', u, 'error', e.message);
    }
  }
  const err = new Error(blocked
    ? 'VK временно ограничил поиск с сервера (капча). Вставьте ссылку на видео VK или попробуйте позже.'
    : 'Поиск VK без входа сейчас недоступен. Вставьте ссылку на видео VK в поле выше.');
  throw err;
}
function vkPageUrl(vid) { const [o, i, h] = vid.split('_'); return h ? `https://vk.com/video_ext.php?oid=${o}&id=${i}&hash=${h}` : `https://vk.com/video${o}_${i}`; }
function streamHostOk(u) { try { const x = new URL(u); if (x.protocol !== 'https:') return false; const h = x.hostname.toLowerCase(); return STREAM_HOSTS.some(d => h === d || h.endsWith('.' + d)); } catch { return false; } }
const direct = new Map(), inflight = new Map();
async function resolveDirect(vid) {
  const c = direct.get(vid); if (c && c.exp > Date.now()) return c.url;
  if (inflight.has(vid)) return inflight.get(vid);
  const pr = (async () => {
    let url = '';
    try { url = await vkApiDirectUrl(vid); } catch (e) { if (VK_SEARCH_DEBUG) console.log('[stream] API-путь не сработал:', e.message, '— запускаю yt-dlp'); }
    if (!url) {
      const out = await ytdlp(['--no-playlist', '-f', 'best[protocol^=http][ext=mp4]/best[protocol^=http]/best', '-g', vkPageUrl(vid)]);
      url = out.split('\n').map(s => s.trim()).find(Boolean);
    }
    if (!url || !streamHostOk(url)) throw new Error('Не удалось получить ссылку на видео');
    if (/\.m3u8(\?|$)/i.test(url)) throw new Error('Для этого видео доступен только HLS-поток');
    if (direct.size > 300) for (const [k, v] of direct) if (v.exp < Date.now()) direct.delete(k);
    direct.set(vid, { url, exp: Date.now() + 25 * 60 * 1000 });
    return url;
  })().finally(() => inflight.delete(vid));
  inflight.set(vid, pr);
  return pr;
}
let activeStreams = 0;
async function handleStream(req, res, url) {
  const t = authToken(url.searchParams.get('t') || '');
  if (!t || t.k !== 'stream' || !VKID_RE.test(String(t.v || ''))) return json(res, 403, { error: 'Нет доступа' });
  if (activeStreams >= MAX_STREAMS) return json(res, 503, { error: 'Сервер занят, попробуйте позже' });
  let target; try { target = await resolveDirect(t.v); } catch (e) { return json(res, 502, { error: e.message }); }
  const ac = new AbortController(); activeStreams++; let done = false;
  const fin = () => { if (!done) { done = true; activeStreams--; ac.abort(); } };
  res.on('close', fin);
  try {
    const h = { 'user-agent': UA, referer: 'https://vk.com/' }; if (req.headers.range) h.range = req.headers.range;
    const r = await fetch(target, { headers: h, signal: ac.signal });
    if (r.status === 403 || r.status === 404 || r.status === 410) direct.delete(t.v);
    if (!r.ok) { fin(); return json(res, 502, { error: 'Источник недоступен' }); }
    const out = { 'content-type': r.headers.get('content-type') || 'video/mp4', 'accept-ranges': 'bytes', 'cache-control': 'no-store' };
    for (const k of ['content-length', 'content-range']) if (r.headers.get(k)) out[k] = r.headers.get(k);
    res.writeHead(r.status, out);
    Readable.fromWeb(r.body).on('error', fin).pipe(res);
  } catch { fin(); if (!res.headersSent) json(res, 502, { error: 'Ошибка потока' }); else res.end(); }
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
function bearer(req){const p=authToken((req.headers.authorization||'').replace(/^Bearer\s+/i,''));return p&&p.id?p:null;}
function requireUser(req,res){const s=bearer(req);if(!s){json(res,401,{error:'Требуется авторизация'});return null;}const u=one('SELECT * FROM users WHERE id=?',s.id);if(!u){json(res,401,{error:'Пользователь не найден'});return null;}return u;}
function ensureUser(id,name,username='',photo=''){q(`INSERT INTO users(id,name,username,photo,created_at,last_seen) VALUES(?,?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET name=excluded.name, username=COALESCE(NULLIF(excluded.username,''),users.username), photo=COALESCE(NULLIF(excluded.photo,''),users.photo),last_seen=excluded.last_seen`,id,clean(name,50)||'Участник',clean(username,50),clean(photo,500),now(),now());return one('SELECT * FROM users WHERE id=?',id);}
function pair(a,b){return [a,b].sort();}
function isFriend(a,b){return !!one("SELECT 1 AS ok FROM friendships WHERE user_id=? AND friend_id=? AND status='accepted'",a,b);}
function roomSnapshot(id){const r=one('SELECT state_json FROM rooms WHERE id=?',id);const videos=all('SELECT source AS src,video_id AS vid,title,thumbnail,by_user AS by,created_at AS ts FROM room_videos WHERE room_id=? ORDER BY id DESC LIMIT 60',id).map(v=>({...v,thumbnail:safeThumb(v.src,v.vid,v.thumbnail)}));const chat=all('SELECT m.id AS id,m.body AS text,u.name AS who,m.sender_id AS me,m.created_at AS at FROM messages m JOIN users u ON u.id=m.sender_id WHERE m.room_id=? ORDER BY m.id DESC LIMIT 100',id).reverse();return {state:r?.state_json?JSON.parse(r.state_json):null,feed:videos,chat};}
// ===== Роли и права =====
const PERM_KEYS = ['chat', 'video', 'control', 'voice'];
const DEFAULT_PERMS = { chat: true, video: true, control: true, voice: true };
const roleRank = r => r === 'owner' ? 3 : r === 'mod' ? 2 : 1;
const parseJ = (s, f) => { try { return s ? JSON.parse(s) : f; } catch { return f; } };
const deny = (ws, perm) => send(ws, { t: 'denied', perm });
function normPerms(p, base) { const o = { ...base }; if (p && typeof p === 'object') for (const k of PERM_KEYS) if (typeof p[k] === 'boolean') o[k] = p[k]; return o; }
function roomDefaults(id) { return normPerms(parseJ(one('SELECT defaults_json FROM rooms WHERE id=?', id)?.defaults_json, null), DEFAULT_PERMS); }
function effPerms(member, defaults) { if (roleRank(member.role) >= 2) return { ...DEFAULT_PERMS }; return normPerms(parseJ(member.perms_json, null), defaults); }
function can(ws, perm) {
  const room = ws.room; if (!room || !ws.userId) return false;
  const m = one('SELECT role,perms_json FROM room_members WHERE room_id=? AND user_id=?', room.id, ws.userId);
  return !!m && !!effPerms(m, roomDefaults(room.id))[perm];
}
function ensureMember(roomId, userId) {
  let r = one('SELECT owner_id FROM rooms WHERE id=?', roomId);
  if (!r) { q('INSERT INTO rooms(id,state_json,updated_at,owner_id) VALUES(?,NULL,?,?)', roomId, now(), userId); r = { owner_id: userId }; }
  else if (!r.owner_id) { q('UPDATE rooms SET owner_id=? WHERE id=?', userId, roomId); r.owner_id = userId; }
  const role = r.owner_id === userId ? 'owner' : 'member';
  q(`INSERT INTO room_members(room_id,user_id,role,joined_at,last_seen) VALUES(?,?,?,?,?)
     ON CONFLICT(room_id,user_id) DO UPDATE SET last_seen=excluded.last_seen, role=CASE WHEN excluded.role='owner' THEN 'owner' ELSE room_members.role END`,
    roomId, userId, role, now(), now());
}
function rosterOf(room) {
  const defaults = roomDefaults(room.id); const online = new Map();
  for (const c of room.clients.keys()) if (c.userId) online.set(c.userId, !!online.get(c.userId) || room.voice.has(c.id));
  const members = all('SELECT m.user_id AS id,m.role,m.perms_json,m.last_seen AS lastSeen,u.name,u.username,u.photo FROM room_members m JOIN users u ON u.id=m.user_id WHERE m.room_id=? ORDER BY m.joined_at LIMIT 200', room.id)
    .map(r => ({ id: r.id, name: r.name, username: r.username, photo: r.photo, role: r.role, lastSeen: r.lastSeen, online: online.has(r.id), inVoice: !!online.get(r.id), perms: effPerms(r, defaults) }));
  members.sort((a, b) => (b.online - a.online) || (roleRank(b.role) - roleRank(a.role)));
  return { members, defaults };
}
function sendRoster(room) { const r = rosterOf(room); for (const c of room.clients.keys()) send(c, { t: 'roster', ...r }); }
function applyRoomSettings(ws, room, m) {
  const mine = one('SELECT role FROM room_members WHERE room_id=? AND user_id=?', room.id, ws.userId);
  if (!mine || roleRank(mine.role) < 2) return deny(ws, 'manage');
  if (m.scope === 'defaults') {
    const next = normPerms(m.perms, roomDefaults(room.id));
    q('UPDATE rooms SET defaults_json=?,updated_at=? WHERE id=?', JSON.stringify(next), now(), room.id);
  } else if (m.scope === 'member') {
    const uid = clean(m.userId, 100);
    const t = one('SELECT role,perms_json FROM room_members WHERE room_id=? AND user_id=?', room.id, uid);
    const mr = roleRank(mine.role);
    if (!t || uid === ws.userId || t.role === 'owner' || (mr < 3 && roleRank(t.role) >= mr)) return deny(ws, 'manage');
    if (m.role !== undefined) {
      if (mine.role !== 'owner' || !['member', 'mod'].includes(m.role)) return deny(ws, 'manage');
      q('UPDATE room_members SET role=? WHERE room_id=? AND user_id=?', m.role, room.id, uid);
    }
    if (m.reset) q('UPDATE room_members SET perms_json=NULL WHERE room_id=? AND user_id=?', room.id, uid);
    else if (m.perms && typeof m.perms === 'object') {
      const cur = parseJ(t.perms_json, {}) || {};
      for (const k of PERM_KEYS) if (typeof m.perms[k] === 'boolean') cur[k] = m.perms[k];
      q('UPDATE room_members SET perms_json=? WHERE room_id=? AND user_id=?', JSON.stringify(cur), room.id, uid);
    }
  } else return;
  // тем, у кого отняли голос, — выход из голосовой комнаты
  for (const c of [...room.clients.keys()]) if (room.voice.has(c.id) && !can(c, 'voice')) {
    room.voice.delete(c.id); broadcast(room, { t: 'voice-left', id: c.id, name: c.name }); send(c, { t: 'voice-error', message: 'Голосовой чат отключён для вас' });
  }
  sendRoster(room);
}
const rooms = new Map();
const server=http.createServer(async(req,res)=>{
  const url=new URL(req.url,'http://localhost');
  if(req.method==='GET'&&url.pathname==='/health')return json(res,200,{ok:true,database:'sqlite',rooms:rooms.size});
  if(req.method==='GET'&&(url.pathname==='/'||url.pathname==='/index.html')){res.writeHead(200,{'content-type':'text/html; charset=utf-8','cache-control':'no-store'});return fs.createReadStream(path.join(__dirname,'public','index.html')).pipe(res)}
  if(req.method==='GET'&&url.pathname==='/stream')return handleStream(req,res,url);
  try {
    if(req.method==='POST'&&url.pathname==='/api/auth'){
      const b=await readBody(req);let tg=verifyTelegram(b.initData);let id,name,username,photo;
      if(tg){id=`tg:${tg.id}`;name=[tg.first_name,tg.last_name].filter(Boolean).join(' ')||'Участник';username=tg.username||'';photo=tg.photo_url||'';}
      else {if(!ALLOW_GUESTS)return json(res,401,{error:'Откройте приложение через Telegram'});const prev=bearer(req);id=(prev&&/^guest:[0-9a-f-]{36}$/.test(prev.id)&&one('SELECT 1 AS ok FROM users WHERE id=?',prev.id))?prev.id:`guest:${crypto.randomUUID()}`;name=clean(b.name,50)||'Гость';username='';photo='';}
      const u=ensureUser(id,name,username,photo);const token=sign({id:u.id,exp:Date.now()+30*86400*1000});return json(res,200,{token,user:u});
    }
    if(req.method==='GET'&&url.pathname==='/api/me'){const u=requireUser(req,res);if(!u)return;return json(res,200,{user:u});}
    if(url.pathname==='/api/stream-url'&&req.method==='GET'){
      const u=requireUser(req,res);if(!u)return;const source=url.searchParams.get('source'),id=clean(url.searchParams.get('id'),60);
      if(source!=='vk'||!VKID_RE.test(id))return json(res,400,{error:'Некорректное видео'});
      try{await resolveDirect(id)}catch(e){console.log('[stream] не удалось получить ссылку для',id,'->',e.message);return json(res,502,{error:e.message})}
      const t=sign({k:'stream',v:id,exp:Date.now()+6*3600*1000});return json(res,200,{url:'/stream?t='+encodeURIComponent(t)});
    }
    if(url.pathname==='/api/video-info'&&req.method==='GET'){
      const u=requireUser(req,res);if(!u)return;const source=url.searchParams.get('source'),id=clean(url.searchParams.get('id'),40);
      if(!((source==='yt'&&/^[\w-]{11}$/.test(id))||(source==='vk'&&/^-?\d+_\d+(?:_\w{6,24})?$/.test(id))))return json(res,400,{error:'Некорректное видео'});
      const meta=await resolveMeta(source,id);return json(res,200,{title:meta.title,thumbnail:meta.thumbnail,channel:source==='yt'?'YouTube':'VK Видео'});
    }
    if(url.pathname==='/api/search'&&req.method==='GET'){
      const u=requireUser(req,res);if(!u)return;const provider=url.searchParams.get('provider');const term=clean(url.searchParams.get('q'),120);if(term.length<2)return json(res,400,{error:'Введите хотя бы 2 символа'});
      if(provider==='youtube'){
        if(!YOUTUBE_API_KEY){
          try{const d=JSON.parse(await ytdlp(['--flat-playlist','--dump-single-json','ytsearch18:'+term],30000));
            return json(res,200,{items:(d.entries||[]).filter(x=>x&&/^[\w-]{11}$/.test(x.id||'')).map(x=>({src:'yt',vid:x.id,title:clean(x.title,180)||'Видео',description:'',thumbnail:safeThumb('yt',x.id,''),channel:clean(x.channel||x.uploader||'YouTube',80)}))});
          }catch(e){return json(res,503,{error:'Поиск YouTube: добавьте YOUTUBE_API_KEY или установите yt-dlp ('+e.message+')'})}
        }
        const api=new URL('https://www.googleapis.com/youtube/v3/search');api.search=new URLSearchParams({part:'snippet',type:'video',maxResults:'18',q:term,key:YOUTUBE_API_KEY}).toString();const r=await fetchT(api);const d=await r.json();if(!r.ok)return json(res,502,{error:d.error?.message||'Ошибка YouTube API'});
        return json(res,200,{items:(d.items||[]).map(x=>({src:'yt',vid:x.id.videoId,title:x.snippet.title,description:x.snippet.description,thumbnail:safeThumb('yt',x.id.videoId,''),channel:x.snippet.channelTitle}))});
      }
      if(provider==='vk'){
        if(!VK_ACCESS_TOKEN){try{return json(res,200,{items:await vkGuestSearch(term)})}catch(e){return json(res,503,{error:e.message})}}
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
function leave(ws){const room=ws.room;if(!room)return;room.clients.delete(ws);if(room.voice.delete(ws.id))broadcast(room,{t:'voice-left',id:ws.id,name:ws.name});if(ws.userId){try{q('UPDATE room_members SET last_seen=? WHERE room_id=? AND user_id=?',now(),room.id,ws.userId)}catch{}}ws.room=null;if(room.clients.size)sendRoster(room);else rooms.delete(room.id);}
wss.on('connection',ws=>{ws.id=crypto.randomUUID();ws.isAlive=true;ws.on('pong',()=>{ws.isAlive=true});ws.on('message',raw=>{ws.isAlive=true;let m;try{m=JSON.parse(raw)}catch{return}if(!m||typeof m.t!=='string')return;
  if(m.t==='join'){const session=authToken(m.token);if(!session||!session.id){send(ws,{t:'auth-error'});return;}const u=one('SELECT * FROM users WHERE id=?',session.id);if(!u){send(ws,{t:'auth-error'});return;}ws.userId=u.id;ws.name=u.name;q('UPDATE users SET last_seen=? WHERE id=?',now(),u.id);if(ws.room)leave(ws);const id=clean(m.room,48).replace(/[^\w-]/g,'')||'lobby';const room=roomFor(id);ws.room=room;ws.name=u.name;room.clients.set(ws,u.name);ensureMember(id,u.id);const snap=roomSnapshot(id);send(ws,{t:'hello',id:ws.id,now:now(),userId:u.id,...snap,...rosterOf(room)});sendRoster(room);return;}
  if(m.t==='ping'){send(ws,{t:'pong'});return;}
  const room=ws.room;if(!room)return;const id=room.id;
  if(m.t==='state'){const src=clean(m.src,4),vid=clean(m.vid,40);if(!((src==='yt'&&/^[\w-]{11}$/.test(vid))||(src==='vk'&&/^-?\d+_\d+(?:_\w{6,24})?$/.test(vid))))return;const pos=Number(m.pos);if(!Number.isFinite(pos)||pos<0||pos>2592000)return;const prevSt=parseJ(one('SELECT state_json FROM rooms WHERE id=?',id)?.state_json,null);const changing=!prevSt||prevSt.src!==src||prevSt.vid!==vid;const need=changing?'video':'control';if(!can(ws,need))return deny(ws,need);const state={src,vid,playing:!!m.playing,pos,at:now(),by:ws.id};q('INSERT INTO rooms(id,state_json,updated_at) VALUES(?,?,?) ON CONFLICT(id) DO UPDATE SET state_json=excluded.state_json,updated_at=excluded.updated_at',id,JSON.stringify(state),now());broadcast(room,{t:'state',now:now(),state});}
  else if(m.t==='feed'){if(!can(ws,'video'))return deny(ws,'video');const it=m.item||{};const src=clean(it.src,4),vid=clean(it.vid,40);if(!((src==='yt'&&/^[\w-]{11}$/.test(vid))||(src==='vk'&&/^-?\d+_\d+(?:_\w{6,24})?$/.test(vid))))return;if(Date.now()-(ws.lastFeed||0)<1500)return;ws.lastFeed=Date.now();const by=ws.name;resolveMeta(src,vid).then(meta=>{try{q('INSERT OR IGNORE INTO room_videos(room_id,source,video_id,title,thumbnail,by_user,created_at) VALUES(?,?,?,?,?,?,?)',id,src,vid,meta.title,meta.thumbnail,by,now())}catch{}const item=all('SELECT source AS src,video_id AS vid,title,thumbnail,by_user AS by,created_at AS ts FROM room_videos WHERE room_id=? AND source=? AND video_id=?',id,src,vid)[0];if(item){item.thumbnail=safeThumb(item.src,item.vid,item.thumbnail);broadcast(room,{t:'feed',item})}})}
  else if(m.t==='ev'){const k=clean(m.k,10);if(!['react','mreact','typing'].includes(k))return;if(!can(ws,'chat'))return;const tn=Date.now();if(tn-(ws.lastEv||0)<120)return;ws.lastEv=tn;broadcast(room,{t:'ev',k,from:ws.userId,who:ws.name,e:clean(m.e,8),mid:Number(m.mid)||0},ws);return}
if(m.t==='chat'){if(!can(ws,'chat'))return deny(ws,'chat');const body=clean(m.text,500);if(!body)return;const result=q('INSERT INTO messages(room_id,sender_id,body,created_at) VALUES(?,?,?,?)',id,ws.userId,body,now());const msg={who:ws.name,text:body,me:ws.userId,at:now(),id:Number(result.lastInsertRowid)};broadcast(room,{t:'chat',msg});}
  else if(m.t==='voice-join'){if(room.voice.has(ws.id))return;if(!can(ws,'voice'))return deny(ws,'voice');if(room.voice.size>=6){send(ws,{t:'voice-error',message:'В голосовой комнате максимум 6 участников'});return;}room.voice.add(ws.id);const peers=[...room.voice].filter(x=>x!==ws.id).map(pid=>{const c=[...room.clients.keys()].find(x=>x.id===pid);return{id:pid,name:c?.name||'Участник'}});send(ws,{t:'voice-peers',peers});broadcast(room,{t:'voice-joined',id:ws.id,name:ws.name},ws);sendRoster(room);}
  else if(m.t==='voice-leave'){if(room.voice.delete(ws.id)){broadcast(room,{t:'voice-left',id:ws.id,name:ws.name});sendRoster(room);}}
  else if(m.t==='rtc'){const to=clean(m.to,50),target=[...room.clients.keys()].find(c=>c.id===to&&room.voice.has(c.id));if(!target||!room.voice.has(ws.id))return;const signal=m.signal;if(!signal||!['offer','answer','candidate'].includes(signal.type))return;send(target,{t:'rtc',from:ws.id,signal});}
  else if(m.t==='room-set'){applyRoomSettings(ws,room,m);}
 });ws.on('close',()=>leave(ws));ws.on('error',()=>leave(ws));});
// Мёртвые соединения (приложение свернули/сеть пропала) закрываем, чтобы комната не держала «призраков»
const heartbeat=setInterval(()=>{for(const c of wss.clients){if(c.isAlive===false){c.terminate();continue}c.isAlive=false;try{c.ping()}catch{}}},25000);
wss.on('close',()=>clearInterval(heartbeat));
server.listen(PORT,()=>console.log(`Watch Together listening on ${PORT}; SQLite: ${DB_PATH}`));
