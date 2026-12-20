'use strict';
/* Кошелёк на сервере: монеты и алмазы хранятся здесь, телефон только показывает.
   POST /api/wallet {uid,key,coins,gems} -> {ok,coins,gems}
   Клиент присылает то, сколько у него сейчас; сервер сверяет со своим числом:
   - больше -> «заработал»: принимается, но не больше лимитов (за одно начисление и за час);
   - меньше -> «потратил»: принимается, только если хватает денег;
   Сервер ВСЕГДА отвечает своим числом, и телефон обязан с ним согласиться. */
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');

const N = (k, d) => (process.env[k] != null && process.env[k] !== '' ? +process.env[k] : d);
const CFG = {
  initCoins: N('INIT_COINS', 30000), initGems: N('INIT_GEMS', 300),   /* сколько принимаем при первой регистрации (перенос накопленного) */
  graceMs: N('GRACE_MS', 120000),                                      /* первые 2 минуты после регистрации действуют лимиты регистрации */
  opCoins: N('OP_MAX_COINS', 10000), hourCoins: N('HOUR_COINS', 20000),
  opGems: N('OP_MAX_GEMS', 200), hourGems: N('HOUR_GEMS', 100),
  minGap: N('MIN_GAP_MS', 250), ipPerMin: N('IP_PER_MIN', 120),
  fbUrl: (process.env.FB_URL || '').replace(/\/$/, ''), fbSecret: process.env.FB_SECRET || '',
  file: process.env.WALLET_FILE || path.join(__dirname, 'wallets.json'),
};
const HOUR = 3600000;
const sha = s => crypto.createHash('sha256').update(String(s)).digest('hex');
const same = (a, b) => { const x = Buffer.from(a), y = Buffer.from(b); return x.length === y.length && crypto.timingSafeEqual(x, y); };

/* ---- хранилище: Firebase (если заданы FB_URL и FB_SECRET), иначе файл ---- */
const mem = new Map();
let fileData = null, dirty = false;
function loadFile() { if (fileData) return; try { fileData = JSON.parse(fs.readFileSync(CFG.file, 'utf8')); } catch (e) { fileData = {}; } }
setInterval(() => { if (dirty && fileData) { dirty = false; try { fs.writeFileSync(CFG.file, JSON.stringify(fileData)); } catch (e) {} } }, 3000).unref();
async function fb(method, p, body) {
  const r = await fetch(CFG.fbUrl + '/srvwallet/' + p + '.json?auth=' + encodeURIComponent(CFG.fbSecret), { method, body: body ? JSON.stringify(body) : undefined, headers: { 'Content-Type': 'application/json' } });
  if (!r.ok) throw new Error('fb ' + r.status);
  return r.json();
}
async function load(uid) {
  if (mem.has(uid)) return mem.get(uid);
  let rec = null;
  if (CFG.fbUrl && CFG.fbSecret) rec = await fb('GET', uid); else { loadFile(); rec = fileData[uid] || null; }
  if (rec) mem.set(uid, rec);
  return rec;
}
async function save(uid, rec) {
  mem.set(uid, rec);
  if (CFG.fbUrl && CFG.fbSecret) await fb('PUT', uid, rec); else { loadFile(); fileData[uid] = rec; dirty = true; }
}

/* ---- логика ---- */
const locks = new Map();                 /* на один uid — одна операция за раз */
async function withLock(uid, fn) {
  const prev = locks.get(uid) || Promise.resolve();
  let done; const cur = new Promise(r => (done = r));
  locks.set(uid, prev.then(() => cur));
  await prev;
  try { return await fn(); } finally { done(); if (locks.get(uid) === cur || true) setTimeout(() => { if (locks.get(uid) && locks.size > 5000) locks.delete(uid); }, 0); }
}
const int = v => { v = Math.floor(+v); return Number.isFinite(v) ? v : 0; };

function applyOne(rec, t, claim, now, grace) {
  const op = t === 'coins' ? CFG.opCoins : CFG.opGems, hr = t === 'coins' ? CFG.hourCoins : CFG.hourGems;
  const ini = t === 'coins' ? CFG.initCoins : CFG.initGems;
  const bal = rec[t] || 0, d = claim - bal;
  if (d === 0) return { rej: 0 };
  if (d < 0) { if (claim < 0) return { rej: -d }; rec[t] = claim; return { rej: 0 }; }     /* трата: нельзя уйти в минус */
  const log = (rec.log && rec.log[t]) || [];
  const cut = now - HOUR, keep = log.filter(e => e[0] > cut);
  const used = keep.reduce((s, e) => s + e[1], 0);
  let allow = Math.min(d, grace ? ini - Math.min(ini, used) : Math.min(op, hr - used));
  if (allow < 0) allow = 0;
  if (allow > 0) { keep.push([now, allow]); rec[t] = bal + allow; }
  rec.log = rec.log || {}; rec.log[t] = keep;
  return { rej: d - allow };
}

const ipHits = new Map();
setInterval(() => ipHits.clear(), 60000).unref();

async function handle(body, ip) {
  const uid = String(body.uid || ''), key = String(body.key || '');
  if (!/^[A-Za-z0-9_-]{12,40}$/.test(uid) || key.length < 16 || key.length > 80) return [400, { ok: false, e: 'bad' }];
  const n = (ipHits.get(ip) || 0) + 1; ipHits.set(ip, n);
  if (n > CFG.ipPerMin) return [429, { ok: false, e: 'rate' }];
  return withLock(uid, async () => {
    const now = Date.now();
    let rec = await load(uid);
    const cc = Math.max(0, int(body.coins)), cg = Math.max(0, int(body.gems));
    if (!rec) {
      rec = { h: sha(key), coins: Math.min(cc, CFG.initCoins), gems: Math.min(cg, CFG.initGems), t0: now, last: now, log: {} };
      await save(uid, rec);
      return [200, { ok: true, coins: rec.coins, gems: rec.gems, reg: 1 }];
    }
    if (!same(rec.h, sha(key))) return [403, { ok: false, e: 'key' }];
    if (now - (rec.last || 0) < CFG.minGap) return [200, { ok: true, coins: rec.coins, gems: rec.gems, slow: 1 }];
    const grace = now - rec.t0 < CFG.graceMs;
    const a = applyOne(rec, 'coins', int(body.coins), now, grace), b = applyOne(rec, 'gems', int(body.gems), now, grace);
    rec.last = now;
    await save(uid, rec);
    return [200, { ok: true, coins: rec.coins, gems: rec.gems, rej: { coins: a.rej, gems: b.rej } }];
  });
}

/* подключается в http-сервер: возвращает true, если запрос обработан */
function route(req, res) {
  const h = { 'Content-Type': 'application/json; charset=utf-8', 'Access-Control-Allow-Origin': '*', 'Access-Control-Allow-Headers': 'Content-Type', 'Access-Control-Allow-Methods': 'POST, OPTIONS', 'Cache-Control': 'no-store' };
  if (!req.url.startsWith('/api/wallet')) return false;
  if (req.method === 'OPTIONS') { res.writeHead(204, h); res.end(); return true; }
  if (req.method !== 'POST') { res.writeHead(405, h); res.end('{"ok":false}'); return true; }
  let s = '', big = false;
  req.on('data', c => { s += c; if (s.length > 2000) { big = true; req.destroy(); } });
  req.on('end', async () => {
    if (big) return;
    let o; try { o = JSON.parse(s); } catch (e) { res.writeHead(400, h); res.end('{"ok":false}'); return; }
    const ip = String(req.headers['x-forwarded-for'] || req.socket.remoteAddress || '').split(',')[0].trim();
    try { const [code, out] = await handle(o || {}, ip); res.writeHead(code, h); res.end(JSON.stringify(out)); }
    catch (e) { res.writeHead(500, h); res.end('{"ok":false,"e":"srv"}'); }
  });
  return true;
}
module.exports = { route, handle, CFG };
