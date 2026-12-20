'use strict';
/* Игровой сервер комнат (Free Fire-стиль): дуэль, битва отрядов, королевская битва.
   Один процесс, WebSocket. Хранит комнаты только в памяти (ничего не пишет на диск).
   Протокол: JSON-сообщения {t:'...'}. Подробности в README.md */
const http = require('http');
const { WebSocketServer } = require('ws');
const wallet = require('./wallet');

const PORT = process.env.PORT || 3000;
const MODES = { duel: 2, rank: 2, squad: 4, br: 30 };    /* squad: максимум 4 (хозяин + 3 друга), реальный размер берётся из настроек 2..4 */   /* вместимость комнат по режимам */
const MAX_ROOMS = 300;                 /* всего комнат на сервере */
const MAX_CONN = 400;                  /* всего подключений */
const MAX_MSG = 16384;                 /* максимальный размер сообщения, байт (снимок боя отряда) */
const RATE = 40;                       /* сообщений в секунду от одного игрока */
const QUICK_MS = 10 * 1000;              /* сколько ждём игроков в быстром подборе */
const IDLE_MS = 30 * 60 * 1000;        /* комната без сообщений 30 минут удаляется */
const CODE_CH = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';

const rooms = new Map();               /* code -> room */
let conns = 0;

function code() {
  for (let k = 0; k < 50; k++) {
    let c = '';
    for (let i = 0; i < 5; i++) c += CODE_CH[(Math.random() * CODE_CH.length) | 0];
    if (!rooms.has(c)) return c;
  }
  return null;
}
const clean = (s, n) => String(s == null ? '' : s).replace(/[\u0000-\u001f<>]/g, '').slice(0, n);
const send = (ws, o) => { if (ws.readyState === 1) { try { ws.send(JSON.stringify(o)); } catch (e) {} } };

function roleOf(room) {               /* первый - 'h' (хозяин), второй - 'g', дальше p3, p4... */
  const used = new Set(room.players.map(p => p.role));
  if (!used.has('h')) return 'h';
  if (!used.has('g')) return 'g';
  for (let i = 3; i <= room.size; i++) if (!used.has('p' + i)) return 'p' + i;
  return null;
}
function slotOf(role) {               /* h -> 0, g -> 1, p3 -> 2, p4 -> 3: постоянный номер места в отряде */
  if (role === 'h') return 0;
  if (role === 'g') return 1;
  return (parseInt(String(role).slice(1), 10) || 3) - 1;
}
function publicRoom(room) {
  const o = { code: room.code, cfg: room.cfg, st: room.st, size: room.size, h: null, g: null, players: [], ps: [] };
  for (let i = 0; i < room.size; i++) o.ps.push(null);
  for (const p of room.players) {
    const v = { role: p.role, id: p.uid, n: p.name };
    o.players.push(v);
    const si = slotOf(p.role); if (si >= 0 && si < o.ps.length) o.ps[si] = v;
    if (p.role === 'h') o.h = v;
    if (p.role === 'g') o.g = v;
  }
  return o;
}
function broadcast(room, o, except) { for (const p of room.players) if (p.ws !== except) send(p.ws, o); }
function startRoom(room, now) { room.st = 'play'; room.startAt = now || Date.now(); pushRoom(room); }
function pushRoom(room) { broadcast(room, { t: 'room', room: publicRoom(room) }); }

function removePlayer(ws) {
  const room = ws.room; if (!room) return;
  ws.room = null;
  const i = room.players.findIndex(p => p.ws === ws);
  if (i < 0) return;
  const gone = room.players[i];
  room.players.splice(i, 1);
  if (gone.role === 'h' || room.players.length === 0) {      /* хозяин ушёл - комната закрывается */
    broadcast(room, { t: 'closed', reason: 'host_left' });
    for (const p of room.players) p.ws.room = null;
    rooms.delete(room.code);
  } else {
    broadcast(room, { t: 'left', role: gone.role });
    if (room.st === 'play') { const h = room.players.find(p => p.role === 'h'); if (h) send(h.ws, { t: 'gone', i: slotOf(gone.role) }); }   /* хозяин отряда заменит ушедшего ботом */
    if (room.st === 'play') { /* матч идёт: остальные узнают, кто вышел */ }
    pushRoom(room);
  }
}

const server = http.createServer((req, res) => {
  if (wallet.route(req, res)) return;
  const h = { 'Content-Type': 'application/json; charset=utf-8', 'Access-Control-Allow-Origin': '*', 'Cache-Control': 'no-store' };
  if (req.url === '/' || req.url.startsWith('/health')) {
    res.writeHead(200, h);
    res.end(JSON.stringify({ ok: true, name: 'ff-game-server', rooms: rooms.size, players: conns, up: Math.round(process.uptime()) }));
  } else { res.writeHead(404, h); res.end('{"ok":false}'); }
});

const wss = new WebSocketServer({ server, maxPayload: MAX_MSG, perMessageDeflate: false });

wss.on('connection', (ws) => {
  if (conns >= MAX_CONN) { send(ws, { t: 'error', e: 'busy' }); ws.close(); return; }
  conns++;
  ws.room = null; ws.alive = true; ws.tokens = RATE; ws.tokAt = Date.now(); ws.uid = ''; ws.name = '';
  send(ws, { t: 'hello', modes: MODES });
  ws.on('pong', () => { ws.alive = true; });

  ws.on('message', (raw) => {
    const now = Date.now();                                     /* ограничение частоты */
    ws.tokens = Math.min(RATE, ws.tokens + (now - ws.tokAt) / 1000 * RATE); ws.tokAt = now;
    if (--ws.tokens < 0) return;
    let m; try { m = JSON.parse(raw); } catch (e) { return; }
    if (!m || typeof m.t !== 'string') return;
    const room = ws.room;
    if (room) room.last = now;

    switch (m.t) {
      case 'ping': send(ws, { t: 'pong', c: m.c, s: now }); break;

      case 'create': {
        if (room) return send(ws, { t: 'error', e: 'already_in_room' });
        if (rooms.size >= MAX_ROOMS) return send(ws, { t: 'error', e: 'server_full' });
        const cfg = (m.cfg && typeof m.cfg === 'object') ? m.cfg : {};
        const mode = MODES[cfg.mode] ? cfg.mode : 'duel';
        const c = code(); if (!c) return send(ws, { t: 'error', e: 'server_full' });
        ws.uid = clean(m.uid, 24); ws.name = clean(m.name, 16) || 'Игрок';
        const size = mode === 'squad' ? Math.max(2, Math.min(4, +cfg.size || 4)) : MODES[mode];
        const r = { code: c, cfg: { mode, rounds: +cfg.rounds || 7, hs: cfg.hs ? 1 : 0, style: clean(cfg.style, 8) || 'def', zone: cfg.zone ? 1 : 0, abil: cfg.abil ? 1 : 0, size },
                    size, st: 'wait', players: [], pass: m.pass ? clean(m.pass, 12) : '', last: now };
        r.cfg.name = clean(cfg.name, 20);
        r.cfg.lock = r.pass ? 1 : 0;
        r.players.push({ ws, role: 'h', uid: ws.uid, name: ws.name });
        rooms.set(c, r); ws.room = r;
        send(ws, { t: 'created', code: c, role: 'h' });
        pushRoom(r);
        break;
      }

      case 'join': {
        if (room) return send(ws, { t: 'error', e: 'already_in_room' });
        const r = rooms.get(clean(m.code, 5).toUpperCase());
        if (!r) return send(ws, { t: 'error', e: 'no_room' });
        if (r.pass && r.pass !== clean(m.pass, 12)) return send(ws, { t: 'error', e: 'bad_pass' });
        if (r.st !== 'wait') return send(ws, { t: 'error', e: 'already_started' });
        const role = roleOf(r); if (!role || r.players.length >= r.size) return send(ws, { t: 'error', e: 'room_full' });
        ws.uid = clean(m.uid, 24); ws.name = clean(m.name, 16) || 'Игрок';
        r.players.push({ ws, role, uid: ws.uid, name: ws.name }); ws.room = r; r.last = now;
        send(ws, { t: 'joined', code: r.code, role });
        pushRoom(r);
        break;
      }

      case 'start': {                       /* только хозяин запускает матч */
        if (!room) return;
        const me = room.players.find(p => p.ws === ws);
        if (!me || me.role !== 'h') return send(ws, { t: 'error', e: 'not_host' });
        if (room.players.length < 2 && room.cfg.mode !== 'br') return send(ws, { t: 'error', e: 'need_players' });
        room.st = 'play'; room.startAt = now;
        pushRoom(room);
        break;
      }

      case 'cfg': {                         /* хозяин меняет настройки до старта */
        if (!room || room.st !== 'wait') return;
        const me = room.players.find(p => p.ws === ws);
        if (!me || me.role !== 'h' || !m.cfg || typeof m.cfg !== 'object') return;
        const c = m.cfg;
        if (c.rounds != null) room.cfg.rounds = Math.max(1, Math.min(15, +c.rounds || 7));
        if (c.hs != null) room.cfg.hs = c.hs ? 1 : 0;
        if (c.style != null) room.cfg.style = clean(c.style, 8) || 'def';
        if (c.zone != null) room.cfg.zone = c.zone ? 1 : 0;
        if (c.abil != null) room.cfg.abil = c.abil ? 1 : 0;
        pushRoom(room);
        break;
      }

      case 'chat': {
        if (!room) return;
        const me = room.players.find(p => p.ws === ws); if (!me) return;
        const text = clean(m.text, 80); if (!text) return;
        broadcast(room, { t: 'chat', n: me.name, text, role: me.role });
        break;
      }

      case 'rt': {                          /* положение/состояние игрока -> всем остальным в комнате */
        if (!room || room.st !== 'play' || !m.p || typeof m.p !== 'object') return;
        const me = room.players.find(p => p.ws === ws); if (!me) return;
        broadcast(room, { t: 'rt', from: me.role, p: m.p }, ws);
        break;
      }

      case 'ev': {                          /* событие (урон) -> всем остальным; урон ограничен */
        if (!room || room.st !== 'play' || !m.ev || typeof m.ev !== 'object') return;
        const me = room.players.find(p => p.ws === ws); if (!me) return;
        const ev = { n: m.ev.n | 0, d: Math.max(0, Math.min(250, +m.ev.d || 0)), h: m.ev.h ? 1 : 0 };
        broadcast(room, { t: 'ev', from: me.role, ev }, ws);
        break;
      }

      case 'g': {                           /* отряд: игровые данные. to: 'h' - хозяину, 'all' - всем остальным, число - игроку с этим местом */
        if (!room || room.st !== 'play' || room.cfg.mode !== 'squad' || m.d == null || typeof m.d !== 'object') return;
        const me = room.players.find(p => p.ws === ws); if (!me) return;
        const out = { t: 'g', i: slotOf(me.role), d: m.d };
        if (m.to === 'h') { const h = room.players.find(p => p.role === 'h'); if (h && h.ws !== ws) send(h.ws, out); }
        else if (m.to === 'all') broadcast(room, out, ws);
        else if (Number.isInteger(m.to)) { const q = room.players.find(p => slotOf(p.role) === m.to); if (q && q.ws !== ws) send(q.ws, out); }
        break;
      }

      case 'quick': {                       /* быстрый подбор отряда: войти в открытую комнату или создать свою и ждать */
        if (room) return send(ws, { t: 'error', e: 'already_in_room' });
        ws.uid = clean(m.uid, 24); ws.name = clean(m.name, 16) || 'Игрок';
        let r = null;
        for (const x of rooms.values()) {
          if (x.pub && x.st === 'wait' && !x.pass && x.players.length < x.size && now < x.fillAt && (!r || x.fillAt < r.fillAt)) r = x;
        }
        if (r) {
          const role = roleOf(r); if (!role) return send(ws, { t: 'error', e: 'room_full' });
          r.players.push({ ws, role, uid: ws.uid, name: ws.name }); ws.room = r; r.last = now;
          send(ws, { t: 'joined', code: r.code, role });
          pushRoom(r);
          if (r.players.length >= r.size) startRoom(r, now);
        } else {
          if (rooms.size >= MAX_ROOMS) return send(ws, { t: 'error', e: 'server_full' });
          const c = code(); if (!c) return send(ws, { t: 'error', e: 'server_full' });
          const q = { code: c, cfg: { mode: 'squad', rounds: 7, hs: 0, style: 'def', zone: 0, abil: 1, size: 4, name: 'Подбор', lock: 0 },
                      size: 4, st: 'wait', players: [], pass: '', last: now, pub: 1, fillAt: now + QUICK_MS };
          q.players.push({ ws, role: 'h', uid: ws.uid, name: ws.name });
          rooms.set(c, q); ws.room = q;
          send(ws, { t: 'created', code: c, role: 'h' });
          pushRoom(q);
        }
        break;
      }

      case 'leave': removePlayer(ws); send(ws, { t: 'left_ok' }); break;
    }
  });

  ws.on('close', () => { conns--; removePlayer(ws); });
  ws.on('error', () => {});
});

/* быстрый подбор: комната стартует, когда набралось 4 игрока или вышло время (если есть хотя бы двое); один игрок - получает 'solo' и играет с ботами */
setInterval(() => {
  const now = Date.now();
  for (const [c, r] of rooms) {
    if (!r.pub || r.st !== 'wait') continue;
    if (r.players.length >= r.size) startRoom(r, now);
    else if (now >= r.fillAt) {
      if (r.players.length >= 2) startRoom(r, now);
      else { for (const p of r.players) { send(p.ws, { t: 'solo' }); p.ws.room = null; } rooms.delete(c); }
    }
  }
}, 500);

/* пульс: убираем «мёртвые» соединения; заодно сервер не засыпает, пока кто-то в игре */
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false; try { ws.ping(); } catch (e) {}
  }
  const now = Date.now();
  for (const [c, r] of rooms) if (now - r.last > IDLE_MS) {  /* зависшие комнаты */
    broadcast(r, { t: 'closed', reason: 'idle' });
    for (const p of r.players) p.ws.room = null;
    rooms.delete(c);
  }
}, 20000);

server.listen(PORT, '0.0.0.0', () => console.log('ff-game-server слушает порт ' + PORT));
