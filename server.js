'use strict';
/*
 * GRAND FINALE POWER - multiplayer server
 * Node.js + ws. One process, many rooms. Server owns: room membership, host/kick, passwords,
 * rate limits, movement validation, ping measurement, and the snapshot broadcast.
 * It also serves the game HTML (GAME_FILE) so client and server share one origin.
 *
 * Env: PORT (8080) HOST (0.0.0.0) GAME_FILE (path to game html) MAX_ROOMS (50) MAX_PLAYERS_CAP (8)
 */
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = +process.env.PORT || 8080;
const HOST = process.env.HOST || '0.0.0.0';
const GAME_FILE = process.env.GAME_FILE || [path.join(__dirname, 'index.html'), path.join(__dirname, 'game', 'index.html'), path.join(__dirname, '..', 'game', 'index.html')].find(f => fs.existsSync(f)) || path.join(__dirname, 'game', 'index.html');
const MAX_ROOMS = +process.env.MAX_ROOMS || 50;
const CAP = +process.env.MAX_PLAYERS_CAP || 8;
const TICK_HZ = 15;
const GRACE_MS = 20000;            // reconnect window
const MAX_MSG_PER_SEC = 60;
const MAX_BYTES = 2048;
const WORLD = 3000;                // |x|,|z| limit, metres (loose; real map is smaller)
const MAX_SPEED = 160;             // m/s, covers planes/helis with margin
const TP_COOLDOWN_MS = 2500;       // legit teleports (respawn, lift) rate limit
const CODE_ALPHABET = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'; // no 0/O/1/I

const log = (...a) => console.log(new Date().toISOString(), ...a);
const rooms = new Map();           // code -> room
const players = new Map();         // id -> player (connected or in grace)
const tokens = new Map();          // token -> player id
let nextId = 1;

/* ---------- helpers ---------- */
const clean = (s, n) => String(s == null ? '' : s).replace(/[^\p{L}\p{N} _.-]/gu, '').trim().slice(0, n);
const num = (v, lo, hi) => (typeof v === 'number' && Number.isFinite(v) && v >= lo && v <= hi);
const q2 = v => Math.round(v * 100) / 100;
const hashPw = (pw, salt) => crypto.scryptSync(pw, salt, 32).toString('hex');
function newCode() {
  for (let k = 0; k < 50; k++) {
    let c = '';
    for (let i = 0; i < 5; i++) c += CODE_ALPHABET[crypto.randomInt(CODE_ALPHABET.length)];
    if (!rooms.has(c)) return c;
  }
  return null;
}
const send = (p, o) => { if (p.ws && p.ws.readyState === 1) p.ws.send(JSON.stringify(o)); };
const err = (p, code, msg) => send(p, { t: 'err', code, msg });

function roster(r) {
  return [...r.members.values()].map(m => ({ id: m.id, name: m.name, host: m.id === r.host, ping: m.rtt, away: !m.ws }));
}
function roomInfo(r) {
  return { code: r.priv ? r.code : r.code, name: r.name, priv: r.priv, max: r.max, count: r.members.size, host: r.members.get(r.host)?.name || '' };
}
function broadcast(r, o, except) { for (const m of r.members.values()) if (m.id !== except) send(m, o); }
function pushRoster(r) { broadcast(r, { t: 'roster', room: roomInfo(r), list: roster(r) }); }

function leaveRoom(p, why) {
  const r = p.room;
  if (!r) return;
  r.members.delete(p.id);
  p.room = null; p.st = null;
  if (r.members.size === 0) { rooms.delete(r.code); log('room closed', r.code); return; }
  if (r.host === p.id) {
    r.host = r.members.keys().next().value;       // oldest member becomes host
    broadcast(r, { t: 'host', id: r.host });
  }
  broadcast(r, { t: 'left', id: p.id, why: why || 'left' });
  pushRoster(r);
}
function dropPlayer(p) {
  leaveRoom(p, 'disconnect');
  players.delete(p.id);
  tokens.delete(p.token);
}

/* ---------- http ---------- */
const server = http.createServer((req, res) => {
  const u = new URL(req.url, 'http://x');
  const cors = { 'Access-Control-Allow-Origin': '*', 'Cache-Control': 'no-store' };
  if (u.pathname === '/api/rooms') {
    const list = [...rooms.values()].filter(r => !r.priv).map(r => {
      const i = roomInfo(r); delete i.priv; return i;
    });
    res.writeHead(200, { ...cors, 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ rooms: list, online: [...players.values()].filter(p => p.ws).length, now: Date.now() }));
    return;
  }
  if (u.pathname === '/health') { res.writeHead(200, cors); res.end('ok'); return; }
  if (u.pathname === '/' || u.pathname === '/index.html') {
    fs.stat(GAME_FILE, (e, st) => {
      if (e) { res.writeHead(404, cors); res.end('Game file not found: ' + GAME_FILE); return; }
      res.writeHead(200, { ...cors, 'Content-Type': 'text/html; charset=utf-8', 'Content-Length': st.size });
      fs.createReadStream(GAME_FILE).pipe(res);
    });
    return;
  }
  res.writeHead(404, cors); res.end('not found');
});

/* ---------- websocket ---------- */
const wss = new WebSocketServer({ server, path: '/ws', maxPayload: MAX_BYTES, perMessageDeflate: false });

wss.on('connection', ws => {
  let p = null;
  let win = Date.now(), cnt = 0;
  ws.isAlive = true;
  const helloTimer = setTimeout(() => { if (!p) ws.close(4000, 'hello timeout'); }, 8000);

  ws.on('message', (data, isBin) => {
    if (isBin) return ws.close(4001, 'binary not allowed');
    const now = Date.now();
    if (now - win > 1000) { win = now; cnt = 0; }
    if (++cnt > MAX_MSG_PER_SEC) { log('rate limit kick', p ? p.id : '?'); return ws.close(4002, 'rate limit'); }
    let m;
    try { m = JSON.parse(data.toString()); } catch { return; }
    if (!m || typeof m.t !== 'string') return;

    if (!p) {
      if (m.t !== 'hello') return;
      clearTimeout(helloTimer);
      // resume within grace window
      const old = typeof m.token === 'string' && tokens.get(m.token);
      const op = old && players.get(old);
      if (op && !op.ws) {
        clearTimeout(op.graceTimer);
        op.ws = ws; p = op;
        send(p, { t: 'welcome', id: p.id, token: p.token, name: p.name, resumed: true, hz: TICK_HZ, now: Date.now() });
        if (p.room) {
          send(p, { t: 'joined', room: roomInfo(p.room), you: p.id, host: p.room.host, list: roster(p.room), resumed: true });
          pushRoster(p.room);
        }
        log('resume', p.id, p.name);
        return;
      }
      const name = clean(m.name, 16) || ('Player' + (100 + crypto.randomInt(900)));
      p = { id: nextId++, name, ws, room: null, st: null, rtt: 0, token: crypto.randomBytes(16).toString('hex'), lastTp: 0, lastT: 0, sping: 0 };
      players.set(p.id, p); tokens.set(p.token, p.id);
      send(p, { t: 'welcome', id: p.id, token: p.token, name: p.name, hz: TICK_HZ, now: Date.now() });
      log('hello', p.id, p.name);
      return;
    }
    handle(p, m);
  });

  ws.on('pong', () => { ws.isAlive = true; });
  ws.on('close', () => {
    clearTimeout(helloTimer);
    if (!p || p.ws !== ws) return;
    p.ws = null;
    if (p.room) {
      pushRoster(p.room);
      p.graceTimer = setTimeout(() => dropPlayer(p), GRACE_MS);
    } else dropPlayer(p);
  });
  ws.on('error', () => { });
});

function handle(p, m) {
  switch (m.t) {
    case 'q': { // reply to server ping: measure RTT on the server clock
      if (num(m.s, 0, 1e15) && m.s === p.sping) { p.rtt = Math.min(9999, Date.now() - p.sping); }
      return;
    }
    case 'name': {
      const nn = clean(m.name, 16);
      if (nn) { p.name = nn; send(p, { t: 'named', name: nn }); if (p.room) pushRoster(p.room); }
      return;
    }
    case 'list': {
      const list = [...rooms.values()].filter(r => !r.priv).map(r => { const i = roomInfo(r); delete i.priv; return i; });
      return send(p, { t: 'rooms', list, online: [...players.values()].filter(x => x.ws).length });
    }
    case 'create': {
      if (p.room) return err(p, 'in_room', 'Leave your room first');
      if (rooms.size >= MAX_ROOMS) return err(p, 'full_server', 'Server has no free rooms');
      const code = newCode();
      if (!code) return err(p, 'full_server', 'No free room code');
      const priv = !!m.priv;
      const r = { code, name: clean(m.name, 24) || (p.name + "'s room"), priv, max: Math.max(2, Math.min(CAP, m.max | 0 || 4)), host: p.id, members: new Map(), banned: new Set(), salt: null, pw: null, locked: false };
      const pw = typeof m.password === 'string' ? m.password.slice(0, 32) : '';
      if (pw) { r.salt = crypto.randomBytes(8).toString('hex'); r.pw = hashPw(pw, r.salt); }
      rooms.set(code, r);
      r.members.set(p.id, p); p.room = r;
      p.st = null;
      log('room created', code, r.name, priv ? 'private' : 'public');
      send(p, { t: 'joined', room: roomInfo(r), you: p.id, host: r.host, list: roster(r), hasPw: !!r.pw });
      return;
    }
    case 'join': {
      if (p.room) return err(p, 'in_room', 'Already in a room');
      const code = clean(m.code, 8).toUpperCase();
      const r = rooms.get(code);
      if (!r) return err(p, 'no_room', 'Room not found');
      if (r.banned.has(p.token)) return err(p, 'kicked', 'You were removed from this room');
      if (r.locked) return err(p, 'locked', 'Room is locked');
      if (r.members.size >= r.max) return err(p, 'room_full', 'Room is full');
      if (r.pw) {
        const given = typeof m.password === 'string' ? m.password.slice(0, 32) : '';
        const a = Buffer.from(hashPw(given, r.salt)), b = Buffer.from(r.pw);
        if (!crypto.timingSafeEqual(a, b)) return err(p, 'bad_password', 'Wrong password');
      }
      r.members.set(p.id, p); p.room = r; p.st = null;
      send(p, { t: 'joined', room: roomInfo(r), you: p.id, host: r.host, list: roster(r), hasPw: !!r.pw });
      broadcast(r, { t: 'joinednotice', id: p.id, name: p.name }, p.id);
      pushRoster(r);
      log('join', code, p.id, p.name);
      return;
    }
    case 'leave': {
      leaveRoom(p, 'left');
      return send(p, { t: 'left_room' });
    }
    case 'kick': {
      const r = p.room;
      if (!r || r.host !== p.id) return err(p, 'not_host', 'Only the host can kick');
      const v = players.get(m.id | 0);
      if (!v || v.room !== r || v.id === p.id) return;
      r.banned.add(v.token);
      send(v, { t: 'kicked' });
      leaveRoom(v, 'kicked');
      send(v, { t: 'left_room' });
      return;
    }
    case 'lock': {
      const r = p.room;
      if (!r || r.host !== p.id) return err(p, 'not_host', 'Only the host can lock');
      r.locked = !!m.on; pushRoster(r); return;
    }
    case 's': { // my state
      const r = p.room; if (!r) return;
      const now = Date.now();
      if (!(num(m.x, -WORLD, WORLD) && num(m.y, -200, 2000) && num(m.z, -WORLD, WORLD) && num(m.h, -20, 20))) return;
      const st = p.st;
      let x = m.x, y = m.y, z = m.z;
      if (st) {
        const dt = Math.max(0.02, (now - st.t) / 1000);
        const d = Math.hypot(x - st.x, z - st.z);
        if (d / dt > MAX_SPEED && d > 6) {
          // teleport: allowed rarely (respawn, lift); otherwise clamp so others never see a jump
          if (m.tp && now - p.lastTp > TP_COOLDOWN_MS) p.lastTp = now;
          else {
            const k = (MAX_SPEED * dt) / d;
            x = st.x + (x - st.x) * k; z = st.z + (z - st.z) * k;
            send(p, { t: 'fix', x: q2(x), z: q2(z) });
          }
        }
      }
      let v = null;
      if (m.v && typeof m.v === 'object') {
        const ty = clean(m.v.k, 24);
        if (ty) v = { k: ty, rx: num(m.v.rx, -7, 7) ? q2(m.v.rx) : 0, rz: num(m.v.rz, -7, 7) ? q2(m.v.rz) : 0, c: (m.v.c | 0) & 15 };
      }
      p.st = { x: q2(x), y: q2(y), z: q2(z), h: q2(m.h), t: now, v, a: m.a === 1 ? 1 : 0, sw: m.sw ? 1 : 0, i: (m.i | 0) & 7 };
      return;
    }
    case 'chat': {
      const r = p.room; if (!r) return;
      const now = Date.now();
      if (now - (p.lastChat || 0) < 700) return;
      p.lastChat = now;
      const text = clean(m.text, 120);
      if (text) broadcast(r, { t: 'chat', id: p.id, name: p.name, text });
      return;
    }
  }
}

/* ---------- tick: snapshots + pings + liveness ---------- */
setInterval(() => {
  for (const r of rooms.values()) {
    const list = [];
    for (const m of r.members.values()) {
      if (!m.st || !m.ws) continue;
      const s = m.st;
      list.push([m.id, s.x, s.y, s.z, s.h, s.a, s.sw, s.i, s.v, m.name]);
    }
    if (list.length < 1) continue;
    const msg = { t: 'w', p: list };
    for (const m of r.members.values()) {
      if (!m.ws) continue;
      // each client gets everyone except itself
      const mine = list.filter(e => e[0] !== m.id);
      if (mine.length || list.length) send(m, mine.length === list.length ? msg : { t: 'w', p: mine });
    }
  }
}, 1000 / TICK_HZ);

setInterval(() => {
  for (const p of players.values()) {
    if (!p.ws) continue;
    p.sping = Date.now();
    send(p, { t: 'p', s: p.sping });
  }
  for (const r of rooms.values()) pushRoster(r);
}, 2000);

setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) { ws.terminate(); continue; }
    ws.isAlive = false; ws.ping();
  }
}, 15000);

server.listen(PORT, HOST, () => log(`GFP multiplayer server on http://${HOST}:${PORT}  (ws path /ws)  game: ${GAME_FILE}`));
const stop = () => { log('shutting down'); wss.clients.forEach(c => c.close(1001, 'server restart')); server.close(() => process.exit(0)); setTimeout(() => process.exit(0), 1500); };
process.on('SIGINT', stop); process.on('SIGTERM', stop);
