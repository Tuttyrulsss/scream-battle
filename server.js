// Кто громче? — сервер игры (с комнатами).
// Каждый ведущий (/host) получает свою комнату с кодом. Гости заходят в комнату
// по QR-коду или вводят код вручную. Комнаты полностью независимы друг от друга.
// Гости шлют уровень громкости с микрофона, сервер сам считает очки
// (громкость × длительность) и раздаёт рейтинг в реальном времени.

const express = require('express');
const http = require('http');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');
const QRCode = require('qrcode');

const PORT = process.env.PORT || 3000;
const HOST_PIN = process.env.HOST_PIN || ''; // необязательный PIN для главного экрана
const MAX_ROOMS = 50; // защита от переполнения памяти
const ROOM_TTL_MS = 10 * 60 * 1000; // пустая комната живёт 10 минут

// ---------- HTTP ----------
const app = express();
app.get('/', (req, res) => res.sendFile(path.join(__dirname, 'guest.html')));
app.get('/host', (req, res) => res.sendFile(path.join(__dirname, 'host.html')));
app.get('/healthz', (req, res) => res.send('ok'));
app.get('/qr.svg', async (req, res) => {
  const url = String(req.query.url || '');
  if (!/^https?:\/\//i.test(url) || url.length > 300) return res.status(400).end();
  const svg = await QRCode.toString(url, {
    type: 'svg',
    margin: 1,
    color: { dark: '#000000', light: '#ffffff' },
  });
  res.type('image/svg+xml').send(svg);
});

const server = http.createServer(app);
const wss = new WebSocketServer({ server, maxPayload: 2048 });

// ---------- Комнаты ----------
// У каждой комнаты своё состояние игры, свои игроки и свои ведущие.
// phase: lobby -> countdown -> active -> results -> (reset) lobby
const rooms = new Map(); // code -> room
const CODE_ALPHABET = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789'; // без похожих символов (0/O, 1/I)
const CODE_RE = /^[A-Z0-9]{4,8}$/;
const KEY_RE = /^[a-z0-9-]{16,64}$/i;

function newCode() {
  for (let i = 0; i < 200; i++) {
    let c = '';
    for (let j = 0; j < 4; j++) c += CODE_ALPHABET[crypto.randomInt(CODE_ALPHABET.length)];
    if (!rooms.has(c)) return c;
  }
  return null;
}

function createRoom(code, hostKey) {
  const room = {
    code,
    hostKey, // секрет ведущего: без него комнатой управлять нельзя
    state: { phase: 'lobby', round: 0, duration: 10, goAt: 0, endAt: 0, nIn: 0 },
    players: new Map(), // id -> player
    hosts: new Set(),
    sockets: new Set(), // все соединения комнаты (гости и ведущие)
    banned: new Set(), // id убранных гостей; очищается при сбросе
    emptySince: Date.now(),
  };
  rooms.set(code, room);
  return room;
}

// Как громкость превращается в очки:
// клиент присылает v (0..1) — уровень в дБ, приведённый к шкале -50..-10 дБFS.
// Всё что тише FLOOR считается фоновым шумом и очков не даёт.
// Очки = ∫ w² dt × 100, где w — «сверх порога» громкость.
// Квадрат награждает громкость, интеграл по времени — длительность.
const FLOOR = 0.25;
function points(v, dt) {
  const w = Math.max(0, (v - FLOOR) / (1 - FLOOR));
  return w * w * dt * 100;
}

const clamp = (x, a, b) => Math.min(b, Math.max(a, x));
const send = (ws, obj) => {
  if (ws && ws.readyState === 1) ws.send(JSON.stringify(obj));
};
const cleanName = (s) =>
  String(s || '')
    .replace(/[\u0000-\u001f<>]/g, '')
    .trim()
    .slice(0, 20) || 'Гость';

function phaseMsg(room) {
  const { state } = room;
  const now = Date.now();
  return {
    t: 'phase',
    phase: state.phase,
    round: state.round,
    duration: state.duration,
    countdownMs: state.phase === 'countdown' ? Math.max(0, state.goAt - now) : 0,
    remainingMs: state.phase === 'active' ? Math.max(0, state.endAt - now) : 0,
  };
}
function broadcastPhase(room) {
  const msg = JSON.stringify(phaseMsg(room));
  room.sockets.forEach((c) => c.readyState === 1 && c.send(msg));
}

function ranked(room) {
  return [...room.players.values()].filter((p) => p.in).sort((a, b) => b.score - a.score);
}
function updateRanks(room) {
  const r = ranked(room);
  r.forEach((p, i) => (p.rank = i + 1));
  room.state.nIn = r.length;
  return r;
}
function sendMe(room, p) {
  send(p.ws, {
    t: 'me',
    in: p.in,
    score: Math.round(p.score),
    rank: p.rank || 0,
    total: room.state.nIn,
  });
}
function boardMsg(room, r) {
  const all = [...room.players.values()];
  const connected = all.filter((p) => p.connected);
  const msg = {
    t: 'board',
    total: connected.length,
    ready: connected.filter((p) => p.micReady).length,
    participants: room.state.nIn,
    top: r.slice(0, 10).map((p) => ({
      id: p.id,
      name: p.name,
      score: Math.round(p.score),
      lvl: +p.lvl.toFixed(2),
    })),
  };
  if (room.state.phase === 'lobby') {
    msg.names = connected
      .sort((a, b) => b.joinedAt - a.joinedAt)
      .slice(0, 40)
      .map((p) => ({ id: p.id, name: p.name }));
  }
  return msg;
}
function sendBoards(room, r) {
  if (!room.hosts.size) return;
  const msg = JSON.stringify(boardMsg(room, r));
  room.hosts.forEach((h) => h.readyState === 1 && h.send(msg));
}

function startRound(room, duration) {
  const { state } = room;
  state.duration = clamp(parseInt(duration, 10) || 10, 3, 60);
  for (const p of room.players.values()) {
    p.in = p.connected && p.micReady;
    p.score = 0;
    p.lvl = 0;
    p.rank = 0;
  }
  state.round++;
  state.phase = 'countdown';
  state.goAt = Date.now() + 3000; // 3-2-1
  updateRanks(room);
  broadcastPhase(room);
  for (const p of room.players.values()) if (p.connected) sendMe(room, p);
}

function finish(room) {
  room.state.phase = 'results';
  const r = updateRanks(room);
  broadcastPhase(room);
  for (const p of room.players.values()) if (p.connected) sendMe(room, p);
  sendBoards(room, r);
}

function reset(room) {
  room.state.phase = 'lobby';
  room.banned.clear();
  for (const p of room.players.values()) {
    p.in = false;
    p.score = 0;
    p.lvl = 0;
    p.rank = 0;
    if (!p.connected) room.players.delete(p.id);
  }
  updateRanks(room);
  broadcastPhase(room);
  for (const p of room.players.values()) if (p.connected) sendMe(room, p);
}

// ---------- WebSocket ----------
wss.on('connection', (ws) => {
  ws.isHost = false;
  ws.pid = null;
  ws.room = null;

  ws.on('message', (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw);
    } catch {
      return;
    }
    const now = Date.now();

    switch (msg.t) {
      case 'join': {
        if (ws.room) return;
        const room = rooms.get(String(msg.room || '').toUpperCase());
        if (!room) {
          send(ws, { t: 'no_room' });
          return;
        }
        if (typeof msg.id === 'string' && room.banned.has(msg.id)) {
          send(ws, { t: 'kicked' });
          return;
        }
        ws.room = room;
        room.sockets.add(ws);
        room.emptySince = 0;

        let p = typeof msg.id === 'string' ? room.players.get(msg.id) : null;
        if (!p) {
          const id =
            typeof msg.id === 'string' && /^[a-z0-9-]{8,40}$/i.test(msg.id)
              ? msg.id
              : crypto.randomUUID();
          p = {
            id,
            name: 'Гость',
            ws: null,
            connected: true,
            micReady: false,
            in: false,
            score: 0,
            lvl: 0,
            rank: 0,
            last: 0,
            lastMsg: 0,
            joinedAt: now,
          };
          room.players.set(id, p);
        }
        p.name = cleanName(msg.name);
        p.ws = ws;
        p.connected = true;
        ws.pid = p.id;
        send(ws, { t: 'welcome', id: p.id });
        send(ws, phaseMsg(room));
        sendMe(room, p);
        break;
      }
      case 'mic': {
        const room = ws.room;
        if (!room) return;
        const p = room.players.get(ws.pid);
        if (p) p.micReady = !!msg.ok;
        break;
      }
      case 'lvl': {
        const room = ws.room;
        if (!room) return;
        const p = room.players.get(ws.pid);
        if (!p || room.state.phase !== 'active' || !p.in) return;
        if (now - p.lastMsg < 40) return; // защита от флуда
        p.lastMsg = now;
        if (now > room.state.endAt) return;
        const v = clamp(Number(msg.v) || 0, 0, 1);
        const dt = clamp((now - p.last) / 1000, 0, 0.2);
        p.last = now;
        p.lvl = v;
        p.score += points(v, dt);
        break;
      }
      case 'host': {
        if (ws.room) return;
        if (HOST_PIN && String(msg.pin || '') !== HOST_PIN) {
          return send(ws, { t: 'host_err' });
        }
        // Ведущий переподключается к своей комнате по коду + секретному ключу.
        // Если сервер перезапускался и комнаты нет — создаём её заново с тем же кодом.
        const code = String(msg.room || '').toUpperCase();
        const key = typeof msg.key === 'string' && KEY_RE.test(msg.key) ? msg.key : '';
        let room = null;
        if (code && key) {
          room = rooms.get(code);
          if (room && room.hostKey !== key) return send(ws, { t: 'room_taken' });
          if (!room && CODE_RE.test(code) && rooms.size < MAX_ROOMS) room = createRoom(code, key);
        }
        if (!room) {
          const c = rooms.size < MAX_ROOMS ? newCode() : null;
          if (!c) return send(ws, { t: 'err', msg: 'Слишком много комнат, попробуйте позже' });
          room = createRoom(c, crypto.randomUUID());
        }
        ws.room = room;
        ws.isHost = true;
        room.sockets.add(ws);
        room.hosts.add(ws);
        room.emptySince = 0;
        send(ws, { t: 'host_ok', room: room.code, key: room.hostKey });
        send(ws, phaseMsg(room));
        send(ws, boardMsg(room, updateRanks(room)));
        break;
      }
      case 'start': {
        const room = ws.room;
        if (!ws.isHost || !room || room.state.phase !== 'lobby') return;
        const ready = [...room.players.values()].filter((p) => p.connected && p.micReady);
        if (!ready.length) {
          return send(ws, { t: 'err', msg: 'Нет гостей с включённым микрофоном' });
        }
        startRound(room, msg.duration);
        break;
      }
      case 'kick': {
        const room = ws.room;
        if (!ws.isHost || !room) return;
        const p = room.players.get(String(msg.id || ''));
        if (!p) return;
        room.banned.add(p.id);
        room.players.delete(p.id);
        if (p.ws) {
          send(p.ws, { t: 'kicked' });
          p.ws.close();
        }
        sendBoards(room, updateRanks(room));
        break;
      }
      case 'reset': {
        if (!ws.isHost || !ws.room) return;
        reset(ws.room);
        break;
      }
    }
  });

  ws.on('close', () => {
    const room = ws.room;
    if (!room) return;
    room.sockets.delete(ws);
    room.hosts.delete(ws);
    const p = room.players.get(ws.pid);
    if (p && p.ws === ws) {
      p.connected = false;
      if (room.state.phase === 'lobby') room.players.delete(p.id);
    }
    if (!room.sockets.size) room.emptySince = Date.now();
  });
});

// ---------- Главный цикл ----------
function tickRoom(room, now, tickN) {
  const { state } = room;
  if (state.phase === 'countdown' && now >= state.goAt) {
    state.phase = 'active';
    state.endAt = state.goAt + state.duration * 1000;
    for (const p of room.players.values()) p.last = state.goAt;
    broadcastPhase(room);
  }
  if (state.phase === 'active' && now >= state.endAt) {
    finish(room);
  }
  if (tickN % 2 === 0) {
    sendBoards(room, updateRanks(room));
  }
  if (state.phase === 'active' && tickN % 5 === 0) {
    for (const p of room.players.values()) if (p.in && p.connected) sendMe(room, p);
  }
}

let tickN = 0;
setInterval(() => {
  tickN++;
  const now = Date.now();
  for (const room of rooms.values()) {
    if (room.emptySince && now - room.emptySince > ROOM_TTL_MS) {
      rooms.delete(room.code);
      continue;
    }
    if (!room.sockets.size) continue;
    tickRoom(room, now, tickN);
  }
}, 100);

server.listen(PORT, () => {
  console.log(`Кто громче? запущено на порту ${PORT}`);
  console.log(`  Главный экран: http://localhost:${PORT}/host (создаёт новую комнату)`);
  console.log(`  Гости:         http://localhost:${PORT}/?room=КОД`);
  if (HOST_PIN) console.log('  PIN для главного экрана включён (?pin=...)');
});