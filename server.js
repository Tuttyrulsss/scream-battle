// Кто громче? — сервер игры.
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

// ---------- Состояние игры ----------
// phase: lobby -> countdown -> active -> results -> (reset) lobby
const state = {
  phase: 'lobby',
  round: 0,
  duration: 10, // секунд
  goAt: 0,
  endAt: 0,
  nIn: 0,
};
const players = new Map(); // id -> player
const hosts = new Set();
const banned = new Set(); // id убранных гостей; очищается при сбросе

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

function phaseMsg() {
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
function broadcastPhase() {
  const msg = JSON.stringify(phaseMsg());
  wss.clients.forEach((c) => c.readyState === 1 && c.send(msg));
}

function ranked() {
  return [...players.values()].filter((p) => p.in).sort((a, b) => b.score - a.score);
}
function updateRanks() {
  const r = ranked();
  r.forEach((p, i) => (p.rank = i + 1));
  state.nIn = r.length;
  return r;
}
function sendMe(p) {
  send(p.ws, {
    t: 'me',
    in: p.in,
    score: Math.round(p.score),
    rank: p.rank || 0,
    total: state.nIn,
  });
}
function boardMsg(r) {
  const all = [...players.values()];
  const connected = all.filter((p) => p.connected);
  const msg = {
    t: 'board',
    total: connected.length,
    ready: connected.filter((p) => p.micReady).length,
    participants: state.nIn,
    top: r.slice(0, 10).map((p) => ({
      id: p.id,
      name: p.name,
      score: Math.round(p.score),
      lvl: +p.lvl.toFixed(2),
    })),
  };
  if (state.phase === 'lobby') {
    msg.names = connected
      .sort((a, b) => b.joinedAt - a.joinedAt)
      .slice(0, 40)
      .map((p) => ({ id: p.id, name: p.name }));
  }
  return msg;
}
function sendBoards(r) {
  if (!hosts.size) return;
  const msg = JSON.stringify(boardMsg(r));
  hosts.forEach((h) => h.readyState === 1 && h.send(msg));
}

function startRound(duration) {
  state.duration = clamp(parseInt(duration, 10) || 10, 3, 60);
  for (const p of players.values()) {
    p.in = p.connected && p.micReady;
    p.score = 0;
    p.lvl = 0;
    p.rank = 0;
  }
  state.round++;
  state.phase = 'countdown';
  state.goAt = Date.now() + 3000; // 3-2-1
  updateRanks();
  broadcastPhase();
  for (const p of players.values()) if (p.connected) sendMe(p);
}

function finish() {
  state.phase = 'results';
  const r = updateRanks();
  broadcastPhase();
  for (const p of players.values()) if (p.connected) sendMe(p);
  sendBoards(r);
}

function reset() {
  state.phase = 'lobby';
  banned.clear();
  for (const p of players.values()) {
    p.in = false;
    p.score = 0;
    p.lvl = 0;
    p.rank = 0;
    if (!p.connected) players.delete(p.id);
  }
  updateRanks();
  broadcastPhase();
  for (const p of players.values()) if (p.connected) sendMe(p);
}

// ---------- WebSocket ----------
wss.on('connection', (ws) => {
  ws.isHost = false;
  ws.pid = null;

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
        if (typeof msg.id === 'string' && banned.has(msg.id)) {
          send(ws, { t: 'kicked' });
          return;
        }
        let p = typeof msg.id === 'string' ? players.get(msg.id) : null;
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
          players.set(id, p);
        }
        p.name = cleanName(msg.name);
        p.ws = ws;
        p.connected = true;
        ws.pid = p.id;
        send(ws, { t: 'welcome', id: p.id });
        send(ws, phaseMsg());
        sendMe(p);
        break;
      }
      case 'mic': {
        const p = players.get(ws.pid);
        if (p) p.micReady = !!msg.ok;
        break;
      }
      case 'lvl': {
        const p = players.get(ws.pid);
        if (!p || state.phase !== 'active' || !p.in) return;
        if (now - p.lastMsg < 40) return; // защита от флуда
        p.lastMsg = now;
        if (now > state.endAt) return;
        const v = clamp(Number(msg.v) || 0, 0, 1);
        const dt = clamp((now - p.last) / 1000, 0, 0.2);
        p.last = now;
        p.lvl = v;
        p.score += points(v, dt);
        break;
      }
      case 'host': {
        if (HOST_PIN && String(msg.pin || '') !== HOST_PIN) {
          return send(ws, { t: 'host_err' });
        }
        ws.isHost = true;
        hosts.add(ws);
        send(ws, { t: 'host_ok' });
        send(ws, phaseMsg());
        send(ws, boardMsg(updateRanks()));
        break;
      }
      case 'start': {
        if (!ws.isHost || state.phase !== 'lobby') return;
        const ready = [...players.values()].filter((p) => p.connected && p.micReady);
        if (!ready.length) {
          return send(ws, { t: 'err', msg: 'Нет гостей с включённым микрофоном' });
        }
        startRound(msg.duration);
        break;
      }
      case 'kick': {
        if (!ws.isHost) return;
        const p = players.get(String(msg.id || ''));
        if (!p) return;
        banned.add(p.id);
        players.delete(p.id);
        if (p.ws) {
          send(p.ws, { t: 'kicked' });
          p.ws.close();
        }
        sendBoards(updateRanks());
        break;
      }
      case 'reset': {
        if (!ws.isHost) return;
        reset();
        break;
      }
    }
  });

  ws.on('close', () => {
    hosts.delete(ws);
    const p = players.get(ws.pid);
    if (p && p.ws === ws) {
      p.connected = false;
      if (state.phase === 'lobby') players.delete(p.id);
    }
  });
});

// ---------- Главный цикл ----------
let tickN = 0;
setInterval(() => {
  tickN++;
  const now = Date.now();

  if (state.phase === 'countdown' && now >= state.goAt) {
    state.phase = 'active';
    state.endAt = state.goAt + state.duration * 1000;
    for (const p of players.values()) p.last = state.goAt;
    broadcastPhase();
  }
  if (state.phase === 'active' && now >= state.endAt) {
    finish();
  }

  if (tickN % 2 === 0) {
    const r = updateRanks();
    sendBoards(r);
  }
  if (state.phase === 'active' && tickN % 5 === 0) {
    for (const p of players.values()) if (p.in && p.connected) sendMe(p);
  }
}, 100);

server.listen(PORT, () => {
  console.log(`Кто громче? запущено на порту ${PORT}`);
  console.log(`  Гости:         http://localhost:${PORT}/`);
  console.log(`  Главный экран: http://localhost:${PORT}/host`);
  if (HOST_PIN) console.log('  PIN для главного экрана включён (?pin=...)');
});
