// Сервер Region RP: комнаты до 10 игроков. Сам игру не считает, а пересылает
// состояния, помнит положение машин и назначает "хоста" (он ведёт жителей и светофоры).
const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 8080;
const VERSION = 1;
const MAX_PLAYERS = 10;
const MAX_ROOMS = 50;
const RELAY = new Set(['s', 'car', 'truck', 'shot', 'hit', 'chat', 'peds', 'pedhit']);
const rooms = new Map();
let nextId = 1;

const server = http.createServer((req, res) => {
  let players = 0;
  for (const r of rooms.values()) players += r.players.size;
  res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
  res.end(`Region RP server OK. Игроков: ${players}, комнат: ${rooms.size}\n`);
});
const wss = new WebSocketServer({ server, maxPayload: 16 * 1024 });

const send = (ws, msg) => { if (ws.readyState === 1) ws.send(JSON.stringify(msg)); };
const broadcast = (room, msg, except) => {
  const text = JSON.stringify(msg);
  for (const ws of room.players.values()) {
    // медленному клиенту позиции не копим: лучше пропустить кадр, чем отставать
    if (ws === except || ws.readyState !== 1) continue;
    if ((msg.t === 's' || msg.t === 'peds') && ws.bufferedAmount > 64 * 1024) continue;
    ws.send(text);
  }
};
const hostOf = (room) => Math.min(...room.players.keys());
const clean = (v, max) => String(v ?? '').replace(/[\u0000-\u001f]/g, '').trim().slice(0, max);
const validCar = (c) => c && Number.isInteger(c.i) && c.i >= 0 && c.i < 32;

wss.on('connection', (ws) => {
  ws.alive = true;
  ws.count = 0;
  ws.on('pong', () => { ws.alive = true; });
  ws.on('error', () => {});

  ws.on('message', (data) => {
    if (++ws.count > 100) return; // не больше 100 сообщений в секунду
    let m;
    try { m = JSON.parse(data.toString()); } catch { return; }
    if (!m || typeof m !== 'object') return;

    if (!ws.room) {
      if (m.t !== 'join') return;
      if (m.v !== VERSION) { send(ws, { t: 'error', text: 'Старая версия игры или сервера' }); return ws.close(); }
      const name = clean(m.room, 20).toLowerCase() || 'main';
      let room = rooms.get(name);
      if (!room) {
        if (rooms.size >= MAX_ROOMS) { send(ws, { t: 'error', text: 'Сервер занят' }); return ws.close(); }
        room = { name, players: new Map(), cars: {}, truck: true };
        rooms.set(name, room);
      }
      if (room.players.size >= MAX_PLAYERS) { send(ws, { t: 'error', text: 'Комната заполнена (10/10)' }); return ws.close(); }
      ws.id = nextId++;
      ws.nick = clean(m.nick, 20) || `Игрок${ws.id}`;
      ws.room = room;
      room.players.set(ws.id, ws);
      send(ws, {
        t: 'welcome', id: ws.id, host: hostOf(room), truck: room.truck,
        cars: Object.values(room.cars),
        players: [...room.players.values()].filter((p) => p !== ws).map((p) => ({ id: p.id, nick: p.nick })),
      });
      broadcast(room, { t: 'join', id: ws.id, nick: ws.nick }, ws);
      return;
    }

    const room = ws.room;
    if (!RELAY.has(m.t)) return;
    m.id = ws.id;
    if (m.t === 'peds' && ws.id !== hostOf(room)) return;
    if (m.t === 'chat') m.text = clean(m.text, 200);
    if (m.t === 'car') { if (!validCar(m.c)) return; room.cars[m.c.i] = m.c; }
    if (m.t === 's' && validCar(m.c)) room.cars[m.c.i] = m.c;
    if (m.t === 'truck') { room.truck = !!m.on; if (!room.truck) delete room.cars[12]; }
    if (m.t === 'hit' || m.t === 'pedhit') { // только одному адресату
      const to = room.players.get(m.t === 'hit' ? m.to : hostOf(room));
      if (to && to !== ws) send(to, m);
      return;
    }
    broadcast(room, m, ws);
  });

  ws.on('close', () => {
    const room = ws.room;
    if (!room) return;
    room.players.delete(ws.id);
    if (room.players.size === 0) rooms.delete(room.name);
    else broadcast(room, { t: 'leave', id: ws.id, host: hostOf(room) });
  });
});

setInterval(() => { for (const ws of wss.clients) ws.count = 0; }, 1000);
setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) { ws.terminate(); continue; }
    ws.alive = false;
    ws.ping();
  }
}, 10000);

server.listen(PORT, () => console.log(`Region RP server on port ${PORT}`));
