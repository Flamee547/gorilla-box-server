'use strict';
// Gorilla Box lobby server. No packages needed: run it with `node server.js`.
// It only passes player positions around, so everyone in the lobby can see each other.
// Players who are in a round (the arena) are never sent to anyone.
const http = require('http');
const crypto = require('crypto');

const PORT = process.env.PORT || 8080;
const MAX_PLAYERS = 24;
const TICK_MS = 66;          // how often every player gets an update (about 15 per second)
const IDLE_MS = 20000;       // a player who has been silent this long is dropped
const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

const players = new Map();
let nextId = 1;

const server = http.createServer(function (req, res) {
  res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Gorilla Box lobby server is running. Players connected: ' + players.size + '\n');
});

server.on('upgrade', function (req, socket) {
  const key = req.headers['sec-websocket-key'];
  const ok = key && String(req.headers.upgrade).toLowerCase() === 'websocket' && players.size < MAX_PLAYERS;
  if (!ok) { socket.write('HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n'); socket.destroy(); return; }
  const accept = crypto.createHash('sha1').update(key + GUID).digest('base64');
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  socket.setNoDelay(true);
  const id = String(nextId++);
  const me = { id: id, socket: socket, lobby: 0, h: null, o: null, seen: Date.now(), buf: Buffer.alloc(0), dead: false };
  players.set(id, me);
  sendText(me, JSON.stringify({ t: 'hello', id: id }));
  socket.on('data', function (chunk) {
    me.buf = Buffer.concat([me.buf, chunk]);
    if (me.buf.length > 8192) { drop(me); return; }
    parse(me);
  });
  socket.on('close', function () { drop(me); });
  socket.on('error', function () { drop(me); });
});

function drop(me) {
  if (me.dead) return;
  me.dead = true;
  players.delete(me.id);
  try { me.socket.destroy(); } catch (e) {}
}

function sendFrame(me, op, payload) {
  if (me.dead || !me.socket.writable) return;
  const n = payload.length;
  let head;
  if (n < 126) head = Buffer.from([0x80 | op, n]);
  else head = Buffer.from([0x80 | op, 126, n >> 8, n & 255]);
  try { me.socket.write(Buffer.concat([head, payload])); } catch (e) { drop(me); }
}
function sendText(me, text) { sendFrame(me, 1, Buffer.from(text, 'utf8')); }

// reads whole frames out of what has arrived so far (small, unfragmented messages only)
function parse(me) {
  while (me.buf.length >= 2 && !me.dead) {
    const b0 = me.buf[0], b1 = me.buf[1];
    const fin = (b0 & 0x80) !== 0, op = b0 & 0x0f, masked = (b1 & 0x80) !== 0;
    let len = b1 & 0x7f, off = 2;
    if (len === 127) { drop(me); return; }
    if (len === 126) { if (me.buf.length < 4) return; len = me.buf.readUInt16BE(2); off = 4; }
    if (!masked || !fin || len > 1024) { drop(me); return; }
    if (me.buf.length < off + 4 + len) return;
    const mask = me.buf.slice(off, off + 4);
    const payload = Buffer.from(me.buf.slice(off + 4, off + 4 + len));
    for (let i = 0; i < len; i++) payload[i] ^= mask[i & 3];
    me.buf = me.buf.slice(off + 4 + len);
    if (op === 1) handle(me, payload.toString('utf8'));
    else if (op === 8) { drop(me); return; }
    else if (op === 9) sendFrame(me, 10, payload);
    else if (op !== 10) { drop(me); return; }
  }
}

function handle(me, text) {
  let m;
  try { m = JSON.parse(text); } catch (e) { return; }
  if (!m || m.t !== 's') return;
  me.seen = Date.now();
  me.lobby = m.l ? 1 : 0;
  if (Array.isArray(m.h) && m.h.length === 13 && m.h.every(function (x) { return typeof x === 'number' && isFinite(x); })) me.h = m.h;
  if (Array.isArray(m.o) && m.o.length === 4) me.o = m.o.map(function (x) { return String(x).slice(0, 16); });
}

// every tick, each player is sent everyone else who is in the lobby
setInterval(function () {
  players.forEach(function (me) {
    const others = [];
    players.forEach(function (o) {
      if (o !== me && o.lobby && o.h) others.push({ i: o.id, h: o.h, o: o.o });
    });
    sendText(me, JSON.stringify({ t: 'snap', p: others }));
  });
}, TICK_MS);

setInterval(function () {
  const now = Date.now();
  players.forEach(function (me) { if (now - me.seen > IDLE_MS) drop(me); });
}, 5000);

server.listen(PORT, function () { console.log('Gorilla Box lobby server listening on port ' + PORT); });
