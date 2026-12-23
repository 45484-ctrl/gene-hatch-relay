const http = require('http');
const { WebSocketServer } = require('ws');
const rooms = new Map();
const web = http.createServer((q, r) => r.end('gene hatch relay ok'));
const wss = new WebSocketServer({ server: web, maxPayload: 64 * 1024 });
const code = () => Array.from({ length: 5 }, () => 'ABCDEFGHJKMNPQRSTUVWXYZ23456789'[Math.random() * 31 | 0]).join('');
const say = (s, o) => s.readyState === 1 && s.send(JSON.stringify(o));

wss.on('connection', (sock, req) => {
  const want = (new URL(req.url, 'http://x').searchParams.get('join') || '').toUpperCase();
  let room, id;
  if (!want) {
    let c; do c = code(); while (rooms.has(c));
    room = { code: c, peers: new Map([[1, sock]]), next: 2, locked: false };
    rooms.set(c, room); id = 1;
    say(sock, { t: 'room', code: c });
  } else {
    room = rooms.get(want);
    if (!room || room.locked || room.peers.size >= 4) { say(sock, { t: 'error' }); return sock.close(); }
    id = room.next++; room.peers.set(id, sock);
    say(sock, { t: 'joined', id });
    say(room.peers.get(1), { t: 'peer', id });
  }
  sock.on('message', (data, binary) => {
    if (!binary) { if (id === 1 && String(data) === 'lock') room.locked = true; return; }
    if (data.length < 4) return;
    const to = data.readInt32LE(0);
    if (id !== 1 && to !== 1) return;
    const dest = room.peers.get(to);
    if (!dest || dest.readyState !== 1) return;
    const out = Buffer.from(data);
    out.writeInt32LE(id, 0);
    dest.send(out);
  });
  sock.on('close', () => {
    room.peers.delete(id);
    if (id === 1) { room.peers.forEach(s => s.close()); rooms.delete(room.code); }
    else if (room.peers.has(1)) say(room.peers.get(1), { t: 'left', id });
  });
  sock.on('error', () => {});
});
setInterval(() => wss.clients.forEach(s => s.ping()), 25000);
web.listen(process.env.PORT || 8080, () => console.log('relay ready'));
