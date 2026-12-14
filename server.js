// Room relay: passes packets between a host and up to 7 friends. No accounts, nothing saved.
const http = require('http');
const { WebSocketServer } = require('ws');

const rooms = new Map(); // code -> { peers: Map(id -> socket), next: id }
const LETTERS = 'ABCDEFGHJKMNPQRSTUVWXYZ';
const server = http.createServer((req, res) => res.end('relay ok'));
const wss = new WebSocketServer({ server, maxPayload: 65536 });

const say = (ws, msg) => { if (ws.readyState === 1) ws.send(JSON.stringify(msg)); };
const refuse = (ws, msg) => { say(ws, { t: 'error', msg }); ws.close(); };

wss.on('connection', (ws, req) => {
  const query = new URL(req.url, 'http://x').searchParams;
  let code, room, id;
  if (query.has('host')) {
    if (rooms.size >= 200) return refuse(ws, 'Server is full');
    do code = Array.from({ length: 4 }, () => LETTERS[Math.floor(Math.random() * LETTERS.length)]).join('');
    while (rooms.has(code));
    room = { peers: new Map(), next: 2 };
    rooms.set(code, room);
    id = 1;
  } else {
    code = (query.get('join') || '').toUpperCase();
    room = rooms.get(code);
    if (!room) return refuse(ws, 'No room with that code');
    if (room.peers.size >= 8) return refuse(ws, 'Room is full');
    id = room.next++;
  }
  room.peers.set(id, ws);
  say(ws, { t: 'ready', id, code });
  if (id !== 1) say(room.peers.get(1), { t: 'join', id });

  // Packet: int32 target, 1 byte mode, data. It goes out with the sender's id in front instead.
  ws.on('message', (data, isBinary) => {
    if (!isBinary || data.length < 6) return; // text = keep-alive ping
    const target = data.readInt32LE(0);
    const out = Buffer.from(data);
    out.writeInt32LE(id, 0);
    for (const [pid, peer] of room.peers) {
      if (pid === id || peer.readyState !== 1) continue;
      const wanted = id !== 1 ? pid === 1 // friends only talk to the host
        : target === 0 || target === pid || (target < 0 && pid !== -target);
      if (wanted && peer.bufferedAmount < 1e6) peer.send(out);
    }
  });

  ws.on('error', () => {});
  ws.on('close', () => {
    room.peers.delete(id);
    if (id !== 1) return say(room.peers.get(1) || ws, { t: 'left', id });
    rooms.delete(code);
    for (const peer of room.peers.values()) refuse(peer, 'The host left the game');
  });
});

// drop dead connections (phone lost signal)
setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.dead) { ws.terminate(); continue; }
    ws.dead = true;
    ws.ping();
  }
}, 20000);
wss.on('connection', ws => ws.on('pong', () => { ws.dead = false; }));

server.listen(process.env.PORT || 10000, () => console.log('relay running'));
