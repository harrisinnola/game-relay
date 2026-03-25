const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3001;
const rooms = new Map(); // roomId -> Set<ws>

const server = http.createServer((req, res) => {
  if (req.url === '/health') {
    res.writeHead(200, { 'Access-Control-Allow-Origin': '*' });
    res.end('ok');
    return;
  }
  res.writeHead(404);
  res.end();
});

const wss = new WebSocketServer({ server });

// Ping all clients every 25s to keep connections alive
setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) { ws.terminate(); continue; }
    ws.isAlive = false;
    ws.ping();
  }
}, 25000);

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });

  let currentRoom = null;

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }

    // Client heartbeat
    if (msg.type === 'ping') {
      ws.send(JSON.stringify({ type: 'pong' }));
      return;
    }

    if (msg.type === 'join-room') {
      const roomId = msg.room;
      if (!roomId) return;

      // Leave old room
      if (currentRoom && rooms.has(currentRoom)) {
        rooms.get(currentRoom).delete(ws);
        if (rooms.get(currentRoom).size === 0) rooms.delete(currentRoom);
      }

      // Join new room
      currentRoom = roomId;
      if (!rooms.has(roomId)) rooms.set(roomId, new Set());
      rooms.get(roomId).add(ws);

      const size = rooms.get(roomId).size;
      console.log(`[ROOM] ${roomId}: player joined (${size} total)`);
      ws.send(JSON.stringify({ type: 'joined', room: roomId, players: size }));

      // Notify others that someone joined
      for (const peer of rooms.get(roomId)) {
        if (peer !== ws && peer.readyState === 1) {
          peer.send(JSON.stringify({ type: 'room-update', players: size }));
        }
      }
      return;
    }

    // Relay to everyone else in the room
    if (currentRoom && rooms.has(currentRoom)) {
      const data = raw.toString();
      let sent = 0;
      for (const peer of rooms.get(currentRoom)) {
        if (peer !== ws && peer.readyState === 1) {
          peer.send(data);
          sent++;
        }
      }
    }
  });

  ws.on('close', () => {
    if (currentRoom && rooms.has(currentRoom)) {
      rooms.get(currentRoom).delete(ws);
      const size = rooms.get(currentRoom).size;
      console.log(`[ROOM] ${currentRoom}: player left (${size} remaining)`);
      for (const peer of rooms.get(currentRoom)) {
        if (peer.readyState === 1) {
          peer.send(JSON.stringify({ type: 'player-left', players: size }));
        }
      }
      if (size === 0) rooms.delete(currentRoom);
    }
  });
});

server.listen(PORT, () => {
  console.log(`Relay server on port ${PORT}`);
});
