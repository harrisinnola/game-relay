const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3001;
const rooms = new Map(); // roomId -> Set<ws>

const server = http.createServer((req, res) => {
  if (req.url === '/health') {
    res.writeHead(200);
    res.end('ok');
    return;
  }
  res.writeHead(404);
  res.end();
});

const wss = new WebSocketServer({ server });

wss.on('connection', (ws) => {
  let currentRoom = null;

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw); } catch { return; }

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
      ws.send(JSON.stringify({ type: 'joined', room: roomId, players: rooms.get(roomId).size }));
      return;
    }

    // Relay to everyone else in the room
    if (currentRoom && rooms.has(currentRoom)) {
      const data = raw.toString();
      for (const peer of rooms.get(currentRoom)) {
        if (peer !== ws && peer.readyState === 1) {
          peer.send(data);
        }
      }
    }
  });

  ws.on('close', () => {
    if (currentRoom && rooms.has(currentRoom)) {
      rooms.get(currentRoom).delete(ws);
      // Notify remaining players
      for (const peer of rooms.get(currentRoom)) {
        if (peer.readyState === 1) {
          peer.send(JSON.stringify({ type: 'player-left', players: rooms.get(currentRoom).size }));
        }
      }
      if (rooms.get(currentRoom).size === 0) rooms.delete(currentRoom);
    }
  });
});

server.listen(PORT, () => {
  console.log(`Relay server on port ${PORT}`);
});
