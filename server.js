const http = require('http');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3001;
const rooms = new Map(); // roomId -> Set<ws>

// Billy's Game Builder state (in-memory, resets on restart)
const billyState = {
  status: 'idle',       // 'idle' | 'building' | 'ready'
  lastPrompt: '',
  lastUpdated: '',
  prompts: []           // { id, prompt, processed: bool }
};

function corsHeaders() {
  return {
    'Access-Control-Allow-Origin': '*',
    'Access-Control-Allow-Methods': 'GET, POST, OPTIONS',
    'Access-Control-Allow-Headers': 'Content-Type',
  };
}

function jsonResponse(res, statusCode, data) {
  const headers = { ...corsHeaders(), 'Content-Type': 'application/json' };
  res.writeHead(statusCode, headers);
  res.end(JSON.stringify(data));
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    let body = '';
    req.on('data', chunk => { body += chunk; });
    req.on('end', () => {
      try { resolve(JSON.parse(body)); }
      catch { resolve({}); }
    });
    req.on('error', reject);
  });
}

const server = http.createServer(async (req, res) => {
  // Handle CORS preflight for all /api/billy/* routes
  if (req.method === 'OPTIONS' && req.url.startsWith('/api/billy/')) {
    res.writeHead(204, corsHeaders());
    res.end();
    return;
  }

  // POST /api/billy/submit
  if (req.method === 'POST' && req.url === '/api/billy/submit') {
    const data = await readBody(req);
    if (!data.prompt) {
      return jsonResponse(res, 400, { error: 'prompt is required' });
    }
    const id = Date.now();
    billyState.prompts.push({ id, prompt: data.prompt, processed: false });
    billyState.lastPrompt = data.prompt;
    billyState.lastUpdated = new Date().toISOString();
    console.log(`[BILLY] New prompt submitted: ${data.prompt.substring(0, 80)}...`);
    return jsonResponse(res, 200, { ok: true, id });
  }

  // GET /api/billy/status
  if (req.method === 'GET' && req.url === '/api/billy/status') {
    return jsonResponse(res, 200, {
      status: billyState.status,
      lastPrompt: billyState.lastPrompt,
      lastUpdated: billyState.lastUpdated
    });
  }

  // GET /api/billy/prompts
  if (req.method === 'GET' && req.url === '/api/billy/prompts') {
    const pending = billyState.prompts.filter(p => !p.processed);
    return jsonResponse(res, 200, pending);
  }

  // POST /api/billy/ack
  if (req.method === 'POST' && req.url === '/api/billy/ack') {
    billyState.prompts.forEach(p => { p.processed = true; });
    billyState.status = 'building';
    billyState.lastUpdated = new Date().toISOString();
    console.log('[BILLY] Prompts acknowledged, status -> building');
    return jsonResponse(res, 200, { ok: true });
  }

  // POST /api/billy/done
  if (req.method === 'POST' && req.url === '/api/billy/done') {
    billyState.status = 'ready';
    billyState.lastUpdated = new Date().toISOString();
    console.log('[BILLY] Build done, status -> ready');
    return jsonResponse(res, 200, { ok: true });
  }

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
