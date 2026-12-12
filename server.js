'use strict';

const http = require('http');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = parseInt(process.env.PORT || '8080', 10);
const HEARTBEAT_CHECK_INTERVAL_MS = 10000;
const CLIENT_INACTIVITY_TIMEOUT_MS = 25000;

/**
 * rooms: Map<string, {
 *   code: string,
 *   hostWs: WebSocket,
 *   guestWs: WebSocket | null,
 *   hostName: string,
 *   guestName: string,
 *   createdAt: number
 * }>
 */
const rooms = new Map();

function generateUniqueRoomCode() {
  for (let attempt = 0; attempt < 1000; attempt++) {
    const code = String(Math.floor(100000 + Math.random() * 900000));
    if (!rooms.has(code)) {
      return code;
    }
  }
  return null;
}

function sendJson(ws, obj) {
  try {
    if (ws && ws.readyState === WebSocket.OPEN) {
      ws.send(JSON.stringify(obj), (err) => {
        if (err) {
          // Ignore send errors on closing socket
        }
      });
    }
  } catch {
    // Ignore synchronous send errors
  }
}

function removeFromRoom(ws, reason) {
  const code = ws._roomCode;
  if (!code) return;

  const room = rooms.get(code);
  ws._roomCode = null;
  ws._role = null;

  if (!room) return;

  if (room.hostWs === ws) {
    if (room.guestWs && room.guestWs.readyState === WebSocket.OPEN) {
      room.guestWs._roomCode = null;
      room.guestWs._role = null;
      sendJson(room.guestWs, {
        type: 'peer_left',
        role: 'host',
        reason: reason || 'Host đã thoát phòng.'
      });
    }
    rooms.delete(code);
    console.log(`[Relay] Room ${code} closed (host left). Active rooms: ${rooms.size}`);
  } else if (room.guestWs === ws) {
    room.guestWs = null;
    room.guestName = '';
    if (room.hostWs && room.hostWs.readyState === WebSocket.OPEN) {
      sendJson(room.hostWs, {
        type: 'peer_left',
        role: 'guest',
        reason: reason || 'Đối thủ đã rời phòng.'
      });
    }
    console.log(`[Relay] Guest left room ${code}. Active rooms: ${rooms.size}`);
  }
}

const server = http.createServer((req, res) => {
  const path = (req.url || '/').split('?')[0];
  if ((req.method === 'GET' || req.method === 'HEAD') && (path === '/' || path === '/healthz')) {
    res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end(req.method === 'HEAD' ? undefined : 'Aira Relay Server OK');
    return;
  }

  res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Not Found');
});

const wss = new WebSocketServer({ server });

wss.on('connection', (ws) => {
  ws._lastActivityMs = Date.now();
  ws._roomCode = null;
  ws._role = null;

  ws.on('pong', () => {
    ws._lastActivityMs = Date.now();
  });

  ws.on('message', (data, isBinary) => {
    ws._lastActivityMs = Date.now();
    if (isBinary) return;

    const rawText = typeof data === 'string' ? data : data.toString('utf8');
    let msg;
    try {
      msg = JSON.parse(rawText);
    } catch {
      sendJson(ws, { type: 'error', message: 'Invalid JSON payload.' });
      return;
    }

    if (!msg || typeof msg.type !== 'string') {
      return;
    }

    switch (msg.type) {
      case 'ping': {
        sendJson(ws, { type: 'pong', t: msg.t || Date.now() });
        return;
      }

      case 'create_room': {
        if (ws._roomCode) {
          removeFromRoom(ws, 'Chuyển phòng mới.');
        }

        const code = generateUniqueRoomCode();
        if (!code) {
          sendJson(ws, { type: 'error', message: 'Server đầy phòng, vui lòng thử lại.' });
          return;
        }

        const hostName = String(msg.name || 'Player 1').slice(0, 24);
        rooms.set(code, {
          code,
          hostWs: ws,
          guestWs: null,
          hostName,
          guestName: '',
          createdAt: Date.now()
        });

        ws._roomCode = code;
        ws._role = 'host';

        sendJson(ws, { type: 'room_created', code, hostName });
        console.log(`[Relay] Room ${code} created by "${hostName}". Active rooms: ${rooms.size}`);
        return;
      }

      case 'join_room': {
        const code = String(msg.code || '').trim();
        if (!/^\d{6}$/.test(code)) {
          sendJson(ws, { type: 'error', message: 'Mã phòng phải gồm đúng 6 chữ số.' });
          return;
        }

        const room = rooms.get(code);
        if (!room || !room.hostWs || room.hostWs.readyState !== WebSocket.OPEN) {
          sendJson(ws, { type: 'error', message: `Không tìm thấy phòng mã ${code}.` });
          return;
        }

        if (room.guestWs && room.guestWs.readyState === WebSocket.OPEN) {
          sendJson(ws, { type: 'error', message: `Phòng ${code} đã đủ 2 người chơi (2/2).` });
          return;
        }

        if (ws._roomCode) {
          removeFromRoom(ws, 'Chuyển phòng.');
        }

        const guestName = String(msg.name || 'Player 2').slice(0, 24);
        room.guestWs = ws;
        room.guestName = guestName;
        ws._roomCode = code;
        ws._role = 'guest';

        sendJson(ws, {
          type: 'room_joined',
          code,
          hostName: room.hostName,
          guestName
        });

        sendJson(room.hostWs, {
          type: 'peer_joined',
          code,
          name: guestName
        });

        console.log(`[Relay] "${guestName}" joined room ${code}.`);
        return;
      }

      case 'leave_room': {
        removeFromRoom(ws, 'Người chơi đã rời phòng.');
        return;
      }

      default: {
        // Fast-forward all gameplay / lobby packets between host <-> guest
        const code = ws._roomCode;
        if (!code) return;
        const room = rooms.get(code);
        if (!room) return;

        const targetWs = ws === room.hostWs ? room.guestWs : room.hostWs;
        try {
          if (targetWs && targetWs.readyState === WebSocket.OPEN) {
            targetWs.send(rawText, (err) => {
              if (err) {
                // Ignore send errors on closing socket
              }
            });
          }
        } catch {
          // Ignore synchronous send errors
        }
      }
    }
  });

  ws.on('close', () => {
    removeFromRoom(ws, 'Kết nối đã đóng.');
  });

  ws.on('error', () => {
    removeFromRoom(ws, 'Lỗi kết nối.');
  });
});

// Application-level activity watchdog (avoids ws.ping() control frame conflicts on Android SslStream)
const heartbeatTimer = setInterval(() => {
  const now = Date.now();
  wss.clients.forEach((ws) => {
    if (now - (ws._lastActivityMs || 0) > CLIENT_INACTIVITY_TIMEOUT_MS) {
      removeFromRoom(ws, 'Mất kết nối (timeout).');
      try {
        ws.terminate();
      } catch {
        // Ignore terminate error on closed socket
      }
    }
  });
}, HEARTBEAT_CHECK_INTERVAL_MS);

wss.on('error', (err) => {
  console.error('[Relay] WebSocketServer error:', err && err.message ? err.message : err);
});

wss.on('close', () => {
  clearInterval(heartbeatTimer);
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`[Aira PvP RelayServer] Listening on 0.0.0.0:${PORT}`);
});
