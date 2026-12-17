'use strict';

const crypto = require('crypto');
const http = require('http');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = parseInt(process.env.PORT || '8080', 10);
const HEARTBEAT_CHECK_INTERVAL_MS = 10000;
const CLIENT_INACTIVITY_TIMEOUT_MS = 25000;
const RECONNECT_GRACE_MS = 6000;

/**
 * rooms: Map<string, {
 *   code: string,
 *   hostWs: WebSocket | null,
 *   guestWs: WebSocket | null,
 *   hostName: string,
 *   guestName: string,
 *   hostToken: string,
 *   guestToken: string | null,
 *   hostGraceTimer: NodeJS.Timeout | null,
 *   guestGraceTimer: NodeJS.Timeout | null,
 *   createdAt: number
 * }>
 */
const rooms = new Map();

function generateSessionToken() {
  return crypto.randomBytes(16).toString('hex');
}

function clearGraceTimer(room, role) {
  if (!room) return;
  if (role === 'host' && room.hostGraceTimer) {
    clearTimeout(room.hostGraceTimer);
    room.hostGraceTimer = null;
  } else if (role === 'guest' && room.guestGraceTimer) {
    clearTimeout(room.guestGraceTimer);
    room.guestGraceTimer = null;
  }
}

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
  const role = ws._role;
  if (!code) return;

  const room = rooms.get(code);
  ws._roomCode = null;
  ws._role = null;

  if (!room) return;

  if (room.hostWs === ws || (role === 'host' && !room.hostWs)) {
    clearGraceTimer(room, 'host');
    clearGraceTimer(room, 'guest');
    if (room.guestWs && room.guestWs.readyState === WebSocket.OPEN) {
      room.guestWs._roomCode = null;
      room.guestWs._role = null;
      sendJson(room.guestWs, {
        type: 'peer_left',
        role: 'host',
        reason: reason || 'Host đã thoát phòng.'
      });
    }
    room.pendingForHost.length = 0;
    room.pendingForGuest.length = 0;
    rooms.delete(code);
    console.log(`[Relay] Room ${code} closed (host left). Active rooms: ${rooms.size}`);
  } else if (room.guestWs === ws || (role === 'guest' && !room.guestWs)) {
    clearGraceTimer(room, 'guest');
    room.guestWs = null;
    room.guestName = '';
    room.guestToken = null;
    room.pendingForGuest.length = 0;
    if (room.hostWs && room.hostWs.readyState === WebSocket.OPEN) {
      sendJson(room.hostWs, {
        type: 'peer_left',
        role: 'guest',
        reason: reason || 'Đối thủ đã rời phòng.'
      });
    } else if (!room.hostWs && !room.hostGraceTimer) {
      rooms.delete(code);
    }
    console.log(`[Relay] Guest left room ${code}. Active rooms: ${rooms.size}`);
  }
}

function startReconnectGrace(ws) {
  const code = ws._roomCode;
  const role = ws._role;
  ws._roomCode = null;
  ws._role = null;

  if (!code || (role !== 'host' && role !== 'guest')) return;
  const room = rooms.get(code);
  if (!room) return;

  if (role === 'host') {
    if (room.hostWs !== ws) return;
    room.hostWs = null;
    clearGraceTimer(room, 'host');
    room.hostGraceTimer = setTimeout(() => {
      room.hostGraceTimer = null;
      if (rooms.get(code) !== room || room.hostWs) return;
      clearGraceTimer(room, 'guest');
      if (room.guestWs && room.guestWs.readyState === WebSocket.OPEN) {
        room.guestWs._roomCode = null;
        room.guestWs._role = null;
        sendJson(room.guestWs, {
          type: 'peer_left',
          role: 'host',
          reason: 'Kết nối đã đóng.'
        });
      }
      room.pendingForHost.length = 0;
      room.pendingForGuest.length = 0;
      rooms.delete(code);
      console.log(`[Relay] Room ${code} closed (host reconnect grace expired). Active rooms: ${rooms.size}`);
    }, RECONNECT_GRACE_MS);
    console.log(`[Relay] Host disconnected from room ${code}; keeping slot for ${RECONNECT_GRACE_MS}ms grace.`);
  } else if (role === 'guest') {
    if (room.guestWs !== ws) return;
    room.guestWs = null;
    clearGraceTimer(room, 'guest');
    room.guestGraceTimer = setTimeout(() => {
      room.guestGraceTimer = null;
      if (rooms.get(code) !== room || room.guestWs) return;
      room.guestName = '';
      room.guestToken = null;
      room.pendingForGuest.length = 0;
      if (room.hostWs && room.hostWs.readyState === WebSocket.OPEN) {
        sendJson(room.hostWs, {
          type: 'peer_left',
          role: 'guest',
          reason: 'Kết nối đã đóng.'
        });
      } else if (!room.hostWs && !room.hostGraceTimer) {
        rooms.delete(code);
      }
      console.log(`[Relay] Guest reconnect grace expired in room ${code}. Active rooms: ${rooms.size}`);
    }, RECONNECT_GRACE_MS);
    console.log(`[Relay] Guest disconnected from room ${code}; keeping slot for ${RECONNECT_GRACE_MS}ms grace.`);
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

const wss = new WebSocketServer({ server, perMessageDeflate: false });

wss.on('connection', (ws) => {
  ws._lastActivityMs = Date.now();
  ws._roomCode = null;
  ws._role = null;
  ws._intentionalLeave = false;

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
        const hostToken = generateSessionToken();
        rooms.set(code, {
          code,
          hostWs: ws,
          guestWs: null,
          hostName,
          guestName: '',
          hostToken,
          guestToken: null,
          hostGraceTimer: null,
          guestGraceTimer: null,
          pendingForHost: [],
          pendingForGuest: [],
          createdAt: Date.now()
        });

        ws._roomCode = code;
        ws._role = 'host';
        ws._intentionalLeave = false;

        sendJson(ws, {
          type: 'room_created',
          code,
          role: 'host',
          sessionToken: hostToken,
          hostName
        });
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

        if ((room.guestWs && room.guestWs.readyState === WebSocket.OPEN) || room.guestGraceTimer) {
          sendJson(ws, { type: 'error', message: `Phòng ${code} đã đủ 2 người chơi (2/2).` });
          return;
        }

        if (ws._roomCode) {
          removeFromRoom(ws, 'Chuyển phòng.');
        }

        const guestName = String(msg.name || 'Player 2').slice(0, 24);
        const guestToken = generateSessionToken();
        room.guestWs = ws;
        room.guestName = guestName;
        room.guestToken = guestToken;
        room.pendingForGuest.length = 0;
        clearGraceTimer(room, 'guest');
        ws._roomCode = code;
        ws._role = 'guest';
        ws._intentionalLeave = false;

        sendJson(ws, {
          type: 'room_joined',
          code,
          role: 'guest',
          sessionToken: guestToken,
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

      case 'rejoin_room': {
        const code = String(msg.code || '').trim();
        const role = msg.role === 'host' || msg.role === 'guest' ? msg.role : '';
        const sessionToken = typeof msg.sessionToken === 'string' ? msg.sessionToken.trim() : '';

        const room = rooms.get(code);
        if (!room || !role || !sessionToken) {
          sendJson(ws, { type: 'error', message: 'Không thể nối lại phòng (phòng đã đóng hoặc token không hợp lệ).' });
          return;
        }

        const expectedToken = role === 'host' ? room.hostToken : room.guestToken;
        if (!expectedToken || sessionToken !== expectedToken) {
          sendJson(ws, { type: 'error', message: 'Không thể nối lại phòng (phòng đã đóng hoặc token không hợp lệ).' });
          return;
        }

        const existingWs = role === 'host' ? room.hostWs : room.guestWs;
        if (existingWs && existingWs !== ws) {
          existingWs._roomCode = null;
          existingWs._role = null;
          existingWs._intentionalLeave = true;
          try {
            existingWs.terminate();
          } catch {
            // Ignore terminate error on dead socket
          }
        }

        if (ws._roomCode && ws._roomCode !== code) {
          removeFromRoom(ws, 'Chuyển phòng.');
        }

        clearGraceTimer(room, role);
        if (role === 'host') {
          room.hostWs = ws;
        } else {
          room.guestWs = ws;
        }
        ws._roomCode = code;
        ws._role = role;
        ws._intentionalLeave = false;
        ws._lastActivityMs = Date.now();

        sendJson(ws, {
          type: 'room_rejoined',
          code,
          role,
          hostName: room.hostName,
          guestName: room.guestName
        });

        const pendingQueue = role === 'host' ? room.pendingForHost : room.pendingForGuest;
        if (pendingQueue && pendingQueue.length > 0) {
          const toFlush = pendingQueue.splice(0, pendingQueue.length);
          for (let i = 0; i < toFlush.length; i++) {
            try {
              if (ws.readyState === WebSocket.OPEN) {
                ws.send(toFlush[i], (err) => {
                  if (err) {
                    // Ignore send errors on closing socket
                  }
                });
              }
            } catch {
              // Ignore synchronous send errors
            }
          }
          console.log(`[Relay] Flushed ${toFlush.length} buffered packet(s) to ${role} in room ${code}.`);
        }

        const peerWs = role === 'host' ? room.guestWs : room.hostWs;
        if (peerWs && peerWs.readyState === WebSocket.OPEN) {
          sendJson(peerWs, { type: 'peer_rejoined', role });
        }

        console.log(`[Relay] ${role} rejoined room ${code}.`);
        return;
      }

      case 'leave_room': {
        ws._intentionalLeave = true;
        removeFromRoom(ws, 'Người chơi đã rời phòng.');
        return;
      }

      default: {
        // Fast-forward all gameplay / lobby packets between host <-> guest
        const code = ws._roomCode;
        if (!code) return;
        const room = rooms.get(code);
        if (!room) return;

        const isFromHost = ws === room.hostWs;
        const targetWs = isFromHost ? room.guestWs : room.hostWs;
        try {
          if (targetWs && targetWs.readyState === WebSocket.OPEN) {
            targetWs.send(rawText, (err) => {
              if (err) {
                // Ignore send errors on closing socket
              }
            });
          } else if (msg.type !== 'state') {
            const targetInGrace = isFromHost
              ? (!room.guestWs && Boolean(room.guestGraceTimer))
              : (!room.hostWs && Boolean(room.hostGraceTimer));
            if (targetInGrace) {
              const queue = isFromHost ? room.pendingForGuest : room.pendingForHost;
              if (queue.length >= 64) {
                queue.shift();
              }
              queue.push(rawText);
            }
          }
        } catch {
          // Ignore synchronous send errors
        }
      }
    }
  });

  ws.on('close', (code, reason) => {
    const reasonText = Buffer.isBuffer(reason) ? reason.toString('utf8') : String(reason || '');
    console.log(`[Relay] Socket closed (code=${code}, reason="${reasonText}", room=${ws._roomCode || 'none'}, role=${ws._role || 'none'}, intentional=${Boolean(ws._intentionalLeave)})`);
    if (ws._intentionalLeave) {
      removeFromRoom(ws, 'Người chơi đã rời phòng.');
      return;
    }
    startReconnectGrace(ws);
  });

  ws.on('error', (err) => {
    console.warn(`[Relay] Socket error (room=${ws._roomCode || 'none'}, role=${ws._role || 'none'}): ${err && err.message ? err.message : err}`);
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
  rooms.forEach((room) => {
    clearGraceTimer(room, 'host');
    clearGraceTimer(room, 'guest');
  });
  rooms.clear();
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`[Aira PvP RelayServer] Listening on 0.0.0.0:${PORT}`);
});
