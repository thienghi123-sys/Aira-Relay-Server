'use strict';

const crypto = require('crypto');
const http = require('http');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = parseInt(process.env.PORT || '8080', 10);
const HEARTBEAT_CHECK_INTERVAL_MS = 10000;
const CLIENT_INACTIVITY_TIMEOUT_MS = 25000;
const RECONNECT_GRACE_MS = 6000;
const LOBBY_CHAT_COOLDOWN_MS = 400;
const MAX_ROOM_NAME_LEN = 28;
const MAX_PLAYER_NAME_LEN = 24;
const MAX_CHAT_TEXT_LEN = 120;

/**
 * rooms: Map<string, {
 *   code: string,
 *   roomName: string,
 *   password: string,
 *   isPrivate: boolean,
 *   mode: '1v1' | '3v3',
 *   phase: 'lobby' | 'select' | 'match',
 *   hostWs: WebSocket | null,
 *   guestWs: WebSocket | null,
 *   hostName: string,
 *   guestName: string,
 *   hostProfile: object,
 *   guestProfile: object | null,
 *   guestReady: boolean,
 *   lastChatAtByRole: { host: number, guest: number },
 *   hostToken: string,
 *   guestToken: string | null,
 *   hostGraceTimer: NodeJS.Timeout | null,
 *   guestGraceTimer: NodeJS.Timeout | null,
 *   pendingForHost: Array,
 *   pendingForGuest: Array,
 *   createdAt: number
 * }>
 */
const MAP_SELECT_DURATION_MS = 15000;
const MIN_MAP_ID = 0;
const MAX_MAP_ID = 7;

function clampMapId(value, fallback = 0) {
  const parsed = parseInt(value, 10);
  if (!Number.isFinite(parsed)) return fallback;
  return Math.max(MIN_MAP_ID, Math.min(MAX_MAP_ID, parsed));
}

function createDefaultMapSelectState() {
  return {
    active: false,
    hostPick: 0,
    guestPick: 0,
    hostConfirmed: false,
    guestConfirmed: false,
    mapPlan: [],
    deadlineAt: 0,
    resolved: false,
    timer: null
  };
}

function clearMapSelectTimer(room) {
  if (room && room.mapSelect && room.mapSelect.timer) {
    clearTimeout(room.mapSelect.timer);
    room.mapSelect.timer = null;
  }
}

function resetRoomMapSelect(room) {
  if (!room) return;
  clearMapSelectTimer(room);
  room.mapSelect = createDefaultMapSelectState();
}

function broadcastToRoom(room, payload) {
  if (!room) return;
  if (room.hostWs && room.hostWs.readyState === WebSocket.OPEN) {
    sendJson(room.hostWs, payload);
  }
  if (room.guestWs && room.guestWs.readyState === WebSocket.OPEN) {
    sendJson(room.guestWs, payload);
  }
}

function broadcastMapSelectState(room) {
  if (!room) return;
  if (!room.mapSelect) room.mapSelect = createDefaultMapSelectState();
  const ms = room.mapSelect;
  const remainingSec = ms.active && ms.deadlineAt > 0
    ? Math.max(0, Math.ceil((ms.deadlineAt - Date.now()) / 1000))
    : 0;
  broadcastToRoom(room, {
    type: 'map_select_state',
    active: Boolean(ms.active),
    hostPick: clampMapId(ms.hostPick, 0),
    guestPick: clampMapId(ms.guestPick, 0),
    hostConfirmed: Boolean(ms.hostConfirmed),
    guestConfirmed: Boolean(ms.guestConfirmed),
    remainingSec,
    mode: room.mode
  });
}

function resolveRoomMapPlan(room) {
  if (!room) return null;
  if (!room.mapSelect) room.mapSelect = createDefaultMapSelectState();
  const ms = room.mapSelect;
  if (ms.resolved) return ms.mapPlan;

  clearMapSelectTimer(room);
  ms.active = false;
  ms.resolved = true;
  ms.deadlineAt = 0;

  const p1Map = clampMapId(ms.hostPick, 0);
  const p2Map = clampMapId(ms.guestPick, 0);
  let mapPlan;

  if (p1Map === p2Map) {
    mapPlan = [p1Map, p1Map, p1Map, p1Map, p1Map];
  } else if (room.mode === '3v3') {
    const first = Math.random() < 0.5 ? p1Map : p2Map;
    const second = first === p1Map ? p2Map : p1Map;
    const r3 = Math.random() < 0.5 ? first : second;
    const r4 = r3 === first ? second : first;
    const r5 = Math.random() < 0.5 ? first : second;
    mapPlan = [first, second, r3, r4, r5];
  } else {
    const chosen = Math.random() < 0.5 ? p1Map : p2Map;
    mapPlan = [chosen, chosen, chosen, chosen, chosen];
  }

  ms.mapPlan = mapPlan;
  const resolvedPayload = {
    type: 'map_plan_resolved',
    p1Map,
    p2Map,
    mode: room.mode,
    mapPlan,
    selectedRound1Map: mapPlan[0]
  };
  broadcastToRoom(room, resolvedPayload);
  console.log(`[Relay] Room ${room.code} map plan resolved (mode=${room.mode}, p1=${p1Map}, p2=${p2Map}, plan=[${mapPlan.join(',')}]).`);
  return mapPlan;
}

const rooms = new Map();

function generateSessionToken() {
  return crypto.randomBytes(16).toString('hex');
}

function sanitizeText(value, maxLen, fallback = '') {
  if (value === undefined || value === null) return fallback;
  const cleaned = String(value).replace(/[\r\n\t]+/g, ' ').trim();
  if (!cleaned) return fallback;
  return cleaned.slice(0, maxLen);
}

function normalizeMode(mode) {
  return String(mode || '').trim().toLowerCase() === '3v3' ? '3v3' : '1v1';
}

function normalizeProfile(rawProfile, fallbackName) {
  const src = rawProfile && typeof rawProfile === 'object' ? rawProfile : {};
  const name = sanitizeText(src.name, MAX_PLAYER_NAME_LEN, sanitizeText(fallbackName, MAX_PLAYER_NAME_LEN, 'Player'));
  const avatarParsed = parseInt(src.avatarId, 10);
  const avatarId = Number.isFinite(avatarParsed) ? Math.max(0, Math.min(9, avatarParsed)) : 0;
  const rankLabel = sanitizeText(src.rankLabel, 24, 'Tân Thủ');
  const winsParsed = parseInt(src.wins, 10);
  const wins = Number.isFinite(winsParsed) ? Math.max(0, winsParsed) : 0;
  const matchesParsed = parseInt(src.totalMatches, 10);
  const totalMatches = Number.isFinite(matchesParsed) ? Math.max(wins, matchesParsed) : wins;
  const pingParsed = Number(src.pingMs);
  const pingMs = Number.isFinite(pingParsed) && pingParsed >= 0 ? Math.min(999, Math.round(pingParsed)) : -1;

  return {
    name,
    avatarId,
    rankLabel,
    wins,
    totalMatches,
    pingMs
  };
}

function buildRoomStateSnapshot(room) {
  return {
    code: room.code,
    roomName: room.roomName,
    hasPassword: Boolean(room.password),
    isPrivate: Boolean(room.isPrivate),
    mode: room.mode,
    phase: room.phase,
    hostName: room.hostName,
    guestName: room.guestName,
    hostConnected: Boolean(room.hostWs && room.hostWs.readyState === WebSocket.OPEN),
    guestConnected: Boolean(room.guestWs && room.guestWs.readyState === WebSocket.OPEN),
    guestReady: Boolean(room.guestReady),
    hostProfile: room.hostProfile,
    guestProfile: room.guestProfile,
    createdAt: room.createdAt
  };
}

function sendRoomStateSync(room, targetWs = null) {
  if (!room) return;
  const payload = {
    type: 'room_state_sync',
    ...buildRoomStateSnapshot(room)
  };
  if (targetWs) {
    sendJson(targetWs, payload);
    return;
  }
  if (room.hostWs && room.hostWs.readyState === WebSocket.OPEN) {
    sendJson(room.hostWs, payload);
  }
  if (room.guestWs && room.guestWs.readyState === WebSocket.OPEN) {
    sendJson(room.guestWs, payload);
  }
}

function broadcastLobbyChat(room, payload) {
  if (!room) return;
  if (room.hostWs && room.hostWs.readyState === WebSocket.OPEN) {
    sendJson(room.hostWs, payload);
  }
  if (room.guestWs && room.guestWs.readyState === WebSocket.OPEN) {
    sendJson(room.guestWs, payload);
  }
}

function broadcastSystemChat(room, text) {
  if (!room || !text) return;
  broadcastLobbyChat(room, {
    type: 'lobby_chat',
    senderRole: 'system',
    senderName: 'HỆ THỐNG',
    avatarId: -1,
    text,
    ts: Date.now()
  });
}

function getPublicRoomsList() {
  const result = [];
  rooms.forEach((room) => {
    if (!room.hostWs || room.hostWs.readyState !== WebSocket.OPEN) return;
    if (room.phase !== 'lobby') return;
    if (room.isPrivate) return;
    if ((room.guestWs && room.guestWs.readyState === WebSocket.OPEN) || room.guestGraceTimer) return;

    result.push({
      code: room.code,
      roomName: room.roomName,
      hostName: room.hostName,
      mode: room.mode,
      hasPassword: Boolean(room.password),
      playersCount: 1,
      maxPlayers: 2,
      createdAt: room.createdAt
    });
  });
  result.sort((a, b) => b.createdAt - a.createdAt);
  return result;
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

const EPHEMERAL_PACKET_TYPES = new Set([
  'state',
  'pvp_ping',
  'pvp_pong',
  'pvp_fx',
  'domain_clash'
]);

const MAX_GRACE_QUEUE_LENGTH = 32;
const REJOIN_FLUSH_INITIAL_DELAY_MS = 35;
const REJOIN_FLUSH_STEP_DELAY_MS = 12;

function enqueuePendingPacket(queue, msg, rawText) {
  if (!queue || !msg || !msg.type || EPHEMERAL_PACKET_TYPES.has(msg.type)) {
    return;
  }

  const relSeq = typeof msg.relSeq === 'number' && msg.relSeq > 0 ? msg.relSeq : 0;
  const epoch = typeof msg.matchEpoch === 'number' ? msg.matchEpoch : (typeof msg.epoch === 'number' ? msg.epoch : 0);

  if (msg.type === 'lobby_state' || msg.type === 'client_select') {
    for (let i = queue.length - 1; i >= 0; i--) {
      if (queue[i].type === msg.type) {
        queue.splice(i, 1);
      }
    }
  } else if (relSeq > 0) {
    for (let i = 0; i < queue.length; i++) {
      if (queue[i].type === msg.type && queue[i].relSeq === relSeq && queue[i].epoch === epoch) {
        return;
      }
    }
  }

  while (queue.length >= MAX_GRACE_QUEUE_LENGTH) {
    queue.shift();
  }
  queue.push({ type: msg.type, relSeq, epoch, raw: rawText });
}

function flushPendingPacketsPaced(ws, room, code, role, toFlush) {
  if (!toFlush || toFlush.length === 0) return;
  let index = 0;

  const sendNext = () => {
    if (index >= toFlush.length) return;
    if (rooms.get(code) !== room || ws.readyState !== WebSocket.OPEN || ws._roomCode !== code) {
      return;
    }

    const activeRoleWs = role === 'host' ? room.hostWs : room.guestWs;
    if (activeRoleWs !== ws) {
      return;
    }

    try {
      ws.send(toFlush[index].raw, (err) => {
        if (err) {
          // Ignore send errors on closing socket
        }
      });
    } catch {
      return;
    }

    index++;
    if (index < toFlush.length) {
      setTimeout(sendNext, REJOIN_FLUSH_STEP_DELAY_MS);
    }
  };

  setTimeout(sendNext, REJOIN_FLUSH_INITIAL_DELAY_MS);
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

function resetGuestSlotInRoom(room) {
  if (!room) return;
  clearGraceTimer(room, 'guest');
  resetRoomMapSelect(room);
  room.guestWs = null;
  room.guestName = '';
  room.guestProfile = null;
  room.guestReady = false;
  room.guestToken = null;
  room.lastChatAtByRole.guest = 0;
  room.pendingForGuest.length = 0;
  if (room.phase !== 'match') {
    room.phase = 'lobby';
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
    clearMapSelectTimer(room);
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
    const prevGuestName = room.guestName;
    resetGuestSlotInRoom(room);
    if (room.hostWs && room.hostWs.readyState === WebSocket.OPEN) {
      sendJson(room.hostWs, {
        type: 'peer_left',
        role: 'guest',
        reason: reason || 'Đối thủ đã rời phòng.'
      });
      sendRoomStateSync(room, room.hostWs);
      if (prevGuestName) {
        broadcastSystemChat(room, `${prevGuestName} đã rời phòng.`);
      }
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
      clearMapSelectTimer(room);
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
      const prevGuestName = room.guestName;
      resetGuestSlotInRoom(room);
      if (room.hostWs && room.hostWs.readyState === WebSocket.OPEN) {
        sendJson(room.hostWs, {
          type: 'peer_left',
          role: 'guest',
          reason: 'Kết nối đã đóng.'
        });
        sendRoomStateSync(room, room.hostWs);
        if (prevGuestName) {
          broadcastSystemChat(room, `${prevGuestName} đã mất kết nối.`);
        }
      } else if (!room.hostWs && !room.hostGraceTimer) {
        rooms.delete(code);
      }
      console.log(`[Relay] Guest reconnect grace expired in room ${code}. Active rooms: ${rooms.size}`);
    }, RECONNECT_GRACE_MS);
    console.log(`[Relay] Guest disconnected from room ${code}; keeping slot for ${RECONNECT_GRACE_MS}ms grace.`);
  }
}

function completeGuestJoinRoom(ws, room, msg) {
  if (ws._roomCode) {
    removeFromRoom(ws, 'Chuyển phòng.');
  }

  const fallbackName = sanitizeText(msg.name, MAX_PLAYER_NAME_LEN, 'Player 2');
  const guestProfile = normalizeProfile(msg.profile, fallbackName);
  const guestName = guestProfile.name;
  const guestToken = generateSessionToken();

  clearGraceTimer(room, 'guest');
  room.guestWs = ws;
  room.guestName = guestName;
  room.guestProfile = guestProfile;
  room.guestReady = false;
  room.guestToken = guestToken;
  room.lastChatAtByRole.guest = 0;
  room.pendingForGuest.length = 0;
  ws._roomCode = room.code;
  ws._role = 'guest';
  ws._intentionalLeave = false;

  const snapshot = buildRoomStateSnapshot(room);

  sendJson(ws, {
    type: 'room_joined',
    code: room.code,
    role: 'guest',
    sessionToken: guestToken,
    hostName: room.hostName,
    guestName,
    roomState: snapshot
  });

  sendJson(room.hostWs, {
    type: 'peer_joined',
    code: room.code,
    name: guestName,
    profile: guestProfile
  });

  sendRoomStateSync(room);
  broadcastSystemChat(room, `${guestName} đã tham gia phòng.`);

  console.log(`[Relay] "${guestName}" joined room ${room.code}.`);
}

const server = http.createServer((req, res) => {
  const path = (req.url || '/').split('?')[0];
  if ((req.method === 'GET' || req.method === 'HEAD') && (path === '/' || path === '/healthz')) {
    res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end(req.method === 'HEAD' ? undefined : 'Aira Relay Server OK');
    return;
  }

  if (req.method === 'GET' && path === '/rooms') {
    const publicRooms = getPublicRoomsList();
    res.writeHead(200, {
      'Content-Type': 'application/json; charset=utf-8',
      'Access-Control-Allow-Origin': '*'
    });
    res.end(JSON.stringify({
      ok: true,
      count: publicRooms.length,
      rooms: publicRooms
    }));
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
      sendJson(ws, { type: 'error', code: 'INVALID_JSON', message: 'Invalid JSON payload.' });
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

      case 'list_rooms': {
        sendJson(ws, {
          type: 'room_list',
          rooms: getPublicRoomsList()
        });
        return;
      }

      case 'create_room': {
        if (ws._roomCode) {
          removeFromRoom(ws, 'Chuyển phòng mới.');
        }

        const code = generateUniqueRoomCode();
        if (!code) {
          sendJson(ws, { type: 'error', code: 'SERVER_FULL', message: 'Server đầy phòng, vui lòng thử lại.' });
          return;
        }

        const fallbackHostName = sanitizeText(msg.name, MAX_PLAYER_NAME_LEN, 'Player 1');
        const hostProfile = normalizeProfile(msg.profile, fallbackHostName);
        const hostName = hostProfile.name;
        const roomName = sanitizeText(msg.roomName, MAX_ROOM_NAME_LEN, sanitizeText(`PHÒNG CỦA ${hostName}`, MAX_ROOM_NAME_LEN, 'PHÒNG PVP'));
        const password = typeof msg.password === 'string' ? msg.password.trim().slice(0, 32) : '';
        const isPrivate = Boolean(msg.isPrivate);
        const mode = normalizeMode(msg.mode);
        const hostToken = generateSessionToken();

        const room = {
          code,
          roomName,
          password,
          isPrivate,
          mode,
          phase: 'lobby',
          hostWs: ws,
          guestWs: null,
          hostName,
          guestName: '',
          hostProfile,
          guestProfile: null,
          guestReady: false,
          lastChatAtByRole: { host: 0, guest: 0 },
          hostToken,
          guestToken: null,
          hostGraceTimer: null,
          guestGraceTimer: null,
          pendingForHost: [],
          pendingForGuest: [],
          mapSelect: createDefaultMapSelectState(),
          createdAt: Date.now()
        };
        rooms.set(code, room);

        ws._roomCode = code;
        ws._role = 'host';
        ws._intentionalLeave = false;

        const snapshot = buildRoomStateSnapshot(room);
        sendJson(ws, {
          type: 'room_created',
          code,
          role: 'host',
          sessionToken: hostToken,
          hostName,
          roomState: snapshot
        });
        sendRoomStateSync(room, ws);
        console.log(`[Relay] Room ${code} ("${roomName}", mode=${mode}, private=${isPrivate}, pw=${Boolean(password)}) created by "${hostName}". Active rooms: ${rooms.size}`);
        return;
      }

      case 'join_room': {
        const code = String(msg.code || '').trim();
        if (!/^\d{6}$/.test(code)) {
          sendJson(ws, { type: 'error', code: 'INVALID_CODE', message: 'Mã phòng phải gồm đúng 6 chữ số.' });
          return;
        }

        const room = rooms.get(code);
        if (!room || !room.hostWs || room.hostWs.readyState !== WebSocket.OPEN) {
          sendJson(ws, { type: 'error', code: 'ROOM_NOT_FOUND', message: `Không tìm thấy phòng mã ${code}.` });
          return;
        }

        if (room.phase !== 'lobby') {
          sendJson(ws, { type: 'error', code: 'ROOM_ALREADY_STARTED', message: `Phòng ${code} đã bắt đầu chọn tướng hoặc đang thi đấu.` });
          return;
        }

        if ((room.guestWs && room.guestWs.readyState === WebSocket.OPEN) || room.guestGraceTimer) {
          sendJson(ws, { type: 'error', code: 'ROOM_FULL', message: `Phòng ${code} đã đủ 2 người chơi (2/2).` });
          return;
        }

        if (room.password) {
          const providedPw = typeof msg.password === 'string' ? msg.password.trim() : '';
          if (providedPw !== room.password) {
            sendJson(ws, { type: 'error', code: 'WRONG_PASSWORD', message: 'Mật khẩu phòng không chính xác.' });
            return;
          }
        }

        completeGuestJoinRoom(ws, room, msg);
        return;
      }

      case 'quick_join': {
        const rawMode = String(msg.mode || '').trim().toLowerCase();
        const wantMode = (rawMode === '1v1' || rawMode === '3v3') ? rawMode : '';

        let matchedRoom = null;
        rooms.forEach((room) => {
          if (matchedRoom) return;
          if (!room.hostWs || room.hostWs.readyState !== WebSocket.OPEN) return;
          if (room.phase !== 'lobby') return;
          if (room.isPrivate) return;
          if (room.password) return;
          if ((room.guestWs && room.guestWs.readyState === WebSocket.OPEN) || room.guestGraceTimer) return;
          if (wantMode && room.mode !== wantMode) return;
          matchedRoom = room;
        });

        if (!matchedRoom) {
          sendJson(ws, {
            type: 'error',
            code: 'NO_PUBLIC_ROOM',
            message: 'Hiện chưa có phòng công khai nào đang chờ.'
          });
          return;
        }

        completeGuestJoinRoom(ws, matchedRoom, msg);
        return;
      }

      case 'lobby_chat': {
        const code = ws._roomCode;
        if (!code) return;
        const room = rooms.get(code);
        if (!room) return;

        const role = ws === room.hostWs ? 'host' : (ws === room.guestWs ? 'guest' : '');
        if (!role) return;

        const text = sanitizeText(msg.text, MAX_CHAT_TEXT_LEN, '');
        if (!text) return;

        const now = Date.now();
        const lastAt = room.lastChatAtByRole[role] || 0;
        if (now - lastAt < LOBBY_CHAT_COOLDOWN_MS) {
          return;
        }
        room.lastChatAtByRole[role] = now;

        const profile = role === 'host' ? room.hostProfile : room.guestProfile;
        const senderName = profile && profile.name ? profile.name : (role === 'host' ? room.hostName : room.guestName);
        const avatarId = profile && typeof profile.avatarId === 'number' ? profile.avatarId : 0;

        broadcastLobbyChat(room, {
          type: 'lobby_chat',
          senderRole: role,
          senderName,
          avatarId,
          text,
          ts: now
        });
        return;
      }

      case 'lobby_ready': {
        const code = ws._roomCode;
        if (!code) return;
        const room = rooms.get(code);
        if (!room || ws !== room.guestWs || room.phase !== 'lobby') return;

        const nextReady = Boolean(msg.ready);
        if (room.guestReady === nextReady) return;

        room.guestReady = nextReady;
        sendRoomStateSync(room);
        broadcastSystemChat(room, nextReady ? `${room.guestName} đã sẵn sàng.` : `${room.guestName} đã hủy sẵn sàng.`);
        return;
      }

      case 'lobby_set_mode': {
        const code = ws._roomCode;
        if (!code) return;
        const room = rooms.get(code);
        if (!room || ws !== room.hostWs || room.phase !== 'lobby') return;

        const nextMode = normalizeMode(msg.mode);
        if (room.mode === nextMode) return;

        room.mode = nextMode;
        room.guestReady = false;
        sendRoomStateSync(room);
        broadcastSystemChat(room, `Chủ phòng đã đổi thể thức sang ${nextMode === '3v3' ? '3VS3' : '1VS1'}.`);
        return;
      }

      case 'kick_guest': {
        const code = ws._roomCode;
        if (!code) return;
        const room = rooms.get(code);
        if (!room || ws !== room.hostWs) return;
        if (!room.guestWs && !room.guestGraceTimer && !room.guestName) return;

        const kickedName = room.guestName || 'Đối thủ';
        const guestWs = room.guestWs;

        clearGraceTimer(room, 'guest');
        if (guestWs) {
          guestWs._roomCode = null;
          guestWs._role = null;
          guestWs._intentionalLeave = true;
          if (guestWs.readyState === WebSocket.OPEN) {
            sendJson(guestWs, {
              type: 'kicked',
              message: 'Bạn đã bị chủ phòng mời ra khỏi phòng.'
            });
          }
        }

        resetGuestSlotInRoom(room);
        sendRoomStateSync(room, room.hostWs);
        broadcastSystemChat(room, `Đã mời ${kickedName} ra khỏi phòng.`);
        console.log(`[Relay] Host kicked guest "${kickedName}" from room ${code}.`);
        return;
      }

      case 'lobby_start_select': {
        const code = ws._roomCode;
        if (!code) return;
        const room = rooms.get(code);
        if (!room || ws !== room.hostWs) return;

        if (room.phase !== 'lobby') {
          return;
        }
        if (!room.guestWs || room.guestWs.readyState !== WebSocket.OPEN || !room.guestReady) {
          sendJson(ws, {
            type: 'error',
            code: 'GUEST_NOT_READY',
            message: 'Cần đối thủ vào phòng và bấm Sẵn Sàng trước khi chọn tướng.'
          });
          return;
        }

        room.phase = 'select';
        resetRoomMapSelect(room);
        const payload = {
          type: 'lobby_start_select',
          mode: room.mode,
          code: room.code
        };
        sendJson(room.hostWs, payload);
        sendJson(room.guestWs, payload);
        sendRoomStateSync(room);
        console.log(`[Relay] Room ${code} entering character select (mode=${room.mode}).`);
        return;
      }

      case 'profile_update': {
        const code = ws._roomCode;
        if (!code) return;
        const room = rooms.get(code);
        if (!room) return;

        const role = ws === room.hostWs ? 'host' : (ws === room.guestWs ? 'guest' : '');
        if (!role) return;

        const fallback = role === 'host' ? room.hostName : room.guestName;
        const updated = normalizeProfile(msg.profile || msg, fallback);
        if (role === 'host') {
          room.hostProfile = updated;
          room.hostName = updated.name;
        } else {
          room.guestProfile = updated;
          room.guestName = updated.name;
        }

        if (room.phase === 'lobby') {
          sendRoomStateSync(room);
        }
        return;
      }

      case 'rejoin_room': {
        const code = String(msg.code || '').trim();
        const role = msg.role === 'host' || msg.role === 'guest' ? msg.role : '';
        const sessionToken = typeof msg.sessionToken === 'string' ? msg.sessionToken.trim() : '';

        const room = rooms.get(code);
        if (!room || !role || !sessionToken) {
          sendJson(ws, { type: 'error', code: 'REJOIN_FAILED', message: 'Không thể nối lại phòng (phòng đã đóng hoặc token không hợp lệ).' });
          return;
        }

        const expectedToken = role === 'host' ? room.hostToken : room.guestToken;
        if (!expectedToken || sessionToken !== expectedToken) {
          sendJson(ws, { type: 'error', code: 'REJOIN_FAILED', message: 'Không thể nối lại phòng (phòng đã đóng hoặc token không hợp lệ).' });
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
          guestName: room.guestName,
          roomState: buildRoomStateSnapshot(room)
        });
        sendRoomStateSync(room);

        const pendingQueue = role === 'host' ? room.pendingForHost : room.pendingForGuest;
        if (pendingQueue && pendingQueue.length > 0) {
          const toFlush = pendingQueue.splice(0, pendingQueue.length);
          flushPendingPacketsPaced(ws, room, code, role, toFlush);
          console.log(`[Relay] Scheduled paced flush of ${toFlush.length} buffered packet(s) to ${role} in room ${code}.`);
        }

        const peerWs = role === 'host' ? room.guestWs : room.hostWs;
        if (peerWs && peerWs.readyState === WebSocket.OPEN) {
          sendJson(peerWs, { type: 'peer_rejoined', role });
        }

        console.log(`[Relay] ${role} rejoined room ${code}.`);
        return;
      }

      case 'map_select_begin': {
        const code = ws._roomCode;
        if (!code) return;
        const room = rooms.get(code);
        if (!room) return;
        if (ws !== room.hostWs) return;

        resetRoomMapSelect(room);
        room.mapSelect.active = true;
        room.mapSelect.deadlineAt = Date.now() + MAP_SELECT_DURATION_MS;
        room.mapSelect.timer = setTimeout(() => {
          if (rooms.get(code) !== room) return;
          if (room.mapSelect && room.mapSelect.active && !room.mapSelect.resolved) {
            resolveRoomMapPlan(room);
          }
        }, MAP_SELECT_DURATION_MS + 250);
        broadcastMapSelectState(room);
        console.log(`[Relay] Room ${code} entered map_select phase (mode=${room.mode}).`);
        return;
      }

      case 'map_pick': {
        const code = ws._roomCode;
        if (!code) return;
        const room = rooms.get(code);
        if (!room) return;
        if (!room.mapSelect) room.mapSelect = createDefaultMapSelectState();
        if (!room.mapSelect.active || room.mapSelect.resolved) return;

        const mapId = clampMapId(msg.mapId, 0);
        if (ws === room.hostWs) {
          if (room.mapSelect.hostConfirmed) return;
          room.mapSelect.hostPick = mapId;
        } else if (ws === room.guestWs) {
          if (room.mapSelect.guestConfirmed) return;
          room.mapSelect.guestPick = mapId;
        } else {
          return;
        }
        broadcastMapSelectState(room);
        return;
      }

      case 'map_confirm': {
        const code = ws._roomCode;
        if (!code) return;
        const room = rooms.get(code);
        if (!room) return;
        if (!room.mapSelect) room.mapSelect = createDefaultMapSelectState();
        if (!room.mapSelect.active || room.mapSelect.resolved) return;

        const mapId = clampMapId(msg.mapId, 0);
        if (ws === room.hostWs) {
          room.mapSelect.hostPick = mapId;
          room.mapSelect.hostConfirmed = true;
        } else if (ws === room.guestWs) {
          room.mapSelect.guestPick = mapId;
          room.mapSelect.guestConfirmed = true;
        } else {
          return;
        }
        broadcastMapSelectState(room);
        if (room.mapSelect.hostConfirmed && room.mapSelect.guestConfirmed) {
          resolveRoomMapPlan(room);
        }
        return;
      }

      case 'map_timeout': {
        const code = ws._roomCode;
        if (!code) return;
        const room = rooms.get(code);
        if (!room || !room.mapSelect) return;
        if (!room.mapSelect.active || room.mapSelect.resolved) return;
        if (ws === room.hostWs && !room.mapSelect.hostConfirmed && msg.mapId !== undefined) {
          room.mapSelect.hostPick = clampMapId(msg.mapId, room.mapSelect.hostPick);
        } else if (ws === room.guestWs && !room.mapSelect.guestConfirmed && msg.mapId !== undefined) {
          room.mapSelect.guestPick = clampMapId(msg.mapId, room.mapSelect.guestPick);
        }
        resolveRoomMapPlan(room);
        return;
      }

      case 'map_event_sync': {
        const code = ws._roomCode;
        if (!code) return;
        const room = rooms.get(code);
        if (!room || ws !== room.hostWs) return;
        const targetWs = room.guestWs;
        try {
          if (targetWs && targetWs.readyState === WebSocket.OPEN) {
            targetWs.send(rawText, (err) => {
              if (err) {
                // Ignore send errors on closing socket
              }
            });
          } else if (!room.guestWs && Boolean(room.guestGraceTimer)) {
            enqueuePendingPacket(room.pendingForGuest, msg, rawText);
          }
        } catch {
          // Ignore synchronous send errors
        }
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

        if (msg.type === 'start_match' || msg.type === 'round_start_3v3') {
          room.phase = 'match';
        } else if (msg.type === 'rematch_decline') {
          room.phase = 'select';
        }

        const isFromHost = ws === room.hostWs;
        const targetWs = isFromHost ? room.guestWs : room.hostWs;
        try {
          if (targetWs && targetWs.readyState === WebSocket.OPEN) {
            targetWs.send(rawText, (err) => {
              if (err) {
                // Ignore send errors on closing socket
              }
            });
          } else if (!EPHEMERAL_PACKET_TYPES.has(msg.type)) {
            const targetInGrace = isFromHost
              ? (!room.guestWs && Boolean(room.guestGraceTimer))
              : (!room.hostWs && Boolean(room.hostGraceTimer));
            if (targetInGrace) {
              const queue = isFromHost ? room.pendingForGuest : room.pendingForHost;
              enqueuePendingPacket(queue, msg, rawText);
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
    clearMapSelectTimer(room);
  });
  rooms.clear();
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`[Aira PvP RelayServer] Listening on 0.0.0.0:${PORT}`);
});
