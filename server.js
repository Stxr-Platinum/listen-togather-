'use strict';

const http = require('http');
const crypto = require('crypto');
const { WebSocketServer, WebSocket } = require('ws');

const DEFAULT_PORT = 7860;
const MAX_MESSAGE_BYTES = 64 * 1024;
const DEFAULT_GRACE_PERIOD_MS = 5 * 60 * 1000;
const ROOM_CODE_CHARS = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
const ROOM_CODE_LENGTH = 6;

const VALID_PLAYBACK_ACTIONS = new Set([
  'play',
  'pause',
  'seek',
  'skip_next',
  'skip_prev',
  'change_track',
  'queue_add',
  'queue_remove',
  'queue_clear',
  'sync_queue',
  'set_volume',
]);

function generateId() {
  return crypto.randomUUID();
}

function generateToken() {
  return crypto.randomBytes(24).toString('hex');
}

function generateRoomCode(rooms) {
  for (let attempt = 0; attempt < 20; attempt++) {
    let code = '';
    for (let i = 0; i < ROOM_CODE_LENGTH; i++) {
      code += ROOM_CODE_CHARS[crypto.randomInt(ROOM_CODE_CHARS.length)];
    }
    if (!rooms.has(code)) return code;
  }
  return crypto.randomBytes(4).toString('hex').toUpperCase();
}

function createListenTogetherServer(options = {}) {
  const gracePeriodMs = options.gracePeriodMs ?? DEFAULT_GRACE_PERIOD_MS;

  const rooms = new Map();       // roomCode -> Room
  const sessions = new Map();    // sessionToken -> { roomCode, userId }
  const socketMeta = new WeakMap(); // ws -> { roomCode, userId, pendingRoomCode }

  function sendJson(ws, type, payload = null) {
    if (!ws || ws.readyState !== WebSocket.OPEN) return;
    // Always send text frames; binary frames switch the Android client to Protobuf.
    ws.send(JSON.stringify({ type, payload }), { binary: false });
  }

  function sendError(ws, code, message) {
    sendJson(ws, 'error', { code, message });
  }

  function buildRoomState(room) {
    const users = [];
    for (const user of room.users.values()) {
      users.push({
        user_id: user.userId,
        username: user.username,
        is_host: user.userId === room.hostId,
        is_connected: user.isConnected,
        avatar_index: user.avatarIndex ?? 0,
      });
    }
    return {
      room_code: room.code,
      host_id: room.hostId,
      users,
      current_track: room.currentTrack ?? null,
      is_playing: room.isPlaying,
      position: room.position,
      last_update: room.lastUpdate,
      volume: room.volume,
      queue: room.queue,
    };
  }

  function broadcastToRoom(room, type, payload, excludeUserId = null) {
    for (const user of room.users.values()) {
      if (excludeUserId && user.userId === excludeUserId) continue;
      if (user.isConnected && user.ws) {
        sendJson(user.ws, type, payload);
      }
    }
  }

  function clearUserGraceTimer(user) {
    if (user.graceTimer) {
      clearTimeout(user.graceTimer);
      user.graceTimer = null;
    }
  }

  function clearRoomGraceTimer(room) {
    if (room.emptyTimer) {
      clearTimeout(room.emptyTimer);
      room.emptyTimer = null;
    }
  }

  function deleteRoom(room) {
    clearRoomGraceTimer(room);
    for (const user of room.users.values()) {
      clearUserGraceTimer(user);
      sessions.delete(user.sessionToken);
      if (user.ws) {
        socketMeta.delete(user.ws);
      }
    }
    for (const pending of room.pendingJoins.values()) {
      if (pending.ws) {
        socketMeta.delete(pending.ws);
      }
    }
    rooms.delete(room.code);
  }

  function hasConnectedUsers(room) {
    for (const user of room.users.values()) {
      if (user.isConnected) return true;
    }
    return false;
  }

  function scheduleRoomCleanupIfEmpty(room) {
    if (hasConnectedUsers(room)) return;
    clearRoomGraceTimer(room);
    room.emptyTimer = setTimeout(() => {
      if (!hasConnectedUsers(room)) {
        deleteRoom(room);
      }
    }, gracePeriodMs);
  }

  function removeUserFromRoom(room, user, notifyOthers = true) {
    clearUserGraceTimer(user);
    sessions.delete(user.sessionToken);
    if (user.ws) {
      socketMeta.delete(user.ws);
    }
    room.users.delete(user.userId);

    for (const readySet of room.bufferReady.values()) {
      readySet.delete(user.userId);
    }

    if (notifyOthers) {
      broadcastToRoom(room, 'user_left', {
        user_id: user.userId,
        username: user.username,
      });
    }

    if (room.users.size === 0) {
      deleteRoom(room);
      return;
    }

    if (room.hostId === user.userId) {
      const remaining = Array.from(room.users.values());
      const nextHost = remaining.find((u) => u.isConnected) || remaining[0];
      if (nextHost) {
        room.hostId = nextHost.userId;
        broadcastToRoom(room, 'host_changed', {
          new_host_id: nextHost.userId,
          new_host_name: nextHost.username,
        });
      }
    }

    scheduleRoomCleanupIfEmpty(room);
  }

  function getContext(ws) {
    const meta = socketMeta.get(ws);
    if (!meta || !meta.roomCode) return null;
    const room = rooms.get(meta.roomCode);
    if (!room) return null;
    const user = room.users.get(meta.userId);
    if (!user) return null;
    return { room, user };
  }

  function handleCreateRoom(ws, payload) {
    if (!payload || typeof payload.username !== 'string' || !payload.username.trim()) {
      return sendError(ws, 'invalid_payload', 'username is required');
    }
    const existing = getContext(ws);
    if (existing) {
      removeUserFromRoom(existing.room, existing.user, true);
    }

    const roomCode = generateRoomCode(rooms);
    const userId = generateId();
    const sessionToken = generateToken();
    const avatarIndex = Number.isInteger(payload.avatar_index) ? payload.avatar_index : 0;

    const hostUser = {
      userId,
      username: payload.username.trim(),
      avatarIndex,
      sessionToken,
      isConnected: true,
      ws,
      graceTimer: null,
    };

    const room = {
      code: roomCode,
      hostId: userId,
      users: new Map([[userId, hostUser]]),
      pendingJoins: new Map(),
      suggestions: new Map(),
      bufferReady: new Map(),
      currentTrack: null,
      isPlaying: false,
      position: 0,
      lastUpdate: Date.now(),
      volume: 1,
      queue: [],
      emptyTimer: null,
    };

    rooms.set(roomCode, room);
    sessions.set(sessionToken, { roomCode, userId });
    socketMeta.set(ws, { roomCode, userId });

    sendJson(ws, 'room_created', {
      room_code: roomCode,
      user_id: userId,
      session_token: sessionToken,
    });
  }

  function handleJoinRoom(ws, payload) {
    if (
      !payload ||
      typeof payload.room_code !== 'string' ||
      !payload.room_code.trim() ||
      typeof payload.username !== 'string' ||
      !payload.username.trim()
    ) {
      return sendError(ws, 'invalid_payload', 'room_code and username are required');
    }

    const roomCode = payload.room_code.trim().toUpperCase();
    const room = rooms.get(roomCode);
    if (!room) {
      return sendError(ws, 'room_not_found', `Room ${roomCode} not found`);
    }

    const userId = generateId();
    const avatarIndex = Number.isInteger(payload.avatar_index) ? payload.avatar_index : 0;
    const username = payload.username.trim();

    room.pendingJoins.set(userId, {
      userId,
      username,
      avatarIndex,
      ws,
    });
    socketMeta.set(ws, { pendingRoomCode: roomCode, userId });

    const host = room.users.get(room.hostId);
    if (host && host.isConnected && host.ws) {
      sendJson(host.ws, 'join_request', {
        user_id: userId,
        username,
        avatar_index: avatarIndex,
      });
    } else {
      room.pendingJoins.delete(userId);
      sendError(ws, 'host_unavailable', 'Host is currently disconnected');
    }
  }

  function handleApproveJoin(ws, payload) {
    const ctx = getContext(ws);
    if (!ctx) return sendError(ws, 'not_in_room', 'You are not in a room');
    const { room, user } = ctx;
    if (room.hostId !== user.userId) {
      return sendError(ws, 'not_host', 'Only the host can approve join requests');
    }
    if (!payload || typeof payload.user_id !== 'string' || !payload.user_id) {
      return sendError(ws, 'invalid_payload', 'user_id is required');
    }

    const pending = room.pendingJoins.get(payload.user_id);
    if (!pending) {
      return sendError(ws, 'request_not_found', 'Pending join request not found');
    }
    room.pendingJoins.delete(payload.user_id);

    const sessionToken = generateToken();
    const isConnected = Boolean(pending.ws && pending.ws.readyState === WebSocket.OPEN);
    const guestUser = {
      userId: pending.userId,
      username: pending.username,
      avatarIndex: pending.avatarIndex,
      sessionToken,
      isConnected,
      ws: isConnected ? pending.ws : null,
      graceTimer: null,
    };

    room.users.set(guestUser.userId, guestUser);
    sessions.set(sessionToken, { roomCode: room.code, userId: guestUser.userId });
    clearRoomGraceTimer(room);

    if (isConnected) {
      socketMeta.set(pending.ws, { roomCode: room.code, userId: guestUser.userId });
      sendJson(pending.ws, 'join_approved', {
        room_code: room.code,
        user_id: guestUser.userId,
        session_token: sessionToken,
        state: buildRoomState(room),
      });
    }

    broadcastToRoom(
      room,
      'user_joined',
      {
        user_id: guestUser.userId,
        username: guestUser.username,
        avatar_index: guestUser.avatarIndex,
      },
      guestUser.userId
    );
  }

  function handleRejectJoin(ws, payload) {
    const ctx = getContext(ws);
    if (!ctx) return sendError(ws, 'not_in_room', 'You are not in a room');
    const { room, user } = ctx;
    if (room.hostId !== user.userId) {
      return sendError(ws, 'not_host', 'Only the host can reject join requests');
    }
    if (!payload || typeof payload.user_id !== 'string' || !payload.user_id) {
      return sendError(ws, 'invalid_payload', 'user_id is required');
    }

    const pending = room.pendingJoins.get(payload.user_id);
    if (!pending) {
      return sendError(ws, 'request_not_found', 'Pending join request not found');
    }
    room.pendingJoins.delete(payload.user_id);
    if (pending.ws) {
      socketMeta.delete(pending.ws);
      sendJson(pending.ws, 'join_rejected', {
        reason: typeof payload.reason === 'string' && payload.reason ? payload.reason : 'Join request rejected',
      });
    }
  }

  function handlePlaybackAction(ws, payload) {
    const ctx = getContext(ws);
    if (!ctx) return sendError(ws, 'not_in_room', 'You are not in a room');
    const { room, user } = ctx;
    if (room.hostId !== user.userId) {
      return sendError(ws, 'not_host', 'Only the host can control playback');
    }
    if (!payload || typeof payload.action !== 'string' || !VALID_PLAYBACK_ACTIONS.has(payload.action)) {
      return sendError(ws, 'invalid_payload', 'Valid playback action is required');
    }

    const serverTime = Date.now();
    switch (payload.action) {
      case 'play':
        room.isPlaying = true;
        if (typeof payload.position === 'number') room.position = payload.position;
        room.lastUpdate = serverTime;
        break;
      case 'pause':
        room.isPlaying = false;
        if (typeof payload.position === 'number') room.position = payload.position;
        room.lastUpdate = serverTime;
        break;
      case 'seek':
        if (typeof payload.position === 'number') room.position = payload.position;
        room.lastUpdate = serverTime;
        break;
      case 'change_track':
        if (payload.track_info) room.currentTrack = payload.track_info;
        room.isPlaying = true;
        room.position = 0;
        room.lastUpdate = serverTime;
        if (Array.isArray(payload.queue)) room.queue = payload.queue;
        break;
      case 'queue_add':
        if (payload.track_info) {
          room.queue = payload.insert_next
            ? [payload.track_info, ...room.queue]
            : [...room.queue, payload.track_info];
        }
        break;
      case 'queue_remove':
        if (typeof payload.track_id === 'string') {
          room.queue = room.queue.filter((t) => t.id !== payload.track_id);
        }
        break;
      case 'queue_clear':
        room.queue = [];
        break;
      case 'sync_queue':
        if (Array.isArray(payload.queue)) {
          room.queue = payload.queue;
        }
        break;
      case 'set_volume':
        if (typeof payload.volume === 'number') {
          room.volume = Math.max(0, Math.min(1, payload.volume));
        }
        break;
      default:
        break;
    }

    const syncPayload = {
      ...payload,
      server_time: serverTime,
    };

    broadcastToRoom(room, 'sync_playback', syncPayload, user.userId);
  }

  function handleBufferReady(ws, payload) {
    const ctx = getContext(ws);
    if (!ctx) return sendError(ws, 'not_in_room', 'You are not in a room');
    const { room, user } = ctx;
    if (!payload || typeof payload.track_id !== 'string' || !payload.track_id) {
      return sendError(ws, 'invalid_payload', 'track_id is required');
    }

    const trackId = payload.track_id;
    let readySet = room.bufferReady.get(trackId);
    if (!readySet) {
      readySet = new Set();
      room.bufferReady.set(trackId, readySet);
    }
    readySet.add(user.userId);

    const waitingFor = [];
    for (const member of room.users.values()) {
      if (member.isConnected && !readySet.has(member.userId)) {
        waitingFor.push(member.userId);
      }
    }

    if (waitingFor.length === 0) {
      room.bufferReady.delete(trackId);
      broadcastToRoom(room, 'buffer_complete', { track_id: trackId });
    } else {
      broadcastToRoom(room, 'buffer_wait', {
        track_id: trackId,
        waiting_for: waitingFor,
      });
    }
  }

  function handleRequestSync(ws) {
    const ctx = getContext(ws);
    if (!ctx) return sendError(ws, 'not_in_room', 'You are not in a room');
    const { room } = ctx;
    sendJson(ws, 'sync_state', {
      current_track: room.currentTrack ?? null,
      is_playing: room.isPlaying,
      position: room.position,
      last_update: room.lastUpdate,
      queue: room.queue,
      volume: room.volume,
    });
  }

  function handleChat(ws, payload) {
    const ctx = getContext(ws);
    if (!ctx) return sendError(ws, 'not_in_room', 'You are not in a room');
    const { room, user } = ctx;
    if (!payload || typeof payload.message !== 'string' || !payload.message.trim()) {
      return sendError(ws, 'invalid_payload', 'message is required');
    }

    broadcastToRoom(room, 'chat', {
      user_id: user.userId,
      username: user.username,
      message: payload.message,
      timestamp: Date.now(),
      reply_to: payload.reply_to ?? null,
    });
  }

  function handleKickUser(ws, payload) {
    const ctx = getContext(ws);
    if (!ctx) return sendError(ws, 'not_in_room', 'You are not in a room');
    const { room, user } = ctx;
    if (room.hostId !== user.userId) {
      return sendError(ws, 'not_host', 'Only the host can kick users');
    }
    if (!payload || typeof payload.user_id !== 'string' || !payload.user_id) {
      return sendError(ws, 'invalid_payload', 'user_id is required');
    }
    if (payload.user_id === user.userId) {
      return sendError(ws, 'invalid_payload', 'Host cannot kick themselves');
    }

    const target = room.users.get(payload.user_id);
    if (!target) {
      return sendError(ws, 'user_not_found', 'User not found in room');
    }

    if (target.isConnected && target.ws) {
      sendJson(target.ws, 'kicked', {
        reason: typeof payload.reason === 'string' && payload.reason ? payload.reason : 'Kicked by host',
      });
    }
    removeUserFromRoom(room, target, true);
  }

  function handleTransferHost(ws, payload) {
    const ctx = getContext(ws);
    if (!ctx) return sendError(ws, 'not_in_room', 'You are not in a room');
    const { room, user } = ctx;
    if (room.hostId !== user.userId) {
      return sendError(ws, 'not_host', 'Only the host can transfer host');
    }
    if (!payload || typeof payload.new_host_id !== 'string' || !payload.new_host_id) {
      return sendError(ws, 'invalid_payload', 'new_host_id is required');
    }

    const newHost = room.users.get(payload.new_host_id);
    if (!newHost) {
      return sendError(ws, 'user_not_found', 'Target user not found in room');
    }

    room.hostId = newHost.userId;
    broadcastToRoom(room, 'host_changed', {
      new_host_id: newHost.userId,
      new_host_name: newHost.username,
    });
  }

  function handleLeaveRoom(ws) {
    const ctx = getContext(ws);
    if (!ctx) return sendError(ws, 'not_in_room', 'You are not in a room');
    removeUserFromRoom(ctx.room, ctx.user, true);
  }

  function handleSuggestTrack(ws, payload) {
    const ctx = getContext(ws);
    if (!ctx) return sendError(ws, 'not_in_room', 'You are not in a room');
    const { room, user } = ctx;
    if (!payload || !payload.track_info || typeof payload.track_info.id !== 'string') {
      return sendError(ws, 'invalid_payload', 'track_info is required');
    }

    const suggestionId = generateId();
    room.suggestions.set(suggestionId, {
      suggestionId,
      fromUserId: user.userId,
      fromUsername: user.username,
      trackInfo: payload.track_info,
    });

    const host = room.users.get(room.hostId);
    if (host && host.isConnected && host.ws) {
      sendJson(host.ws, 'suggestion_received', {
        suggestion_id: suggestionId,
        from_user_id: user.userId,
        from_username: user.username,
        track_info: payload.track_info,
      });
    }
  }

  function handleApproveSuggestion(ws, payload) {
    const ctx = getContext(ws);
    if (!ctx) return sendError(ws, 'not_in_room', 'You are not in a room');
    const { room, user } = ctx;
    if (room.hostId !== user.userId) {
      return sendError(ws, 'not_host', 'Only the host can approve suggestions');
    }
    if (!payload || typeof payload.suggestion_id !== 'string' || !payload.suggestion_id) {
      return sendError(ws, 'invalid_payload', 'suggestion_id is required');
    }

    const suggestion = room.suggestions.get(payload.suggestion_id);
    if (!suggestion) {
      return sendError(ws, 'suggestion_not_found', 'Suggestion not found');
    }
    room.suggestions.delete(payload.suggestion_id);

    broadcastToRoom(room, 'suggestion_approved', {
      suggestion_id: suggestion.suggestionId,
      track_info: suggestion.trackInfo,
    });
  }

  function handleRejectSuggestion(ws, payload) {
    const ctx = getContext(ws);
    if (!ctx) return sendError(ws, 'not_in_room', 'You are not in a room');
    const { room, user } = ctx;
    if (room.hostId !== user.userId) {
      return sendError(ws, 'not_host', 'Only the host can reject suggestions');
    }
    if (!payload || typeof payload.suggestion_id !== 'string' || !payload.suggestion_id) {
      return sendError(ws, 'invalid_payload', 'suggestion_id is required');
    }

    const suggestion = room.suggestions.get(payload.suggestion_id);
    if (!suggestion) {
      return sendError(ws, 'suggestion_not_found', 'Suggestion not found');
    }
    room.suggestions.delete(payload.suggestion_id);

    const rejectPayload = {
      suggestion_id: suggestion.suggestionId,
      reason: typeof payload.reason === 'string' ? payload.reason : null,
    };

    const suggester = room.users.get(suggestion.fromUserId);
    if (suggester && suggester.isConnected && suggester.ws) {
      sendJson(suggester.ws, 'suggestion_rejected', rejectPayload);
    }
    sendJson(ws, 'suggestion_rejected', rejectPayload);
  }

  function handleReconnect(ws, payload) {
    if (!payload || typeof payload.session_token !== 'string' || !payload.session_token) {
      return sendError(ws, 'invalid_payload', 'session_token is required');
    }

    const session = sessions.get(payload.session_token);
    if (!session) {
      return sendError(ws, 'session_not_found', 'Session not found or expired');
    }

    const room = rooms.get(session.roomCode);
    if (!room) {
      sessions.delete(payload.session_token);
      return sendError(ws, 'session_not_found', 'Room no longer exists');
    }

    const user = room.users.get(session.userId);
    if (!user) {
      sessions.delete(payload.session_token);
      return sendError(ws, 'session_not_found', 'User session no longer exists');
    }

    clearUserGraceTimer(user);
    clearRoomGraceTimer(room);

    user.ws = ws;
    user.isConnected = true;
    socketMeta.set(ws, { roomCode: room.code, userId: user.userId });

    sendJson(ws, 'reconnected', {
      room_code: room.code,
      user_id: user.userId,
      state: buildRoomState(room),
      is_host: room.hostId === user.userId,
    });

    broadcastToRoom(
      room,
      'user_reconnected',
      {
        user_id: user.userId,
        username: user.username,
      },
      user.userId
    );
  }

  function handleDisconnect(ws) {
    const meta = socketMeta.get(ws);
    if (!meta) return;
    socketMeta.delete(ws);

    if (meta.pendingRoomCode) {
      const pendingRoom = rooms.get(meta.pendingRoomCode);
      if (pendingRoom) {
        pendingRoom.pendingJoins.delete(meta.userId);
      }
      return;
    }

    if (!meta.roomCode) return;
    const room = rooms.get(meta.roomCode);
    if (!room) return;
    const user = room.users.get(meta.userId);
    if (!user || user.ws !== ws) return;

    user.isConnected = false;
    user.ws = null;

    broadcastToRoom(
      room,
      'user_disconnected',
      {
        user_id: user.userId,
        username: user.username,
      },
      user.userId
    );

    clearUserGraceTimer(user);
    user.graceTimer = setTimeout(() => {
      if (!user.isConnected && rooms.get(room.code) === room && room.users.has(user.userId)) {
        removeUserFromRoom(room, user, true);
      }
    }, gracePeriodMs);

    scheduleRoomCleanupIfEmpty(room);
  }

  function handleIncomingMessage(ws, data, isBinary) {
    if (isBinary) {
      return sendError(ws, 'invalid_format', 'Binary frames are not supported; send JSON text frames');
    }

    const raw = typeof data === 'string' ? data : data.toString('utf8');
    if (Buffer.byteLength(raw, 'utf8') > MAX_MESSAGE_BYTES) {
      return sendError(ws, 'message_too_large', 'Message exceeds maximum allowed size');
    }

    let parsed;
    try {
      parsed = JSON.parse(raw);
    } catch {
      return sendError(ws, 'invalid_json', 'Malformed JSON message');
    }

    if (!parsed || typeof parsed !== 'object' || typeof parsed.type !== 'string' || !parsed.type) {
      return sendError(ws, 'invalid_message', 'Missing or invalid message type');
    }

    const { type, payload } = parsed;

    switch (type) {
      case 'create_room':
        return handleCreateRoom(ws, payload);
      case 'join_room':
        return handleJoinRoom(ws, payload);
      case 'approve_join':
        return handleApproveJoin(ws, payload);
      case 'reject_join':
        return handleRejectJoin(ws, payload);
      case 'playback_action':
        return handlePlaybackAction(ws, payload);
      case 'buffer_ready':
        return handleBufferReady(ws, payload);
      case 'request_sync':
        return handleRequestSync(ws);
      case 'ping':
        return sendJson(ws, 'pong', null);
      case 'chat':
        return handleChat(ws, payload);
      case 'kick_user':
        return handleKickUser(ws, payload);
      case 'transfer_host':
        return handleTransferHost(ws, payload);
      case 'leave_room':
        return handleLeaveRoom(ws);
      case 'suggest_track':
        return handleSuggestTrack(ws, payload);
      case 'approve_suggestion':
        return handleApproveSuggestion(ws, payload);
      case 'reject_suggestion':
        return handleRejectSuggestion(ws, payload);
      case 'reconnect':
        return handleReconnect(ws, payload);
      default:
        return sendError(ws, 'unknown_type', `Unknown message type: ${type}`);
    }
  }

  const httpServer = http.createServer((req, res) => {
    if (req.method === 'GET' && req.url === '/healthz') {
      res.writeHead(200, { 'Content-Type': 'text/plain' });
      res.end('ok');
      return;
    }
    res.writeHead(404, { 'Content-Type': 'text/plain' });
    res.end('Not found');
  });

  const wss = new WebSocketServer({
    server: httpServer,
    path: '/',
    maxPayload: MAX_MESSAGE_BYTES,
  });

  wss.on('connection', (ws) => {
    ws.on('message', (data, isBinary) => {
      try {
        handleIncomingMessage(ws, data, isBinary);
      } catch (err) {
        sendError(ws, 'internal_error', 'Failed to process message');
      }
    });

    ws.on('close', () => {
      handleDisconnect(ws);
    });

    ws.on('error', () => {
      handleDisconnect(ws);
    });
  });

  function close() {
    for (const room of rooms.values()) {
      clearRoomGraceTimer(room);
      for (const user of room.users.values()) {
        clearUserGraceTimer(user);
      }
    }
    return new Promise((resolve) => {
      wss.close(() => {
        httpServer.close(() => resolve());
      });
    });
  }

  return { httpServer, wss, close };
}

if (require.main === module) {
  const port = Number(process.env.PORT) || DEFAULT_PORT;
  const { httpServer } = createListenTogetherServer();
  httpServer.listen(port, () => {
    console.log(`Listen Together server listening on port ${port}`);
  });
}

module.exports = { createListenTogetherServer };
