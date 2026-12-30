const express = require('express');
const http = require('http');
const https = require('https');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const cors = require('cors');
const { Server } = require('socket.io');

// Resolve shared secret & Laravel base URL consistently with Laravel SecurityHelper::socketSecret()
const loadEnvValue = (envPath, key) => {
  try {
    if (!fs.existsSync(envPath)) return '';
    const content = fs.readFileSync(envPath, 'utf8');
    const regex = new RegExp(`^${key}=(.*)$`, 'm');
    const match = content.match(regex);
    if (!match) return '';
    return match[1].trim().replace(/^["']|["']$/g, '');
  } catch {
    return '';
  }
};

const LARAVEL_ENV_PATH = fs.existsSync('/var/www/jodiiclub/.env')
  ? '/var/www/jodiiclub/.env'
  : path.resolve(__dirname, '../.env');

const resolveSocketSecret = () => {
  const explicit =
    process.env.SOCKET_INTERNAL_SECRET ||
    loadEnvValue(LARAVEL_ENV_PATH, 'SOCKET_INTERNAL_SECRET');
  if (explicit) return explicit;

  const appKey = process.env.APP_KEY || loadEnvValue(LARAVEL_ENV_PATH, 'APP_KEY');
  if (appKey) {
    return crypto.createHash('sha256').update(`${appKey}|jodiiclub_socket_v1`).digest('hex');
  }
  return '';
};

const SOCKET_SECRET = resolveSocketSecret();
if (!SOCKET_SECRET) {
  console.error('[FATAL] SOCKET_INTERNAL_SECRET / APP_KEY could not be resolved.');
  process.exit(1);
}

const LARAVEL_API_BASE =
  process.env.LARAVEL_API_BASE ||
  (fs.existsSync('/var/www/jodiiclub')
    ? 'https://jodiiclub.com/api/v1'
    : 'http://127.0.0.1/projects/irshad/jodiiclub/api/v1');

const LARAVEL_END_ROOM_URL =
  process.env.LARAVEL_END_ROOM_URL || `${LARAVEL_API_BASE}/live/end-room`;
const LARAVEL_VERIFY_TOKEN_URL =
  process.env.LARAVEL_VERIFY_TOKEN_URL || `${LARAVEL_API_BASE}/internal/verify-socket-token`;

const ALLOWED_ORIGINS = (process.env.SOCKET_ALLOWED_ORIGINS ||
  'https://jodiiclub.com,https://www.jodiiclub.com,http://localhost,http://127.0.0.1')
  .split(',')
  .map((o) => o.trim())
  .filter(Boolean);

const corsOriginValidator = (origin, callback) => {
  // Mobile apps (React Native) and server-to-server clients do not send an Origin header
  if (!origin) return callback(null, true);
  if (ALLOWED_ORIGINS.includes(origin)) return callback(null, true);
  return callback(new Error('Origin not allowed by CORS policy'), false);
};

const app = express();
app.disable('x-powered-by');
app.use((req, res, next) => {
  res.setHeader('X-Content-Type-Options', 'nosniff');
  res.setHeader('X-Frame-Options', 'SAMEORIGIN');
  res.setHeader('Referrer-Policy', 'strict-origin-when-cross-origin');
  next();
});
app.use(cors({ origin: corsOriginValidator, credentials: true }));
app.use(express.json({ limit: '1mb' }));

const server = http.createServer(app);

const io = new Server(server, {
  cors: {
    origin: corsOriginValidator,
    methods: ['GET', 'POST'],
    credentials: true,
  },
  maxHttpBufferSize: 2 * 1024 * 1024, // 2MB cap to prevent buffer DoS
  pingTimeout: 30000,
  pingInterval: 10000,
});

// ==================== STATE & TOKEN VERIFICATION ====================
const userSockets = new Map();
const socketUsers = new Map();
const activeLiveRooms = new Map();
const roomDisconnectTimeouts = new Map();
const activeCalls = new Map();
const partyRooms = new Map();
const streamHistory = [];

// Short-lived in-memory token verification cache (15s TTL, bounded size)
const tokenCache = new Map();

const timingSafeEqualString = (a, b) => {
  const bufA = Buffer.from(String(a || ''), 'utf8');
  const bufB = Buffer.from(String(b || ''), 'utf8');
  if (bufA.length === 0 || bufA.length !== bufB.length) return false;
  return crypto.timingSafeEqual(bufA, bufB);
};

const requestLaravelJson = (urlStr, payload, headers = {}) =>
  new Promise((resolve, reject) => {
    try {
      const body = JSON.stringify(payload);
      const client = urlStr.startsWith('https://') ? https : http;
      const req = client.request(
        urlStr,
        {
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            'Content-Length': Buffer.byteLength(body),
            'X-Socket-Secret': SOCKET_SECRET,
            ...headers,
          },
          timeout: 5000,
        },
        (res) => {
          let raw = '';
          res.on('data', (chunk) => {
            raw += chunk;
          });
          res.on('end', () => {
            try {
              const parsed = JSON.parse(raw || '{}');
              resolve({ statusCode: res.statusCode || 500, body: parsed });
            } catch {
              resolve({ statusCode: res.statusCode || 500, body: null });
            }
          });
        }
      );
      req.on('timeout', () => {
        req.destroy(new Error('Laravel verification timeout'));
      });
      req.on('error', reject);
      req.write(body);
      req.end();
    } catch (err) {
      reject(err);
    }
  });

const verifySanctumToken = async (rawToken) => {
  const token = String(rawToken || '').replace(/^Bearer\s+/i, '').trim();
  if (!token) return null;

  const cacheKey = crypto.createHash('sha256').update(token).digest('hex');
  const cached = tokenCache.get(cacheKey);
  if (cached && cached.expiresAt > Date.now()) {
    return cached.user;
  }

  try {
    const { statusCode, body } = await requestLaravelJson(LARAVEL_VERIFY_TOKEN_URL, { token });
    if (statusCode === 200 && body?.success && body?.user?.id) {
      if (tokenCache.size >= 1000) {
        tokenCache.clear();
      }
      tokenCache.set(cacheKey, {
        user: body.user,
        expiresAt: Date.now() + 15000,
      });
      return body.user;
    }
  } catch (err) {
    console.warn('[Socket Auth] Token verification error:', err.message);
  }
  return null;
};

const getCandidateUserIds = (id) => {
  if (!id) return [];
  const raw = String(id).trim();
  const set = new Set([raw]);
  if (raw.startsWith('host_')) {
    set.add(raw.replace(/^host_/, ''));
  } else if (raw.startsWith('user_')) {
    set.add(raw.replace(/^user_/, ''));
  } else if (/^\d+$/.test(raw)) {
    set.add(`host_${raw}`);
    set.add(`user_${raw}`);
  }
  const prefixMatch = raw.match(/^(?:conv|temp|user|host)_(\d+)/);
  if (prefixMatch && prefixMatch[1]) {
    set.add(prefixMatch[1]);
    set.add(`host_${prefixMatch[1]}`);
    set.add(`user_${prefixMatch[1]}`);
  }
  return Array.from(set);
};

const isUserMatch = (idA, idB) => {
  if (!idA || !idB) return false;
  const cA = getCandidateUserIds(idA);
  const cB = getCandidateUserIds(idB);
  return cA.some((a) => cB.includes(a));
};

const emitToUser = (targetUserId, event, payload) => {
  const candidateIds = getCandidateUserIds(targetUserId);
  const targetSockets = new Set();
  for (const cid of candidateIds) {
    const sIds = userSockets.get(cid);
    if (sIds && sIds.size > 0) {
      sIds.forEach((sid) => targetSockets.add(sid));
    }
  }
  if (targetSockets.size > 0) {
    targetSockets.forEach((sid) => {
      io.to(sid).emit(event, payload);
    });
    return true;
  }
  return false;
};

// Express auth middleware: accepts X-Socket-Secret OR valid Bearer Sanctum token
const requireInternalOrTokenAuth = async (req, res, next) => {
  const secretHeader = req.headers['x-socket-secret'];
  if (secretHeader && timingSafeEqualString(secretHeader, SOCKET_SECRET)) {
    req.isInternalService = true;
    return next();
  }

  const authHeader = req.headers.authorization || '';
  if (authHeader.startsWith('Bearer ')) {
    const user = await verifySanctumToken(authHeader);
    if (user) {
      req.verifiedUser = user;
      return next();
    }
  }

  return res.status(401).json({ success: false, message: 'Unauthorized' });
};

// ==================== REST API ENDPOINTS ====================

app.get('/health', (req, res) => {
  res.json({
    status: 'ok',
    service: 'Jodii Club Unified WebRTC & Socket Server',
    timestamp: new Date().toISOString(),
  });
});

app.get('/api/live/history/:hostId', requireInternalOrTokenAuth, (req, res) => {
  const hostId = String(req.params.hostId);
  if (!req.isInternalService && !isUserMatch(req.verifiedUser?.id, hostId)) {
    return res.status(403).json({ success: false, message: 'Forbidden' });
  }
  const list = streamHistory.filter((s) => !s.hostId || isUserMatch(s.hostId, hostId));
  return res.json({ success: true, history: list });
});

app.get('/api/live/active/:hostId', requireInternalOrTokenAuth, (req, res) => {
  const hostId = String(req.params.hostId);
  for (const [roomId, room] of activeLiveRooms.entries()) {
    if (isUserMatch(room.hostUserId, hostId)) {
      return res.json({
        success: true,
        activeStream: {
          roomId,
          title: room.info?.title || 'Live Broadcast',
          startedAt: room.info?.startedAt || Date.now(),
          viewersCount: room.viewers ? room.viewers.size : 0,
          duration: room.duration || room.info?.duration || 0,
        },
      });
    }
  }
  return res.json({ success: true, activeStream: null });
});

app.get('/api/live/active-rooms', requireInternalOrTokenAuth, (req, res) => {
  const rooms = [];
  const activeHostIds = [];
  for (const [roomId, room] of activeLiveRooms.entries()) {
    const isHostOnline = Boolean(room.hostSocketId && io.sockets.sockets.has(room.hostSocketId));
    rooms.push({
      roomId,
      hostUserId: String(room.hostUserId),
      isHostOnline,
      viewersCount: room.viewers ? room.viewers.size : 0,
      title: room.info?.title || 'Live Broadcast',
    });
    if (room.hostUserId) activeHostIds.push(String(room.hostUserId));
  }
  return res.json({ success: true, count: rooms.length, rooms, activeHostIds });
});

const handleEndLiveStream = (data) => {
  const roomId = String(data?.roomId || data?.room_id || data?.streamId || '');
  const hostId = data?.hostId || data?.host_id ? String(data.hostId || data.host_id) : null;
  console.log(`[Live Stream] Ending live in room: ${roomId}, host: ${hostId}`);

  if (roomId && roomDisconnectTimeouts.has(roomId)) {
    clearTimeout(roomDisconnectTimeouts.get(roomId));
    roomDisconnectTimeouts.delete(roomId);
  }

  const room = activeLiveRooms.get(roomId);
  const durationSeconds = Number(data?.durationSeconds || data?.duration_seconds || (room ? room.duration : 0)) || 0;
  const coinsEarned = Number(data?.coinsEarned || data?.coins_earned || (room ? room.sessionCoins : 0)) || 0;

  if (room) {
    streamHistory.unshift({
      id: 'sh_' + Date.now(),
      roomId,
      hostId: hostId || room.hostUserId || '',
      title: room.info?.title || 'Live Broadcast',
      durationSeconds,
      coinsEarned,
      peakViewers: Math.max(Number(data?.peakViewers) || 0, room.viewers ? room.viewers.size : 0, 1),
      viewers: room.viewersHistory ? Array.from(room.viewersHistory.values()) : [],
      startedAt: room.info?.startedAt ? new Date(room.info.startedAt).toISOString() : new Date(Date.now() - durationSeconds * 1000).toISOString(),
      endedAt: new Date().toISOString(),
    });
    if (streamHistory.length > 100) streamHistory.pop();
  }

  const endPayload = {
    roomId,
    streamId: roomId,
    hostId,
    reason: data?.reason || data?.end_reason,
    privateCallCallerId: data?.privateCallCallerId ? String(data.privateCallCallerId) : undefined,
  };

  if (roomId) {
    io.to(roomId).emit('stream:ended', endPayload);
    io.to(`stream_${roomId}`).emit('stream:ended', endPayload);
    activeLiveRooms.delete(roomId);
  }

  if (hostId) {
    for (const [rId, r] of activeLiveRooms.entries()) {
      if (isUserMatch(r.hostUserId, hostId)) {
        activeLiveRooms.delete(rId);
      }
    }
  }

  io.emit('stream:ended', endPayload);
  io.emit('stream:ended_global', endPayload);
  io.emit('live_stream_ended', endPayload);

  requestLaravelJson(LARAVEL_END_ROOM_URL, {
    room_id: roomId,
    host_id: hostId,
    duration_seconds: durationSeconds,
    coins_earned: coinsEarned,
    end_reason: data?.end_reason || 'socket_sync',
  }).catch((e) => {
    console.warn('[handleEndLiveStream] Failed to notify Laravel end-room:', e.message);
  });
};

const handleRestEndStream = (req, res) => {
  const roomId = String(req.body?.roomId || req.body?.room_id || req.body?.streamId || '');
  const room = roomId ? activeLiveRooms.get(roomId) : null;
  if (!req.isInternalService) {
    const callerId = String(req.verifiedUser?.id || '');
    const reqHostId = req.body?.hostId || req.body?.host_id;
    if (room && !isUserMatch(room.hostUserId, callerId)) {
      return res.status(403).json({ success: false, message: 'Forbidden: you do not own this room' });
    }
    if (reqHostId && !isUserMatch(reqHostId, callerId)) {
      return res.status(403).json({ success: false, message: 'Forbidden' });
    }
  }
  handleEndLiveStream({
    ...req.body,
    hostId: req.isInternalService ? (req.body?.hostId || req.body?.host_id) : String(req.verifiedUser?.id || ''),
  });
  return res.json({ success: true, message: 'Stream ended successfully' });
};

app.post('/api/live/end', requireInternalOrTokenAuth, handleRestEndStream);
app.post('/api/live-rooms/end', requireInternalOrTokenAuth, handleRestEndStream);
app.post('/api/live/end-room', requireInternalOrTokenAuth, handleRestEndStream);

app.get('/api/host/dashboard/:hostId', requireInternalOrTokenAuth, (req, res) => {
  const hostId = String(req.params.hostId);
  if (!req.isInternalService && !isUserMatch(req.verifiedUser?.id, hostId)) {
    return res.status(403).json({ success: false, message: 'Forbidden' });
  }
  const hostStreams = streamHistory.filter((s) => !s.hostId || isUserMatch(s.hostId, hostId));
  const totalStreamSeconds = hostStreams.reduce((acc, s) => acc + (s.durationSeconds || 0), 0);
  const totalStreamHours = (totalStreamSeconds / 3600).toFixed(1);

  let activeStream = null;
  for (const [roomId, room] of activeLiveRooms.entries()) {
    if (isUserMatch(room.hostUserId, hostId)) {
      activeStream = {
        roomId,
        title: room.info?.title || 'Live Broadcast',
        startedAt: room.info?.startedAt || Date.now(),
        viewersCount: room.viewers ? room.viewers.size : 0,
        duration: room.duration || room.info?.duration || 0,
      };
      break;
    }
  }

  return res.json({
    success: true,
    data: {
      totalStreams: hostStreams.length,
      streamHours: totalStreamHours,
      streamHoursWeek: totalStreamHours,
      activeStream,
      recentStreams: hostStreams.slice(0, 5),
    },
  });
});

// ==================== SOCKET.IO HANDSHAKE AUTH ====================

io.use(async (socket, next) => {
  try {
    const authHeader = socket.handshake.headers?.authorization || '';
    const token =
      socket.handshake.auth?.token ||
      socket.handshake.query?.token ||
      (authHeader.startsWith('Bearer ') ? authHeader.slice(7) : '');

    const user = await verifySanctumToken(token);
    if (!user || !user.id) {
      return next(new Error('Unauthorized: valid authentication token required'));
    }

    socket.verifiedUser = {
      userId: String(user.id),
      role: String(user.role || 'user'),
      name: String(user.name || 'User'),
      avatar: String(user.avatar || ''),
    };
    return next();
  } catch (err) {
    return next(new Error('Unauthorized'));
  }
});

// ==================== SOCKET.IO CONNECTIONS ====================

io.on('connection', (socket) => {
  const verified = socket.verifiedUser;
  console.log(`[Socket Connected] ID: ${socket.id}, Authenticated User: ${verified.userId} (${verified.role})`);

  const registerSocketMapping = (isOnlineFlag) => {
    const candidateIds = getCandidateUserIds(verified.userId);
    socketUsers.set(socket.id, {
      userId: verified.userId,
      role: verified.role,
      name: verified.name,
      avatar: verified.avatar,
    });
    candidateIds.forEach((cid) => {
      if (!userSockets.has(cid)) {
        userSockets.set(cid, new Set());
      }
      userSockets.get(cid).add(socket.id);
    });
    return { candidateIds, isOnline: isOnlineFlag };
  };

  // Pre-bind verified user immediately upon connection
  registerSocketMapping(true);

  const handleUserRegister = (data) => {
    const isOnline = (data?.isOnline !== undefined || data?.is_online !== undefined)
      ? Boolean(data.isOnline ?? data.is_online)
      : true;
    const { candidateIds } = registerSocketMapping(isOnline);

    socket.emit('registered', { success: true, userId: verified.userId, role: verified.role, isOnline });
    const statusPayload = {
      userId: verified.userId,
      hostId: verified.userId,
      candidateIds,
      isOnline,
      is_online: isOnline,
      name: verified.name,
    };
    socket.broadcast.emit('user:online_status', statusPayload);
    socket.broadcast.emit('host_status_change', statusPayload);

    // Deliver queued calls addressed specifically to this authenticated user
    for (const [cId, call] of activeCalls.entries()) {
      if (call.status === 'ringing' && isUserMatch(call.receiverId, verified.userId)) {
        if (Date.now() - call.startedAt < 35000) {
          const incomingPayload = {
            callId: call.callId,
            sessionId: call.sessionId,
            callType: call.callType || 'video',
            caller: call.caller,
          };
          socket.emit('incoming_call', incomingPayload);
          socket.emit('call:incoming', incomingPayload);
        }
      }
    }
  };

  socket.on('register_user', handleUserRegister);
  socket.on('user:register', handleUserRegister);

  socket.on('set_online_status', (data) => {
    if (!data) return;
    const isOnline = Boolean(data.isOnline ?? data.is_online);
    const candidateIds = getCandidateUserIds(verified.userId);
    const statusPayload = {
      userId: verified.userId,
      hostId: verified.userId,
      candidateIds,
      isOnline,
      is_online: isOnline,
      name: verified.name,
      allowVoiceCalls: data.allowVoiceCalls,
      allowVideoCalls: data.allowVideoCalls,
    };
    io.emit('user:online_status', statusPayload);
    io.emit('host_status_change', statusPayload);
  });

  socket.on('host_status_change', (data) => {
    if (!data || verified.role !== 'host') return;
    const candidateIds = getCandidateUserIds(verified.userId);
    const isOnline = (data.isOnline !== undefined || data.is_online !== undefined)
      ? Boolean(data.isOnline ?? data.is_online)
      : undefined;
    io.emit('host_status_change', {
      ...data,
      userId: verified.userId,
      hostId: verified.userId,
      name: verified.name,
      ...(isOnline !== undefined ? { isOnline, is_online: isOnline } : {}),
      candidateIds,
    });
    if (isOnline !== undefined) {
      io.emit('user:online_status', {
        userId: verified.userId,
        hostId: verified.userId,
        candidateIds,
        isOnline,
        is_online: isOnline,
        name: verified.name,
      });
    }
  });

  // ==================== 1-ON-1 CALL SIGNALING ====================

  const isCallParticipant = (call) =>
    !call || isUserMatch(call.callerId, verified.userId) || isUserMatch(call.receiverId, verified.userId);

  const handleCallInitiate = (payload) => {
    if (!payload) return;
    const receiverId = String(payload?.receiver?.id || payload?.receiverId || payload?.targetUserId || '');
    if (!receiverId) return;
    const callId = String(payload.callId || 'call_' + Date.now());

    const callerObj = {
      id: verified.userId,
      name: verified.name,
      avatar: verified.avatar || payload.caller?.avatar,
      role: verified.role,
    };

    activeCalls.set(callId, {
      callId,
      sessionId: payload.sessionId,
      callerId: verified.userId,
      receiverId,
      callType: payload.callType || 'video',
      caller: callerObj,
      status: 'ringing',
      startedAt: Date.now(),
    });

    const incomingData = {
      callId,
      sessionId: payload.sessionId,
      callType: payload.callType || 'video',
      caller: callerObj,
      receiverId,
    };

    emitToUser(receiverId, 'incoming_call', incomingData);
    emitToUser(receiverId, 'call:incoming', incomingData);
  };
  socket.on('call_initiate', handleCallInitiate);
  socket.on('call:initiate', handleCallInitiate);

  const handleCallAccept = (payload) => {
    if (!payload?.callId) return;
    const call = activeCalls.get(payload.callId);
    if (call && !isCallParticipant(call)) return;

    if (call) {
      call.status = 'connected';
      call.acceptedAt = Date.now();
    }

    const targetId = payload.callerId || payload.remoteUserId || payload.targetUserId;
    const recipient = targetId || (call ? call.callerId : null);
    if (recipient) {
      const acceptPayload = { callId: payload.callId, acceptedBy: verified.userId };
      emitToUser(recipient, 'call_accepted', acceptPayload);
      emitToUser(recipient, 'call:accepted', acceptPayload);
    }
  };
  socket.on('call_accept', handleCallAccept);
  socket.on('call:accept', handleCallAccept);

  const handleCallReject = (payload) => {
    if (!payload?.callId) return;
    const call = activeCalls.get(payload.callId);
    if (call && !isCallParticipant(call)) return;

    const endedBy = verified.role === 'host' ? 'host' : 'user';
    if (call) {
      call.status = 'rejected';
      call.endedBy = endedBy;
      call.reason = payload.reason || 'Call rejected';
      call.endedAt = Date.now();
      setTimeout(() => {
        if (activeCalls.get(payload.callId)?.status === 'rejected') {
          activeCalls.delete(payload.callId);
        }
      }, 5000);
    }

    const rejData = {
      callId: payload.callId,
      reason: payload.reason || 'Call rejected',
      endedBy,
    };
    const targetUserId = payload.callerId || payload.targetUserId || payload.remoteUserId || payload.receiverId;
    const recipient = targetUserId || (call ? call.callerId : null);
    if (recipient) {
      emitToUser(recipient, 'call_rejected', rejData);
      emitToUser(recipient, 'call:rejected', rejData);
    }
  };
  socket.on('call_reject', handleCallReject);
  socket.on('call:reject', handleCallReject);

  const handleCallEnd = (payload) => {
    if (!payload) return;
    const callId = payload.callId;
    const targetUserId = payload.remoteUserId || payload.targetUserId || payload.receiverId || payload.callerId;
    const endedBy = verified.role === 'host' ? 'host' : 'user';
    const reason = payload.reason || (endedBy === 'host' ? 'ended_by_host' : 'ended_by_user');

    let call = callId ? activeCalls.get(callId) : null;
    if (!call) {
      for (const c of activeCalls.values()) {
        if (isUserMatch(c.callerId, verified.userId) || isUserMatch(c.receiverId, verified.userId)) {
          if (!targetUserId || isUserMatch(c.callerId, targetUserId) || isUserMatch(c.receiverId, targetUserId)) {
            call = c;
            break;
          }
        }
      }
    }

    if (call && !isCallParticipant(call)) return;

    if (call) {
      call.status = 'ended';
      call.endedBy = endedBy;
      call.reason = reason;
      call.endedAt = Date.now();
      const cid = call.callId;
      setTimeout(() => {
        if (activeCalls.get(cid)?.status === 'ended') {
          activeCalls.delete(cid);
        }
      }, 5000);
    }

    const endPayload = { callId, endedBy, reason };
    const recipient = targetUserId || (call ? (isUserMatch(call.callerId, verified.userId) ? call.receiverId : call.callerId) : null);
    if (recipient) {
      emitToUser(recipient, 'call_ended', endPayload);
      emitToUser(recipient, 'call:ended', endPayload);
    }
  };
  socket.on('call_end', handleCallEnd);
  socket.on('call:end', handleCallEnd);

  socket.on('check_call_status', (data) => {
    const callId = data?.callId;
    const call = activeCalls.get(callId);
    if (call && isCallParticipant(call)) {
      socket.emit('call_status_response', {
        callId,
        status: call.status,
        endedBy: call.endedBy,
        reason: call.reason,
      });
      if (call.status === 'ended' || call.status === 'rejected') {
        socket.emit('call_ended', {
          callId,
          endedBy: call.endedBy || 'remote',
          reason: call.reason || 'Call ended',
        });
      }
    } else {
      socket.emit('call_status_response', {
        callId,
        status: 'unknown',
        reason: 'Call session not active in memory',
      });
    }
  });

  const handleCallGift = (payload) => {
    if (!payload) return;
    const targetUserId = payload.receiverId || payload.targetUserId || payload.remoteUserId || payload.hostId;
    if (targetUserId) {
      const safePayload = {
        ...payload,
        senderId: verified.userId,
        senderName: verified.name,
      };
      emitToUser(targetUserId, 'call_gift', safePayload);
      emitToUser(targetUserId, 'call:gift', safePayload);
    }
  };
  socket.on('call_gift', handleCallGift);
  socket.on('call:gift', handleCallGift);

  // WebRTC 1-on-1 SDP Offer / Answer / ICE
  const handleWebRtcOffer = (payload) => {
    if (!payload) return;
    const targetUserId = payload.targetUserId || payload.toUserId || payload.remoteUserId;
    if (!targetUserId) return;
    emitToUser(targetUserId, 'webrtc_offer', {
      offer: payload.offer,
      fromUserId: verified.userId,
      callId: payload.callId,
    });
  };
  socket.on('webrtc_offer', handleWebRtcOffer);
  socket.on('webrtc:offer', handleWebRtcOffer);

  const handleWebRtcAnswer = (payload) => {
    if (!payload) return;
    const targetUserId = payload.targetUserId || payload.toUserId || payload.remoteUserId;
    if (!targetUserId) return;
    emitToUser(targetUserId, 'webrtc_answer', {
      answer: payload.answer,
      fromUserId: verified.userId,
      callId: payload.callId,
    });
  };
  socket.on('webrtc_answer', handleWebRtcAnswer);
  socket.on('webrtc:answer', handleWebRtcAnswer);

  const handleWebRtcIce = (payload) => {
    if (!payload) return;
    const targetUserId = payload.targetUserId || payload.toUserId || payload.remoteUserId;
    if (!targetUserId) return;
    emitToUser(targetUserId, 'webrtc_ice_candidate', {
      candidate: payload.candidate,
      fromUserId: verified.userId,
      callId: payload.callId,
    });
  };
  socket.on('webrtc_ice_candidate', handleWebRtcIce);
  socket.on('webrtc:ice_candidate', handleWebRtcIce);

  const handleWebRtcSignal = (payload) => {
    if (!payload) return;
    const targetUserId = payload.targetUserId || payload.toUserId;
    if (!targetUserId) return;
    const data = {
      signal: payload.signal || payload.signalData,
      signalData: payload.signal || payload.signalData,
      type: payload.type,
      fromUserId: verified.userId,
    };
    emitToUser(targetUserId, 'webrtc_signal', data);
    emitToUser(targetUserId, 'webrtc:signal', data);
  };
  socket.on('webrtc_signal', handleWebRtcSignal);
  socket.on('webrtc:signal', handleWebRtcSignal);

  // ==================== LIVE STREAMING (1-TO-MANY WEBRTC) ====================

  const isRoomHost = (room) => Boolean(room && (room.hostSocketId === socket.id || isUserMatch(room.hostUserId, verified.userId)));

  socket.on('host:went_live', (data) => {
    if (verified.role !== 'host') return;
    const roomId = String(data?.roomId || 'room_' + Date.now());
    socket.join(roomId);
    socket.join(`stream_${roomId}`);

    if (roomDisconnectTimeouts.has(roomId)) {
      clearTimeout(roomDisconnectTimeouts.get(roomId));
      roomDisconnectTimeouts.delete(roomId);
    }

    const prevRoom = activeLiveRooms.get(roomId);
    const existingViewers = prevRoom ? prevRoom.viewers : new Set();
    existingViewers.delete(socket.id);

    activeLiveRooms.set(roomId, {
      hostSocketId: socket.id,
      hostUserId: verified.userId,
      info: { ...(data || {}), hostId: verified.userId, hostName: data?.hostName || verified.name },
      viewers: existingViewers,
      viewersHistory: prevRoom?.viewersHistory || new Map(),
      duration: data?.duration || 0,
    });

    const liveAlertPayload = {
      ...(data || {}),
      roomId,
      streamId: roomId,
      hostId: verified.userId,
      hostName: data?.hostName || verified.name,
      avatar: data?.avatar || data?.hostAvatar || verified.avatar,
      coverImage: data?.coverImage || data?.avatar || verified.avatar,
      title: data?.title || 'Live Broadcast',
      category: data?.category || 'Live Lounge',
      viewersCount: 1,
      tags: data?.tags || ['#Live', '#Official'],
      startedAt: new Date().toISOString(),
    };
    io.emit('live_stream_started', liveAlertPayload);
    socket.broadcast.emit('host:live_alert', liveAlertPayload);
    io.emit('host:went_live_broadcast', liveAlertPayload);

    existingViewers.forEach((viewerSocketId) => {
      if (viewerSocketId !== socket.id) {
        io.to(socket.id).emit('viewer:joined', {
          viewerSocketId,
          roomId,
          viewerCount: existingViewers.size,
        });
      }
    });
  });

  const handleJoinLive = (data) => {
    if (!data) return;
    const roomId = String(data.roomId || data.streamId || '');
    if (!roomId) return;

    socket.join(roomId);
    socket.join(`stream_${roomId}`);

    let room = activeLiveRooms.get(roomId);
    if (!room) {
      room = {
        hostSocketId: null,
        hostUserId: null,
        info: null,
        viewers: new Set(),
        viewersHistory: new Map(),
      };
      activeLiveRooms.set(roomId, room);
    }

    if (room.hostSocketId === socket.id || (room.hostUserId && isUserMatch(verified.userId, room.hostUserId))) {
      room.hostSocketId = socket.id;
      return;
    }

    const viewerObj = {
      id: verified.userId,
      name: data.user?.name || verified.name,
      avatar: data.user?.avatar || verified.avatar || '',
    };

    room.viewersHistory.set(verified.userId, {
      ...viewerObj,
      joinedAt: new Date().toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' }),
      coinsSpent: 0,
    });
    room.viewers.add(socket.id);

    if (room.hostSocketId) {
      io.to(room.hostSocketId).emit('viewer:joined', {
        viewerSocketId: socket.id,
        user: viewerObj,
        viewerCount: room.viewers.size,
        roomId,
      });
    }

    io.to(roomId).emit('viewer_count_update', {
      roomId,
      viewerCount: room.viewers.size,
      count: room.viewers.size,
    });
    io.to(`stream_${roomId}`).emit('stream:viewers_count', {
      streamId: roomId,
      count: room.viewers.size,
    });
    io.to(roomId).emit('user_joined_live', {
      roomId,
      user: viewerObj,
      count: room.viewers.size,
    });
    if (room.filter) {
      socket.emit('stream:filter_changed', room.filter);
    }
  };
  socket.on('join_live', handleJoinLive);
  socket.on('stream:join', handleJoinLive);

  socket.on('host:update_filter', (data) => {
    const roomId = String(data?.roomId || data?.streamId || '');
    const room = activeLiveRooms.get(roomId);
    if (!room || !isRoomHost(room)) return;
    room.filter = data;
    socket.to(roomId).emit('stream:filter_changed', data);
    socket.to(`stream_${roomId}`).emit('stream:filter_changed', data);
  });

  const handleLeaveLive = (data) => {
    if (!data) return;
    const roomId = String(data.roomId || data.streamId || '');
    if (!roomId) return;
    socket.leave(roomId);
    socket.leave(`stream_${roomId}`);

    const room = activeLiveRooms.get(roomId);
    if (room) {
      room.viewers.delete(socket.id);
      if (room.hostSocketId) {
        io.to(room.hostSocketId).emit('viewer:left', {
          viewerSocketId: socket.id,
          viewerCount: room.viewers.size,
        });
      }
      io.to(roomId).emit('viewer_count_update', {
        roomId,
        viewerCount: room.viewers.size,
      });
      io.to(`stream_${roomId}`).emit('stream:viewers_count', {
        streamId: roomId,
        count: room.viewers.size,
      });
      io.to(roomId).emit('user_left_live', {
        roomId,
        user: { id: verified.userId, name: verified.name },
        count: room.viewers.size,
      });
    }
  };
  socket.on('leave_live', handleLeaveLive);
  socket.on('stream:leave', handleLeaveLive);

  socket.on('live:offer', (payload) => {
    if (!payload?.viewerSocketId) return;
    const room = activeLiveRooms.get(String(payload.roomId || ''));
    if (room && !isRoomHost(room)) return;
    io.to(payload.viewerSocketId).emit('live:offer', {
      offer: payload.offer,
      roomId: payload.roomId,
      hostSocketId: socket.id,
    });
  });

  socket.on('live:answer', (payload) => {
    if (!payload) return;
    const room = activeLiveRooms.get(String(payload.roomId || ''));
    if (room && room.hostSocketId) {
      io.to(room.hostSocketId).emit('live:answer', {
        answer: payload.answer,
        viewerSocketId: socket.id,
        roomId: payload.roomId,
      });
    } else if (payload.hostSocketId) {
      io.to(payload.hostSocketId).emit('live:answer', {
        answer: payload.answer,
        viewerSocketId: socket.id,
        roomId: payload.roomId,
      });
    }
  });

  socket.on('live:ice', (payload) => {
    if (!payload) return;
    const destSocketId = payload.targetSocketId || payload.hostSocketId;
    if (destSocketId) {
      io.to(destSocketId).emit('live:ice', {
        candidate: payload.candidate,
        fromSocketId: socket.id,
        roomId: payload.roomId,
      });
    } else {
      const room = activeLiveRooms.get(String(payload.roomId || ''));
      if (room && room.hostSocketId && socket.id !== room.hostSocketId) {
        io.to(room.hostSocketId).emit('live:ice', {
          candidate: payload.candidate,
          fromSocketId: socket.id,
          roomId: payload.roomId,
        });
      }
    }
  });

  socket.on('stream:video_frame', (payload) => {
    if (!payload?.streamId || !payload?.frame) return;
    const room = activeLiveRooms.get(String(payload.streamId));
    if (room && !isRoomHost(room)) return;
    socket.to(`stream_${payload.streamId}`).emit('stream:video_frame', payload);
  });

  socket.on('stream:request_private_call', (payload) => {
    if (!payload) return;
    const streamId = String(payload.streamId || '');
    const room = activeLiveRooms.get(streamId);
    const hostSocketId = room && room.hostSocketId;

    const callPayload = {
      ...payload,
      callerId: verified.userId,
      callerName: verified.name,
      viewerSocketId: socket.id,
    };

    if (hostSocketId) {
      io.to(hostSocketId).emit('stream:private_call_request_received', callPayload);
    } else if (payload.hostId) {
      emitToUser(String(payload.hostId), 'stream:private_call_request_received', callPayload);
    }
  });

  socket.on('stream:cancel_private_call', (payload) => {
    if (!payload) return;
    const streamId = String(payload.streamId || '');
    const room = activeLiveRooms.get(streamId);
    const hostSocketId = room && room.hostSocketId;
    const cancelPayload = { ...payload, callerId: verified.userId };

    if (hostSocketId) {
      io.to(hostSocketId).emit('stream:private_call_request_cancelled', cancelPayload);
    } else if (payload.hostId) {
      emitToUser(String(payload.hostId), 'stream:private_call_request_cancelled', cancelPayload);
    }
  });

  socket.on('stream:respond_private_call', (payload) => {
    if (!payload) return;
    const room = activeLiveRooms.get(String(payload.streamId || ''));
    if (room && !isRoomHost(room)) return;

    const eventName = payload.action === 'accept' ? 'stream:private_call_accepted' : 'stream:private_call_rejected';
    const sessionData = {
      ...payload,
      hostId: verified.userId,
      callChannelId: payload.callChannelId || `call_${Date.now()}_${Math.random().toString(36).substring(7)}`,
    };

    const viewerSock = payload.viewerSocketId ? io.sockets.sockets.get(payload.viewerSocketId) : null;
    if (viewerSock) {
      viewerSock.emit(eventName, sessionData);
    } else if (payload.callerId) {
      emitToUser(String(payload.callerId), eventName, sessionData);
    }
  });

  const handleHostEndLiveSocket = (data) => {
    if (!data) return;
    const roomId = String(data?.roomId || data?.room_id || data?.streamId || '');
    const room = roomId ? activeLiveRooms.get(roomId) : null;
    if (room && !isRoomHost(room)) return;
    if (!room && verified.role !== 'host') return;
    handleEndLiveStream({ ...data, hostId: verified.userId });
  };
  socket.on('stream:ended', handleHostEndLiveSocket);
  socket.on('stream:end', handleHostEndLiveSocket);
  socket.on('host:ended_live', handleHostEndLiveSocket);

  socket.on('stream:duration_sync', (data) => {
    const roomId = String(data?.roomId || data?.streamId || '');
    const duration = Number(data?.duration) || 0;
    const room = activeLiveRooms.get(roomId);
    if (room && isRoomHost(room)) {
      room.duration = duration;
      if (room.info) room.info.duration = duration;
    }
  });

  // Live Chat, Gifts, and Hearts
  const handleLiveComment = (data) => {
    if (!data) return;
    const roomId = String(data.roomId || data.streamId || '');
    if (!roomId) return;
    const baseComment = data.comment && typeof data.comment === 'object' ? { ...data.comment } : { text: data.text || '' };
    const comment = {
      ...baseComment,
      id: baseComment.id || 'lc_' + Date.now() + '_' + Math.random().toString(36).substring(2, 7),
      userId: verified.userId,
      user: baseComment.user || verified.name,
    };
    const payload = {
      roomId,
      comment,
      timestamp: new Date().toISOString(),
    };
    io.to(roomId).emit('new_live_comment', payload);
    io.to(`stream_${roomId}`).emit('new_live_comment', payload);
    io.to(`stream_${roomId}`).emit('stream:new_comment', comment);
  };
  socket.on('live_comment', handleLiveComment);
  socket.on('stream:comment', handleLiveComment);

  const handleLiveGift = (data) => {
    if (!data) return;
    const roomId = String(data.roomId || data.streamId || '');
    if (!roomId) return;
    const rawGift = data.gift && typeof data.gift === 'object' ? { ...data.gift } : { ...data };
    const gift = {
      ...rawGift,
      id: rawGift.id || 'gift_' + Date.now() + '_' + Math.random().toString(36).substring(2, 7),
      sender: verified.name,
      senderId: verified.userId,
    };

    const room = activeLiveRooms.get(roomId);
    if (room) {
      room.sessionCoins = (room.sessionCoins || 0) + (Number(gift.coins) || 0);
      if (room.viewersHistory) {
        const entry = room.viewersHistory.get(verified.userId);
        if (entry) {
          entry.coinsSpent = (entry.coinsSpent || 0) + (Number(gift.coins) || 0);
        }
      }
    }

    const payload = {
      roomId,
      gift,
      timestamp: new Date().toISOString(),
    };
    io.to(roomId).emit('new_live_gift', payload);
    io.to(`stream_${roomId}`).emit('new_live_gift', payload);
    io.to(`stream_${roomId}`).emit('stream:gift_received', { gift, sender: verified.name, timestamp: Date.now() });
  };
  socket.on('live_gift', handleLiveGift);
  socket.on('stream:gift', handleLiveGift);

  const handleLiveHeart = (data) => {
    if (!data) return;
    const roomId = String(data.roomId || data.streamId || '');
    if (!roomId) return;
    io.to(roomId).emit('live_heart', { ...data, userId: verified.userId, user: verified.name });
    io.to(`stream_${roomId}`).emit('new_live_heart', { roomId, user: verified.name, timestamp: Date.now() });
    io.to(`stream_${roomId}`).emit('stream:heart_burst', { user: verified.name, timestamp: Date.now() });
  };
  socket.on('live_heart', handleLiveHeart);
  socket.on('stream:heart', handleLiveHeart);

  // ==================== 8-MIC PARTY LOUNGE ====================
  const handlePartyJoin = ({ roomId }) => {
    if (roomId) socket.join(`party_${roomId}`);
  };
  socket.on('join_party_room', handlePartyJoin);
  socket.on('party:join', handlePartyJoin);

  const handlePartySeat = ({ roomId, seats, action, seatIndex }) => {
    if (!roomId) return;
    partyRooms.set(roomId, seats);
    const userPayload = { id: verified.userId, name: verified.name, avatar: verified.avatar };
    io.to(`party_${roomId}`).emit('party_seat_updated', { roomId, seats, action, seatIndex, user: userPayload });
    io.to(`party_${roomId}`).emit('party:seats_updated', { seats, action, seatIndex, user: userPayload });
  };
  socket.on('party_seat_action', handlePartySeat);
  socket.on('party:seat_action', handlePartySeat);

  const handlePartySpeaking = ({ roomId, seatIndex, isSpeaking }) => {
    if (!roomId) return;
    io.to(`party_${roomId}`).emit('party_speaking_wave', { roomId, seatIndex, isSpeaking });
    io.to(`party_${roomId}`).emit('party:speaking_state', { seatIndex, isSpeaking });
  };
  socket.on('party_speaking', handlePartySpeaking);
  socket.on('party:mic_speaking', handlePartySpeaking);

  // ==================== CHAT MESSAGES & ROOMS ====================
  socket.on('chat:join', (data) => {
    if (!data) return;
    const convId = String(data.conversationId || data.convId || '');
    if (convId) {
      socket.join(`chat_${convId}`);
      const numMatch = convId.match(/\d+/);
      if (numMatch && numMatch[0]) {
        socket.join(`chat_conv_${numMatch[0]}`);
      }
    }
  });

  socket.on('chat:leave', (data) => {
    if (!data) return;
    const convId = String(data.conversationId || data.convId || '');
    if (convId) {
      socket.leave(`chat_${convId}`);
      const numMatch = convId.match(/\d+/);
      if (numMatch && numMatch[0]) {
        socket.leave(`chat_conv_${numMatch[0]}`);
      }
    }
  });

  const handleChatMessage = (rawMsg) => {
    if (!rawMsg) return;
    const receiverId = String(rawMsg.receiverId || rawMsg.recipientId || rawMsg.toUserId || '');
    const convId = String(rawMsg.conversationId || '');
    const msgId = rawMsg.id || 'msg_' + Date.now() + '_' + Math.random().toString(36).substring(2, 7);

    const msg = {
      ...rawMsg,
      id: msgId,
      clientMsgId: rawMsg.clientMsgId || msgId,
      senderId: verified.userId,
      senderName: rawMsg.senderName || verified.name,
    };

    const deliveredSockets = new Set([socket.id]);
    const sendMsgToSocket = (sid) => {
      if (!deliveredSockets.has(sid)) {
        deliveredSockets.add(sid);
        io.to(sid).emit('new_message', msg);
      }
    };

    if (receiverId) {
      for (const cid of getCandidateUserIds(receiverId)) {
        const sIds = userSockets.get(cid);
        if (sIds) sIds.forEach(sendMsgToSocket);
      }
    }

    if (convId) {
      const match = convId.match(/^(?:conv|temp)_(\d+)_/);
      if (match && match[1]) {
        for (const cid of getCandidateUserIds(match[1])) {
          const sIds = userSockets.get(cid);
          if (sIds) sIds.forEach(sendMsgToSocket);
        }
      }
      const roomClients = io.sockets.adapter.rooms.get(`chat_${convId}`);
      if (roomClients) roomClients.forEach(sendMsgToSocket);
      const numMatch = convId.match(/\d+/);
      if (numMatch && numMatch[0]) {
        const convRoomClients = io.sockets.adapter.rooms.get(`chat_conv_${numMatch[0]}`);
        if (convRoomClients) convRoomClients.forEach(sendMsgToSocket);
      }
    }

    socket.emit('message_sent', { messageId: msg.id, status: 'delivered' });
  };
  socket.on('chat_message', handleChatMessage);
  socket.on('chat:send_message', handleChatMessage);

  socket.on('chat:send_gift', (payload) => {
    if (!payload) return;
    const receiverId = String(payload.receiverId || payload.recipientId || payload.toUserId || '');
    const convId = String(payload.conversationId || '');
    const giftId = payload.id || ('gift_' + Date.now() + '_' + Math.random().toString(36).substring(2, 7));

    const safePayload = {
      ...payload,
      id: giftId,
      clientMsgId: payload.clientMsgId || giftId,
      senderId: verified.userId,
      senderName: verified.name,
    };

    const giftMsg = {
      id: giftId,
      clientMsgId: safePayload.clientMsgId,
      conversationId: payload.conversationId,
      senderId: verified.userId,
      senderName: verified.name,
      text: payload.text || `🎁 Sent ${payload.gift?.name || payload.giftName}`,
      type: 'gift',
      gift: payload.gift,
      giftName: payload.gift?.name || payload.giftName,
      coins: payload.coins || payload.gift?.coins,
      timestamp: 'Just now',
    };

    const deliveredSockets = new Set([socket.id]);
    const sendGiftToSocket = (sid) => {
      if (!deliveredSockets.has(sid)) {
        deliveredSockets.add(sid);
        io.to(sid).emit('chat_gift_received', safePayload);
        io.to(sid).emit('new_message', giftMsg);
      }
    };

    if (receiverId) {
      for (const cid of getCandidateUserIds(receiverId)) {
        const sIds = userSockets.get(cid);
        if (sIds) sIds.forEach(sendGiftToSocket);
      }
    }
    if (convId) {
      const match = convId.match(/^(?:conv|temp)_(\d+)_/);
      if (match && match[1]) {
        for (const cid of getCandidateUserIds(match[1])) {
          const sIds = userSockets.get(cid);
          if (sIds) sIds.forEach(sendGiftToSocket);
        }
      }
      const roomClients = io.sockets.adapter.rooms.get(`chat_${convId}`);
      if (roomClients) roomClients.forEach(sendGiftToSocket);
      const numMatch = convId.match(/\d+/);
      if (numMatch && numMatch[0]) {
        const convRoomClients = io.sockets.adapter.rooms.get(`chat_conv_${numMatch[0]}`);
        if (convRoomClients) convRoomClients.forEach(sendGiftToSocket);
      }
    }
  });

  const handleTyping = (data) => {
    if (!data) return;
    const receiverId = String(data.receiverId || data.recipientId || data.toUserId || '');
    if (!receiverId) return;
    const safeTyping = { ...data, senderId: verified.userId };
    emitToUser(receiverId, 'typing', safeTyping);
    emitToUser(receiverId, 'chat:typing', safeTyping);
  };
  socket.on('typing', handleTyping);
  socket.on('chat:typing', handleTyping);

  // ==================== DISCONNECT HANDLER ====================

  socket.on('disconnect', () => {
    const uInfo = socketUsers.get(socket.id);
    if (uInfo) {
      const candidateIds = getCandidateUserIds(uInfo.userId);
      candidateIds.forEach((cid) => {
        const set = userSockets.get(cid);
        if (set) {
          set.delete(socket.id);
          if (set.size === 0) userSockets.delete(cid);
        }
      });
      socketUsers.delete(socket.id);
      const isStillConnected = userSockets.has(uInfo.userId) && userSockets.get(uInfo.userId).size > 0;
      if (!isStillConnected && uInfo.role !== 'host') {
        const offlinePayload = {
          userId: uInfo.userId,
          hostId: uInfo.userId,
          candidateIds,
          name: uInfo.name,
          isOnline: false,
          is_online: false,
        };
        socket.broadcast.emit('user:online_status', offlinePayload);
        socket.broadcast.emit('host_status_change', offlinePayload);
      }
    }

    for (const [roomId, room] of activeLiveRooms.entries()) {
      if (room.hostSocketId === socket.id) {
        room.hostSocketId = null;
        if (roomDisconnectTimeouts.has(roomId)) {
          clearTimeout(roomDisconnectTimeouts.get(roomId));
        }
        const timer = setTimeout(() => {
          handleEndLiveStream({ roomId, hostId: room.hostUserId, end_reason: 'host_offline' });
        }, 15000);
        roomDisconnectTimeouts.set(roomId, timer);
      } else if (room.viewers.has(socket.id)) {
        room.viewers.delete(socket.id);
        if (room.hostSocketId) {
          io.to(room.hostSocketId).emit('viewer:left', {
            viewerSocketId: socket.id,
            viewerCount: room.viewers.size,
          });
        }
        io.to(roomId).emit('viewer_count_update', {
          roomId,
          viewerCount: room.viewers.size,
          count: room.viewers.size,
        });
        io.to(`stream_${roomId}`).emit('stream:viewers_count', {
          streamId: roomId,
          count: room.viewers.size,
        });
      }
    }
  });
});

const PORT = process.env.PORT || 3001;
const HOST = process.env.HOST || '127.0.0.1';
server.listen(PORT, HOST, () => {
  console.log(`🚀 [Jodii Club Unified Socket & WebRTC Server] listening securely on http://${HOST}:${PORT}`);
});
