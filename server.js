/**
 * TogetherWatch server
 *
 * Watch-party: one user uploads a video into a room, everyone connected
 * watches it perfectly synchronized. The server is the authoritative
 * source of playback state (server clock).
 *
 * Stack: Node.js + Express + socket.io, video served with HTTP Range.
 */
'use strict';

const path = require('path');
const fs = require('fs');
const crypto = require('crypto');
const http = require('http');
const express = require('express');
const multer = require('multer');
const { Server } = require('socket.io');
const { resolveMediaUrl, getYummyaniMeta, createHlsProxyRouter } = require('./media');

const PORT = Number(process.env.PORT) || 3000;
const ROOT = __dirname;
const UPLOADS_DIR = path.join(ROOT, 'uploads');
const PUBLIC_DIR = path.join(ROOT, 'public');

// Grace period before an empty room (and its video files) is deleted. Gives
// the host a chance to reload the page or rejoin by code without losing the
// room. Env override exists so tests can shorten it.
const ROOM_GRACE_MS = Number(process.env.ROOM_GRACE_MS) || 45_000;

// Total video bytes kept across all rooms (in-memory toy server, no DB).
const MAX_TOTAL_VIDEO_BYTES = 10 * 1024 * 1024 * 1024; // 10 GiB

fs.mkdirSync(UPLOADS_DIR, { recursive: true });

/* ------------------------------------------------------------------ */
/* Room model (in-memory)                                             */
/* ------------------------------------------------------------------ */
/**
 * room = {
 *   id: string            8-char code
 *   hostToken: string     secret returned at room creation; used to claim host
 *   host: { id, name } | null
 *   video: { filename, name, size, mime } | null
 *   stream: { kind, title, durationMs, proxyUrl, sourceUrl } | null
 *           remote HLS source (YouTube / ru.yummyani.me) resolved by media.js;
 *           mutually exclusive with `video` — one active medium at a time
 *   state: 'idle' | 'playing' | 'paused'
 *   positionMs: number    last recorded position
 *   serverTs: number      Date.now() when positionMs was recorded
 *   rate: number
 *   updatedAt: number
 *   participants: Map<socketId, { id, name, joinedAt }>
 *   sockets: Map<socketId, Socket>
 *   admins: Set<socketId>   participants with playback-control rights,
 *                           granted/revoked by the host via 'control:admin'
 *   queue: Array<{ filename, name, size, mime }>  videos waiting after the
 *                           current one; 'control:skip' promotes the head
 *   chat: Array<{ id, from, name, text, ts }>    room chat messages (capped)
 *   graceTimer: Timeout | null  pending auto-delete after last participant
 *                              left; cancelled when someone rejoins
 * }
 */
const rooms = new Map();

// Room codes are canonical UPPERCASE (user requirement); lookups are
// case-insensitive, so old lowercase links/codes keep working.
const ROOM_CODE_CHARS = 'ABCDEFGHJKMNPQRSTUVWXYZ23456789';

/** Case-insensitive room lookup: trim + uppercase the given code. */
function findRoom(rawId) {
  if (typeof rawId !== 'string') return undefined;
  return rooms.get(rawId.trim().toUpperCase());
}
const VIDEO_EXT_RE = /\.(mp4|webm|mkv|mov|avi|m4v|ogg|ogv|mpeg|mpg)$/i;

const MIME_BY_EXT = {
  '.mp4': 'video/mp4',
  '.m4v': 'video/mp4',
  '.webm': 'video/webm',
  '.mkv': 'video/x-matroska',
  '.mov': 'video/quicktime',
  '.avi': 'video/x-msvideo',
  '.ogg': 'video/ogg',
  '.ogv': 'video/ogg',
  '.mpeg': 'video/mpeg',
  '.mpg': 'video/mpeg',
};

function mimeFor(filename) {
  return MIME_BY_EXT[path.extname(filename).toLowerCase()] || 'application/octet-stream';
}

function makeRoomId() {
  for (;;) {
    let id = '';
    // 8 chars over a 31-symbol alphabet ≈ 8.5e11 codes: brute-force guessing
    // of a live room code is no longer practical (was 6 chars ≈ 8.9e8).
    const bytes = crypto.randomBytes(8);
    for (let i = 0; i < 8; i++) id += ROOM_CODE_CHARS[bytes[i] % ROOM_CODE_CHARS.length];
    if (!rooms.has(id)) return id;
  }
}

/** Constant-time secret comparison (hostToken); false on length mismatch. */
function tokensEqual(a, b) {
  if (typeof a !== 'string' || typeof b !== 'string') return false;
  if (a.length !== b.length) return false;
  return crypto.timingSafeEqual(Buffer.from(a), Buffer.from(b));
}

/** Sum of video bytes stored across all rooms (current videos + queues). */
function totalStoredBytes() {
  let total = 0;
  for (const room of rooms.values()) {
    if (room.video) total += room.video.size || 0;
    for (const q of room.queue) total += q.size || 0;
  }
  return total;
}

function createRoom() {
  const room = {
    id: makeRoomId(),
    hostToken: crypto.randomBytes(16).toString('hex'),
    host: null,
    video: null,
    stream: null,
    state: 'idle',
    positionMs: 0,
    serverTs: Date.now(),
    rate: 1,
    updatedAt: Date.now(),
    participants: new Map(),
    sockets: new Map(),
    admins: new Set(),
    queue: [],
    chat: [],
    graceTimer: null,
  };
  rooms.set(room.id, room);
  return room;
}

/** Effective playback position right now, computed from the server clock. */
function currentPositionMs(room) {
  if (room.state === 'playing') {
    return Math.max(0, room.positionMs + (Date.now() - room.serverTs) * room.rate);
  }
  return room.positionMs;
}

/** Snapshot sent over sockets ('room:state' / basis of 'room:joined'). */
function roomSnapshot(room) {
  return {
    state: room.state,
    positionMs: currentPositionMs(room),
    rate: room.rate,
    serverTs: Date.now(),
    hasVideo: !!room.video,
    hasStream: !!room.stream,
    video: room.video ? videoMeta(room.video) : null,
    stream: room.stream ? streamMeta(room.stream) : null,
    queue: room.queue.map(videoMeta),
    chat: room.chat.slice(),
    host: room.host ? { id: room.host.id, name: room.host.name } : null,
    admins: [...room.admins],
    participants: [...room.participants.values()].map((p) => ({
      id: p.id,
      name: p.name,
      isHost: !!(room.host && room.host.id === p.id),
    })),
  };
}

/** HTTP API view of the room. */
function roomInfo(room) {
  const info = {
    id: room.id,
    hasVideo: !!room.video,
    state: room.state,
    positionMs: currentPositionMs(room),
    rate: room.rate,
    updatedAt: room.updatedAt,
    host: room.host ? { id: room.host.id, name: room.host.name } : null,
    admins: [...room.admins],
    participants: [...room.participants.values()].map((p) => ({
      id: p.id,
      name: p.name,
      isHost: !!(room.host && room.host.id === p.id),
    })),
  };
  info.queue = room.queue.map(videoMeta);
  info.chat = room.chat.slice();
  if (room.video) {
    info.video = videoMeta(room.video);
  }
  if (room.stream) {
    info.stream = streamMeta(room.stream);
  }
  return info;
}

/** Wire-safe view of a stored video (filename included for cache-busting). */
function videoMeta(v) {
  return { filename: v.filename, name: v.name, size: v.size, mime: v.mime };
}

/** Wire-safe view of a remote stream (proxy URL only; no upstream credentials). */
function streamMeta(s) {
  return {
    kind: s.kind,
    format: s.format || 'hls',
    title: s.title,
    durationMs: s.durationMs || 0,
    proxyUrl: s.proxyUrl,
    sourceUrl: s.sourceUrl,
    // Dual YouTube streams (video-only + audio-only URLs from InnerTube).
    ...(s.format === 'dual'
      ? { videoProxyUrl: s.videoProxyUrl, audioProxyUrl: s.audioProxyUrl }
      : {}),
  };
}

function videoFilePath(room) {
  return room.video ? path.join(UPLOADS_DIR, room.video.filename) : null;
}

/**
 * Remove a room completely: drop the Map entry and unlink its video files
 * from disk. Called after ROOM_GRACE_MS of emptiness (scheduleRoomDestroy) —
 * the delay lets a page reload or a quick rejoin by code reuse the room.
 */
function destroyRoom(room) {
  rooms.delete(room.id);
  if (room.graceTimer) {
    clearTimeout(room.graceTimer);
    room.graceTimer = null;
  }
  if (room.video) {
    const filePath = videoFilePath(room);
    if (filePath) fs.unlink(filePath, () => {});
  }
  for (const q of room.queue) {
    fs.unlink(path.join(UPLOADS_DIR, q.filename), () => {});
  }
}

/** Delay auto-delete of an empty room; a join cancels it (see 'room:join'). */
function scheduleRoomDestroy(room) {
  if (room.graceTimer) clearTimeout(room.graceTimer);
  room.graceTimer = setTimeout(() => {
    room.graceTimer = null;
    // Only destroy if still empty (a rejoin may have refilled it).
    if (room.participants.size === 0) destroyRoom(room);
  }, ROOM_GRACE_MS);
}

/* ------------------------------------------------------------------ */
/* HTTP app                                                           */
/* ------------------------------------------------------------------ */
const app = express();

// Security headers for every response (HTML, API, video).
app.use((req, res, next) => {
  res.setHeader('X-Content-Type-Options', 'nosniff');
  res.setHeader('Referrer-Policy', 'same-origin');
  res.setHeader('X-Frame-Options', 'DENY');
  res.setHeader(
    'Content-Security-Policy',
    "default-src 'self'; script-src 'self'; style-src 'self'; " +
    "img-src 'self' data: blob:; media-src 'self' blob:; " +
    "connect-src 'self' ws: wss:; frame-ancestors 'none'; base-uri 'self'"
  );
  next();
});

app.use(express.json());
// HLS proxy for remote streams (YouTube / ru.yummyani.me): same-origin media
// so the strict CSP (media-src 'self' blob:) stays intact and Russian users
// reach YouTube through this server. Mounted before static so /api/* wins.
app.use('/api/hls', createHlsProxyRouter());
app.use('/', express.static(PUBLIC_DIR, {
  maxAge: '1h',
  etag: true,
  setHeaders: (res, filePath) => {
    // HTML must revalidate so deploys reach clients immediately.
    if (filePath.endsWith('index.html')) res.setHeader('Cache-Control', 'no-cache');
  },
}));

/* ------------------------------------------------------------------ */
/* Rate limiting (in-memory, per IP; single-process toy server)        */
/* ------------------------------------------------------------------ */
const rateBuckets = new Map(); // key → { count, resetAt }
const RATE_CLEANUP_MS = 60_000;

function rateLimited(key, maxPerMinute) {
  const now = Date.now();
  let bucket = rateBuckets.get(key);
  if (!bucket || bucket.resetAt <= now) {
    bucket = { count: 0, resetAt: now + RATE_CLEANUP_MS };
    rateBuckets.set(key, bucket);
  }
  bucket.count += 1;
  return bucket.count > maxPerMinute;
}

function clientIp(req) {
  const fwd = req.headers['x-forwarded-for'];
  return String(Array.isArray(fwd) ? fwd[0] : (fwd || req.socket.remoteAddress || 'unknown')).split(',')[0].trim();
}

/** Express middleware: reject with 429 when the per-IP budget is exhausted. */
function rateLimit(maxPerMinute) {
  return (req, res, next) => {
    if (rateLimited(`http:${clientIp(req)}`, maxPerMinute)) {
      return res.status(429).json({ error: 'Too many requests; slow down.' });
    }
    next();
  };
}

const cleanupTimer = setInterval(() => {
  const now = Date.now();
  for (const [key, bucket] of rateBuckets) {
    if (bucket.resetAt <= now) rateBuckets.delete(key);
  }
}, RATE_CLEANUP_MS);
cleanupTimer.unref(); // never keeps the process alive on its own

const upload = multer({
  storage: multer.diskStorage({
    destination: (req, file, cb) => cb(null, UPLOADS_DIR),
    filename: (req, file, cb) => {
      const roomId = String(req.params.id || '').trim().toUpperCase();
      const ext = path.extname(file.originalname || '').toLowerCase();
      const safeExt = VIDEO_EXT_RE.test(ext) ? ext : '.mp4';
      // Unique name per upload: the room may hold a queue of videos, so old
      // files must not be overwritten. Orphans are removed on room destroy.
      cb(null, `${roomId}-${Date.now()}-${crypto.randomBytes(4).toString('hex')}${safeExt}`);
    },
  }),
  limits: { fileSize: 4 * 1024 * 1024 * 1024 }, // 4 GiB
  fileFilter: (req, file, cb) => {
    if (VIDEO_EXT_RE.test(file.originalname || '') || /^video\//.test(file.mimetype || '')) {
      cb(null, true);
    } else {
      cb(new Error('Only video files are accepted'));
    }
  },
});

// Create a room.
app.post('/api/rooms', rateLimit(10), (req, res) => {
  const room = createRoom();
  res.json({
    roomId: room.id,
    joinUrl: `/?room=${room.id}`,
    hostToken: room.hostToken,
  });
});

// Health/version probe — lets us verify which build is live without Render API access.
app.get('/api/health', (req, res) => {
  res.json({ ok: true, rev: process.env.RENDER_GIT_COMMIT || 'dev', startedAt: Math.round(process.uptime()) });
});

// Room state.
app.get('/api/rooms/:id', (req, res) => {
  const room = findRoom(req.params.id);
  if (!room) return res.status(404).json({ error: 'Room not found' });
  res.json(roomInfo(room));
});

// Episode/dubbing catalogue for a media link (yummyani), so the client can
// offer «Серия» / «Озвучка» selects before enabling a stream.
app.get('/api/media/meta', rateLimit(20), async (req, res) => {
  const url = typeof req.query.url === 'string' ? req.query.url.trim() : '';
  if (!url) return res.status(400).json({ error: 'Нет ссылки' });
  try {
    const meta = await getYummyaniMeta(url);
    if (!meta) return res.status(400).json({ error: 'Не поддерживаемая ссылка' });
    res.json(meta);
  } catch (err) {
    res.status(422).json({ error: err.message || 'Не удалось получить список эпизодов' });
  }
});

// Upload a video (multipart field "file", plus hostToken to claim host).
app.post('/api/rooms/:id/video', rateLimit(10), (req, res) => {
  const room = findRoom(req.params.id);
  if (!room) return res.status(404).json({ error: 'Room not found' });

  // Disk quota guard: reject before multer writes anything to disk.
  const incomingSize = Number(req.headers['content-length']) || 0;
  if (incomingSize && totalStoredBytes() + incomingSize > MAX_TOTAL_VIDEO_BYTES) {
    return res.status(503).json({ error: 'Server storage limit reached; try again later.' });
  }

  upload.single('file')(req, res, (err) => {
    if (err) {
      // Multer signals an oversized file with code LIMIT_FILE_SIZE.
      const status = err.code === 'LIMIT_FILE_SIZE' ? 413
        : /video files/i.test(err.message || '') ? 415
          : 400;
      const message = err.code === 'LIMIT_FILE_SIZE'
        ? 'File too large (max 4 GiB per file).'
        : (err.message || 'Bad request');
      return res.status(status).json({ error: message });
    }
    if (!req.file) return res.status(400).json({ error: 'No file uploaded (field: file)' });

    // The room may have been deleted while the file was in flight (last
    // participant left, grace period elapsed) — drop the orphaned file
    // instead of resurrecting data.
    if (!rooms.has(room.id)) {
      fs.unlink(req.file.path, () => {});
      return res.status(404).json({ error: 'Room not found' });
    }

    const meta = {
      filename: req.file.filename,
      name: req.file.originalname,
      size: req.file.size,
      mime: mimeFor(req.file.filename),
    };
    if (!room.video && !room.stream) {
      // First video becomes the current one; playback state starts fresh.
      // (A room shows either an uploaded video or a remote stream, not both.)
      room.video = meta;
      room.state = 'idle';
      room.positionMs = 0;
      room.serverTs = Date.now();
      room.rate = 1;
    } else {
      // A video is already loaded — join the queue instead of replacing it.
      // Очередь держим в алфавитном порядке имён файлов (требование m00926).
      room.queue.push(meta);
      room.queue.sort((a, b) => String(a.name || a.filename || '').localeCompare(String(b.name || b.filename || ''), 'ru', { sensitivity: 'base' }));
    }
    room.updatedAt = Date.now();

    // Claim host via hostToken if the room has no host yet.
    // Bind to an already-joined participant when identifiable (participantId or
    // name sent along), otherwise mark a pending host that is promoted when the
    // uploader joins via socket with the same hostToken (see 'room:join').
    const hostToken = req.body && req.body.hostToken;
    if (!room.host && tokensEqual(hostToken, room.hostToken)) {
      const body = req.body || {};
      let target = null;
      if (body.participantId && room.participants.has(body.participantId)) {
        target = room.participants.get(body.participantId);
      } else if (typeof body.name === 'string' && body.name.trim()) {
        const want = body.name.trim();
        target = [...room.participants.values()].find((p) => p.name === want) || null;
      }
      if (target) {
        room.host = { id: target.id, name: target.name };
      } else {
        room.host = { id: 'uploader', name: 'Host' };
      }
    }

    const io = req.app.get('io');
    if (room.video === meta) {
      // First video became current: clients load it.
      io.to(room.id).emit('room:event', { type: 'video:ready', video: room.video });
    } else {
      io.to(room.id).emit('room:event', { type: 'queue:added', item: meta });
    }
    io.to(room.id).emit('room:state', roomSnapshot(room));

    res.json({ ok: true, video: meta, queued: room.video !== meta, host: room.host });
  });
});

/* ------------------------------------------------------------------ */
/* Video serving with HTTP Range support                              */
/* ------------------------------------------------------------------ */
app.get('/v/:roomId', (req, res) => {
  const room = findRoom(req.params.roomId);
  if (!room || !room.video) return res.status(404).json({ error: 'No video in this room' });

  const filePath = videoFilePath(room);
  fs.stat(filePath, (err, stat) => {
    if (err || !stat.isFile()) return res.status(404).json({ error: 'Video file missing' });

    const total = stat.size;
    const type = room.video.mime;
    const range = req.headers.range;

    if (!range) {
      res.writeHead(200, {
        'Content-Length': total,
        'Content-Type': type,
        'Accept-Ranges': 'bytes',
        'Cache-Control': 'no-cache',
      });
      fs.createReadStream(filePath).pipe(res);
      return;
    }

    // Parse "bytes=start-end" (start or end may be omitted).
    const m = /^bytes=(\d*)-(\d*)$/.exec(range.trim());
    if (!m || (m[1] === '' && m[2] === '')) {
      res.writeHead(416, { 'Content-Range': `bytes */${total}` });
      res.end();
      return;
    }

    let start, end;
    if (m[1] === '') {
      // Suffix form: last N bytes.
      const suffix = parseInt(m[2], 10);
      start = Math.max(0, total - suffix);
      end = total - 1;
    } else {
      start = parseInt(m[1], 10);
      end = m[2] === '' ? total - 1 : Math.min(parseInt(m[2], 10), total - 1);
    }

    if (start > end || start >= total) {
      res.writeHead(416, { 'Content-Range': `bytes */${total}` });
      res.end();
      return;
    }
    end = Math.min(end, total - 1);

    res.writeHead(206, {
      'Content-Range': `bytes ${start}-${end}/${total}`,
      'Accept-Ranges': 'bytes',
      'Content-Length': end - start + 1,
      'Content-Type': type,
      'Cache-Control': 'no-cache',
    });
    fs.createReadStream(filePath, { start, end }).pipe(res);
  });
});

// API error handler (multer errors that escaped the handler, JSON parse
// errors from express.json(), etc.). Always answers in JSON.
app.use((err, req, res, next) => {
  if (res.headersSent) return next(err);
  const status = err.code === 'LIMIT_FILE_SIZE' ? 413
    : err.status === 400 || err.type === 'entity.parse.failed' ? 400
      : 500;
  const message = err.type === 'entity.parse.failed'
    ? 'Invalid JSON body.'
    : (err.message || 'Internal server error');
  res.status(status).json({ error: message });
});

/* ------------------------------------------------------------------ */
/* Socket.io protocol                                                 */
/* ------------------------------------------------------------------ */
const server = http.createServer(app);
const io = new Server(server, {
  // Same-origin check for browser handshakes. Node clients (tests, scripts)
  // send no Origin header and are accepted; browsers must match our Host.
  allowRequest: (req, callback) => {
    const origin = req.headers.origin;
    if (!origin) return callback(null, true);
    try {
      return callback(null, new URL(origin).host === req.headers.host);
    } catch {
      return callback(null, false);
    }
  },
});
app.set('io', io);

// Socket join rate limit (per IP): a flood of connections is as abusive as a
// flood of HTTP requests. Node test clients share one IP but stay well under.
io.use((socket, next) => {
  const ip = String(
    socket.handshake.headers['x-forwarded-for'] || socket.handshake.address || 'unknown'
  ).split(',')[0].trim();
  if (rateLimited(`socket:${ip}`, 60)) {
    return next(new Error('Too many connections; slow down.'));
  }
  next();
});

/** Participants sorted by join time (deterministic order for host handover). */
function participantsByJoinTime(room) {
  return [...room.participants.values()].sort((a, b) => a.joinedAt - b.joinedAt || (a.id < b.id ? -1 : 1));
}

/** Hand control to the first remaining participant; returns newHost or null. */
function transferToFirstRemaining(room) {
  const first = participantsByJoinTime(room)[0];
  if (!first) {
    room.host = null;
    return null;
  }
  room.host = { id: first.id, name: first.name };
  room.updatedAt = Date.now();
  io.to(room.id).emit('room:event', {
    type: 'control-transfer',
    newHost: { id: room.host.id, name: room.host.name },
  });
  io.to(room.id).emit('room:state', roomSnapshot(room));
  return room.host;
}

io.on('connection', (socket) => {
  let roomId = null;

  // Клиентская ping-метрика RTT (индикатор в шапке комнаты): мгновенный pong
  // с исходным timestamp клиента. Отдельная пара событий — существующая
  // socket.io-логика синхронизации не затронута.
  socket.on('client:ping', (sentAt) => {
    socket.emit('client:pong', sentAt);
  });

  socket.on('disconnect', () => {
    if (!roomId) return;
    const room = rooms.get(roomId);
    if (!room) return;
    const gone = room.participants.get(socket.id);
    room.participants.delete(socket.id);
    room.sockets.delete(socket.id);
    room.admins.delete(socket.id);

    // Last participant gone → schedule deletion after the grace period so a
    // reload/rejoin by code can reuse the room (see scheduleRoomDestroy).
    if (room.participants.size === 0) {
      // Освобождаем слот хоста: room.host указывал на уже мёртвый socket.id, и
      // повторный вход создателя с hostToken не проходил ни promotion в
      // 'room:join' (!room.host), ни claim при загрузке видео. После очистки
      // хост после перезагрузки страницы снова становится хостом.
      room.host = null;
      scheduleRoomDestroy(room);
      return;
    }

    io.to(roomId).emit('room:event', {
      type: 'leave',
      participant: { id: socket.id, name: gone ? gone.name : 'Гость' },
    });

    // Host left: rights pass to the first remaining participant (by join time).
    if (room.host && room.host.id === socket.id) {
      transferToFirstRemaining(room);
    } else {
      io.to(roomId).emit('room:state', roomSnapshot(room));
    }
  });

  socket.on('room:join', (payload, ack) => {
    const id = payload && typeof payload.roomId === 'string' ? payload.roomId.trim().toUpperCase() : '';
    const name = payload && typeof payload.name === 'string' && payload.name.trim()
      ? payload.name.trim().slice(0, 64)
      : 'Guest';
    const room = rooms.get(id);
    if (!room) {
      const msg = { error: 'Room not found' };
      if (typeof ack === 'function') return ack(msg);
      return socket.emit('error:room', msg);
    }

    // Leave any previous room first.
    if (roomId) leaveCurrentRoom(socket);

    roomId = id;
    socket.join(id);
    const participant = { id: socket.id, name, joinedAt: Date.now() };
    room.participants.set(socket.id, participant);
    room.sockets.set(socket.id, socket);

    // A rejoin cancels a pending auto-delete (grace period) — the room and
    // its video are still here.
    if (room.graceTimer) {
      clearTimeout(room.graceTimer);
      room.graceTimer = null;
    }

    // Promote the uploader to host when they join with the room's hostToken
    // (host is pending as {id:'uploader'} until then, or the room has no host).
    const joinToken = payload && typeof payload.hostToken === 'string' ? payload.hostToken : null;
    if (
      tokensEqual(joinToken, room.hostToken) &&
      (!room.host || room.host.id === 'uploader')
    ) {
      room.host = { id: participant.id, name: participant.name };
      io.to(id).emit('room:event', {
        type: 'control-transfer',
        newHost: { id: room.host.id, name: room.host.name },
      });
    }

    const isHost = !!(room.host && room.host.id === socket.id);
    const snap = roomSnapshot(room);
    socket.emit('room:joined', {
      state: snap.state,
      positionMs: snap.positionMs,
      rate: snap.rate,
      serverTs: snap.serverTs,
      hasVideo: snap.hasVideo,
      video: snap.video,
      hasStream: snap.hasStream,
      stream: snap.stream,
      queue: snap.queue,
      chat: snap.chat,
      participantId: socket.id,
      isHost,
      host: snap.host,
      admins: snap.admins,
      participants: snap.participants,
    });
    if (typeof ack === 'function') ack({ ok: true, participantId: socket.id });

    socket.to(id).emit('room:event', {
      type: 'join',
      participant: { id: participant.id, name: participant.name },
    });
    io.to(id).emit('room:state', roomSnapshot(room));
  });

  function leaveCurrentRoom(sock) {
    const prev = rooms.get(roomId);
    if (!prev) return;
    const gone = prev.participants.get(sock.id);
    prev.participants.delete(sock.id);
    prev.sockets.delete(sock.id);
    prev.admins.delete(sock.id);
    if (prev.participants.size === 0) {
      scheduleRoomDestroy(prev);
      roomId = null;
      return;
    }
    io.to(roomId).emit('room:event', {
      type: 'leave',
      participant: { id: sock.id, name: gone ? gone.name : 'Гость' },
    });
    if (prev.host && prev.host.id === sock.id) transferToFirstRemaining(prev);
    else io.to(roomId).emit('room:state', roomSnapshot(prev));
  }

  /** Host-only events (control:transfer, control:admin). */
  function hostGuard(fn) {
    return (payload) => {
      if (!roomId) return;
      const room = rooms.get(roomId);
      if (!room) return;
      if (!room.host || room.host.id !== socket.id) {
        // Silently ignore; optionally inform the sender.
        socket.emit('control:denied', { reason: 'not-host' });
        return;
      }
      fn(room, payload);
    };
  }

  /** Playback controls: accepted from the host OR a granted admin. */
  function controlGuard(fn) {
    return (payload) => {
      if (!roomId) return;
      const room = rooms.get(roomId);
      if (!room) return;
      const isHost = !!(room.host && room.host.id === socket.id);
      if (!isHost && !room.admins.has(socket.id)) {
        socket.emit('control:denied', { reason: 'not-host-or-admin' });
        return;
      }
      fn(room, payload);
    };
  }

  function broadcastControl(room, type, extra) {
    room.updatedAt = Date.now();
    io.to(roomId).emit('room:state', roomSnapshot(room));
    io.to(roomId).emit('room:event', Object.assign({ type }, extra || {}));
  }

  socket.on('control:play', controlGuard((room, payload) => {
    const positionMs = toMs(payload && payload.positionMs, room);
    const rate = toRate(payload && payload.rate, room);
    room.state = 'playing';
    room.positionMs = positionMs;
    room.rate = rate;
    room.serverTs = Date.now();
    broadcastControl(room, 'control:play', { positionMs: room.positionMs, rate, serverTs: room.serverTs });
  }));

  socket.on('control:pause', controlGuard((room, payload) => {
    room.state = 'paused';
    room.positionMs = toMs(payload && payload.positionMs, room);
    room.serverTs = Date.now();
    broadcastControl(room, 'control:pause', { positionMs: room.positionMs, serverTs: room.serverTs });
  }));

  socket.on('control:seek', controlGuard((room, payload) => {
    room.positionMs = toMs(payload && payload.positionMs, room);
    room.serverTs = Date.now();
    broadcastControl(room, 'control:seek', { positionMs: room.positionMs, serverTs: room.serverTs });
  }));

  socket.on('control:rate', controlGuard((room, payload) => {
    room.rate = toRate(payload && payload.rate, room);
    room.serverTs = Date.now();
    broadcastControl(room, 'control:rate', { rate: room.rate, serverTs: room.serverTs });
  }));

  socket.on('control:transfer', hostGuard((room, payload) => {
    const targetId = payload && typeof payload.participantId === 'string' ? payload.participantId : null;
    const target = targetId ? room.participants.get(targetId) : null;
    if (!target) {
      socket.emit('control:denied', { reason: 'unknown-participant' });
      return;
    }
    room.host = { id: target.id, name: target.name };
    room.updatedAt = Date.now();
    io.to(roomId).emit('room:event', {
      type: 'control-transfer',
      newHost: { id: room.host.id, name: room.host.name },
    });
    io.to(roomId).emit('room:state', roomSnapshot(room));
  }));

  // Grant/revoke playback-control rights. Host-only; the host always
  // controls playback, admins are additive. Leaving the room removes the
  // participant from admins (see disconnect/leaveCurrentRoom).
  socket.on('control:admin', hostGuard((room, payload) => {
    const targetId = payload && typeof payload.participantId === 'string' ? payload.participantId : null;
    const grant = !!(payload && payload.grant === true);
    if (!targetId || !room.participants.has(targetId)) {
      socket.emit('control:denied', { reason: 'unknown-participant' });
      return;
    }
    if (grant) room.admins.add(targetId);
    else room.admins.delete(targetId);
    room.updatedAt = Date.now();
    io.to(roomId).emit('room:state', roomSnapshot(room));
  }));

  // Set a remote stream (YouTube / ru.yummyani.me link) as the room's active
  // medium. Host/admin only (same guard as playback controls). Resolution is
  // async: success broadcasts 'stream:ready', failure answers 'stream:error'.
  socket.on('control:stream:set', controlGuard(async (room, payload) => {
    const url = payload && typeof payload.url === 'string' ? payload.url.trim() : '';
    if (!url) {
      socket.emit('stream:error', { message: 'Нет ссылки' });
      return;
    }
    // Explicit episode/dubbing choices from the client's selects (yummyani only).
    const opts = {};
    if (payload && Number(payload.episode) > 0) opts.episode = Number(payload.episode);
    if (payload && typeof payload.dubbingCode === 'string' && payload.dubbingCode.trim()) {
      opts.dubbingCode = payload.dubbingCode.trim();
    }
    let stream;
    try {
      stream = streamMeta(await resolveMediaUrl(url, opts));
    } catch (err) {
      socket.emit('stream:error', { message: err.message || 'Не удалось разобрать ссылку' });
      return;
    }
    room.stream = stream;
    // A room has at most one active medium: replacing an uploaded video.
    if (room.video) fs.unlink(path.join(UPLOADS_DIR, room.video.filename), () => {});
    room.video = null;
    room.state = 'idle';
    room.positionMs = 0;
    room.serverTs = Date.now();
    room.rate = 1;
    room.updatedAt = Date.now();
    io.to(roomId).emit('room:event', { type: 'stream:ready', stream });
    io.to(roomId).emit('room:state', roomSnapshot(room));
  }));

  // Promote the head of the queue to the current video; playback resets.
  // Host/admin only (same guard as playback controls).
  socket.on('control:skip', controlGuard((room) => {
    if (!room.queue.length) {
      socket.emit('control:denied', { reason: 'queue-empty' });
      return;
    }
    const next = room.queue.shift();
    if (room.video) fs.unlink(path.join(UPLOADS_DIR, room.video.filename), () => {});
    room.video = next;
    room.stream = null; // promoting a queued file drops the remote stream
    room.state = 'idle';
    room.positionMs = 0;
    room.serverTs = Date.now();
    room.rate = 1;
    room.updatedAt = Date.now();
    io.to(roomId).emit('room:event', { type: 'video:ready', video: room.video, skipped: true });
    io.to(roomId).emit('room:state', roomSnapshot(room));
  }));

  // Remove a video from the queue by filename. Host/admin only.
  socket.on('control:queue-remove', controlGuard((room, payload) => {
    const filename = payload && typeof payload.filename === 'string' ? payload.filename : '';
    const idx = room.queue.findIndex((q) => q.filename === filename);
    if (idx === -1) {
      socket.emit('control:denied', { reason: 'queue-item-not-found' });
      return;
    }
    const [removed] = room.queue.splice(idx, 1);
    fs.unlink(path.join(UPLOADS_DIR, removed.filename), () => {});
    room.updatedAt = Date.now();
    io.to(roomId).emit('room:event', { type: 'queue:removed', filename });
    io.to(roomId).emit('room:state', roomSnapshot(room));
  }));

  // Room chat: any participant may send; the server is the source of truth.
  socket.on('chat:message', (payload) => {
    if (!roomId) return;
    const room = rooms.get(roomId);
    if (!room) return;
    const p = room.participants.get(socket.id);
    if (!p) return;
    const text = payload && typeof payload.text === 'string' ? payload.text.trim().slice(0, 500) : '';
    if (!text) return;
    // 'from' carries the participant id so clients can mark their own messages
    // without comparing display names (names can collide or change).
    const msg = { id: crypto.randomBytes(6).toString('hex'), from: p.id, name: p.name, text, ts: Date.now() };
    room.chat.push(msg);
    if (room.chat.length > 200) room.chat.splice(0, room.chat.length - 200);
    io.to(roomId).emit('chat:message', msg);
  });

  socket.on('sync:request', () => {
    if (!roomId) return;
    const room = rooms.get(roomId);
    if (!room) return;
    socket.emit('room:state', roomSnapshot(room));
  });
});

function toMs(v, room) {
  const n = Number(v);
  if (!Number.isFinite(n) || n < 0) return currentPositionMs(room);
  return n;
}

function toRate(v, room) {
  const n = Number(v);
  if (!Number.isFinite(n) || n <= 0) return room.rate;
  return n;
}

server.listen(PORT, () => {
  console.log(`TogetherWatch server listening on http://localhost:${PORT}`);
});
