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

const PORT = Number(process.env.PORT) || 3000;
const ROOT = __dirname;
const UPLOADS_DIR = path.join(ROOT, 'uploads');
const PUBLIC_DIR = path.join(ROOT, 'public');

fs.mkdirSync(UPLOADS_DIR, { recursive: true });

/* ------------------------------------------------------------------ */
/* Room model (in-memory)                                             */
/* ------------------------------------------------------------------ */
/**
 * room = {
 *   id: string            ~6-char code
 *   hostToken: string     secret returned at room creation; used to claim host
 *   host: { id, name } | null
 *   video: { filename, name, size, mime } | null
 *   state: 'idle' | 'playing' | 'paused'
 *   positionMs: number    last recorded position
 *   serverTs: number      Date.now() when positionMs was recorded
 *   rate: number
 *   updatedAt: number
 *   participants: Map<socketId, { id, name, joinedAt }>
 *   sockets: Map<socketId, Socket>
 *   admins: Set<socketId>   participants with playback-control rights,
 *                           granted/revoked by the host via 'control:admin'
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
    const bytes = crypto.randomBytes(6);
    for (let i = 0; i < 6; i++) id += ROOM_CODE_CHARS[bytes[i] % ROOM_CODE_CHARS.length];
    if (!rooms.has(id)) return id;
  }
}

function createRoom() {
  const room = {
    id: makeRoomId(),
    hostToken: crypto.randomBytes(16).toString('hex'),
    host: null,
    video: null,
    state: 'idle',
    positionMs: 0,
    serverTs: Date.now(),
    rate: 1,
    updatedAt: Date.now(),
    participants: new Map(),
    sockets: new Map(),
    admins: new Set(),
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
    video: room.video ? { name: room.video.name, size: room.video.size, mime: room.video.mime } : null,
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
  if (room.video) {
    info.video = { name: room.video.name, size: room.video.size, mime: room.video.mime };
  }
  return info;
}

function videoFilePath(room) {
  return room.video ? path.join(UPLOADS_DIR, room.video.filename) : null;
}

/**
 * Remove a room completely once its last participant left: drop the Map
 * entry and unlink its video file from disk. Synchronous removal — Node is
 * single-threaded, so no other request can observe the room between the
 * emptiness check and the deletion; a rejoin by the old code afterwards
 * simply gets 'Room not found'.
 */
function destroyRoom(room) {
  rooms.delete(room.id);
  if (room.video) {
    const filePath = videoFilePath(room);
    if (filePath) fs.unlink(filePath, () => {});
  }
}

/* ------------------------------------------------------------------ */
/* HTTP app                                                           */
/* ------------------------------------------------------------------ */
const app = express();

app.use(express.json());
app.use('/', express.static(PUBLIC_DIR));

const upload = multer({
  storage: multer.diskStorage({
    destination: (req, file, cb) => cb(null, UPLOADS_DIR),
    filename: (req, file, cb) => {
      const roomId = String(req.params.id || '').trim().toUpperCase();
      const ext = path.extname(file.originalname || '').toLowerCase();
      const safeExt = VIDEO_EXT_RE.test(ext) ? ext : '.mp4';
      // Deterministic name: one video file per room, replaced on re-upload.
      cb(null, `${roomId}${safeExt}`);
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
app.post('/api/rooms', (req, res) => {
  const room = createRoom();
  res.json({
    roomId: room.id,
    joinUrl: `/?room=${room.id}`,
    hostToken: room.hostToken,
  });
});

// Room state.
app.get('/api/rooms/:id', (req, res) => {
  const room = findRoom(req.params.id);
  if (!room) return res.status(404).json({ error: 'Room not found' });
  res.json(roomInfo(room));
});

// Upload a video (multipart field "file", plus hostToken to claim host).
app.post('/api/rooms/:id/video', (req, res) => {
  const room = findRoom(req.params.id);
  if (!room) return res.status(404).json({ error: 'Room not found' });

  upload.single('file')(req, res, (err) => {
    if (err) {
      const status = /video files/i.test(err.message) ? 415 : 400;
      return res.status(status).json({ error: err.message });
    }
    if (!req.file) return res.status(400).json({ error: 'No file uploaded (field: file)' });

    // The room may have been deleted while the file was in flight (last
    // participant left) — drop the orphaned file instead of resurrecting data.
    if (!rooms.has(room.id)) {
      fs.unlink(req.file.path, () => {});
      return res.status(404).json({ error: 'Room not found' });
    }

    // Remove a previously uploaded file for this room.
    if (room.video) {
      const old = videoFilePath(room);
      fs.unlink(old, () => {});
    }

    room.video = {
      filename: req.file.filename,
      name: req.file.originalname,
      size: req.file.size,
      mime: mimeFor(req.file.filename),
    };
    // Reset playback state for the new video.
    room.state = 'idle';
    room.positionMs = 0;
    room.serverTs = Date.now();
    room.rate = 1;
    room.updatedAt = Date.now();

    // Claim host via hostToken if the room has no host yet.
    // Bind to an already-joined participant when identifiable (participantId or
    // name sent along), otherwise mark a pending host that is promoted when the
    // uploader joins via socket with the same hostToken (see 'room:join').
    const hostToken = req.body && req.body.hostToken;
    if (!room.host && hostToken && hostToken === room.hostToken) {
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
    io.to(room.id).emit('room:event', { type: 'video:ready', video: room.video });
    io.to(room.id).emit('room:state', roomSnapshot(room));

    res.json({ ok: true, video: room.video, host: room.host });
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

// API error handler (multer errors that escaped the handler, etc.).
app.use((err, req, res, next) => {
  if (res.headersSent) return next(err);
  res.status(400).json({ error: err.message || 'Bad request' });
});

/* ------------------------------------------------------------------ */
/* Socket.io protocol                                                 */
/* ------------------------------------------------------------------ */
const server = http.createServer(app);
const io = new Server(server);
app.set('io', io);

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

  socket.on('disconnect', () => {
    if (!roomId) return;
    const room = rooms.get(roomId);
    if (!room) return;
    room.participants.delete(socket.id);
    room.sockets.delete(socket.id);
    room.admins.delete(socket.id);

    // Last participant gone → delete the room (and its video file) entirely.
    if (room.participants.size === 0) {
      destroyRoom(room);
      return;
    }

    io.to(roomId).emit('room:event', { type: 'leave', participant: { id: socket.id } });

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

    // Promote the uploader to host when they join with the room's hostToken
    // (host is pending as {id:'uploader'} until then, or the room has no host).
    const joinToken = payload && typeof payload.hostToken === 'string' ? payload.hostToken : null;
    if (
      joinToken && joinToken === room.hostToken &&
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
    prev.participants.delete(sock.id);
    prev.sockets.delete(sock.id);
    prev.admins.delete(sock.id);
    if (prev.participants.size === 0) {
      destroyRoom(prev);
      roomId = null;
      return;
    }
    io.to(roomId).emit('room:event', { type: 'leave', participant: { id: sock.id } });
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
