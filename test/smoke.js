/**
 * TogetherWatch smoke test.
 * Starts the server on a test port, then verifies:
 *   1. room creation / state API
 *   2. video upload with hostToken
 *   3. HTTP Range serving (206 Partial Content)
 *   4. socket.io protocol: join, host model, control events, transfer,
 *      host-leave handover, late-join position math
 *   5. auto-deletion with grace period: room survives briefly after the last
 *      participant leaves (rejoin by code reuses it), then room + video file
 *      are removed and rejoin → 'Room not found'
 */
'use strict';

const { spawn } = require('child_process');
const path = require('path');
const fs = require('fs');
const assert = require('assert');
const { io: ioc } = require('socket.io-client');

const PORT = 3400 + Math.floor(Math.random() * 500);
const BASE = `http://127.0.0.1:${PORT}`;
// Short grace period so the auto-delete assertions stay fast in tests.
const GRACE_MS = 400;

let passed = 0;
function ok(name) {
  passed++;
  console.log(`  ✓ ${name}`);
}

function fail(name, err) {
  console.error(`  ✗ ${name}`);
  console.error(err);
  process.exitCode = 1;
  throw err;
}

async function step(name, fn) {
  try {
    await fn();
    ok(name);
  } catch (e) {
    fail(name, e);
  }
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

function connect() {
  const socket = ioc(BASE, { transports: ['websocket'], forceNew: true });
  return new Promise((resolve, reject) => {
    const t = setTimeout(() => reject(new Error('socket connect timeout')), 5000);
    socket.on('connect', () => {
      clearTimeout(t);
      resolve(socket);
    });
    socket.on('connect_error', reject);
  });
}

function once(socket, event, timeoutMs = 5000) {
  return new Promise((resolve, reject) => {
    const t = setTimeout(() => reject(new Error(`timeout waiting for '${event}'`)), timeoutMs);
    socket.once(event, (data) => {
      clearTimeout(t);
      resolve(data);
    });
  });
}

async function main() {
  const child = spawn(process.execPath, [path.join(__dirname, '..', 'server.js')], {
    env: { ...process.env, PORT: String(PORT), ROOM_GRACE_MS: String(GRACE_MS) },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  child.stderr.on('data', (d) => process.stderr.write(`[server] ${d}`));

  // Wait for the server to accept connections.
  for (let i = 0; i < 50; i++) {
    try {
      const r = await fetch(`${BASE}/api/rooms/nonexistent`);
      if (r.status === 404) break;
    } catch {}
    await sleep(200);
  }

  try {
    /* ---------------- HTTP: rooms + upload + range ---------------- */
    let roomId, hostToken;
    await step('POST /api/rooms creates a room', async () => {
      const res = await fetch(`${BASE}/api/rooms`, { method: 'POST' });
      assert.strictEqual(res.status, 200);
      const body = await res.json();
      assert.ok(/^[A-Z2-9]{8}$/.test(body.roomId), `roomId format (uppercase, 8 chars): ${body.roomId}`);
      assert.ok(body.hostToken && body.hostToken.length >= 16, 'hostToken present');
      assert.ok(body.joinUrl.includes(body.roomId), 'joinUrl contains roomId');
      roomId = body.roomId;
      hostToken = body.hostToken;
    });

    await step('GET /api/rooms/:id — empty room', async () => {
      const res = await fetch(`${BASE}/api/rooms/${roomId}`);
      const body = await res.json();
      assert.strictEqual(body.id, roomId);
      assert.strictEqual(body.hasVideo, false);
      assert.strictEqual(body.state, 'idle');
      assert.strictEqual(body.video, undefined);
      assert.strictEqual(body.host, null);
      assert.deepStrictEqual(body.participants, []);
    });

    await step('GET /api/rooms/:id — case-insensitive (lowercase finds the room)', async () => {
      const res = await fetch(`${BASE}/api/rooms/${roomId.toLowerCase()}`);
      assert.strictEqual(res.status, 200);
      const body = await res.json();
      assert.strictEqual(body.id, roomId);
    });

    await step('GET /api/rooms/:id — unknown room → 404', async () => {
      const res = await fetch(`${BASE}/api/rooms/zzzzzzzz`);
      assert.strictEqual(res.status, 404);
    });

    // Deterministic fake video content (1 MiB).
    const videoBuf = Buffer.alloc(1024 * 1024);
    for (let i = 0; i < videoBuf.length; i++) videoBuf[i] = i % 251;

    await step('POST /api/rooms/:id/video uploads with hostToken', async () => {
      const fd = new FormData();
      fd.append('file', new Blob([videoBuf], { type: 'video/mp4' }), 'clip.mp4');
      fd.append('hostToken', hostToken);
      const res = await fetch(`${BASE}/api/rooms/${roomId}/video`, { method: 'POST', body: fd });
      assert.strictEqual(res.status, 200);
      const body = await res.json();
      assert.ok(body.ok);
      assert.strictEqual(body.video.name, 'clip.mp4');
      assert.strictEqual(body.video.size, videoBuf.length);
      assert.strictEqual(body.video.mime, 'video/mp4');
      assert.ok(body.host, 'uploader became host');
    });

    await step('GET /v/:roomId — Range request → 206 Partial Content', async () => {
      const res = await fetch(`${BASE}/v/${roomId}`, { headers: { Range: 'bytes=0-1023' } });
      assert.strictEqual(res.status, 206);
      assert.strictEqual(res.headers.get('content-range'), `bytes 0-1023/${videoBuf.length}`);
      assert.strictEqual(res.headers.get('content-type'), 'video/mp4');
      assert.strictEqual(res.headers.get('accept-ranges'), 'bytes');
      const buf = Buffer.from(await res.arrayBuffer());
      assert.strictEqual(buf.length, 1024);
      assert.deepStrictEqual(buf, videoBuf.subarray(0, 1024));
    });

    await step('GET /v/:roomId — mid-file range', async () => {
      const res = await fetch(`${BASE}/v/${roomId}`, { headers: { Range: 'bytes=500000-500999' } });
      assert.strictEqual(res.status, 206);
      const buf = Buffer.from(await res.arrayBuffer());
      assert.deepStrictEqual(buf, videoBuf.subarray(500000, 501000));
    });

    await step('GET /v/:roomId — full response → 200 + Accept-Ranges', async () => {
      const res = await fetch(`${BASE}/v/${roomId}`);
      assert.strictEqual(res.status, 200);
      assert.strictEqual(res.headers.get('accept-ranges'), 'bytes');
      assert.strictEqual(Number(res.headers.get('content-length')), videoBuf.length);
    });

    await step('GET / — static client page', async () => {
      const res = await fetch(BASE + '/');
      assert.strictEqual(res.status, 200);
      assert.ok((await res.text()).toLowerCase().includes('<!doctype html'));
    });

    /* ---------------- Socket protocol ---------------- */
    // Комната без видео: снапшоты содержат hasVideo:false / video:null.
    await step('empty room: room:joined/room:state carry hasVideo:false, video:null', async () => {
      const created = await (await fetch(`${BASE}/api/rooms`, { method: 'POST' })).json();
      const s = await connect();
      const joinedP = once(s, 'room:joined');
      s.emit('room:join', { roomId: created.roomId, name: 'Гость' });
      const joined = await joinedP;
      assert.strictEqual(joined.hasVideo, false);
      assert.strictEqual(joined.video, null);
      const st = await roomState(s);
      assert.strictEqual(st.hasVideo, false);
      assert.strictEqual(st.video, null);
      s.disconnect();
    });

    await step('room:join by lowercase code finds the room', async () => {
      const created = await (await fetch(`${BASE}/api/rooms`, { method: 'POST' })).json();
      assert.ok(created.roomId === created.roomId.toUpperCase(), 'generated code is uppercase');
      const s = await connect();
      const joinedP = once(s, 'room:joined');
      s.emit('room:join', { roomId: created.roomId.toLowerCase(), name: 'Нижний регистр' });
      const joined = await joinedP;
      assert.strictEqual(joined.isHost, false);
      s.disconnect();
    });

    // Host uploads via HTTP first (host is pending 'uploader'), then joins
    // via socket with hostToken and gets promoted to host.
    const host = await connect();
    let hostJoined, hostId;
    await step('room:join (with hostToken) → room:joined {isHost:true}', async () => {
      const p = once(host, 'room:joined');
      host.emit('room:join', { roomId, name: 'Алиса', hostToken });
      hostJoined = await p;
      hostId = hostJoined.participantId;
      assert.strictEqual(hostJoined.participantId, host.id);
      assert.strictEqual(hostJoined.isHost, true, 'uploader promoted to host');
      assert.strictEqual(hostJoined.state, 'idle');
      assert.ok(typeof hostJoined.serverTs === 'number');
      // Снапшот содержит hasVideo/video (панель загрузки/плеер на клиенте).
      assert.strictEqual(hostJoined.hasVideo, true);
      assert.strictEqual(hostJoined.video.name, 'clip.mp4');
      assert.strictEqual(hostJoined.video.size, videoBuf.length);
      assert.strictEqual(hostJoined.video.mime, 'video/mp4');
    });

    const watcher = await connect();
    let watcherJoined, watcherId;
    await step('room:join → room:joined + others get room:event join', async () => {
      const eventP = once(host, 'room:event');
      const joinedP = once(watcher, 'room:joined');
      watcher.emit('room:join', { roomId, name: 'Боб' });
      watcherJoined = await joinedP;
      watcherId = watcherJoined.participantId;
      assert.strictEqual(watcherJoined.isHost, false);
      const ev = await eventP;
      assert.strictEqual(ev.type, 'join');
      assert.strictEqual(ev.participant.name, 'Боб');
    });

    await step('non-host control is denied', async () => {
      const deniedP = once(watcher, 'control:denied');
      watcher.emit('control:play', { positionMs: 1000, rate: 1 });
      const denied = await deniedP;
      assert.strictEqual(denied.reason, 'not-host-or-admin');
      const st = await roomState(host);
      assert.strictEqual(st.state, 'idle', 'state unchanged after denied control');
    });

    await step('host control:play → room:state playing, position drifts with rate', async () => {
      host.emit('control:play', { positionMs: 5000, rate: 1 });
      const st = await roomState(host);
      assert.strictEqual(st.state, 'playing');
      assert.ok(Math.abs(st.positionMs - 5000) < 300, `positionMs ~5000, got ${st.positionMs}`);
      assert.strictEqual(st.rate, 1);
      assert.ok(st.host && st.host.id === hostId);
    });

    await step('late joiner gets projected position', async () => {
      await sleep(400);
      const late = await connect();
      const joinedP = once(late, 'room:joined');
      late.emit('room:join', { roomId, name: 'Вера' });
      const j = await joinedP;
      const expected = 5000 + 400; // played ~400ms at rate 1 since control:play
      assert.ok(Math.abs(j.positionMs - expected) < 500, `expected ~${expected}, got ${j.positionMs}`);
      late.disconnect();
    });

    await step('host control:pause freezes position', async () => {
      host.emit('control:pause', { positionMs: 6000 });
      const st = await roomState(host);
      assert.strictEqual(st.state, 'paused');
      assert.ok(Math.abs(st.positionMs - 6000) < 50, `positionMs ~6000, got ${st.positionMs}`);
      await sleep(300);
      const st2 = await roomState(host);
      assert.ok(Math.abs(st2.positionMs - st.positionMs) < 5, 'position does not drift while paused');
    });

    await step('control:seek + control:rate from host', async () => {
      host.emit('control:seek', { positionMs: 12000 });
      let st = await roomState(host);
      assert.ok(Math.abs(st.positionMs - 12000) < 50);
      host.emit('control:rate', { rate: 2 });
      st = await roomState(host);
      assert.strictEqual(st.rate, 2);
    });

    // --- Multi-admin model (t9): host grants playback-control rights. ---

    await step('control:admin from non-host is denied (not-host)', async () => {
      const deniedP = once(watcher, 'control:denied');
      watcher.emit('control:admin', { participantId: watcherId, grant: true });
      const denied = await deniedP;
      assert.strictEqual(denied.reason, 'not-host');
    });

    await step('host grants admin to watcher → admins in snapshot', async () => {
      host.emit('control:admin', { participantId: watcherId, grant: true });
      const st = await roomState(host);
      assert.ok(Array.isArray(st.admins), 'snapshot carries admins array');
      assert.ok(st.admins.includes(watcherId), `admins includes watcher, got ${JSON.stringify(st.admins)}`);
    });

    await step('admin control:play/pause accepted → state changes', async () => {
      // State is 'paused' (host paused earlier); admin playback flips it.
      watcher.emit('control:play', { positionMs: 12500, rate: 2 });
      let st = await roomState(host);
      assert.strictEqual(st.state, 'playing', 'admin control:play accepted');
      assert.ok(Math.abs(st.positionMs - 12500) < 300, `positionMs ~12500, got ${st.positionMs}`);
      watcher.emit('control:pause', { positionMs: 12600 });
      st = await roomState(host);
      assert.strictEqual(st.state, 'paused', 'admin control:pause accepted');
      assert.ok(Math.abs(st.positionMs - 12600) < 50, `positionMs ~12600, got ${st.positionMs}`);
    });

    const mallory = await connect();
    let malloryId;
    await step('non-admin non-host control denied (not-host-or-admin)', async () => {
      const joinedP = once(mallory, 'room:joined');
      mallory.emit('room:join', { roomId, name: 'Маллори' });
      malloryId = (await joinedP).participantId;
      const deniedP = once(mallory, 'control:denied');
      mallory.emit('control:seek', { positionMs: 13000 });
      const denied = await deniedP;
      assert.strictEqual(denied.reason, 'not-host-or-admin');
      const st = await roomState(host);
      assert.strictEqual(st.state, 'paused');
      assert.ok(Math.abs(st.positionMs - 12600) < 50, 'position unchanged after denied seek');
    });

    await step('host revokes admin → control denied again', async () => {
      host.emit('control:admin', { participantId: watcherId, grant: false });
      const st = await roomState(host);
      assert.ok(!st.admins.includes(watcherId), `admins no longer includes watcher, got ${JSON.stringify(st.admins)}`);
      const deniedP = once(watcher, 'control:denied');
      watcher.emit('control:play', { positionMs: 14000, rate: 2 });
      assert.strictEqual((await deniedP).reason, 'not-host-or-admin');
    });

    await step('admin disconnect → removed from admins', async () => {
      host.emit('control:admin', { participantId: malloryId, grant: true });
      let st = await roomState(host);
      assert.ok(st.admins.includes(malloryId), 'mallory granted admin');
      mallory.disconnect();
      await sleep(300);
      st = await roomState(host);
      assert.ok(!st.admins.includes(malloryId), `mallory purged from admins on disconnect, got ${JSON.stringify(st.admins)}`);
    });

    await step('control:transfer moves host rights', async () => {
      // Granted rights survive a transfer.
      host.emit('control:admin', { participantId: watcherId, grant: true });
      const transferP = once(watcher, 'room:event');
      host.emit('control:transfer', { participantId: watcherId });
      const ev = await transferP;
      assert.strictEqual(ev.type, 'control-transfer');
      assert.strictEqual(ev.newHost.id, watcherId);
      assert.strictEqual(ev.newHost.name, 'Боб');
      const stT = await roomState(host);
      assert.ok(stT.admins.includes(watcherId), 'transfer does not reset granted admins');

      // Old host (Алиса, no admin rights) is now denied; new host's controls accepted.
      const deniedP = once(host, 'control:denied');
      host.emit('control:play', { positionMs: 13000, rate: 2 });
      assert.strictEqual((await deniedP).reason, 'not-host-or-admin');

      watcher.emit('control:seek', { positionMs: 14000 });
      const st = await roomState(host);
      assert.ok(Math.abs(st.positionMs - 14000) < 50, 'new host control accepted');
      assert.strictEqual(st.host.id, watcherId);
    });

    await step('host leaves → rights pass to earliest remaining participant', async () => {
      // Алиса joined the room earliest, so after Боб (host) disconnects the
      // rights must pass to her. Disconnect emits both 'leave' and
      // 'control-transfer' room:events — scan the window for the transfer.
      const events = [];
      const onEvent = (ev) => events.push(ev);
      host.on('room:event', onEvent);
      watcher.disconnect();
      await sleep(500);
      host.off('room:event', onEvent);
      const ev = events.find((e) => e.type === 'control-transfer');
      assert.ok(ev, `control-transfer event received, got: ${events.map((e) => e.type).join(',')}`);
      assert.strictEqual(ev.newHost.id, hostId, 'earliest participant (Алиса) gets rights');
      assert.strictEqual(ev.newHost.name, 'Алиса');
    });

    await step('sync:request → room:state snapshot', async () => {
      const p = once(host, 'room:state');
      host.emit('sync:request');
      const st = await p;
      for (const key of ['state', 'positionMs', 'rate', 'serverTs', 'host', 'participants', 'admins']) {
        assert.ok(key in st, `snapshot has ${key}`);
      }
      assert.ok(Array.isArray(st.admins));
      assert.ok(Array.isArray(st.participants));
      assert.ok(st.participants.every((p) => 'id' in p && 'name' in p && 'isHost' in p));
    });

    await step('GET /api/rooms/:id reflects live state', async () => {
      const body = await (await fetch(`${BASE}/api/rooms/${roomId}`)).json();
      assert.strictEqual(body.hasVideo, true);
      assert.strictEqual(body.video.name, 'clip.mp4');
      assert.ok(['idle', 'playing', 'paused'].includes(body.state));
      assert.ok(body.host, 'host exists');
      assert.ok(Array.isArray(body.admins), 'HTTP room view carries admins');
    });

    const uploadsDir = path.join(__dirname, '..', 'uploads');
    const prefixFiles = () => fs.readdirSync(uploadsDir).filter((f) => f.startsWith(`${roomId}-`));
    let queuedFile = null;

    // ---- Очередь / чат / пропуск / удаление из очереди (новые фичи) ----

    await step('queue: second upload is queued; snapshot + HTTP view carry queue/chat', async () => {
      const clipFile = prefixFiles()[0]; // только clip.mp4 загружен на текущий момент
      assert.ok(clipFile, 'current clip file on disk');
      const before = new Set(fs.readdirSync(uploadsDir));
      const fd = new FormData();
      fd.append('file', new Blob([videoBuf], { type: 'video/mp4' }), 'second.mp4');
      fd.append('hostToken', hostToken);
      const res = await fetch(`${BASE}/api/rooms/${roomId}/video`, { method: 'POST', body: fd });
      const body = await res.json();
      assert.strictEqual(res.status, 200);
      assert.strictEqual(body.ok, true);
      assert.strictEqual(body.queued, true, 'second upload lands in queue');
      assert.strictEqual(body.video.name, 'second.mp4', 'response carries the queued item');
      assert.ok(body.video.filename, 'queued item has filename');
      const added = fs.readdirSync(uploadsDir).filter((f) => !before.has(f));
      assert.strictEqual(added.length, 1, 'exactly one file added');
      queuedFile = added[0];
      const st = await roomState(host);
      assert.strictEqual(st.queue.length, 1);
      assert.strictEqual(st.queue[0].name, 'second.mp4');
      assert.ok(Array.isArray(st.chat) && st.chat.length === 0, 'chat starts empty');
      assert.strictEqual(st.video.name, 'clip.mp4', 'current video unchanged');
      const api = await (await fetch(`${BASE}/api/rooms/${roomId}`)).json();
      assert.strictEqual(api.queue.length, 1, 'HTTP view carries queue');
      assert.ok(Array.isArray(api.chat), 'HTTP view carries chat');
    });

    await step('chat:message → broadcast with id/name/text/ts; persists in snapshot', async () => {
      const p = once(host, 'chat:message');
      host.emit('chat:message', { text: '  привет всем!  ' });
      const msg = await p;
      assert.ok(msg.id && msg.id.length >= 8, 'message id present');
      assert.strictEqual(msg.name, 'Алиса');
      assert.strictEqual(msg.text, 'привет всем!', 'text trimmed');
      assert.ok(msg.ts > 0);
      // Пустое сообщение игнорируется сервером.
      host.emit('chat:message', { text: '   ' });
      const st = await roomState(host);
      assert.strictEqual(st.chat.length, 1);
      assert.strictEqual(st.chat[0].text, 'привет всем!');
    });

    await step('control:skip promotes queue head, resets playback, unlinks old file', async () => {
      const clipFile = prefixFiles().find((f) => f !== queuedFile);
      const readyP = once(host, 'room:event');
      host.emit('control:skip');
      const ev = await readyP;
      assert.strictEqual(ev.type, 'video:ready');
      assert.strictEqual(ev.skipped, true);
      assert.strictEqual(ev.video.name, 'second.mp4');
      assert.ok(!fs.existsSync(path.join(uploadsDir, clipFile)), 'previous clip unlinked');
      assert.ok(fs.existsSync(path.join(uploadsDir, queuedFile)), 'queued file kept');
      const st = await roomState(host);
      assert.strictEqual(st.queue.length, 0, 'queue emptied');
      assert.strictEqual(st.video.name, 'second.mp4');
      assert.strictEqual(st.state, 'idle', 'playback reset to idle');
      assert.strictEqual(st.positionMs, 0);
      assert.strictEqual(st.rate, 1);
    });

    await step('control:skip with empty queue → control:denied queue-empty', async () => {
      const deniedP = once(host, 'control:denied');
      host.emit('control:skip');
      assert.strictEqual((await deniedP).reason, 'queue-empty');
    });

    await step('control:queue-remove drops item + file; unknown item denied', async () => {
      const before = new Set(fs.readdirSync(uploadsDir));
      const fd = new FormData();
      fd.append('file', new Blob([videoBuf], { type: 'video/mp4' }), 'third.mp4');
      fd.append('hostToken', hostToken);
      const res = await fetch(`${BASE}/api/rooms/${roomId}/video`, { method: 'POST', body: fd });
      const body = await res.json();
      assert.strictEqual(body.queued, true);
      const thirdFile = fs.readdirSync(uploadsDir).find((f) => !before.has(f));
      assert.ok(thirdFile, 'third file on disk');
      const removedP = once(host, 'room:event');
      host.emit('control:queue-remove', { filename: body.video.filename });
      const ev = await removedP;
      assert.strictEqual(ev.type, 'queue:removed');
      assert.strictEqual(ev.filename, body.video.filename);
      assert.ok(!fs.existsSync(path.join(uploadsDir, thirdFile)), 'removed file unlinked');
      const st = await roomState(host);
      assert.strictEqual(st.queue.length, 0);
      assert.strictEqual(st.video.name, 'second.mp4', 'current video untouched');
      // Неизвестный элемент → отказ.
      const deniedP = once(host, 'control:denied');
      host.emit('control:queue-remove', { filename: 'no-such-file.mp4' });
      assert.strictEqual((await deniedP).reason, 'queue-item-not-found');
    });

    await step('last participant leaves → grace period, rejoin reuses room, then deleted', async () => {
      // A separate room with its own video.
      const created = await (await fetch(`${BASE}/api/rooms`, { method: 'POST' })).json();
      const rid = created.roomId;
      const fd = new FormData();
      fd.append('file', new Blob([videoBuf], { type: 'video/mp4' }), 'gone.mp4');
      fd.append('hostToken', created.hostToken);
      const up = await fetch(`${BASE}/api/rooms/${rid}/video`, { method: 'POST', body: fd });
      assert.strictEqual(up.status, 200);
      // Filenames are unique per upload now: locate the room's file by prefix.
      const roomFile = fs.readdirSync(uploadsDir).find((f) => f.startsWith(`${rid}-`));
      assert.ok(roomFile, 'video file exists on disk');
      const filePath = path.join(uploadsDir, roomFile);

      const guest = await connect();
      const joinedP = once(guest, 'room:joined');
      guest.emit('room:join', { roomId: rid, name: 'Гость' });
      await joinedP;

      // The only participant disconnects → deletion is DELAYED by the grace
      // period: the room must still answer while the timer is pending.
      guest.disconnect();
      await sleep(150);
      const during = await fetch(`${BASE}/api/rooms/${rid}`);
      assert.strictEqual(during.status, 200, 'room survives during grace period');

      // Rejoining within the grace period reuses the room (timer cancelled).
      const returnee = await connect();
      const rejoinedP = once(returnee, 'room:joined');
      returnee.emit('room:join', { roomId: rid, name: 'Возврат' });
      await rejoinedP;
      returnee.disconnect();

      // Grace elapsed since the last disconnect → room and file are gone.
      await sleep(GRACE_MS + 350);
      const res = await fetch(`${BASE}/api/rooms/${rid}`);
      assert.strictEqual(res.status, 404, 'room gone after grace period');
      assert.ok(!fs.existsSync(filePath), 'video file removed from disk');

      // Rejoining by the old code must fail with 'Room not found'.
      const rejoiner = await connect();
      const err = await new Promise((resolve) => {
        rejoiner.once('error:room', resolve);
        rejoiner.emit('room:join', { roomId: rid, name: 'Реджеинер' });
      });
      assert.strictEqual(err.error, 'Room not found');
      rejoiner.disconnect();
    });

    await step('host alone leaves → room deleted after grace too', async () => {
      // Алиса is the last participant of the main room.
      host.disconnect();
      await sleep(GRACE_MS + 350);
      const res = await fetch(`${BASE}/api/rooms/${roomId}`);
      assert.strictEqual(res.status, 404, 'main room gone after host disconnect + grace');
      const leftover = fs.readdirSync(uploadsDir).filter((f) => f.startsWith(`${roomId}-`));
      assert.strictEqual(leftover.length, 0, 'main room video file removed from disk');
    });
  } finally {
    child.kill();
  }

  console.log(`\n${passed} checks passed`);
}

async function roomState(socket) {
  // Collect snapshots for a short window and take the LAST one: websocket
  // preserves order, so anything received after our sync:request is processed
  // is fresher than any stale broadcast still in flight.
  let last = null;
  const onState = (st) => { last = st; };
  socket.on('room:state', onState);
  socket.emit('sync:request');
  await sleep(250);
  socket.off('room:state', onState);
  assert.ok(last, 'roomState: no snapshot received');
  return last;
}

main().catch((e) => {
  console.error(e);
  process.exit(1);
});
