// E2E: create a prod room, join as host, set a YouTube stream, verify the
// dual video/audio proxy relays return 206 with real bytes.
import { io } from 'socket.io-client';

const BASE = process.env.PROD_BASE || 'https://togetherwatch-n0w9.onrender.com';
const VIDEO = 'https://www.youtube.com/watch?v=26P1KyvrmjI';

const room = await fetch(BASE + '/api/rooms', { method: 'POST' }).then((r) => r.json());
console.log('room:', room.roomId);

const socket = io(BASE, { transports: ['websocket'], timeout: 20000 });
await new Promise((res, rej) => {
  socket.on('connect', res);
  socket.on('connect_error', rej);
});
console.log('socket connected');

const joined = await new Promise((res, rej) => {
  socket.emit('room:join', { roomId: room.roomId, name: 'E2E', hostToken: room.hostToken }, (r) => res(r));
  setTimeout(() => rej(new Error('join timeout')), 20000);
});
if (!joined || joined.error) throw new Error('join failed: ' + JSON.stringify(joined));
console.log('joined, ack:', JSON.stringify(joined));

// Server broadcasts readiness as room:event {type:'stream:ready'} and failures
// both as stream:error (direct) and room:event — listen to all shapes.
const ready = await new Promise((res, rej) => {
  const onReady = (s) => res(s && s.stream ? s.stream : s);
  const onErr = (e) => rej(new Error(e && e.message ? e.message : JSON.stringify(e)));
  socket.on('stream:ready', onReady);
  socket.on('stream:error', onErr);
  socket.on('room:event', (ev) => {
    if (ev && ev.type === 'stream:ready') onReady(ev);
    else if (ev && ev.type === 'stream:error') onErr(ev);
  });
  socket.emit('control:stream:set', { url: VIDEO });
  setTimeout(() => rej(new Error('resolve timeout')), 200000);
});
console.log('stream ready:', JSON.stringify(ready).slice(0, 400));

if (ready.format !== 'dual') throw new Error('unexpected format: ' + ready.format);
for (const u of [ready.videoProxyUrl, ready.audioProxyUrl]) {
  const res = await fetch(BASE + u, { headers: { range: 'bytes=0-65535' } });
  const buf = await res.arrayBuffer();
  console.log(u.split('/').pop(), res.status, buf.byteLength, 'bytes');
  if (res.status !== 206 || buf.byteLength < 1000) {
    throw new Error('relay failed for ' + u + ' status=' + res.status + ' body=' + Buffer.from(buf).toString('utf8').slice(0, 300));
  }
}
console.log('PROD YOUTUBE DUAL OK');
socket.close();
process.exit(0);