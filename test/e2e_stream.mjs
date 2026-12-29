import { spawn } from 'node:child_process';
const PORT = 3999;
const srv = spawn('node', ['server.js'], { env: { ...process.env, PORT: String(PORT) }, stdio: ['ignore','pipe','pipe'] });
let buf=''; srv.stdout.on('data', d=>{buf+=d}); srv.stderr.on('data', d=>{buf+=d});
const wait = ms => new Promise(r=>setTimeout(r,ms));
await wait(1200);
const base = `http://127.0.0.1:${PORT}`;
const res = await fetch(`${base}/api/rooms`, { method:'POST' });
const room = await res.json();
console.log('ROOM', room.roomId, 'hostToken?', !!room.hostToken);
const { io } = await import('socket.io-client');
const sk = io(base, { transports:['websocket'] });
await new Promise(r=>sk.on('connect', r));
const joinedEv = await new Promise(r=>{ sk.once('room:joined', r); sk.emit('room:join', { roomId: room.roomId, name:'TestHost', hostToken: room.hostToken }); });
console.log('JOINED isHost=', joinedEv.isHost, 'hasStream=', joinedEv.hasStream);
function setStream(url, extra = {}) {
  return new Promise(r=>{
    const done=(ev)=>{ sk.off('room:event',h1); sk.off('stream:error',h2); sk.off('control:denied',h3); clearTimeout(t); r(ev); };
    const h1=(ev)=>{ if(ev.type==='stream:ready') done(ev); };
    const h2=(ev)=>done({type:'stream:error', message:ev&&ev.message});
    const h3=(ev)=>done({type:'denied', reason:ev&&ev.reason});
    const t=setTimeout(()=>done({type:'timeout'}), 25000);
    sk.on('room:event', h1); sk.on('stream:error', h2); sk.on('control:denied', h3);
    sk.emit('control:stream:set', { url, ...extra });
  });
}
async function checkProxyChain(label, proxyUrl) {
  const full = proxyUrl.startsWith('http') ? proxyUrl : base+proxyUrl;
  const mres = await fetch(full);
  const body = await mres.text();
  console.log(`${label}-MANIFEST:`, mres.status, 'EXTM3U=', body.includes('#EXTM3U'), 'variants=', (body.match(/#EXT-X-STREAM-INF/g)||[]).length);
  if (mres.status !== 200) { console.log(`${label}-BODY:`, body.slice(0, 200)); return; }
  const variantLine = body.split('\n').find(l => l.trim() && !l.startsWith('#'));
  if (!variantLine) { console.log(`${label}: no variant URI`); return; }
  const vres = await fetch(new URL(variantLine.trim(), full));
  const vbody = await vres.text();
  console.log(`${label}-VARIANT:`, vres.status, 'EXTM3U=', vbody.includes('#EXTM3U'));
  const segLine = vbody.split('\n').find(l => l.trim() && !l.startsWith('#'));
  if (!segLine) { console.log(`${label}: no segment URI`); return; }
  const sres = await fetch(new URL(segLine.trim(), full), { headers: { range: 'bytes=0-1023' } });
  const bytes = Buffer.from(await sres.arrayBuffer());
  console.log(`${label}-SEGMENT:`, sres.status, 'bytes=', bytes.length);
}
const yt = await setStream('https://www.youtube.com/watch?v=dQw4w9WgXcQ');
console.log('YOUTUBE:', yt.type, yt.stream?.title, yt.stream?.durationMs, yt.message||'');
if (yt.stream?.proxyUrl) await checkProxyChain('MANIFEST', yt.stream.proxyUrl);
const ya = await setStream('https://ru.yummyani.me/catalog/item/boevoy-master?video_id=1515412');
console.log('YUMMYANI:', ya.type, ya.stream?.title, ya.stream?.durationMs, ya.message||'');
if (ya.stream?.proxyUrl) await checkProxyChain('YA-MANIFEST', ya.stream.proxyUrl);
// Kodik player title (no CVH entries) — resolves through the kodikplayer fallback.
const yak = await setStream('https://ru.yummyani.me/catalog/item/monolog-farmacevta-3?video_id=1333265');
console.log('YA-KODIK:', yak.type, yak.stream?.title, yak.message||'');
if (yak.stream?.proxyUrl) await checkProxyChain('YA-KODIK', yak.stream.proxyUrl);
// Мета-каталог: список серий и озвучек для селектов клиента.
const metaRes = await fetch(`${base}/api/media/meta?url=${encodeURIComponent('https://ru.yummyani.me/catalog/item/boevoy-master')}`);
const meta = await metaRes.json();
console.log('META:', metaRes.status, 'kind=', meta.kind, 'episodes=', (meta.episodes||[]).length, 'first/last=', (meta.episodes||[])[0], (meta.episodes||[]).slice(-1)[0], 'dubs=', (meta.dubs||[]).length, 'defaultEp=', meta.defaultEpisode);
console.log('META-DUBS:', JSON.stringify((meta.dubs||[]).slice(0,4)));
// Явный выбор серии (не первая) + озвучки: должен включиться именно она.
const lastEp = (meta.episodes||[]).slice(-1)[0];
if (lastEp) {
  const ya2 = await setStream('https://ru.yummyani.me/catalog/item/boevoy-master', { episode: lastEp });
  console.log('YA-EP', lastEp + ':', ya2.type, ya2.stream?.title, ya2.message||'');
  if (ya2.stream?.proxyUrl) await checkProxyChain('YA-EP', ya2.stream.proxyUrl);
}
sk.emit('sync:request');
const snap = await Promise.race([ new Promise(r=>sk.once('room:state', r)), wait(3000).then(()=>null) ]);
console.log('SNAP', snap ? ('hasStream='+snap.hasStream+' title='+(snap.stream&&snap.stream.title)) : 'no-state');
sk.close(); srv.kill(); await wait(300);
console.log('DONE');
process.exit(0);
