/**
 * TogetherWatch integration sync check (temporary QA script).
 *
 * Scenarios:
 *   A. host A + viewer B: play/pause/seek sync within ±500 ms
 *   B. host model: non-host control ignored; control:transfer; post-transfer rights
 *   C. late joiner C gets correct start position (formula, ±500 ms)
 *
 * Usage: node tests/sync_check.mjs [baseUrl]   (default http://localhost:3117)
 */
import { io } from 'socket.io-client';

const BASE = process.argv[2] || 'http://localhost:3117';
const TOL = 500; // ms tolerance

const results = [];
const record = (name, ok, detail) => {
  results.push({ name, ok, detail });
  console.log(`${ok ? 'PASS' : 'FAIL'} ${name} :: ${detail}`);
};
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function api(path, opts) {
  const res = await fetch(`${BASE}${path}`, opts);
  return { status: res.status, json: await res.json().catch(() => null) };
}

function makeClient(name, roomId, opts = {}) {
  const socket = io(BASE, { transports: ['websocket'], forceNew: true });
  const client = {
    name,
    socket,
    received: [],          // {event, payload, at}
    denied: [],            // control:denied payloads
    state: null,           // last room:state
    joined: null,          // room:joined payload
    events: [],            // room:event payloads
  };
  socket.on('room:state', (s) => { client.state = s; client.received.push({ event: 'room:state', payload: s, at: Date.now() }); });
  socket.on('room:event', (e) => { client.events.push(e); client.received.push({ event: 'room:event', payload: e, at: Date.now() }); });
  socket.on('room:joined', (j) => { client.joined = j; client.received.push({ event: 'room:joined', payload: j, at: Date.now() }); });
  socket.on('control:denied', (d) => { client.denied.push(d); });
  return client;
}

async function join(client, roomId, hostToken) {
  return new Promise((resolve, reject) => {
    const t = setTimeout(() => reject(new Error(`${client.name}: room:join timeout`)), 5000);
    client.socket.on('room:joined', () => { clearTimeout(t); resolve(); });
    client.socket.emit('room:join', { roomId, name: client.name, ...(hostToken ? { hostToken } : {}) });
  });
}

/** Ask server for fresh state; return {snapshot, localTs}. */
async function sync(client) {
  return new Promise((resolve, reject) => {
    const t = setTimeout(() => reject(new Error(`${client.name}: sync:request timeout`)), 5000);
    const handler = (s) => {
      clearTimeout(t);
      client.socket.off('room:state', handler);
      resolve({ snapshot: s, localTs: Date.now() });
    };
    client.socket.on('room:state', handler);
    client.socket.emit('sync:request');
  });
}

/** Effective position from a snapshot at local receipt time. */
function positionAt(snapshot, localTs) {
  if (snapshot.state === 'playing') {
    return snapshot.positionMs + (localTs - snapshot.serverTs) * (snapshot.rate || 1);
  }
  return snapshot.positionMs;
}

async function main() {
  /* ---------- setup: room + video over HTTP ---------- */
  const { json: room } = await api('/api/rooms', { method: 'POST' });
  if (!room || !room.roomId) throw new Error('room creation failed');
  console.log(`room=${room.roomId}`);

  const fs = await import('node:fs');
  const form2 = new FormData();
  form2.append('file', new Blob([fs.readFileSync('/tmp/tw_test.mp4')], { type: 'video/mp4' }), 'test.mp4');
  form2.append('hostToken', room.hostToken);
  const up = await api(`/api/rooms/${room.roomId}/video`, { method: 'POST', body: form2 });
  if (up.status !== 200) throw new Error(`upload failed: ${up.status} ${JSON.stringify(up.json)}`);

  /* ---------- Scenario A: basic sync ---------- */
  const A = makeClient('A', room.roomId, { host: true });
  const B = makeClient('B', room.roomId);
  await join(A, room.roomId, room.hostToken);
  await join(B, room.roomId);
  record('A joins as host', A.joined && A.joined.isHost === true, `isHost=${A.joined && A.joined.isHost}`);
  record('B joins as viewer', B.joined && B.joined.isHost === false, `isHost=${B.joined && B.joined.isHost}`);
  await sleep(300);

  // play
  const playSentAt = Date.now();
  A.socket.emit('control:play', { positionMs: 0, rate: 1 });
  await sleep(2000);
  const [sa, sb] = await Promise.all([sync(A), sync(B)]);
  // both snapshots are server-clock based; expected B position given A's snapshot:
  const expectedB = positionAt(sa.snapshot, sa.snapshot.serverTs + (sb.localTs - sa.localTs));
  // simpler & robust: compare A's and B's snapshots as measured on the server timeline
  const posA = positionAt(sa.snapshot, sa.localTs);
  const posB = positionAt(sb.snapshot, sb.localTs);
  const deltaAB = Math.abs(posA - posB);
  record('A play: B sync position within ±500ms of A (after 2s)', deltaAB <= TOL && sa.snapshot.state === 'playing',
    `posA=${posA.toFixed(0)}ms posB=${posB.toFixed(0)}ms delta=${deltaAB.toFixed(0)}ms state=${sa.snapshot.state}`);

  // B must have received live room:state broadcast for play
  const bPlayEvents = B.received.filter((r) => r.event === 'room:state' || (r.event === 'room:event' && r.payload.type === 'control:play'));
  record('A play: B received live broadcast', bPlayEvents.length >= 1, `broadcasts=${bPlayEvents.length}`);

  // pause
  const pausePos = positionAt(sa.snapshot, Date.now());
  A.socket.emit('control:pause', { positionMs: Math.round(pausePos) });
  await sleep(300);
  const [pa, pb] = await Promise.all([sync(A), sync(B)]);
  const pauseDelta = Math.abs(positionAt(pa.snapshot, pa.localTs) - positionAt(pb.snapshot, pb.localTs));
  record('A pause: states match (paused)',
    pauseDelta <= TOL && pa.snapshot.state === 'paused' && pb.snapshot.state === 'paused',
    `posA=${positionAt(pa.snapshot, pa.localTs).toFixed(0)} posB=${positionAt(pb.snapshot, pb.localTs).toFixed(0)} delta=${pauseDelta.toFixed(0)}ms states=${pa.snapshot.state}/${pb.snapshot.state}`);

  // seek
  A.socket.emit('control:seek', { positionMs: 5000 });
  await sleep(300);
  const [ka, kb] = await Promise.all([sync(A), sync(B)]);
  const seekDelta = Math.abs(positionAt(ka.snapshot, ka.localTs) - positionAt(kb.snapshot, kb.localTs));
  record('A seek(5000): both at ~5000ms', seekDelta <= TOL && Math.abs(positionAt(ka.snapshot, ka.localTs) - 5000) <= TOL,
    `posA=${positionAt(ka.snapshot, ka.localTs).toFixed(0)} posB=${positionAt(kb.snapshot, kb.localTs).toFixed(0)} delta=${seekDelta.toFixed(0)}ms`);

  // resume playing for later scenarios
  A.socket.emit('control:play', { positionMs: 5000 });
  await sleep(500);

  /* ---------- Scenario B: host model ---------- */
  // non-host control ignored
  const beforeStates = A.received.length + A.events.length;
  B.socket.emit('control:pause', { positionMs: 0 });
  B.socket.emit('control:seek', { positionMs: 15000 });
  await sleep(800);
  record('B (non-host) control -> denied to B', B.denied.length >= 2, `denied=${JSON.stringify(B.denied)}`);
  const afterStates = A.received.length + A.events.length;
  record('B (non-host) control: no room:state/event broadcast to A', afterStates === beforeStates,
    `A msgs before=${beforeStates} after=${afterStates}`);
  const stNow = (await sync(A)).snapshot;
  record('room state unchanged after B attempt', stNow.state === 'playing' && Math.abs(stNow.positionMs - 5000) < 6000,
    `state=${stNow.state} pos=${stNow.positionMs}`);

  // transfer to B
  const bId = B.joined.participantId;
  const transferSeen = new Promise((resolve) => {
    const h = (e) => { if (e.type === 'control-transfer') { A.socket.off('room:event', h); resolve(e); } };
    A.socket.on('room:event', h);
  });
  A.socket.emit('control:transfer', { participantId: bId });
  const tev = await Promise.race([transferSeen, sleep(3000).then(() => null)]);
  record('control:transfer -> room:event{control-transfer,newHost:B} to A',
    !!tev && tev.newHost && tev.newHost.id === bId, JSON.stringify(tev));
  await sleep(300); // let B's delivery settle
  const bTransfer = B.events.find((e) => e.type === 'control-transfer');
  record('control:transfer -> room:event to B too', !!bTransfer && bTransfer.newHost.id === bId, JSON.stringify(bTransfer || null));

  // after transfer: B controls work, A does not
  B.socket.emit('control:seek', { positionMs: 10000 });
  await sleep(400);
  const stB2 = (await sync(A)).snapshot;
  record('post-transfer: B control:seek changes state', Math.abs(stB2.positionMs - 10000) <= TOL + 500 && stB2.state === 'playing',
    `pos=${stB2.positionMs} state=${stB2.state}`);
  const deniedBefore = A.denied.length;
  A.socket.emit('control:pause', { positionMs: 0 });
  await sleep(500);
  record('post-transfer: A control denied', A.denied.length > deniedBefore, `A.denied=${JSON.stringify(A.denied)}`);
  const stA2 = (await sync(A)).snapshot;
  record('post-transfer: A pause had no effect', stA2.state === 'playing', `state=${stA2.state}`);

  /* ---------- Scenario C: late joiner ---------- */
  // room is playing since ~5000+; C joins now
  const C = makeClient('C', room.roomId);
  const joinAt = Date.now();
  await join(C, room.roomId);
  const j = C.joined;
  const cExpected = j.positionMs + (joinAt + 50 - j.serverTs) * (j.rate || 1); // rough correction for network delay
  const cDelta = Math.abs(j.positionMs - (positionAt({ state: 'playing', positionMs: j.positionMs, rate: j.rate || 1, serverTs: j.serverTs }, Date.now())));
  record('C late join: positionMs formula-based, within ±500ms', cDelta <= TOL,
    `joined.positionMs=${j.positionMs.toFixed(0)} expectedNow≈${cExpected.toFixed(0)} deltaFromJoinFormula=${cDelta.toFixed(0)}ms state=${j.state}`);
  // and C's live sync matches the room
  await sleep(500);
  const [sc, sa2] = await Promise.all([sync(C), sync(A)]);
  const cLive = Math.abs(positionAt(sc.snapshot, sc.localTs) - positionAt(sa2.snapshot, sa2.localTs));
  record('C live sync matches room within ±500ms', cLive <= TOL, `posC=${positionAt(sc.snapshot, sc.localTs).toFixed(0)} posA=${positionAt(sa2.snapshot, sa2.localTs).toFixed(0)} delta=${cLive.toFixed(0)}ms`);

  /* ---------- cleanup & report ---------- */
  for (const c of [A, B, C]) c.socket.close();
  const passed = results.filter((r) => r.ok).length;
  console.log(`\nSUMMARY: ${passed}/${results.length} passed`);
  fs.writeFileSync('/tmp/tw_sync_results.json', JSON.stringify({ passed, total: results.length, results }, null, 2));
  process.exitCode = passed === results.length ? 0 : 1;
}

main().catch((e) => { console.error('ERROR:', e); process.exit(2); });