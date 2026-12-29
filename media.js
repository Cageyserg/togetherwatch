/**
 * media.js — remote video sources for TogetherWatch.
 *
 * Resolves YouTube and ru.yummyani.me links to an HLS stream and exposes it
 * through a same-origin proxy, because:
 *   - the page CSP allows only `media-src 'self' blob:` (no external media),
 *   - YouTube is blocked for end users in Russia, and youtubei bot-checks
 *     datacenter IPs (Render → 403): set YT_PROXY to a residential HTTP(S)
 *     proxy so the server can resolve streams there — the server fetches the
 *     stream and relays it to every client.
 *
 * Flow: resolveMediaUrl(raw) → { kind, title, durationMs, sourceUrl, proxyUrl }
 *   proxyUrl = /api/hls/<token>/master.m3u8 — the browser (hls.js) loads it,
 *   variants and segments are fetched upstream by this server and rewritten
 *   to same-origin URLs under the same token.
 */
'use strict';

const crypto = require('crypto');
const express = require('express');
const { fetch: undiciFetch, ProxyAgent } = require('undici');

const UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36';
const FETCH_TIMEOUT_MS = 20_000;

// Optional outbound proxy for YouTube/Piped metadata calls. youtubei now
// bot-checks datacenter IPs (Render → 403 on every client); setting YT_PROXY
// (or HTTPS_PROXY) to a residential HTTP(S) proxy restores resolution on
// Render. Only playlist/API requests go through it — stream bytes still
// relay direct from the CDN so the proxy isn't charged for video traffic.
const YT_PROXY_URL = process.env.YT_PROXY || process.env.HTTPS_PROXY || '';
let ytProxyDispatcher = null;
if (YT_PROXY_URL) {
  try {
    ytProxyDispatcher = new ProxyAgent(YT_PROXY_URL);
  } catch (err) {
    console.warn(`YT_PROXY ignored (${err.message})`);
  }
}

// Idle TTL for resolved streams: HLS manifests from YouTube/yummyani expire
// sooner or later; a token lives while it keeps being used.
const TOKEN_TTL_MS = 6 * 60 * 60 * 1000; // 6 h idle
const TOKEN_SWEEP_MS = 10 * 60 * 1000;
const MAX_TOKENS = 500;

/** token → { upstreamMaster, variants: string[], segments: Map, keys: Map, createdAt, lastUsed } */
const tokens = new Map();

const sweepTimer = setInterval(() => {
  const now = Date.now();
  for (const [token, entry] of tokens) {
    if (now - entry.lastUsed > TOKEN_TTL_MS) tokens.delete(token);
  }
  if (tokens.size > MAX_TOKENS) {
    // Evict least recently used beyond the cap.
    const sorted = [...tokens.entries()].sort((a, b) => a[1].lastUsed - b[1].lastUsed);
    for (const [token] of sorted.slice(0, tokens.size - MAX_TOKENS)) tokens.delete(token);
  }
}, TOKEN_SWEEP_MS);
sweepTimer.unref();

function touch(token) {
  const entry = tokens.get(token);
  if (entry) entry.lastUsed = Date.now();
  return entry;
}

function newToken() {
  return crypto.randomBytes(12).toString('hex');
}

/* ------------------------------------------------------------------ */
/* Upstream fetch                                                      */
/* ------------------------------------------------------------------ */

async function fetchUpstream(url, opts = {}) {
  const headers = { 'user-agent': opts.ua || UA, ...(opts.headers || {}) };
  if (opts.range) headers.range = opts.range;
  if (opts.referer) headers.referer = opts.referer;
  const init = {
    method: opts.method || 'GET',
    headers,
    body: opts.body,
    redirect: 'follow',
    signal: AbortSignal.timeout(opts.timeoutMs || FETCH_TIMEOUT_MS),
  };
  // Node's global fetch rejects a dispatcher option; undici's own fetch
  // honours it (ProxyAgent = HTTP CONNECT tunnel, works for socks5-less http).
  const dispatcher = opts.dispatcher || ytProxyDispatcher;
  if (opts.viaProxy && dispatcher) {
    return undiciFetch(url, { ...init, dispatcher });
  }
  return fetch(url, init);
}

// Cache one ProxyAgent per proxy URL — relaying stream bytes through the same
// free proxy that resolved the video (googlevideo also 403s datacenter IPs).
const proxyDispatchers = new Map();
function proxyDispatcherFor(proxyUrl) {
  if (!proxyUrl) return null;
  let d = proxyDispatchers.get(proxyUrl);
  if (!d) {
    d = new ProxyAgent(`http://${proxyUrl}`);
    proxyDispatchers.set(proxyUrl, d);
  }
  return d;
}

async function fetchText(url, opts) {
  const res = await fetchUpstream(url, opts);
  if (!res.ok) throw new Error(`upstream ${res.status} for ${redact(url)}`);
  return res.text();
}

async function fetchJson(url, opts) {
  const res = await fetchUpstream(url, opts);
  if (!res.ok) throw new Error(`upstream ${res.status} for ${redact(url)}`);
  return res.json();
}

/** GET with a few retries on connection-level failures (flaky CDN edges). */
async function fetchUpstreamRetry(url, opts = {}, attempts = 3) {
  let lastErr = null;
  for (let i = 0; i < attempts; i += 1) {
    try {
      return await fetchUpstream(url, opts);
    } catch (err) {
      lastErr = err;
      if (i < attempts - 1) await new Promise((r) => setTimeout(r, 250 * (i + 1)));
    }
  }
  throw lastErr;
}

/** Strip query strings from URLs before they reach user-facing errors. */
function redact(url) {
  try {
    const u = new URL(url);
    return `${u.origin}${u.pathname}`;
  } catch {
    return String(url).slice(0, 120);
  }
}

/* ------------------------------------------------------------------ */
/* URL parsing (pure — unit-tested)                                    */
/* ------------------------------------------------------------------ */

const YT_ID_RE = /^[A-Za-z0-9_-]{11}$/;

/**
 * Accepts a full YouTube URL or a bare video id.
 * Supports watch?v=, youtu.be/, /embed/, /shorts/, /v/, /live/.
 * Returns the 11-char video id or null.
 */
function parseYouTubeUrl(raw) {
  if (typeof raw !== 'string') return null;
  const s = raw.trim();
  if (YT_ID_RE.test(s)) return s;
  let u;
  try {
    u = new URL(s);
  } catch {
    return null;
  }
  const host = u.hostname.replace(/^www\./, '');
  if (host === 'youtu.be') {
    const id = u.pathname.slice(1).split('/')[0];
    return YT_ID_RE.test(id) ? id : null;
  }
  if (!/(^|\.)youtube\.com$|^(music\.)youtube\.com$/.test(host)) return null;
  const v = u.searchParams.get('v');
  if (v && YT_ID_RE.test(v)) return v;
  const m = /^\/(?:embed|shorts|v|live)\/([A-Za-z0-9_-]{11})/.exec(u.pathname);
  return m ? m[1] : null;
}

/**
 * Accepts a ru.yummyani.me URL. Supported shapes:
 *   https://ru.yummyani.me/anime/<slug>            (episode from ?episode=N or /<N>)
 *   https://ru.yummyani.me/iframeCVH.html?dubbing_code=...&anime_id=<shikimori>&episode=N
 * Returns { slug?, shikimoriId?, episode?, dubbingCode? } or null.
 */
function parseYummyaniUrl(raw) {
  if (typeof raw !== 'string') return null;
  const s = raw.trim();
  let u;
  try {
    u = new URL(s.includes('://') ? s : `https://${s}`);
  } catch {
    return null;
  }
  const host = u.hostname.replace(/^www\./, '');
  if (!/(^|\.)yummyani\.me$|(^|\.)yani\.tv$/.test(host)) return null;

  const path = decodeURIComponent(u.pathname);
  const episodeParam = Number(u.searchParams.get('episode') || u.searchParams.get('e') || '');
  const episode = Number.isFinite(episodeParam) && episodeParam > 0 ? episodeParam : null;
  const dubbingRaw = u.searchParams.get('dubbing_code');
  const dubbingCode = dubbingRaw ? decodeURIComponent(dubbingRaw).trim() : null;

  if (/^\/iframeCVH\.html$/i.test(path)) {
    const animeId = Number(u.searchParams.get('anime_id') || '');
    return {
      shikimoriId: Number.isFinite(animeId) && animeId > 0 ? animeId : null,
      episode,
      dubbingCode,
    };
  }

  const m = /^\/anime\/([^/]+)(?:\/(\d+))?(?:\/watch)?(?:\/(\d+))?$/.exec(path);
  if (m) {
    const slug = m[1];
    const ep = Number(m[2] || m[3] || '');
    return {
      slug,
      episode: Number.isFinite(ep) && ep > 0 ? ep : episode,
      dubbingCode,
    };
  }

  // Catalog page: https://ru.yummyani.me/catalog/item/<slug>[/<N>][?video_id=<id>]
  // video_id is the yummyani videos-API id — resolveYummyani matches it against
  // the episode list to pick the exact episode (and its dubbing).
  const cat = /^\/catalog\/item\/([^/]+)(?:\/(\d+))?$/.exec(path);
  if (cat) {
    const vidRaw = u.searchParams.get('video_id');
    const vid = Number(vidRaw || '');
    const ep = Number(cat[2] || '');
    return {
      slug: cat[1],
      episode: Number.isFinite(ep) && ep > 0 ? ep : episode,
      videoId: Number.isFinite(vid) && vid > 0 ? vid : null,
      dubbingCode,
    };
  }
  return null;
}

/* ------------------------------------------------------------------ */
/* HLS playlist rewriting (pure — unit-tested)                         */
/* ------------------------------------------------------------------ */

function resolveUri(uri, baseUrl) {
  try {
    return new URL(uri, baseUrl).toString();
  } catch {
    return uri;
  }
}

function getOrCreate(tokenEntry, key, mapName, makeName) {
  const map = tokenEntry[mapName];
  const existing = map.get(key);
  if (existing !== undefined) return existing;
  const name = makeName(map.size + 1);
  map.set(key, name);
  return name;
}

/** Replace URI="..." attribute value in a tag line with a local proxy URL. */
function rewriteAttrUri(line, tokenEntry, baseUrl, mapName, makeName) {
  return line.replace(/URI="([^"]+)"/g, (_m, uri) => {
    const abs = resolveUri(uri, baseUrl);
    const name = getOrCreate(tokenEntry, abs, mapName, makeName);
    return `URI="${name}"`;
  });
}

/**
 * Master playlist → rewrite every variant URI (EXT-X-STREAM-INF payload line
 * and EXT-X-MEDIA URI attributes) to /api/hls/<token>/v/<n>.m3u8.
 * Returns { text, variantCount }.
 */
function rewriteMasterPlaylist(text, baseUrl, token, tokenEntry) {
  const lines = String(text).split(/\r?\n/);
  const out = [];
  let i = 0;
  while (i < lines.length) {
    const line = lines[i];
    const t = line.trim();
    if (/^#EXT-X-STREAM-INF/i.test(t)) {
      out.push(line);
      i += 1;
      while (i < lines.length && !lines[i].trim()) i += 1;
      if (i < lines.length) {
        const variant = lines[i].trim();
        if (!variant.startsWith('#')) {
          const abs = resolveUri(variant, baseUrl);
          out.push(`/api/hls/${token}/v/${registerVariant(tokenEntry, abs)}.m3u8`);
        }
        i += 1;
      }
    } else if (/^#EXT-X-MEDIA:/i.test(t) && /URI=/i.test(t)) {
      // URI="..." pointing at a variant playlist → rewrite to the local proxy too.
      out.push(line.replace(/URI="([^"]+)"/g, (_m, uri) => {
        const abs = resolveUri(uri, baseUrl);
        return `URI="/api/hls/${token}/v/${registerVariant(tokenEntry, abs)}.m3u8"`;
      }));
      i += 1;
    } else {
      out.push(line);
      i += 1;
    }
  }
  return out.join('\n');
}

function registerVariant(tokenEntry, abs) {
  const idx = tokenEntry.variants.indexOf(abs);
  if (idx !== -1) return idx;
  tokenEntry.variants.push(abs);
  return tokenEntry.variants.length - 1;
}

/**
 * Variant playlist → rewrite segment lines to /api/hls/<token>/s/<n> and
 * EXT-X-KEY / EXT-X-MAP URIs to /api/hls/<token>/k/<n>.
 */
function rewriteVariantPlaylist(text, baseUrl, token, tokenEntry) {
  const lines = String(text).split(/\r?\n/);
  const out = [];
  for (const line of lines) {
    const t = line.trim();
    if (!t) {
      out.push(line);
    } else if (t.startsWith('#')) {
      if (/^#EXT-X-KEY:/i.test(t)) {
        out.push(rewriteAttrUri(line, tokenEntry, baseUrl, 'keys', (n) => `k${n}`));
      } else if (/^#EXT-X-MAP:/i.test(t)) {
        out.push(rewriteAttrUri(line, tokenEntry, baseUrl, 'keys', (n) => `k${n}`));
      } else {
        out.push(line);
      }
    } else {
      const abs = resolveUri(t, baseUrl);
      const name = getOrCreate(tokenEntry, abs, 'segments', (n) => `s${n}`);
      out.push(`/api/hls/${token}/s/${name}`);
    }
  }
  return out.join('\n');
}

/* ------------------------------------------------------------------ */
/* Source resolvers                                                    */
/* ------------------------------------------------------------------ */

const YANI_HEADERS = {
  'user-agent': UA,
  'x-application': '1-bju0-ww9s67ec2',
  lang: 'ru',
};

const CVH_HEADERS = {
  'user-agent': UA,
  origin: 'https://ru.yummyani.me',
  referer: 'https://ru.yummyani.me/',
};

/* ------------------------------------------------------------------ */
/* Kodik player — yummyani episode embeds (kodikplayer.com).           */
/* The season/episode page carries short-lived signed fields           */
/* (d/pd/ref + *_sign) plus vInfo; POST /ftor exchanges them for       */
/* ROT18+base64-obscured per-quality HLS links.                        */
/* ------------------------------------------------------------------ */

const KODIK_UA =
  'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36';

function isKodikUrl(raw) {
  try {
    return /(^|\.)kodikplayer\.com$/i.test(new URL(raw).hostname);
  } catch {
    return false;
  }
}

/** Kodik hides stream URLs as ROT18-shifted base64. */
function decodeKodikSrc(src) {
  const shifted = String(src).replace(/[a-zA-Z]/g, (ch) => {
    const code = ch.charCodeAt(0);
    const base = code <= 90 ? 65 : 97; // 'A'..'Z' or 'a'..'z'
    return String.fromCharCode(base + ((code - base + 18) % 26));
  });
  return Buffer.from(shifted, 'base64').toString('utf8');
}

/** Kodik season/episode page → quality map {360|480|720|1080: urlString}. */
async function fetchKodikQualityMap(iframeUrl) {
  const html = await fetchText(iframeUrl, {
    ua: KODIK_UA,
    headers: { referer: 'https://ru.yummyani.me/' },
  });
  const v = (name) => {
    const m = new RegExp(`var\\s+${name}\\s*=\\s*"([^"]*)"`).exec(html);
    return m ? m[1] : '';
  };
  const fields = {
    d: v('domain'),
    d_sign: v('d_sign'),
    pd: v('pd'),
    pd_sign: v('pd_sign'),
    ref: v('ref'),
    ref_sign: v('ref_sign'),
  };
  if (!fields.d || !fields.d_sign) throw new Error('Kodik: не удалось извлечь данные плеера');
  // vInfo is filled by assignments after `var vInfo = {}` — parsing the object
  // literal itself would miss them.
  const vi = {};
  for (const m of html.matchAll(/vInfo\.(type|hash|id)\s*=\s*'([^']*)'/g)) vi[m[1]] = m[2];
  if (!vi.hash || !vi.id) throw new Error('Kodik: не удалось извлечь данные эпизода');

  const data = await fetchJson('https://kodikplayer.com/ftor', {
    method: 'POST',
    ua: KODIK_UA,
    headers: {
      referer: fields.ref || iframeUrl,
      origin: 'https://kodikplayer.com',
      'x-requested-with': 'XMLHttpRequest',
      'content-type': 'application/x-www-form-urlencoded',
    },
    body: new URLSearchParams({
      ...fields,
      bad_user: 'false',
      cdn_is_working: 'true',
      link: '',
      secret: '',
      ...vi,
    }).toString(),
  });
  const links = data && data.links;
  if (!links || typeof links !== 'object') {
    throw new Error('Kodik: потоки не найдены (видео может быть недоступно из региона сервера)');
  }
  const quality = {};
  for (const [label, arr] of Object.entries(links)) {
    const first = Array.isArray(arr) ? arr[0] : arr;
    const raw = first && first.src;
    if (!raw) continue;
    quality[label] = decodeKodikSrc(raw);
  }
  return quality;
}

const KODIK_QUALITIES = [
  ['2160', 3840, 2160, 25000000],
  ['1080', 1920, 1080, 8000000],
  ['720', 1280, 720, 3000000],
  ['480', 854, 480, 1200000],
  ['360', 640, 360, 600000],
];

/** Resolve a Kodik iframe URL into a proxied HLS stream (synthetic master). */
async function resolveKodikStream(iframeUrl, meta) {
  const quality = await fetchKodikQualityMap(iframeUrl);
  const variants = [];
  for (const [label, w, h, bw] of KODIK_QUALITIES) {
    const raw = quality[label];
    if (!raw) continue;
    // Kodik returns protocol-relative URLs ("//host/path").
    const url = /^https?:\/\//i.test(raw) ? raw : `https:${raw}`;
    variants.push({ url, w, h, bw });
  }
  if (!variants.length) throw new Error('Kodik: ни одного доступного качества потока');

  const token = newToken();
  const entry = {
    upstreamMaster: iframeUrl, // referer for variant/segment fetches
    ua: KODIK_UA,
    masterText: null,          // filled below once the token is known
    variants: variants.map((v) => v.url),
    segments: new Map(),
    keys: new Map(),
    prebuilt: true,
    createdAt: Date.now(),
    lastUsed: Date.now(),
  };
  const lines = ['#EXTM3U', '#EXT-X-VERSION:3'];
  variants.forEach((v, idx) => {
    lines.push(`#EXT-X-STREAM-INF:BANDWIDTH=${v.bw},RESOLUTION=${v.w}x${v.h}`);
    lines.push(`/api/hls/${token}/v/${idx}.m3u8`);
  });
  entry.masterText = lines.join('\n');
  tokens.set(token, entry);

  return {
    kind: 'yummyani',
    title: meta.title || 'Yummyani (Kodik)',
    durationMs: 0, // client reads duration from <video>
    sourceUrl: meta.sourceUrl || iframeUrl,
    proxyUrl: `/api/hls/${token}/master.m3u8`,
  };
}

/** Last-resort scan of the yummyani videos list for a Kodik iframe. */
async function findKodikVideoFallback({ animeId, episode }) {
  if (!animeId) return null;
  let vlist;
  try {
    vlist = await fetchJson(`https://api.yani.tv/anime/${animeId}/videos`, { headers: YANI_HEADERS });
  } catch {
    return null;
  }
  const vids = (vlist && vlist.response) || [];
  const kodikVids = vids.filter((v) => v && typeof v.iframe_url === 'string' && isKodikUrl(v.iframe_url));
  if (!kodikVids.length) return null;
  // The videos list numbers episodes in `number` (a string like "3"); older
  // payloads used `episode`. Accept both.
  const epOf = (v) => Number(v.number ?? v.episode);
  const exact = episode ? kodikVids.find((v) => epOf(v) === Number(episode)) : null;
  return exact || kodikVids[0];
}

// InnerTube clients tried in order: render-server IPs get bot-checked on the
// plain web/iOS paths, so fall back through client families before giving up.
const YT_CLIENTS = [
  { clientName: 'IOS', clientVersion: '21.03.1', deviceModel: 'iPhone14,3' },
  { clientName: 'ANDROID', clientVersion: '20.10.38', androidClientPackageName: 'com.google.android.youtube' },
  { clientName: 'MWEB', clientVersion: '2.20240718.01.00' },
  { clientName: 'TVHTML5_SIMPLY_EMBEDDED_PLAYER', clientVersion: '2.0' },
];

// Public Piped instances as a last resort: they run their own InnerTube calls
// from their servers, so a bot-checked render IP still gets streams back.
const PIPED_INSTANCES = [
  'https://api.piped.private.coffee',
  'https://pipedapi.kavin.rocks',
  'https://pipedapi.toknow.one',
];

/** Try public Piped instances for a videoId; returns {kind,manifest|directUrl,…}
 *  or { errors: string[] } when every instance failed. */
async function resolveYouTubeViaPiped(videoId) {
  const errors = [];
  for (const base of PIPED_INSTANCES) {
    try {
      const data = await fetchJson(`${base}/streams/${videoId}`, { ua: UA, viaProxy: true, timeoutMs: 8_000 });
      const durationMs = Number(data.duration) > 0 ? Number(data.duration) * 1000 : 0;
      const hls = typeof data.hls === 'string' ? data.hls.trim() : '';
      if (hls) return { kind: 'hls', manifest: hls, title: data.title || videoId, durationMs };
      const mp4 = (data.videoStreams || []).find((s) =>
        String(s.mimeType || '').startsWith('video/mp4') &&
        !/lbry/i.test(String(s.url || '')) && s.url
      );
      if (mp4) return { kind: 'mp4', directUrl: mp4.url, title: data.title || videoId, durationMs };
      errors.push(`${base}: нет доступных потоков`);
    } catch (err) {
      errors.push(`${base}: ${err.message}`);
    }
  }
  return { errors };
}

/** Pick video + audio adaptive streams from an OK InnerTube response.
 *  YouTube stopped serving HLS/DASH for plain VOD videos: InnerTube returns
 *  separate video-only and audio-only URLs, so we play them as two streams
 *  (the client syncs an <audio> element to the <video>). Prefer H.264/avc1
 *  capped at 1080p for native <video> compatibility, fall back to VP9. */
function pickAdaptiveStreams(resp) {
  const sd = resp && resp.streamingData;
  const formats = ((sd && sd.adaptiveFormats) || []).filter((f) => f && f.url);
  const vids = formats.filter((f) => String(f.mimeType || '').startsWith('video/'));
  const auds = formats.filter((f) => String(f.mimeType || '').startsWith('audio/'));
  if (!vids.length || !auds.length) return null;

  const byBitrate = (pool) => [...pool].sort((a, b) => Number(b.bitrate || 0) - Number(a.bitrate || 0));
  const capped1080 = vids.filter((f) => Number(f.height) <= 1080);
  const videoPool = capped1080.length ? capped1080 : vids;
  const video =
    byBitrate(videoPool.filter((f) => /avc1/.test(String(f.mimeType || ''))))[0] ||
    byBitrate(videoPool)[0];
  const audio =
    byBitrate(auds.filter((f) => /opus/i.test(String(f.mimeType || ''))))[0] ||
    byBitrate(auds)[0];
  if (!video || !audio) return null;

  const lengthSec = Number(resp.videoDetails && resp.videoDetails.lengthSeconds) ||
    Number(resp.microformat && resp.microformat.playerMicroformatRenderer && resp.microformat.playerMicroformatRenderer.lengthSeconds) || 0;
  return { videoUrl: video.url, audioUrl: audio.url, durationMs: lengthSec > 0 ? lengthSec * 1000 : 0 };
}

/** Fetch + pre-parse an upstream master playlist and register its token. */
async function createHlsEntry(manifestUrl, referer, proxy) {
  const dispatcher = proxyDispatcherFor(proxy);
  const masterText = await fetchText(manifestUrl, { referer, viaProxy: !!dispatcher, dispatcher });
  const token = newToken();
  const entry = {
    upstreamMaster: manifestUrl,
    masterText,
    variants: [],
    segments: new Map(),
    keys: new Map(),
    proxy: proxy || null,
    createdAt: Date.now(),
    lastUsed: Date.now(),
  };
  tokens.set(token, entry);
  rewriteMasterPlaylist(masterText, manifestUrl, token, entry);
  return { token, entry };
}

// ── Free-proxy fallback ──────────────────────────────────────────────
// YouTube bot-checks datacenter IPs (every InnerTube client → 403 / LOGIN_
// REQUIRED). Public free proxy lists occasionally contain residential/mobile
// IPs that pass the check. On total failure we fetch fresh lists, test
// candidates in parallel against youtubei, and reuse the first working one
// until it dies. Stream bytes are relayed through that same proxy when the
// resolve needed it (googlevideo also 403s datacenter IPs).

const FREE_PROXY_LISTS = [
  // FusionProxies (updated every 30 min) empirically has the highest
  // youtubei pass-rate; proxyscrape is mostly dead / CONNECT-incapable.
  'https://raw.githubusercontent.com/FusionProxies/free-proxy-list/main/proxies/http.txt',
  'https://api.proxyscrape.com/v2/?request=displayproxies&protocol=http&timeout=10000&country=all&ssl=all&anonymity=all',
];
const FREE_PROXY_LIST_TTL_MS = 30 * 60 * 1000;
const PROXY_TEST_TIMEOUT_MS = 8_000;
const PROXY_MAX_CANDIDATES = 240;
let freeProxyListsCache = { at: 0, items: [] };
let workingProxyCache = { at: 0, url: null };

async function fetchFreeProxyLists() {
  if (Date.now() - freeProxyListsCache.at < FREE_PROXY_LIST_TTL_MS && freeProxyListsCache.items.length) {
    return freeProxyListsCache.items;
  }
  const items = [];
  const seen = new Set();
  await Promise.all(FREE_PROXY_LISTS.map(async (u) => {
    try {
      const res = await fetchUpstream(u, { ua: UA });
      if (!res.ok) return;
      const text = await res.text();
      for (const line of text.split('\n')) {
        const m = line.trim().match(/^(\d{1,3}(?:\.\d{1,3}){3}:\d{1,5})$/);
        if (m && !seen.has(m[1])) {
          seen.add(m[1]);
          items.push(m[1]);
        }
      }
    } catch { /* one dead list source must not block the others */ }
  }));
  freeProxyListsCache = { at: Date.now(), items };
  return items;
}

/** True when the proxy reaches youtubei without a bot-check and gets streams. */
async function proxyPassesYoutube(proxyUrl, videoId) {
  // Free proxies are flaky: two attempts per candidate roughly doubles hit rate.
  for (let attempt = 0; attempt < 2; attempt += 1) {
    try {
      const { ProxyAgent } = require('undici');
      const res = await undiciFetch('https://www.youtube.com/youtubei/v1/player?prettyPrint=false', {
        method: 'POST',
        headers: { 'content-type': 'application/json', 'user-agent': UA },
        body: JSON.stringify({
          context: { client: { hl: 'ru', gl: 'RU', ...YT_CLIENTS[1] } },
          videoId,
        }),
        dispatcher: new ProxyAgent(`http://${proxyUrl}`),
        signal: AbortSignal.timeout(PROXY_TEST_TIMEOUT_MS),
      });
      if (!res.ok) return false;
      const data = await res.json();
      const status = data && data.playabilityStatus && data.playabilityStatus.status;
      if (status === 'OK' && !!data.streamingData) return true;
      return false; // a definite bot-check answer — retrying won't change it
    } catch {
      /* connection-level failure — worth one more try */
    }
  }
  return false;
}

/** First free proxy that passes the youtubei bot-check, cached while alive. */
async function findWorkingFreeProxy(videoId) {
  if (Date.now() - workingProxyCache.at < FREE_PROXY_LIST_TTL_MS && workingProxyCache.url) {
    return { url: workingProxyCache.url, listSize: -1, tried: 0 };
  }
  const list = await fetchFreeProxyLists();
  if (!list.length) return { url: null, listSize: 0, tried: 0 };
  // Shuffle before sampling so we don't always test the same head of the list.
  for (let i = list.length - 1; i > 0; i -= 1) {
    const j = Math.floor(Math.random() * (i + 1));
    [list[i], list[j]] = [list[j], list[i]];
  }
  const step = Math.max(1, Math.floor(list.length / PROXY_MAX_CANDIDATES));
  const candidates = list.filter((_, i) => i % step === 0).slice(0, PROXY_MAX_CANDIDATES);
  // Hard wall-clock budget: free-proxy hunting must not eat the whole resolve
  // timeout — the youtubei retry phase after it needs room too.
  const scan = Promise.all(candidates.map((p) => proxyPassesYoutube(p, videoId)));
  const deadline = new Promise((res) => setTimeout(() => res('deadline'), 35_000));
  const results = await Promise.race([scan, deadline]);
  if (results === 'deadline') return { url: null, listSize: list.length, tried: candidates.length };
  for (let i = 0; i < candidates.length; i += 1) {
    if (results[i]) {
      workingProxyCache = { at: Date.now(), url: candidates[i] };
      return { url: candidates[i], listSize: list.length, tried: candidates.length };
    }
  }
  return { url: null, listSize: list.length, tried: candidates.length };
}

// youtubei через прокси — не гарантия, чтоgooglevideo пустит bytes через тот же
// прокси: большинство бесплатных http-прокси не поддерживают CONNECT до :443.
// Поэтому для ретрансляции ищем отдельного «relay-способного» кандидата range-тестом.
const PROXY_RELAY_TIMEOUT_MS = 6_000;
const RELAY_PROXY_MAX_CANDIDATES = 240;
const RELAY_SCAN_DEADLINE_MS = 40_000;
</parameter>
<function name="edit">
<parameter=file_path>
/other utilities/Sites/TogetherWatch/media.js
let relayProxyCache = { at: 0, url: null };

/** True when the proxy CONNECTs to googlevideo and actually returns bytes. */
async function proxyRelaysBytes(proxyUrl, streamUrl) {
  // Flaky free proxies: two attempts per candidate roughly doubles hit rate.
  for (let attempt = 0; attempt < 2; attempt += 1) {
    try {
      const { ProxyAgent } = require('undici');
      const res = await undiciFetch(streamUrl, {
        headers: { range: 'bytes=0-1000', 'user-agent': UA },
        dispatcher: new ProxyAgent(`http://${proxyUrl}`),
        signal: AbortSignal.timeout(PROXY_RELAY_TIMEOUT_MS),
      });
      if (!res.ok && res.status !== 206) return false; // definite answer — no retry
      const buf = Buffer.from(await res.arrayBuffer());
      return buf.length > 0;
    } catch { /* connection-level failure — worth one more try */ }
  }
  return false;
}

/** First free proxy that can relay real stream bytes, cached while alive. */
async function findRelayCapableProxy(streamUrl, excludeUrl) {
  if (Date.now() - relayProxyCache.at < FREE_PROXY_LIST_TTL_MS && relayProxyCache.url) {
    return relayProxyCache.url;
  }
  const list = await fetchFreeProxyLists();
  if (!list.length) return null;
  // Shuffle so we don't always hammer the same head of the list.
  for (let i = list.length - 1; i > 0; i -= 1) {
    const j = Math.floor(Math.random() * (i + 1));
    [list[i], list[j]] = [list[j], list[i]];
  }
  const candidates = list.filter((p) => p !== excludeUrl).slice(0, RELAY_PROXY_MAX_CANDIDATES);
  // Batched with early exit so a hit in batch 1 doesn't wait for the whole list.
  const deadline = Date.now() + RELAY_SCAN_DEADLINE_MS;
  for (let i = 0; i < candidates.length; i += 24) {
    if (Date.now() > deadline) break;
    const batch = candidates.slice(i, i + 24);
    const results = await Promise.all(batch.map(async (p) => ((await proxyRelaysBytes(p, streamUrl)) ? p : null)));
    const hit = results.find(Boolean);
    if (hit) {
      relayProxyCache = { at: Date.now(), url: hit };
      return hit;
    }
  }
  return null;
}

/** One pass over all InnerTube clients; `dispatcher` routes via a free proxy. */
async function queryYoutubeClients(videoId, dispatcher) {
  const errors = [];
  let data = null;
  const okResponses = []; // OK-ответы без HLS — кандидат на dual-поток
  for (const client of YT_CLIENTS) {
    try {
      let resp;
      const body = JSON.stringify({
        context: { client: { hl: 'ru', gl: 'RU', ...client } },
        videoId,
      });
      try {
        resp = await fetchJson('https://www.youtube.com/youtubei/v1/player?prettyPrint=false', {
          method: 'POST', ua: UA, viaProxy: true, dispatcher, body, timeoutMs: dispatcher ? 8_000 : 6_000,
        });
      } catch (err) {
        // Free proxies are flaky — one retry often lands on a working connection.
        if (!dispatcher) throw err;
        resp = await fetchJson('https://www.youtube.com/youtubei/v1/player?prettyPrint=false', {
          method: 'POST', ua: UA, viaProxy: true, dispatcher, body, timeoutMs: 8_000,
        });
      }
      const status = resp && resp.playabilityStatus && resp.playabilityStatus.status;
      if (status === 'OK' && resp.streamingData && resp.streamingData.hlsManifestUrl) {
        data = resp;
        break;
      }
      if (status === 'OK' && resp.streamingData) {
        okResponses.push(resp);
        // Dual-capable response found — no need to query the remaining clients.
        if (pickAdaptiveStreams(resp)) break;
      }
      errors.push(`${client.clientName}: ${(resp && resp.playabilityStatus && resp.playabilityStatus.reason) || status || 'HLS-поток не найден'}`);
    } catch (err) {
      errors.push(`${client.clientName}: ${err.message}`);
    }
  }
  return { data, okResponses, errors };
}

// Overall hard cap for the whole YouTube resolve chain: every phase already
// has its own budget, but an unbounded hang (DNS blackhole, stuck body read)
// must still surface as stream:error well before the client's 200s timeout.
const RESOLVE_BUDGET_MS = 165_000;

async function resolveYouTube(videoId) {
  const cap = new Promise((_, rej) => {
    const t = setTimeout(() => rej(new Error('YouTube: исчерпан общий лимит разбора (165s)')), RESOLVE_BUDGET_MS);
    if (t.unref) t.unref();
  });
  return Promise.race([resolveYouTubeInner(videoId), cap]);
}

async function resolveYouTubeInner(videoId) {
  const t0 = Date.now();
  const elapsed = () => `${((Date.now() - t0) / 1000).toFixed(0)}s`;
  let { data, okResponses, errors } = await queryYoutubeClients(videoId, null);
  let proxyNote = '';
  let usedProxy = null; // прокси, через который прошёл успешный резолв (для relay)
  const phases = [`direct=${elapsed()}`];
  if (!data && !okResponses.length) {
    // Total bot-check failure (datacenter IP). Try free residential proxies.
    const proxyRes = await findWorkingFreeProxy(videoId);
    phases.push(`proxyScan=${elapsed()}`);
    if (proxyRes.url) {
      const { ProxyAgent } = require('undici');
      const retry = await queryYoutubeClients(videoId, new ProxyAgent(`http://${proxyRes.url}`));
      if (retry.data || retry.okResponses.length) {
        data = retry.data;
        okResponses = retry.okResponses;
        errors = retry.errors;
        proxyNote = ` [free-proxy ${proxyRes.url} — OK]`;
        usedProxy = proxyRes.url;
      } else {
        workingProxyCache = { at: 0, url: null }; // прокси отвалился в бою
        proxyNote = ` [free-proxy ${proxyRes.url} — retry failed]`;
        errors = retry.errors.length ? retry.errors : errors;
      }
    } else if (proxyRes.listSize === 0) {
      proxyNote = ' [free-proxy: списки недоступны]';
    } else {
      proxyNote = ` [free-proxy: 0/${proxyRes.tried} кандидатов прошли YouTube-чек]`;
    }
    phases.push(`retry=${elapsed()}`);
  }
  if (!data) {
    // YouTube больше не отдаёт HLS/DASH для обычных VOD-видео: InnerTube
    // возвращает отдельные video-only и audio-only URL. Пробуем dual-поток.
    for (const resp of okResponses) {
      const dual = pickAdaptiveStreams(resp);
      if (!dual) continue;
      // googlevideo also 403s datacenter IPs: when youtubei resolved through a
      // free proxy, bytes must be relayed through another one that actually
      // supports CONNECT to googlevideo (most free http proxies don't).
      const relayProxy = usedProxy ? await findRelayCapableProxy(dual.videoUrl, usedProxy) : null;
      const token = newToken();
      tokens.set(token, {
        videoUrl: dual.videoUrl,
        audioUrl: dual.audioUrl,
        proxy: relayProxy,
        createdAt: Date.now(),
        lastUsed: Date.now(),
      });
      return {
        kind: 'youtube',
        format: 'dual',
        title: (resp.videoDetails && resp.videoDetails.title) || videoId,
        durationMs: dual.durationMs,
        sourceUrl: `https://www.youtube.com/watch?v=${videoId}`,
        proxyUrl: `/api/hls/${token}/video.mp4`,
        videoProxyUrl: `/api/hls/${token}/video.mp4`,
        audioProxyUrl: `/api/hls/${token}/audio.mp4`,
        relayUsed: !!relayProxy,
      };
    }
    // Every InnerTube client family got bot-checked — fall back to public Piped
    // instances, which resolve streams from their own servers.
    const piped = await resolveYouTubeViaPiped(videoId);
    if (!piped.errors) {
      const sourceUrl = `https://www.youtube.com/watch?v=${videoId}`;
      if (piped.kind === 'mp4') {
        const token = newToken();
        tokens.set(token, { direct: piped.directUrl, proxy: usedProxy, createdAt: Date.now(), lastUsed: Date.now() });
        return {
          kind: 'youtube',
          format: 'mp4',
          title: piped.title,
          durationMs: piped.durationMs,
          sourceUrl,
          proxyUrl: `/api/hls/${token}/stream.mp4`,
        };
      }
      const { token } = await createHlsEntry(piped.manifest, 'https://www.youtube.com/', usedProxy);
      return {
        kind: 'youtube',
        format: 'hls',
        title: piped.title,
        durationMs: piped.durationMs,
        sourceUrl,
        proxyUrl: `/api/hls/${token}/master.m3u8`,
      };
    }
    errors.push(...piped.errors);
    phases.push(`piped=${elapsed()}`);
    throw new Error(`YouTube недоступен${proxyNote} (t=${elapsed()}; фазы: ${phases.join(' ')}; ${errors.join('; ')})`);
  }

  const manifest = data.streamingData.hlsManifestUrl;
  if (!manifest) {
    throw new Error('YouTube: HLS-поток не найден для этого видео');
  }
  const title = (data.videoDetails && data.videoDetails.title) || videoId;

  // Verify + pre-parse the master playlist so the token is ready immediately.
  // Manifest/segments live on googlevideo too — relay needs a CONNECT-capable proxy.
  const manifestProxy = usedProxy ? await findRelayCapableProxy(manifest, usedProxy) : null;
  const { token } = await createHlsEntry(manifest, 'https://www.youtube.com/', manifestProxy);

  return {
    kind: 'youtube',
    format: 'hls',
    title,
    durationMs: Number(data.videoDetails && data.videoDetails.lengthSeconds) > 0
      ? Number(data.videoDetails.lengthSeconds) * 1000
      : 0, // HLS manifests carry no total duration; the client reads it from <video>
    sourceUrl: `https://www.youtube.com/watch?v=${videoId}`,
    proxyUrl: `/api/hls/${token}/master.m3u8`,
  };
}

/** Composite dubbing code used by the client's «Озвучка» select (stable string). */
function dubCompositeCode(it) {
  return `${String(it.voiceType || '')}||${String(it.voiceStudio || '')}`.toLowerCase();
}

function dubLabel(it) {
  const t = String(it.voiceType || '').trim();
  const s = String(it.voiceStudio || '').trim();
  if (t && s) return `${t} — ${s}`;
  return t || s || 'Без озвучки';
}

/**
 * Episode/dubbing catalogue for a yummyani link, so the client can offer
 * «Серия» and «Озвучка» selects. Returns null for non-yummyani links (and
 * {kind:'youtube'} when the link is YouTube — no choices there).
 */
async function getYummyaniMeta(raw) {
  const ani = parseYummyaniUrl(raw);
  if (!ani) {
    if (parseYouTubeUrl(raw)) return { kind: 'youtube', episodes: [], dubs: [] };
    return null;
  }

  let shikimoriId = ani.shikimoriId;
  let animeId = null;
  let title = null;
  if (!shikimoriId && ani.slug) {
    const meta = await fetchJson(`https://api.yani.tv/anime/${encodeURIComponent(ani.slug)}`, { headers: YANI_HEADERS });
    const resp = (meta && meta.response) || {};
    shikimoriId = resp.remote_ids && resp.remote_ids.shikimori_id;
    animeId = resp.anime_id || null;
    title = resp.title || ani.slug;
  }

  // CVH playlist path: episodes + voiceovers in one list.
  if (shikimoriId) {
    try {
      const pl = await fetchJson(`https://plapi.cdnvideohub.com/api/v1/player/sv/playlist?pub=745&id=${encodeURIComponent(shikimoriId)}&aggr=mali&lang=ru`);
      const items = (pl && Array.isArray(pl.items) ? pl.items : []).filter((it) => it && Number(it.episode) > 0);
      if (items.length) {
        const episodes = [...new Set(items.map((it) => Number(it.episode)))].sort((a, b) => a - b);
        const seen = new Map();
        for (const it of items) {
          const code = dubCompositeCode(it);
          if (!seen.has(code)) seen.set(code, { code, label: dubLabel(it) });
        }
        return {
          kind: 'yummyani',
          title: (pl && pl.titleName) || title || ani.slug,
          episodes,
          dubs: [...seen.values()],
          defaultEpisode: ani.episode || episodes[0],
          dubbingSource: 'cvh',
        };
      }
    } catch {
      // fall through to the yummyani videos list
    }
  }

  // Videos-list path (Kodik/Alloha players): episodes from `number`, dubs from data.dubbing.
  if (!animeId) throw new Error('yummyani: не удалось определить список эпизодов для этой ссылки');
  const vlist = await fetchJson(`https://api.yani.tv/anime/${animeId}/videos`, { headers: YANI_HEADERS });
  const vids = (vlist && vlist.response) || [];
  const episodes = [...new Set(vids.map((v) => Number(v.number)).filter((n) => Number.isFinite(n) && n > 0))].sort((a, b) => a - b);
  const seen = new Map();
  for (const v of vids) {
    const d = String((v.data && v.data.dubbing) || '').trim();
    if (!d) continue;
    const key = d.toLowerCase();
    if (!seen.has(key)) seen.set(key, { code: d, label: d });
  }
  return {
    kind: 'yummyani',
    title: title || ani.slug,
    episodes,
    dubs: [...seen.values()],
    defaultEpisode: ani.episode || episodes[0],
    dubbingSource: 'yani',
  };
}

async function resolveYummyani(info, opts = {}) {
  let shikimoriId = info.shikimoriId;
  let title = null;
  // Explicit episode/dubbing from the client's selects win over URL query params.
  const optEpisode = Number(opts.episode) > 0 ? Number(opts.episode) : null;
  const optDubCode = typeof opts.dubbingCode === 'string' ? opts.dubbingCode.trim().toLowerCase() : '';
  let episode = optEpisode != null ? optEpisode : info.episode;
  let dubbingCode = info.dubbingCode;

  let animeId = null; // numeric yummyani anime id (needed for videos-list fallback)
  if (!shikimoriId && info.slug) {
    let meta;
    try {
      meta = await fetchJson(`https://api.yani.tv/anime/${encodeURIComponent(info.slug)}`, { headers: YANI_HEADERS });
    } catch (err) {
      throw new Error(`yummyani: метаданные аниме недоступны (${err.message})`);
    }
    const resp = (meta && meta.response) || {};
    shikimoriId = resp.remote_ids && resp.remote_ids.shikimori_id;
    animeId = resp.anime_id || null;
    title = resp.title || info.slug;

    // catalog/item/<slug>?video_id=N: resolve the exact video through the
    // yummyani videos list (its iframe_url carries episode + dubbing code).
    if (info.videoId) {
      if (!animeId) throw new Error(`yummyani: не найден id аниме «${info.slug}»`);
      let vlist;
      try {
        vlist = await fetchJson(`https://api.yani.tv/anime/${animeId}/videos`, { headers: YANI_HEADERS });
      } catch (err) {
        throw new Error(`yummyani: список видео недоступен (${err.message})`);
      }
      const vids = (vlist && vlist.response) || [];
      const hit = vids.find((v) => Number(v.video_id) === info.videoId);
      if (!hit) throw new Error(`yummyani: видео #${info.videoId} не найдено в списке «${title || info.slug}»`);
      try {
        const iu = new URL(hit.iframe_url);
        const ep = Number(iu.searchParams.get('episode') || '');
        if (optEpisode == null && Number.isFinite(ep) && ep > 0) episode = ep;
        const dc = iu.searchParams.get('dubbing_code');
        if (dc && !optDubCode) dubbingCode = decodeURIComponent(dc).trim();
      } catch {
        // iframe_url unparsable — keep whatever the URL query gave us
      }
      // Some titles play through the Kodik player instead of CVH: resolve
      // that iframe directly instead of hitting an empty CVH playlist.
      if (hit.iframe_url && isKodikUrl(hit.iframe_url)) {
        return resolveKodikStream(hit.iframe_url, {
          title: title || info.slug,
          sourceUrl: `https://ru.yummyani.me/catalog/item/${info.slug}${episode ? `/${episode}` : ''}`,
        });
      }
    }
    if (!shikimoriId) throw new Error(`yummyani: не найден shikimori id для «${info.slug}»`);
  }
  if (!shikimoriId) {
    throw new Error('yummyani: укажите ссылку на аниме или эпизод (anime_id/episode)');
  }

  let playlist;
  try {
    playlist = await fetchJson(
      `https://plapi.cdnvideohub.com/api/v1/player/sv/playlist?pub=745&id=${shikimoriId}&aggr=mali&lang=ru`,
      { headers: CVH_HEADERS }
    );
  } catch (err) {
    throw new Error(`yummyani: плейлист недоступен (${err.message})`);
  }
  const items = (playlist && playlist.items) || [];

  // Titles with no CVH entries at all play through the Kodik player — fall
  // back to scanning the yummyani videos list for a Kodik iframe.
  if (!items.length && !dubbingCode) {
    const fallback = await findKodikVideoFallback({ animeId, episode });
    if (fallback) {
      return resolveKodikStream(fallback.iframe_url, {
        title: title || info.slug,
        sourceUrl: `https://ru.yummyani.me/anime/${info.slug || shikimoriId}`,
      });
    }
    throw new Error('yummyani: нет ни одного озвучения для этого эпизода');
  }

  // Pick the episode's voice: an explicit dubbing code from the client's select
  // matches voiceType/voiceStudio exactly, else fuzzy code match, else first.
  let pool = items;
  if (episode) {
    const byEpisode = items.filter((it) => Number(it.episode) === episode);
    if (byEpisode.length) pool = byEpisode;
  }
  let chosen = pool[0];
  if (optDubCode || dubbingCode) {
    const code = optDubCode || String(dubbingCode).toLowerCase();
    const match = pool.find((it) =>
      dubCompositeCode(it) === code ||
      String(it.voiceType || '').toLowerCase() === code ||
      String(it.voiceStudio || '').toLowerCase() === code ||
      String(it.voiceType || '').toLowerCase().includes(code) ||
      String(it.voiceStudio || '').toLowerCase().includes(code)
    );
    if (match) chosen = match;
  }

  let video;
  try {
    video = await fetchJson(
      `https://plapi.cdnvideohub.com/api/v1/player/sv/video/${chosen.vkId}`,
      { headers: CVH_HEADERS }
    );
  } catch (err) {
    throw new Error(`yummyani: видео эпизода недоступно (${err.message})`);
  }
  const hlsUrl = video.sources && video.sources.hlsUrl;
  if (!hlsUrl) throw new Error('yummyani: HLS-поток не найден для этого эпизода');

  // CVH edge hosts flake on connect (observed connect timeouts to *.okcdn.ru,
  // sometimes across many consecutive attempts — same URL succeeds moments
  // later). Retry with growing backoff so a transient bad edge route does not
  // kill the whole resolve.
  let masterText = null;
  let lastErr = null;
  const MASTER_ATTEMPTS = 4;
  for (let attempt = 0; attempt < MASTER_ATTEMPTS && masterText === null; attempt++) {
    try {
      masterText = await fetchText(hlsUrl, CVH_HEADERS);
    } catch (err) {
      lastErr = err;
      if (attempt < MASTER_ATTEMPTS - 1) {
        await new Promise((r) => setTimeout(r, 400 * (attempt + 1)));
      }
    }
  }
  if (masterText === null) throw new Error(`yummyani: HLS-поток недоступен (${lastErr && lastErr.message})`);
  const token = newToken();
  const entry = {
    upstreamMaster: hlsUrl,
    masterText,
    variants: [],
    segments: new Map(),
    keys: new Map(),
    createdAt: Date.now(),
    lastUsed: Date.now(),
  };
  tokens.set(token, entry);
  rewriteMasterPlaylist(masterText, hlsUrl, token, entry);

  const durationSec = Number(video.duration);
  return {
    kind: 'yummyani',
    title: title || `${chosen.voiceStudio || chosen.voiceType || 'Yummyani'} — эп. ${chosen.episode ?? episode ?? '?'}`,
    durationMs: Number.isFinite(durationSec) && durationSec > 0 ? durationSec * 1000 : 0,
    sourceUrl: `https://ru.yummyani.me/anime/${info.slug || shikimoriId}`,
    proxyUrl: `/api/hls/${token}/master.m3u8`,
  };
}

/**
 * Resolve any supported link to a proxied HLS stream (or direct MP4).
 * opts: { episode, dubbingCode } — explicit choices from the client's selects.
 * Throws Error with a user-facing Russian message on failure.
 */
async function resolveMediaUrl(raw, opts = {}) {
  const ytId = parseYouTubeUrl(raw);
  if (ytId) return resolveYouTube(ytId);
  const ani = parseYummyaniUrl(raw);
  if (ani) return resolveYummyani(ani, opts);
  throw new Error('Не поддерживаемая ссылка. Допустимы YouTube (watch/youtu.be/shorts) и ru.yummyani.me.');
}

/* ------------------------------------------------------------------ */
/* HTTP proxy router                                                   */
/* ------------------------------------------------------------------ */

/** Relay an upstream fetch result into the Express response (Range + backpressure). */
async function relayUpstream(upstream, res) {
  const headers = {};
  for (const h of ['content-type', 'content-length', 'content-range', 'accept-ranges', 'cache-control']) {
    const v = upstream.headers.get(h);
    if (v) headers[h] = v;
  }
  res.status(upstream.status);
  res.set(headers);
  if (!upstream.body) return res.end();
  // Node fetch body is a web ReadableStream; pump it into the Express response.
  const reader = upstream.body.getReader();
  for (;;) {
    const { done, value } = await reader.read();
    if (done) break;
    if (!res.write(Buffer.from(value))) {
      await new Promise((r) => res.once('drain', r));
    }
  }
  res.end();
}

/** Express router serving /api/hls/:token/{master.m3u8, stream.mp4, v/:n.m3u8, s|k/:name}. */
function createHlsProxyRouter() {
  const router = express.Router();

  // Direct MP4 passthrough (Piped fallback when YouTube has no HLS manifest).
  router.get('/:token/stream.mp4', async (req, res) => {
    const entry = touch(req.params.token);
    if (!entry || !entry.direct) return res.status(404).send('Unknown or expired stream token');
    try {
      const dispatcher = entry.proxy ? proxyDispatcherFor(entry.proxy) : null;
      const upstream = await fetchUpstreamRetry(entry.direct, { range: req.headers.range, ua: UA, viaProxy: !!dispatcher, dispatcher });
      await relayUpstream(upstream, res);
    } catch (err) {
      if (!res.headersSent) res.status(502).json({ error: `stream fetch failed: ${err.message}` });
      else res.end();
    }
  });

  // Dual-stream YouTube fallback: InnerTube returns separate video-only and
  // audio-only URLs; relay each part with Range support like the MP4 route.
  const relayAdaptive = (pickUrl) => async (req, res) => {
    const entry = touch(req.params.token);
    const url = entry && pickUrl(entry);
    if (!url) return res.status(404).send('Unknown or expired stream token');
    try {
      const dispatcher = entry.proxy ? proxyDispatcherFor(entry.proxy) : null;
      const upstream = await fetchUpstreamRetry(url, { range: req.headers.range, ua: UA, viaProxy: !!dispatcher, dispatcher });
      await relayUpstream(upstream, res);
    } catch (err) {
      if (!res.headersSent) res.status(502).json({ error: `stream fetch failed: ${err.message}` });
      else res.end();
    }
  };
  router.get('/:token/video.mp4', relayAdaptive((entry) => entry.videoUrl));
  router.get('/:token/audio.mp4', relayAdaptive((entry) => entry.audioUrl));

  // Master playlist: cached at resolve time, rewritten on every request so the
  // token mapping stays stable even if the client asks again.
  router.get('/:token/master.m3u8', (req, res) => {
    const entry = touch(req.params.token);
    if (!entry) return res.status(404).send('Unknown or expired stream token');
    try {
      const text = entry.prebuilt
        ? entry.masterText
        : rewriteMasterPlaylist(entry.masterText, entry.upstreamMaster, req.params.token, entry);
      res.type('application/vnd.apple.mpegurl').send(text);
    } catch (err) {
      res.status(502).json({ error: err.message });
    }
  });

  // Variant playlists: fetched upstream on demand, segments/keys rewritten.
  router.get('/:token/v/:file', async (req, res) => {
    const entry = touch(req.params.token);
    if (!entry) return res.status(404).send('Unknown or expired stream token');
    const m = /^(\d+)\.m3u8$/.exec(req.params.file);
    if (!m) return res.status(400).send('Bad variant name');
    const idx = Number(m[1]);
    const abs = entry.variants[idx];
    if (!abs) return res.status(404).send('Unknown variant');
    try {
      const dispatcher = entry.proxy ? proxyDispatcherFor(entry.proxy) : null;
      const up = await fetchUpstreamRetry(abs, { ua: entry.ua || UA, referer: entry.upstreamMaster, viaProxy: !!dispatcher, dispatcher });
      if (!up.ok) throw new Error(`upstream ${up.status}`);
      const text = await up.text();
      const rewritten = rewriteVariantPlaylist(text, abs, req.params.token, entry);
      res.type('application/vnd.apple.mpegurl').send(rewritten);
    } catch (err) {
      res.status(502).json({ error: `variant fetch failed: ${err.message}` });
    }
  });

  // Segments and keys: transparent passthrough with Range forwarding.
  router.get('/:token/:kind/:name', async (req, res) => {
    const entry = touch(req.params.token);
    if (!entry) return res.status(404).send('Unknown or expired stream token');
    const { kind, name } = req.params;
    let abs = null;
    if (kind === 's') abs = [...entry.segments.keys()].find((k) => entry.segments.get(k) === name);
    else if (kind === 'k') abs = [...entry.keys.keys()].find((k) => entry.keys.get(k) === name);
    if (!abs) return res.status(404).send('Unknown segment');
    try {
      const dispatcher = entry.proxy ? proxyDispatcherFor(entry.proxy) : null;
      const upstream = await fetchUpstreamRetry(abs, {
        range: req.headers.range,
        referer: entry.upstreamMaster,
        ua: entry.ua || UA,
        viaProxy: !!dispatcher,
        dispatcher,
      });
      await relayUpstream(upstream, res);
    } catch (err) {
      if (!res.headersSent) res.status(502).json({ error: `segment fetch failed: ${err.message}` });
      else res.end();
    }
  });

  return router;
}

module.exports = {
  resolveMediaUrl,
  getYummyaniMeta,
  createHlsProxyRouter,
  // Pure helpers exported for unit tests:
  parseYouTubeUrl,
  parseYummyaniUrl,
  rewriteMasterPlaylist,
  rewriteVariantPlaylist,
  _tokens: tokens,
};