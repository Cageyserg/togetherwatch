/**
 * media.js — remote video sources for TogetherWatch.
 *
 * Resolves YouTube and ru.yummyani.me links to an HLS stream and exposes it
 * through a same-origin proxy, because:
 *   - the page CSP allows only `media-src 'self' blob:` (no external media),
 *   - YouTube is blocked for end users in Russia while the render server is
 *     not — the server fetches the stream and relays it to every client.
 *
 * Flow: resolveMediaUrl(raw) → { kind, title, durationMs, sourceUrl, proxyUrl }
 *   proxyUrl = /api/hls/<token>/master.m3u8 — the browser (hls.js) loads it,
 *   variants and segments are fetched upstream by this server and rewritten
 *   to same-origin URLs under the same token.
 */
'use strict';

const crypto = require('crypto');
const express = require('express');

const UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36';
const FETCH_TIMEOUT_MS = 20_000;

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
  const res = await fetch(url, {
    method: opts.method || 'GET',
    headers,
    body: opts.body,
    redirect: 'follow',
    signal: AbortSignal.timeout(FETCH_TIMEOUT_MS),
  });
  return res;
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

async function resolveYouTube(videoId) {
  let data;
  try {
    data = await fetchJson('https://www.youtube.com/youtubei/v1/player?prettyPrint=false', {
      method: 'POST',
      ua: UA,
      body: JSON.stringify({
        context: {
          client: {
            clientName: 'IOS',
            clientVersion: '21.03.1',
            deviceModel: 'iPhone14,3',
            hl: 'ru',
          },
        },
        videoId,
      }),
    });
  } catch (err) {
    throw new Error(`YouTube недоступен: ${err.message}`);
  }

  const status = data && data.playabilityStatus && data.playabilityStatus.status;
  if (status !== 'OK') {
    const reason = (data && data.playabilityStatus && data.playabilityStatus.reason) || status || 'unknown';
    throw new Error(`YouTube: видео недоступно (${reason})`);
  }

  const manifest = data.streamingData && data.streamingData.hlsManifestUrl;
  if (!manifest) {
    throw new Error('YouTube: HLS-поток не найден для этого видео');
  }
  const title = (data.videoDetails && data.videoDetails.title) || videoId;

  // Verify + pre-parse the master playlist so the token is ready immediately.
  const masterText = await fetchText(manifest, { referer: 'https://www.youtube.com/' });
  const token = newToken();
  const entry = {
    upstreamMaster: manifest,
    masterText,
    variants: [],
    segments: new Map(),
    keys: new Map(),
    createdAt: Date.now(),
    lastUsed: Date.now(),
  };
  tokens.set(token, entry);
  rewriteMasterPlaylist(masterText, manifest, token, entry);

  return {
    kind: 'youtube',
    title,
    durationMs: Number(data.videoDetails && data.videoDetails.lengthSeconds) > 0
      ? Number(data.videoDetails.lengthSeconds) * 1000
      : 0, // HLS manifests carry no total duration; the client reads it from <video>
    sourceUrl: `https://www.youtube.com/watch?v=${videoId}`,
    proxyUrl: `/api/hls/${token}/master.m3u8`,
  };
}

async function resolveYummyani(info) {
  let shikimoriId = info.shikimoriId;
  let title = null;
  let episode = info.episode;
  let dubbingCode = info.dubbingCode;

  if (!shikimoriId && info.slug) {
    let meta;
    try {
      meta = await fetchJson(`https://api.yani.tv/anime/${encodeURIComponent(info.slug)}`, { headers: YANI_HEADERS });
    } catch (err) {
      throw new Error(`yummyani: метаданные аниме недоступны (${err.message})`);
    }
    const resp = (meta && meta.response) || {};
    shikimoriId = resp.remote_ids && resp.remote_ids.shikimori_id;
    title = resp.title || info.slug;

    // catalog/item/<slug>?video_id=N: resolve the exact video through the
    // yummyani videos list (its iframe_url carries episode + dubbing code).
    if (info.videoId) {
      const animeId = resp.anime_id;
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
        if (Number.isFinite(ep) && ep > 0) episode = ep;
        const dc = iu.searchParams.get('dubbing_code');
        if (dc) dubbingCode = decodeURIComponent(dc).trim();
      } catch {
        // iframe_url unparsable — keep whatever the URL query gave us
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
  if (!items.length) throw new Error('yummyani: нет ни одного озвучения для этого эпизода');

  // Pick the episode's voice: match dubbing code against voiceType/voiceStudio,
  // else fall back to the first item of the requested episode (or overall first).
  let pool = items;
  if (episode) {
    const byEpisode = items.filter((it) => Number(it.episode) === episode);
    if (byEpisode.length) pool = byEpisode;
  }
  let chosen = pool[0];
  if (dubbingCode) {
    const code = dubbingCode.toLowerCase();
    const match = pool.find((it) =>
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

  const masterText = await fetchText(hlsUrl, CVH_HEADERS);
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
 * Resolve any supported link to a proxied HLS stream.
 * Throws Error with a user-facing Russian message on failure.
 */
async function resolveMediaUrl(raw) {
  const ytId = parseYouTubeUrl(raw);
  if (ytId) return resolveYouTube(ytId);
  const ani = parseYummyaniUrl(raw);
  if (ani) return resolveYummyani(ani);
  throw new Error('Не поддерживаемая ссылка. Допустимы YouTube (watch/youtu.be/shorts) и ru.yummyani.me.');
}

/* ------------------------------------------------------------------ */
/* HTTP proxy router                                                   */
/* ------------------------------------------------------------------ */

/** Express router serving /api/hls/:token/{master.m3u8, v/:n.m3u8, s|k/:name}. */
function createHlsProxyRouter() {
  const router = express.Router();

  // Master playlist: cached at resolve time, rewritten on every request so the
  // token mapping stays stable even if the client asks again.
  router.get('/:token/master.m3u8', (req, res) => {
    const entry = touch(req.params.token);
    if (!entry) return res.status(404).send('Unknown or expired stream token');
    try {
      const text = rewriteMasterPlaylist(entry.masterText, entry.upstreamMaster, req.params.token, entry);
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
      const text = await fetchText(abs, { referer: entry.upstreamMaster });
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
      const upstream = await fetchUpstream(abs, {
        range: req.headers.range,
        referer: entry.upstreamMaster,
      });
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
      const pump = async () => {
        try {
          for (;;) {
            const { done, value } = await reader.read();
            if (done) break;
            if (!res.write(Buffer.from(value))) {
              await new Promise((r) => res.once('drain', r));
            }
          }
          res.end();
        } catch {
          res.end();
        }
      };
      pump();
    } catch (err) {
      if (!res.headersSent) res.status(502).json({ error: `segment fetch failed: ${err.message}` });
      else res.end();
    }
  });

  return router;
}

module.exports = {
  resolveMediaUrl,
  createHlsProxyRouter,
  // Pure helpers exported for unit tests:
  parseYouTubeUrl,
  parseYummyaniUrl,
  rewriteMasterPlaylist,
  rewriteVariantPlaylist,
  _tokens: tokens,
};