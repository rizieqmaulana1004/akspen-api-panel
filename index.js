'use strict';

// Panel Pterodactyl egg ini tidak menyediakan variable custom,
// jadi baca file .env sederhana bila ada. Environment proses
// tetap menang atas file.
try {
  const fs = require('node:fs');
  const path = require('node:path');
  const envPath = path.join(__dirname, '.env');
  if (fs.existsSync(envPath)) {
    for (const line of fs.readFileSync(envPath, 'utf8').split(/\r?\n/)) {
      const trimmed = line.trim();
      if (!trimmed || trimmed.startsWith('#')) continue;
      const eq = trimmed.indexOf('=');
      if (eq < 1) continue;
      const key = trimmed.slice(0, eq).trim();
      let value = trimmed.slice(eq + 1).trim();
      if ((value.startsWith('"') && value.endsWith('"')) || (value.startsWith("'") && value.endsWith("'"))) {
        value = value.slice(1, -1);
      }
      if (!(key in process.env)) process.env[key] = value;
    }
  }
} catch {}

// AKSPEN API Panel — server Node ringan TANPA dependency.
// Startup persis: node index.js (Pterodactyl).
//
// ARSITEKTUR (wajib): panel ini HANYA untuk kamus, dataset
// bahasa, indeks pencarian, cache data publik/dataset, dan
// worker berat non-sensitif. API penting — AI, auth, analisis
// admin, data member — tetap di VPS utama lokal. Di sini TIDAK
// boleh ada API key AI, data member, atau endpoint yang
// menerima naskah pribadi; cache dibatasi namespace dataset
// publik (namespace key di /v1/cache-entries). API_TOKEN hanya
// token backend utama -> panel, bukan secret AI.
//
// Route (versioned, resource plural, tanpa verb di path):
//   GET    /health | /v1/health    publik, cek hidup + isi dataset
//   GET    /v1/entries?q=&type=&limit=&offset=
//                                  cari/jelajah entri dataset
//   GET    /v1/entries/{type}/{term}
//                                  lookup persis satu entri
//   GET    /v1/sources?q=&category=&status=&limit=&offset=
//                                  registry sumber data terbuka
//   GET    /v1/sources/{id}        satu sumber (URL audit admin;
//                                  backend saring sebelum member)
//   GET    /v1/cache-entries/{key}
//   PUT    /v1/cache-entries/{key} {value, ttl_seconds?}
//   DELETE /v1/cache-entries/{key}
// Error selalu {ok:false, error:{code, message}}.
//
// Env (lihat README.md / .env.example):
//   SERVER_PORT|PORT  port listen (Pterodactyl mengisi SERVER_PORT)
//   API_TOKEN         opsional; bila diisi, /v1/* wajib
//                     Authorization: Bearer <token> atau X-API-Token
//                     (berlaku untuk /v1/* selain health)
//   CORS_ORIGINS      daftar origin dipisah koma (kosong = tanpa CORS)
//   RATE_LIMIT_PER_MIN batas request per IP per menit (default 120)
//   MAX_BODY_BYTES    batas body PUT (default 16384, maks 65536)
//   CACHE_MAX_ENTRIES batas entri cache (default 500, maks 5000)
//   TRUST_PROXY       "1" bila di belakang proxy tepercaya (X-Forwarded-For)

const http = require('node:http');
const crypto = require('node:crypto');
const { ENTRIES: SEED_ENTRIES, TYPES: SEED_TYPES, SOURCES } = require('./data');
const { loadStore } = require('./store');

const VERSION = '2.1.0';
const startedAt = new Date().toISOString();

function clampInt(raw, fallback, min, max) {
  const n = Number.parseInt(String(raw ?? ''), 10);
  if (!Number.isFinite(n)) return fallback;
  return Math.min(max, Math.max(min, n));
}

function parseOrigins(raw) {
  const out = new Set();
  for (const part of String(raw || '').split(',')) {
    const origin = part.trim().replace(/\/+$/, '');
    if (!origin || origin === '*') continue; // wildcard tidak diterima
    try {
      const u = new URL(origin);
      if ((u.protocol === 'http:' || u.protocol === 'https:') &&
          u.origin === origin) {
        out.add(origin);
      }
    } catch { /* origin tidak sah diabaikan */ }
  }
  return out;
}

// API_KEYS: kunci berscope, format dipisah koma
//   nama:token:scope1|scope2
// Scope: entries:read, sources:read, cache:read, cache:write.
// API_TOKEN lama tetap jalan sebagai kunci scope penuh (*)
// supaya deploy existing tidak pecah.
const KNOWN_SCOPES = ['entries:read', 'sources:read',
  'cache:read', 'cache:write'];

function parseApiKeys(raw, legacyToken) {
  const keys = [];
  for (const part of String(raw || '').split(',')) {
    const bits = part.trim().split(':');
    if (bits.length < 3) continue;
    const name = bits[0].trim().slice(0, 40);
    const token = bits.slice(1, -1).join(':').trim();
    const scopes = bits[bits.length - 1].split('|')
      .map((x) => x.trim())
      .filter((x) => x === '*' || KNOWN_SCOPES.includes(x));
    if (name && token && scopes.length) keys.push({ name, token, scopes });
  }
  if (legacyToken) {
    keys.push({ name: 'legacy', token: legacyToken, scopes: ['*'] });
  }
  return keys;
}

function configFromEnv(env = process.env) {
  const token = String(env.API_TOKEN || '').trim();
  return {
    port: clampInt(env.SERVER_PORT || env.PORT, 25569, 1, 65535),
    token,
    apiKeys: parseApiKeys(env.API_KEYS, token),
    corsOrigins: parseOrigins(env.CORS_ORIGINS),
    rateLimitPerMin: clampInt(env.RATE_LIMIT_PER_MIN, 120, 1, 100000),
    maxBodyBytes: clampInt(env.MAX_BODY_BYTES, 16384, 256, 65536),
    cacheMaxEntries: clampInt(env.CACHE_MAX_ENTRIES, 500, 1, 5000),
    trustProxy: String(env.TRUST_PROXY || '') === '1',
    // Kill switch awal dari env: daftar source_id dipisah koma.
    killedSources: String(env.KILLED_SOURCES || '')
      .split(',').map((x) => x.trim()).filter(Boolean),
  };
}

function normalize(text) {
  return String(text || '')
    .toLowerCase()
    .normalize('NFD')
    .replace(/[̀-ͯ]/g, '')
    .trim()
    .replace(/\s+/g, ' ');
}

// Dataset = seed ringkas data.js + hasil ingest besar
// data-store/*.ndjson (ingest.mjs narik sumber berlisensi).
// Indeks dibangun ulang tiap reload sesudah ingest selesai;
// haystack dibatasi supaya ratusan ribu entri tetap ringan.
let ENTRIES = SEED_ENTRIES;
let TYPES = SEED_TYPES;
let INDEX = [];
let MANIFEST = null;

function rebuildIndex() {
  const store = loadStore();
  MANIFEST = store.manifest;
  ENTRIES = SEED_ENTRIES.concat(store.entries);
  TYPES = [...new Set(ENTRIES.map((e) => e.type))];
  INDEX = ENTRIES.map((entry) => ({
    entry,
    term: normalize(entry.term),
    haystack: normalize(
      `${entry.term} ${String(entry.meaning || '').slice(0, 200)}`),
  }));
}
rebuildIndex();

// Jarak edit terbatas (fuzzy): typo 1-2 huruf tetap ketemu,
// mis. "senjaa" -> "senja". Hanya untuk kata >= 4 huruf dan
// skornya di bawah cocok substring supaya urutan tetap waras.
function editDistance(a, b, max) {
  if (Math.abs(a.length - b.length) > max) return max + 1;
  let prev = Array.from({ length: b.length + 1 }, (_, i) => i);
  for (let i = 1; i <= a.length; i++) {
    const cur = [i];
    let rowMin = i;
    for (let j = 1; j <= b.length; j++) {
      cur[j] = Math.min(prev[j] + 1, cur[j - 1] + 1,
        prev[j - 1] + (a[i - 1] === b[j - 1] ? 0 : 1));
      rowMin = Math.min(rowMin, cur[j]);
    }
    if (rowMin > max) return max + 1;
    prev = cur;
  }
  return prev[b.length];
}

function fuzzyScore(needle, term) {
  if (needle.length < 4) return -1;
  const max = needle.length >= 8 ? 2 : 1;
  let best = max + 1;
  for (const word of term.split(' ')) {
    best = Math.min(best, editDistance(needle, word, max));
  }
  best = Math.min(best, editDistance(needle, term, max));
  return best <= max ? 20 - best * 5 : -1;
}

function searchAll(q, type, fuzzy = true, killed = null) {
  const needle = normalize(q);
  const scored = [];
  for (const item of INDEX) {
    if (killed && killed.has(item.entry.source_id)) continue;
    if (type !== 'all' && item.entry.type !== type) continue;
    if (!needle) {
      scored.push({ entry: item.entry, score: 0 });
      continue;
    }
    let score = -1;
    if (item.term === needle) score = 100;
    else if (item.term.startsWith(needle)) score = 80;
    else if (item.term.includes(needle)) score = 60;
    else if (item.haystack.includes(needle)) score = 30;
    else if (fuzzy) score = fuzzyScore(needle, item.term);
    if (score >= 0) scored.push({ entry: item.entry, score });
  }
  scored.sort((a, b) =>
    b.score - a.score || a.entry.term.localeCompare(b.entry.term, 'id'));
  return scored.map((s) => s.entry);
}

function searchEntries(q, type, limit) {
  return searchAll(q, type).slice(0, limit);
}

function datasetCounts() {
  const counts = {};
  for (const type of TYPES) counts[type] = 0;
  for (const entry of ENTRIES) counts[entry.type] += 1;
  return counts;
}

function tokenMatches(provided, expected) {
  if (!provided || !expected) return false;
  const a = crypto.createHash('sha256').update(provided).digest();
  const b = crypto.createHash('sha256').update(expected).digest();
  return crypto.timingSafeEqual(a, b);
}

// --- Ingest dataset besar (child process ingest.mjs) ---
let ingestChild = null;
let lastIngest = null;
function startIngest() {
  if (ingestChild) return false;
  const { spawn } = require('node:child_process');
  const startedAt = new Date().toISOString();
  ingestChild = spawn(process.execPath,
    [require('node:path').join(__dirname, 'ingest.mjs')],
    { stdio: ['ignore', 'pipe', 'pipe'], env: process.env });
  let tail = '';
  const collect = (chunk) => {
    tail = (tail + chunk.toString()).slice(-4000);
  };
  ingestChild.stdout.on('data', collect);
  ingestChild.stderr.on('data', collect);
  ingestChild.on('close', (code) => {
    lastIngest = {
      started_at: startedAt, finished_at: new Date().toISOString(),
      exit_code: code, log_tail: tail,
    };
    ingestChild = null;
    if (code === 0) rebuildIndex();
  });
  ingestChild.on('error', (err) => {
    lastIngest = {
      started_at: startedAt, finished_at: new Date().toISOString(),
      exit_code: -1, log_tail: String(err),
    };
    ingestChild = null;
  });
  return true;
}

function createServer(options = {}) {
  const cfg = { ...configFromEnv(), ...options };
  if (options.token && !options.apiKeys) {
    cfg.apiKeys = parseApiKeys('', options.token);
  }
  if (!(cfg.corsOrigins instanceof Set)) {
    cfg.corsOrigins = parseOrigins(cfg.corsOrigins);
  }
  const cache = new Map(); // key -> {value, expiresAt}
  // Kill switch per dataset/sumber (in-memory; KILLED_SOURCES
  // env buat keadaan awal sesudah restart). Entri ber-source_id
  // terbunuh berhenti disajikan seketika.
  const killedSources = new Set(cfg.killedSources || []);
  const buckets = new Map(); // ip -> {count, resetAt}

  const sweeper = setInterval(() => {
    const now = Date.now();
    for (const [key, item] of cache) {
      if (item.expiresAt <= now) cache.delete(key);
    }
    for (const [ip, bucket] of buckets) {
      if (bucket.resetAt <= now) buckets.delete(ip);
    }
  }, 60_000);
  sweeper.unref();

  function sendJson(res, status, body, extraHeaders = {}) {
    const payload = JSON.stringify(body);
    res.writeHead(status, {
      'content-type': 'application/json; charset=utf-8',
      'cache-control': 'no-store',
      'x-content-type-options': 'nosniff',
      'referrer-policy': 'no-referrer',
      ...extraHeaders,
    });
    res.end(payload);
  }

  // Pola error tunggal panel: {ok:false, error:{code,message}}.
  function sendError(res, status, code, message, extra = {}, fields = {}) {
    return sendJson(res, status,
      { ok: false, error: { code, message }, ...fields }, extra);
  }

  function clientIp(req) {
    if (cfg.trustProxy) {
      const forwarded = String(req.headers['x-forwarded-for'] || '')
        .split(',')[0].trim();
      if (forwarded) return forwarded;
    }
    return req.socket.remoteAddress || 'unknown';
  }

  function rateLimited(req, keyName = '') {
    const now = Date.now();
    const ip = (keyName ? keyName + '@' : '') + clientIp(req);
    let bucket = buckets.get(ip);
    if (!bucket || bucket.resetAt <= now) {
      if (buckets.size >= 10000) buckets.clear();
      bucket = { count: 0, resetAt: now + 60_000 };
      buckets.set(ip, bucket);
    }
    bucket.count += 1;
    if (bucket.count > cfg.rateLimitPerMin) {
      return Math.max(1, Math.ceil((bucket.resetAt - now) / 1000));
    }
    return 0;
  }

  function corsHeaders(req) {
    const origin = req.headers.origin;
    if (!origin || !cfg.corsOrigins.has(origin)) return null;
    return {
      'access-control-allow-origin': origin,
      'access-control-allow-methods': 'GET, PUT, DELETE, OPTIONS',
      'access-control-allow-headers':
        'Authorization, Content-Type, X-API-Token',
      'access-control-max-age': '600',
      vary: 'Origin',
    };
  }

  function apiKeyFor(req) {
    const auth = String(req.headers.authorization || '');
    const bearer = auth.toLowerCase().startsWith('bearer ')
      ? auth.slice(7).trim() : '';
    const provided = bearer || String(req.headers['x-api-token'] || '').trim();
    if (!provided) return null;
    for (const key of cfg.apiKeys || []) {
      if (tokenMatches(provided, key.token)) return key;
    }
    return null;
  }

  function hasScope(key, scope) {
    return Boolean(key) &&
      (key.scopes.includes('*') || key.scopes.includes(scope));
  }

  function readBody(req) {
    return new Promise((resolve, reject) => {
      const chunks = [];
      let size = 0;
      let tooLarge = false;
      req.on('data', (chunk) => {
        size += chunk.length;
        if (size > cfg.maxBodyBytes) {
          // Buang sisanya tapi tetap drain secukupnya supaya
          // respons 413 sampai ke klien; banjir jauh di atas
          // batas diputus paksa.
          tooLarge = true;
          chunks.length = 0;
          if (size > cfg.maxBodyBytes * 8 + 65536) req.destroy();
          return;
        }
        chunks.push(chunk);
      });
      req.on('end', () => {
        if (tooLarge) {
          reject(Object.assign(new Error('body_too_large'), { status: 413 }));
        } else {
          resolve(Buffer.concat(chunks).toString('utf8'));
        }
      });
      req.on('error', reject);
    });
  }

  function parseType(raw) {
    const type = String(raw || 'all').toLowerCase();
    return type === 'all' || TYPES.includes(type) ? type : null;
  }

  const server = http.createServer(async (req, res) => {
    const cors = corsHeaders(req);
    const extra = cors || {};
    try {
      const url = new URL(req.url || '/', 'http://localhost');
      const path = url.pathname.replace(/\/+$/, '') || '/';
      const segments = path.split('/').filter(Boolean)
        .map((part) => decodeURIComponent(part));

      if (req.method === 'OPTIONS') {
        if (req.headers.origin && !cors) {
          return sendError(res, 403, 'cors_forbidden',
            'Origin tidak diizinkan.');
        }
        res.writeHead(204, extra);
        return res.end();
      }

      const apiKey = apiKeyFor(req);
      const retryAfter = rateLimited(req, apiKey?.name || '');
      const rateHeaders = {
        'x-ratelimit-limit': String(cfg.rateLimitPerMin),
        'x-api-version': 'v1',
      };
      if (retryAfter > 0) {
        return sendError(res, 429, 'rate_limited',
          'Terlalu banyak request. Coba lagi sebentar lagi.',
          { ...extra, ...rateHeaders, 'retry-after': String(retryAfter) },
          { retry_after_seconds: retryAfter });
      }
      Object.assign(extra, rateHeaders);

      // Health publik: /health (cek panel) + /v1/health (kanonis).
      if (path === '/' || path === '/health' || path === '/v1/health') {
        if (req.method !== 'GET') {
          return sendError(res, 405, 'method_not_allowed',
            'Method tidak diizinkan untuk route ini.', extra);
        }
        return sendJson(res, 200, {
          ok: true,
          service: 'AKSPEN API',
          version: VERSION,
          started_at: startedAt,
          uptime_seconds: Math.floor(process.uptime()),
          auth_required: (cfg.apiKeys || []).length > 0,
          api_version: 'v1',
          datasets: datasetCounts(),
          total_entries: ENTRIES.length,
          ingest: MANIFEST ? {
            finished_at: MANIFEST.finished_at || null,
            total: MANIFEST.total || 0,
            per_source: MANIFEST.per_source || {},
          } : null,
          ingest_running: Boolean(ingestChild),
          sources: SOURCES.length,
          cache_entries: cache.size,
          killed_sources: [...killedSources],
        }, extra);
      }

      if (segments[0] !== 'v1') {
        return sendError(res, 404, 'not_found',
          'Route tidak ditemukan.', extra);
      }
      const authRequired = (cfg.apiKeys || []).length > 0;
      if (authRequired && !apiKey) {
        return sendError(res, 401, 'unauthorized',
          'Token API tidak ada atau tidak sah.',
          { ...extra, 'www-authenticate': 'Bearer' });
      }
      // Scope per resource: kunci baca dataset tidak bisa
      // menulis cache, dst. Tanpa kunci terkonfigurasi panel
      // terbuka seperti sebelumnya (dev/lokal).
      const needScope = segments[1] === 'ingest-jobs'
          ? (req.method === 'GET' ? 'entries:read' : 'cache:write')
        : segments[1] === 'killed-sources'
          ? (req.method === 'GET' ? 'entries:read' : 'cache:write')
        : segments[1] === 'entries' ? 'entries:read'
        : segments[1] === 'sources' ? 'sources:read'
        : segments[1] === 'cache-entries'
          ? (req.method === 'GET' ? 'cache:read' : 'cache:write')
          : null;
      if (authRequired && needScope && !hasScope(apiKey, needScope)) {
        return sendError(res, 403, 'insufficient_scope',
          'Kunci API tidak punya scope untuk route ini.', extra,
          { required_scope: needScope });
      }
      const cacheControl = authRequired
        ? 'private, max-age=60' : 'public, max-age=60';

      // GET /v1/entries?q=&type=&limit=&offset=
      // Koleksi entri: q terisi = pencarian, kosong = jelajah.
      if (segments.length === 2 && segments[1] === 'entries') {
        if (req.method !== 'GET') {
          return sendError(res, 405, 'method_not_allowed',
            'Method tidak diizinkan untuk route ini.', extra);
        }
        const q = String(url.searchParams.get('q') || '').slice(0, 100);
        const type = parseType(url.searchParams.get('type'));
        if (!type) {
          return sendError(res, 400, 'invalid_type',
            'Jenis entri tidak dikenal.', extra,
            { types: ['all', ...TYPES] });
        }
        const limit = clampInt(url.searchParams.get('limit'), 20, 1, 50);
        const offset = clampInt(url.searchParams.get('offset'), 0, 0, 100000);
        const fuzzy = url.searchParams.get('fuzzy') !== '0';
        const all = searchAll(q, type, fuzzy, killedSources);
        const results = all.slice(offset, offset + limit);
        const nextOffset = offset + results.length;
        return sendJson(res, 200, {
          ok: true, query: q, type, total: all.length,
          count: results.length, offset, limit,
          has_more: nextOffset < all.length,
          next_offset: nextOffset < all.length ? nextOffset : null,
          results,
        }, { ...extra, 'cache-control': cacheControl });
      }

      // GET /v1/entries/{type}/{term} — lookup persis satu entri.
      if (segments.length === 4 && segments[1] === 'entries') {
        if (req.method !== 'GET') {
          return sendError(res, 405, 'method_not_allowed',
            'Method tidak diizinkan untuk route ini.', extra);
        }
        const type = parseType(segments[2]);
        const term = segments[3].slice(0, 100);
        if (!type || type === 'all') {
          return sendError(res, 400, 'invalid_type',
            'Jenis entri tidak dikenal.', extra, { types: TYPES });
        }
        const needle = normalize(term);
        const exact = INDEX.find((item) =>
          item.entry.type === type && item.term === needle &&
          !killedSources.has(item.entry.source_id));
        if (!exact) {
          return sendError(res, 404, 'entry_not_found',
            'Entri tidak ditemukan.', extra,
            { suggestions: searchAll(term, type, true, killedSources).slice(0, 8) });
        }
        return sendJson(res, 200, {
          ok: true, found: true, type, entry: exact.entry,
        }, { ...extra, 'cache-control': cacheControl });
      }

      // GET /v1/sources?q=&category=&status=&limit=&offset=
      // Registry sumber data terbuka (lisensi/atribusi). URL
      // hanya audit admin/backend; member cukup teks atribusi.
      if (segments.length === 2 && segments[1] === 'sources') {
        if (req.method !== 'GET') {
          return sendError(res, 405, 'method_not_allowed',
            'Method tidak diizinkan untuk route ini.', extra);
        }
        const q = normalize(String(url.searchParams.get('q') || '').slice(0, 100));
        const category = String(url.searchParams.get('category') || '').slice(0, 80);
        const status = String(url.searchParams.get('status') || '').slice(0, 40);
        const categories = [...new Set(SOURCES.map((x) => x.category))];
        const statuses = [...new Set(SOURCES.map((x) => x.status))];
        if (category && !categories.includes(category)) {
          return sendError(res, 400, 'invalid_category',
            'Kategori sumber tidak dikenal.', extra, { categories });
        }
        if (status && !statuses.includes(status)) {
          return sendError(res, 400, 'invalid_status',
            'Status sumber tidak dikenal.', extra, { statuses });
        }
        const limit = clampInt(url.searchParams.get('limit'), 50, 1, 100);
        const offset = clampInt(url.searchParams.get('offset'), 0, 0, 100000);
        const all = SOURCES.filter((x) =>
          (!category || x.category === category) &&
          (!status || x.status === status) &&
          (!q || normalize(
            `${x.id} ${x.name} ${x.category} ${x.license} ${x.status}`,
          ).includes(q)));
        const results = all.slice(offset, offset + limit);
        const nextOffset = offset + results.length;
        return sendJson(res, 200, {
          ok: true, query: q, category: category || 'all',
          status: status || 'all', total: all.length,
          count: results.length, offset, limit,
          has_more: nextOffset < all.length,
          next_offset: nextOffset < all.length ? nextOffset : null,
          results,
        }, { ...extra, 'cache-control': cacheControl });
      }

      // GET /v1/sources/{id} — satu sumber persis.
      if (segments.length === 3 && segments[1] === 'sources') {
        if (req.method !== 'GET') {
          return sendError(res, 405, 'method_not_allowed',
            'Method tidak diizinkan untuk route ini.', extra);
        }
        const id = segments[2].slice(0, 80).toLowerCase();
        const found = SOURCES.find((x) => x.id === id);
        if (!found) {
          return sendError(res, 404, 'source_not_found',
            'Sumber tidak ditemukan.', extra,
            { suggestions: SOURCES.filter((x) =>
                x.id.includes(id) || normalize(x.name).includes(normalize(id)))
                .slice(0, 8) });
        }
        return sendJson(res, 200, {
          ok: true, found: true, source: found,
        }, { ...extra, 'cache-control': cacheControl });
      }

      // /v1/killed-sources[/{source_id}] — kill switch admin
      // (scope cache:write buat ubah). GET daftar yang terbunuh.
      if (segments[1] === 'killed-sources' &&
          (segments.length === 2 || segments.length === 3)) {
        if (segments.length === 2 && req.method === 'GET') {
          return sendJson(res, 200,
            { ok: true, killed: [...killedSources] }, extra);
        }
        if (segments.length === 3 &&
            (req.method === 'PUT' || req.method === 'DELETE')) {
          const sourceId = segments[2].slice(0, 80);
          if (!/^[a-z0-9][a-z0-9-]{0,79}$/.test(sourceId)) {
            return sendError(res, 400, 'invalid_source_id',
              'source_id tidak sah.', extra);
          }
          if (req.method === 'PUT') killedSources.add(sourceId);
          else killedSources.delete(sourceId);
          return sendJson(res, 200, {
            ok: true, source_id: sourceId,
            killed: killedSources.has(sourceId),
          }, extra);
        }
        return sendError(res, 405, 'method_not_allowed',
          'Method tidak diizinkan untuk route ini.', extra);
      }

      // /v1/ingest-jobs — trigger/status ingest dataset besar.
      // POST (scope cache:write) jalanin ingest.mjs sebagai child;
      // selesai -> indeks di-reload tanpa restart panel.
      if (segments.length === 2 && segments[1] === 'ingest-jobs') {
        if (req.method === 'GET') {
          return sendJson(res, 200, {
            ok: true, running: Boolean(ingestChild),
            last: lastIngest, manifest: MANIFEST,
          }, extra);
        }
        if (req.method === 'POST') {
          const started = startIngest();
          return sendJson(res, started ? 202 : 409, {
            ok: started, running: true,
            error: started ? undefined
              : { code: 'ingest_running', message: 'Ingest sedang jalan.' },
          }, extra);
        }
        return sendError(res, 405, 'method_not_allowed',
          'Method tidak diizinkan untuk route ini.', extra);
      }

      // /v1/cache-entries/{key} — cache data publik/dataset saja:
      // key wajib namespace dataset; key data member/naskah
      // (member:, user:, naskah:, dll.) ditolak 400.
      if (segments.length === 3 && segments[1] === 'cache-entries') {
        const key = segments[2];
        const keyPattern =
          /^(idiom|kosakata|istilah|ipa|konjugasi|bahasa-daerah|aksara|etimologi|contoh|kolokasi|konkordansi|klasik|kutipan|sumber|kamus|search|tools):[A-Za-z0-9:_-]{1,100}$/;
        if (!keyPattern.test(key)) {
          return sendError(res, 400, 'invalid_key',
            'Key cache harus namespace dataset publik.', extra);
        }
        if (req.method === 'GET') {
          const item = cache.get(key);
          if (!item || item.expiresAt <= Date.now()) {
            cache.delete(key);
            return sendError(res, 404, 'cache_entry_not_found',
              'Entri cache tidak ditemukan atau sudah kedaluwarsa.',
              extra, { key });
          }
          return sendJson(res, 200, {
            ok: true, found: true, key, value: item.value,
            expires_at: new Date(item.expiresAt).toISOString(),
          }, extra);
        }
        if (req.method === 'DELETE') {
          return sendJson(res, 200,
            { ok: true, key, deleted: cache.delete(key) }, extra);
        }
        if (req.method === 'PUT') {
          const contentType = String(req.headers['content-type'] || '');
          if (!contentType.toLowerCase().includes('application/json')) {
            return sendError(res, 415, 'unsupported_media_type',
              'Body harus application/json.', extra);
          }
          let body;
          try {
            body = JSON.parse(await readBody(req));
          } catch (err) {
            if (err && err.status === 413) {
              return sendError(res, 413, 'body_too_large',
                'Body melebihi batas ukuran.', extra);
            }
            return sendError(res, 400, 'invalid_json',
              'Body JSON tidak sah.', extra);
          }
          if (!body || typeof body !== 'object' || !('value' in body)) {
            return sendError(res, 400, 'invalid_cache_entry',
              'Body wajib memuat value.', extra);
          }
          if (JSON.stringify(body.value).length > 4096) {
            return sendError(res, 413, 'value_too_large',
              'Value cache melebihi 4096 byte.', extra);
          }
          const ttl = clampInt(body.ttl_seconds, 300, 10, 3600);
          if (!cache.has(key)) {
            const now = Date.now();
            for (const [k, item] of cache) {
              if (item.expiresAt <= now) cache.delete(k);
            }
            while (cache.size >= cfg.cacheMaxEntries) {
              cache.delete(cache.keys().next().value); // tertua dulu
            }
          }
          const expiresAt = Date.now() + ttl * 1000;
          cache.delete(key);
          cache.set(key, { value: body.value, expiresAt });
          return sendJson(res, 200, {
            ok: true, key, ttl_seconds: ttl,
            expires_at: new Date(expiresAt).toISOString(),
          }, extra);
        }
        return sendError(res, 405, 'method_not_allowed',
          'Method tidak diizinkan untuk route ini.', extra);
      }

      return sendError(res, 404, 'not_found',
        'Route tidak ditemukan.', extra);
    } catch {
      if (!res.headersSent) {
        return sendError(res, 500, 'internal_error',
          'Terjadi kesalahan di server panel.', extra);
      }
      return res.end();
    }
  });

  server.requestTimeout = 10_000;
  server.headersTimeout = 5_000;
  server.keepAliveTimeout = 5_000;
  server.on('close', () => clearInterval(sweeper));
  return server;
}

if (require.main === module) {
  const cfg = configFromEnv();
  const server = createServer(cfg);
  server.listen(cfg.port, '0.0.0.0', () => {
    console.log(
      `AKSPEN API v${VERSION} listening on 0.0.0.0:${cfg.port} ` +
      `(auth ${cfg.token ? 'on' : 'off'}, ${ENTRIES.length} entries)`);
    // Dataset besar belum ada / basi >30 hari: ingest otomatis
    // di latar, server tetap melayani seed selama proses jalan.
    const stale = !MANIFEST || !MANIFEST.finished_at ||
      MANIFEST.version !== VERSION ||
      Date.now() - Date.parse(MANIFEST.finished_at) > 30 * 86400e3;
    if (stale && process.env.INGEST_ON_START !== '0') {
      console.log('Dataset besar belum ada/basi, mulai ingest...');
      startIngest();
    }
  });
  for (const signal of ['SIGTERM', 'SIGINT']) {
    process.on(signal, () => server.close(() => process.exit(0)));
  }
}

module.exports = { createServer, configFromEnv, searchEntries, parseApiKeys, VERSION };
