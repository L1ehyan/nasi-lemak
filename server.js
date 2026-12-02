// Nasi Lemak The Game - tiny zero-dependency server: static files + realtime document store (SSE + POST).
const http = require('http'), fs = require('fs'), path = require('path'), zlib = require('zlib');
const PORT = process.env.PORT || 3000;
const PUB = fs.existsSync(path.join(__dirname, 'public', 'index.html')) ? path.join(__dirname, 'public') : __dirname;
const docs = new Map();           // path -> { v: jsonString, t: lastWriteMs }
const subs = new Set();           // { res, kind, path, last }
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.css': 'text/css', '.webp': 'image/webp', '.png': 'image/png', '.jpg': 'image/jpeg', '.svg': 'image/svg+xml', '.ico': 'image/x-icon', '.json': 'application/json' };
const okPath = (p) => typeof p === 'string' && p.length < 200 && /^[A-Za-z0-9_\-]+(\/[A-Za-z0-9_\-]+)*$/.test(p);
const parentOf = (p) => p.slice(0, p.lastIndexOf('/'));

function snapshot(s) {
  if (s.kind === 'doc') { const d = docs.get(s.path); return d ? '{"exists":true,"data":' + d.v + '}' : '{"exists":false}'; }
  const pre = s.path + '/'; const parts = [];
  for (const [k, d] of docs) if (k.startsWith(pre) && k.indexOf('/', pre.length) < 0) parts.push('{"id":' + JSON.stringify(k.slice(pre.length)) + ',"data":' + d.v + '}');
  return '{"docs":[' + parts.join(',') + ']}';
}
function push(s) { const msg = snapshot(s); if (msg === s.last) return; s.last = msg; s.res.write('data: ' + msg + '\n\n'); }
function notify(p) { for (const s of subs) { if ((s.kind === 'doc' && s.path === p) || (s.kind === 'col' && s.path === parentOf(p))) push(s); } }

function readBody(req, cb) {
  let n = 0; const chunks = [];
  req.on('data', (c) => { n += c.length; if (n > 600000) { req.destroy(); return; } chunks.push(c); });
  req.on('end', () => cb(Buffer.concat(chunks).toString('utf8')));
}
const cache = new Map();
/* ---- abuse protection (per IP) ---- */
const ipOf = (req) => ((req.headers['x-forwarded-for'] || '').split(',')[0].trim() || req.socket.remoteAddress || '?');
const hits = new Map();
function allow(ip, key, max, ms) { const k = ip + '|' + key; const now = Date.now(); let h = hits.get(k); if (!h || now - h.t > ms) { h = { n: 0, t: now }; hits.set(k, h); } h.n++; return h.n <= max; }
const sseCount = new Map();
const MAX_DOCS = 30000;
function serveStatic(req, res, urlPath) {
  let rel = decodeURIComponent(urlPath); if (rel === '/' || rel === '') rel = '/index.html';
  if (PUB === __dirname && rel !== '/index.html') { res.writeHead(404); res.end('Not found'); return; }
  const file = path.normalize(path.join(PUB, rel));
  if (!file.startsWith(PUB)) { res.writeHead(403); res.end(); return; }
  fs.readFile(file, (err, buf) => {
    if (err) { res.writeHead(404); res.end('Not found'); return; }
    const ext = path.extname(file); const h = { 'content-type': MIME[ext] || 'application/octet-stream', 'cache-control': ext === '.html' ? 'no-cache' : 'public, max-age=86400' };
    if ((ext === '.html' || ext === '.js' || ext === '.css') && /gzip/.test(req.headers['accept-encoding'] || '')) {
      let z = cache.get(file + buf.length); if (!z) { z = zlib.gzipSync(buf); cache.set(file + buf.length, z); }
      h['content-encoding'] = 'gzip'; res.writeHead(200, h); res.end(z); return;
    }
    res.writeHead(200, h); res.end(buf);
  });
}


/* ================= accounts (optional), leaderboard, public lobby ================= */
const crypto = require('crypto');
const UP_URL = process.env.UPSTASH_REDIS_REST_URL || process.env.UPSTASH_URL || '';
const UP_TOK = process.env.UPSTASH_REDIS_REST_TOKEN || process.env.UPSTASH_TOKEN || '';
const PERSIST = !!(UP_URL && UP_TOK);                       // permanent storage (Upstash Redis) configured?
const ACCT_ON = PERSIST || process.env.NL_FORCE_ACCT === '1'; // accounts are only offered when saving is permanent
const GOOGLE_CID = process.env.GOOGLE_CLIENT_ID || '218980839577-0f69ckpaubg4hh45o55aba97fjm6f33h.apps.googleusercontent.com';
const TOKENINFO = process.env.NL_TOKENINFO || 'https://oauth2.googleapis.com/tokeninfo';
const sha = (x) => crypto.createHash('sha256').update(String(x)).digest('hex');
const rndStr = (n, alpha) => { const b = crypto.randomBytes(n); let o = ''; for (let i = 0; i < n; i++) o += alpha[b[i] % alpha.length]; return o; };
const CODE_ALPHA = 'ABCDEFGHJKMNPQRSTUVWXYZ23456789';
const mem = new Map(), memZ = new Map();
async function up(cmd) {
  const r = await fetch(UP_URL, { method: 'POST', headers: { Authorization: 'Bearer ' + UP_TOK, 'content-type': 'application/json' }, body: JSON.stringify(cmd) });
  const j = await r.json(); if (j.error) throw new Error(j.error); return j.result;
}
const kv = {
  async get(k) { if (PERSIST) return up(['GET', k]); const e = mem.get(k); return e && (!e.x || e.x > Date.now()) ? e.v : null; },
  async set(k, v, ex) { if (PERSIST) return up(ex ? ['SET', k, v, 'EX', ex] : ['SET', k, v]); mem.set(k, { v, x: ex ? Date.now() + ex * 1000 : 0 }); },
  async setnx(k, v, ex) { if (PERSIST) return (await up(['SET', k, v, 'NX', 'EX', ex || 604800])) === 'OK'; const e = mem.get(k); if (e && (!e.x || e.x > Date.now())) return false; mem.set(k, { v, x: Date.now() + (ex || 604800) * 1000 }); return true; },
  async del(k) { if (PERSIST) return up(['DEL', k]); mem.delete(k); },
  async zadd(k, score, m) { if (PERSIST) return up(['ZADD', k, score, m]); if (!memZ.has(k)) memZ.set(k, new Map()); memZ.get(k).set(m, score); },
  async zrem(k, m) { if (PERSIST) return up(['ZREM', k, m]); if (memZ.has(k)) memZ.get(k).delete(m); },
  async ztop(k, n) {
    if (PERSIST) { const r = await up(['ZREVRANGE', k, 0, n - 1, 'WITHSCORES']); const o = []; for (let i = 0; i < r.length; i += 2) o.push({ m: r[i], score: +r[i + 1] }); return o; }
    return [...(memZ.get(k) || new Map()).entries()].map(([m, score]) => ({ m, score })).sort((a, b) => b.score - a.score).slice(0, n);
  },
};
const cleanAv = (x) => (typeof x === 'string' && /^[a-z0-9_]{1,12}$/.test(x) ? x : '');
const cleanName = (x) => String(x || '').replace(/[<>\u0000-\u001f]/g, '').trim().slice(0, 14) || 'Player';
const ST0 = { played: 0, wins: 0, best: 0, packs: 0, swat: 0, chase: 0, trade: 0, streak: 0, maxStreak: 0, maxPacks: 0, maxSwat: 0, dailyWins: 0, xp: 0, qd: 0 };
const num = (x, max) => Math.max(0, Math.min(max, Math.floor(+x || 0)));
function pubAcct(a) { return { id: a.id, name: a.name, av: a.av || '', eq: a.eq || null, st: a.st, daily: a.daily, ach: a.ach, created: a.created }; }
async function loadAcct(id) { const r = await kv.get('a:' + id); return r ? JSON.parse(typeof r === 'string' ? r : JSON.stringify(r)) : null; }
async function saveAcct(a) { await kv.set('a:' + a.id, JSON.stringify(a)); await Promise.all([kv.zadd('lb:wins', a.st.wins, a.id), kv.zadd('lb:streak', a.st.maxStreak, a.id), kv.zadd('lb:daily', a.st.dailyWins, a.id)]); }
async function authed(b) { if (!b || typeof b.token !== 'string' || b.token.length < 20 || b.token.length > 80) return null; const id = await kv.get('t:' + sha(b.token)); return id ? loadAcct(id) : null; }
function sanitizeImport(im) {
  const st = Object.assign({}, ST0); if (!im || typeof im !== 'object') return { st, daily: {}, ach: {} };
  const lim = { played: 5000, wins: 5000, best: 999, packs: 20000, swat: 10000, chase: 10000, trade: 10000, streak: 200, maxStreak: 200, maxPacks: 12, maxSwat: 10, dailyWins: 400, xp: 60000, qd: 800 };
  Object.keys(lim).forEach((k) => { st[k] = num(im[k], lim[k]); }); if (st.wins > st.played) st.wins = st.played;
  const daily = {}; if (im.daily && typeof im.daily === 'object') Object.keys(im.daily).slice(-90).forEach((d) => { if (/^\d{4}-\d{2}-\d{2}$/.test(d) && im.daily[d] && im.daily[d].win) daily[d] = { win: true }; });
  const ach = {}; if (im.ach && typeof im.ach === 'object') Object.keys(im.ach).slice(0, 40).forEach((k) => { if (/^[a-z0-9_]{1,20}$/.test(k)) ach[k] = Date.now(); });
  return { st, daily, ach };
}
const jsonRes = (res, code, o) => { res.writeHead(code, { 'content-type': 'application/json', 'cache-control': 'no-store' }); res.end(JSON.stringify(o)); };
function readJson(req, res, cb) { readBody(req, (txt) => { let b; try { b = JSON.parse(txt); } catch (e) { return jsonRes(res, 400, { err: 'bad' }); } Promise.resolve(cb(b)).catch((e) => { console.error(e); jsonRes(res, 500, { err: 'server' }); }); }); }
const lbCache = {};
async function handleAcct(req, res, p, ip) {
  if (p === '/api/acct/info') return jsonRes(res, 200, { on: ACCT_ON, persist: PERSIST, gid: GOOGLE_CID });
  if (!ACCT_ON) return jsonRes(res, 503, { err: 'off' });
  if (req.method !== 'POST') return jsonRes(res, 405, { err: 'method' });
  if (!allow(ip, 'acct', 120, 600000)) return jsonRes(res, 429, { err: 'rate' });
  readJson(req, res, async (b) => {
    if (p === '/api/acct/register') {
      if (!allow(ip, 'reg', 8, 3600000)) return jsonRes(res, 429, { err: 'rate' });
      const id = rndStr(10, CODE_ALPHA); const code = rndStr(16, CODE_ALPHA); const token = crypto.randomBytes(24).toString('hex');
      const im = sanitizeImport(b.imp);
      const a = { id, name: cleanName(b.name), av: cleanAv(b.av), created: Date.now(), eq: null, ch: sha(code), st: im.st, daily: im.daily, ach: im.ach, lastRep: 0 };
      await saveAcct(a); await kv.set('c:' + a.ch, id); await kv.set('t:' + sha(token), id, 15552000);
      return jsonRes(res, 200, { token, code: code.replace(/(.{4})/g, '$1-').slice(0, 19), acct: pubAcct(a) });
    }
    if (p === '/api/acct/login') {
      if (!allow(ip, 'login', 12, 600000)) return jsonRes(res, 429, { err: 'rate' });
      const code = String(b.code || '').toUpperCase().replace(/[^A-Z0-9]/g, ''); if (code.length !== 16) return jsonRes(res, 200, { err: 'notfound' });
      const id = await kv.get('c:' + sha(code)); const a = id ? await loadAcct(id) : null; if (!a) return jsonRes(res, 200, { err: 'notfound' });
      const token = crypto.randomBytes(24).toString('hex'); await kv.set('t:' + sha(token), a.id, 15552000);
      return jsonRes(res, 200, { token, acct: pubAcct(a) });
    }
    if (p === '/api/acct/google') {
      if (!allow(ip, 'ggl', 20, 600000)) return jsonRes(res, 429, { err: 'rate' });
      const cred = String(b.credential || ''); if (cred.length < 100 || cred.length > 4000) return jsonRes(res, 200, { err: 'bad' });
      let info; try { const r = await fetch(TOKENINFO + '?id_token=' + encodeURIComponent(cred)); info = await r.json(); if (!r.ok) return jsonRes(res, 200, { err: 'bad' }); } catch (e) { return jsonRes(res, 200, { err: 'net' }); }
      if (!info || info.aud !== GOOGLE_CID || !info.sub || !/^[0-9]{5,30}$/.test(String(info.sub)) || (+info.exp || 0) * 1000 < Date.now() || !/^https:\/\/accounts\.google\.com$|^accounts\.google\.com$/.test(String(info.iss || ''))) return jsonRes(res, 200, { err: 'bad' });
      const token = crypto.randomBytes(24).toString('hex'); let id = await kv.get('gs:' + sha(info.sub)); let a = id ? await loadAcct(id) : null; let fresh = false;
      if (!a) {
        if (!allow(ip, 'reg', 8, 3600000)) return jsonRes(res, 429, { err: 'rate' });
        id = rndStr(10, CODE_ALPHA); const im = sanitizeImport(b.imp); fresh = true;
        a = { id, name: cleanName(b.name || info.given_name || info.name), av: cleanAv(b.av), created: Date.now(), eq: null, ch: null, gs: sha(info.sub), st: im.st, daily: im.daily, ach: im.ach, lastRep: 0 };
        await saveAcct(a); await kv.set('gs:' + sha(info.sub), id);
      }
      await kv.set('t:' + sha(token), a.id, 15552000);
      return jsonRes(res, 200, { token, fresh, google: true, acct: pubAcct(a) });
    }
    const a = await authed(b); if (!a) return jsonRes(res, 200, { err: 'auth' });
    if (p === '/api/acct/me') return jsonRes(res, 200, { acct: pubAcct(a) });
    if (p === '/api/acct/logout') { await kv.del('t:' + sha(b.token)); return jsonRes(res, 200, {}); }
    if (p === '/api/acct/profile') { if (typeof b.name === 'string' && b.name.trim()) a.name = cleanName(b.name); if (typeof b.av === 'string') a.av = cleanAv(b.av); if ('eq' in b) a.eq = typeof b.eq === 'string' && /^[a-z0-9_]{1,20}$/.test(b.eq) ? b.eq : null; await saveAcct(a); return jsonRes(res, 200, { acct: pubAcct(a) }); }
    if (p === '/api/acct/rename') { a.name = cleanName(b.name); await saveAcct(a); return jsonRes(res, 200, { acct: pubAcct(a) }); }
    if (p === '/api/acct/equip') { a.eq = typeof b.eq === 'string' && /^[a-z0-9_]{1,20}$/.test(b.eq) ? b.eq : null; await saveAcct(a); return jsonRes(res, 200, { acct: pubAcct(a) }); }
    if (p === '/api/acct/delete') { delete lbCache.wins; delete lbCache.streak; delete lbCache.daily; await Promise.all([kv.del('a:' + a.id), a.ch ? kv.del('c:' + a.ch) : null, a.gs ? kv.del('gs:' + a.gs) : null, kv.del('t:' + sha(b.token)), kv.zrem('lb:wins', a.id), kv.zrem('lb:streak', a.id), kv.zrem('lb:daily', a.id)]); return jsonRes(res, 200, {}); }
    if (p === '/api/acct/report') {
      const gid = String(b.gid || '').slice(0, 40); if (!gid) return jsonRes(res, 200, { err: 'bad' });
      if (Date.now() - (a.lastRep || 0) < 8000) return jsonRes(res, 200, { err: 'fast', acct: pubAcct(a) });
      if (!(await kv.setnx('g:' + a.id + ':' + gid, '1', 604800))) return jsonRes(res, 200, { acct: pubAcct(a), dup: true });
      const st = a.st, win = !!b.win; const packs = num(b.packs, 12), swat = num(b.swat, 10), turns = num(b.turns, 999);
      st.played++; a.lastRep = Date.now(); st.xp = Math.min(60000, (st.xp || 0) + num(b.xp, 400)); st.qd = Math.min(800, (st.qd || 0) + num(b.qd, 10));
      if (win) { st.wins = Math.min(st.wins + 1, st.played); st.streak++; st.maxStreak = Math.max(st.maxStreak, st.streak); if (turns && (!st.best || turns < st.best)) st.best = turns; } else st.streak = 0;
      st.packs += packs; st.swat += swat; st.chase += num(b.chase, 30); st.trade += num(b.trade, 30); st.maxPacks = Math.max(st.maxPacks, packs); st.maxSwat = Math.max(st.maxSwat, swat);
      const today = new Date().toISOString().slice(0, 10);
      if (win && b.daily === today && !(a.daily[today] && a.daily[today].win)) { a.daily[today] = { win: true }; st.dailyWins++; const ks = Object.keys(a.daily).sort(); while (ks.length > 90) delete a.daily[ks.shift()]; }
      await saveAcct(a); delete lbCache.wins; delete lbCache.streak; delete lbCache.daily;
      return jsonRes(res, 200, { acct: pubAcct(a) });
    }
    return jsonRes(res, 404, { err: 'nf' });
  });
}
async function handleLeaderboard(res, u) {
  const kind = u.searchParams.get('kind'); if (!['wins', 'streak', 'daily'].includes(kind) || !ACCT_ON) return jsonRes(res, 200, { rows: [] });
  const c = lbCache[kind]; if (c && Date.now() - c.t < 15000) return jsonRes(res, 200, { rows: c.rows });
  const top = (await kv.ztop('lb:' + kind, 30)).filter((x) => x.score > 0); const rows = [];
  for (const x of top) { const a = await loadAcct(x.m); if (a) rows.push({ name: a.name, eq: a.eq || null, score: x.score }); }
  lbCache[kind] = { t: Date.now(), rows }; return jsonRes(res, 200, { rows });
}
let lobbyCache = { t: 0, v: [] };
function lobbyList() {
  if (Date.now() - lobbyCache.t < 2000) return lobbyCache.v;
  const now = Date.now(), out = [], byRoom = new Map();
  for (const [k, d] of docs) {
    const m = /^rooms\/([A-Za-z0-9]+)\/players\/([A-Za-z0-9_\-]+)$/.exec(k); if (!m) continue;
    let o; try { o = JSON.parse(d.v); } catch (e) { continue; }
    let r = byRoom.get(m[1]); if (!r) { r = { humans: 0, bots: 0, names: {} }; byRoom.set(m[1], r); }
    if (o.bot) r.bots++; else if (now - (o.seen || 0) < 45000) { r.humans++; r.names[m[2]] = String(o.name || '').slice(0, 14); }
  }
  for (const [code, r] of byRoom) {
    const d = docs.get('rooms/' + code); if (!d || !r.humans) continue; let o; try { o = JSON.parse(d.v); } catch (e) { continue; }
    if (o.pub !== true || code === 'SOLO') continue;
    out.push({ code, name: String(o.name || '').replace(/[<>\u0000-\u001f]/g, '').slice(0, 20), host: r.names[o.host] || '', n: r.humans, bots: r.bots, phase: o.phase === 'playing' ? 'playing' : 'lobby', t: o.created || 0 });
  }
  out.sort((a, b) => (a.phase === b.phase ? b.t - a.t : a.phase === 'lobby' ? -1 : 1));
  lobbyCache = { t: now, v: out.slice(0, 60) }; return lobbyCache.v;
}

http.createServer((req, res) => {
  const u = new URL(req.url, 'http://x'); const p = u.pathname;
  if (p.startsWith('/api/acct/')) { handleAcct(req, res, p, ipOf(req)); return; }
  if (p === '/api/leaderboard') { if (!allow(ipOf(req), 'lb', 60, 60000)) { jsonRes(res, 429, {}); return; } handleLeaderboard(res, u).catch(() => jsonRes(res, 500, {})); return; }
  if (p === '/api/lobby') { if (!allow(ipOf(req), 'lobby', 60, 60000)) { jsonRes(res, 429, {}); return; } jsonRes(res, 200, { rooms: lobbyList() }); return; }
  if (p === '/api/ping') { res.writeHead(200, { 'content-type': 'text/plain' }); res.end('ok'); return; }
  if (p === '/api/get') {
    const k = u.searchParams.get('path'); if (!okPath(k)) { res.writeHead(400); res.end(); return; }
    const d = docs.get(k); res.writeHead(200, { 'content-type': 'application/json', 'cache-control': 'no-store' });
    res.end(d ? '{"exists":true,"data":' + d.v + '}' : '{"exists":false}'); return;
  }
  if (p === '/api/sub') {
    const kind = u.searchParams.get('kind'); const k = u.searchParams.get('path');
    if (!okPath(k) || (kind !== 'doc' && kind !== 'col')) { res.writeHead(400); res.end(); return; }
    const ip = ipOf(req); const cnt = sseCount.get(ip) || 0;
    if (cnt >= 80) { res.writeHead(429); res.end(); return; }
    sseCount.set(ip, cnt + 1);
    res.writeHead(200, { 'content-type': 'text/event-stream', 'cache-control': 'no-cache, no-transform', connection: 'keep-alive', 'x-accel-buffering': 'no' });
    res.write('retry: 1500\n\n');
    const s = { res, kind, path: k, last: null }; subs.add(s); push(s);
    const hb = setInterval(() => res.write(': hb\n\n'), 20000);
    req.on('close', () => { clearInterval(hb); subs.delete(s); sseCount.set(ip, Math.max(0, (sseCount.get(ip) || 1) - 1)); });
    return;
  }
  if (p === '/api/op' && req.method === 'POST') {
    const ip = ipOf(req);
    if (!allow(ip, 'op', 600, 10000)) { res.writeHead(429); res.end(); return; }
    readBody(req, (txt) => {
      let b; try { b = JSON.parse(txt); } catch (e) { res.writeHead(400); res.end(); return; }
      if (!okPath(b.path)) { res.writeHead(400); res.end(); return; }
      if (b.op === 'set' && /^rooms\/[A-Za-z0-9]+$/.test(b.path) && !docs.has(b.path) && !allow(ip, 'mkroom', 20, 600000)) { res.writeHead(429); res.end(); return; }
      if (!docs.has(b.path) && docs.size >= MAX_DOCS) { res.writeHead(503); res.end(); return; }
      if (b.op === 'set') docs.set(b.path, { v: JSON.stringify(b.data === undefined ? {} : b.data), t: Date.now() });
      else if (b.op === 'update') { const cur = docs.get(b.path); const m = Object.assign(cur ? JSON.parse(cur.v) : {}, b.data || {}); docs.set(b.path, { v: JSON.stringify(m), t: Date.now() }); }
      else if (b.op === 'delete') docs.delete(b.path);
      else { res.writeHead(400); res.end(); return; }
      notify(b.path); res.writeHead(200, { 'content-type': 'application/json' }); res.end('{}');
    });
    return;
  }
  serveStatic(req, res, p);
}).listen(PORT, () => console.log('Nasi Lemak server on :' + PORT));

// forget rooms nobody touched for 12 hours
setInterval(() => { const nw = Date.now(); for (const [k, h] of hits) if (nw - h.t > 600000) hits.delete(k); }, 5 * 60 * 1000);
setInterval(() => { const cut = Date.now() - 12 * 3600 * 1000; for (const [k, d] of docs) if (d.t < cut) docs.delete(k); }, 30 * 60 * 1000);
