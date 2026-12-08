// Nasi Lemak The Game - tiny zero-dependency server: static files + realtime document store (SSE + POST).
const http = require('http'), fs = require('fs'), path = require('path'), zlib = require('zlib');
const PORT = process.env.PORT || 3000;
const PUB = fs.existsSync(path.join(__dirname, 'public', 'index.html')) ? path.join(__dirname, 'public') : __dirname;
const docs = new Map();           // path -> { v: jsonString, t: lastWriteMs }
const subs = new Set();           // { res, kind, path, last }
const MIME = { '.html': 'text/html; charset=utf-8', '.js': 'text/javascript', '.css': 'text/css', '.webp': 'image/webp', '.png': 'image/png', '.jpg': 'image/jpeg', '.svg': 'image/svg+xml', '.ico': 'image/x-icon', '.json': 'application/json', '.txt': 'text/plain; charset=utf-8', '.xml': 'application/xml; charset=utf-8' };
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
    const ext = path.extname(file); const h = { 'content-type': MIME[ext] || 'application/octet-stream', 'cache-control': ext === '.html' || path.basename(file) === 'sw.js' ? 'no-cache' : 'public, max-age=86400' };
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
  async mget(keys) { if (!keys.length) return []; if (PERSIST) return up(['MGET'].concat(keys)); return keys.map((k) => { const e = mem.get(k); return e && (!e.x || e.x > Date.now()) ? e.v : null; }); },
  async del(k) { if (PERSIST) return up(['DEL', k]); mem.delete(k); memZ.delete(k); },
  async zadd(k, score, m) { if (PERSIST) return up(['ZADD', k, score, m]); if (!memZ.has(k)) memZ.set(k, new Map()); memZ.get(k).set(m, score); },
  async zcard(k) { if (PERSIST) return +(await up(['ZCARD', k])) || 0; return (memZ.get(k) || new Map()).size; },
  async zall(k) { if (PERSIST) return up(['ZRANGE', k, 0, -1]); return [...(memZ.get(k) || new Map()).keys()]; },
  async zrem(k, m) { if (PERSIST) return up(['ZREM', k, m]); if (memZ.has(k)) memZ.get(k).delete(m); },
  async zrank(k, m) { if (PERSIST) { const r = await up(['ZREVRANK', k, m]); return r === null || r === undefined ? null : +r; } const l = [...(memZ.get(k) || new Map()).entries()].sort((a, b) => b[1] - a[1]); const i = l.findIndex((x) => x[0] === m); return i < 0 ? null : i; },
  async ztop(k, n) {
    if (PERSIST) { const r = await up(['ZREVRANGE', k, 0, n - 1, 'WITHSCORES']); const o = []; for (let i = 0; i < r.length; i += 2) o.push({ m: r[i], score: +r[i + 1] }); return o; }
    return [...(memZ.get(k) || new Map()).entries()].map(([m, score]) => ({ m, score })).sort((a, b) => b.score - a.score).slice(0, n);
  },
};
const cleanAv = (x) => (typeof x === 'string' && /^[a-z0-9_]{1,12}$/.test(x) && !/^(vip|bot)_/.test(x) ? x : '');
/* private avatars: only the Google accounts whose (hashed) e-mail is listed here can use them */
const VIP = { '06bdcacd1d84c7bec3628cd70e7c375b81791fb6b109ff9604bfb4366f89acf6': 'vip_f', '693dbf2f134778a3e68525b9c6209010b937aa46ec25088c87314bba22b404b4': 'vip_m' };
const vipOf = (info) => { try { if (!info || !info.email || !(info.email_verified === true || info.email_verified === 'true')) return ''; const m = String(info.email).toLowerCase().split('@'); if (m.length !== 2) return ''; const k = sha(m[0].split('+')[0] + '@' + m[1]); return VIP[k] || ''; } catch (e) { return ''; } };
/* player codes: accounts use their friend code (XXXXX-XXXXX); guests get G-XXXX-XXXX derived from their anonymous visitor id. Shown to the player, attached to reports, searchable by the owner with /player. */
const acctCode = (id) => String(id).slice(0, 5) + '-' + String(id).slice(5);
const guestCode = (cid) => 'G-' + String(cid).slice(0, 4).toUpperCase() + '-' + String(cid).slice(4, 8).toUpperCase();
const cleanPc = (x) => { x = String(x || '').toUpperCase().trim(); return /^[A-Z0-9]{5}-[A-Z0-9]{5}$|^G-[A-Z0-9]{4}-[A-Z0-9]{4}$/.test(x) ? x : ''; };
const emOf = (info) => { try { if (!info || !info.email || !(info.email_verified === true || info.email_verified === 'true')) return ''; const e = String(info.email).toLowerCase().trim(); return /^[^\s@<>]{1,64}@[a-z0-9.\-]{3,60}$/.test(e) ? e : ''; } catch (e) { return ''; } };
/*FILTER-BEGIN*/
/* ---- v38: name filter (shared by the server and the game). Bad words in Chinese, English and Malay / Manglish, impersonating staff, and contact details. ---- */
const NF_A = 'fuck fvck shit bitch cunt nigger nigga faggot whore slut bastard asshole arsehole motherfucker dickhead pussy retard rapist hitler blowjob handjob cumshot porno pornhub pornstar hentai pedophile paedophile incest pukimak pukima puki kimak cibai chibai cheebai cheebye lanjiao lanjiau lancau lanciau bangsat bahlol sundal pelacur keparat haramjadah sohai kanasai nabei kontol memek jancok ngentot bajingan lonte'.split(' ');
const NF_B = 'ass arse dick cock cum sex anal fag rape kkk pedo tits boob boobs penis vagina nude nudes xxx thot wank wanker twat prick fuk fck nazi porn babi anjing bodoh sial jalang knn ccb pantat tolol goblok bangang admin administrator moderator official'.split(' ');
const NF_C = '幹你娘 幹你 干你娘 干你 操你 肏 他媽的 他媽 他妈 媽的 妈的 你媽 你妈 靠北 機掰 雞掰 机掰 鸡掰 雞巴 鸡巴 屌你 傻逼 傻b 煞筆 煞笔 賤人 贱人 賤貨 贱货 婊子 婊 妓女 去死 死全家 死媽 死妈 白痴 白癡 智障 弱智 腦殘 脑残 淫 做愛 做爱 色情 約炮 约炮 強姦 强奸 輪姦 轮奸 幹死 草泥馬 草泥马 操蛋 日你 狗日 屁眼 陰莖 阴茎 陰道 阴道 納粹 纳粹 希特勒 管理員 管理员 官方 客服 營運 运营 版主 站長 站长'.split(' ');
const NF_OK = ['scunthorpe', 'therapist', 'pukis', 'shiitake', 'shitake', 'cocktail', 'peacock', 'hancock', 'dickens', 'dickson'];
const nfRe = (w, anch) => new RegExp((anch ? '^' : '') + w.split('').map((c) => c + '+').join('') + (anch ? '(?:es|s)?$' : ''));
const NF_RA = NF_A.map((w) => nfRe(w, false)), NF_RB = NF_B.map((w) => nfRe(w, true));
function nameBad(s) {
  s = String(s == null ? '' : s); if (!s.trim()) return false;
  let n = s.normalize('NFKC').toLowerCase().replace(/[​-‏⁠﻿­]/g, '');
  const raw = n; n = n.normalize('NFD').replace(/[̀-ͯ]/g, '');
  if (/https?:|www\.|\.(com|net|org|my|tw|cn|sg|gg|me|io|co)\b|discord\.gg|t\.me|wa\.me|@[a-z0-9_.]{3,}/.test(raw)) return true;
  if (/\d{8,}/.test(raw.replace(/(?<=\d)[\s\-.()+](?=\d)/g, ''))) return true;
  const cj = raw.replace(/[^\p{L}\p{N}]/gu, ''); if (NF_C.some((w) => cj.includes(w))) return true;
  const lt = n.replace(/[0134578@$!|]/g, (c) => ({ '0': 'o', '1': 'i', '3': 'e', '4': 'a', '5': 's', '7': 't', '8': 'b', '@': 'a', '$': 's', '!': 'i', '|': 'i' }[c]));
  let st = lt.replace(/[^a-z]/g, ''); NF_OK.forEach((w) => { st = st.split(w).join(''); });
  if (NF_RA.some((r) => r.test(st))) return true;
  const toks = lt.replace(/[^a-z]+/g, ' ').trim().split(' '); if (toks.some((tk) => NF_RB.some((r) => r.test(tk)))) return true;
  return false;
}
/*FILTER-END*/
const cleanName = (x) => { const n = String(x || '').replace(/[<>\u0000-\u001f]/g, '').trim().slice(0, 14) || 'Player'; return nameBad(n) ? 'Player' : n; };
const badIn = (x) => typeof x === 'string' && x.trim() !== '' && nameBad(String(x).replace(/[<>\u0000-\u001f]/g, '').slice(0, 20));
const ST0 = { played: 0, wins: 0, best: 0, packs: 0, swat: 0, chase: 0, trade: 0, streak: 0, maxStreak: 0, maxPacks: 0, maxSwat: 0, dailyWins: 0, xp: 0, qd: 0, fb: 0 };
const num = (x, max) => Math.max(0, Math.min(max, Math.floor(+x || 0)));
const CLOUD_KEYS = new Set(['pz', 'pzhelp', 'dtry', 'blk', 'lang', 'hans', 'big', 'hc', 'rm', 'sort', 'tour', 'tipseen', 'tips', 'evseen', 'annseen', 'seenlog', 'seen1', 'hitd', 'dre', 'titx']);
function pubAcct(a) { return { id: a.id, g: a.gs ? 1 : 0, name: a.name, av: a.av || '', vip: a.vip || '', q: a.q || null, fl: a.fl || null, eq: a.eq || null, st: a.st, daily: a.daily, ach: a.ach, created: a.created, se: a.se || null, sh: a.sh || [], sa: a.sa || [], wk: a.wk || null, wa: a.wa || [], wh: a.wh || [], cos: a.cos || null, lg: a.lg || null, rbn: a.rbn || 0, rbu: a.rbu || 0, dcl: a.dc ? 1 : 0, sm: a.sm || null, nb: a.nb || null, nf: (a.fr || []).length, pp: a.pp ? 1 : 0, lk: a.lk || 0, lku: a.lku || 0, fe: a.fe || [], cl: a.cl || null }; }
async function loadAcct(id) { const r = await kv.get('a:' + id); const a = r ? JSON.parse(typeof r === 'string' ? r : JSON.stringify(r)) : null; if (a && a.name && nameBad(a.name)) a.name = 'Player' + String(a.id).slice(0, 4); return a; }
async function saveAcct(a) { await kv.set('a:' + a.id, JSON.stringify(a)); const L = a.lbs; await Promise.all([kv.zadd('lb:wins', L ? L.w : a.st.wins, a.id), kv.zadd('lb:streak', L ? L.ms : a.st.maxStreak, a.id), kv.zadd('lb:daily', L ? L.dw : a.st.dailyWins, a.id), kv.zadd('lb:xp', a.st.xp || 0, a.id), kv.zadd('idx:acct', a.created || 1, a.id)]); lbDirty = true; }
/* Board score = only games this account reported itself. Stats imported when the account was created show on the profile but never count for the boards. Old accounts are grandfathered at their current numbers the first time they report after this update. */
const MIS_XP = { sambal: 30, swat: 30, chase: 60, trade: 60, chef: 60, flyer: 60, lowkey: 60, clean: 120, single: 120, crow: 120 }; const MIS_DAYCAP = 600; /* v50 secret recipe missions */
const REP_GAP = +process.env.NL_REP_GAP || 8000, LB_BURST = 10, LB_BURST_MS = 600000, LB_DAYCAP = 60;
async function authed(b) { if (!b || typeof b.token !== 'string' || b.token.length < 20 || b.token.length > 80) return null; const id = await kv.get('t:' + sha(b.token)); const a = id ? await loadAcct(id) : null; return a && a.ban ? null : a; }
function sanitizeImport(im) {
  const st = Object.assign({}, ST0); if (!im || typeof im !== 'object') return { st, daily: {}, ach: {} };
  const lim = { played: 5000, wins: 5000, best: 999, packs: 20000, swat: 10000, chase: 10000, trade: 10000, streak: 200, maxStreak: 200, maxPacks: 12, maxSwat: 10, dailyWins: 400, xp: 60000, qd: 800, fb: 400 };
  Object.keys(lim).forEach((k) => { st[k] = num(im[k], lim[k]); }); if (st.wins > st.played) st.wins = st.played;
  const daily = {}; if (im.daily && typeof im.daily === 'object') Object.keys(im.daily).slice(-90).forEach((d) => { if (/^\d{4}-\d{2}-\d{2}$/.test(d) && im.daily[d] && im.daily[d].win) daily[d] = { win: true }; });
  const ach = {}; if (im.ach && typeof im.ach === 'object') Object.keys(im.ach).slice(0, 40).forEach((k) => { if (/^[a-z0-9_]{1,20}$/.test(k)) ach[k] = Date.now(); });
  return { st, daily, ach };
}

/* ---- daily play flame (streak of days with at least one finished game, 1 shield per week) ---- */
const dn = (s) => { const m = /^(\d{4})-(\d{2})-(\d{2})$/.exec(String(s || '')); return m ? Date.UTC(+m[1], +m[2] - 1, +m[3]) / 86400000 : null; };
const dstr = (n) => new Date(n * 86400000).toISOString().slice(0, 10);
const wkOf = (s) => { const n = dn(s); return n === null ? '' : String(n - ((n + 3) % 7)); };
function flameStep(f, day) {
  f = { last: (f && f.last) || '', n: (f && f.n) || 0, best: (f && f.best) || 0, fz: (f && f.fz) || '', days: ((f && f.days) || []).slice(), shd: ((f && f.shd) || []).slice() };
  if (f.last === day) return f; const g = f.last ? dn(day) - dn(f.last) : 99; if (g < 0) return f;
  if (g === 1) f.n++; else if (g === 2 && f.fz !== wkOf(day)) { f.n++; f.fz = wkOf(day); f.shd.push(dstr(dn(day) - 1)); } else f.n = 1;
  f.last = day; f.best = Math.max(f.best, f.n); f.days.push(day); f.days = f.days.slice(-21); f.shd = f.shd.slice(-21); return f;
}
function sanitizeFlame(f) {
  const o = { last: '', n: 0, best: 0, fz: '', days: [], shd: [] }; if (!f || typeof f !== 'object') return o;
  if (dn(f.last) !== null) o.last = f.last; o.n = num(f.n, 400); o.best = Math.max(o.n, num(f.best, 400)); if (/^\d{1,6}$/.test(String(f.fz || ''))) o.fz = String(f.fz);
  const dl = (x) => (Array.isArray(x) ? x.filter((d) => dn(d) !== null).slice(-21) : []); o.days = dl(f.days); o.shd = dl(f.shd); return o;
}
const jsonRes = (res, code, o) => { res.writeHead(code, { 'content-type': 'application/json', 'cache-control': 'no-store' }); res.end(JSON.stringify(o)); };
function readJson(req, res, cb) { readBody(req, (txt) => { let b; try { b = JSON.parse(txt); } catch (e) { return jsonRes(res, 400, { err: 'bad' }); } Promise.resolve(cb(b)).catch((e) => { console.error(e); jsonRes(res, 500, { err: 'server' }); }); }); }
const lbCache = {};
const pres = new Map(), invites = new Map(), tokCache = new Map(), rqN = new Map();
async function tokId(token) {
  if (typeof token !== 'string' || token.length < 20 || token.length > 80) return null; const h = sha(token); const c = tokCache.get(h); if (c && c.x > Date.now()) return c.id;
  const id = await kv.get('t:' + h); if (id) { if (tokCache.size > 5000) tokCache.clear(); tokCache.set(h, { id, x: Date.now() + 300000 }); } return id || null;
}
const lvOfXp = (xp) => { xp = Math.max(0, xp || 0); let L = 1; const cum = (n) => (n - 1) * (60 + 10 * n); while (L < 50 && cum(L + 1) <= xp) L++; return L; };
const liteSave = (a) => kv.set('a:' + a.id, JSON.stringify(a));
const ONLINE_MS = 70000;
function friendView(o) { const p = pres.get(o.id); const on = !!(p && Date.now() - p.t < ONLINE_MS); return { id: o.id, name: o.name, av: o.av || '', eq: o.eq || null, lv: lvOfXp(o.st && o.st.xp), on, room: on ? p.room : '', ph: on ? p.ph : '' }; }
function linkFriends(a, o) { a.fr = a.fr || []; o.fr = o.fr || []; if (!a.fr.includes(o.id)) a.fr.push(o.id); if (!o.fr.includes(a.id)) o.fr.push(a.id); a.rq = (a.rq || []).filter((x) => x !== o.id); o.rq = (o.rq || []).filter((x) => x !== a.id); rqN.set(a.id, a.rq.length); rqN.set(o.id, o.rq.length); }
const normCode = (x) => String(x || '').toUpperCase().replace(/[^A-Z0-9]/g, '');
/* v46: one request at a time per account (two reports finishing together used to overwrite each other and could lose a win) */
const acctLocks = new Map();
function withAcctLock(id, fn) { const prev = acctLocks.get(id) || Promise.resolve(); const run = prev.catch(() => { }).then(fn); const tail = run.catch(() => { }); acctLocks.set(id, tail); tail.then(() => { if (acctLocks.get(id) === tail) acctLocks.delete(id); }); return run; }
/* v46: daily-challenge reset (owner command /dailyreset): everybody's record for the reset day is cleared the next time the account talks to the server */
let DR = { d: '', e: 0 }, DR_T = 0;
async function drGet() { if (Date.now() - DR_T > 60000) { DR_T = Date.now(); try { const r = await kv.get('dr:cur'); if (r) { const o = typeof r === 'string' ? JSON.parse(r) : r; if (o && o.d) DR = { d: String(o.d), e: +o.e || 0 }; } } catch (e) { /* keep the last value */ } } return DR; }
async function drApply(a) {
  const r = await drGet(); const today = twDay(); if (!r.d || r.d !== today) return false;
  if (a.dre && a.dre.d === r.d && a.dre.e >= r.e) return false;
  a.dre = { d: r.d, e: r.e }; const st = a.st; const L = a.lbs;
  if (a.daily && a.daily[r.d]) { if (a.daily[r.d].win) { st.dailyWins = Math.max(0, (st.dailyWins || 0) - 1); if (L) L.dw = Math.max(0, (L.dw || 0) - 1); } delete a.daily[r.d]; }
  if (a.dd && a.dd.d === r.d) a.dd = null;
  await saveAcct(a); return true;
}
async function handleAcct(req, res, p, ip) {
  if (p === '/api/acct/info') return jsonRes(res, 200, { on: ACCT_ON, persist: PERSIST, gid: GOOGLE_CID, s1: SEASON1, dr: await drGet(), ev: evPub(), evl: evList(), sp: (!SEASON1 && ACCT_ON && SEASON_AUTO_MIN && !process.env.NL_SEASON1) ? { n: Math.min(seCount, SEASON_AUTO_MIN), need: SEASON_AUTO_MIN } : null });
  if (!ACCT_ON) return jsonRes(res, 503, { err: 'off' });
  if (req.method !== 'POST') return jsonRes(res, 405, { err: 'method' });
  if (!allow(ip, p === '/api/acct/ping' ? 'ping' : 'acct', p === '/api/acct/ping' ? 600 : 120, 600000)) return jsonRes(res, 429, { err: 'rate' });
  const acctBody = async (b) => {
    if (p === '/api/acct/ping') {
      const id = await tokId(b.token); if (!id) return jsonRes(res, 200, { err: 'auth' });
      const room = /^[A-Za-z0-9]{4}$/.test(String(b.room || '')) ? String(b.room).toUpperCase() : '';
      pres.set(id, { t: Date.now(), room, ph: room ? (b.ph === 'game' ? 'game' : 'lobby') : '' }); if (room && b.uid) turnNote(id, room, String(b.uid)).catch(() => { }); if (pres.size > 20000) { const cut = Date.now() - 600000; for (const [k, v] of pres) if (v.t < cut) pres.delete(k); }
      if (!rqN.has(id)) { const a0 = await loadAcct(id); rqN.set(id, a0 ? (a0.rq || []).length : 0); }
      const iv = (invites.get(id) || []).filter((x) => Date.now() - x.ts < 180000); invites.delete(id);
      return jsonRes(res, 200, { iv, rq: rqN.get(id) || 0 });
    }
    if (p === '/api/acct/register') {
      if (!allow(ip, 'reg', 8, 3600000)) return jsonRes(res, 429, { err: 'rate' });
      const id = rndStr(10, CODE_ALPHA); const code = rndStr(16, CODE_ALPHA); const token = crypto.randomBytes(24).toString('hex');
      if (badIn(b.name)) return jsonRes(res, 200, { err: 'badname' });
      const im = sanitizeImport(b.imp);
      const a = { id, name: cleanName(b.name), av: cleanAv(b.av), created: Date.now(), eq: null, ch: sha(code), st: im.st, daily: im.daily, ach: im.ach, lastRep: 0, fl: sanitizeFlame(b.fl), lbs: { w: 0, ms: 0, cs: 0, dw: 0 } };
      a.st.fb = Math.max(a.st.fb || 0, a.fl.best);
      await saveAcct(a); await kv.set('c:' + a.ch, id); await kv.set('t:' + sha(token), id, 15552000); setTimeout(seasonAutoTick, 200);
      return jsonRes(res, 200, { token, code: code.replace(/(.{4})/g, '$1-').slice(0, 19), acct: pubAcct(a) });
    }
    if (p === '/api/acct/login') {
      if (!allow(ip, 'login', 12, 600000)) return jsonRes(res, 429, { err: 'rate' });
      const code = String(b.code || '').toUpperCase().replace(/[^A-Z0-9]/g, ''); if (code.length !== 16) return jsonRes(res, 200, { err: 'notfound' });
      const id = await kv.get('c:' + sha(code)); const a = id ? await loadAcct(id) : null; if (!a) return jsonRes(res, 200, { err: 'notfound' }); if (a.ban) return jsonRes(res, 200, { err: 'ban' });
      const token = crypto.randomBytes(24).toString('hex'); await kv.set('t:' + sha(token), a.id, 15552000);
      return jsonRes(res, 200, { token, acct: pubAcct(a) });
    }
    if (p === '/api/acct/google') {
      if (!allow(ip, 'ggl', 20, 600000)) return jsonRes(res, 429, { err: 'rate' });
      const cred = String(b.credential || ''); if (cred.length < 100 || cred.length > 4000) return jsonRes(res, 200, { err: 'bad' });
      let info; try { const r = await fetch(TOKENINFO + '?id_token=' + encodeURIComponent(cred)); info = await r.json(); if (!r.ok) return jsonRes(res, 200, { err: 'bad' }); } catch (e) { return jsonRes(res, 200, { err: 'net' }); }
      if (!info || info.aud !== GOOGLE_CID || !info.sub || !/^[0-9]{5,30}$/.test(String(info.sub)) || (+info.exp || 0) * 1000 < Date.now() || !/^https:\/\/accounts\.google\.com$|^accounts\.google\.com$/.test(String(info.iss || ''))) return jsonRes(res, 200, { err: 'bad' });
      const token = crypto.randomBytes(24).toString('hex'); let id = await kv.get('gs:' + sha(info.sub)); let a = id ? await loadAcct(id) : null; let fresh = false;
      if (a && a.ban) return jsonRes(res, 200, { err: 'ban' });
      if (!a) {
        if (!allow(ip, 'reg', 8, 3600000)) return jsonRes(res, 429, { err: 'rate' });
        id = rndStr(10, CODE_ALPHA); const im = sanitizeImport(b.imp); fresh = true;
        a = { id, name: cleanName(b.name || info.given_name || info.name), av: cleanAv(b.av), created: Date.now(), eq: null, ch: null, gs: sha(info.sub), st: im.st, daily: im.daily, ach: im.ach, lastRep: 0, fl: sanitizeFlame(b.fl), lbs: { w: 0, ms: 0, cs: 0, dw: 0 } };
        a.st.fb = Math.max(a.st.fb || 0, a.fl.best);
        await saveAcct(a); await kv.set('gs:' + sha(info.sub), id); setTimeout(seasonAutoTick, 200);
      }
      { const v = vipOf(info); if (v && a.vip !== v) { a.vip = v; a.av = v; await saveAcct(a); } }
      { const em = emOf(info); if (em && a.em !== em) { a.em = em; await liteSave(a); await kv.set('em:' + sha(em), a.id); } } /* owner-only: shown in the Discord /player card, never in pubAcct */
      await kv.set('t:' + sha(token), a.id, 15552000);
      return jsonRes(res, 200, { token, fresh, google: true, acct: pubAcct(a) });
    }
    const a = await authed(b); if (!a) return jsonRes(res, 200, { err: 'auth' });
    await drApply(a);
    if (p === '/api/acct/link') { /* add a Google sign-in to an account that was made with a recovery code (same account, two ways in) */
      if (!allow(ip, 'lnk', 10, 600000)) return jsonRes(res, 429, { err: 'rate' });
      if (a.gs) return jsonRes(res, 200, { err: 'already', acct: pubAcct(a) });
      const cred = String(b.credential || ''); if (cred.length < 100 || cred.length > 4000) return jsonRes(res, 200, { err: 'bad' });
      let info; try { const r = await fetch(TOKENINFO + '?id_token=' + encodeURIComponent(cred)); info = await r.json(); if (!r.ok) return jsonRes(res, 200, { err: 'bad' }); } catch (e) { return jsonRes(res, 200, { err: 'net' }); }
      if (!info || info.aud !== GOOGLE_CID || !info.sub || !/^[0-9]{5,30}$/.test(String(info.sub)) || (+info.exp || 0) * 1000 < Date.now() || !/^https:\/\/accounts\.google\.com$|^accounts\.google\.com$/.test(String(info.iss || ''))) return jsonRes(res, 200, { err: 'bad' });
      const ex = await kv.get('gs:' + sha(info.sub)); if (ex && String(ex) !== a.id) return jsonRes(res, 200, { err: 'taken' });
      a.gs = sha(info.sub); await kv.set('gs:' + sha(info.sub), a.id);
      { const v = vipOf(info); if (v && a.vip !== v) { a.vip = v; a.av = v; } const em = emOf(info); if (em) { a.em = em; await kv.set('em:' + sha(em), a.id); } }
      await saveAcct(a); return jsonRes(res, 200, { ok: 1, acct: pubAcct(a) });
    }
    if (p === '/api/acct/me') { if ((await seasonRoll(a)) | (await weekRoll(a))) await saveAcct(a); return jsonRes(res, 200, { acct: pubAcct(a) }); }
    if (p === '/api/acct/week') { if (await weekRoll(a)) await saveAcct(a); const wk = weekAt(); let rank = 0; if (a.wk && a.wk.k === wk.key) { const r = await kv.zrank('lb:wk:' + wk.key, a.id); rank = r == null ? 0 : r + 1; } return jsonRes(res, 200, { wk, on: WK_ON, rank, acct: pubAcct(a) }); }
    if (p === '/api/acct/season') { if (await seasonRoll(a)) await saveAcct(a); const sn = seasonAt(); let rank = 0; if (sn.n && a.se && a.se.k === sn.key) { const r = await kv.zrank('lb:se:' + sn.key, a.id); rank = r == null ? 0 : r + 1; } return jsonRes(res, 200, { sn, rank, acct: pubAcct(a) }); }
    if (p === '/api/acct/quest') { const q = cleanQuest(b.q); if (!q) return jsonRes(res, 200, { err: 'bad' }); a.q = mergeQuest(a.q, q); await kv.set('a:' + a.id, JSON.stringify(a)); return jsonRes(res, 200, { q: a.q }); }
    if (p === '/api/acct/friends') {
      const ids = (a.fr || []).concat(a.rq || []); const raws = await kv.mget(ids.map((i) => 'a:' + i)); const objs = {};
      raws.forEach((r, i) => { if (r) { try { objs[ids[i]] = JSON.parse(typeof r === 'string' ? r : JSON.stringify(r)); } catch (e) { /* skip */ } } });
      const fr0 = (a.fr || []).length, rq0 = (a.rq || []).length; a.fr = (a.fr || []).filter((i) => objs[i]); a.rq = (a.rq || []).filter((i) => objs[i]); if (a.fr.length !== fr0 || a.rq.length !== rq0) await liteSave(a);
      rqN.set(a.id, a.rq.length);
      const friends = a.fr.map((i) => Object.assign(friendView(objs[i]), { vs: (a.vs && a.vs[i]) || null })).sort((x, y) => (y.on - x.on) || x.name.localeCompare(y.name));
      return jsonRes(res, 200, { code: a.id, friends, reqs: a.rq.map((i) => ({ id: i, name: objs[i].name, av: objs[i].av || '', lv: lvOfXp(objs[i].st && objs[i].st.xp) })) });
    }
    if (p === '/api/acct/fadd') {
      if (!allow(ip, 'fadd', 40, 3600000)) return jsonRes(res, 429, { err: 'rate' });
      const code = normCode(b.code); if (code.length !== 10) return jsonRes(res, 200, { err: 'notfound' }); if (code === a.id) return jsonRes(res, 200, { err: 'self' });
      const o = await loadAcct(code); if (!o) return jsonRes(res, 200, { err: 'notfound' });
      a.fr = a.fr || []; o.fr = o.fr || []; if (a.fr.includes(o.id)) return jsonRes(res, 200, { err: 'already' });
      if (b.inv && !a.rb && !a.rbd && Date.now() - (a.created || 0) < REF_DAYS * 86400000 && o.rb !== a.id) { a.rb = o.id; await liteSave(a); } /* v41: remember who invited this new player */
      if ((a.rq || []).includes(o.id) || o.fr.includes(a.id)) { if (a.fr.length >= 50 || o.fr.length >= 50) return jsonRes(res, 200, { err: 'maxfr' }); linkFriends(a, o); await Promise.all([liteSave(a), liteSave(o)]); return jsonRes(res, 200, { ok: 'friends', name: o.name }); }
      o.rq = o.rq || []; if (!o.rq.includes(a.id)) { if (o.rq.length >= 30) return jsonRes(res, 200, { err: 'full' }); o.rq.push(a.id); rqN.set(o.id, o.rq.length); await liteSave(o); pushTo(o.id, 'fr', 'frq', { name: pTxt(a.name) }, '/', 'nl-fr-' + a.id, { ttl: 86400 }); }
      return jsonRes(res, 200, { ok: 'sent', name: o.name });
    }
    if (p === '/api/acct/faccept' || p === '/api/acct/fdecline') {
      const id = normCode(b.id); a.rq = a.rq || []; if (!a.rq.includes(id)) return jsonRes(res, 200, { ok: 1 });
      if (p === '/api/acct/fdecline') { a.rq = a.rq.filter((x) => x !== id); rqN.set(a.id, a.rq.length); await liteSave(a); return jsonRes(res, 200, { ok: 1 }); }
      const o = await loadAcct(id); if (!o) { a.rq = a.rq.filter((x) => x !== id); await liteSave(a); return jsonRes(res, 200, { ok: 1 }); }
      if ((a.fr || []).length >= 50 || (o.fr || []).length >= 50) return jsonRes(res, 200, { err: 'maxfr' });
      linkFriends(a, o); await Promise.all([liteSave(a), liteSave(o)]); pushTo(o.id, 'fr', 'fra', { name: pTxt(a.name) }, '/', 'nl-fa-' + a.id, { ttl: 86400 }); return jsonRes(res, 200, { ok: 1 });
    }
    if (p === '/api/acct/fremove') {
      const id = normCode(b.id); a.fr = (a.fr || []).filter((x) => x !== id); if (a.vs) delete a.vs[id]; await liteSave(a);
      const o = await loadAcct(id); if (o) { o.fr = (o.fr || []).filter((x) => x !== a.id); if (o.vs) delete o.vs[a.id]; await liteSave(o); }
      return jsonRes(res, 200, { ok: 1 });
    }
    if (p === '/api/acct/invite') {
      const to = normCode(b.to); const code = String(b.code || '').toUpperCase(); if (!(a.fr || []).includes(to) || !/^[A-Z0-9]{4}$/.test(code)) return jsonRes(res, 200, { err: 'bad' });
      if (!allow('acc:' + a.id, 'inv', 20, 60000)) return jsonRes(res, 429, { err: 'rate' });
      const list = (invites.get(to) || []).filter((x) => !(x.from === a.id && x.code === code)).concat({ from: a.id, name: a.name, code, ts: Date.now() }).slice(-5); invites.set(to, list);
      const pp = pres.get(to); if (!(pp && Date.now() - pp.t < 40000)) pushTo(to, 'inv', 'inv', { name: pTxt(a.name), code }, '/?room=' + code, 'nl-inv-' + code, { ttl: 180, urgency: 'high' });
      return jsonRes(res, 200, { ok: 1, on: !!(pp && Date.now() - pp.t < ONLINE_MS) });
    }
    /* v49: Web Push subscriptions and switches */
    if (p === '/api/acct/pushinfo') { const ps = await psGet(a.id); const V = await vapidGet(); return jsonRes(res, 200, { key: V.pub, pr: ps.pr, n: ps.s.length, has: !!(b.ep && ps.s.some((x) => x.ep === b.ep)) }); }
    if (p === '/api/acct/pushsub') {
      const sb = b.sub || {}; const k = sb.keys || {}; if (!pushEpOk(sb.endpoint) || typeof k.p256dh !== 'string' || typeof k.auth !== 'string' || unb64u(k.p256dh).length !== 65 || unb64u(k.auth).length !== 16) return jsonRes(res, 200, { err: 'bad' });
      if (!allow('acc:' + a.id, 'psub', 20, 3600000)) return jsonRes(res, 429, { err: 'rate' });
      const ps = await psGet(a.id); ps.s = ps.s.filter((x) => x.ep !== sb.endpoint); ps.s.push({ ep: sb.endpoint, k: { p: k.p256dh, a: k.auth }, lg: pLg(b.lg), t: Date.now() }); while (ps.s.length > 5) ps.s.shift();
      await psSave(a.id, ps); return jsonRes(res, 200, { ok: 1, pr: ps.pr, n: ps.s.length });
    }
    if (p === '/api/acct/pushunsub') { const ps = await psGet(a.id); ps.s = ps.s.filter((x) => x.ep !== b.ep); await psSave(a.id, ps); return jsonRes(res, 200, { ok: 1, n: ps.s.length }); }
    if (p === '/api/acct/pushpref') { const ps = await psGet(a.id); PS_KINDS.forEach((kk) => { if (kk in (b.pr || {})) ps.pr[kk] = b.pr[kk] ? 1 : 0; }); if (b.lg) ps.s.forEach((x) => { if (x.ep === b.ep) x.lg = pLg(b.lg); }); await psSave(a.id, ps); return jsonRes(res, 200, { ok: 1, pr: ps.pr }); }
    if (p === '/api/acct/pushtest') { if (!allow('acc:' + a.id, 'ptest', 4, 60000)) return jsonRes(res, 429, { err: 'rate' }); const n = await pushTo(a.id, 'test', 'test', {}, '/', 'nl-test', { ttl: 60, urgency: 'high' }); return jsonRes(res, 200, { ok: 1, sent: n }); }
    if (p === '/api/acct/logout') { tokCache.delete(sha(b.token)); pres.delete(a.id); await kv.del('t:' + sha(b.token)); return jsonRes(res, 200, {}); }
    if (p === '/api/acct/profile') { if (badIn(b.name)) return jsonRes(res, 200, { err: 'badname' }); if (typeof b.name === 'string' && b.name.trim()) a.name = cleanName(b.name); if (typeof b.av === 'string') a.av = (a.vip && b.av === a.vip) ? a.vip : cleanAv(b.av); if ('eq' in b) a.eq = typeof b.eq === 'string' && /^[a-z0-9_]{1,20}$/.test(b.eq) ? b.eq : null; await saveAcct(a); return jsonRes(res, 200, { acct: pubAcct(a) }); }
    if (p === '/api/acct/rename') { if (badIn(b.name)) return jsonRes(res, 200, { err: 'badname' }); a.name = cleanName(b.name); await saveAcct(a); return jsonRes(res, 200, { acct: pubAcct(a) }); }
    if (p === '/api/acct/loginclaim') { /* daily login reward: one claim per Taiwan day; the streak grows when you claim on consecutive days */
      const td = twDay(); const L = a.lg || (a.lg = { d: '', n: 0, b: 0, t: 0 }); if (L.d === td) return jsonRes(res, 200, { acct: pubAcct(a), dup: true });
      L.n = L.d === twDay(Date.now() - 86400000) ? L.n + 1 : 1; L.d = td; L.b = Math.max(L.b || 0, L.n); L.t = (L.t || 0) + 1; const xp = LOGIN_XP[(L.n - 1) % LOGIN_XP.length]; a.st.xp = Math.min(60000, (a.st.xp || 0) + xp);
      await saveAcct(a); return jsonRes(res, 200, { acct: pubAcct(a), xp, n: L.n });
    }
    if (p === '/api/acct/dclink') { /* v41: one-time code that links this account to a Discord user (typed as /連結 in Discord) */
      if (!allow('acc:' + a.id, 'dl', 8, 3600000)) return jsonRes(res, 429, { err: 'rate' });
      const code = rndStr(6, CODE_ALPHA); await kv.set('dl:' + code, a.id, 600); return jsonRes(res, 200, { code, ttl: 600 });
    }
    if (p === '/api/acct/dcunlink') { if (a.dc) { await kv.del('dcu:' + a.dc); delete a.dc; await liteSave(a); } return jsonRes(res, 200, { acct: pubAcct(a) }); }
    if (p === '/api/acct/rbseen') { if (a.rbu) { a.rbu = 0; await liteSave(a); } return jsonRes(res, 200, { acct: pubAcct(a) }); }
    if (p === '/api/acct/cos') { const ok = (v) => (typeof v === 'string' && /^[a-z0-9]{1,12}$/.test(v)) ? v : ''; a.cos = { cb: ok(b.cb), tb: ok(b.tb) }; await saveAcct(a); return jsonRes(res, 200, { acct: pubAcct(a) }); }
    if (p === '/api/acct/nbclaim') {
      const id = String(b.id || ''), t = NB_TASKS.find((x) => x.id === id); const inWin = Date.now() - (a.created || 0) < NB_DAYS * 86400000;
      if (!t || !inWin) return jsonRes(res, 200, { err: 'nb', acct: pubAcct(a) });
      if (a.nb && a.nb[id]) return jsonRes(res, 200, { err: 'done', acct: pubAcct(a) });
      if (!t.ok(a)) return jsonRes(res, 200, { err: 'notyet', acct: pubAcct(a) });
      if (!(await kv.setnx('nb:' + a.id + ':' + id, '1', 864000))) return jsonRes(res, 200, { err: 'done', acct: pubAcct(a) });
      a.nb = a.nb || {}; a.nb[id] = 1; let xp = t.xp; if (NB_TASKS.every((x) => a.nb[x.id])) { a.nb.all = 1; xp += NB_ALL_XP; }
      a.st.xp = Math.min(60000, (a.st.xp || 0) + xp); await saveAcct(a); return jsonRes(res, 200, { acct: pubAcct(a), xp, all: !!a.nb.all });
    }
    /* v44: "good sport" thumbs-up after a game. The server only accepts it when both players reported that same game (so nobody can like a stranger), once per pair per game, 20 a day */
    if (p === '/api/acct/like') {
      const gid = String(b.gid || '').slice(0, 40), to = String(b.to || ''); if (!gid || !/^[A-Za-z0-9_-]{4,40}$/.test(to)) return jsonRes(res, 200, { err: 'bad' });
      if (!allow('acc:' + a.id, 'like', 30, 60000)) return jsonRes(res, 429, { err: 'rate' });
      const [mine, tid] = await Promise.all([kv.get('gp:' + gid + ':' + a.id), kv.get('gu:' + gid + ':' + to)]);
      if (!mine || !tid) return jsonRes(res, 200, { err: 'wait' });
      const T = String(tid); if (T === a.id) return jsonRes(res, 200, { err: 'self' });
      const dk = twDay(); if (!a.lkg || a.lkg.d !== dk) a.lkg = { d: dk, n: 0 }; if (a.lkg.n >= LIKE_DAY) return jsonRes(res, 200, { err: 'cap', acct: pubAcct(a) });
      if (!(await kv.setnx('lk:' + gid + ':' + a.id + ':' + T, '1', 86400))) return jsonRes(res, 200, { err: 'done', acct: pubAcct(a) });
      const o = await loadAcct(T); if (!o || o.ban) return jsonRes(res, 200, { err: 'bad' });
      a.lkg.n++; await liteSave(a);
      o.lk = (o.lk || 0) + 1; o.lku = (o.lku || 0) + 1; const wk = weekAt().key; if (!o.lkw || o.lkw.k !== wk) o.lkw = { k: wk, n: 0 }; o.lkw.n++; await liteSave(o); await kv.zadd('lb:lk:' + wk, o.lkw.n, o.id);
      pushTo(o.id, 'fr', 'lk', { name: pTxt(a.name) }, '/', 'nl-lk-' + a.id, { ttl: 86400 });
      return jsonRes(res, 200, { ok: 1, acct: pubAcct(a) });
    }
    if (p === '/api/acct/lkseen') { if (a.lku) { a.lku = 0; await liteSave(a); } return jsonRes(res, 200, { acct: pubAcct(a) }); }
    /* v44: friends-only leaderboard (me + my friends) */
    if (p === '/api/acct/fboard') {
      const ids = (a.fr || []).slice(0, 50); const raws = await kv.mget(ids.map((i) => 'a:' + i)); const sn = seasonAt(), wk = weekAt().key, td = twDay(); const rows = [];
      const mk = (o) => { const st = o.st || {}; return { id: o.id, name: o.name, av: o.av || '', eq: o.eq || null, lv: lvOfXp(st.xp), xp: st.xp || 0, w: st.wins || 0, ms: st.maxStreak || 0, p: st.played || 0, sp: sn.n && o.se && o.se.k === sn.key ? o.se.pts : 0, dw: o.dw && o.dw.d === td ? o.dw.n : 0, lk: o.lk || 0, me: o.id === a.id ? 1 : 0 }; };
      rows.push(mk(a)); raws.forEach((r) => { if (r) { try { const o = JSON.parse(typeof r === 'string' ? r : JSON.stringify(r)); if (o && !o.ban) rows.push(mk(o)); } catch (e) { /* skip */ } } });
      return jsonRes(res, 200, { rows, wk, season: sn.n ? 1 : 0 });
    }
    if (p === '/api/acct/hist') return jsonRes(res, 200, { h: (a.gh || []).slice(-60).reverse() });
    if (p === '/api/acct/cloud') { /* v51: things that follow the account, not the device (daily puzzle record, blocked list, "seen" flags, language / accessibility / hand-sort settings) */
      if (!allow(ip, 'cloud', 300, 600000)) return jsonRes(res, 429, { err: 'rate' });
      const set = b && b.set && typeof b.set === 'object' && !Array.isArray(b.set) ? b.set : null; if (!set) return jsonRes(res, 200, { cl: a.cl || null });
      const cl = Object.assign({}, a.cl || {}); let n = 0;
      for (const k of Object.keys(set)) { if (!CLOUD_KEYS.has(k)) continue; const v = set[k]; if (v === null || v === '') { delete cl[k]; n++; continue; } if (typeof v !== 'string' || v.length > 24000) continue; cl[k] = v; n++; }
      if (Object.keys(cl).length > 40) return jsonRes(res, 200, { err: 'toomany' });
      if (n) { a.cl = Object.keys(cl).length ? cl : null; await saveAcct(a); }
      return jsonRes(res, 200, { cl: a.cl || null });
    }
    /* v54: earned achievements are kept on the account (before, only the ones imported at sign-up were) */
    if (p === '/api/acct/ach') {
      if (!allow(ip, 'ach', 120, 600000)) return jsonRes(res, 429, { err: 'rate' });
      const ids = Array.isArray(b.ids) ? b.ids.slice(0, 60) : []; const own = a.ach && typeof a.ach === 'object' ? a.ach : (a.ach = {}); let ch = 0;
      ids.forEach((k) => { if (typeof k === 'string' && /^[a-z0-9_]{1,20}$/.test(k) && !own[k] && Object.keys(own).length < 80) { own[k] = Date.now(); ch++; } });
      if (ch) await saveAcct(a);
      return jsonRes(res, 200, { ach: own });
    }
    if (p === '/api/acct/pp') { a.pp = b.on ? 1 : 0; await saveAcct(a); return jsonRes(res, 200, { acct: pubAcct(a) }); }
    if (p === '/api/acct/equip') { a.eq = typeof b.eq === 'string' && /^[a-z0-9_]{1,20}$/.test(b.eq) ? b.eq : null; await saveAcct(a); return jsonRes(res, 200, { acct: pubAcct(a) }); }
    if (p === '/api/acct/delete') { tokCache.delete(sha(b.token)); pres.delete(a.id); delete lbCache.wins; delete lbCache.streak; delete lbCache.daily; delete lbCache.today; delete lbCache.today; await Promise.all([kv.del('a:' + a.id), a.ch ? kv.del('c:' + a.ch) : null, a.gs ? kv.del('gs:' + a.gs) : null, kv.del('t:' + sha(b.token)), kv.zrem('lb:wins', a.id), kv.zrem('lb:streak', a.id), kv.zrem('lb:daily', a.id), kv.zrem('lb:xp', a.id), kv.zrem('lb:ref', a.id), kv.zrem('idx:acct', a.id), kv.zrem('lb:se:' + (seasonAt().key || '-'), a.id), kv.zrem('lb:wk:' + weekAt().key, a.id), kv.zrem('lb:dd:' + twDay(), a.id)]); delete lbCache.week; delete lbCache.dscore; return jsonRes(res, 200, {}); }
    if (p === '/api/acct/report') {
      const gid = String(b.gid || '').slice(0, 40); if (!gid) return jsonRes(res, 200, { err: 'bad' });
      if (Date.now() - (a.lastRep || 0) < REP_GAP) return jsonRes(res, 200, { err: 'fast', acct: pubAcct(a) });
      if (await kv.get('g:' + a.id + ':' + gid)) return jsonRes(res, 200, { acct: pubAcct(a), dup: true }); /* v46: the mark is written after the save, so a crash in between can't swallow a game */
      const st = a.st, win = !!b.win; const L = a.lbs || (a.lbs = { w: st.wins, ms: st.maxStreak, cs: st.streak, dw: st.dailyWins }); const packs = num(b.packs, 12), swat = num(b.swat, 10), turns = num(b.turns, 999);
      st.played++; a.lastRep = Date.now();
      /* v47: festival looks are granted by the first game reported while the festival is on */
      let feNew = []; { const fl = festCur(festNowMs()); if (fl.length) { const own = a.fe || (a.fe = []); fl.forEach((w) => { if (!own.includes(w.id)) { own.push(w.id); feNew.push(w.id); } }); } }
      /* plausibility: no more than LB_BURST reports in 10 minutes and LB_DAYCAP per day count for the boards (the game still counts for the profile) */
      const nowT = Date.now(); a.rr = (a.rr || []).filter((x) => nowT - x < LB_BURST_MS); a.rr.push(nowT); const twp = twDay(); if (!a.pc || a.pc.d !== twp) a.pc = { d: twp, n: 0 }; a.pc.n++;
      const counted = a.rr.length <= LB_BURST && a.pc.n <= LB_DAYCAP;
      await seasonRoll(a); { const sn = seasonAt(); if (sn.n) { const tw2 = twDay(); if (!a.sd || a.sd.d !== tw2) a.sd = { d: tw2, n: 0 }; a.sd.n++; const botG = b.hu === 0; if (botG) a.sd.b = (a.sd.b || 0) + 1; if (!a.se || a.se.k !== sn.key) a.se = { k: sn.key, pts: 0, w: 0, p: 0 }; if (botG ? a.sd.b <= SEASON_BOTCAP : a.sd.n - (a.sd.b || 0) <= SEASON_DAYCAP) { a.se.p++; if (win) a.se.w++; a.se.pts += botG ? (win ? SEASON_BWIN : SEASON_BPLAY) : (win ? SEASON_WIN : SEASON_PLAY); await kv.zadd('lb:se:' + sn.key, a.se.pts, a.id); } } }
      if (counted) gmAdd(gid, b, win, packs, swat);
      { const ru = String(b.ru || ''); const wkk = weekAt().key; const ops = [kv.set('gp:' + gid + ':' + a.id, '1', 21600), kv.zadd('wr:p:' + wkk, Date.now(), a.id)]; if (/^[A-Za-z0-9_-]{4,40}$/.test(ru)) ops.push(kv.set('gu:' + gid + ':' + ru, a.id, 21600)); await Promise.all(ops).catch(() => { }); }
      if (WK_ON && counted) await weekAdd(a, win, packs, swat, num(b.chase, 30), num(b.trade, 30), num(b.np, 99));
      { const pl = num(b.pl, 99), np = num(b.np, 99); if (pl >= 1 && np >= 2 && (a.fr || []).length) await friendVs(a, gid, pl).catch(() => { }); }
      const dd = dn(b.day), td = Math.floor(Date.now() / 86400000); if (dd !== null && Math.abs(dd - td) <= 1) { a.fl = flameStep(a.fl, b.day); st.fb = Math.max(st.fb || 0, a.fl.best); } { const em = evNow(); const gxp = num(b.gx, 160); const ex = em ? Math.round(gxp * (em.mult - 1)) : 0; st.xp = Math.min(60000, (st.xp || 0) + num(b.xp, 400) + ex); } st.qd = Math.min(800, (st.qd || 0) + num(b.qd, 10));
      /* v50: secret recipe mission: the client says which mission it took and whether it was done, the server owns the XP table, halves it for games with no other human, and caps the day */
      let mx = 0; { const mid = String(b.mi || ''); if (b.mo === 1 && counted && !b.daily && Object.prototype.hasOwnProperty.call(MIS_XP, mid)) { if (!a.mxd || a.mxd.d !== twp) a.mxd = { d: twp, n: 0 }; mx = Math.max(0, Math.min(Math.round(MIS_XP[mid] * (b.hu === 0 ? 0.5 : 1)), MIS_DAYCAP - a.mxd.n)); if (mx > 0) { a.mxd.n += mx; st.xp = Math.min(60000, (st.xp || 0) + mx); st.mc = Math.min(9999, (st.mc || 0) + 1); } } }
      if (win) { st.wins = Math.min(st.wins + 1, st.played); st.streak++; st.maxStreak = Math.max(st.maxStreak, st.streak); if (turns && (!st.best || turns < st.best)) st.best = turns; } else st.streak = 0;
      if (counted) { if (win) { L.w++; L.cs++; L.ms = Math.max(L.ms, L.cs); } else L.cs = 0; }
      st.packs += packs; st.swat += swat; st.chase += num(b.chase, 30); st.trade += num(b.trade, 30); st.maxPacks = Math.max(st.maxPacks, packs); st.maxSwat = Math.max(st.maxSwat, swat);
      if (win && counted) { const tw = twDay(); if (!a.dw || a.dw.d !== tw) a.dw = { d: tw, n: 0 }; a.dw.n++; await kv.zadd('lb:dw:' + tw, a.dw.n, a.id); }
      const today = twDay(); const yest = twDay(Date.now() - 86400000);
      /* v46: a challenge started before midnight (Taiwan time) and finished after it still belongs to the day it was started, so accept today or yesterday */
      const dayD = b.daily === today || b.daily === yest ? b.daily : ''; if (b.daily && !dayD) { a.rj = (a.rj || []).slice(-9); a.rj.push({ t: Date.now(), w: win ? 1 : 0, got: String(b.daily).slice(0, 12), srv: today }); }
      if (win && dayD && !(a.daily[dayD] && a.daily[dayD].win)) { a.daily[dayD] = { win: true }; st.dailyWins++; if (counted) L.dw++; const ks = Object.keys(a.daily).sort(); while (ks.length > 90) delete a.daily[ks.shift()]; }
      /* v40: daily challenge score board (same starting deck for everybody): points, then cards, then fewer turns */
      let dr = null;
      if (dayD && counted) { const tn = Math.min(99, turns), dc2 = Math.min(num(b.dc, 12), packs), dp2 = Math.min(num(b.dp, 12), packs * 2), sc2 = dp2 * 10000 + dc2 * 100 + (99 - tn); /* plausibility: points never exceed twice the packs, cards never exceed the packs */ if (!a.dd || a.dd.d !== dayD || sc2 > a.dd.s) { a.dd = { d: dayD, s: sc2 }; await kv.zadd('lb:dd:' + dayD, sc2, a.id); delete lbCache.dscore; } }
      /* v41: invite reward (the invited player's first reported game pays both sides) */
      let rw = null;
      if (a.rb && !a.rbd && evRefOn()) { a.rbd = 1; const o = a.rb !== a.id ? await loadAcct(a.rb) : null; st.xp = Math.min(60000, (st.xp || 0) + REF_XP); rw = { xp: REF_XP }; if (o && o.st && (o.rbn || 0) < REF_MAX) { o.rbn = (o.rbn || 0) + 1; o.rbu = (o.rbu || 0) + REF_XP; o.st.xp = Math.min(60000, (o.st.xp || 0) + REF_XP); await liteSave(o); await kv.zadd('lb:ref', o.rbn, o.id).catch(() => { }); } }
      let ms = null; { const sn2 = seasonAt(); if (sn2.n && a.se && a.se.k === sn2.key) { const sm = a.sm && a.sm.k === sn2.key ? a.sm : (a.sm = { k: sn2.key, n: 0 }); const got = []; while (sm.n < SE_MS.length && a.se.pts >= SE_MS[sm.n].p) { got.push(SE_MS[sm.n]); st.xp = Math.min(60000, (st.xp || 0) + SE_MS[sm.n].xp); sm.n++; } if (got.length) ms = got; } }
      if (a.dc && DC_BOT && Date.now() - (a.dcs || 0) > 3600000) { a.dcs = Date.now(); dcSyncRoles(a).catch(() => { }); }
      /* v46: recent games (newest last, 60 kept): shown in the profile and handy when a player says "my win did not count" */
      { const gh = a.gh || (a.gh = []); gh.push({ t: Date.now(), w: win ? 1 : 0, k: packs, s: swat, n: Math.min(turns, 999), pl: num(b.pl, 99), np: num(b.np, 99), hu: b.hu === 0 ? 0 : 1, d: dayD ? 1 : 0, c: counted ? 1 : 0, x: num(b.xp, 400) + mx, ds: dayD || '' }); while (gh.length > 60) gh.shift(); }
      await saveAcct(a); delete lbCache.wins; delete lbCache.streak; delete lbCache.daily; delete lbCache.today; delete lbCache.season; delete lbCache.week;
      if (dayD && a.dd && a.dd.d === dayD) { const rk = await kv.zrank('lb:dd:' + dayD, a.id).catch(() => null); if (rk !== null && rk !== undefined) dr = { r: rk + 1, n: await kv.zcard('lb:dd:' + dayD).catch(() => 0) }; }
      await kv.set('g:' + a.id + ':' + gid, '1', 604800);
      return jsonRes(res, 200, { acct: pubAcct(a), dr, rw, ms, fe: feNew, mx });
    }
    return jsonRes(res, 404, { err: 'nf' });
  };
  const LOCKED = p !== '/api/acct/ping' && p !== '/api/acct/register' && p !== '/api/acct/login' && p !== '/api/acct/google';
  readJson(req, res, async (b) => {
    const id = LOCKED && b && typeof b.token === 'string' ? await tokId(b.token) : null;
    if (id) return withAcctLock(id, () => acctBody(b));
    return acctBody(b);
  });
}

/* ================= v49: Web Push (no dependencies: VAPID + RFC 8291 aes128gcm with Node's own crypto) ================= */
const PUSH_HOST_RE = /(^|\.)(googleapis\.com|push\.services\.mozilla\.com|mozaws\.net|push\.apple\.com|notify\.windows\.com)$/i;
const PUSH_T0 = Date.now(); const PUSH_TEST = process.env.NL_PUSH_TEST === '1'; /* tests only: allow a plain-http localhost endpoint */
const b64u = (buf) => Buffer.from(buf).toString('base64').replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
const unb64u = (s) => Buffer.from(String(s || '').replace(/-/g, '+').replace(/_/g, '/'), 'base64');
const pushEpOk = (ep) => { try { if (typeof ep !== 'string' || ep.length > 700) return false; const u = new URL(ep); if (PUSH_TEST && u.protocol === 'http:' && u.hostname === '127.0.0.1') return true; return u.protocol === 'https:' && !u.port && !u.username && PUSH_HOST_RE.test(u.hostname); } catch (e) { return false; } };
let vapidP = null;
function vapidGet() {
  if (vapidP) return vapidP;
  vapidP = (async () => {
    let o = null;
    if (process.env.VAPID_PUBLIC && process.env.VAPID_PRIVATE) o = { pub: process.env.VAPID_PUBLIC, d: process.env.VAPID_PRIVATE };
    else { try { const r = await kv.get('push:vapid'); if (r) o = JSON.parse(typeof r === 'string' ? r : JSON.stringify(r)); } catch (e) { /* generate below */ } }
    if (!o || !o.pub || !o.d) {
      const kp = crypto.generateKeyPairSync('ec', { namedCurve: 'P-256' }); const j = kp.privateKey.export({ format: 'jwk' });
      o = { pub: b64u(Buffer.concat([Buffer.from([4]), unb64u(j.x), unb64u(j.y)])), d: j.d };
      if (!(await kv.setnx('push:vapid', JSON.stringify(o), 315360000))) { try { const r = await kv.get('push:vapid'); const o2 = JSON.parse(typeof r === 'string' ? r : JSON.stringify(r)); if (o2 && o2.pub && o2.d) o = o2; } catch (e) { /* keep ours */ } }
    }
    const raw = unb64u(o.pub); const key = crypto.createPrivateKey({ key: { kty: 'EC', crv: 'P-256', d: o.d, x: b64u(raw.slice(1, 33)), y: b64u(raw.slice(33, 65)) }, format: 'jwk' });
    return { pub: o.pub, key };
  })().catch((e) => { vapidP = null; throw e; });
  return vapidP;
}
/* RFC 8291: encrypt the payload for one subscription -> aes128gcm body */
function pushEncrypt(sub, payload) {
  const ua = unb64u(sub.k.p), auth = unb64u(sub.k.a); if (ua.length !== 65 || auth.length !== 16) throw new Error('badkeys');
  const ecdh = crypto.createECDH('prime256v1'); const asPub = ecdh.generateKeys(); const secret = ecdh.computeSecret(ua);
  const salt = crypto.randomBytes(16);
  const ikm = Buffer.from(crypto.hkdfSync('sha256', secret, auth, Buffer.concat([Buffer.from('WebPush: info\0'), ua, asPub]), 32));
  const cek = Buffer.from(crypto.hkdfSync('sha256', ikm, salt, Buffer.from('Content-Encoding: aes128gcm\0'), 16));
  const nonce = Buffer.from(crypto.hkdfSync('sha256', ikm, salt, Buffer.from('Content-Encoding: nonce\0'), 12));
  const c = crypto.createCipheriv('aes-128-gcm', cek, nonce); const ct = Buffer.concat([c.update(Buffer.concat([Buffer.from(payload), Buffer.from([2])])), c.final(), c.getAuthTag()]);
  const hdr = Buffer.alloc(21); salt.copy(hdr, 0); hdr.writeUInt32BE(4096, 16); hdr.writeUInt8(65, 20);
  return Buffer.concat([hdr, asPub, ct]);
}
async function pushSend(sub, obj, opt) {
  opt = opt || {}; const V = await vapidGet(); const u = new URL(sub.ep);
  const body = pushEncrypt(sub, JSON.stringify(obj));
  const h64 = b64u(JSON.stringify({ typ: 'JWT', alg: 'ES256' })), p64 = b64u(JSON.stringify({ aud: u.origin, exp: Math.floor(Date.now() / 1000) + 12 * 3600, sub: SITE_URL }));
  const sig = crypto.sign('sha256', Buffer.from(h64 + '.' + p64), { key: V.key, dsaEncoding: 'ieee-p1363' });
  const headers = { Authorization: 'vapid t=' + h64 + '.' + p64 + '.' + b64u(sig) + ', k=' + V.pub, 'Content-Encoding': 'aes128gcm', 'Content-Type': 'application/octet-stream', 'Content-Length': body.length, TTL: String(opt.ttl || 3600), Urgency: opt.urgency || 'normal' };
  if (obj.g) headers.Topic = String(obj.g).replace(/[^A-Za-z0-9_-]/g, '').slice(0, 32) || undefined;
  if (!headers.Topic) delete headers.Topic;
  return new Promise((resolve) => {
    const mod = u.protocol === 'http:' ? http : require('https');
    const rq = mod.request({ hostname: u.hostname, port: u.port || (u.protocol === 'http:' ? 80 : 443), path: u.pathname + u.search, method: 'POST', headers, timeout: 9000 }, (rs) => { rs.resume(); rs.on('end', () => resolve(rs.statusCode)); });
    rq.on('timeout', () => { rq.destroy(); resolve(0); }); rq.on('error', () => resolve(0)); rq.end(body);
  });
}
/* per-account push record: ps:<id> = { s: [{ ep, k: { p, a }, lg, t }], pr: { inv, turn, fr, dl }, dl: 'YYYY-MM-DD' } (kept in memory too: only this server writes it) */
const psCache = new Map(); const PS_KINDS = ['inv', 'turn', 'fr', 'dl'];
const psBlank = () => ({ s: [], pr: { inv: 1, turn: 1, fr: 1, dl: 1 }, dl: '' });
async function psGet(id) {
  let o = psCache.get(id); if (o) return o;
  try { const r = await kv.get('ps:' + id); o = r ? JSON.parse(typeof r === 'string' ? r : JSON.stringify(r)) : null; } catch (e) { o = null; }
  o = o && Array.isArray(o.s) ? o : psBlank(); o.pr = Object.assign({ inv: 1, turn: 1, fr: 1, dl: 1 }, o.pr || {});
  if (psCache.size > 4000) psCache.clear(); psCache.set(id, o); return o;
}
async function psSave(id, o) { psCache.set(id, o); if (o.s.length) { await kv.set('ps:' + id, JSON.stringify(o)); await kv.zadd('idx:push', Date.now(), id); } else { await kv.del('ps:' + id); await kv.zrem('idx:push', id); } }
const pLg = (x) => (x === 'en' || x === 'ms' ? x : 'zh');
const pTxt = (s) => String(s == null ? '' : s).replace(/[\u0000-\u001f<>]/g, '').slice(0, 30);
const PMSG = {
  inv: (lg, x) => ({ zh: x.name + ' 邀你進房間 ' + x.code, en: x.name + ' invited you to room ' + x.code, ms: x.name + ' menjemput anda ke bilik ' + x.code }[lg]),
  turn: (lg) => ({ zh: '輪到你出牌了', en: 'It is your turn', ms: 'Giliran anda' }[lg]),
  frq: (lg, x) => ({ zh: x.name + ' 想加你為好友', en: x.name + ' sent you a friend request', ms: x.name + ' menghantar permintaan kawan' }[lg]),
  fra: (lg, x) => ({ zh: x.name + ' 接受了你的好友邀請', en: x.name + ' accepted your friend request', ms: x.name + ' menerima permintaan kawan anda' }[lg]),
  lk: (lg, x) => ({ zh: x.name + ' 給了你一個好牌品 👍', en: x.name + ' gave you a good-sport 👍', ms: x.name + ' memberi anda 👍 pemain baik' }[lg]),
  dl: (lg, x) => ({ zh: '今日挑戰和今日殘局在等你' + (x.ev ? '（限時經驗值 ×' + x.ev + '）' : ''), en: "Today's challenge and puzzle are waiting" + (x.ev ? ' (XP ×' + x.ev + ')' : ''), ms: 'Cabaran dan teka-teki hari ini menanti' + (x.ev ? ' (XP ×' + x.ev + ')' : '') }[lg]),
  test: (lg) => ({ zh: '推播設定成功，之後會像這樣通知你 🎉', en: 'Push is on. This is how alerts will look 🎉', ms: 'Pemberitahuan aktif. Beginilah rupanya 🎉' }[lg])
};
/* send one kind of alert to an account. kind = inv|turn|fr|dl|test (pref switch); msg = key of PMSG; returns how many devices got it */
async function pushTo(id, kind, msg, x, url, tag, opt) {
  try {
    const ps = await psGet(id); if (!ps.s.length || (kind !== 'test' && !ps.pr[kind])) return 0;
    let n = 0, drop = [];
    await Promise.all(ps.s.map(async (sub) => {
      const lg = pLg(sub.lg); const st = await pushSend(sub, { t: '🍛 Nasi Lemak', b: PMSG[msg](lg, x || {}), u: url || '/', g: tag || ('nl-' + kind), k: kind }, opt);
      if (st >= 200 && st < 300) n++; else if (st === 404 || st === 410) drop.push(sub.ep);
    }));
    if (drop.length) { ps.s = ps.s.filter((s) => !drop.includes(s.ep)); await psSave(id, ps); }
    return n;
  } catch (e) { return 0; }
}
/* "it is your turn": the page tells the server which seat id it holds in a room (with each ping); when the host's game state moves on to that seat we wait a few seconds and push if it is still their turn */
const turnWatch = new Map(); /* room code -> Map(seatId -> { id, t }) */
const turnSent = new Map(); /* accountId|room -> last push ms */
async function turnNote(id, code, uid) {
  const ps = await psGet(id); const w = turnWatch.get(code) || new Map();
  if (ps.s.length && ps.pr.turn && /^[A-Za-z0-9_\-]{3,40}$/.test(String(uid || ''))) { w.set(uid, { id, t: Date.now() }); turnWatch.set(code, w); } else { w.delete(uid); if (!w.size) turnWatch.delete(code); }
}
function turnHook(code, data) {
  const w = turnWatch.get(code); if (!w || !w.size || !data || typeof data.s !== 'string') return;
  let S; try { S = JSON.parse(data.s); } catch (e) { return; }
  if (!S || S.phase !== 'play' || !Array.isArray(S.players)) return;
  const cur = S.players[S.turn]; if (!cur || cur.bot || cur.left) return;
  const ent = w.get(cur.id); if (!ent || Date.now() - ent.t > 30 * 60000) return;
  const key = S.gid + ':' + S.turns;
  setTimeout(() => {
    try {
      const d = docs.get('rooms/' + code + '/game/state'); if (!d) return; const S2 = JSON.parse(JSON.parse(d.v).s);
      if (!S2 || S2.phase !== 'play' || S2.gid + ':' + S2.turns !== key || !S2.players[S2.turn] || S2.players[S2.turn].id !== cur.id) return;
      const k2 = ent.id + '|' + code; if (Date.now() - (turnSent.get(k2) || 0) < 45000) return; turnSent.set(k2, Date.now());
      if (turnSent.size > 3000) { const cut = Date.now() - 600000; for (const [k, v] of turnSent) if (v < cut) turnSent.delete(k); }
      pushTo(ent.id, 'turn', 'turn', {}, '/?room=' + code, 'nl-turn', { ttl: 120, urgency: 'high' });
    } catch (e) { /* ignore */ }
  }, 6000);
}
/* once a day at 19:00 Taiwan time: a reminder for people who have not played today's challenge */
let dlBusy = false;
async function dailyPushTick() {
  if (dlBusy || !ACCT_ON) return; const nowTw = new Date(Date.now() + 8 * 3600000); if (PUSH_TEST ? (Date.now() - PUSH_T0 < (+process.env.NL_PUSH_DL_AFTER || 0) * 1000) : nowTw.getUTCHours() < 19) return; const day = twDay();
  dlBusy = true;
  try {
    if (!(await kv.setnx('push:dl:' + day, '1', 172800))) return;
    const ids = (await kv.zall('idx:push')).slice(0, 4000); const em = evNow(); const ev = em && em.mult > 1 ? String(em.mult) : '';
    for (const id of ids) {
      const ps = await psGet(id); if (!ps.s.length || !ps.pr.dl || ps.dl === day) continue; ps.dl = day;
      const a = await loadAcct(id); if (!a || a.ban || (a.dd && a.dd.d === day) || (a.daily && a.daily[day])) { await psSave(id, ps); continue; }
      await psSave(id, ps); await pushTo(id, 'dl', 'dl', { ev }, '/', 'nl-daily', { ttl: 14400 });
    }
  } catch (e) { /* try again tomorrow */ } finally { dlBusy = false; }
}
setInterval(() => { dailyPushTick().catch(() => { }); }, PUSH_TEST ? 1500 : 5 * 60 * 1000);

/* ================= seasons: monthly, season 1 starts 2026-12-05 00:00 (UTC+8), every later season starts on the 5th ================= */
let SEASON1 = /^\d{4}-\d{2}-\d{2}$/.test(process.env.NL_SEASON1 || '') ? process.env.NL_SEASON1 : ''; /* seasons stay OFF until the Render env var NL_SEASON1=YYYY-MM-DD (the start date) is set */
const SEASON_WIN = 10, SEASON_PLAY = 2, SEASON_DAYCAP = 30, SEASON_FIN = 100;
const SEASON_BWIN = 4, SEASON_BPLAY = 1, SEASON_BOTCAP = 8; /* games against bots only: fewer points and a small daily limit (games with other people keep the full score) */

/* v43: public player card (opt-in): /p/<friend code> */
const escH = (x) => String(x).replace(/[&<>"']/g, (c) => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
async function handleProfilePage(req, res, id, ip) {
  if (!allow(ip, 'ppage', 60, 60000)) { res.writeHead(429); res.end(); return; }
  const a = await loadAcct(id.toUpperCase()); const ok = a && !a.ban && a.pp;
  const H = { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'public, max-age=60', 'x-robots-tag': 'noindex, nofollow', 'referrer-policy': 'no-referrer' };
  const css = ':root{color-scheme:light dark;--bg:#f6ecd8;--fg:#3a2a1a;--card:#fffaf0;--ac:#d9531e;--ln:rgba(0,0,0,.14)}@media(prefers-color-scheme:dark){:root{--bg:#241a10;--fg:#f3e6cf;--card:#33261a;--ln:rgba(255,255,255,.16)}}body{margin:0;min-height:100vh;display:grid;place-items:center;padding:16px;background:var(--bg);color:var(--fg);font:16px/1.5 system-ui,-apple-system,"Noto Sans TC",sans-serif}.c{width:100%;max-width:380px;background:var(--card);border:1px solid var(--ln);border-radius:22px;padding:22px 18px;text-align:center;box-shadow:0 10px 30px rgba(0,0,0,.15)}.av{width:96px;height:96px;border-radius:50%;object-fit:cover;border:3px solid var(--ac);background:#fff}h1{margin:10px 0 2px;font-size:24px;word-break:break-word}.lv{display:inline-block;padding:2px 12px;border-radius:99px;background:var(--ac);color:#fff;font-weight:800}.g{display:grid;grid-template-columns:1fr 1fr;gap:8px;margin:16px 0}.g div{border:1px solid var(--ln);border-radius:14px;padding:8px 4px}.g b{display:block;font-size:20px}.g small{opacity:.7}.t{margin:6px 0;font-weight:700}.b{display:block;margin:8px 0;padding:11px 14px;border-radius:14px;border:2px solid var(--ac);color:var(--fg);text-decoration:none;font-weight:800}.b.p{background:var(--ac);color:#fff}.f{opacity:.6;font-size:12px;margin-top:12px}';
  if (!ok) { res.writeHead(404, H); res.end('<!doctype html><html lang="zh-Hant"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Nasi Lemak</title><meta name="robots" content="noindex"><style>' + css + '</style></head><body><main class="c"><h1>🍛</h1><p class="t">找不到這張名片，或玩家沒有公開<br>This card was not found, or the player keeps it private.</p><a class="b p" href="' + SITE_URL + '/">Nasi Lemak – Webgame</a></main></body></html>'); return; }
  const st = a.st || {}, lv = lvOfXp(st.xp), played = st.played || 0, rate = played ? Math.round((st.wins || 0) * 100 / played) + '%' : '—';
  const av = /^[a-z0-9_]{1,12}$/.test(a.av || '') ? a.av : 'av01'; const tier = (a.sh || []).reduce((m, x) => { const r = { champ: 4, top3: 3, top10: 2, fin: 1 }[x.tier] || 0; return r > m ? r : m; }, 0);
  const tierTxt = ['', '🏅 賽季完賽 Season finisher', '🥉 賽季前十 Season Top 10', '🥈 賽季前三 Season Top 3', '🏆 賽季冠軍 Season Champion'][tier];
  const joined = new Date((a.created || Date.now()) + 8 * 3600000).toISOString().slice(0, 10); const name = escH(a.name || 'Player');
  const desc = 'Lv.' + lv + ' · ' + played + ' 場 games · ' + (st.wins || 0) + ' 勝 wins · ' + rate;
  res.writeHead(200, H);
  res.end('<!doctype html><html lang="zh-Hant"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>' + name + ' · Nasi Lemak</title><meta name="robots" content="noindex,nofollow"><meta property="og:title" content="' + name + ' · Nasi Lemak – Webgame"><meta property="og:description" content="' + escH(desc) + '"><meta property="og:image" content="' + SITE_URL + '/c/og.jpg"><meta property="og:type" content="profile"><meta name="twitter:card" content="summary"><style>' + css + '</style></head><body><main class="c"><img class="av" src="' + SITE_URL + '/c/av/' + av + '.webp" alt=""><h1>' + name + '</h1><span class="lv">Lv.' + lv + '</span>' + (tierTxt ? '<p class="t">' + tierTxt + '</p>' : '') +
    '<div class="g"><div><b>' + played + '</b><small>場次 Played</small></div><div><b>' + (st.wins || 0) + '</b><small>勝場 Wins</small></div><div><b>' + rate + '</b><small>勝率 Win rate</small></div><div><b>' + (st.maxStreak || 0) + '</b><small>最高連勝 Best streak</small></div><div><b>' + (st.packs || 0) + '</b><small>椰漿飯 Packs</small></div><div><b>' + joined + '</b><small>加入 Joined</small></div></div>' +
    '<a class="b p" href="' + SITE_URL + '/?add=' + escH(a.id) + '">👥 加他為好友 Add as friend</a><a class="b" href="' + SITE_URL + '/">🍛 開始玩 Play Nasi Lemak</a><div class="f">Nasi Lemak – Webgame</div></main></body></html>');
}
/* v43: season milestones (once per season each), new-player 7-day tasks, public card */
const SE_MS = [{ p: 20, xp: 60 }, { p: 50, xp: 100 }, { p: 100, xp: 150 }, { p: 200, xp: 250 }, { p: 400, xp: 400 }];
const NB_DAYS = 7, NB_ALL_XP = 150;
const NB_TASKS = [
  { id: 'play', xp: 40, ok: (a) => a.st.played >= 1 }, { id: 'win', xp: 60, ok: (a) => a.st.wins >= 1 }, { id: 'pack', xp: 50, ok: (a) => a.st.packs >= 1 },
  { id: 'friend', xp: 60, ok: (a) => (a.fr || []).length >= 1 }, { id: 'win3', xp: 80, ok: (a) => a.st.wins >= 3 },
  { id: 'login3', xp: 70, ok: (a) => !!(a.lg && (a.lg.b || 0) >= 3) }, { id: 'lv5', xp: 80, ok: (a) => lvOfXp(a.st.xp) >= 5 }];
const LIKE_DAY = 20; /* v44: thumbs-ups a player may give per day */
const REF_XP = 100, REF_MAX = 10, REF_DAYS = 7; /* v41: invite reward: a new player who came through a friend link and finishes a first game gives both sides REF_XP; one inviter earns it up to REF_MAX times */
const LOGIN_XP = [20, 25, 30, 35, 40, 50, 100]; /* XP for login day 1..7 of the streak, then it starts over */
/* ===== limited-time events (extra XP). Controlled from Discord with /活動 (/event); the boost applies to the XP a finished game gives ===== */
let EV0 = null; try { EV0 = process.env.NL_EV_TEST ? JSON.parse(process.env.NL_EV_TEST) : null; } catch (e) { EV0 = null; } /* test hook: starting event config */
let EV = EV0;
async function evRefresh() { try { const r = await kv.get('ev:cfg'); if (r) EV = JSON.parse(typeof r === 'string' ? r : JSON.stringify(r)); } catch (e) { /* keep the last copy */ } }
async function evSave() { await kv.set('ev:cfg', JSON.stringify(EV || {})); }
function evNow() {
  const c = EV; if (!c) return null; const n = Date.now(); let best = null;
  if (c.e && c.e.until > n && (c.e.from || 0) <= n && c.e.mult > 1) best = { mult: c.e.mult, until: c.e.until, zh: c.e.zh, en: c.e.en };
  if (c.wk && c.wk.on && c.wk.mult > 1) { const d = new Date(n + 8 * 3600000), dow = d.getUTCDay(); if (dow === 0 || dow === 6) { const end = Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate() + (dow === 6 ? 2 : 1)) - 8 * 3600000; if (!best || c.wk.mult > best.mult) best = { mult: c.wk.mult, until: end, zh: '週末經驗值加成', en: 'Weekend XP boost' }; } }
  return best;
}
const evRefOn = () => !(EV && EV.ref === false);
/* v42: the events page: running + coming up (boost, weekend boost, invite reward) */
/* v47: festival looks. Play one game while a festival is on and the festival card back + table cloth are yours for good. Dates cover 2026-2030 (the Hari Raya days are the expected ones; the moon sighting can move them by a day), so refresh this table before 2031. */
const FEST = [
  { id: 'cny', zh: '農曆新年', en: 'Lunar New Year', ms: 'Tahun Baru Cina', pre: 3, post: 10, d: ['2026-02-17', '2027-02-06', '2028-01-26', '2029-02-13', '2030-02-03'] },
  { id: 'raya', zh: '開齋節 Hari Raya', en: 'Hari Raya Aidilfitri', ms: 'Hari Raya Aidilfitri', pre: 2, post: 9, d: ['2026-03-20', '2027-03-10', '2028-02-27', '2029-02-14', '2030-02-04'] },
  { id: 'mid', zh: '中秋節', en: 'Mid-Autumn Festival', ms: 'Pesta Kuih Bulan', pre: 5, post: 4, d: ['2026-09-25', '2027-09-15', '2028-10-03', '2029-09-22', '2030-09-12'] },
  { id: 'xmas', zh: '聖誕節', en: 'Christmas', ms: 'Krismas', pre: 10, post: 6, d: ['2026-12-25', '2027-12-25', '2028-12-25', '2029-12-25', '2030-12-25'] }
];
const festNowMs = () => (process.env.NL_FEST_NOW ? +process.env.NL_FEST_NOW : Date.now());
/* every festival window as {id, f, u} in ms (Taiwan midnight to midnight), sorted by start */
function festWins() {
  const L = []; FEST.forEach((F) => F.d.forEach((ds) => { const [y, m, d] = ds.split('-').map(Number); L.push({ id: F.id, f: msTW(y, m, d - F.pre), u: msTW(y, m, d + F.post + 1) }); }));
  return L.sort((a, b) => a.f - b.f);
}
const festName = (id) => FEST.find((x) => x.id === id) || { zh: id, en: id, ms: id };
const festCur = (n) => festWins().filter((w) => w.f <= n && n < w.u);
function evList() {
  const c = EV || {}, n = Date.now(), L = [];
  if (c.e && c.e.until > n && c.e.mult > 1) L.push({ k: 'boost', st: (c.e.from || 0) <= n ? 'cur' : 'up', m: c.e.mult, f: c.e.from || n, u: c.e.until, zh: c.e.zh, en: c.e.en });
  if (c.wk && c.wk.on && c.wk.mult > 1) {
    const d = new Date(n + 8 * 3600000), dow = d.getUTCDay(), Y = d.getUTCFullYear(), M = d.getUTCMonth(), D = d.getUTCDate();
    if (dow === 0 || dow === 6) { const f = Date.UTC(Y, M, D - (dow === 0 ? 1 : 0)) - 8 * 3600000; L.push({ k: 'wk', st: 'cur', m: c.wk.mult, f, u: f + 2 * 86400000, zh: '週末經驗值加成', en: 'Weekend XP boost' }); }
    else { const f = Date.UTC(Y, M, D + (6 - dow)) - 8 * 3600000; L.push({ k: 'wk', st: 'up', m: c.wk.mult, f, u: f + 2 * 86400000, zh: '週末經驗值加成', en: 'Weekend XP boost' }); }
  }
  if (evRefOn()) L.push({ k: 'ref', st: 'cur', xp: REF_XP, max: REF_MAX, zh: '邀請朋友', en: 'Invite friends' });
  { const fn = festNowMs(); festWins().forEach((w) => { const F = festName(w.id); if (w.f <= fn && fn < w.u) L.push({ k: 'fest', id: w.id, st: 'cur', f: w.f, u: w.u, zh: F.zh, en: F.en, ms: F.ms }); else if (w.f > fn && w.f - fn <= 45 * 86400000) L.push({ k: 'fest', id: w.id, st: 'up', f: w.f, u: w.u, zh: F.zh, en: F.en, ms: F.ms }); }); }
  return L;
}
const evPub = () => { const e = evNow(); return e ? { m: e.mult, u: e.until, zh: e.zh, en: e.en } : null; };
const msTW = (y, m, d) => Date.UTC(y, m - 1, d) - 8 * 3600000;
function seasonAt(t) {
  if (!SEASON1) return { n: 0, off: true };
  const [y0, m0, d0] = SEASON1.split('-').map(Number); const [y, m, d] = twDay(t || Date.now()).split('-').map(Number);
  const i = (y - y0) * 12 + (m - m0) - (d < d0 ? 1 : 0);
  if (i < 0) return { n: 0, start: msTW(y0, m0, d0) };
  return { n: i + 1, key: 's' + (i + 1), start: msTW(y0, m0 + i, d0), end: msTW(y0, m0 + i + 1, d0) };
}
/* when a season is over, archive the account's result (rank is read from the frozen board) and hand out its title */
async function seasonRoll(a) {
  if (!a || !a.se) return false; const cur = seasonAt(); if (cur.n && a.se.k === cur.key) return false;
  const k = a.se.k; const r = await kv.zrank('lb:se:' + k, a.id); const rank = r === null || r === undefined ? 0 : r + 1;
  let tier = ''; if (rank === 1) tier = 'champ'; else if (rank && rank <= 3) tier = 'top3'; else if (rank && rank <= 10) tier = 'top10'; else if (a.se.pts >= SEASON_FIN) tier = 'fin';
  a.sh = (a.sh || []).filter((x) => x.k !== k).concat([{ k, pts: a.se.pts, w: a.se.w, p: a.se.p, rank, tier }]).slice(-12);
  if (tier) a.sa = (a.sa || []).filter((x) => x.k !== k).concat([{ k, tier }]).slice(-24);
  a.se = null; return true;
}
/* head-to-head between friends: the later reporter of a game compares places with the friends who already reported it */
async function friendVs(a, gid, pl) {
  const key = 'gp:' + gid; let list = []; try { const r = await kv.get(key); if (r) list = JSON.parse(typeof r === 'string' ? r : JSON.stringify(r)); } catch (e) { list = []; }
  if (!Array.isArray(list)) list = [];
  const mine = a.fr || [];
  for (const e of list.slice(0, 24)) {
    if (!e || e.i === a.id || !mine.includes(e.i)) continue;
    const o = await loadAcct(e.i); if (!o || !(o.fr || []).includes(a.id)) continue;
    const r = pl < e.p ? 'w' : pl > e.p ? 'l' : 'd', rr = r === 'w' ? 'l' : r === 'l' ? 'w' : 'd';
    a.vs = a.vs || {}; o.vs = o.vs || {};
    a.vs[e.i] = Object.assign({ w: 0, l: 0, d: 0 }, a.vs[e.i]); a.vs[e.i][r]++;
    o.vs[a.id] = Object.assign({ w: 0, l: 0, d: 0 }, o.vs[a.id]); o.vs[a.id][rr]++;
    await liteSave(o);
  }
  if (!list.some((x) => x && x.i === a.id)) list.push({ i: a.id, p: pl });
  await kv.set(key, JSON.stringify(list.slice(-24)), 86400);
}
async function seasonTick() {
  if (!ACCT_ON || !SEASON1) return;
  try {
    const cur = seasonAt(); const ck = cur.n ? cur.key : 'pre'; const last = await kv.get('se:cur'); if (last === ck) return;
    await kv.set('se:cur', ck); if (!last || last === 'pre') return;       /* first run, or season 1 is just starting: nothing ended */
    if (!(await kv.setnx('se:ann:' + last, '1', 31536000))) return;
    const top = (await kv.ztop('lb:se:' + last, 10)).filter((x) => x.score > 0); const lines = [];
    for (let i = 0; i < top.length; i++) { const o = await loadAcct(top[i].m); if (!o || o.ban) continue; if (o.se && await seasonRoll(o)) await saveAcct(o); if (i < 3) lines.push(MEDAL[i] + ' **' + dcSafe(o.name) + '**  ·  ' + top[i].score + ' 分 pts'); }
    delete lbCache.season;
    if (DC_ANN && lines.length) dcPost(DC_ANN, { embeds: [{ color: 0xf0a43a, author: { name: 'Nasi Lemak – Webgame', icon_url: SITE_URL + '/c/icon-180.png', url: SITE_URL }, title: '🏆  第 ' + last.slice(1) + ' 賽季結算  ·  Season ' + last.slice(1) + ' results', description: lines.join('\n') + '\n\n恭喜以上玩家！限定稱號已發放，新賽季開跑，大家一起衝！\nCongratulations! Season titles are handed out, a new season has started.', timestamp: new Date().toISOString() }] });
  } catch (e) { console.error('season tick', e.message); }
}
/* ---- v38: game data for /stats (only games reported by signed-in players): length, player counts, win rate by seat, per-game averages ---- */
let gmQ = Promise.resolve();
function gmAdd(gid, b, win, packs, swat) {
  const np = Math.max(2, Math.min(6, num(b.np, 99))), seat = num(b.seat, 9), turns = num(b.turns, 999), chase = num(b.chase, 30), trade = num(b.trade, 30), hasSeat = b.seat !== undefined && seat < np, day = twDay();
  gmQ = gmQ.then(async () => {
    const first = await kv.setnx('gm:g:' + gid, '1', 172800); const k = 'gm:d:' + day; const o = bkParse(await kv.get(k)) || {};
    o.r = (o.r || 0) + 1; o.pk = (o.pk || 0) + packs; o.sw = (o.sw || 0) + swat; o.ch = (o.ch || 0) + chase; o.tr = (o.tr || 0) + trade; o.w = (o.w || 0) + (win ? 1 : 0);
    if (first) { o.g = (o.g || 0) + 1; if (turns > 0) { o.tg = (o.tg || 0) + 1; o.t = (o.t || 0) + turns; } o.np = o.np || {}; o.np[np] = (o.np[np] || 0) + 1; }
    if (hasSeat) { o.st = o.st || {}; const e = o.st[seat] || [0, 0]; e[0]++; if (win) e[1]++; o.st[seat] = e; }
    await kv.set(k, JSON.stringify(o), 3888000);
  }).catch((e) => console.log('gm error', e && e.message));
  return gmQ;
}
async function gmFields(days) {
  const ds = []; for (let i = days - 1; i >= 0; i--) ds.push(twDay(Date.now() - i * 86400000));
  const docs = (await kv.mget(ds.map((d) => 'gm:d:' + d))).map(bkParse).filter(Boolean); const sum = (k) => docs.reduce((n, x) => n + (x[k] || 0), 0);
  const g = sum('g'), r = sum('r'); if (!r) return null;
  const np = {}, st = {}; docs.forEach((x) => { Object.keys(x.np || {}).forEach((k) => { np[k] = (np[k] || 0) + x.np[k]; }); Object.keys(x.st || {}).forEach((k) => { const e = st[k] || [0, 0]; e[0] += x.st[k][0]; e[1] += x.st[k][1]; st[k] = e; }); });
  const npTot = Object.keys(np).reduce((n, k) => n + np[k], 0);
  const lines = [];
  lines.push(B2('場次', 'Games') + ' **' + g + '** · ' + B2('玩家成績筆數', 'Player results') + ' ' + r + (sum('tg') ? ' · ' + B2('平均回合數', 'Avg turns') + ' **' + (sum('t') / sum('tg')).toFixed(1) + '**' : ''));
  if (npTot) lines.push(B2('人數分布', 'Players per game') + ': ' + Object.keys(np).sort().map((k) => k + 'p ' + pct(np[k], npTot)).join(' · '));
  const sk = Object.keys(st).sort(); if (sk.length) lines.push(B2('各座位勝率', 'Win rate by seat') + ': ' + sk.map((k) => '#' + (+k + 1) + ' ' + pct(st[k][1], st[k][0]) + ' (' + st[k][0] + ')').join(' · '));
  lines.push(B2('每位玩家平均', 'Average per player') + ': 🍚 ' + (sum('pk') / r).toFixed(2) + ' · 🪰 ' + (sum('sw') / r).toFixed(2) + ' · 🐦‍⬛ ' + (sum('ch') / r).toFixed(2) + ' · 🤝 ' + (sum('tr') / r).toFixed(2));
  return { name: '🎮 ' + B2('遊戲數據', 'Game data') + ' (' + days + 'd)', value: lines.join('\n').slice(0, 1020) + '\n' + B2('（只計算登入玩家回報的場次）', '(only games reported by signed-in players)') };
}
/* v38: seasons open by themselves once enough accounts exist: NL_SEASON_AUTO_MIN (default 25, 0 = never). Season 1 then starts that day (Taiwan time); after the 28th it starts on the 1st of next month so that every later season can change on the same day of the month. The date is remembered in the database so it survives restarts. NL_SEASON1 still overrides everything. Until then the app shows a locked season button with the head count. */
const SEASON_AUTO_MIN = process.env.NL_SEASON_AUTO_MIN !== undefined ? Math.max(0, +process.env.NL_SEASON_AUTO_MIN || 0) : 25;
let seCount = 0, seBusy = false;
async function seasonAutoTick() {
  if (!ACCT_ON || SEASON1 || process.env.NL_SEASON1 || seBusy) return; seBusy = true;
  try {
    const saved = await kv.get('se:auto'); if (/^\d{4}-\d{2}-\d{2}$/.test(String(saved || ''))) { SEASON1 = String(saved); return; }
    if (!SEASON_AUTO_MIN) return; const n = Math.max(await kv.zcard('idx:acct'), await kv.zcard('lb:xp')); seCount = n; if (n < SEASON_AUTO_MIN) return;
    const [y, m, d] = twDay().split('-').map(Number); const first = d <= 28 ? twDay() : new Date(Date.UTC(y, m, 1)).toISOString().slice(0, 10);
    if (!(await kv.setnx('se:auto', first, 31536000))) return; SEASON1 = first; delete lbCache.season;
    const today = first === twDay();
    if (DC_ANN) dcPost(DC_ANN, { embeds: [{ color: 0xf0a43a, author: { name: 'Nasi Lemak – Webgame', icon_url: SITE_URL + '/c/icon-180.png', url: SITE_URL }, title: today ? '🏆  第 1 賽季開跑！  ·  Season 1 is live!' : '🏁  第 1 賽季即將開跑  ·  Season 1 is coming', description: (today ? '玩家數達到 ' + SEASON_AUTO_MIN + ' 位，第 1 賽季**現在開始**！' : '玩家數達到 ' + SEASON_AUTO_MIN + ' 位，第 1 賽季將在 **' + first + '** 開始！') + '登入帳號、打對戰就能累積賽季積分，賽季結算有永久限定稱號。\n' + (today ? 'We reached ' + SEASON_AUTO_MIN + ' players, so Season 1 starts **now**! ' : 'We reached ' + SEASON_AUTO_MIN + ' players, so Season 1 starts on **' + first + '**! ') + 'Sign in and play to earn season points; permanent titles are handed out when a season ends.' }] });
  } catch (e) { console.error('season auto', e.message); } finally { seBusy = false; }
}
setTimeout(seasonAutoTick, 3000); setInterval(seasonAutoTick, 60000);
evRefresh(); setInterval(evRefresh, 30000);
setTimeout(seasonTick, 8000); setInterval(seasonTick, 300000);

/* ================= weekly challenge: every Monday 00:00 (UTC+8) a new theme; the score is only what counted games add up to ================= */
const WK_ON = process.env.NL_WEEK !== 'off', WK_FIN = 5;
/* themes: weeks before WK_NEW_FROM keep the old 5-theme cycle (so a week in progress is never re-themed); from that Monday on, the 7-theme cycle (with the skill themes combo and crowd) takes over */
const WK_OLD = ['win', 'packs', 'swat', 'chase', 'trade'], WK_NEWL = ['combo', 'swat', 'crowd', 'chase', 'packs', 'trade', 'win'];
const WK_NEW_FROM = /^\d{4}-\d{2}-\d{2}$/.test(process.env.NL_WK_NEW_FROM || '') ? process.env.NL_WK_NEW_FROM : '2026-12-14';
function wkThemeOf(mon) { const key = new Date(mon).toISOString().slice(0, 10), wi = Math.floor(mon / 604800000); if (key < WK_NEW_FROM) return WK_OLD[wi % WK_OLD.length]; const w0 = Math.floor(Date.parse(WK_NEW_FROM + 'T00:00:00Z') / 604800000); return WK_NEWL[(((wi - w0) % 7) + 7) % 7]; }
function weekAt(t) {
  const [y, m, d] = twDay(t || Date.now()).split('-').map(Number); const dt = Date.UTC(y, m - 1, d); const mon = dt - ((new Date(dt).getUTCDay() + 6) % 7) * 86400000;
  return { key: new Date(mon).toISOString().slice(0, 10), theme: wkThemeOf(mon), start: mon - 8 * 3600000, end: mon + 604800000 - 8 * 3600000 };
}
const WK_TXT = {
  win: { i: '🏆', zh: '贏下對戰', en: 'Win games', u: '勝', hz: '每贏一場 +1 分', he: '+1 point for every game you win' },
  packs: { i: '🍚', zh: '做出椰漿飯', en: 'Make nasi lemak packs', u: '包', hz: '每做出一包椰漿飯 +1 分', he: '+1 point for every pack you make' },
  swat: { i: '🪰', zh: '拍掉蒼蠅', en: 'Swat flies', u: '隻', hz: '每拍掉一隻蒼蠅 +1 分', he: '+1 point for every fly you swat' },
  chase: { i: '🐦‍⬛', zh: '趕走烏鴉', en: 'Chase crows', u: '隻', hz: '每趕走一隻烏鴉 +1 分', he: '+1 point for every crow you chase away' },
  trade: { i: '🤝', zh: '成功交易', en: 'Complete trades', u: '次', hz: '每成功交易一次 +1 分', he: '+1 point for every trade you complete' },
  combo: { i: '🔥', zh: '大豐收（一場做出 3 包以上）', en: 'Big harvest (3+ packs in one game)', u: '場', hz: '每場做出 3 包以上椰漿飯 +1 分', he: '+1 point for every game where you make 3 or more packs' },
  crowd: { i: '👥', zh: '人多贏（4 人以上的對戰獲勝）', en: 'Win the crowd (win a game with 4+ players)', u: '勝', hz: '在 4 人以上的對戰中獲勝，每場 +1 分', he: '+1 point for every win in a game with 4 or more players' } };
/* "what is this week's task" block, used by the live weekly board and the week-end announcement */
function weekTaskText() {
  const w = weekAt(), x = WK_TXT[w.theme], e = Math.floor(w.end / 1000);
  return '🎯 **本週任務 · This week\'s task**\n' + x.i + ' **' + x.zh + ' · ' + x.en + '**\n' + x.hz + '\n' + x.he + '\n⏳ 結束 Ends：<t:' + e + ':R>（<t:' + e + ':f>）';
}
/* add one counted game to the weekly score (theme decides what scores) */
async function weekAdd(a, win, packs, swat, chase, trade, np) {
  const wk = weekAt(); await weekRoll(a); if (!a.wk || a.wk.k !== wk.key) a.wk = { k: wk.key, th: wk.theme, sc: 0, p: 0, w: 0 };
  a.wk.p++; if (win) a.wk.w++;
  const add = wk.theme === 'win' ? (win ? 1 : 0) : wk.theme === 'packs' ? packs : wk.theme === 'swat' ? swat : wk.theme === 'chase' ? chase : wk.theme === 'combo' ? (packs >= 3 ? 1 : 0) : wk.theme === 'crowd' ? (win && np >= 4 ? 1 : 0) : trade;
  a.wk.sc += add; if (a.wk.sc > 0) await kv.zadd('lb:wk:' + wk.key, a.wk.sc, a.id);
}
/* when a week is over, archive the account's result and hand out its title (rank is read from the frozen board) */
async function weekRoll(a) {
  if (!a || !a.wk) return false; const cur = weekAt(); if (a.wk.k === cur.key) return false;
  const k = a.wk.k; const r = a.wk.sc > 0 ? await kv.zrank('lb:wk:' + k, a.id) : null; const rank = r === null || r === undefined ? 0 : r + 1;
  let tier = ''; if (rank === 1) tier = 'champ'; else if (rank && rank <= 3) tier = 'top3'; else if (a.wk.p >= WK_FIN && a.wk.sc > 0) tier = 'fin';
  a.wh = (a.wh || []).filter((x) => x.k !== k).concat([{ k, th: a.wk.th, sc: a.wk.sc, p: a.wk.p, rank, tier }]).slice(-8);
  if (tier) a.wa = (a.wa || []).filter((x) => x.k !== k).concat([{ k, tier }]).slice(-30);
  a.wk = null; return true;
}
async function weekTick() {
  if (!ACCT_ON || !WK_ON) return;
  try {
    const cur = weekAt().key; const last = await kv.get('wk:cur'); if (last === cur) return;
    await kv.set('wk:cur', cur); if (!last) return;
    if (!(await kv.setnx('wk:ann:' + last, '1', 31536000))) return;
    const top = (await kv.ztop('lb:wk:' + last, 3)).filter((x) => x.score > 0); const lines = [];
    for (let i = 0; i < top.length; i++) { const o = await loadAcct(top[i].m); if (!o || o.ban) continue; if (o.wk && await weekRoll(o)) await saveAcct(o); lines.push(MEDAL[i] + ' **' + dcSafe(o.name) + '**  ·  ' + top[i].score); }
    delete lbCache.week;
    if (DC_ANN && lines.length) dcPost(DC_ANN, { embeds: [{ color: 0x2fa36b, author: { name: 'Nasi Lemak – Webgame', icon_url: SITE_URL + '/c/icon-180.png', url: SITE_URL }, title: '🗓  每週挑戰結算  ·  Weekly challenge results', description: lines.join('\n') + '\n\n恭喜以上玩家！本週稱號已發放，新的一週新的挑戰已開始。\nCongratulations! Weekly titles are handed out, a new challenge has started.\n\n' + weekTaskText(), timestamp: new Date().toISOString() }] });
  } catch (e) { console.error('week tick', e.message); }
}
setTimeout(weekTick, 9000); setInterval(weekTick, 300000);

/* ---- one-tap rating after a game, and crash reports from the browser (counted per distinct message) ---- */
const ratings = { n: [0, 0, 0, 0] };
async function rateGet(k) { let o = { 1: 0, 2: 0, 3: 0 }; try { const v = await kv.get(k); if (v) o = Object.assign(o, JSON.parse(typeof v === 'string' ? v : JSON.stringify(v))); } catch (e) { /* ignore */ } return o; }
async function rateAdd(r) { ratings.n[r]++; { const k2 = 'rd:' + twDay(); const o2 = await rateGet(k2); o2[r]++; await kv.set(k2, JSON.stringify(o2), 5184000); } const k = 'rt:' + twDay().slice(0, 7); let o = { 1: 0, 2: 0, 3: 0 }; try { const v = await kv.get(k); if (v) o = Object.assign(o, JSON.parse(typeof v === 'string' ? v : JSON.stringify(v))); } catch (e) { /* ignore */ } o[r]++; await kv.set(k, JSON.stringify(o), 31536000); }
const errMem = new Map();
async function errAdd(m, v, ua) {
  const h = sha(m.slice(0, 160)).slice(0, 12); const now = Date.now(); const key = 'er:' + h; let o = null;
  try { const r = await kv.get(key); if (r) o = JSON.parse(typeof r === 'string' ? r : JSON.stringify(r)); } catch (e) { o = null; }
  const first = !o; o = o || { h, m: m.slice(0, 400), c: 0, f: now, v, ua: ua.slice(0, 160) }; o.c++; o.l = now; o.v = v;
  await kv.set(key, JSON.stringify(o), 2592000); await kv.zadd('er:idx', now, h); return first;
}
const dcErrHook = () => hookOk(process.env.DISCORD_ERR_WEBHOOK_URL);
function handleErr(req, res, ip) {
  if (req.method !== 'POST') return jsonRes(res, 405, { err: 'method' });
  if (!allow(ip, 'err', 8, 60000)) return jsonRes(res, 429, { err: 'rate' });
  readJson(req, res, async (b) => {
    jsonRes(res, 200, { ok: 1 }); const m = clip(b.m, 400).trim(); if (!m) return; const first = await errAdd(m, clip(b.v, 12), clip(b.ua, 160)).catch(() => false);
    if (first && dcErrHook()) dcPost(dcErrHook(), { embeds: [{ color: 0xd04a3a, title: '🐞 遊戲當機回報 · crash report', description: '```\n' + m.replace(/`/g, "'").slice(0, 700) + '\n```', footer: { text: clip(b.v, 12) + ' · ' + clip(b.ua, 90) } }] });
  });
}
const lfSeen = new Map();
/* Google sign-in, redirect mode (for in-app browsers such as Instagram / LINE where the popup can not hand the result back).
   Google POSTs a form {credential, g_csrf_token} here; we check the double-submit cookie and bounce the player back to the site with the
   credential in the URL #fragment (never sent to any server, removed by the page right away). The page then logs in through the normal /api/acct/google. */
function handleGcb(req, res, ip) {
  const back = (frag) => { res.writeHead(303, { location: '/#' + frag, 'cache-control': 'no-store', 'referrer-policy': 'no-referrer' }); res.end(); };
  if (!allow(ip, 'gcb', 30, 600000)) return back('gerr=rate');
  readBody(req, (raw) => {
    try {
      const f = new URLSearchParams(raw); const cred = String(f.get('credential') || ''); const csrf = String(f.get('g_csrf_token') || '');
      const ck = String(req.headers.cookie || '').split(';').map((x) => x.trim()).find((x) => x.startsWith('g_csrf_token=')); const cv = ck ? ck.slice(13) : '';
      if (!csrf || !cv || csrf !== cv) return back('gerr=csrf');
      if (cred.length < 100 || cred.length > 4000 || !/^[A-Za-z0-9._-]+$/.test(cred)) return back('gerr=bad');
      back('gcred=' + cred);
    } catch (e) { back('gerr=bad'); }
  });
}
function handleLoginFail(req, res, ip) {
  if (req.method !== 'POST') return jsonRes(res, 405, {});
  if (!allow(ip, 'lf', 8, 600000)) return jsonRes(res, 429, {});
  readJson(req, res, async (b) => {
    jsonRes(res, 200, { ok: 1 }); const k = String(b.k || ''); if (!/^[a-z]{2,6}:[a-z]{2,10}$/.test(k)) return;
    const pc = cleanPc(b.pc) || '—'; const key = pc + '|' + k + '|' + ip; const now = Date.now(); if ((lfSeen.get(key) || 0) > now - 600000) return;
    if (lfSeen.size > 500) lfSeen.clear(); lfSeen.set(key, now);
    const hook = dcErrHook() || DISCORD; if (!hook) return;
    const WHY = { 'g:bad': 'Google 回傳驗證失敗', 'g:net': '伺服器連不上 Google', 'g:rate': '嘗試太多次', 'gsi:script': 'Google 登入程式載入失敗（被擋或網路不通）', 'gsi:render': 'Google 按鈕畫不出來', 'link:bad': '綁定：Google 驗證失敗', 'link:taken': '綁定：這個 Google 已有別的帳號', 'link:net': '綁定：連不上 Google' };
    dcPost(hook, { embeds: [{ color: 0xe0a02d, title: '🔐 登入失敗回報 · login problem', fields: [{ name: '原因', value: (WHY[k] || k) + ' (`' + k + '`)', inline: false }, { name: '玩家代碼', value: '`' + pc + '`', inline: true }, { name: 'App 內建瀏覽器', value: b.iab ? '是 ⚠' : '否', inline: true }, { name: '版本', value: clip(b.v, 12) || '—', inline: true }, { name: '裝置', value: '```\n' + clip(b.ua, 160).replace(/`/g, "'") + '\n```', inline: false }], timestamp: new Date().toISOString() }] });
  });
}
function handleRate(req, res, ip) {
  if (req.method !== 'POST') return jsonRes(res, 405, { err: 'method' });
  if (!allow(ip, 'rate', 30, 3600000)) return jsonRes(res, 429, { err: 'rate' });
  readJson(req, res, async (b) => { const r = num(b.r, 3); jsonRes(res, 200, { ok: 1 }); if (r >= 1) await rateAdd(r).catch(() => { }); });
}
/* ---- announcements: current one + short history (the in-game 公告 button) ---- */
let annHist;
async function getAnnHist() { if (annHist === undefined) { try { const r = await kv.get('annh'); annHist = r ? JSON.parse(typeof r === 'string' ? r : JSON.stringify(r)) : []; } catch (e) { annHist = []; } if (!Array.isArray(annHist)) annHist = []; } return annHist; }
async function annPush(a) { const h = (await getAnnHist()).filter((x) => x.id !== a.id); h.unshift({ id: a.id, text: a.text, en: a.en || '', t: a.t }); annHist = h.slice(0, 15); await kv.set('annh', JSON.stringify(annHist)); }
async function handleLeaderboard(res, u) {
  const kind = u.searchParams.get('kind'); if (!['wins', 'streak', 'today', 'season', 'week', 'dscore', 'ref'].includes(kind) || !ACCT_ON) return jsonRes(res, 200, { rows: [] });
  if (kind === 'ref') { const c0 = lbCache.ref; if (c0 && Date.now() - c0.t < 20000) return jsonRes(res, 200, { rows: c0.rows }); const top = (await kv.ztop('lb:ref', 10)).filter((x) => x.score > 0); const rows = []; for (const x of top) { const o = await loadAcct(x.m); if (o && !o.ban) rows.push({ name: o.name, av: o.av || '', eq: o.eq || null, score: x.score, lv: lvOfXp(o.st && o.st.xp) }); } lbCache.ref = { t: Date.now(), rows }; return jsonRes(res, 200, { rows }); }
  if (kind === 'dscore') { const td = twDay(), c0 = lbCache.dscore; if (c0 && c0.k === td && Date.now() - c0.t < 15000) return jsonRes(res, 200, { rows: c0.rows, day: td }); const top = await kv.ztop('lb:dd:' + td, 30); const rows = []; for (const x of top) { const a2 = await loadAcct(x.m); if (a2 && !a2.ban) rows.push({ name: a2.name, eq: a2.eq || null, pts: Math.floor(x.score / 10000), cards: Math.floor((x.score % 10000) / 100), turns: 99 - (x.score % 100) }); } lbCache.dscore = { t: Date.now(), k: td, rows }; return jsonRes(res, 200, { rows, day: td }); }
  if (kind === 'week') { if (!WK_ON) return jsonRes(res, 200, { rows: [], off: true }); const wk = weekAt(); const c0 = lbCache.week; if (c0 && c0.k === wk.key && Date.now() - c0.t < 15000) return jsonRes(res, 200, { rows: c0.rows, wk }); const top = (await kv.ztop('lb:wk:' + wk.key, 30)).filter((x) => x.score > 0); const rows = []; for (const x of top) { const a = await loadAcct(x.m); if (a && !a.ban) rows.push({ name: a.name, eq: a.eq || null, score: x.score }); } lbCache.week = { t: Date.now(), k: wk.key, rows }; return jsonRes(res, 200, { rows, wk }); }
  const sn = seasonAt(); if (kind === 'season' && !sn.n) return jsonRes(res, 200, { rows: [], sn });
  const zk = kind === 'today' ? 'dw:' + twDay() : kind === 'season' ? 'se:' + sn.key : kind;
  const c = lbCache[kind]; if (c && c.k === zk && Date.now() - c.t < 15000) return jsonRes(res, 200, kind === 'season' ? { rows: c.rows, sn } : { rows: c.rows });
  const top = (await kv.ztop('lb:' + zk, 30)).filter((x) => x.score > 0); const rows = [];
  for (const x of top) { const a = await loadAcct(x.m); if (a) rows.push({ name: a.name, eq: a.eq || null, score: x.score }); }
  lbCache[kind] = { t: Date.now(), k: zk, rows }; return jsonRes(res, 200, kind === 'season' ? { rows, sn } : { rows });
}


/* ---- quests kept in the account (cloud) ---- */
const QID = /^[dw]_[a-z0-9]{2,12}$/, QDATE = /^\d{4}-\d{2}-\d{2}$/;
function cleanQList(l) { if (!Array.isArray(l) || l.length > 3) return null; const o = []; for (const it of l) { if (!it || typeof it.id !== 'string' || !QID.test(it.id)) return null; o.push({ id: it.id, p: Math.max(0, Math.min(999, Math.floor(+it.p || 0))), done: it.done ? 1 : 0 }); } return o; }
function cleanQuest(q) { if (!q || typeof q !== 'object' || !QDATE.test(String(q.d)) || !QDATE.test(String(q.w))) return null; const dq = cleanQList(q.dq), wq = cleanQList(q.wq); if (!dq || !wq) return null; return { d: q.d, dq, dAll: q.dAll ? 1 : 0, w: q.w, wq, wAll: q.wAll ? 1 : 0 }; }
function mergeQPart(a, b, k, l, all) { if (!a) return { [k]: b[k], [l]: b[l], [all]: b[all] }; if (b[k] > a[k]) return { [k]: b[k], [l]: b[l], [all]: b[all] }; if (b[k] < a[k]) return { [k]: a[k], [l]: a[l], [all]: a[all] }; return { [k]: a[k], [l]: a[l].map((it) => { const r = b[l].find((x) => x.id === it.id); return r ? { id: it.id, p: Math.max(it.p, r.p), done: it.done || r.done ? 1 : 0 } : it; }), [all]: a[all] || b[all] ? 1 : 0 }; }
function mergeQuest(a, b) { return Object.assign({}, mergeQPart(a, b, 'd', 'dq', 'dAll'), mergeQPart(a, b, 'w', 'wq', 'wAll')); }

/* ================= Discord: join notices + live leaderboard (webhooks, optional) ================= */
const hookOk = (u) => (/^https:\/\/(discord|discordapp)\.com\/api\/webhooks\/\d+\/[\w-]+$/.test(u || '') ? u : '');
const DC_JOIN = hookOk(process.env.DISCORD_JOIN_WEBHOOK_URL), DC_LB = hookOk(process.env.DISCORD_LB_WEBHOOK_URL), DC_ANN = hookOk(process.env.DISCORD_ANN_WEBHOOK_URL);
/* one channel per board (preferred); DISCORD_LB_WEBHOOK_URL alone = all three boards in one message */
const DC_LBS = { wins: hookOk(process.env.DISCORD_LB_WINS_WEBHOOK_URL), daily: hookOk(process.env.DISCORD_LB_DAILY_WEBHOOK_URL), streak: hookOk(process.env.DISCORD_LB_STREAK_WEBHOOK_URL), week: hookOk(process.env.DISCORD_LB_WEEK_WEBHOOK_URL) };
const DC_LB_ANY = !!(DC_LB || DC_LBS.wins || DC_LBS.daily || DC_LBS.streak || DC_LBS.week);
const SITE_URL = (process.env.SITE_URL || 'https://nasilemak-webgame.online').replace(/\/$/, '');
const dcSafe = (x) => String(x == null ? '' : x).replace(/[\u0000-\u001f]/g, '').replace(/[@`*_~|>\\[\]()#]/g, (c) => '​' + c).slice(0, 40);
const joinSeen = new Map();
const twDay = (t) => new Date((t || Date.now()) + 8 * 3600000).toISOString().slice(0, 10); /* day boundary = 00:00 Taiwan time */
async function dcPost(url, body) { try { const r = await fetch(url + '?wait=true', { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(Object.assign({ allowed_mentions: { parse: [] } }, body)) }); return r.ok ? r.json() : null; } catch (e) { return null; } }
async function handleJoin(req, res, ip) {
  if (req.method !== 'POST') return jsonRes(res, 405, { err: 'method' });
  if (!allow(ip, 'join', 20, 3600000)) return jsonRes(res, 429, { err: 'rate' });
  readJson(req, res, async (b) => {
    jsonRes(res, 200, { ok: 1 }); if (!DC_JOIN) return;
    const name = clip(b.name, 14).trim(); if (!name) return;
    const a = b.token ? await authed(b).catch(() => null) : null; const av = a && a.av ? a.av : cleanAv(b.av) || '';
    const key = a ? 'a' + a.id : 'g' + sha(ip + '|' + name.toLowerCase()).slice(0, 16); const now = Date.now();
    if (joinSeen.get(key) > now - 3600000) return; joinSeen.set(key, now); if (joinSeen.size > 3000) for (const [k, t] of joinSeen) if (t < now - 3600000) joinSeen.delete(k);
    const kind = a ? (a.gs ? 'Google 帳號' : '登入碼帳號') : '訪客';
    const fields = [{ name: '登入方式', value: kind, inline: true }]; if (a) { fields.push({ name: '等級', value: 'Lv.' + lvOfXp(a.st && a.st.xp), inline: true }); fields.push({ name: '勝場', value: String((a.st && a.st.wins) || 0), inline: true }); }
    const online = [...pres.values()].filter((x) => now - x.t < ONLINE_MS).length; fields.push({ name: '目前在線(帳號)', value: String(online), inline: true });
    dcPost(DC_JOIN, { embeds: [{ author: { name: 'Nasi Lemak – Webgame', icon_url: SITE_URL + '/c/icon-180.png' }, title: '🍚  ' + dcSafe(name), description: '剛剛進入遊戲 · just joined', color: a ? 0x4caf50 : 0xf0a43a, thumbnail: av ? { url: SITE_URL + '/c/av/' + av + '.webp' } : undefined, fields, timestamp: new Date(now).toISOString() }] });
  });
}
let lbDirty = true, lbLast = '', lbBusy = false;
const MEDAL = ['🥇', '🥈', '🥉'];
async function lbBoard(kind, n, unit) {
  const top = (await kv.ztop('lb:' + kind, n)).filter((x) => x.score > 0); const lines = []; let av = '';
  for (let i = 0; i < top.length; i++) {
    const a = await loadAcct(top[i].m); if (!a || a.ban) continue; if (!lines.length) av = a.av || '';
    const rank = MEDAL[i] || '`#' + (i + 1) + '`'; const lv = 'Lv.' + lvOfXp(a.st && a.st.xp);
    lines.push(rank + ' **' + dcSafe(a.name) + '**' + (i < 3 ? '\n┗ **' + top[i].score + '** ' + unit + ' · ' + lv : '  ·  **' + top[i].score + '** ' + unit + ' · ' + lv));
  }
  return { text: lines.length ? lines.join('\n') : '還沒有人上榜 · No one yet', av };
}
async function refBackfill() { try { if (await kv.get('lb:reffill')) return; const ids = await kv.zall('idx:acct'); for (const id of ids) { const a = await loadAcct(id); if (a && a.rbn > 0 && !a.ban) await kv.zadd('lb:ref', a.rbn, a.id); } await kv.set('lb:reffill', '1'); } catch (e) { /* retry next start */ } }
async function lbBackfill() { if (await kv.get('lb:xpfill')) return; const ids = await kv.ztop('lb:wins', 2000); for (const x of ids) { const a = await loadAcct(x.m); if (a && a.st) await kv.zadd('lb:xp', a.st.xp || 0, a.id); } await kv.set('lb:xpfill', '1'); }
async function lbSend(url, key, body) {
  const mid = await kv.get(key); let ok = false;
  if (mid) { const r = await fetch(url + '/messages/' + mid, { method: 'PATCH', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) }).catch(() => null); ok = !!(r && r.ok); }
  if (!ok) { const m = await dcPost(url, body); if (m && m.id) await kv.set(key, String(m.id)); }
}
async function lbUpdate(force) {
  if (!DC_LB_ANY || !ACCT_ON || lbBusy || (!lbDirty && !force)) return; lbBusy = true; lbDirty = false;
  try {
    await lbBackfill();
    const [w, d, k] = await Promise.all([lbBoard('wins', 10, '勝'), lbBoard('dw:' + twDay(), 10, '勝'), lbBoard('streak', 10, '連勝')]);
    const wkNow = weekAt(); const wb = WK_ON && (DC_LBS.week || (DC_LB && !DC_LBS.wins && !DC_LBS.daily && !DC_LBS.streak)) ? await lbBoard('wk:' + wkNow.key, 10, WK_TXT[wkNow.theme].u) : null;
    const ts = Math.floor(Date.now() / 1000); const th = (b) => (b.av ? { url: SITE_URL + '/c/av/' + b.av + '.webp' } : undefined);
    const stamp = '🔄 每 30 秒自動更新 · Auto-updates every 30s\n🕒 最後更新 Last update：<t:' + ts + ':T>（<t:' + ts + ':R>）';
    const author = { name: 'Nasi Lemak – Webgame', icon_url: SITE_URL + '/c/icon-180.png', url: SITE_URL };
    const foot = { text: '只計入登入帳號 · Logged-in players only' };
    const E = {
      wins: { color: 0xf5b83d, title: '🥇  總勝場  ·  Total Wins', description: '-# 所有時間累計的勝場 · All-time wins\n' + w.text, thumbnail: th(w) },
      daily: { color: 0x3fae6a, title: '📅  今日勝場  ·  Wins Today', description: '-# 每天 00:00（台灣時間）重新計算 · Resets daily at 00:00 (UTC+8)\n' + d.text, thumbnail: th(d) },
      streak: { color: 0xe0622d, title: '🔥  最高連勝紀錄  ·  Best Win Streak', description: '-# 紀錄只會上升，輸了也不會歸零 · Your record never goes down\n' + k.text, thumbnail: th(k) } };
    const Ewk = wb ? { color: 0x2fa36b, title: '🗓  每週挑戰排行榜  ·  Weekly Challenge Board', description: '-# 每週一 00:00（台灣時間）換新主題並重新計分 · New theme & reset every Monday 00:00 (UTC+8)\n' + weekTaskText() + '\n\n🏅 **排行 Ranking**\n' + wb.text + '\n\n-# 週結算後前 3 名與完成 ' + WK_FIN + ' 場以上的玩家可得永久稱號 · Top 3 and players with ' + WK_FIN + '+ games earn permanent titles', thumbnail: th(wb) } : null;
    if (DC_LBS.week && Ewk) await lbSend(DC_LBS.week, 'dc:lbmsg:week', { embeds: [Object.assign({ author, footer: { text: '只計入登入帳號、有計入排行榜的對戰 · Logged-in, counted games only' }, timestamp: new Date().toISOString() }, Ewk, { description: Ewk.description + '\n\n' + stamp })], allowed_mentions: { parse: [] } });
    if (DC_LBS.wins || DC_LBS.daily || DC_LBS.streak) {
      for (const key of ['wins', 'daily', 'streak']) if (DC_LBS[key]) await lbSend(DC_LBS[key], 'dc:lbmsg:' + key, { embeds: [Object.assign({ author, footer: foot, timestamp: new Date().toISOString() }, E[key], { description: E[key].description + '\n\n' + stamp })], allowed_mentions: { parse: [] } });
    } else if (DC_LB) {
      await lbSend(DC_LB, 'dc:lbmsg', { embeds: [{ color: 0xd9822b, author, title: '🏆  排行榜  ·  Leaderboard', description: stamp }, E.wins, E.daily, Object.assign({ footer: foot }, E.streak)].concat(Ewk && !DC_LBS.week ? [Object.assign({ footer: foot }, Ewk)] : []), allowed_mentions: { parse: [] } });
    }
  } catch (e) { lbDirty = true; } lbBusy = false;
}
if (DC_LB_ANY) { setTimeout(() => lbUpdate(true), 8000); setInterval(() => lbUpdate(true), 30000); }

/* ---- changelog -> Discord: when a new version shows up in public/index.html (i.e. after a deploy), post its notes once ---- */
const DC_LOG = hookOk(process.env.DISCORD_LOG_WEBHOOK_URL) || DC_ANN;
function readChangelog() {
  try {
    const html = fs.readFileSync(path.join(PUB, 'index.html'), 'utf8'); const a = html.indexOf('const CHANGELOG = ['); if (a < 0) return [];
    const b = html.indexOf('\n];', a); if (b < 0) return []; const arr = require('vm').runInNewContext('(' + html.slice(a + 'const CHANGELOG = '.length, b + 2) + ')', {}, { timeout: 500 });
    return Array.isArray(arr) ? arr.filter((x) => x && typeof x.v === 'string' && Array.isArray(x.zh) && Array.isArray(x.en)) : [];
  } catch (e) { return []; }
}
async function postChangelog() {
  if (!DC_LOG || !PERSIST) return; /* without permanent storage every restart would look like a new version */
  const log = readChangelog(); if (!log.length) return; const seen = await kv.get('dc:logver');
  if (seen === log[0].v) return;
  let fresh = seen ? log.slice(0, Math.max(0, log.findIndex((x) => x.v === seen))) : [log[0]]; if (seen && !log.some((x) => x.v === seen)) fresh = [log[0]];
  for (const e of fresh.slice(0, 3).reverse()) {
    const li = (arr) => arr.map((x) => '• ' + clip(x, 300)).join('\n').slice(0, 1800);
    await dcPost(DC_LOG, { embeds: [{ color: 0xd9822b, author: { name: 'Nasi Lemak – Webgame', icon_url: SITE_URL + '/c/icon-180.png', url: SITE_URL }, title: '📝  更新日誌  ·  Changelog ' + dcSafe(e.v), description: li(e.zh) + '\n\n' + li(e.en), footer: { text: String(e.d || '') }, timestamp: new Date().toISOString() }] });
  }
  await kv.set('dc:logver', log[0].v);
}
setTimeout(() => postChangelog().catch(() => { }), 12000);

/* ---- v41: after midnight (Taiwan time) post yesterday's daily challenge top 3 once (DISCORD_DAILYTOP_WEBHOOK_URL, else the daily / leaderboard / announcement channel) ---- */
const DC_DTOP = hookOk(process.env.DISCORD_DAILYTOP_WEBHOOK_URL) || DC_LBS.daily || DC_LB || DC_ANN;
async function postDailyTop(force, today) {
  if (!DC_DTOP || !ACCT_ON || (!(PERSIST || process.env.NL_TEST_DTOP) && !force)) return false;
  const y = today ? twDay() : twDay(Date.now() - 86400000); if (!force) { const last = await kv.get('dc:dtop'); if (last && String(last) >= y) return false; if (!(await kv.setnx('dc:dtop:' + y, '1', 259200))) return false; }
  const top = await kv.ztop('lb:dd:' + y, 3); const lines = []; let av = '';
  for (let i = 0; i < top.length; i++) { const a = await loadAcct(top[i].m); if (!a || a.ban) continue; if (!av) av = a.av || ''; const sc = top[i].score, pts = Math.floor(sc / 10000), cards = Math.floor((sc % 10000) / 100), turns = 99 - (sc % 100); lines.push(MEDAL[i] + ' **' + dcSafe(a.name) + '**\n┗ **' + pts + '** 分 · ' + cards + ' 張 · ' + turns + ' 回合  ·  Lv.' + lvOfXp(a.st && a.st.xp)); }
  if (!force) await kv.set('dc:dtop', y);
  if (!lines.length) return false;
  const n = await kv.zcard('lb:dd:' + y).catch(() => 0);
  await dcPost(DC_DTOP, { embeds: [{ color: 0x3fae6a, author: { name: 'Nasi Lemak – Webgame', icon_url: SITE_URL + '/c/icon-180.png', url: SITE_URL }, title: '📅  每日挑戰前三名  ·  Daily Challenge Top 3', description: '-# ' + y + ' · 同一副牌，比誰的椰漿飯分數高 · Same deck for everyone, best score wins\n' + lines.join('\n') + '\n\n參加人數 Players：**' + n + '**', thumbnail: av ? { url: SITE_URL + '/c/av/' + av + '.webp' } : undefined, footer: { text: '今天的新牌已經開放 · Today\'s new deal is open' }, timestamp: new Date().toISOString() }] });
  return true;
}
if (DC_DTOP && (PERSIST || process.env.NL_TEST_DTOP)) { setTimeout(() => postDailyTop().catch(() => { }), 25000); setInterval(() => postDailyTop().catch(() => { }), +process.env.NL_DTOP_EVERY || 300000); }

/* ================= v44: weekly recap to Discord (Monday after the week ends; also /weekly): games, players, new accounts, top winners, kindest players ================= */
const DC_RECAP = hookOk(process.env.DISCORD_RECAP_WEBHOOK_URL) || DC_ANN || DC_DTOP;
async function weekRecapData(k) {
  const mon = Date.parse(k + 'T00:00:00Z') - 8 * 3600000; const days = []; for (let i = 0; i < 7; i++) days.push(twDay(mon + i * 86400000));
  const docs = (await kv.mget(days.map((d) => 'gm:d:' + d))).map(bkParse).filter(Boolean); const sum = (x) => docs.reduce((n, o) => n + (o[x] || 0), 0);
  const g = sum('g'), tg = sum('tg'), tt = sum('t'); const players = await kv.zcard('wr:p:' + k).catch(() => 0);
  const fresh = (await kv.ztop('idx:acct', 600).catch(() => [])).filter((x) => x.score >= mon && x.score < mon + 7 * 86400000).length;
  const wins = new Map(); for (const d of days) { const top = await kv.ztop('lb:dw:' + d, 40).catch(() => []); top.forEach((x) => wins.set(x.m, (wins.get(x.m) || 0) + x.score)); }
  const topW = [...wins.entries()].sort((a, b) => b[1] - a[1]).slice(0, 3); const topL = (await kv.ztop('lb:lk:' + k, 3).catch(() => [])).filter((x) => x.score > 0);
  return { k, g, r: sum('r'), pk: sum('pk'), sw: sum('sw'), ch: sum('ch'), tr: sum('tr'), avgT: tg ? Math.round(tt / tg) : 0, players, fresh, topW, topL, days };
}
async function postWeekRecap(force, thisWeek) {
  if (!DC_RECAP || !ACCT_ON || (!(PERSIST || process.env.NL_TEST_DTOP) && !force)) return false;
  const k = thisWeek ? weekAt().key : weekAt(Date.now() - 7 * 86400000).key;
  if (!force) { if (!(await kv.setnx('wr:ann:' + k, '1', 31536000))) return false; }
  const D = await weekRecapData(k); if (!D.g && !D.players) return false;
  const nm = async (id, i, v, u) => { const o = await loadAcct(id); return o && !o.ban ? MEDAL[i] + ' **' + dcSafe(o.name) + '** · ' + v + u : null; };
  const wl = (await Promise.all(D.topW.map((x, i) => nm(x[0], i, x[1], ' 勝 wins')))).filter(Boolean); const ll = (await Promise.all(D.topL.map((x, i) => nm(x.m, i, x.score, ' 👍')))).filter(Boolean);
  const fields = [
    { name: '🎮 對局 Games', value: '**' + D.g + '**', inline: true }, { name: '👥 玩家 Players', value: '**' + D.players + '**', inline: true }, { name: '🌱 新玩家 New', value: '**' + D.fresh + '**', inline: true },
    { name: '🍛 椰漿飯 Packs', value: '**' + D.pk + '**', inline: true }, { name: '🪰 拍蒼蠅 Swats', value: '**' + D.sw + '**', inline: true }, { name: '⏱ 平均回合 Avg turns', value: '**' + (D.avgT || '—') + '**', inline: true }];
  if (wl.length) fields.push({ name: '🏆 本週最多勝場 Most wins', value: wl.join('\n'), inline: false });
  if (ll.length) fields.push({ name: '👍 最佳牌品 Best sports', value: ll.join('\n'), inline: false });
  await dcPost(DC_RECAP, { embeds: [{ color: 0xe0902a, author: { name: 'Nasi Lemak – Webgame', icon_url: SITE_URL + '/c/icon-180.png', url: SITE_URL }, title: '📰  每週回顧  ·  Weekly Recap', description: '-# ' + D.k + ' ~ ' + D.days[6] + (thisWeek ? ' · 本週至今 so far' : '') + ' · 對局數與玩家數從伺服器開始統計起算 / counted from when tracking began', fields, footer: { text: SITE_URL.replace(/^https?:\/\//, '') }, timestamp: new Date().toISOString() }] });
  return true;
}
if (DC_RECAP && (PERSIST || process.env.NL_TEST_DTOP)) { setTimeout(() => postWeekRecap().catch(() => { }), 40000); setInterval(() => postWeekRecap().catch(() => { }), +process.env.NL_DTOP_EVERY || 300000); }
setTimeout(() => refBackfill(), 15000);


/* ================= Discord admin bot: slash commands through the Interactions endpoint (optional, zh/en) ================= */
const DCA = { app: process.env.DISCORD_APP_ID || '', key: process.env.DISCORD_PUBLIC_KEY || '', bot: process.env.DISCORD_BOT_TOKEN || '', guild: process.env.DISCORD_GUILD_ID || '', api: process.env.DISCORD_API_BASE || 'https://discord.com/api/v10', admins: (process.env.DISCORD_ADMIN_IDS || '').split(/[,\s]+/).filter((x) => /^\d{5,25}$/.test(x)) };
const DC_BOT = /^[0-9a-f]{64}$/i.test(DCA.key) && /^\d{5,25}$/.test(DCA.app) && DCA.admins.length > 0;
let dcPub = null; if (DC_BOT) { try { dcPub = crypto.createPublicKey({ key: Buffer.concat([Buffer.from('302a300506032b6570032100', 'hex'), Buffer.from(DCA.key, 'hex')]), format: 'der', type: 'spki' }); } catch (e) { dcPub = null; } }
function dcVerify(req, raw) { try { const sig = req.headers['x-signature-ed25519'], ts = req.headers['x-signature-timestamp']; if (!dcPub || !sig || !ts) return false; return crypto.verify(null, Buffer.from(String(ts) + raw), dcPub, Buffer.from(String(sig), 'hex')); } catch (e) { return false; } }
/* every reply follows the language of the Discord client of whoever pressed the button: Chinese for zh-*, English otherwise */
const dcLang = (it) => (/^zh/i.test(String((it && (it.locale || it.guild_locale)) || '')) ? 'zh' : 'en');
const Z = (lg, zh, en) => (lg === 'zh' ? zh : en);
const zl = (zh) => ({ 'zh-TW': zh, 'zh-CN': zh });
const DC_CMDS = [
  { name: 'feedback', name_localizations: zl('回報'), description: 'Review player feedback; mark as done or delete', description_localizations: zl('查看玩家回報，可標記已處理或刪除'), dm_permission: false, options: [
    { type: 3, name: 'status', description: 'Which ones to show', description_localizations: zl('要看哪些'), choices: [{ name: 'Open', name_localizations: zl('未處理'), value: 'open' }, { name: 'All', name_localizations: zl('全部'), value: 'all' }] },
    { type: 4, name: 'page', description: 'Page number', description_localizations: zl('第幾頁'), min_value: 1 }] },
  { name: 'stats', name_localizations: zl('統計'), description: 'Visitors today / last 7 days, and who is online now', description_localizations: zl('今日與近 7 日訪客數據、目前在線'), dm_permission: false },
  { name: 'player', name_localizations: zl('玩家'), description: 'Find a player by player code, Gmail or name; see reports, reset name or ban', description_localizations: zl('用玩家代碼、Gmail 或名字查玩家，可看回報、重設名字或停權'), dm_permission: false, options: [
    { type: 3, name: 'query', description: 'Player code (XXXXX-XXXXX or guest G-XXXX-XXXX), Gmail, or name (partial is fine)', description_localizations: zl('玩家代碼（XXXXX-XXXXX 或訪客 G-XXXX-XXXX）、Gmail，或名字（部分即可）'), required: true, max_length: 60 }] },
  { name: 'announce', name_localizations: zl('公告'), description: 'Show an announcement banner to players', description_localizations: zl('向所有玩家發布公告'), dm_permission: false, options: [
    { type: 1, name: 'post', description: 'Publish an announcement', description_localizations: zl('發布公告'), options: [
      { type: 3, name: 'text', description: 'Chinese text (long text and line breaks are fine, max 1500 chars)', description_localizations: zl('中文公告內容（可以很長、可換行，最多 1500 字）'), required: true, max_length: 1500 },
      { type: 3, name: 'text_en', description: 'English text (optional; shown to players using English, max 1500 chars)', description_localizations: zl('英文內容（選填，英文介面的玩家會看到，最多 1500 字）'), max_length: 1500 }] },
    { type: 1, name: 'clear', description: 'Take the announcement down', description_localizations: zl('撤下目前公告') },
    { type: 1, name: 'show', description: 'Show the current announcement', description_localizations: zl('查看目前公告') },
    { type: 1, name: 'list', description: 'List the current and past announcements, and delete any of them', description_localizations: zl('查看目前與過去的公告，可刪除') }] },
  { name: 'event', name_localizations: zl('活動'), description: 'Limited-time XP boost for players: start, stop, weekend boost, status', description_localizations: zl('限時經驗值加成活動：開始、結束、週末加成、查看'), dm_permission: false, options: [
    { type: 1, name: 'start', name_localizations: zl('開始'), description: 'Start an XP boost now', description_localizations: zl('現在開始經驗值加成'), options: [
      { type: 3, name: 'multiplier', name_localizations: zl('倍率'), description: 'How much XP', description_localizations: zl('經驗值倍率'), required: true, choices: [{ name: 'x1.5', value: '1.5' }, { name: 'x2', value: '2' }, { name: 'x3', value: '3' }] },
      { type: 4, name: 'hours', name_localizations: zl('小時'), description: 'How many hours it lasts (1-168)', description_localizations: zl('持續幾小時（1-168）'), required: true, min_value: 1, max_value: 168 },
      { type: 3, name: 'name_zh', name_localizations: zl('中文名稱'), description: 'Chinese name shown to players (optional)', description_localizations: zl('玩家看到的中文活動名稱（選填）'), max_length: 30 },
      { type: 4, name: 'in_hours', name_localizations: zl('幾小時後開始'), description: 'Start later: how many hours from now (0 = right now)', description_localizations: zl('延後開始：幾小時後（0 = 現在）'), min_value: 0, max_value: 720 },
      { type: 3, name: 'name_en', name_localizations: zl('英文名稱'), description: 'English name shown to players (optional)', description_localizations: zl('玩家看到的英文活動名稱（選填）'), max_length: 40 }] },
    { type: 1, name: 'referral', name_localizations: zl('邀請獎勵'), description: 'Turn the invite-reward event on or off', description_localizations: zl('開關邀請獎勵活動'), options: [
      { type: 3, name: 'state', name_localizations: zl('狀態'), description: 'On or off', description_localizations: zl('開或關'), required: true, choices: [{ name: 'On', name_localizations: zl('開'), value: 'on' }, { name: 'Off', name_localizations: zl('關'), value: 'off' }] }] },
    { type: 1, name: 'stop', name_localizations: zl('結束'), description: 'Stop the current boost', description_localizations: zl('結束目前的活動') },
    { type: 1, name: 'weekend', name_localizations: zl('週末'), description: 'Turn the automatic weekend boost on or off (Sat and Sun, UTC+8)', description_localizations: zl('開關每週六日（UTC+8）的自動加成'), options: [
      { type: 3, name: 'state', name_localizations: zl('狀態'), description: 'On or off', description_localizations: zl('開或關'), required: true, choices: [{ name: 'On', name_localizations: zl('開'), value: 'on' }, { name: 'Off', name_localizations: zl('關'), value: 'off' }] },
      { type: 3, name: 'multiplier', name_localizations: zl('倍率'), description: 'How much XP (default x1.5)', description_localizations: zl('經驗值倍率（預設 1.5）'), choices: [{ name: 'x1.5', value: '1.5' }, { name: 'x2', value: '2' }] }] },
    { type: 1, name: 'status', name_localizations: zl('查看'), description: 'Show what is running now', description_localizations: zl('查看目前的活動') }] },
  { name: 'backup', name_localizations: zl('備份'), description: 'Back up all player data now, check backup status, or restore from a backup file', description_localizations: zl('立即備份全部玩家資料、查看備份狀態，或用備份檔還原'), dm_permission: false, options: [
    { type: 1, name: 'now', name_localizations: zl('立即'), description: 'Back up everything now', description_localizations: zl('現在就備份') },
    { type: 1, name: 'status', name_localizations: zl('狀態'), description: 'Show the last backup', description_localizations: zl('查看上次備份') },
    { type: 1, name: 'restore', name_localizations: zl('還原'), description: 'Restore players from a backup file', description_localizations: zl('用備份檔把玩家資料還原'), options: [
      { type: 11, name: 'file', name_localizations: zl('檔案'), description: 'The nl-backup-....json.gz file from the backup channel', description_localizations: zl('備份頻道裡的 nl-backup-....json.gz 檔'), required: true }] }] },
  { name: 'leaderboard', name_localizations: zl('排行榜'), description: 'Refresh the live leaderboard message now', description_localizations: zl('立即更新 Discord 的即時排行榜'), dm_permission: false },
  { name: 'share', name_localizations: zl('分享'), description: 'Share a new Instagram / Threads post or story in a Discord channel', description_localizations: zl('把 IG／Threads 的新貼文或限動發到 Discord 頻道'), dm_permission: false, options: [
    { type: 1, name: 'post', name_localizations: zl('發布'), description: 'Post it now', description_localizations: zl('立即發布'), options: [
      { type: 3, name: 'type', name_localizations: zl('類型'), description: 'What kind of update', description_localizations: zl('這是什麼類型的更新'), required: true, choices: [
        { name: '📸 Instagram post', name_localizations: zl('📸 Instagram 貼文'), value: 'ig' }, { name: '⭕ Instagram story', name_localizations: zl('⭕ Instagram 限時動態'), value: 'story' }, { name: '🧵 Threads post', name_localizations: zl('🧵 Threads 貼文'), value: 'threads' }, { name: '📢 Other news', name_localizations: zl('📢 其他消息'), value: 'news' }] },
      { type: 3, name: 'link', name_localizations: zl('連結'), description: 'Link to the post or story', description_localizations: zl('貼文或限動的連結'), max_length: 300 },
      { type: 3, name: 'text', name_localizations: zl('文字'), description: 'A few words to go with it', description_localizations: zl('想附上的一小段話'), max_length: 600 },
      { type: 5, name: 'ping', name_localizations: zl('提及全體'), description: 'Also @everyone (default no)', description_localizations: zl('同時 @everyone（預設不要）') }] },
    { type: 1, name: 'channel', name_localizations: zl('頻道'), description: 'Pick the channel for these posts', description_localizations: zl('選擇要發到哪個頻道'), options: [
      { type: 7, name: 'channel', name_localizations: zl('頻道'), description: 'A text channel', description_localizations: zl('選一個文字頻道'), required: true, channel_types: [0, 5] }] }] },
  { name: 'ticket', name_localizations: zl('客服'), description: 'Support tickets: post the panel, set the category, check status', description_localizations: zl('客服票口：貼出面板、設定分類、檢查狀態'), dm_permission: false, options: [
    { type: 1, name: 'panel', name_localizations: zl('面板'), description: 'Post the "open a ticket" panel in this channel', description_localizations: zl('在這個頻道貼出「開票」面板') },
    { type: 1, name: 'category', name_localizations: zl('分類'), description: 'Pick the category where new tickets are created', description_localizations: zl('選擇新票要建立在哪個分類底下'), options: [
      { type: 7, name: 'category', name_localizations: zl('分類'), description: 'A category', description_localizations: zl('選一個分類'), required: true, channel_types: [4] }] },
    { type: 1, name: 'status', name_localizations: zl('狀態'), description: 'Check that tickets are ready', description_localizations: zl('檢查客服票口是否就緒') }] },
  { name: 'welcome', name_localizations: zl('歡迎'), description: 'Welcome new members and give them a role automatically', description_localizations: zl('歡迎新成員，並自動給身分組'), dm_permission: false, options: [
    { type: 1, name: 'channel', name_localizations: zl('頻道'), description: 'Set the channel for welcome messages', description_localizations: zl('設定發歡迎訊息的頻道'), options: [
      { type: 7, name: 'channel', name_localizations: zl('頻道'), description: 'Pick a text channel', description_localizations: zl('選一個文字頻道'), required: true, channel_types: [0, 5] }] },
    { type: 1, name: 'role', name_localizations: zl('身分組'), description: 'Set the role every newcomer gets automatically', description_localizations: zl('設定新成員自動拿到的身分組'), options: [
      { type: 8, name: 'role', name_localizations: zl('身分組'), description: 'Pick a role', description_localizations: zl('選一個身分組'), required: true }] },
    { type: 1, name: 'message', name_localizations: zl('訊息'), description: 'Change the welcome text ({user}, {name}, {n} = guest number)', description_localizations: zl('更換歡迎文字（{user} = @新成員、{name} = 名字、{n} = 第幾位客人）'), options: [
      { type: 3, name: 'text', description: 'Chinese text (max 300 chars)', description_localizations: zl('中文內容（最多 300 字）'), required: true, max_length: 300 },
      { type: 3, name: 'text_en', description: 'English text (optional)', description_localizations: zl('英文內容（選填）'), max_length: 300 }] },
    { type: 1, name: 'status', name_localizations: zl('狀態'), description: 'Check that everything is ready', description_localizations: zl('檢查是否一切就緒') },
    { type: 1, name: 'test', name_localizations: zl('測試'), description: 'Post a preview of the welcome message', description_localizations: zl('在歡迎頻道發一則預覽') },
    { type: 1, name: 'off', name_localizations: zl('關閉'), description: 'Turn welcome / auto role off', description_localizations: zl('關閉歡迎或自動身分組'), options: [
      { type: 3, name: 'target', description: 'What to turn off (default: everything)', description_localizations: zl('要關閉什麼（預設全部）'), choices: [{ name: 'Everything', name_localizations: zl('全部'), value: 'all' }, { name: 'Welcome channel', name_localizations: zl('歡迎頻道'), value: 'channel' }, { name: 'Auto role', name_localizations: zl('自動身分組'), value: 'role' }, { name: 'Custom text', name_localizations: zl('自訂文字'), value: 'message' }] }] }] },
  { name: 'link', name_localizations: zl('連結'), description: 'Link your game account (get the code in the game: Profile > Discord)', description_localizations: zl('連結遊戲帳號（在遊戲「個人資料 > Discord」取得代碼）'), dm_permission: false, options: [
    { type: 3, name: 'code', name_localizations: zl('代碼'), description: 'The 6-character code from the game', description_localizations: zl('遊戲裡顯示的 6 碼代碼'), required: true, max_length: 12 }] },
  { name: 'dailytop', name_localizations: zl('前三名'), description: 'Post the daily challenge top 3 to its channel now (also a way to test the webhook)', description_localizations: zl('現在就把每日挑戰前三名發到頻道（也可以用來測試設定）'), dm_permission: false, options: [
    { type: 3, name: 'day', name_localizations: zl('哪一天'), description: 'Which day (default: yesterday)', description_localizations: zl('哪一天（預設昨天）'), choices: [{ name: 'Yesterday', name_localizations: zl('昨天'), value: 'yesterday' }, { name: 'Today', name_localizations: zl('今天'), value: 'today' }] }] },
  { name: 'dailyreset', name_localizations: zl('每日重置'), description: "Reset today's daily challenge for everybody (clears the board and every player's record for today)", description_localizations: zl('把今天的每日挑戰重置（清空榜單和所有人今天的紀錄，大家可以重打）'), dm_permission: false },
  { name: 'weekly', name_localizations: zl('週報'), description: 'Post the weekly recap to its channel now (also a way to test the webhook)', description_localizations: zl('現在就把每週回顧發到頻道（也可以用來測試設定）'), dm_permission: false, options: [
    { type: 3, name: 'week', name_localizations: zl('哪一週'), description: 'Which week (default: last week)', description_localizations: zl('哪一週（預設上週）'), choices: [{ name: 'Last week', name_localizations: zl('上週'), value: 'last' }, { name: 'This week so far', name_localizations: zl('本週至今'), value: 'this' }] }] },
  { name: 'mystats', name_localizations: zl('我的戰績'), description: 'Show your own game stats and update your level / season roles', description_localizations: zl('看自己的遊戲戰績，並更新等級／賽季身分組'), dm_permission: false },
];
async function dcRegister() {
  if (!DC_BOT || !DCA.bot) return;
  const url = DCA.api + '/applications/' + DCA.app + (/^\d{5,25}$/.test(DCA.guild) ? '/guilds/' + DCA.guild : '') + '/commands';
  const strip = (o) => { const c = JSON.parse(JSON.stringify(o)); (function w(x) { if (Array.isArray(x)) x.forEach(w); else if (x && typeof x === 'object') { delete x.name_localizations; delete x.description_localizations; Object.keys(x).forEach((k) => w(x[k])); } })(c); return c; };
  for (const loc of [true, false]) {
    const body = loc ? DC_CMDS : strip(DC_CMDS);
    const r = await fetch(url, { method: 'PUT', headers: { authorization: 'Bot ' + DCA.bot, 'content-type': 'application/json' }, body: JSON.stringify(body) }).catch(() => null);
    if (r && r.ok) { console.log('Discord slash commands registered' + (loc ? '' : ' (no localizations)')); return; }
    console.log('Discord command registration failed', r ? r.status : 'net', r ? (await r.text().catch(() => '')).slice(0, 300) : '');
  }
}
if (DC_BOT) setTimeout(dcRegister, 3000);

/* ================= welcome new members + auto role (needs the Discord Gateway: a small built-in WebSocket client, zero dependencies) ================= */
const GW_URL = process.env.DISCORD_GATEWAY_URL || 'wss://gateway.discord.gg';
const BOT_PERMS = '268520464'; // View Channel + Send Messages + Embed Links + Read History + Manage Roles + Manage Channels
let wCache;
async function wRaw() { if (wCache === undefined) { try { const r = await kv.get('dc:wcfg'); wCache = r ? JSON.parse(typeof r === 'string' ? r : JSON.stringify(r)) : {}; } catch (e) { wCache = {}; } } return wCache; }
const dcId = (x) => (/^\d{5,25}$/.test(String(x || '')) ? String(x) : '');
async function getW() { const c = await wRaw(); return { ch: dcId(c.ch) || dcId(process.env.DISCORD_WELCOME_CHANNEL_ID), role: dcId(c.role) || dcId(process.env.DISCORD_AUTOROLE_ID), msg: String(c.msg || ''), en: String(c.en || ''), g: dcId(c.g) }; }
async function setW(patch) { const c = Object.assign({}, await wRaw(), patch); Object.keys(c).forEach((k) => { if (c[k] === '' || c[k] == null) delete c[k]; }); wCache = c; await kv.set('dc:wcfg', JSON.stringify(c)); }
async function dcBot(method, p, body, reason, retried) {
  try {
    const h = { authorization: 'Bot ' + DCA.bot }; if (body) h['content-type'] = 'application/json'; if (reason) h['x-audit-log-reason'] = encodeURIComponent(reason);
    const r = await fetch(DCA.api + p, { method, headers: h, body: body ? JSON.stringify(body) : undefined });
    if (r.status === 429 && !retried) { const j = await r.json().catch(() => ({})); await new Promise((ok) => setTimeout(ok, Math.min(5000, (+j.retry_after || 1) * 1000 + 100))); return dcBot(method, p, body, reason, true); }
    const text = await r.text().catch(() => ''); let json = null; try { json = JSON.parse(text); } catch (e) { /* not json */ }
    return { ok: r.ok, status: r.status, text, json };
  } catch (e) { return { ok: false, status: 0, text: String((e && e.message) || e), json: null }; }
}
const ordEn = (n) => n + (n % 100 >= 11 && n % 100 <= 13 ? 'th' : ({ 1: 'st', 2: 'nd', 3: 'rd' }[n % 10] || 'th'));
function welcomeMsg(w, u, n) {
  const mention = '<@' + u.id + '>'; const nm = dcSafe(u.global_name || u.username || ''); n = n > 0 ? n | 0 : 0;
  const fill = (s) => String(s).replace(/\{user\}/g, mention).replace(/\{name\}/g, nm).replace(/\{n\}/g, n ? String(n) : '?');
  const zh = w.msg ? fill(w.msg) : mention + ' 歡迎加入！🍚\n' + (n ? '你是我們的第 **' + n + '** 位客人！🎉\n' : '') + '來玩一局 Nasi Lemak 吧：' + SITE_URL;
  const en = w.en ? fill(w.en) : (w.msg ? '' : 'Welcome ' + mention + '! ' + (n ? 'You are our **' + ordEn(n) + '** guest 🎉\n' : '') + 'Come and play a round of Nasi Lemak: ' + SITE_URL);
  const emb = { color: 0xd9822b, author: { name: 'Nasi Lemak – Webgame', icon_url: SITE_URL + '/c/icon-180.png', url: SITE_URL }, title: '🍚  歡迎 · Welcome', description: (zh + (en ? '\n\n' + en : '')).slice(0, 2000) };
  if (u.avatar && /^[a-z0-9_]+$/i.test(String(u.avatar))) emb.thumbnail = { url: 'https://cdn.discordapp.com/avatars/' + u.id + '/' + u.avatar + '.png?size=128' };
  return { content: mention, embeds: [emb], allowed_mentions: { users: [String(u.id)] } };
}
/* minimal WebSocket client (RFC 6455): enough for the Discord gateway (text frames, ping/pong, close) */
function wsOpen(u, h) {
  let url; try { url = new URL(u); } catch (e) { setImmediate(() => h.close(1006, 'bad url')); return { send() { }, close() { } }; }
  const secure = url.protocol === 'wss:'; const mod = secure ? require('https') : http;
  let sock = null, buf = Buffer.alloc(0), parts = [], done = false;
  const finish = (code, why) => { if (done) return; done = true; clearTimeout(ct); try { if (sock) sock.destroy(); } catch (e) { /* ignore */ } h.close(code, why); };
  const frame = (op, payload) => {
    const len = payload.length; const hd = Buffer.alloc(len < 126 ? 2 : len < 65536 ? 4 : 10); hd[0] = 0x80 | op;
    if (len < 126) hd[1] = 0x80 | len; else if (len < 65536) { hd[1] = 0x80 | 126; hd.writeUInt16BE(len, 2); } else { hd[1] = 0x80 | 127; hd.writeUInt32BE(0, 2); hd.writeUInt32BE(len, 6); }
    const mask = crypto.randomBytes(4); const body = Buffer.alloc(len); for (let i = 0; i < len; i++) body[i] = payload[i] ^ mask[i & 3]; return Buffer.concat([hd, mask, body]);
  };
  const write = (op, payload) => { try { if (sock && !sock.destroyed) sock.write(frame(op, payload)); } catch (e) { /* ignore */ } };
  const parse = () => {
    for (; ;) {
      if (done || buf.length < 2) return;
      const fin = !!(buf[0] & 0x80), op = buf[0] & 15, masked = !!(buf[1] & 0x80); let len = buf[1] & 127, off = 2;
      if (len === 126) { if (buf.length < 4) return; len = buf.readUInt16BE(2); off = 4; } else if (len === 127) { if (buf.length < 10) return; len = buf.readUInt32BE(2) * 4294967296 + buf.readUInt32BE(6); off = 10; }
      if (len > 16e6) return finish(1009, 'too big');
      let mk = null; if (masked) { if (buf.length < off + 4) return; mk = buf.subarray(off, off + 4); off += 4; }
      if (buf.length < off + len) return;
      let p = Buffer.from(buf.subarray(off, off + len)); if (mk) for (let i = 0; i < p.length; i++) p[i] ^= mk[i & 3];
      buf = buf.subarray(off + len);
      if (op === 1 || op === 2 || op === 0) { if (op !== 0) parts = []; parts.push(p); if (fin) { const t = Buffer.concat(parts).toString('utf8'); parts = []; if (op !== 2) h.msg(t); } }
      else if (op === 8) { const code = p.length >= 2 ? p.readUInt16BE(0) : 1005; write(8, p.subarray(0, 2)); return finish(code, p.subarray(2).toString('utf8')); }
      else if (op === 9) write(10, p);
    }
  };
  const key = crypto.randomBytes(16).toString('base64');
  const req = mod.request({ hostname: url.hostname, port: url.port || (secure ? 443 : 80), path: (url.pathname || '/') + url.search, headers: { Connection: 'Upgrade', Upgrade: 'websocket', 'Sec-WebSocket-Key': key, 'Sec-WebSocket-Version': '13' } });
  const ct = setTimeout(() => { if (!sock) { try { req.destroy(); } catch (e) { /* ignore */ } finish(1006, 'timeout'); } }, 15000);
  req.on('upgrade', (res, s) => {
    if (res.headers['sec-websocket-accept'] !== crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64')) { s.destroy(); return finish(1006, 'bad handshake'); }
    sock = s; clearTimeout(ct); s.setNoDelay(true); s.on('data', (c) => { buf = Buffer.concat([buf, c]); parse(); }); s.on('close', () => finish(1006, 'closed')); s.on('error', () => finish(1006, 'error')); h.open();
  });
  req.on('response', (r) => { r.resume(); finish(1006, 'http ' + r.statusCode); });
  req.on('error', (e) => finish(1006, String((e && e.message) || e)));
  req.end();
  return { send(t) { write(1, Buffer.from(String(t))); }, close(code) { const b = Buffer.alloc(2); b.writeUInt16BE(code || 1000); write(8, b); setTimeout(() => finish(code || 1000, 'local'), 300); } };
}
const GW = { st: 'off', err: '', joins: 0, guilds: new Set(), roleErr: '', chErr: '', last: 0, cnt: {} };
let gwSeq = null, gwSess = '', gwUrl = '', gwHbT = null, gwHbI = null, gwAck = true, gwTry = 0, gwOn = false, gwRetry = null, gwWs = null;
const gwHbClear = () => { clearTimeout(gwHbT); clearInterval(gwHbI); gwHbT = gwHbI = null; };
function gwStart() { if (gwOn || !DCA.bot) return; gwOn = true; gwTry = 0; gwConnect(); }
function gwConnect() {
  if (!gwOn) return; clearTimeout(gwRetry); gwRetry = null; GW.st = 'connecting';
  const base = (gwSess && gwUrl) || GW_URL; const target = base.replace(/\/+$/, '') + '/?v=10&encoding=json'; let ws = null;
  const hb = () => { if (!ws) return; if (!gwAck) { ws.close(4000); return; } gwAck = false; ws.send(JSON.stringify({ op: 1, d: gwSeq })); };
  ws = wsOpen(target, {
    open() { gwAck = true; },
    msg(t) {
      let p; try { p = JSON.parse(t); } catch (e) { return; } if (p.s != null) gwSeq = p.s;
      if (p.op === 10) {
        const iv = Math.max(5000, +(p.d && p.d.heartbeat_interval) || 41250); gwHbClear(); gwHbT = setTimeout(() => { hb(); gwHbI = setInterval(hb, iv); }, Math.floor(iv * Math.random()));
        if (gwSess && gwSeq != null) ws.send(JSON.stringify({ op: 6, d: { token: DCA.bot, session_id: gwSess, seq: gwSeq } }));
        else ws.send(JSON.stringify({ op: 2, d: { token: DCA.bot, intents: 3, properties: { os: 'linux', browser: 'nasi-lemak', device: 'nasi-lemak' }, presence: { status: 'online', activities: [{ name: 'Nasi Lemak – Webgame', type: 0 }] } } }));
      } else if (p.op === 11) gwAck = true;
      else if (p.op === 1) hb();
      else if (p.op === 7) ws.close(4000);
      else if (p.op === 9) { if (!p.d) { gwSess = ''; gwSeq = null; } gwTry = Math.max(gwTry, 1); ws.close(4000); }
      else if (p.op === 0) {
        const d = p.d || {};
        if (p.t === 'READY') { gwSess = d.session_id || ''; gwUrl = d.resume_gateway_url || ''; GW.st = 'on'; GW.err = ''; gwTry = 0; GW.guilds = new Set((d.guilds || []).map((g) => g.id)); console.log('Discord gateway ready'); }
        else if (p.t === 'RESUMED') { GW.st = 'on'; GW.err = ''; gwTry = 0; }
        else if (p.t === 'GUILD_CREATE') { GW.guilds.add(d.id); if (d.member_count != null) GW.cnt[d.id] = +d.member_count || 0; setTimeout(() => gwCatchUp(d.id), 4000); if (!gwCatchT) { gwCatchT = setInterval(() => GW.guilds.forEach((g) => gwCatchUp(g)), 300000); if (gwCatchT.unref) gwCatchT.unref(); } }
        else if (p.t === 'GUILD_DELETE') { if (!d.unavailable) { GW.guilds.delete(d.id); delete GW.cnt[d.id]; } }
        else if (p.t === 'GUILD_MEMBER_REMOVE') { if (GW.cnt[d.guild_id] > 0) GW.cnt[d.guild_id]--; }
        else if (p.t === 'GUILD_MEMBER_ADD') { if (GW.cnt[d.guild_id] != null) GW.cnt[d.guild_id]++; gwJoin(d).catch((e) => console.log('welcome error', e && e.message)); }
        else if (p.t === 'GUILD_MEMBER_UPDATE') { const k = String(d.guild_id) + ':' + (d.user && d.user.id); if (d.pending === false && gwPend.has(k)) { gwPend.delete(k); gwJoin(Object.assign({}, d, { pending: false })).catch(() => { }); } }
      }
    },
    close(code, why) {
      gwHbClear(); if (gwWs === ws) gwWs = null; if (!gwOn) return;
      if (code === 4004) { GW.st = 'auth'; GW.err = 'token'; gwOn = false; console.log('Discord gateway: invalid bot token'); return; }
      if (code === 4014 || code === 4013) { GW.st = 'intent'; GW.err = 'intent'; gwOn = false; console.log('Discord gateway: Server Members Intent is not enabled'); return; }
      if (code === 4010 || code === 4011 || code === 4012) { GW.st = 'error'; GW.err = 'code ' + code; gwOn = false; return; }
      if (code === 4007 || code === 4009) { gwSess = ''; gwSeq = null; }
      GW.st = 'connecting'; GW.err = String(why || code || ''); gwTry++; gwRetry = setTimeout(gwConnect, Math.min(60000, 1000 * Math.pow(2, Math.min(gwTry, 6))));
    },
  });
  gwWs = ws;
}
/* "you are our Nth guest": the server's member count minus bots (needs the members intent, which the welcome feature already uses) */
async function guestNo(gid) {
  let n = GW.cnt[gid];
  if (!(n > 0)) { const r = await dcBot('GET', '/guilds/' + gid + '?with_counts=true'); n = r.ok && r.json ? +r.json.approximate_member_count || 0 : 0; if (n > 0) GW.cnt[gid] = n; }
  if (!(n > 0)) return 0;
  if (n <= 1000) { const r = await dcBot('GET', '/guilds/' + gid + '/members?limit=1000'); if (r.ok && Array.isArray(r.json)) n -= r.json.filter((m) => m.user && m.user.bot).length; }
  return Math.max(1, n);
}
const gwPend = new Map(), wJoinSeen = new Map(); let gwCatchT = null;
/* catch-up: welcome anyone who joined while the server was restarting or the gateway was reconnecting (the live join event is lost then) */
async function gwCatchUp(gid) {
  try {
    const w = await getW(); if (!w.ch && !w.role) return; gid = String(gid); if (DCA.guild ? gid !== String(DCA.guild) : (w.g && gid !== w.g)) return;
    /* who already got a welcome? read the welcome channel itself, so this also works without a database after a restart */
    let done = null;
    if (w.ch) { const mr = await dcBot('GET', '/channels/' + w.ch + '/messages?limit=100'); if (mr.ok && Array.isArray(mr.json)) { done = new Set(); mr.json.forEach((x) => { (x.mentions || []).forEach((u) => done.add(String(u.id))); String(x.content || '').replace(/<@!?(\d{5,25})>/g, (_, id) => { done.add(id); return ''; }); }); } }
    let since = Date.now() - 24 * 3600000;
    if (!done) { since = +(await kv.get('dc:wsince')) || 0; if (!since) { since = Date.now() - 90 * 60000; await kv.set('dc:wsince', String(since)); } }
    const r = await dcBot('GET', '/guilds/' + gid + '/members?limit=1000'); if (!r.ok || !Array.isArray(r.json)) return;
    const list = r.json.filter((m) => m.user && !m.user.bot && !m.pending && Date.parse(m.joined_at || 0) > since && !(done && done.has(String(m.user.id)))).sort((a, b) => Date.parse(a.joined_at) - Date.parse(b.joined_at));
    for (const m of list.slice(0, 10)) await gwJoin(Object.assign({}, m, { guild_id: gid }));
  } catch (e) { console.log('welcome catch-up error', e && e.message); }
}
async function gwJoin(m) {
  const u = m && m.user; if (!u || !u.id || u.bot) return; const w = await getW(); if (!w.ch && !w.role) return;
  const gid = String(m.guild_id || ''); if (DCA.guild ? gid !== DCA.guild : (w.g && gid !== w.g)) return;
  const k = gid + ':' + u.id; const nw = Date.now();
  if (m.pending) { gwPend.set(k, nw); if (gwPend.size > 300) for (const [kk, t] of gwPend) if (t < nw - 86400000) gwPend.delete(kk); return; }
  if (wJoinSeen.get(k) > nw - 600000) return; wJoinSeen.set(k, nw); if (wJoinSeen.size > 500) for (const [kk, t] of wJoinSeen) if (t < nw - 600000) wJoinSeen.delete(kk);
  const wdk = 'dc:wd:' + k; try { if (await kv.get(wdk)) return; } catch (e) { /* ignore */ }
  GW.joins++; GW.last = nw;
  try { await kv.set(wdk, '1'); } catch (e) { /* ignore */ }
  if (w.role && !(m.roles || []).includes(w.role)) { const r = await dcBot('PUT', '/guilds/' + gid + '/members/' + u.id + '/roles/' + w.role, null, 'Nasi Lemak auto role'); GW.roleErr = r.ok ? '' : r.status + ' ' + r.text.slice(0, 140); if (!r.ok) console.log('auto role failed', GW.roleErr); }
  if (w.ch) { const gn = await guestNo(gid).catch(() => 0); const r = await dcBot('POST', '/channels/' + w.ch + '/messages', welcomeMsg(w, u, gn)); GW.chErr = r.ok ? '' : r.status + ' ' + r.text.slice(0, 140); if (!r.ok) console.log('welcome post failed', GW.chErr); }
}
async function dcCheck(gid, roleId) {
  const out = { inGuild: false, manage: false, chan: false, below: null, exists: null, name: '' };
  if (!gid) return out; const rr = await dcBot('GET', '/guilds/' + gid + '/roles'); if (!rr.ok || !Array.isArray(rr.json)) return out;
  const mr = await dcBot('GET', '/guilds/' + gid + '/members/' + DCA.app); if (!mr.ok || !mr.json) return out;
  out.inGuild = true; const roles = rr.json, mine = mr.json.roles || []; const ev = roles.find((r) => r.id === gid);
  let perm = BigInt((ev && ev.permissions) || 0), top = 0; roles.forEach((r) => { if (mine.includes(r.id)) { perm |= BigInt(r.permissions || 0); top = Math.max(top, r.position); } });
  out.manage = !!(perm & (0x8n | 0x10000000n)); out.chan = !!(perm & (0x8n | 0x10n));
  if (roleId) { const tr = roles.find((r) => r.id === roleId); out.exists = !!tr; out.name = tr ? tr.name : ''; out.below = tr ? top > tr.position : null; }
  return out;
}
const dcInvite = (gid) => 'https://discord.com/oauth2/authorize?client_id=' + DCA.app + '&scope=bot%20applications.commands&permissions=' + BOT_PERMS + (gid ? '&guild_id=' + gid : '');
const RISKY = 0x8n | 0x2n | 0x4n | 0x10n | 0x20n | 0x2000n | 0x10000000n | 0x20000000n; // admin, kick, ban, channels, server, messages, roles, webhooks
function roleHints(lg, c) {
  const L = [];
  if (!c.inGuild) L.push(Z(lg, '⚠ 機器人還不在這個伺服器（或沒有 bot 權限）。請用這個連結重新邀請：\n' + dcInvite(String(DCA.guild || '')), '⚠ The bot is not in this server yet (or lacks the bot scope). Invite it with this link:\n' + dcInvite(String(DCA.guild || ''))));
  else { if (!c.manage) L.push(Z(lg, '⚠ 機器人沒有「管理身分組」權限，無法給身分組。', '⚠ The bot lacks the "Manage Roles" permission, so it cannot give roles.')); if (c.exists === false) L.push(Z(lg, '⚠ 找不到這個身分組（可能已被刪除）。', '⚠ That role no longer exists.')); else if (c.below === false) L.push(Z(lg, '⚠ 機器人的身分組位置比「' + c.name + '」低：請到 伺服器設定 → 身分組，把機器人的身分組拖到「' + c.name + '」上面。', '⚠ The bot\'s role sits below "' + c.name + '". Go to Server Settings → Roles and drag the bot\'s role above it.')); }
  return L;
}
async function dcWelcome(it, lg) {
  const d = it.data || {}; const sub = (d.options && d.options[0]) || {}; const so = sub.options || []; const opt = (n) => { const x = so.find((o) => o.name === n); return x ? x.value : undefined; };
  const gid = String(it.guild_id || ''); const rs = d.resolved || {}; const out = (t, extra) => Object.assign({ content: t, allowed_mentions: { parse: [] } }, extra || {});
  const envWarn = !PERSIST ? '\n' + Z(lg, '⚠ 目前沒有接 Upstash，設定重新啟動後會消失。請把下面兩行填到 Render 的環境變數，就永遠記得：', '⚠ No Upstash is connected, so these settings are lost when the server restarts. Put these two lines in your Render environment variables to keep them:') + '\n```\nDISCORD_WELCOME_CHANNEL_ID=<channel id>\nDISCORD_AUTOROLE_ID=<role id>\n```' : '';
  if (sub.name === 'channel') {
    const id = dcId(opt('channel')); if (!id) return out(Z(lg, '請選一個文字頻道', 'Please pick a text channel'));
    await setW({ ch: id, g: gid }); gwStart();
    return out(Z(lg, '✅ 歡迎訊息會發到 <#' + id + '>\n頻道代碼：`' + id + '`\n接著用 `/welcome status` 檢查一切是否就緒，或用 `/welcome test` 預覽。', '✅ Welcome messages will go to <#' + id + '>\nChannel ID: `' + id + '`\nNext: `/welcome status` to check everything, or `/welcome test` for a preview.') + envWarn);
  }
  if (sub.name === 'role') {
    const id = dcId(opt('role')); const r = (rs.roles || {})[id]; if (!id || !r) return out(Z(lg, '找不到這個身分組', 'Role not found'));
    if (id === gid) return out(Z(lg, '⛔ 不能用 @everyone', '⛔ @everyone cannot be used'));
    if (r.managed) return out(Z(lg, '⛔ 這是機器人或整合服務的專用身分組，無法自動給人', '⛔ This role belongs to a bot or integration and cannot be given'));
    let risky = false; try { risky = (BigInt(r.permissions || 0) & RISKY) !== 0n; } catch (e) { risky = false; }
    if (risky) return out(Z(lg, '⛔ 這個身分組有管理員／踢人／封鎖／管理頻道／管理伺服器／管理訊息／管理身分組等權限。為了安全，新成員自動給的身分組不能有這些權限，請另建一個普通身分組。', '⛔ This role has powerful permissions (admin, kick, ban, manage channels/server/messages/roles). For safety, the role given to every newcomer cannot have these. Please create a plain role instead.'));
    await setW({ role: id, g: gid }); gwStart(); const hints = roleHints(lg, await dcCheck(gid, id));
    return out(Z(lg, '✅ 新成員加入時會自動給 <@&' + id + '>\n身分組代碼：`' + id + '`', '✅ Newcomers will automatically get <@&' + id + '>\nRole ID: `' + id + '`') + (hints.length ? '\n' + hints.join('\n') : '\n' + Z(lg, '檢查通過 ✔（機器人有權限，且位置夠高）', 'Checks passed ✔ (the bot has permission and sits high enough)')) + envWarn);
  }
  if (sub.name === 'message') {
    const zh = clip(opt('text'), 300).trim(); const en = clip(opt('text_en'), 300).trim(); if (!zh) return out(Z(lg, '內容不能是空的', 'The text cannot be empty'));
    await setW({ msg: zh, en }); return out(Z(lg, '✅ 已更換歡迎文字（{user} 會變成 @新成員，{name} 是名字，{n} 是第幾位客人）。用 `/welcome test` 預覽。', '✅ Welcome text updated ({user} becomes the @mention, {name} is the display name, {n} is the guest number). Use `/welcome test` to preview.'));
  }
  if (sub.name === 'off') {
    const t = opt('target') || 'all'; const patch = {}; if (t === 'channel' || t === 'all') patch.ch = ''; if (t === 'role' || t === 'all') patch.role = ''; if (t === 'message' || t === 'all') { patch.msg = ''; patch.en = ''; }
    await setW(patch); const w = await getW(); const still = (patch.ch === '' && w.ch) || (patch.role === '' && w.role);
    return out(Z(lg, '✅ 已關閉', '✅ Turned off') + (still ? '\n' + Z(lg, '⚠ Render 的環境變數裡還有設定，要到 Render 刪掉才會完全關閉。', '⚠ A Render environment variable is still set; remove it there to turn it off completely.') : ''));
  }
  if (sub.name === 'test') {
    const w = await getW(); if (!w.ch) return out(Z(lg, '還沒設定歡迎頻道，先用 `/welcome channel`', 'No welcome channel yet. Use `/welcome channel` first'));
    const u = (it.member && it.member.user) || it.user || {}; const gn = gid ? await guestNo(gid).catch(() => 0) : 0; const r = await dcBot('POST', '/channels/' + w.ch + '/messages', welcomeMsg(w, u, gn));
    if (r.ok) return out(Z(lg, '✅ 已在 <#' + w.ch + '> 發出預覽（這只是測試，沒有給身分組；預覽裡的第幾位是用目前人數算的）', '✅ Preview posted in <#' + w.ch + '> (test only, no role was given; the guest number uses the current head count)'));
    return out(Z(lg, '⚠ 發不出去（' + r.status + '）。通常是機器人不在這個伺服器，或沒有該頻道的「發送訊息／嵌入連結」權限。用 `/welcome status` 看邀請連結。', '⚠ Could not post (' + r.status + '). Usually the bot is not in this server or lacks Send Messages / Embed Links in that channel. See `/welcome status` for the invite link.'));
  }
  /* status */
  const w = await getW(); if ((w.ch || w.role) && !gwOn) { GW.err = ''; gwStart(); }
  const c = await dcCheck(gid, w.role); const L = [];
  const gwTxt = { off: Z(lg, '⚪ 尚未啟動（先設定頻道或身分組）', '⚪ Not started (set a channel or role first)'), connecting: Z(lg, '🟡 連線中…（幾秒後再看一次）', '🟡 Connecting… (check again in a few seconds)'), on: Z(lg, '🟢 已連線，正在看新成員', '🟢 Connected and watching for newcomers'), intent: Z(lg, '🔴 還沒開啟成員權限。到 Discord Developer Portal → 你的應用程式 → Bot → Privileged Gateway Intents，打開「Server Members Intent」並儲存，然後再輸入一次 `/welcome status`', '🔴 The members intent is off. Discord Developer Portal → your app → Bot → Privileged Gateway Intents → turn on "Server Members Intent", save, then run `/welcome status` again'), auth: Z(lg, '🔴 DISCORD_BOT_TOKEN 不正確', '🔴 DISCORD_BOT_TOKEN is invalid'), error: Z(lg, '🔴 連線錯誤 ', '🔴 Connection error ') + GW.err }[GW.st] || GW.st;
  L.push(Z(lg, '**連線**　', '**Gateway**　') + gwTxt);
  L.push(Z(lg, '**歡迎頻道**　', '**Welcome channel**　') + (w.ch ? '<#' + w.ch + '>' + (GW.chErr ? '　⚠ ' + GW.chErr : '') : Z(lg, '未設定', 'not set')));
  L.push(Z(lg, '**自動身分組**　', '**Auto role**　') + (w.role ? '<@&' + w.role + '>' + (GW.roleErr ? '　⚠ ' + GW.roleErr : '') : Z(lg, '未設定', 'not set')));
  L.push(Z(lg, '**歡迎文字**　', '**Welcome text**　') + (w.msg ? Z(lg, '自訂', 'custom') : Z(lg, '預設（中英雙語）', 'default (bilingual)')));
  L.push(Z(lg, '**已處理新成員**　', '**Newcomers handled**　') + GW.joins + (GW.last ? ' · ' + Z(lg, '最近 ', 'last ') + '<t:' + Math.floor(GW.last / 1000) + ':R>' : ''));
  const hints = roleHints(lg, c); if (!c.inGuild || w.role) L.push(...hints);
  if (!PERSIST) L.push(Z(lg, '⚠ 沒有接 Upstash：設定重啟後會消失。環境變數可填：`DISCORD_WELCOME_CHANNEL_ID=' + (w.ch || '…') + '`、`DISCORD_AUTOROLE_ID=' + (w.role || '…') + '`', '⚠ No Upstash: settings vanish on restart. You can set the env vars `DISCORD_WELCOME_CHANNEL_ID=' + (w.ch || '…') + '` and `DISCORD_AUTOROLE_ID=' + (w.role || '…') + '`'));
  L.push(Z(lg, '💡 免費版 Render 會睡著；睡著時進來的人不會被處理。想 24 小時都生效，要用 UptimeRobot 每 5 分鐘 ping 一次 /api/ping。', '💡 Render\'s free plan sleeps; people who join while it sleeps are missed. Use UptimeRobot to ping /api/ping every 5 minutes for 24/7 coverage.'));
  return out(L.join('\n'));
}
if (DCA.bot) setTimeout(async () => { try { const w = await getW(); if (w.ch || w.role) gwStart(); } catch (e) { /* ignore */ } }, 4000);

/* ================= Discord support tickets: a button opens a private channel for the player and the admins ================= */
const TK_PLAYER = 1024 | 2048 | 16384 | 32768 | 65536; // view, send, embed links, attach files, read history
const TK_TYPES = { bug: { e: '🐞', zh: '遊戲問題', en: 'Bug', slug: 'bug', col: 0xe0622d, ph: '發生了什麼事？怎麼重現？ / What happened? How can we reproduce it?' }, idea: { e: '💡', zh: '功能建議', en: 'Idea', slug: 'idea', col: 0xf0a43a, ph: '你想要什麼功能或改善？ / What would you like to see?' }, acct: { e: '👤', zh: '帳號問題', en: 'Account', slug: 'account', col: 0x5865f2, ph: '登入、停權、資料不見…請說明 / Login, ban, lost data… tell us more' }, other: { e: '💬', zh: '其他', en: 'Other', slug: 'other', col: 0x7a8a99, ph: '想說什麼都可以 / Anything else' } };
let tkCache; const tkCool = new Map();
async function tkRaw() { if (tkCache === undefined) { try { const r = await kv.get('dc:tkcfg'); tkCache = r ? JSON.parse(typeof r === 'string' ? r : JSON.stringify(r)) : {}; } catch (e) { tkCache = {}; } } return tkCache; }
async function getTk() { const c = await tkRaw(); return { cat: dcId(c.cat) || dcId(process.env.DISCORD_TICKET_CATEGORY_ID), n: Math.max(0, +c.n || 0) }; }
async function setTk(p) { const c = Object.assign({}, await tkRaw(), p); Object.keys(c).forEach((k) => { if (c[k] === '' || c[k] == null) delete c[k]; }); tkCache = c; await kv.set('dc:tkcfg', JSON.stringify(c)); }
const tkParse = (topic) => { const m = /^tk\|(\d{5,25})\|([a-z]+)\|(\d+)\|(open|closed)$/.exec(String(topic || '')); return m && TK_TYPES[m[2]] ? { uid: m[1], type: m[2], n: +m[3], state: m[4] } : null; };
const tkTopic = (p, state) => ['tk', p.uid, p.type, p.n, state].join('|');
const tkNoPerm = (lg) => ({ content: Z(lg, '⛔ 你沒有權限做這件事', '⛔ You are not allowed to do that'), embeds: [], components: [] });
function tkModal(t) {
  const T = TK_TYPES[t];
  return { type: 9, data: { custom_id: 'tk|m|' + t, title: (T.e + ' ' + T.zh + ' / ' + T.en).slice(0, 45), components: [
    { type: 1, components: [{ type: 4, custom_id: 't', label: '標題 Title', style: 1, min_length: 2, max_length: 80, required: true, placeholder: '一句話說明 / One-line summary' }] },
    { type: 1, components: [{ type: 4, custom_id: 'd', label: '詳細說明 Details', style: 2, min_length: 5, max_length: 1000, required: true, placeholder: T.ph.slice(0, 100) }] }] } };
}
/* answers that must be given right away (a modal, or a confirm question); everything else is deferred */
function dcTkQuick(it, cid, lg, uid) {
  const [, act, t] = cid.split('|');
  if (act === 'new') return TK_TYPES[t] ? tkModal(t) : { type: 4, data: { content: '?', flags: 64 } };
  if (act === 'close' || act === 'del') {
    if (act === 'del' && !DCA.admins.includes(uid)) return { type: 4, data: Object.assign(tkNoPerm(lg), { flags: 64 }) };
    return { type: 4, data: { flags: 64, content: act === 'del' ? Z(lg, '要永久刪除這個頻道嗎？對話紀錄會一起消失。', 'Delete this channel for good? The conversation will be lost.') : Z(lg, '要關閉這張票嗎？關閉後客服還是看得到內容。', 'Close this ticket? The team can still read it afterwards.'), components: [{ type: 1, components: [btn(4, act === 'del' ? Z(lg, '🗑 確定刪除', '🗑 Delete') : Z(lg, '🔒 確定關閉', '🔒 Close it'), act === 'del' ? 'tk|delok' : 'tk|closeok'), btn(2, Z(lg, '取消', 'Cancel'), 'tk|no')] }] } };
  }
  return null;
}
async function dcModal(it) {
  const lg = dcLang(it); const cid = String((it.data && it.data.custom_id) || ''); const t = cid.split('|')[2]; const T = TK_TYPES[t]; const gid = String(it.guild_id || '');
  const user = (it.member && it.member.user) || it.user || {}; const uid = String(user.id || ''); if (!T || !gid || !/^\d{5,25}$/.test(uid)) return { content: Z(lg, '⚠ 無法建立這張票', '⚠ Could not open the ticket') };
  const val = {}; ((it.data && it.data.components) || []).forEach((r) => (r.components || []).forEach((c) => { val[c.custom_id] = String(c.value || ''); }));
  const title = clip(val.t, 80).trim(), desc = clip(val.d, 1000).trim(); if (!title || !desc) return { content: Z(lg, '標題和說明都要填喔', 'Please fill in both the title and the details') };
  const nw = Date.now(); if (nw - (tkCool.get(uid) || 0) < 20000) return { content: Z(lg, '請稍等幾秒再開下一張票', 'Please wait a few seconds before opening another ticket') }; tkCool.set(uid, nw);
  const chs = await dcBot('GET', '/guilds/' + gid + '/channels'); if (!chs.ok || !Array.isArray(chs.json)) return { content: Z(lg, '⚠ 機器人現在無法使用，請通知管理員', '⚠ The bot cannot work right now, please tell an admin') };
  let mine = 0, maxN = 0; chs.json.forEach((c) => { const p = tkParse(c.topic); if (p) { maxN = Math.max(maxN, p.n); if (p.uid === uid && p.state === 'open') mine++; } });
  if (mine >= 3) return { content: Z(lg, '你已經有 3 張還沒關閉的票，請先到原本的票處理或關閉一張。', 'You already have 3 open tickets. Please finish or close one first.') };
  const cfg = await getTk(); const n = Math.max(cfg.n, maxN) + 1; await setTk({ n });
  const staff = []; for (const id of DCA.admins) { if (id === uid) continue; const r = await dcBot('GET', '/guilds/' + gid + '/members/' + id); if (r.ok) staff.push(id); }
  const ow = [{ id: gid, type: 0, allow: '0', deny: '1024' }, { id: uid, type: 1, allow: String(TK_PLAYER), deny: '0' }, { id: DCA.app, type: 1, allow: String(TK_PLAYER | 16), deny: '0' }].concat(staff.map((id) => ({ id, type: 1, allow: String(TK_PLAYER), deny: '0' })));
  const p = { uid, type: t, n }; const body = { name: T.slug + '-' + String(n).padStart(4, '0'), type: 0, topic: tkTopic(p, 'open'), permission_overwrites: ow }; if (cfg.cat) body.parent_id = cfg.cat;
  let r = await dcBot('POST', '/guilds/' + gid + '/channels', body, 'Ticket #' + n);
  if (!r.ok && cfg.cat) { delete body.parent_id; r = await dcBot('POST', '/guilds/' + gid + '/channels', body, 'Ticket #' + n); }
  if (!r.ok || !r.json || !r.json.id) { console.log('ticket create failed', r.status, r.text.slice(0, 200)); return { content: Z(lg, '⚠ 建立失敗（' + r.status + '）。請通知管理員檢查機器人的「管理頻道」和「管理身分組」權限。', '⚠ Could not create it (' + r.status + '). Please ask an admin to check the bot\'s "Manage Channels" and "Manage Roles" permissions.') }; }
  const ch = r.json.id; const who = dcSafe(user.global_name || user.username || '');
  await dcBot('POST', '/channels/' + ch + '/messages', { content: ['<@' + uid + '>'].concat(staff.map((id) => '<@' + id + '>')).join(' '), embeds: [{ color: T.col, title: T.e + ' ' + T.zh + ' / ' + T.en + ' · #' + String(n).padStart(4, '0'), description: '**' + title.replace(/[*_~`|>]/g, '').replace(/@(everyone|here)/g, '@\u200b$1') + '**\n' + desc.replace(/@(everyone|here)/g, '@​$1'), fields: [{ name: '玩家 Player', value: '<@' + uid + '>' + (who ? ' (' + who + ')' : ''), inline: true }], footer: { text: '謝謝你！客服會盡快回覆 · Thanks! We will reply soon.' }, timestamp: new Date().toISOString() }], components: [{ type: 1, components: [btn(2, '🔒 關閉票 Close', 'tk|close')] }], allowed_mentions: { users: [uid].concat(staff) } });
  return { content: Z(lg, '✅ 你的票已建立：<#' + ch + '>\n請到那個頻道，客服會盡快回覆你。', '✅ Your ticket is ready: <#' + ch + '>\nHead over there. Our team will reply soon.') };
}
async function dcTkAct(it, lg, act) {
  if (act === 'no') return { content: Z(lg, '已取消', 'Cancelled'), embeds: [], components: [] };
  const user = (it.member && it.member.user) || it.user || {}; const uid = String(user.id || ''); const isAdmin = DCA.admins.includes(uid); const chId = String(it.channel_id || (it.channel && it.channel.id) || '');
  const r = await dcBot('GET', '/channels/' + chId); const ch = r.ok ? r.json : null; const p = ch ? tkParse(ch.topic) : null;
  if (!p) return { content: Z(lg, '這不是一張票', 'This is not a ticket'), embeds: [], components: [] };
  const nameBase = String(ch.name || '').replace(/^closed-/, ''); const ows = ch.permission_overwrites || [];
  if (act === 'closeok') {
    if (!isAdmin && uid !== p.uid) return tkNoPerm(lg); if (p.state === 'closed') return { content: Z(lg, '這張票已經關閉了', 'Already closed'), embeds: [], components: [] };
    const ow = ows.map((o) => (o.id === p.uid ? { id: o.id, type: o.type, allow: '0', deny: String(1024 | 2048) } : { id: o.id, type: o.type, allow: o.allow, deny: o.deny }));
    const u = await dcBot('PATCH', '/channels/' + chId, { name: 'closed-' + nameBase, topic: tkTopic(p, 'closed'), permission_overwrites: ow }, 'Ticket closed'); if (!u.ok) return { content: Z(lg, '⚠ 關閉失敗（' + u.status + '），請檢查機器人權限', '⚠ Could not close it (' + u.status + '), check the bot permissions'), embeds: [], components: [] };
    await dcBot('POST', '/channels/' + chId + '/messages', { embeds: [{ color: 0x7a8a99, title: '🔒 票已關閉 · Ticket closed', description: '<@' + uid + '> 關閉了這張票。客服可以重新開啟或刪除。\n<@' + uid + '> closed this ticket. The team can reopen or delete it.' }], components: [{ type: 1, components: [btn(3, '🔓 重新開啟 Reopen', 'tk|reopen'), btn(4, '🗑 刪除 Delete', 'tk|del')] }], allowed_mentions: { parse: [] } });
    return { content: Z(lg, '🔒 已關閉', '🔒 Closed'), embeds: [], components: [] };
  }
  if (!isAdmin) return tkNoPerm(lg);
  if (act === 'reopen') {
    const ow = ows.map((o) => (o.id === p.uid ? { id: o.id, type: o.type, allow: String(TK_PLAYER), deny: '0' } : { id: o.id, type: o.type, allow: o.allow, deny: o.deny }));
    const u = await dcBot('PATCH', '/channels/' + chId, { name: nameBase, topic: tkTopic(p, 'open'), permission_overwrites: ow }, 'Ticket reopened'); if (!u.ok) return { content: Z(lg, '⚠ 重新開啟失敗（' + u.status + '）', '⚠ Could not reopen it (' + u.status + ')'), embeds: [], components: [] };
    return { content: '<@' + p.uid + '>', embeds: [{ color: 0x2f7d4f, title: '🔓 票已重新開啟 · Ticket reopened', description: '客服重新開啟了這張票，請繼續說明。\nThe team reopened this ticket. Feel free to continue.' }], components: [{ type: 1, components: [btn(2, '🔒 關閉票 Close', 'tk|close')] }], allowed_mentions: { users: [p.uid] } };
  }
  if (act === 'delok') { const d = await dcBot('DELETE', '/channels/' + chId, null, 'Ticket deleted'); return { content: d.ok ? '🗑 OK' : Z(lg, '⚠ 刪除失敗（' + d.status + '）', '⚠ Could not delete it (' + d.status + ')'), embeds: [], components: [] }; }
  return { content: '?', embeds: [], components: [] };
}
/* ================= /share: share a new Instagram / Threads / story link as a nice embed in a Discord channel ================= */
const SH_P = {
  ig: { e: '📸', zh: 'Instagram 新貼文', en: 'New Instagram post', col: 0xe1306c, hosts: ['instagram.com', 'instagr.am'] },
  story: { e: '⭕', zh: 'Instagram 新限時動態', en: 'New Instagram story', col: 0xf9a03c, hosts: ['instagram.com', 'instagr.am'] },
  threads: { e: '🧵', zh: 'Threads 新貼文', en: 'New Threads post', col: 0x101010, hosts: ['threads.net', 'threads.com'] },
  news: { e: '📢', zh: '最新消息', en: 'Announcement', col: 0xd9822b, hosts: [] }
};
let shCache;
async function getSh() { if (shCache === undefined) { try { const r = await kv.get('dc:share'); shCache = r ? JSON.parse(typeof r === 'string' ? r : JSON.stringify(r)) : {}; } catch (e) { shCache = {}; } } return { ch: dcId(shCache.ch) || dcId(process.env.DISCORD_SHARE_CHANNEL_ID) }; }
async function setSh(ch) { shCache = { ch }; await kv.set('dc:share', JSON.stringify(shCache)); }
const shUrl = (x, kind) => { let u; try { u = new URL(String(x || '').trim()); } catch (e) { return ''; } if (u.protocol !== 'https:') return ''; const h = u.hostname.replace(/^www\./, '').toLowerCase(); const P = SH_P[kind]; if (P.hosts.length && !P.hosts.some((d) => h === d || h.endsWith('.' + d))) return ''; if (P.hosts.length) { u.search = ''; u.hash = ''; } return u.href; };
/* read a public post's preview (picture + caption) the way Facebook's link crawler does, so the Discord card can show the post itself */
const ogDec = (x) => String(x || '').replace(/&amp;/g, '&').replace(/&quot;/g, '"').replace(/&#0?39;|&apos;/g, "'").replace(/&lt;/g, '<').replace(/&gt;/g, '>').replace(/&#x([0-9a-f]+);/gi, (m, h) => String.fromCodePoint(parseInt(h, 16))).replace(/&#(\d+);/g, (m, d) => String.fromCodePoint(+d));
async function fetchOG(url, kind) {
  try {
    const P = SH_P[kind]; if (!P || !P.hosts.length) return null;
    const base = process.env.DISCORD_TEST_OG || ''; const u = new URL(url); const target = base ? base + u.pathname : u.href;
    const r = await fetch(target, { redirect: 'follow', signal: AbortSignal.timeout(7000), headers: { 'user-agent': 'facebookexternalhit/1.1 (+http://www.facebook.com/externalhit_uatext.php)', accept: 'text/html,application/xhtml+xml', 'accept-language': 'zh-TW,zh;q=0.9,en;q=0.8' } });
    if (!base) { const fh = new URL(r.url).hostname.replace(/^www\./, '').toLowerCase(); if (!P.hosts.some((d) => fh === d || fh.endsWith('.' + d))) return null; }
    if (!r.ok) return null; const html = (await r.text()).slice(0, 600000); const meta = {};
    const re = /<meta\s+[^>]*?(?:property|name)=["']([^"']+)["'][^>]*?content=["']([^"']*)["'][^>]*>|<meta\s+[^>]*?content=["']([^"']*)["'][^>]*?(?:property|name)=["']([^"']+)["'][^>]*>/gi; let m;
    while ((m = re.exec(html))) { const k = (m[1] || m[4] || '').toLowerCase(); if (k && !meta[k]) meta[k] = ogDec(m[2] != null && m[1] ? m[2] : m[3]); }
    const img = /^https:\/\//i.test(meta['og:image'] || '') ? meta['og:image'] : '';
    if (!img) return null;
    return { image: img, title: clip(meta['og:title'], 120), desc: clip(meta['og:description'], 400) };
  } catch (e) { return null; }
}

async function dcShare(it, lg) {
  const d = it.data || {}; const sub = (d.options && d.options[0]) || {}; const so = sub.options || []; const opt = (n) => { const x = so.find((o) => o.name === n); return x ? x.value : undefined; };
  const out = (t) => ({ content: t, allowed_mentions: { parse: [] } });
  if (sub.name === 'channel') { const id = dcId(opt('channel')); if (!id) return out(Z(lg, '請選一個頻道', 'Please pick a channel')); await setSh(id); return out(Z(lg, '✅ 公告會發到 <#' + id + '>' + (!PERSIST ? '\n⚠ 沒有接 Upstash，重啟後會消失。可以填進 Render 環境變數 `DISCORD_SHARE_CHANNEL_ID`：`' + id + '`' : ''), '✅ Announcements will go to <#' + id + '>' + (!PERSIST ? '\n⚠ No Upstash, so this is lost on restart. You can set the Render variable `DISCORD_SHARE_CHANNEL_ID`: `' + id + '`' : '')));
  }
  const kind = String(opt('type') || 'news'); const P = SH_P[kind] || SH_P.news; const raw = opt('link'); const text = clip(opt('text'), 600).trim(); const ping = opt('ping') === true;
  let url = ''; if (raw) { url = shUrl(raw, kind); if (!url) return out(Z(lg, '⚠ 連結不對。這個類型要用 ' + (P.hosts[0] || 'https') + ' 的 https 連結', '⚠ That link does not fit. This type needs an https link from ' + (P.hosts[0] || 'https'))); }
  else if (P.hosts.length) return out(Z(lg, '⚠ 這個類型要貼上連結', '⚠ This type needs a link'));
  if (!url && !text) return out(Z(lg, '⚠ 連結和文字至少要填一個', '⚠ Fill in a link or some text'));
  const cfg = await getSh(); const ch = cfg.ch || dcId(it.channel_id); if (!ch) return out(Z(lg, '⚠ 找不到要發的頻道，請先用 `/share channel` 設定', '⚠ No channel yet, use `/share channel` first'));
  const safe = (x) => String(x || '').replace(/@(everyone|here)/g, '@\u200b$1');
  const og = url ? await fetchOG(url, kind) : null; let body;
  if (og) { /* a card that shows the post itself: its picture and caption */
    const embed = { color: P.col, author: { name: 'Nasi Lemak – Webgame', icon_url: SITE_URL + '/c/icon-180.png', url: SITE_URL }, title: P.e + ' ' + P.zh + ' · ' + P.en, url, image: { url: og.image }, footer: { text: new URL(url).hostname.replace(/^www\./, '') }, timestamp: new Date().toISOString() };
    const cap = og.desc ? '> ' + safe(og.desc).replace(/\n+/g, '\n> ').slice(0, 350) : '';
    embed.description = [text ? safe(text) : '', cap].filter(Boolean).join('\n\n') || undefined;
    body = { content: ping ? '@everyone' : '', embeds: [embed], allowed_mentions: ping ? { parse: ['everyone'] } : { parse: [] } };
  } else if (url) { /* could not read it: let Discord build its own preview from the plain link */
    body = { content: (ping ? '@everyone ' : '') + P.e + ' **' + P.zh + ' · ' + P.en + '**\n' + (text ? safe(text) + '\n' : '') + url, allowed_mentions: ping ? { parse: ['everyone'] } : { parse: [] } };
  } else {
    const embed = { color: P.col, author: { name: 'Nasi Lemak – Webgame', icon_url: SITE_URL + '/c/icon-180.png', url: SITE_URL }, title: P.e + ' ' + P.zh + ' · ' + P.en, description: safe(text), timestamp: new Date().toISOString() };
    body = { content: ping ? '@everyone' : '', embeds: [embed], allowed_mentions: ping ? { parse: ['everyone'] } : { parse: [] } };
  }
  if (url) body.components = [{ type: 1, components: [{ type: 2, style: 5, label: Z(lg, '前往查看 Open', 'Open'), url }] }];
  const r = await dcBot('POST', '/channels/' + ch + '/messages', body);
  return out(r.ok ? Z(lg, '✅ 已發到 <#' + ch + '>', '✅ Posted in <#' + ch + '>') : Z(lg, '⚠ 發不出去（' + r.status + '）。機器人需要那個頻道的「檢視頻道、發送訊息、嵌入連結」' + (ping ? '和「提及 @everyone」' : '') + '權限。', '⚠ Could not post (' + r.status + '). The bot needs View Channel, Send Messages and Embed Links' + (ping ? ' and Mention Everyone' : '') + ' there.'));
}

async function dcTicketCmd(it, lg) {
  const d = it.data || {}; const sub = (d.options && d.options[0]) || {}; const so = sub.options || []; const opt = (n) => { const x = so.find((o) => o.name === n); return x ? x.value : undefined; };
  const gid = String(it.guild_id || ''); const out = (t) => ({ content: t, allowed_mentions: { parse: [] } });
  if (sub.name === 'category') { const id = dcId(opt('category')); if (!id) return out(Z(lg, '請選一個分類', 'Please pick a category')); await setTk({ cat: id }); return out(Z(lg, '✅ 新的票會建立在分類 <#' + id + '> 底下\n分類代碼：`' + id + '`' + (!PERSIST ? '\n⚠ 沒有接 Upstash，重啟後會消失。可以把它填進 Render 環境變數 `DISCORD_TICKET_CATEGORY_ID`。' : ''), '✅ New tickets will be created under <#' + id + '>\nCategory ID: `' + id + '`' + (!PERSIST ? '\n⚠ No Upstash, so this is lost on restart. You can put it in the Render environment variable `DISCORD_TICKET_CATEGORY_ID`.' : ''))); }
  if (sub.name === 'panel') {
    const row = { type: 1, components: [btn(4, '🐞 遊戲問題 / Bug', 'tk|new|bug'), btn(1, '💡 功能建議 / Idea', 'tk|new|idea'), btn(2, '👤 帳號問題 / Account', 'tk|new|acct'), btn(2, '💬 其他 / Other', 'tk|new|other')] };
    const r = await dcBot('POST', '/channels/' + String(it.channel_id || '') + '/messages', { embeds: [{ color: 0xd9822b, author: { name: 'Nasi Lemak – Webgame', icon_url: SITE_URL + '/c/icon-180.png', url: SITE_URL }, title: '🎫 客服中心 · Support', description: '遇到問題、發現 Bug，或有好點子？\n按下面的按鈕開一張票，你會得到一個只有你和客服看得到的私人頻道。\n\nGot a problem, found a bug or have an idea?\nPress a button below to open a ticket. You will get a private channel that only you and our team can see.' }], components: [row] });
    return out(r.ok ? Z(lg, '✅ 已在這個頻道貼出客服面板', '✅ The support panel is posted in this channel') : Z(lg, '⚠ 貼不出去（' + r.status + '）。機器人需要這個頻道的「檢視頻道、發送訊息、嵌入連結」權限。', '⚠ Could not post it (' + r.status + '). The bot needs View Channel, Send Messages and Embed Links here.'));
  }
  /* status */
  const cfg = await getTk(); const c = await dcCheck(gid, ''); const L = [];
  L.push(Z(lg, '**機器人**　', '**Bot**　') + (c.inGuild ? Z(lg, '✅ 在這個伺服器內', '✅ in this server') : Z(lg, '❌ 不在這個伺服器。邀請連結：\n' + dcInvite(String(DCA.guild || gid)), '❌ not in this server. Invite link:\n' + dcInvite(String(DCA.guild || gid)))));
  if (c.inGuild) { L.push(Z(lg, '**管理頻道權限**　', '**Manage Channels**　') + (c.chan ? '✅' : Z(lg, '❌ 沒有。請到 伺服器設定 → 身分組，替機器人的身分組打開「管理頻道」', '❌ missing. Server Settings → Roles → turn on "Manage Channels" for the bot\'s role'))); L.push(Z(lg, '**管理身分組權限**　', '**Manage Roles**　') + (c.manage ? '✅' : Z(lg, '❌ 沒有（開票時要設定誰看得到頻道，需要這個權限）', '❌ missing (needed to decide who can see a ticket channel)'))); }
  L.push(Z(lg, '**票的分類**　', '**Ticket category**　') + (cfg.cat ? '<#' + cfg.cat + '>' : Z(lg, '未設定（會建立在最上面）。用 `/ticket category` 選一個', 'not set (tickets go to the top). Use `/ticket category`')));
  const chs = c.inGuild ? await dcBot('GET', '/guilds/' + gid + '/channels') : null; if (chs && chs.ok && Array.isArray(chs.json)) { let o = 0, cl = 0; chs.json.forEach((x) => { const p = tkParse(x.topic); if (p) { if (p.state === 'open') o++; else cl++; } }); L.push(Z(lg, '**目前的票**　', '**Tickets now**　') + Z(lg, o + ' 張進行中、' + cl + ' 張已關閉', o + ' open, ' + cl + ' closed')); }
  L.push(Z(lg, '**客服人員**　', '**Staff**　') + DCA.admins.map((x) => '<@' + x + '>').join(' '));
  return out(L.join('\n'));
}

let annCache;
async function getAnn() { if (annCache === undefined) { try { const r = await kv.get('ann'); annCache = r ? JSON.parse(typeof r === 'string' ? r : JSON.stringify(r)) : null; } catch (e) { annCache = null; } } return annCache; }

const FBT = { bug: ['🐞 問題回報', '🐞 Bug report'], idea: ['💡 功能建議', '💡 Suggestion'], other: ['💬 其他', '💬 Other'] };
const fbTime = (t) => new Date(t + 8 * 3600000).toISOString().slice(0, 16).replace('T', ' ') + ' (UTC+8)';
async function fbLoad() { const top = await kv.ztop('fb:idx', 200); const raws = await kv.mget(top.map((x) => 'fb:' + x.m)); const items = []; raws.forEach((r) => { if (r) { try { items.push(JSON.parse(typeof r === 'string' ? r : JSON.stringify(r))); } catch (e) { /* skip */ } } }); return items; }
const btn = (style, label, id, dis) => ({ type: 2, style, label: label.slice(0, 80), custom_id: id, disabled: !!dis });
async function dcFeedback(lg, st, pg, confirm) {
  const all = await fbLoad(); const open = all.filter((x) => !x.done); const list = st === 'all' ? all : open; const PS = 4; const pages = Math.max(1, Math.ceil(list.length / PS)); pg = Math.min(Math.max(1, pg | 0), pages);
  const embeds = [], rows = [];
  list.slice((pg - 1) * PS, pg * PS).forEach((it) => {
    const fields = []; if (it.contact) fields.push({ name: Z(lg, '聯絡方式', 'Contact'), value: clip(it.contact, 60), inline: true }); if (it.ver) fields.push({ name: Z(lg, '版本', 'Version'), value: clip(it.ver, 12), inline: true }); if (it.acct) fields.push({ name: Z(lg, '帳號', 'Account'), value: Z(lg, '已登入', 'Logged in'), inline: true }); if (it.pc) fields.push({ name: Z(lg, '玩家代碼', 'Player code'), value: '`' + it.pc + '`', inline: true });
    const ty = FBT[it.type] || FBT.other;
    embeds.push({ title: (it.done ? '✅ ' : '') + Z(lg, ty[0], ty[1]) + ' · ' + (dcSafe(it.name) || Z(lg, '匿名', 'Anonymous')), description: clip(it.text, 900), color: it.done ? 0x7a8a99 : it.type === 'bug' ? 0xe0622d : it.type === 'idea' ? 0xf0a43a : 0x7a8a99, fields, footer: { text: 'ID ' + it.id + ' · ' + fbTime(it.t) } });
    const base = '|' + it.id + '|' + st + '|' + pg;
    rows.push({ type: 1, components: confirm === it.id ? [btn(4, Z(lg, '⚠ 確定刪除', '⚠ Confirm delete'), 'fb|delok' + base), btn(2, Z(lg, '取消', 'Cancel'), 'fb|x' + base)] : [it.done ? btn(2, Z(lg, '↩ 還原為未處理', '↩ Reopen'), 'fb|undo' + base) : btn(3, Z(lg, '✅ 已處理', '✅ Mark done'), 'fb|done' + base), btn(2, Z(lg, '🗑 刪除', '🗑 Delete'), 'fb|del' + base)] });
  });
  rows.push({ type: 1, components: [btn(2, '◀', 'fb|nav|' + (pg - 1) + '|' + st + '|p', pg <= 1), btn(2, pg + ' / ' + pages, 'fb|nav|' + pg + '|' + st + '|r'), btn(2, '▶', 'fb|nav|' + (pg + 1) + '|' + st + '|n', pg >= pages), btn(1, st === 'all' ? Z(lg, '只看未處理', 'Open only') : Z(lg, '看全部', 'Show all'), 'fb|tg|1|' + (st === 'all' ? 'open' : 'all') + '|t')] });
  const head = Z(lg, '📬 **玩家回報** · ' + (st === 'all' ? '全部' : '未處理') + ' ' + list.length + ' 則（未處理共 ' + open.length + '）', '📬 **Player feedback** · ' + (st === 'all' ? 'All' : 'Open') + ': ' + list.length + ' (' + open.length + ' open in total)');
  return { content: head + (list.length ? '' : '\n' + Z(lg, '🎉 目前沒有回報', '🎉 Nothing here')), embeds, components: rows, allowed_mentions: { parse: [] } };
}
/* ---- /公告 清單: current + past announcements, delete one or all the old ones ---- */
async function annDel(id) { const h = (await getAnnHist()).filter((x) => x.id !== id); annHist = h; await kv.set('annh', JSON.stringify(h)); const cur = await getAnn(); if (cur && cur.id === id) { annCache = null; await kv.del('ann'); } }
async function annDelOld() { const cur = await getAnn(); annHist = cur ? (await getAnnHist()).filter((x) => x.id === cur.id) : []; await kv.set('annh', JSON.stringify(annHist)); }
async function dcAnn(lg, pg, confirm) {
  const cur = await getAnn(); let list = (await getAnnHist()).slice(); if (cur && !list.some((x) => x.id === cur.id)) list.unshift({ id: cur.id, text: cur.text, en: cur.en || '', t: cur.t });
  const PS = 4, pages = Math.max(1, Math.ceil(list.length / PS)); pg = Math.min(Math.max(1, pg | 0), pages);
  const embeds = [], rows = [];
  list.slice((pg - 1) * PS, pg * PS).forEach((a) => {
    const isCur = !!(cur && cur.id === a.id);
    embeds.push({ title: (isCur ? Z(lg, '🟢 目前顯示中', '🟢 Showing now') : Z(lg, '過去公告', 'Past announcement')) + ' · ' + fbTime(a.t || 0), description: clip(a.text, 600) + (a.en ? '\n\n' + clip(a.en, 300) : ''), color: isCur ? 0x2fa36b : 0x7a8a99, footer: { text: 'ID ' + a.id } });
    const base = '|' + a.id + '|' + pg;
    rows.push({ type: 1, components: confirm === a.id ? [btn(4, Z(lg, '⚠ 確定刪除', '⚠ Confirm delete'), 'an|delok' + base), btn(2, Z(lg, '取消', 'Cancel'), 'an|x' + base)] : [btn(4, isCur ? Z(lg, '🗑 刪除（同時撤下目前公告）', '🗑 Delete (also takes it down)') : Z(lg, '🗑 刪除這則', '🗑 Delete this'), 'an|del' + base)] });
  });
  const old = list.filter((x) => !(cur && cur.id === x.id)).length;
  const nav = [btn(2, '◀', 'an|nav|' + (pg - 1) + '|p', pg <= 1), btn(2, pg + ' / ' + pages, 'an|nav|' + pg + '|r'), btn(2, '▶', 'an|nav|' + (pg + 1) + '|n', pg >= pages)];
  if (old) nav.push(confirm === 'all' ? btn(4, Z(lg, '⚠ 確定清空 ' + old + ' 則過去公告', '⚠ Confirm: delete ' + old + ' past'), 'an|allok') : btn(2, Z(lg, '🧹 清空所有過去公告', '🧹 Delete all past ones'), 'an|allq'));
  if (confirm === 'all') nav.push(btn(2, Z(lg, '取消', 'Cancel'), 'an|nav|1|c'));
  rows.push({ type: 1, components: nav });
  return { content: Z(lg, '📢 **遊戲公告** · 目前' + (cur ? '有 1 則顯示中' : '沒有顯示中') + '，過去 ' + old + ' 則（玩家在遊戲裡的 📢 看得到這些）', '📢 **Game announcements** · ' + (cur ? '1 showing now' : 'none showing now') + ', ' + old + ' past (players see these under 📢 in the game)') + (list.length ? '' : '\n' + Z(lg, '目前一則公告都沒有', 'No announcements at all')), embeds, components: rows, allowed_mentions: { parse: [] } };
}
const SPARK = '▁▂▃▄▅▆▇█';
const B2 = (zh, en) => zh + ' ' + en;
const WD_ZH = ['日', '一', '二', '三', '四', '五', '六'], WD_EN = ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'];
const dayLabel = (d) => { const wd = new Date(d + 'T00:00:00Z').getUTCDay(); return d.slice(5).replace('-', '/') + ' (' + WD_ZH[wd] + ' ' + WD_EN[wd] + ')'; };
const hhmm = (t) => new Date(t + 8 * 3600000).toISOString().slice(11, 16);
const pct = (n, tot) => (tot ? Math.round((n / tot) * 100) + '%' : '—');
const topList = (obj, n, tot) => Object.keys(obj).sort((a, c) => obj[c] - obj[a]).slice(0, n).map((k) => '`' + dcSafe(k) + '` ' + obj[k] + (tot ? ' (' + pct(obj[k], tot) + ')' : '')).join('\n');
function dcStatsMsg(emb, rows, note) { return { content: note || '', embeds: [emb], components: rows, allowed_mentions: { parse: [] } }; }
const stRow = () => ({ type: 1, components: [btn(1, '📋 每日名單 Daily visitors', 'st|day|0'), btn(2, '🔄 重新整理 Refresh', 'st|r'), btn(4, '🗑 清空近7日 Clear 7 days', 'st|clr')] });
async function dcStats(note) {
  const now = Date.now(); const ds = []; for (let i = 13; i >= 0; i--) ds.push(twDay(now - i * 86400000));
  const days = await Promise.all(ds.map((d) => dayStat(d))); const today = days[13]; const w = days.slice(7); const sum = (a, k) => a.reduce((n, x) => n + (x[k] || 0), 0);
  const mx = Math.max(1, ...days.map((x) => x.u || 0)); const spark = days.map((x) => SPARK[Math.min(7, Math.round(((x.u || 0) / mx) * 7))]).join('');
  const on = []; for (const [, v] of vis) if (now - v.t < 100000) on.push(v); const inGame = on.filter((v) => v.sc === 'game' || v.sc === 'solo').length;
  const refs = {}, rfs = {}, srs = {}; w.forEach((x) => { Object.keys(x.ref || {}).forEach((k) => { refs[k] = (refs[k] || 0) + x.ref[k]; }); Object.keys(x.rf || {}).forEach((k) => { rfs[k] = (rfs[k] || 0) + x.rf[k]; }); Object.keys(x.sr || {}).forEach((k) => { srs[k] = (srs[k] || 0) + x.sr[k]; }); });
  const wu = sum(w, 'u'); const known = Object.keys(refs).reduce((n, k) => n + refs[k], 0); const direct = Math.max(0, wu - known);
  const srcLines = topList(refs, 8, wu) + (direct ? (Object.keys(refs).length ? '\n' : '') + '`' + B2('直接開啟', 'Direct / unknown') + '` ' + direct + ' (' + pct(direct, wu) + ')' : '') || B2('沒有資料', 'No data');
  const names = on.filter((v) => v.nm).sort((a, c) => c.t - a.t).slice(0, 10).map((v) => dcSafe(v.nm) + (v.lg ? '✔' : '') + (v.pc ? ' `' + v.pc + '`' : '')).join('\n').slice(0, 1000) || '—';
  const sl = (x) => B2('訪客', 'Visitors') + ' **' + (x.u || 0) + '**\n' + B2('新訪客', 'New') + ' ' + (x.nv || 0) + ' · ' + B2('手機', 'Mobile') + ' ' + (x.mb || 0) + ' · ' + B2('登入', 'Logged in') + ' ' + (x.lg || 0);
  const wk = { u: wu, nv: sum(w, 'nv'), mb: sum(w, 'mb'), lg: sum(w, 'lg') };
  const per = days.slice(7).map((x, i) => '`' + ds[7 + i].slice(5).replace('-', '/') + '` ' + SPARK[Math.min(7, Math.round(((x.u || 0) / mx) * 7))] + ' **' + (x.u || 0) + '**  (' + B2('新', 'new') + ' ' + (x.nv || 0) + ', ' + B2('登入', 'login') + ' ' + (x.lg || 0) + ')').join('\n');
  const fields = [
    { name: B2('今日', 'Today') + ' · ' + dayLabel(ds[13]), value: sl(today), inline: true }, { name: B2('近 7 日', 'Last 7 days'), value: sl(wk), inline: true },
    { name: B2('目前在線', 'Online now'), value: '**' + on.length + '** ' + B2('人', 'online') + ' (' + B2('遊戲中', 'in game') + ' ' + inGame + ')\n' + names },
    { name: B2('近 7 日每一天', 'Each of the last 7 days'), value: per || '—' },
    { name: B2('14 天趨勢', '14-day trend'), value: '`' + spark + '`' },
    { name: B2('來源', 'Where they came from') + ' (7d)', value: srcLines.slice(0, 1020) }];
  { const tf = {}; w.forEach((x) => { Object.keys(x.tf || {}).forEach((k) => { tf[k] = (tf[k] || 0) + x.tf[k]; }); }); const steps = Object.keys(tf).filter((k) => k !== 'd').map(Number).sort((a, c) => a - c); if (steps.length) { const first = tf[steps[0]] || 0; let worst = null; for (let i = 1; i < steps.length; i++) { const dr = (tf[steps[i - 1]] || 0) - (tf[steps[i]] || 0); if (!worst || dr > worst.dr) worst = { a: steps[i - 1], b: steps[i], dr }; } const pick = steps.filter((s, i) => i === 0 || i === steps.length - 1 || i % Math.max(1, Math.ceil(steps.length / 6)) === 0).map((s) => B2('第 ' + (s + 1) + ' 步', 'Step ' + (s + 1)) + ' **' + tf[s] + '** (' + pct(tf[s], first) + ')').join('\n'); fields.push({ name: B2('🎓 教學進度', '🎓 Tutorial funnel') + ' (7d)', value: (pick + '\n' + B2('通關', 'Finished') + ' **' + (tf.d || 0) + '** (' + pct(tf.d || 0, first) + ')' + (worst && worst.dr > 0 ? '\n' + B2('最大流失：第 ' + (worst.a + 1) + ' → ' + (worst.b + 1) + ' 步（少 ' + worst.dr + ' 人）', 'Biggest drop: step ' + (worst.a + 1) + ' → ' + (worst.b + 1) + ' (−' + worst.dr + ')') : '')).slice(0, 1020) }); } }
  { const rdays = await Promise.all(ds.slice(7).map((d) => rateGet('rd:' + d))); const rm = await rateGet('rt:' + twDay().slice(0, 7)); const sm = (a) => ({ 1: a.reduce((n, x) => n + (x[1] || 0), 0), 2: a.reduce((n, x) => n + (x[2] || 0), 0), 3: a.reduce((n, x) => n + (x[3] || 0), 0) });
    const rl = (o) => { const t = o[1] + o[2] + o[3]; return t ? '👍 ' + o[3] + '  😐 ' + o[2] + '  👎 ' + o[1] + '  · ' + B2('好評', 'Positive') + ' ' + pct(o[3], t) + ' (' + t + ')' : B2('還沒有評價', 'No ratings yet'); };
    fields.push({ name: '🙂 ' + B2('玩家評價', 'Player ratings'), value: B2('今日', 'Today') + ': ' + rl(rdays[6]) + '\n' + B2('近 7 日', 'Last 7 days') + ': ' + rl(sm(rdays)) + '\n' + B2('本月累計', 'This month') + ': ' + rl(rm) }); }
  { const gf = await gmFields(7).catch(() => null); if (gf) fields.push(gf); }
  const tags = topList(srs, 8, 0), pages = topList(rfs, 6, 0);
  if (tags) fields.push({ name: B2('連結標記', 'Link tags') + ' (?src=)', value: tags.slice(0, 1020), inline: true });
  if (pages) fields.push({ name: B2('來源網頁', 'Referrer pages'), value: pages.slice(0, 1020), inline: true });
  return dcStatsMsg({ title: '📊 Nasi Lemak ' + B2('數據', 'Stats'), color: 0xd9822b, fields, footer: { text: (PERSIST ? B2('資料已永久保存', 'Data stored permanently') : B2('⚠ 未設定 Upstash，重啟後歸零', '⚠ No Upstash: resets on restart')) + ' · UTC+8' }, timestamp: new Date().toISOString() }, [stRow()], note);
}
/* one day's visitor list: who came in, when, from where */
async function dcStatsDay(off) {
  off = Math.min(13, Math.max(0, off | 0)); const now = Date.now(); const d = twDay(now - off * 86400000); const st = await dayStat(d); const lo = await dayLog(d);
  const list = [...lo.m.values()].sort((a, c) => a.f - c.f); const lines = []; let used = 0;
  for (const e of list) {
    const who = e.nm ? dcSafe(e.nm) : B2('訪客', 'Guest') + ' #' + String(e.c).slice(-4);
    const src = e.sr ? '`' + e.sr + '`' : e.ref ? '`' + dcSafe(e.ref) + '`' : B2('直接', 'direct');
    const mins = Math.max(0, Math.round((e.t - e.f) / 60000));
    const ln = '`' + hhmm(e.f) + '` ' + who + (e.lg ? ' ✔' : '') + (e.pc ? ' `' + e.pc + '`' : '') + ' ' + (e.mb ? '📱' : '💻') + (e.nv ? ' 🆕' : '') + ' · ' + src + (e.rf && !e.sr ? ' (' + dcSafe(e.rf).slice(0, 40) + ')' : '') + (mins ? ' · ' + mins + B2('分', 'm') : '');
    if (used + ln.length + 1 > 3600) break; lines.push(ln); used += ln.length + 1;
  }
  const more = list.length - lines.length;
  const head = B2('訪客', 'Visitors') + ' **' + (st.u || 0) + '** · ' + B2('新', 'New') + ' ' + (st.nv || 0) + ' · ' + B2('登入', 'Logged in') + ' ' + (st.lg || 0) + '\n✔ ' + B2('登入帳號', 'logged in') + '　📱/💻 ' + B2('手機/電腦', 'phone/desktop') + '　🆕 ' + B2('第一次來', 'first visit') + '\n\n';
  const body = lines.length ? lines.join('\n') + (more > 0 ? '\n… +' + more + B2(' 位', ' more') : '') : ((st.u || 0) ? B2('這天沒有逐人名單（名單功能啟用前的資料）', 'No per-visitor list for this day (it was recorded before the list existed)') : B2('這天沒有訪客', 'No visitors on this day'));
  return dcStatsMsg({ title: '📋 ' + dayLabel(d) + ' · ' + B2('訪客名單', 'Visitors'), description: head + body, color: 0x5b8def, footer: { text: B2('時間為 UTC+8', 'Times are UTC+8') + ' · ' + (off + 1) + ' / 14' }, timestamp: new Date().toISOString() },
    [{ type: 1, components: [btn(2, '◀ ' + B2('前一天', 'Prev day'), 'st|day|' + (off + 1), off >= 13), btn(2, B2('後一天', 'Next day') + ' ▶', 'st|day|' + (off - 1), off <= 0), btn(1, '📊 ' + B2('回總覽', 'Overview'), 'st|r')] }]);
}
async function dcDailyReset(lg, ok) {
  const td = twDay();
  if (!ok) { const n = await kv.zcard('lb:dd:' + td).catch(() => 0); return { content: '⚠ **' + Z(lg, '確定要重置今天（' + td + '）的每日挑戰嗎？', "Reset today's (" + td + ') daily challenge?') + '**\n' + Z(lg, '目前榜上有 ' + n + ' 位玩家。榜單會清空，所有人今天的每日挑戰紀錄（包含已贏的）也會清掉，大家可以重新挑戰一次。已拿到的經驗值不會收回。無法復原。', 'There are ' + n + ' player(s) on the board. The board is cleared and everybody\'s record for today (wins included) is removed, so everyone can play it again. XP already earned is kept. This cannot be undone.'), embeds: [], components: [{ type: 1, components: [btn(4, '⚠ ' + Z(lg, '確定重置', 'Confirm reset'), 'dr|ok'), btn(2, Z(lg, '取消', 'Cancel'), 'dr|no')] }], allowed_mentions: { parse: [] } }; }
  DR = { d: td, e: Date.now() }; DR_T = Date.now(); await kv.set('dr:cur', JSON.stringify(DR));
  await kv.del('lb:dd:' + td); delete lbCache.dscore; delete lbCache.daily; dcBoardsClear();
  return { content: '✅ ' + Z(lg, '已重置今天（' + td + '）的每日挑戰。玩家下次開遊戲或回報時會自動清掉自己今天的紀錄。', "Reset today's (" + td + ') daily challenge. Each player\'s record for today is cleared the next time they open the game or report.'), embeds: [], components: [], allowed_mentions: { parse: [] } };
}
async function dcStatsClear(ok) {
  if (!ok) return { content: '⚠ **' + B2('確定要清空近 7 日的訪客數據與名單嗎？', 'Clear all visitor data and lists of the last 7 days?') + '**\n' + B2('今日與前 6 天的統計、來源、每日名單、每日評價都會被刪除（本月累計評價會保留），無法復原。', 'Today and the previous 6 days (counts, sources, daily lists, daily ratings) will be deleted; the monthly rating total is kept. This cannot be undone.'), embeds: [], components: [{ type: 1, components: [btn(4, '⚠ ' + B2('確定清空', 'Confirm clear'), 'st|clrok'), btn(2, B2('取消', 'Cancel'), 'st|r')] }], allowed_mentions: { parse: [] } };
  const now = Date.now(); for (let i = 0; i < 7; i++) { const d = twDay(now - i * 86400000); await Promise.all([kv.del('vs:' + d), kv.del('vl:' + d), kv.del('rd:' + d)]); dstat.delete(d); const lo = dlog.get(d); if (lo && lo.tm) clearTimeout(lo.tm); dlog.delete(d); }
  return dcStats('✅ ' + B2('已清空近 7 日的數據。', 'The last 7 days were cleared.'));
}
async function dcStatsAct(act, a) { if (act === 'day') return dcStatsDay(parseInt(a, 10) || 0); if (act === 'clr') return dcStatsClear(false); if (act === 'clrok') return dcStatsClear(true); return dcStats(''); }
async function acctSearch(q) {
  q = String(q || '').trim(); const key = q.toUpperCase().replace(/[\s\-_]/g, '');
  if (q.includes('@')) { const id = await kv.get('em:' + sha(q.toLowerCase())); const a = id ? await loadAcct(String(id)) : null; return a ? [a] : []; }
  if (/^[A-Z0-9]{10}$/.test(key)) { const a = await loadAcct(key); if (a) return [a]; }
  const ids = await kv.ztop('lb:xp', 2000); const out = []; const lq = q.toLowerCase();
  for (let i = 0; i < ids.length && out.length < 4; i += 100) { const chunk = ids.slice(i, i + 100); const raws = await kv.mget(chunk.map((x) => 'a:' + x.m)); for (const r of raws) { if (!r) continue; let a; try { a = JSON.parse(typeof r === 'string' ? r : JSON.stringify(r)); } catch (e) { continue; } if (a && String(a.name || '').toLowerCase().includes(lq)) { out.push(a); if (out.length >= 4) break; } } }
  return out;
}
/* a guest has no account: everything we know comes from the visit beacons (last 14 days) and the reports sent with that code */
const guestKey = (q) => { const k = String(q || '').toUpperCase().replace(/[\s\-_]/g, ''); return /^G[A-Z0-9]{8}$/.test(k) ? k.slice(1).toLowerCase() : ''; };
async function dcGuest(lg, key) {
  const now = Date.now(); const seen = []; for (let i = 0; i < 14; i++) { const d = twDay(now - i * 86400000); const lo = await dayLog(d); for (const e of lo.m.values()) if (String(e.c).startsWith(key)) seen.push({ d, e }); }
  let live = null; for (const [c, v] of vis) if (c.startsWith(key) && now - v.t < 100000) live = v;
  if (!seen.length && !live) return null; const code = 'G-' + key.slice(0, 4).toUpperCase() + '-' + key.slice(4).toUpperCase();
  seen.sort((x, y) => x.e.f - y.e.f); const first = seen[0] && seen[0].e, last = seen.length ? seen[seen.length - 1].e : null;
  const names = [...new Set(seen.map((x) => x.e.nm).filter(Boolean))].map(dcSafe).join(', ') || '—'; const accts = [...new Set(seen.map((x) => x.e.pc).filter((c) => c && !/^G-/.test(c)))];
  const src = [...new Set(seen.map((x) => x.e.sr || x.e.ref || '').filter(Boolean))].join(', ') || Z(lg, '直接', 'direct');
  const fbAll = await fbLoad().catch(() => []); const mine = fbAll.filter((x) => x.pc === code);
  const fbTxt = mine.length ? Z(lg, '共 ', 'Total ') + mine.length + '\n' + mine.slice(0, 3).map((x) => '`' + fbTime(x.t).slice(5, 16) + '` ' + (x.done ? '✅ ' : '') + dcSafe(clip(x.text, 50))).join('\n') : Z(lg, '沒有', 'None');
  return { content: Z(lg, '🔎 找到訪客（沒有帳號）', '🔎 Found a guest (no account)'), allowed_mentions: { parse: [] }, components: [], embeds: [{ title: '🕶 ' + Z(lg, '訪客 ', 'Guest ') + code, color: 0x5b8def, fields: [
    { name: Z(lg, '用過的名字', 'Names used'), value: names, inline: true }, { name: Z(lg, '裝置', 'Device'), value: ((last || first || live || {}).mb ? '📱 ' + Z(lg, '手機', 'phone') : '💻 ' + Z(lg, '電腦', 'desktop')) + ((last || {}).ln ? ' · ' + last.ln : ''), inline: true }, { name: Z(lg, '來源', 'Source'), value: dcSafe(src), inline: true },
    { name: Z(lg, '最早 / 最近看到', 'First / last seen'), value: first ? '`' + fbTime(first.f).slice(5, 16) + '` → `' + fbTime(last.t).slice(5, 16) + '`' : '—', inline: true }, { name: Z(lg, '出現天數', 'Days seen'), value: String(new Set(seen.map((x) => x.d)).size) + ' / 14', inline: true }, { name: Z(lg, '現在', 'Now'), value: live ? '🟢 ' + live.sc : '—', inline: true },
    { name: Z(lg, '曾登入的帳號', 'Accounts used'), value: accts.length ? accts.map((c) => '`' + c + '`').join(', ') + '\n' + Z(lg, '用這個代碼再查一次就能看到帳號', 'Search that code to open the account') : Z(lg, '沒有（一直是訪客）', 'None (guest only)'), inline: false },
    { name: Z(lg, '📨 他的回報', '📨 His reports'), value: fbTxt.slice(0, 1000), inline: false }], footer: { text: Z(lg, '訪客資料只保留 14 天 · 沒有登入就沒有 Gmail', 'Guest data is kept 14 days · no login means no Gmail') } }] };
}
/* v46: /player diagnostics: last games and the state of today's daily challenge */
function dcGh(lg, a) {
  const g = (a.gh || []).slice(-5).reverse(); if (!g.length) return Z(lg, '還沒有紀錄（v46 之後的對局才會記）', 'None yet (only games after v46 are logged)');
  return g.map((x) => '`' + fbTime(x.t).slice(5, 16) + '` ' + (x.w ? '🏆' : '▫️') + ' ' + (x.w ? Z(lg, '勝', 'Win') : Z(lg, '負', 'Loss')) + ' · ' + x.np + Z(lg, '人 · 第', 'p · #') + x.pl + Z(lg, '名', '') + (x.d ? ' · ' + Z(lg, '每日', 'daily') : '') + (x.hu ? '' : ' · ' + Z(lg, '機器人局', 'bots')) + (x.c ? '' : ' · ⚠' + Z(lg, '未計入排行榜', 'not on boards'))).join('\n');
}
function dcDaily(lg, a) {
  const td = twDay(); const d = a.daily && a.daily[td]; const lines = [Z(lg, '今天：', 'Today: ') + (d ? (d.win ? Z(lg, '✅ 已贏', '✅ won') : Z(lg, '已玩', 'played')) : Z(lg, '沒有紀錄', 'no record')) + (a.dd && a.dd.d === td ? Z(lg, ' · 榜上分數 ', ' · board score ') + a.dd.s : '')];
  const rj = (a.rj || []).slice(-3).reverse(); if (rj.length) lines.push(Z(lg, '被伺服器拒絕的每日回報：', 'Rejected daily reports: ') + rj.map((x) => '`' + fbTime(x.t).slice(5, 16) + '` ' + x.got + ' / ' + x.srv).join(', '));
  return lines.join('\n');
}
async function dcPlayer(lg, list, note) {
  if (!list.length) return { content: Z(lg, '找不到符合的玩家。可以用：名字、玩家代碼（XXXXX-XXXXX 或訪客 G-XXXX-XXXX）、Gmail', 'No matching player. You can search by name, player code (XXXXX-XXXXX, or guest G-XXXX-XXXX) or Gmail'), embeds: [], components: [] };
  const fbAll = await fbLoad().catch(() => []);
  const embeds = [], rows = []; list.forEach((a) => {
    const mine = fbAll.filter((x) => x.acct === a.id); const fbTxt = mine.length ? Z(lg, '共 ', 'Total ') + mine.length + '\n' + mine.slice(0, 3).map((x) => '`' + fbTime(x.t).slice(5, 16) + '` ' + (x.done ? '✅ ' : '') + dcSafe(clip(x.text, 50))).join('\n') : Z(lg, '沒有', 'None');
    const gm = a.em ? '`' + String(a.em).replace(/`/g, '') + '`' : a.gs ? Z(lg, '尚未記錄（他下次用 Google 登入時會記下）', 'Not recorded yet (saved the next time he logs in with Google)') : Z(lg, '— 復原碼帳號，沒有 Gmail', '— recovery-code account, no Gmail');
    const st = a.st || {}; embeds.push({ title: (a.ban ? '🚫 ' : '') + dcSafe(a.name), color: a.ban ? 0xc0392b : 0x4caf50, thumbnail: a.av ? { url: SITE_URL + '/c/av/' + a.av + '.webp' } : undefined, fields: [
      { name: Z(lg, '玩家代碼', 'Player code'), value: '`' + acctCode(a.id) + '`', inline: true }, { name: 'Gmail', value: gm, inline: true },
      { name: Z(lg, '帳號 ID', 'Account ID'), value: '`' + a.id + '`', inline: true }, { name: Z(lg, '等級', 'Level'), value: 'Lv.' + lvOfXp(st.xp) + ' · ' + (st.xp || 0) + ' XP', inline: true }, { name: Z(lg, '登入方式', 'Login'), value: a.gs ? 'Google' : Z(lg, '登入碼', 'Code'), inline: true },
      { name: Z(lg, '場次 / 勝場', 'Played / Wins'), value: (st.played || 0) + ' / ' + (st.wins || 0), inline: true }, { name: Z(lg, '最高連勝', 'Best streak'), value: String(st.maxStreak || 0), inline: true }, { name: Z(lg, '註冊', 'Joined'), value: fbTime(a.created || 0).slice(0, 10), inline: true }, { name: Z(lg, '排行榜計分', 'Board score'), value: a.lbs ? Z(lg, '勝 ', 'W ') + a.lbs.w + Z(lg, ' · 連勝 ', ' · streak ') + a.lbs.ms + Z(lg, ' · 每日 ', ' · daily ') + a.lbs.dw : Z(lg, '尚未計算（舊帳號，下次回報時開始）', 'Not yet (old account, starts at its next report)'), inline: false }, { name: Z(lg, '🎮 最近 5 場（新到舊）', '🎮 Last 5 games (newest first)'), value: dcGh(lg, a).slice(0, 1000), inline: false }, { name: Z(lg, '📅 每日挑戰', '📅 Daily challenge'), value: dcDaily(lg, a).slice(0, 1000), inline: false }, { name: Z(lg, '📨 他的回報', '📨 His reports'), value: fbTxt.slice(0, 1000), inline: false }], footer: { text: (a.vip ? Z(lg, '專屬頭像 · ', 'Exclusive avatar · ') : '') + (a.ban ? Z(lg, '已停權（不顯示於排行榜、無法登入）', 'Banned (hidden from leaderboards, cannot log in)') : Z(lg, '正常', 'Active')) } });
    rows.push({ type: 1, components: [btn(2, Z(lg, '📄 原始資料', '📄 Raw data'), 'pl|raw|' + a.id), btn(2, Z(lg, '🔑 新復原碼', '🔑 New recovery code'), 'pl|rc|' + a.id), btn(2, Z(lg, '🧹 重設名字', '🧹 Reset name'), 'pl|rn|' + a.id), a.ban ? btn(3, Z(lg, '✅ 解除停權', '✅ Unban'), 'pl|unban|' + a.id) : btn(4, Z(lg, '🚫 停權', '🚫 Ban'), 'pl|ban|' + a.id)] });
  });
  return { content: note || Z(lg, '🔎 找到 ' + list.length + ' 位玩家', '🔎 Found ' + list.length + ' player(s)'), embeds, components: rows, allowed_mentions: { parse: [] } };
}
function dcBoardsClear() { delete lbCache.week; delete lbCache.wins; delete lbCache.streak; delete lbCache.daily; delete lbCache.today; lbDirty = true; }
async function dcComponent(it, cid) {
  const lg = dcLang(it); const [kind, act, a, b2, c2] = cid.split('|');
  if (kind === 'st') return dcStatsAct(act, a);
  if (kind === 'dr') return act === 'ok' ? dcDailyReset(lg, true) : { content: Z(lg, '已取消', 'Cancelled'), embeds: [], components: [], allowed_mentions: { parse: [] } };
  if (kind === 'tk') return dcTkAct(it, lg, act);
  if (kind === 'bk') return dcBackupAct(lg, act, a);
  if (kind === 'an') {
    const pg = parseInt(c2 || b2, 10) || 1; const id = /^[a-z0-9]{3,20}$/.test(a || '') ? a : '';
    if (act === 'nav') return dcAnn(lg, parseInt(a, 10) || 1);
    if (act === 'del' && id) return dcAnn(lg, pg, id);
    if (act === 'delok' && id) { await annDel(id); return dcAnn(lg, pg); }
    if (act === 'allq') return dcAnn(lg, 1, 'all');
    if (act === 'allok') { await annDelOld(); return dcAnn(lg, 1); }
    return dcAnn(lg, pg);
  }
  if (kind === 'fb') {
    const st = b2 === 'all' ? 'all' : 'open', pg = parseInt(c2, 10) || 1;
    if (act === 'nav') return dcFeedback(lg, st, parseInt(a, 10) || 1);
    if (act === 'tg') return dcFeedback(lg, st, 1);
    const id = /^[a-z0-9]{3,20}$/.test(a || '') ? a : ''; if (!id) return dcFeedback(lg, st, pg);
    if (act === 'del') return dcFeedback(lg, st, pg, id);
    if (act === 'delok') { await kv.del('fb:' + id); await kv.zrem('fb:idx', id); return dcFeedback(lg, st, pg); }
    if (act === 'done' || act === 'undo') { const r = await kv.get('fb:' + id); if (r) { const o = JSON.parse(typeof r === 'string' ? r : JSON.stringify(r)); o.done = act === 'done'; await kv.set('fb:' + id, JSON.stringify(o)); } return dcFeedback(lg, st, pg); }
    return dcFeedback(lg, st, pg);
  }
  if (kind === 'pl') {
    const id = /^[A-Za-z0-9]{10}$/.test(a || '') ? a.toUpperCase() : ''; const o = id ? await loadAcct(id) : null; if (!o) return { content: Z(lg, '找不到這位玩家（可能已刪除）', 'Player not found (maybe deleted)'), embeds: [], components: [] };
    let note = '';
    if (act === 'raw') { const c = JSON.parse(JSON.stringify(o)); delete c.gs; delete c.em; const js = JSON.stringify(c); return Object.assign(await dcPlayer(lg, [o]), { content: Z(lg, '📄 原始資料（已移除 Google 識別，貼給 Claude 就能分析）', '📄 Raw data (Google ids removed; paste to Claude to analyse)') + '\n```json\n' + js.slice(0, 1700).replace(/`/g, "'") + (js.length > 1700 ? '\n…(' + (js.length - 1700) + ' more)' : '') + '\n```' }); }
    if (act === 'rc') return { content: Z(lg, '⚠ 要替「' + dcSafe(o.name) + '」重發復原碼嗎？舊的復原碼會立刻失效；新的只有你看得到，請你私訊給玩家。', '⚠ Issue a new recovery code for "' + dcSafe(o.name) + '"? The old code stops working right away. Only you will see the new one: send it to the player privately.'), embeds: [], components: [{ type: 1, components: [btn(4, Z(lg, '⚠ 確定重發', '⚠ Yes, issue it'), 'pl|rcok|' + o.id), btn(2, Z(lg, '取消', 'Cancel'), 'pl|x|' + o.id)] }], allowed_mentions: { parse: [] } };
    if (act === 'rcok') { const nc = rndStr(16, CODE_ALPHA); if (o.ch) await kv.del('c:' + o.ch); o.ch = sha(nc); await liteSave(o); await kv.set('c:' + o.ch, o.id); note = Z(lg, '🔑 新復原碼（只有你看得到，請私訊給玩家；舊的已失效）：\n`' + nc.replace(/(.{4})/g, '$1-').slice(0, 19) + '`', '🔑 New recovery code (only you can see it, send it privately; the old one no longer works):\n`' + nc.replace(/(.{4})/g, '$1-').slice(0, 19) + '`'); return dcPlayer(lg, [o], note); }
    if (act === 'rn') { o.name = Z(lg, '玩家', 'Player') + o.id.slice(0, 4); await kv.set('a:' + o.id, JSON.stringify(o)); note = Z(lg, '🧹 已把名字重設為「' + o.name + '」', '🧹 Name reset to "' + o.name + '"'); }
    if (act === 'ban') { o.ban = 1; await kv.set('a:' + o.id, JSON.stringify(o)); await Promise.all(['ref', 'wins', 'streak', 'daily', 'xp', 'dw:' + twDay(), 'dd:' + twDay(), 'se:' + (seasonAt().key || '-'), 'wk:' + weekAt().key].map((k) => kv.zrem('lb:' + k, o.id))); delete lbCache.week; delete lbCache.dscore; pres.delete(o.id); note = Z(lg, '🚫 已停權：已從排行榜移除，且無法再登入帳號', '🚫 Banned: removed from leaderboards and can no longer log in'); }
    if (act === 'unban') { o.ban = 0; await saveAcct(o); note = Z(lg, '✅ 已解除停權', '✅ Unbanned'); }
    dcBoardsClear(); return dcPlayer(lg, [o], note);
  }
  return { content: Z(lg, '已過期的按鈕', 'This button has expired'), embeds: [], components: [] };
}
/* ---- v41: players link their account to Discord, then see their stats and get level / season roles ---- */
const DC_ROLES = [
  { k: 'lv10', n: '🌱 Lv.10', c: 0x7bc47f, ok: (a) => lvOfXp(a.st && a.st.xp) >= 10, grp: 'lv' },
  { k: 'lv20', n: '⭐ Lv.20', c: 0xf5b83d, ok: (a) => lvOfXp(a.st && a.st.xp) >= 20, grp: 'lv' },
  { k: 'lv30', n: '👑 Lv.30', c: 0xe0622d, ok: (a) => lvOfXp(a.st && a.st.xp) >= 30, grp: 'lv' },
  { k: 'top10', n: '🥉 賽季前十 Season Top 10', c: 0xb87333, ok: (a) => (a.sa || []).some((x) => ['top10', 'top3', 'champ'].includes(x.tier)), grp: 'se' },
  { k: 'top3', n: '🥈 賽季前三 Season Top 3', c: 0xaab4be, ok: (a) => (a.sa || []).some((x) => ['top3', 'champ'].includes(x.tier)), grp: 'se' },
  { k: 'champ', n: '🏆 賽季冠軍 Season Champion', c: 0xffc83d, ok: (a) => (a.sa || []).some((x) => x.tier === 'champ'), grp: 'se' }];
/* best role of each group only: highest level, highest season tier */
function dcWanted(a) { const w = new Set(); ['lv', 'se'].forEach((g) => { const ok = DC_ROLES.filter((r) => r.grp === g && r.ok(a)); if (ok.length) w.add(ok[ok.length - 1].k); }); return w; }
async function dcSyncRoles(a, gid) {
  gid = String(gid || DCA.guild || ''); if (!DC_BOT || !a || !a.dc || !/^\d{5,25}$/.test(gid)) return { ok: false, why: 'cfg' };
  const gr = await dcBot('GET', '/guilds/' + gid + '/roles'); if (!gr.ok || !Array.isArray(gr.json)) return { ok: false, why: 'roles ' + gr.status };
  const mr = await dcBot('GET', '/guilds/' + gid + '/members/' + a.dc); if (!mr.ok || !mr.json) return { ok: false, why: 'member' };
  const have = new Set(mr.json.roles || []), want = dcWanted(a), ids = {}; let added = [], removed = [];
  for (const r of DC_ROLES) {
    let g = gr.json.find((x) => x.name === r.n);
    if (!g && want.has(r.k)) { const c = await dcBot('POST', '/guilds/' + gid + '/roles', { name: r.n, color: r.c, hoist: false, mentionable: false }, 'Nasi Lemak level / season role'); if (c.ok && c.json) g = c.json; else return { ok: false, why: 'create ' + c.status }; }
    if (!g) continue; ids[r.k] = g.id;
    if (want.has(r.k) && !have.has(g.id)) { const x = await dcBot('PUT', '/guilds/' + gid + '/members/' + a.dc + '/roles/' + g.id, null, 'Nasi Lemak role sync'); if (x.ok) added.push(r.n); else return { ok: false, why: 'assign ' + x.status }; }
    if (!want.has(r.k) && have.has(g.id)) { const x = await dcBot('DELETE', '/guilds/' + gid + '/members/' + a.dc + '/roles/' + g.id, null, 'Nasi Lemak role sync'); if (x.ok) removed.push(r.n); }
  }
  return { ok: true, added, removed };
}
async function dcLink(it, lg, raw) {
  const uid = String((it.member && it.member.user && it.member.user.id) || (it.user && it.user.id) || ''); if (!/^\d{5,25}$/.test(uid)) return { content: '?' };
  if (!allow('dc:' + uid, 'lnk', 10, 3600000)) return { content: Z(lg, '⏳ 試太多次了，請一小時後再試', '⏳ Too many tries, please try again in an hour') };
  const code = raw.toUpperCase().replace(/[^A-Z0-9]/g, '').slice(0, 6); const id = code.length === 6 ? await kv.get('dl:' + code) : null;
  const bad = { content: Z(lg, '❌ 代碼不對或已過期。請到遊戲「個人資料 → Discord」重新取得一組（10 分鐘內有效）', '❌ That code is wrong or has expired. Get a new one in the game under Profile → Discord (valid for 10 minutes)') };
  if (!id) return bad; const a = await loadAcct(String(id)); if (!a || a.ban) return bad;
  const old = await kv.get('dcu:' + uid); if (old && String(old) !== a.id) { const o = await loadAcct(String(old)); if (o && o.dc === uid) { delete o.dc; await liteSave(o); } }
  if (a.dc && a.dc !== uid) await kv.del('dcu:' + a.dc);
  a.dc = uid; a.dcs = Date.now(); await liteSave(a); await kv.set('dcu:' + uid, a.id); await kv.del('dl:' + code);
  const sy = await dcSyncRoles(a, it.guild_id).catch(() => ({ ok: false }));
  return { content: Z(lg, '✅ 已連結到遊戲帳號 **' + dcSafe(a.name) + '**（Lv.' + lvOfXp(a.st && a.st.xp) + '）。用 `/我的戰績` 看你的資料。', '✅ Linked to the game account **' + dcSafe(a.name) + '** (Lv.' + lvOfXp(a.st && a.st.xp) + '). Use `/mystats` to see your stats.') + (sy.ok && sy.added.length ? '\n' + Z(lg, '🎖 已加上身分組：', '🎖 Roles added: ') + sy.added.join('、') : ''), allowed_mentions: { parse: [] } };
}
async function dcMyStats(it, lg) {
  const uid = String((it.member && it.member.user && it.member.user.id) || (it.user && it.user.id) || '');
  const id = await kv.get('dcu:' + uid); const a = id ? await loadAcct(String(id)) : null;
  if (!a || a.dc !== uid || a.ban) return { content: Z(lg, '你還沒有連結遊戲帳號。到遊戲「個人資料 → Discord」取得代碼，再輸入 `/連結 代碼`。', 'Your game account is not linked yet. Get a code in the game under Profile → Discord, then use `/link code`.') };
  const sy = await dcSyncRoles(a, it.guild_id).catch(() => ({ ok: false })); a.dcs = Date.now(); await liteSave(a).catch(() => { });
  const st = a.st || {}, sn = seasonAt(), se = sn.n && a.se && a.se.k === sn.key ? a.se : null; const rate = st.played ? Math.round((st.wins || 0) * 100 / st.played) + '%' : '—';
  const F = [{ name: Z(lg, '等級', 'Level'), value: 'Lv.' + lvOfXp(st.xp) + ' · ' + (st.xp || 0) + ' XP', inline: true }, { name: Z(lg, '場次 / 勝場 / 勝率', 'Played / Wins / Rate'), value: (st.played || 0) + ' / ' + (st.wins || 0) + ' / ' + rate, inline: true },
    { name: Z(lg, '最高連勝', 'Best streak'), value: String(st.maxStreak || 0), inline: true }, { name: Z(lg, '累計椰漿飯', 'Total packs'), value: String(st.packs || 0), inline: true }];
  if (a.lg && a.lg.b) F.push({ name: Z(lg, '最佳連續登入', 'Best login streak'), value: a.lg.b + Z(lg, ' 天', ' days'), inline: true });
  if (se) F.push({ name: Z(lg, '本季積分', 'Season points'), value: String(se.pts || 0), inline: true });
  const roles = sy.ok ? (sy.added.length ? Z(lg, '🎖 新增身分組：', '🎖 Roles added: ') + sy.added.join('、') : '') : '';
  return { content: roles || undefined, embeds: [{ color: 0xf0a43a, title: dcSafe(a.name), thumbnail: a.av ? { url: SITE_URL + '/c/av/' + a.av + '.webp' } : undefined, fields: F, footer: { text: Z(lg, '身分組會隨等級與賽季名次自動更新', 'Roles update with your level and season rank') } }], allowed_mentions: { parse: [] } };
}
async function dcCommand(it) {
  const lg = dcLang(it); const d = it.data || {}; const opt = (n, os) => { const x = (os || d.options || []).find((o) => o.name === n); return x ? x.value : undefined; };
  if (d.name === 'link') return dcLink(it, lg, String(opt('code') || ''));
  if (d.name === 'mystats') return dcMyStats(it, lg);
  if (d.name === 'feedback') return dcFeedback(lg, opt('status') === 'all' ? 'all' : 'open', parseInt(opt('page'), 10) || 1);
  if (d.name === 'stats') return dcStats('');
  if (d.name === 'player') { const q = String(opt('query') || '').trim().slice(0, 60); const gk = guestKey(q); if (gk) { const g = await dcGuest(lg, gk); if (g) return g; } return dcPlayer(lg, await acctSearch(q)); }
  if (d.name === 'leaderboard') { if (!DC_LB_ANY) return { content: Z(lg, '⚠ 還沒設定排行榜的 webhook（DISCORD_LB_WINS_WEBHOOK_URL 等）', '⚠ No leaderboard webhook is set (DISCORD_LB_WINS_WEBHOOK_URL etc.)') }; lbLast = ''; await lbUpdate(true); return { content: Z(lg, '🏆 排行榜已更新', '🏆 Leaderboard refreshed') }; }
  if (d.name === 'backup') return dcBackup(it, lg, (d.options && d.options[0]) || {}, opt);
  if (d.name === 'weekly') {
    if (!DC_RECAP) return { content: Z(lg, '⚠ 還沒設定每週回顧頻道的 webhook（DISCORD_RECAP_WEBHOOK_URL，沒設就用公告頻道）', '⚠ No weekly recap webhook is set (DISCORD_RECAP_WEBHOOK_URL, or the announcements one)') };
    const tw = opt('week', d.options) === 'this'; const ok = await postWeekRecap(true, tw);
    return { content: ok ? Z(lg, '✅ 已發出' + (tw ? '本週至今' : '上週') + '的每週回顧到頻道', '✅ Posted the weekly recap (' + (tw ? 'this week so far' : 'last week') + ') to the channel') : Z(lg, '⚠ ' + (tw ? '本週' : '上週') + '還沒有任何對局紀錄，所以沒有發', '⚠ There are no recorded games for ' + (tw ? 'this week' : 'last week') + ' yet, so nothing was posted') };
  }
  if (d.name === 'dailyreset') return dcDailyReset(lg, false);
  if (d.name === 'dailytop') {
    if (!DC_DTOP) return { content: Z(lg, '⚠ 還沒設定前三名頻道的 webhook（DISCORD_DAILYTOP_WEBHOOK_URL，沒設就用「今日勝場」的 webhook）', '⚠ No daily top-3 webhook is set (DISCORD_DAILYTOP_WEBHOOK_URL, or the today-wins one)') };
    const td = opt('day', d.options) === 'today'; const ok = await postDailyTop(true, td);
    return { content: ok ? Z(lg, '✅ 已發出' + (td ? '今天' : '昨天') + '的每日挑戰前三名到頻道', '✅ Posted ' + (td ? "today's" : "yesterday's") + ' daily challenge top 3 to the channel') : Z(lg, '⚠ ' + (td ? '今天' : '昨天') + '還沒有人有每日挑戰成績，所以沒有發', '⚠ Nobody has a daily challenge score for ' + (td ? 'today' : 'yesterday') + ', so nothing was posted') };
  }
  if (d.name === 'event') return dcEvent(lg, (d.options && d.options[0]) || {}, opt);
  if (d.name === 'welcome') return dcWelcome(it, lg);
  if (d.name === 'ticket') return dcTicketCmd(it, lg);
  if (d.name === 'share') return dcShare(it, lg);
  if (d.name === 'announce') {
    const sub = (d.options && d.options[0]) || {}; const so = sub.options || [];
    const show = (a) => { const x = Z(lg, a.text, a.en || a.text).replace(/\n/g, ' '); return x.length > 600 ? x.slice(0, 600) + '…' : x; };
    if (sub.name === 'post') { const text = clip(opt('text', so), 1500).trim(); const en = clip(opt('text_en', so), 1500).trim(); if (!text) return { content: Z(lg, '公告內容不能是空的', 'The announcement cannot be empty') }; annCache = { id: Date.now().toString(36), text, en, t: Date.now() }; await kv.set('ann', JSON.stringify(annCache)); await annPush(annCache); if (DC_ANN) dcPost(DC_ANN, { embeds: [{ color: 0xd9822b, author: { name: 'Nasi Lemak – Webgame', icon_url: SITE_URL + '/c/icon-180.png', url: SITE_URL }, title: '📢  公告  ·  Announcement', description: text + (en ? '\n\n' + en : ''), timestamp: new Date().toISOString() }] }); return { content: Z(lg, '📢 已發布公告（遊戲內玩家下次連線時會看到' + (DC_ANN ? '，也已發到公告頻道' : '；尚未設定公告頻道 DISCORD_ANN_WEBHOOK_URL') + '）：\n> ', '📢 Announcement published (in-game players see it on their next ping' + (DC_ANN ? ', and it was posted to the announcement channel' : '; announcement channel DISCORD_ANN_WEBHOOK_URL is not set') + '):\n> ') + show(annCache) + (en ? '' : Z(lg, '\n（沒填英文，英文玩家會看到中文）', '\n(No English text given; English players will see the Chinese text)')), allowed_mentions: { parse: [] } }; }
    if (sub.name === 'clear') { annCache = null; await kv.del('ann'); return { content: Z(lg, '📢 已撤下公告', '📢 Announcement removed') }; }
    if (sub.name === 'list') return dcAnn(lg, 1);
    const a = await getAnn(); return { content: a ? Z(lg, '📢 目前公告：\n> ', '📢 Current announcement:\n> ') + show(a) : Z(lg, '目前沒有公告', 'No announcement right now'), allowed_mentions: { parse: [] } };
  }
  return { content: '?' };
}
/* ---- v38: daily backup of every account into a private Discord channel, and /backup restore ---- */
const DC_BK = hookOk(process.env.DISCORD_BACKUP_WEBHOOK_URL);

/* ---- v41: server error alerts -> a private channel (DISCORD_ALERT_WEBHOOK_URL, else the backup channel); at most one message every 10 minutes ---- */
const DC_ALERT = hookOk(process.env.DISCORD_ALERT_WEBHOOK_URL) || DC_BK;
let alertAt = 0;
async function dcAlert(kind, err) {
  if (!DC_ALERT || Date.now() - alertAt < 600000) return; alertAt = Date.now();
  const msg = String((err && (err.stack || err.message)) || err || '').replace(/`/g, "'").slice(0, 900);
  await dcPost(DC_ALERT, { embeds: [{ color: 0xc0392b, title: '🚨  伺服器錯誤  ·  Server error (' + kind + ')', description: '```\n' + msg + '\n```', footer: { text: 'Render 會自動重啟 · Render restarts the service automatically' }, timestamp: new Date().toISOString() }] });
}
process.on('uncaughtException', (e) => { console.log('uncaughtException', e && e.stack); dcAlert('uncaughtException', e).catch(() => { }).then(() => setTimeout(() => process.exit(1), 300)); setTimeout(() => process.exit(1), 4000).unref(); });
process.on('unhandledRejection', (e) => { console.log('unhandledRejection', e && e.stack ? e.stack : e); dcAlert('unhandledRejection', e).catch(() => { }); });
const BK_KEEP_MS = 30 * 86400000, BK_PER_FILE = 1500, BK_HOUR = process.env.NL_BK_HOUR !== undefined ? +process.env.NL_BK_HOUR || 0 : 4; /* a backup after 04:00 Taiwan time each day; files older than 30 days are deleted from the channel */
const bkParse = (v) => { try { return v ? JSON.parse(typeof v === 'string' ? v : JSON.stringify(v)) : null; } catch (e) { return null; } };
async function bkCollect() {
  const lists = await Promise.all(['idx:acct', 'lb:xp', 'lb:wins', 'lb:streak', 'lb:daily'].map((k) => kv.zall(k).catch(() => [])));
  const ids = [...new Set([].concat(...lists))].filter((x) => /^[A-Z0-9]{10}$/.test(x)); const accts = [];
  for (let i = 0; i < ids.length; i += 100) { const r = await kv.mget(ids.slice(i, i + 100).map((x) => 'a:' + x)); r.forEach((v) => { const a = bkParse(v); if (a && a.id) accts.push(a); }); }
  const g = {}; for (const k of ['ann', 'annh']) { const v = await kv.get(k); if (v) g[k] = typeof v === 'string' ? v : JSON.stringify(v); }
  return { accts, g };
}
async function bkRun() {
  if (!DC_BK) return { ok: false, why: 'nohook' };
  const { accts, g } = await bkCollect(); const day = twDay(); const parts = []; for (let i = 0; i < Math.max(1, accts.length); i += BK_PER_FILE) parts.push(accts.slice(i, i + BK_PER_FILE));
  const ids = []; let size = 0;
  for (let i = 0; i < parts.length; i++) {
    const gz = zlib.gzipSync(Buffer.from(JSON.stringify({ v: 1, app: 'nasi-lemak', t: Date.now(), day, part: i + 1, of: parts.length, total: accts.length, accts: parts[i], g: i === 0 ? g : undefined }))); size += gz.length;
    const name = 'nl-backup-' + day + (parts.length > 1 ? '-part' + (i + 1) + 'of' + parts.length : '') + '.json.gz';
    const fd = new FormData(); fd.append('payload_json', JSON.stringify({ content: i === 0 ? '💾 備份 Backup ' + day + ' · ' + accts.length + ' 個帳號 accounts' + (parts.length > 1 ? ' · ' + parts.length + ' 個檔案 files' : '') : '(續 continued ' + (i + 1) + '/' + parts.length + ')', allowed_mentions: { parse: [] } })); fd.append('files[0]', new Blob([gz]), name);
    const r = await fetch(DC_BK + '?wait=true', { method: 'POST', body: fd }).catch(() => null);
    if (!r || !r.ok) { ids.forEach((id) => fetch(DC_BK + '/messages/' + id, { method: 'DELETE' }).catch(() => { })); return { ok: false, why: 'post', n: accts.length }; }
    const j = await r.json().catch(() => null); if (j && j.id) ids.push(String(j.id));
  }
  const keep = [], drop = []; (bkParse(await kv.get('bk:msgs')) || []).concat([{ t: Date.now(), ids }]).forEach((x) => (Date.now() - x.t > BK_KEEP_MS ? drop : keep).push(x));
  for (const x of drop) for (const id of x.ids) await fetch(DC_BK + '/messages/' + id, { method: 'DELETE' }).catch(() => { });
  await kv.set('bk:msgs', JSON.stringify(keep.slice(-40)));
  const st = { t: Date.now(), day, n: accts.length, size }; await kv.set('bk:last', JSON.stringify(st)); return Object.assign({ ok: true }, st);
}
let bkBusy = false;
async function bkTick() {
  if (!DC_BK || bkBusy) return; const nowTw = new Date(Date.now() + 8 * 3600000); if (nowTw.getUTCHours() < BK_HOUR) return;
  const day = twDay(); const last = bkParse(await kv.get('bk:last')); if (last && last.day === day) return;
  if (!(await kv.setnx('bk:try:' + day, '1', 1800))) return; /* one attempt per 30 minutes, even with several server copies */
  bkBusy = true; try { const r = await bkRun(); if (!r.ok && dcErrHook()) dcPost(dcErrHook(), { content: '⚠ 每日備份失敗 Daily backup failed (' + r.why + ')，30 分鐘後會自動再試' }); } catch (e) { console.log('backup error', e && e.message); } finally { bkBusy = false; }
}
if (DC_BK) { setTimeout(bkTick, 20000); setInterval(bkTick, 600000); console.log('Daily backup on'); }

/* --- restore: /backup restore file:<the .json.gz from the backup channel> --- */
const bkPend = new Map();
const bkUrlOk = (u) => /^https:\/\/(cdn\.discordapp\.com|media\.discordapp\.net)\//.test(String(u || ''));
const cleanAcctRec = (a) => !!(a && typeof a === 'object' && /^[A-Z0-9]{10}$/.test(String(a.id || '')) && typeof a.name === 'string' && a.st && typeof a.st === 'object');
async function bkPut(a) {
  await saveAcct(a); const ops = [], wk = weekAt(), sn = seasonAt(), tw = twDay();
  if (a.ch) ops.push(kv.set('c:' + a.ch, a.id)); if (a.gs) ops.push(kv.set('gs:' + a.gs, a.id)); if (a.em) ops.push(kv.set('em:' + sha(a.em), a.id));
  if (a.wk && a.wk.k === wk.key && a.wk.sc > 0) ops.push(kv.zadd('lb:wk:' + wk.key, a.wk.sc, a.id));
  if (a.se && sn.n && a.se.k === sn.key && a.se.pts > 0) ops.push(kv.zadd('lb:se:' + sn.key, a.se.pts, a.id));
  if (a.dw && a.dw.d === tw && a.dw.n > 0) ops.push(kv.zadd('lb:dw:' + tw, a.dw.n, a.id));
  await Promise.all(ops);
  if (a.ban) await Promise.all(['wins', 'streak', 'daily', 'xp', 'dw:' + tw, 'se:' + (sn.key || '-'), 'wk:' + wk.key].map((k) => kv.zrem('lb:' + k, a.id)));
}
async function bkLoadFile(lg, at) {
  if (!at || !bkUrlOk(at.url)) return { err: Z(lg, '找不到檔案，請直接把備份頻道裡的 .json.gz 檔拖進來', 'No file found. Attach the .json.gz file from the backup channel') };
  if ((+at.size || 0) > 24 * 1024 * 1024) return { err: Z(lg, '檔案太大', 'The file is too large') };
  let buf; try { const r = await fetch(at.url); if (!r.ok) throw new Error('http ' + r.status); buf = Buffer.from(await r.arrayBuffer()); } catch (e) { return { err: Z(lg, '下載檔案失敗，請再試一次', 'Could not download the file, please try again') }; }
  let o; try { if (buf[0] === 0x1f && buf[1] === 0x8b) buf = zlib.gunzipSync(buf, { maxOutputLength: 200 * 1024 * 1024 }); o = JSON.parse(buf.toString('utf8')); } catch (e) { return { err: Z(lg, '這不是有效的備份檔', 'This is not a valid backup file') }; }
  if (!o || o.app !== 'nasi-lemak' || o.v !== 1 || !Array.isArray(o.accts)) return { err: Z(lg, '這不是 Nasi Lemak 的備份檔', 'This is not a Nasi Lemak backup file') };
  return { o, accts: o.accts.filter(cleanAcctRec) };
}
async function dcEvent(lg, sub, opt) {
  const left = (u) => { const m = Math.max(0, Math.round((u - Date.now()) / 60000)); return m >= 1440 ? Math.floor(m / 1440) + Z(lg, ' 天 ', ' d ') + Math.floor((m % 1440) / 60) + Z(lg, ' 小時', ' h') : m >= 60 ? Math.floor(m / 60) + Z(lg, ' 小時 ', ' h ') + (m % 60) + Z(lg, ' 分', ' min') : m + Z(lg, ' 分', ' min'); };
  const show = () => { const e = evNow(), c = EV || {}; return [
    e ? Z(lg, '🎉 **目前進行中**：' + dcSafe(e.zh) + ' · 經驗值 ×' + e.mult + ' · 剩 ' + left(e.until), '🎉 **Running now**: ' + dcSafe(e.en) + ' · XP ×' + e.mult + ' · ' + left(e.until) + ' left') : Z(lg, '目前沒有進行中的活動', 'Nothing is running right now'),
    c.wk && c.wk.on ? Z(lg, '📅 週末自動加成：開（×' + c.wk.mult + '，週六日 UTC+8）', '📅 Weekend boost: on (×' + c.wk.mult + ', Sat-Sun UTC+8)') : Z(lg, '📅 週末自動加成：關', '📅 Weekend boost: off'),
    evRefOn() ? Z(lg, '🎁 邀請獎勵活動：開', '🎁 Invite-reward event: on') : Z(lg, '🎁 邀請獎勵活動：關', '🎁 Invite-reward event: off'),
    Z(lg, '玩家最多 30 秒內會看到變化；加成只加在「打完一場的經驗值」上（不含任務獎勵）。', 'Players see changes within about 30 seconds. The boost applies to the XP a finished game gives (not quest rewards).')].join('\n'); };
  if (sub.name === 'start') {
    const mult = Math.min(3, Math.max(1.5, +opt('multiplier', sub.options) || 2)), hrs = Math.min(168, Math.max(1, Math.floor(+opt('hours', sub.options) || 24)));
    const zh = String(opt('name_zh', sub.options) || '').trim().slice(0, 30) || '限時經驗值加成', en = String(opt('name_en', sub.options) || '').trim().slice(0, 40) || 'XP boost';
    if (nameBad(zh) || nameBad(en)) return { content: Z(lg, '⚠ 名稱含不適當內容，請換一個', '⚠ That name is not allowed, please try another') };
    const delay = Math.min(720, Math.max(0, Math.floor(+opt('in_hours', sub.options) || 0))), t0 = Date.now() + delay * 3600000;
    EV = Object.assign(EV || {}, { e: { mult, from: t0, until: t0 + hrs * 3600000, zh, en } }); await evSave();
    return { content: (delay ? Z(lg, '✅ 已排程（' + delay + ' 小時後開始）：' + dcSafe(zh) + ' · 經驗值 ×' + mult + ' · 持續 ' + hrs + ' 小時', '✅ Scheduled (starts in ' + delay + ' h): ' + dcSafe(en) + ' · XP ×' + mult + ' · for ' + hrs + ' hours') : Z(lg, '✅ 已開始：' + dcSafe(zh) + ' · 經驗值 ×' + mult + ' · 持續 ' + hrs + ' 小時', '✅ Started: ' + dcSafe(en) + ' · XP ×' + mult + ' · for ' + hrs + ' hours')) + '\n' + show() };
  }
  if (sub.name === 'referral') { const on = opt('state', sub.options) === 'on'; EV = Object.assign(EV || {}, { ref: on }); await evSave(); return { content: (on ? Z(lg, '✅ 邀請獎勵活動已開啟', '✅ The invite-reward event is on') : Z(lg, '🛑 邀請獎勵活動已關閉（不再發放獎勵，活動頁也不顯示）', '🛑 The invite-reward event is off (no more rewards, hidden from the events page)')) + '\n' + show() }; }
  if (sub.name === 'stop') { EV = Object.assign(EV || {}, { e: null }); await evSave(); return { content: Z(lg, '🛑 已結束目前的活動', '🛑 The event was stopped') + '\n' + show() }; }
  if (sub.name === 'weekend') { const on = opt('state', sub.options) === 'on', mult = +opt('multiplier', sub.options) || (EV && EV.wk && EV.wk.mult) || 1.5; EV = Object.assign(EV || {}, { wk: { on, mult } }); await evSave(); return { content: (on ? Z(lg, '✅ 週末自動加成已開啟', '✅ Weekend boost is on') : Z(lg, '🛑 週末自動加成已關閉', '🛑 Weekend boost is off')) + '\n' + show() }; }
  return { content: show() };
}
async function dcBackup(it, lg, sub, opt) {
  if (sub.name === 'now') { if (!DC_BK) return { content: Z(lg, '⚠ 還沒設定備份頻道的 webhook（DISCORD_BACKUP_WEBHOOK_URL）', '⚠ No backup webhook is set (DISCORD_BACKUP_WEBHOOK_URL)') }; if (bkBusy) return { content: Z(lg, '⏳ 正在備份中，請稍候再看', '⏳ A backup is already running') }; bkBusy = true; let r; try { r = await bkRun(); } finally { bkBusy = false; } return { content: r.ok ? Z(lg, '💾 已備份 ' + r.n + ' 個帳號（' + Math.round(r.size / 1024) + ' KB），檔案在備份頻道', '💾 Backed up ' + r.n + ' accounts (' + Math.round(r.size / 1024) + ' KB) to the backup channel') : Z(lg, '⚠ 備份失敗，請稍後再試', '⚠ Backup failed, please try again') }; }
  if (sub.name === 'status') {
    const last = bkParse(await kv.get('bk:last')); const ids = new Set([].concat(...await Promise.all(['idx:acct', 'lb:xp', 'lb:wins'].map((k) => kv.zall(k).catch(() => [])))));
    return { content: [Z(lg, '💾 **備份狀態**', '💾 **Backup status**'), DC_BK ? Z(lg, '✅ 備份頻道已設定，每天台灣時間 04:00 後自動備份一次，保留 30 天', '✅ Backup channel is set. A backup runs daily after 04:00 Taiwan time and is kept for 30 days') : Z(lg, '⚠ 還沒設定 DISCORD_BACKUP_WEBHOOK_URL', '⚠ DISCORD_BACKUP_WEBHOOK_URL is not set'),
      last ? Z(lg, '上次備份：', 'Last backup: ') + fbTime(last.t) + ' · ' + last.n + Z(lg, ' 個帳號 · ', ' accounts · ') + Math.round(last.size / 1024) + ' KB' : Z(lg, '還沒有備份紀錄', 'No backup yet'), Z(lg, '目前帳號數：約 ', 'Accounts now: about ') + ids.size, Z(lg, '還原：`/備份 還原` 然後把備份檔拖進去', 'Restore: `/backup restore` and attach the backup file')].join('\n') };
  }
  if (sub.name === 'restore') {
    const fid = opt('file', sub.options || []); const at = ((it.data.resolved || {}).attachments || {})[fid]; const f = await bkLoadFile(lg, at); if (f.err) return { content: '⚠ ' + f.err };
    const have = await Promise.all(f.accts.map((a) => kv.get('a:' + a.id))); const missing = have.filter((x) => !x).length; const pid = rndStr(8, 'abcdefghjkmnpqrstuvwxyz23456789'); bkPend.set(pid, { accts: f.accts, g: f.o.g || null, t: Date.now() }); if (bkPend.size > 6) bkPend.delete(bkPend.keys().next().value);
    setTimeout(() => bkPend.delete(pid), 900000);
    return { content: Z(lg, '📦 備份檔：' + (f.o.day || '?') + '，檔內 ' + f.accts.length + ' 個帳號，其中 **' + missing + ' 個**現在不存在，**' + (f.accts.length - missing) + ' 個**還在。\n• 只補回遺失的：不動現有帳號，最安全\n• 全部覆蓋：檔內帳號會被改回備份當時的樣子（之後的進度會消失）\n15 分鐘內有效。', '📦 Backup of ' + (f.o.day || '?') + ': ' + f.accts.length + ' accounts, **' + missing + '** missing now and **' + (f.accts.length - missing) + '** still there.\n• Restore only the missing ones: touches nothing that exists, safest\n• Overwrite all: accounts in the file go back to how they were then (later progress is lost)\nValid for 15 minutes.'),
      components: [{ type: 1, components: [btn(3, Z(lg, '只補回遺失的（' + missing + '）', 'Restore missing (' + missing + ')'), 'bk|merge|' + pid, missing === 0), btn(4, Z(lg, '全部覆蓋', 'Overwrite all'), 'bk|all|' + pid), btn(2, Z(lg, '取消', 'Cancel'), 'bk|no|' + pid)] }] };
  }
  return { content: '?' };
}
async function dcBackupAct(lg, act, pid) {
  const p = bkPend.get(pid); if (act === 'no') { bkPend.delete(pid); return { content: Z(lg, '已取消，沒有改動任何資料', 'Cancelled, nothing was changed'), components: [] }; }
  if (!p) return { content: Z(lg, '這個還原已過期，請重新執行 `/備份 還原`', 'This restore has expired, run `/backup restore` again'), components: [] };
  if (act === 'all') return { content: Z(lg, '⚠ 確定要把 ' + p.accts.length + ' 個帳號全部覆蓋成備份的樣子嗎？這個動作無法復原。', '⚠ Overwrite ' + p.accts.length + ' accounts with the backup version? This cannot be undone.'), components: [{ type: 1, components: [btn(4, Z(lg, '確定覆蓋', 'Yes, overwrite'), 'bk|allok|' + pid), btn(2, Z(lg, '取消', 'Cancel'), 'bk|no|' + pid)] }] };
  if (act !== 'merge' && act !== 'allok') return { content: Z(lg, '已過期的按鈕', 'This button has expired'), components: [] };
  bkPend.delete(pid); let n = 0, skip = 0;
  for (const a of p.accts) { if (act === 'merge' && await kv.get('a:' + a.id)) { skip++; continue; } await bkPut(a); n++; }
  if (p.g) for (const k of ['ann', 'annh']) if (p.g[k] && (act === 'allok' || !(await kv.get(k)))) await kv.set(k, p.g[k]); annCache = undefined; annHist = undefined; dcBoardsClear();
  return { content: Z(lg, '✅ 還原完成：寫回 ' + n + ' 個帳號' + (skip ? '，略過 ' + skip + ' 個（已存在）' : '') + '。排行榜會在 30 秒內更新。玩家需要重新登入一次（登入碼或 Google 都可以）。', '✅ Restore done: ' + n + ' accounts written back' + (skip ? ', ' + skip + ' skipped (already there)' : '') + '. Leaderboards update within 30 seconds. Players need to sign in once more (recovery code or Google).'), components: [] };
}
function handleDiscord(req, res) {
  if (req.method !== 'POST' || !DC_BOT) { res.writeHead(404); res.end(); return; }
  readBody(req, async (raw) => {
    if (!dcVerify(req, raw)) { res.writeHead(401); res.end('invalid request signature'); return; }
    let it; try { it = JSON.parse(raw); } catch (e) { return jsonRes(res, 400, {}); }
    if (it.type === 1) return jsonRes(res, 200, { type: 1 });
    const lg = dcLang(it); const uid = (it.member && it.member.user && it.member.user.id) || (it.user && it.user.id) || '';
    const cid0 = it.type === 3 || it.type === 5 ? String((it.data && it.data.custom_id) || '') : ''; const isTk = cid0.startsWith('tk|'); /* ticket buttons and forms are open to every player; /link and /mystats too (v41); everything else is admin only */
    const isPub = it.type === 2 && !!it.data && (it.data.name === 'link' || it.data.name === 'mystats');
    if (!DCA.admins.includes(uid) && !isTk && !isPub) return jsonRes(res, 200, { type: 4, data: { content: Z(lg, '⛔ 你沒有使用權限', '⛔ You are not allowed to use this'), flags: 64 } });
    if (it.type !== 2 && it.type !== 3 && it.type !== 5) return jsonRes(res, 200, { type: 4, data: { content: Z(lg, '不支援的操作', 'Unsupported action'), flags: 64 } });
    if (it.type === 5 && !isTk) return jsonRes(res, 200, { type: 4, data: { content: Z(lg, '不支援的操作', 'Unsupported action'), flags: 64 } });
    if (isTk && it.type === 3) { const quick = dcTkQuick(it, cid0, lg, uid); if (quick) return jsonRes(res, 200, quick); }
    jsonRes(res, 200, it.type === 2 || it.type === 5 ? { type: 5, data: { flags: 64 } } : { type: 6 });
    let msg; try { msg = it.type === 2 ? await dcCommand(it) : it.type === 5 ? await dcModal(it) : await dcComponent(it, String((it.data && it.data.custom_id) || '')); } catch (e) { console.log('discord cmd error', e && e.message); msg = { content: Z(lg, '⚠ 發生錯誤，請稍後再試', '⚠ Something went wrong, please try again'), embeds: [], components: [] }; }
    if (msg.embeds === undefined) msg.embeds = []; if (msg.components === undefined) msg.components = [];
    await fetch(DCA.api + '/webhooks/' + DCA.app + '/' + it.token + '/messages/@original', { method: 'PATCH', headers: { 'content-type': 'application/json' }, body: JSON.stringify(msg) }).catch(() => { });
  });
}

/* ================= player feedback (+ admin page) ================= */
const ADMIN_KEY = process.env.ADMIN_KEY || '';
const DISCORD = /^https:\/\/(discord|discordapp)\.com\/api\/webhooks\//.test(process.env.DISCORD_WEBHOOK_URL || '') ? process.env.DISCORD_WEBHOOK_URL : '';
const FB_TYPES = { bug: '🐞 問題回報', idea: '💡 功能建議', other: '💬 其他', report: '🚩 玩家檢舉' };
const clip = (x, n) => String(x == null ? '' : x).replace(/[\u0000-\u0008\u000b\u000c\u000e-\u001f]/g, '').slice(0, n);
async function handleFeedback(req, res, ip) {
  if (req.method !== 'POST') return jsonRes(res, 405, { err: 'method' });
  if (!allow(ip, 'fb', 6, 3600000)) return jsonRes(res, 429, { err: 'rate' });
  readJson(req, res, async (b) => {
    const text = clip(b.text, 800).trim(); if (text.length < 5) return jsonRes(res, 200, { err: 'short' });
    const type = FB_TYPES[b.type] ? b.type : 'other'; const aid = await tokId(b.token).catch(() => null);
    const id = Date.now().toString(36) + rndStr(4, CODE_ALPHA).toLowerCase();
    const pcIn = cleanPc(b.pc); const pc = aid ? acctCode(aid) : (/^G-/.test(pcIn) ? pcIn : '');
    const it = { id, t: Date.now(), type, text, contact: clip(b.contact, 60).trim(), name: clip(b.name, 20), ver: clip(b.ver, 12), ua: clip(b.ua, 220), log: clip(b.log, 3000), acct: aid || '', pc, done: false };
    await kv.set('fb:' + id, JSON.stringify(it)); await kv.zadd('fb:idx', it.t, id);
    if (DISCORD) {
      const fields = []; if (it.name) fields.push({ name: '玩家', value: it.name, inline: true }); if (it.contact) fields.push({ name: '聯絡方式', value: it.contact, inline: true }); if (it.ver) fields.push({ name: '版本', value: it.ver, inline: true }); if (aid) fields.push({ name: '帳號', value: '已登入', inline: true }); if (it.pc) fields.push({ name: '玩家代碼', value: '`' + it.pc + '`', inline: true });
      fetch(DISCORD, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ embeds: [{ title: FB_TYPES[type] + ' · Nasi Lemak', description: text.slice(0, 1800), color: type === 'report' ? 0xc0392b : type === 'bug' ? 0xe0622d : type === 'idea' ? 0xf0a43a : 0x7a8a99, fields, timestamp: new Date(it.t).toISOString() }] }) }).catch(() => { });
    }
    return jsonRes(res, 200, { ok: 1 });
  });
}
function adminOk(k) { if (!ADMIN_KEY || typeof k !== 'string') return false; return crypto.timingSafeEqual(Buffer.from(sha(k)), Buffer.from(sha(ADMIN_KEY))); }
async function handleAdmin(req, res, p, ip) {
  if (!ADMIN_KEY) return jsonRes(res, 403, { err: 'disabled' });
  if (req.method !== 'POST') return jsonRes(res, 405, {});
  readJson(req, res, async (b) => {
    if (!adminOk(b.key)) { if (!allow(ip, 'admfail', 10, 600000)) return jsonRes(res, 429, { err: 'rate' }); return jsonRes(res, 200, { err: 'auth' }); }
    if (p === '/api/admin/list') {
      const top = await kv.ztop('fb:idx', 200); const raws = await kv.mget(top.map((x) => 'fb:' + x.m)); const items = [];
      raws.forEach((r) => { if (r) { try { items.push(JSON.parse(typeof r === 'string' ? r : JSON.stringify(r))); } catch (e) { /* skip */ } } });
      return jsonRes(res, 200, { items, persist: PERSIST, accts: ACCT_ON ? undefined : 0 });
    }
    if (p === '/api/admin/stats') {
      const now = Date.now(); const online = []; for (const [, v] of vis) if (now - v.t < 100000) online.push({ pc: v.pc, nm: v.nm, lg: v.lg, mb: v.mb, ref: v.ref, sc: v.sc, age: Math.round((now - v.f) / 1000) });
      online.sort((a, c) => a.age - c.age); const days = [];
      for (let i = 13; i >= 0; i--) { const d = twDay(now - i * 86400000); const st = await dayStat(d); days.push({ d, u: st.u, nv: st.nv, mb: st.mb, lg: st.lg, ref: st.ref }); }
      const mk = twDay().slice(0, 7); let rt = { 1: 0, 2: 0, 3: 0 }; try { const v = await kv.get('rt:' + mk); if (v) rt = Object.assign(rt, JSON.parse(typeof v === 'string' ? v : JSON.stringify(v))); } catch (e) { /* ignore */ }
      let er = []; try { const top = await kv.ztop('er:idx', 30); const raws = await kv.mget(top.map((x) => 'er:' + x.m)); raws.forEach((r) => { if (r) { try { er.push(JSON.parse(typeof r === 'string' ? r : JSON.stringify(r))); } catch (e) { /* skip */ } } }); } catch (e) { er = []; }
      return jsonRes(res, 200, { online: online.slice(0, 200), days, persist: PERSIST, rt, rtm: mk, er });
    }
    const id = /^[a-z0-9]{3,20}$/.test(String(b.id || '')) ? b.id : ''; if (!id) return jsonRes(res, 200, { err: 'bad' });
    if (p === '/api/admin/mark') { const r = await kv.get('fb:' + id); if (!r) return jsonRes(res, 200, { err: 'nf' }); const it = JSON.parse(typeof r === 'string' ? r : JSON.stringify(r)); it.done = !!b.done; await kv.set('fb:' + id, JSON.stringify(it)); return jsonRes(res, 200, { ok: 1 }); }
    if (p === '/api/admin/del') { await kv.del('fb:' + id); await kv.zrem('fb:idx', id); return jsonRes(res, 200, { ok: 1 }); }
    return jsonRes(res, 404, {});
  });
}
const ADMIN_HTML = `<!doctype html><html lang="zh-Hant"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><meta name="robots" content="noindex"><title>Nasi Lemak 後台</title>
<style>:root{--bg:#f6f0e2;--fg:#2b2418;--card:#fffaf0;--line:#d9ceb4;--acc:#d9582b}@media(prefers-color-scheme:dark){:root{--bg:#1c1812;--fg:#f2e9d6;--card:#2a241a;--line:#4a4130;--acc:#f08a5a}}
body{margin:0;background:var(--bg);color:var(--fg);font:15px/1.5 system-ui,-apple-system,"Noto Sans TC",sans-serif;padding:16px max(16px,env(safe-area-inset-left))}
.w{max-width:760px;margin:0 auto}h1{font-size:20px;margin:0 0 12px}.bar{display:flex;gap:8px;flex-wrap:wrap;align-items:center;margin-bottom:12px}
button,input{font:inherit;border-radius:10px;border:1px solid var(--line);padding:8px 12px;background:var(--card);color:var(--fg)}button{cursor:pointer}button.on,button.p{background:var(--acc);color:#fff;border-color:var(--acc)}
.c{background:var(--card);border:1px solid var(--line);border-radius:14px;padding:12px 14px;margin:10px 0}.c.done{opacity:.6}.m{font-size:12px;opacity:.75;display:flex;gap:10px;flex-wrap:wrap;margin-bottom:6px}
.t{white-space:pre-wrap;word-break:break-word}.tag{font-weight:700}pre{white-space:pre-wrap;word-break:break-all;font-size:11px;background:rgba(0,0,0,.08);padding:8px;border-radius:8px;max-height:220px;overflow:auto}
.kp{display:grid;grid-template-columns:repeat(auto-fit,minmax(105px,1fr));gap:8px;margin:8px 0}.k{background:var(--card);border:1px solid var(--line);border-radius:14px;padding:10px;text-align:center}.k b{display:block;font-size:24px}.k span{font-size:12px;opacity:.75}.chart{display:flex;gap:4px;align-items:flex-end;height:110px;margin-top:8px}.col{flex:1;display:flex;flex-direction:column;align-items:center;justify-content:flex-end;gap:2px;min-width:0}.col small{font-size:9px;opacity:.7}.bv{width:100%;background:var(--acc);border-radius:4px 4px 0 0}.rw{display:flex;justify-content:space-between;gap:8px;padding:5px 0;border-top:1px solid var(--line);font-size:13px}.rw span{min-width:0;word-break:break-all}.act{display:flex;gap:8px;margin-top:8px;flex-wrap:wrap}.err{color:#c33}.note{font-size:12px;opacity:.7}</style></head><body><div class="w"><h1>🛠 Nasi Lemak 後台</h1><div id="app"></div></div>
<script>
var KEY=''; try{KEY=sessionStorage.getItem('nlk')||''}catch(e){}
var TAB='fb', ST=null, STT=null, FILTER='open', ITEMS=[], PERSIST=true, TL={bug:'🐞 問題回報',idea:'💡 功能建議',other:'💬 其他'};
var app=document.getElementById('app');
function el(t,c,x){var e=document.createElement(t);if(c)e.className=c;if(x!=null)e.textContent=x;return e}
function post(p,b){b=b||{};b.key=KEY;return fetch(p,{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify(b)}).then(function(r){return r.json()})}
function login(msg){app.innerHTML='';var i=el('input');i.type='password';i.placeholder='管理密碼 (ADMIN_KEY)';i.style.width='70%';var b=el('button','p','進入');var er=el('div','err',msg||'');
 b.onclick=function(){KEY=i.value;load(true)};i.onkeydown=function(e){if(e.key==='Enter')b.onclick()};app.append(i,document.createTextNode(' '),b,er)}
function load(fromLogin){post('/api/admin/list').then(function(r){if(r.err==='auth'){try{sessionStorage.removeItem('nlk')}catch(e){}return login(fromLogin?'密碼不正確':'')}
 if(r.err){return login('伺服器沒有開啟後台（請在 Render 設定 ADMIN_KEY）')}
 try{sessionStorage.setItem('nlk',KEY)}catch(e){}ITEMS=r.items||[];PERSIST=r.persist;draw()}).catch(function(){login('連線失敗')})}
function tabs(){var t=el('div','bar');[['fb','📬 玩家回報'],['stats','📊 監控']].forEach(function(f){var b=el('button',TAB===f[0]?'on':'',f[1]);b.onclick=function(){TAB=f[0];if(STT){clearInterval(STT);STT=null}if(TAB==='stats'){loadStats();STT=setInterval(loadStats,20000)}else draw()};t.append(b)});return t}
function loadStats(){post('/api/admin/stats').then(function(r){if(r.err)return login('');ST=r;if(TAB==='stats')drawStats()}).catch(function(){})}
function bar2(v,max){var d=el('div','bv');d.style.height=(max?Math.max(2,Math.round(v/max*70)):2)+'px';return d}
function drawStats(){app.innerHTML='';app.append(tabs());if(!ST){app.append(el('div','note','載入中…'));return}
  var days=ST.days,today=days[days.length-1],w7=0,w14=0,nv7=0,mb7=0,i,refs={};
  for(i=0;i<days.length;i++){w14+=days[i].u;if(i>=days.length-7){w7+=days[i].u;nv7+=days[i].nv;mb7+=days[i].mb}for(var k in days[i].ref)refs[k]=(refs[k]||0)+days[i].ref[k]}
  var cards=el('div','kp');[['🟢 線上',ST.online.length],['今日訪客',today.u],['7 天訪客',w7],['14 天訪客',w14],['7 天新訪客',nv7],['7 天手機占比',w7?Math.round(mb7/w7*100)+'%':'—']].forEach(function(x){var c=el('div','k');c.append(el('b','',String(x[1])),el('span','',x[0]));cards.append(c)});app.append(cards);
  if(!ST.persist)app.append(el('div','note','⚠ 沒有設定 Upstash：訪客統計只存在記憶體，重新部署會歸零。'));
  var mx=0;days.forEach(function(d){if(d.u>mx)mx=d.u});var ch=el('div','chart');days.forEach(function(d){var col=el('div','col');col.append(el('small','',String(d.u)),bar2(d.u,mx),el('small','',d.d.slice(5)));ch.append(col)});
  var c1=el('div','c');c1.append(el('b','','每日訪客（14 天）'),ch);app.append(c1);
  var c2=el('div','c');c2.append(el('b','','訪客從哪裡來（14 天）'));var ks=Object.keys(refs).sort(function(a,b){return refs[b]-refs[a]});var known=0;ks.forEach(function(k){known+=refs[k];var r=el('div','rw');r.append(el('span','',k),el('b','',String(refs[k])));c2.append(r)});
  var direct=w14-known;if(direct>0){var r0=el('div','rw');r0.append(el('span','','直接開啟／未知（沒有來源）'),el('b','',String(direct)));c2.append(r0)}c2.append(el('div','note','想知道哪個分享連結有效？在連結後面加 ?src=名稱，例如 '+location.origin+'/?src=discord'));app.append(c2);
  var c3=el('div','c');var c4=el('div','c');var rt=ST.rt||{};c4.append(el('b','','🙂 玩家評價（'+(ST.rtm||'')+'）'));[['3','👍 好玩'],['2','😐 普通'],['1','👎 不好玩']].forEach(function(x){var r=el('div','rw');r.append(el('span','',x[1]),el('b','',String(rt[x[0]]||0)));c4.append(r)});app.append(c4);var c5=el('div','c');c5.append(el('b','','🐞 遊戲當機回報（最近 30 種）'));if(!(ST.er||[]).length)c5.append(el('div','note','最近沒有當機回報 🎉'));(ST.er||[]).forEach(function(e){var r=el('div','rw');r.append(el('span','',e.m.slice(0,140)+'　['+(e.v||'')+']'),el('b','',e.c+' 次'));c5.append(r)});app.append(c5);
  var c3=el('div','c');c3.append(el('b','','🟢 目前在線（'+ST.online.length+'）'));if(!ST.online.length)c3.append(el('div','note','現在沒有人在線。'));
  var SC={menu:'選單',lobby:'房間大廳',game:'遊戲中',solo:'單人'};ST.online.forEach(function(o){var r=el('div','rw');var m=Math.floor(o.age/60);r.append(el('span','',(o.lg?'☁ ':'')+(o.nm||'訪客')+(o.pc?' ['+o.pc+']':'')+'　'+(o.mb?'📱':'💻')+'　'+(SC[o.sc]||'')+(o.ref?'　來自 '+o.ref:'')),el('b','',m<1?'剛進來':m+' 分鐘'));c3.append(r)});app.append(c3)}
function draw(){if(TAB==='stats')return drawStats();app.innerHTML='';app.append(tabs());var bar=el('div','bar');var open=ITEMS.filter(function(x){return !x.done}).length;
 [['open','未處理 ('+open+')'],['all','全部 ('+ITEMS.length+')']].forEach(function(f){var b=el('button',FILTER===f[0]?'on':'',f[1]);b.onclick=function(){FILTER=f[0];draw()};bar.append(b)});
 var rf=el('button','','重新整理');rf.onclick=function(){load()};bar.append(rf);app.append(bar);
 if(!PERSIST)app.append(el('div','note','⚠ 伺服器沒有設定 Upstash，回報只存在記憶體，重新部署後會消失（Discord 通知不受影響）。'));
 var list=ITEMS.filter(function(x){return FILTER==='all'||!x.done});if(!list.length)app.append(el('div','note','目前沒有回報。'));
 list.forEach(function(it){var c=el('div','c'+(it.done?' done':''));var m=el('div','m');m.append(el('span','tag',TL[it.type]||it.type),el('span','',new Date(it.t).toLocaleString()));
  if(it.name)m.append(el('span','','玩家：'+it.name));if(it.contact)m.append(el('span','','聯絡：'+it.contact));if(it.ver)m.append(el('span','',it.ver));if(it.acct)m.append(el('span','','已登入'));if(it.pc)m.append(el('span','','代碼：'+it.pc));
  c.append(m,el('div','t',it.text));
  if(it.ua||it.log){var d=document.createElement('details');d.append(el('summary','note','裝置與錯誤紀錄'));d.append(el('pre','',(it.ua||'')+'\\n'+(it.log||'')));c.append(d)}
  var a=el('div','act');var mk=el('button','',it.done?'標回未處理':'標記已處理');mk.onclick=function(){post('/api/admin/mark',{id:it.id,done:!it.done}).then(function(){it.done=!it.done;draw()})};
  var dl=el('button','','刪除');var arm=false;dl.onclick=function(){if(!arm){arm=true;dl.textContent='再按一次確認刪除';return}post('/api/admin/del',{id:it.id}).then(function(){ITEMS=ITEMS.filter(function(x){return x.id!==it.id});draw()})};
  a.append(mk,dl);c.append(a);app.append(c)})}
if(KEY)load();else login('');
</script></body></html>`;


/* ---- anonymous visit stats + who is online (no IP stored) ---- */
const vis = new Map(), dstat = new Map(); const todayS = () => twDay(); /* stats days follow UTC+8 like everything else */
async function dayStat(d) {
  if (dstat.has(d)) return dstat.get(d); let o = { u: 0, nv: 0, mb: 0, lg: 0, ref: {} };
  try { const r = await kv.get('vs:' + d); if (r) o = Object.assign(o, JSON.parse(typeof r === 'string' ? r : JSON.stringify(r))); } catch (e) { /* ignore */ }
  if (dstat.size > 30) dstat.delete(dstat.keys().next().value); dstat.set(d, o); return o;
}
const cleanRf = (x) => { x = String(x || '').toLowerCase().replace(/^https?:\/\//, '').split(/[?#]/)[0].replace(/^www\./, '').replace(/\/+$/, '').slice(0, 60); return /^[a-z0-9._\-\/%~+:]{1,60}$/.test(x) ? x : ''; };
const cleanSr = (x) => { x = String(x || '').toLowerCase().trim(); return /^[a-z0-9_\-]{1,20}$/.test(x) ? x : ''; };
const dlog = new Map(); /* day -> { m: Map(cid -> visit), dirty, tm } : who came in on each day (anonymous id, name if they gave one, device, source) */
async function dayLog(d) {
  let o = dlog.get(d); if (o) return o; const m = new Map();
  try { const r = await kv.get('vl:' + d); if (r) { const a = JSON.parse(typeof r === 'string' ? r : JSON.stringify(r)); if (Array.isArray(a)) a.forEach((e) => { if (e && e.c) m.set(e.c, e); }); } } catch (e) { /* ignore */ }
  o = dlog.get(d) || { m, dirty: false, tm: null }; if (dlog.size > 20) dlog.delete(dlog.keys().next().value); dlog.set(d, o); return o;
}
function dayLogSave(d, o) { o.dirty = true; if (o.tm) return; o.tm = setTimeout(() => { o.tm = null; if (!o.dirty) return; o.dirty = false; kv.set('vl:' + d, JSON.stringify([...o.m.values()].slice(-600)), 5184000).catch(() => { }); }, 8000); }
const cleanRef = (x) => { x = String(x || '').toLowerCase().replace(/^https?:\/\//, '').split(/[\/?#]/)[0].replace(/^www\./, ''); return /^[a-z0-9._\-]{1,40}$/.test(x) ? x : ''; };
/* ---- live counters on Discord: locked voice channels renamed by the bot (Discord allows 2 renames per 10 min per channel, so every 5 min) ---- */
const DCC = [
  { id: process.env.DISCORD_COUNT_ONLINE_CH || '', fmt: process.env.DISCORD_COUNT_ONLINE_NAME || '🟢 線上人數: {n}', last: '', wait: 0, get: async () => { const now = Date.now(); let n = 0; for (const [, v] of vis) if (now - v.t < 100000) n++; return n; } },
  { id: process.env.DISCORD_COUNT_TODAY_CH || '', fmt: process.env.DISCORD_COUNT_TODAY_NAME || '👥 今日訪客: {n}', last: '', wait: 0, get: async () => (await dayStat(todayS())).u || 0 }
].filter((c) => /^\d{5,25}$/.test(c.id));
async function dcCountTick() {
  if (!DCA.bot) return;
  for (const c of DCC) {
    try {
      if (Date.now() < c.wait) continue;
      const name = c.fmt.replace('{n}', String(await c.get())).slice(0, 100);
      if (name === c.last) continue;
      const r = await fetch(DCA.api + '/channels/' + c.id, { method: 'PATCH', headers: { authorization: 'Bot ' + DCA.bot, 'content-type': 'application/json' }, body: JSON.stringify({ name }) });
      if (r.ok) { c.last = name; }
      else if (r.status === 429) { const j = await r.json().catch(() => ({})); c.wait = Date.now() + Math.min(900, Math.max(60, +j.retry_after || 300)) * 1000; }
      else { console.log('Discord counter channel', c.id, 'failed', r.status, (await r.text().catch(() => '')).slice(0, 160)); c.wait = Date.now() + 600000; }
    } catch (e) { /* network: try again next round */ }
  }
}
if (DCC.length && DCA.bot) { setTimeout(dcCountTick, 25000); setInterval(dcCountTick, 300000); console.log('Discord live counters on (' + DCC.length + ' channel' + (DCC.length > 1 ? 's' : '') + ')'); }
/* v40: tutorial funnel: how many different visitors reached each tutorial step each day (no personal data) */
const tutSeen = new Set();
function handleTut(req, res, ip) {
  if (!allow(ip, 'tut', 60, 60000)) return jsonRes(res, 429, {});
  readJson(req, res, async (b) => {
    const cid = /^[a-z0-9]{8,24}$/.test(String(b.cid || '')) ? b.cid : ''; if (!cid) return jsonRes(res, 200, {});
    const done = !!b.done, s = num(b.s, 80), d = todayS(), k = done ? 'd' : String(s), mk = d + ':' + cid + ':' + k; if (tutSeen.has(mk)) return jsonRes(res, 200, {});
    if (tutSeen.size > 60000) tutSeen.clear(); tutSeen.add(mk);
    const st = await dayStat(d); st.tf = st.tf || {}; if (st.tf[k] || Object.keys(st.tf).length < 90) st.tf[k] = (st.tf[k] || 0) + 1;
    kv.set('vs:' + d, JSON.stringify(st), 5184000).catch(() => { }); return jsonRes(res, 200, { ok: 1 });
  });
}
function handleHit(req, res, ip) {
  if (!allow(ip, 'hit', 40, 60000)) return jsonRes(res, 429, {});
  readJson(req, res, async (b) => {
    const cid = /^[a-z0-9]{8,24}$/.test(String(b.cid || '')) ? b.cid : ''; if (!cid) return jsonRes(res, 200, {});
    const now = Date.now(); let v = vis.get(cid); const ref = cleanRef(b.ref);
    if (!v) { v = { f: now, ref, mb: !!b.mb }; }
    v.pc = (b.lg && cleanPc(b.pc) && !/^G-/.test(cleanPc(b.pc))) ? cleanPc(b.pc) : guestCode(cid); v.t = now; v.nm = String(b.nm || '').replace(/[<>\u0000-\u001f]/g, '').trim().slice(0, 14); v.lg = !!b.lg; v.sc = ['menu', 'lobby', 'game', 'solo'].includes(b.sc) ? b.sc : 'menu'; vis.set(cid, v);
    if (vis.size > 20000) { const cut = now - 600000; for (const [k, x] of vis) if (x.t < cut) vis.delete(k); }
    { const d = todayS(); const lo = await dayLog(d); let e = lo.m.get(cid); const rf = cleanRf(b.rf), sr = cleanSr(b.sr);
      if (!e && lo.m.size < 600) { e = { c: cid, f: now, t: now, nm: v.nm || '', lg: b.lg ? 1 : 0, mb: v.mb ? 1 : 0, nv: b.nv ? 1 : 0, ref, rf, sr, pc: v.pc, ln: clip(b.ln, 8).replace(/[^A-Za-z\-]/g, '') }; lo.m.set(cid, e); dayLogSave(d, lo); }
      else if (e) { const nm = v.nm || ''; if (e.t < now - 60000 || (nm && nm !== e.nm) || (!!b.lg !== !!e.lg) || e.pc !== v.pc) { e.pc = v.pc; e.t = now; if (nm) e.nm = nm; e.lg = b.lg ? 1 : 0; dayLogSave(d, lo); } else e.t = now; } }
    if (b.nd) {
      const d = todayS(); const st = await dayStat(d); st.u++; if (b.nv) st.nv++; if (v.mb) st.mb++; if (b.lg) st.lg++;
      if (ref && (st.ref[ref] || Object.keys(st.ref).length < 40)) st.ref[ref] = (st.ref[ref] || 0) + 1;
      { const rf = cleanRf(b.rf), sr = cleanSr(b.sr); st.rf = st.rf || {}; st.sr = st.sr || {}; if (rf && (st.rf[rf] || Object.keys(st.rf).length < 60)) st.rf[rf] = (st.rf[rf] || 0) + 1; if (sr && (st.sr[sr] || Object.keys(st.sr).length < 40)) st.sr[sr] = (st.sr[sr] || 0) + 1; }
      kv.set('vs:' + d, JSON.stringify(st), 5184000).catch(() => { });
    }
    jsonRes(res, 200, { ok: 1, ann: await getAnn() });
  });
}
let lobbyCache = { t: 0, v: [] };
function lobbyList() {
  if (Date.now() - lobbyCache.t < 2000) return lobbyCache.v;
  const now = Date.now(), out = [], byRoom = new Map();
  for (const [k, d] of docs) {
    const m = /^rooms\/([A-Za-z0-9]+)\/players\/([A-Za-z0-9_\-]+)$/.exec(k); if (!m) continue;
    let o; try { o = JSON.parse(d.v); } catch (e) { continue; }
    let r = byRoom.get(m[1]); if (!r) { r = { humans: 0, bots: 0, names: {} }; byRoom.set(m[1], r); }
    if (o.bot) r.bots++; else if (now - (o.seen || 0) < 45000) { r.humans++; r.names[m[2]] = nameBad(o.name) ? 'Player' : String(o.name || '').slice(0, 14); }
  }
  for (const [code, r] of byRoom) {
    const d = docs.get('rooms/' + code); if (!d || !r.humans) continue; let o; try { o = JSON.parse(d.v); } catch (e) { continue; }
    if ((o.pub !== true && !o.pw) || code === 'SOLO') continue;
    out.push({ code, name: nameBad(o.name) ? '' : String(o.name || '').replace(/[<>\u0000-\u001f]/g, '').slice(0, 20), host: r.names[o.host] || '', n: r.humans, bots: r.bots, phase: o.phase === 'playing' ? 'playing' : 'lobby', lock: !!o.pw, t: o.created || 0 });
  }
  out.sort((a, b) => (a.phase === b.phase ? b.t - a.t : a.phase === 'lobby' ? -1 : 1));
  lobbyCache = { t: now, v: out.slice(0, 60) }; return lobbyCache.v;
}

http.createServer((req, res) => {
  const u = new URL(req.url, 'http://x'); const p = u.pathname;
  if (p === '/api/acct/gcb' && req.method === 'POST') { handleGcb(req, res, ipOf(req)); return; }
  if (p.startsWith('/api/acct/')) { handleAcct(req, res, p, ipOf(req)); return; }
  if (p === '/api/discord') { handleDiscord(req, res); return; }
  if (p === '/api/join') { handleJoin(req, res, ipOf(req)).catch(() => jsonRes(res, 500, {})); return; }
  if (p === '/api/feedback') { handleFeedback(req, res, ipOf(req)).catch(() => jsonRes(res, 500, {})); return; }
  if (p === '/admin') { res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-store', 'x-robots-tag': 'noindex' }); res.end(ADMIN_HTML); return; }
  if (p.startsWith('/api/admin/')) { handleAdmin(req, res, p, ipOf(req)).catch(() => jsonRes(res, 500, {})); return; }
  if (p === '/api/leaderboard') { if (!allow(ipOf(req), 'lb', 60, 60000)) { jsonRes(res, 429, {}); return; } handleLeaderboard(res, u).catch(() => jsonRes(res, 500, {})); return; }
  if (p === '/api/lobby') { if (!allow(ipOf(req), 'lobby', 60, 60000)) { jsonRes(res, 429, {}); return; } jsonRes(res, 200, { rooms: lobbyList() }); return; }
  if (p === '/api/hit' && req.method === 'POST') { handleHit(req, res, ipOf(req)); return; }
  if (p === '/api/tut' && req.method === 'POST') { handleTut(req, res, ipOf(req)); return; }
  if (p === '/api/err') { handleErr(req, res, ipOf(req)); return; }
  if (p === '/api/lf') { handleLoginFail(req, res, ipOf(req)); return; }
  if (p === '/api/rate') { handleRate(req, res, ipOf(req)); return; }
  if (p === '/api/ann') { if (!allow(ipOf(req), 'ann', 60, 60000)) { jsonRes(res, 429, {}); return; } Promise.all([getAnn(), getAnnHist()]).then(([cur, hist]) => jsonRes(res, 200, { cur, hist })).catch(() => jsonRes(res, 500, {})); return; }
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
      if (b.data && typeof b.data === 'object' && typeof b.data.name === 'string' && badIn(b.data.name) && (/^rooms\/[A-Za-z0-9]+\/players\/[A-Za-z0-9_\-]+$/.test(b.path) || /^rooms\/[A-Za-z0-9]+$/.test(b.path))) b.data = Object.assign({}, b.data, { name: /\/players\//.test(b.path) ? 'Player' : '' });
      if (b.op === 'set') docs.set(b.path, { v: JSON.stringify(b.data === undefined ? {} : b.data), t: Date.now() });
      else if (b.op === 'update') { const cur = docs.get(b.path); const m = Object.assign(cur ? JSON.parse(cur.v) : {}, b.data || {}); docs.set(b.path, { v: JSON.stringify(m), t: Date.now() }); }
      else if (b.op === 'delete') docs.delete(b.path);
      else { res.writeHead(400); res.end(); return; }
      if (b.op === 'set' && turnWatch.size) { const mt = /^rooms\/([A-Za-z0-9]+)\/game\/state$/.exec(b.path); if (mt) { try { turnHook(mt[1].toUpperCase(), b.data); } catch (e) { /* ignore */ } } }
      notify(b.path); res.writeHead(200, { 'content-type': 'application/json' }); res.end('{}');
    });
    return;
  }
  if (/^\/p\/[A-Za-z0-9]{6,24}$/.test(p)) { handleProfilePage(req, res, p.slice(3), ipOf(req)).catch(() => { try { res.writeHead(500); res.end(); } catch (e) { /* ignore */ } }); return; }
  serveStatic(req, res, p);
}).listen(PORT, () => console.log('Nasi Lemak server on :' + PORT));

// forget rooms nobody touched for 12 hours
setInterval(() => { const nw = Date.now(); for (const [k, h] of hits) if (nw - h.t > 600000) hits.delete(k); }, 5 * 60 * 1000);
setInterval(() => { const cut = Date.now() - 12 * 3600 * 1000; for (const [k, d] of docs) if (d.t < cut) docs.delete(k); }, 30 * 60 * 1000);
