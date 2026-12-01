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

http.createServer((req, res) => {
  const u = new URL(req.url, 'http://x'); const p = u.pathname;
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
