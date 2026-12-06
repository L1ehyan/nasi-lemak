/* Nasi Lemak – Webgame service worker (v38b): the game opens fast and still opens offline (solo vs bots works without a connection). Pages are network-first, pictures are cache-first, the API is never cached. */
const V = 'nl-v38b';
self.addEventListener('install', (e) => { self.skipWaiting(); e.waitUntil(caches.open(V).then((c) => c.addAll(['c/logo.webp', 'c/icon-180.png']).catch(() => { }))); });
self.addEventListener('activate', (e) => { e.waitUntil(caches.keys().then((ks) => Promise.all(ks.filter((k) => k.startsWith('nl-') && k !== V).map((k) => caches.delete(k)))).then(() => self.clients.claim())); });
const IMG = /\.(webp|png|jpg|jpeg|svg|ico)$/i;
self.addEventListener('fetch', (e) => {
  const r = e.request; if (r.method !== 'GET') return; const u = new URL(r.url); if (u.origin !== location.origin) return;
  if (/^\/(api|admin|discord)\b/.test(u.pathname) || r.headers.has('range')) return;
  if (r.mode === 'navigate') {
    e.respondWith((async () => {
      const key = /(privacy|terms)\.html$/.test(u.pathname) ? u.pathname : '/'; const cache = await caches.open(V);
      const net = fetch(r).then((resp) => { if (resp && resp.ok) cache.put(key, resp.clone()); return resp; });
      try { return await Promise.race([net, new Promise((_, no) => setTimeout(() => no(new Error('slow')), 4000))]); }
      catch (err) { const hit = await cache.match(key); if (hit) { net.catch(() => { }); return hit; } return net; }
    })());
    return;
  }
  if (IMG.test(u.pathname)) {
    e.respondWith(caches.open(V).then(async (cache) => {
      const hit = await cache.match(r); const net = fetch(r).then((resp) => { if (resp && resp.ok) cache.put(r, resp.clone()); return resp; }).catch(() => hit);
      return hit || net;
    }));
  }
});
