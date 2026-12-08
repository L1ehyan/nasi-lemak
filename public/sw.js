/* Nasi Lemak – Webgame service worker (v54): the game opens fast and still opens offline (solo vs bots works without a connection). Pages are network-first, pictures are cache-first, the API is never cached. */
const V = 'nl-v54';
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

/* v49: push alerts. The page does its own tab alerts, so when a window of the game is on screen we stay quiet (except for the test message). */
self.addEventListener('push', (e) => {
  let d = {}; try { d = e.data ? e.data.json() : {}; } catch (x) { try { d = { b: e.data.text() }; } catch (y) { d = {}; } }
  e.waitUntil((async () => {
    const cl = await self.clients.matchAll({ type: 'window', includeUncontrolled: true });
    if (d.k !== 'test' && cl.some((c) => c.visibilityState === 'visible')) return;
    await self.registration.showNotification(String(d.t || 'Nasi Lemak').slice(0, 60), { body: String(d.b || '').slice(0, 160), icon: 'c/icon-180.png', badge: 'c/icon-180.png', tag: String(d.g || 'nl'), renotify: true, data: { u: String(d.u || '/'), k: String(d.k || '') } });
  })());
});
self.addEventListener('notificationclick', (e) => {
  e.notification.close(); const dt = e.notification.data || {}; let u; try { u = new URL(dt.u || '/', self.registration.scope); if (u.origin !== location.origin) u = new URL('/', location.origin); } catch (x) { u = new URL('/', location.origin); }
  e.waitUntil((async () => {
    const cl = await self.clients.matchAll({ type: 'window', includeUncontrolled: true }); const w = cl.find((c) => { try { return new URL(c.url).origin === location.origin; } catch (x) { return false; } });
    if (w) { try { w.postMessage({ nlPush: 1, k: dt.k || '', room: (u.searchParams.get('room') || '').toUpperCase() }); } catch (x) { /* ignore */ } try { await w.focus(); } catch (x) { /* ignore */ } return; }
    await self.clients.openWindow(u.href);
  })());
});
