// hrn remote service worker: caches the app shell so the home-screen app opens offline;
// API calls always go to the network so state is never stale. Paths are relative to the
// worker's own scope, so the same file serves `/` on the daemon and `/h/<hid>/` on a relay.
const SHELL = 'hrn-shell-@PWA_BUILD@';
const SCOPE = new URL('./', self.location).pathname;
const ASSETS = ['', 'manifest.json', 'icons/icon-192.png', 'icons/icon-512.png'].map((p) => SCOPE + p);

self.addEventListener('install', (event) => {
  event.waitUntil(
    caches.open(SHELL)
      .then((c) => Promise.all(ASSETS.map((a) => c.add(a).catch(() => {}))))
      .then(() => self.skipWaiting()),
  );
});

self.addEventListener('activate', (event) => {
  event.waitUntil(
    caches.keys()
      .then((keys) => Promise.all(keys.filter((k) => k.startsWith('hrn-shell-') && k !== SHELL).map((k) => caches.delete(k))))
      .then(() => self.clients.claim()),
  );
});

self.addEventListener('fetch', (event) => {
  const url = new URL(event.request.url);
  if (event.request.method !== 'GET' || url.origin !== self.location.origin) return;
  if (!url.pathname.startsWith(SCOPE)) return;
  const rest = url.pathname.slice(SCOPE.length);
  if (rest.startsWith('api/') || rest.startsWith('ws/')) return;
  // Network first: a new hrn build replaces the shell on the next online open.
  event.respondWith(
    fetch(event.request)
      .then((resp) => {
        if (resp.ok && ASSETS.includes(url.pathname)) {
          const copy = resp.clone();
          caches.open(SHELL).then((c) => c.put(event.request, copy));
        }
        return resp;
      })
      .catch(() => caches.match(event.request).then((hit) => hit || caches.match(SCOPE))),
  );
});
