// Auxera web: çevrimdışı çalışma (service worker).
// Uygulama dosyaları sürüme bağlı bir önbellekte tutulur ve her zaman bu tutarlı kopyadan verilir.
// YENİ SÜRÜM YAYINLARKEN VERSION'ı DEĞİŞTİRİN: tarayıcı sw.js'nin değiştiğini görür, yeni dosyaları indirir,
// sayfa "Yeni sürüm hazır" der; kullanıcı yenileyince eski önbellek silinir.
const VERSION = '0.11.3-web.1';
const CACHE = 'auxera-' + VERSION;
const ASSETS = [
  './', 'index.html', 'engine.js', 'dsp.js', 'axcore.js', 'opfs-worker.js',
  'auxdsp-plain.wasm', 'auxdsp-simd.wasm', 'lame.min.js', 'mp4-muxer.min.js',
  'manifest.webmanifest', 'icon-192.png', 'icon-512.png', 'apple-touch-icon.png', 'gizlilik.html',
];

self.addEventListener('install', ev => {
  ev.waitUntil(caches.open(CACHE).then(c => c.addAll(ASSETS.map(u => new Request(u, {cache: 'reload'})))));
});
self.addEventListener('activate', ev => {
  ev.waitUntil((async () => {
    for(const k of await caches.keys()) if(k.startsWith('auxera-') && k !== CACHE) await caches.delete(k);
    await self.clients.claim();
  })());
});
self.addEventListener('message', ev => {
  if(ev.data === 'skipWaiting') self.skipWaiting();
  else if(ev.data === 'version' && ev.source) ev.source.postMessage({version: VERSION});
});
self.addEventListener('fetch', ev => {
  const req = ev.request, url = new URL(req.url);
  if(req.method !== 'GET' || url.origin !== self.location.origin) return;
  ev.respondWith((async () => {
    const c = await caches.open(CACHE);
    // sayfa açılışı: önbellekteki uygulama (çevrimdışı da açılır); sürüm değişince sw.js güncellenir
    const key = req.mode === 'navigate' && /\/(index\.html)?$/.test(url.pathname) ? 'index.html' : req;
    const hit = await c.match(key, {ignoreSearch: true});
    if(hit) return hit;
    try {
      const r = await fetch(req);
      if(r.ok && r.type === 'basic' && !url.pathname.endsWith('sw.js')) c.put(req, r.clone());
      return r;
    } catch(e){
      if(req.mode === 'navigate'){ const h = await c.match('index.html'); if(h) return h; }
      throw e;
    }
  })());
});
