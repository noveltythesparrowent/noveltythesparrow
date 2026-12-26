/**
 * Service Worker: Offline Cache & Performance Accelerator
 * Novelty The Sparrow / Footprint Enterprise POS & ERP
 */

const CACHE_NAME = 'novelty-pos-v101';
const STATIC_ASSETS = [
    '/logo.png',

    '/shell.js',
    '/table-export.js',
    '/company-ui.js',
    '/company-ui.css',
    '/finish.css',
    '/skeleton.js',
    '/ui.js',
    '/suite.css',
    '/theme.css',
    '/fonts.css',
    '/brand.css',
    '/auth.css',
    '/auth-motion.js',
    '/pages.css',
    '/portals.css',
    '/sidebar-theme.css',
    '/pos.css',
    '/pos.page.js',
    '/pos-2.page.js',
    '/transactions.page.js',
    '/transactions.page.css',
    '/fonts/jakarta-latin.woff2',
    '/fonts/jakarta-latin-ext.woff2',
    '/currency.js',
    '/instant-nav.js',
    '/telemetry-guard.js',
    '/offline-queue.js',
    '/pos',
    '/transactions',
    '/auth-guard.js',
    '/logo-mark.png',
    '/qz-keys.js',
    '/receipt-print.js'
];

self.addEventListener('install', (event) => {
    event.waitUntil(
        caches.open(CACHE_NAME).then((cache) => {
            // One at a time: a page this role cannot open must not leave the till uncached
            return Promise.all(STATIC_ASSETS.map(path => fetch(path)
                .then(res => res.ok && !res.redirected ? cache.put(path, res) : null)
                .catch(() => null)));
        }).then(() => self.skipWaiting())
    );
});

self.addEventListener('activate', (event) => {
    event.waitUntil(
        caches.keys().then((keys) => {
            return Promise.all(
                keys.filter((key) => key !== CACHE_NAME).map((key) => caches.delete(key))
            );
        }).then(() => self.clients.claim())
    );
});

self.addEventListener('fetch', (event) => {
    // Only handle GET requests
    if (event.request.method !== 'GET') return;
    const url = new URL(event.request.url);
    if (url.pathname.startsWith('/api/')) return;
    // Scripts and fonts from other sites go straight to the browser: the worker's own fetch is held to a stricter rule and fails
    if (url.origin !== self.location.origin) return;

    event.respondWith(
        fetch(event.request)
            .then((networkResponse) => {
                if (networkResponse && networkResponse.status === 200 && !networkResponse.redirected) {
                    const responseClone = networkResponse.clone();
                    caches.open(CACHE_NAME).then((cache) => {
                        cache.put(event.request, responseClone);
                    });
                }
                return networkResponse;
            })
            .catch(() => caches.match(event.request, { ignoreVary: true, ignoreSearch: event.request.mode === 'navigate' }))
    );
});
