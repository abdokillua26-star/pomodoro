/* Offline shell for the Pomodoro app. Nothing is sent anywhere. */
var CACHE = 'pomo-shell-v1';
var SHELL = [
    './',
    './index.html',
    './manifest.webmanifest',
    './icons/icon-192.png',
    './icons/icon-512.png',
    './icons/icon-maskable-192.png',
    './icons/icon-maskable-512.png',
    './icons/apple-touch-icon.png',
    './icons/favicon-32.png',
    './icons/favicon-16.png',
    './icons/favicon.ico'
];

self.addEventListener('install', function (event) {
    event.waitUntil(
        caches.open(CACHE).then(function (cache) {
            return Promise.all(SHELL.map(function (path) {
                return cache.add(new Request(path, { cache: 'reload' })).catch(function () { /* a missing extra file must not block install */ });
            }));
        }).then(function () { return self.skipWaiting(); })
    );
});

self.addEventListener('activate', function (event) {
    event.waitUntil(
        caches.keys().then(function (keys) {
            return Promise.all(keys.filter(function (key) { return key !== CACHE; }).map(function (key) {
                return caches.delete(key);
            }));
        }).then(function () { return self.clients.claim(); })
    );
});

function isFont(url) {
    return url.hostname === 'fonts.googleapis.com' || url.hostname === 'fonts.gstatic.com';
}

self.addEventListener('fetch', function (event) {
    var request = event.request;
    if (request.method !== 'GET') return;
    var url = new URL(request.url);

    // Page loads: serve the cached shell at once, refresh it in the background.
    if (request.mode === 'navigate') {
        event.respondWith(
            caches.match('./index.html').then(function (cached) {
                var network = fetch(request).then(function (response) {
                    if (response && response.ok) {
                        caches.open(CACHE).then(function (cache) { cache.put('./index.html', response.clone()); });
                    }
                    return response;
                }).catch(function () { return cached; });
                return cached || network;
            })
        );
        return;
    }

    if (url.origin === self.location.origin) {
        event.respondWith(
            caches.match(request).then(function (cached) {
                var network = fetch(request).then(function (response) {
                    if (response && response.ok) {
                        caches.open(CACHE).then(function (cache) { cache.put(request, response.clone()); });
                    }
                    return response;
                }).catch(function () { return cached; });
                return cached || network;
            })
        );
        return;
    }

    // Fonts from the CDN: cache them so the app still looks right offline.
    if (isFont(url)) {
        event.respondWith(
            caches.match(request).then(function (cached) {
                var network = fetch(request).then(function (response) {
                    if (response && (response.ok || response.type === 'opaque')) {
                        caches.open(CACHE).then(function (cache) { cache.put(request, response.clone()); });
                    }
                    return response;
                }).catch(function () { return cached; });
                return cached || network;
            })
        );
    }
});
