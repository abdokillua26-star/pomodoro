/* Offline shell for the Pomodoro app. Solo use sends nothing; a study room is
   the only part that talks to the network, and it does that from rooms.js. */
var CACHE = 'pomo-shell-v12';
var SHELL = [
    './',
    './index.html',
    './rooms.js',
    './mqtt-lite.js',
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


// The page pulls its two typefaces from Google Fonts, so the first visit can
// download them before this worker is in control. Warm them at install time so
// the Arabic and Latin text still renders correctly with no connection.
var FONT_CSS = 'https://fonts.googleapis.com/css2?family=IBM+Plex+Sans+Arabic:wght@300;400;500;600;700&family=Space+Grotesk:wght@300;400;500;600;700&display=swap';

function warmFonts(cache) {
    return fetch(FONT_CSS, { mode: 'cors' }).then(function (response) {
        if (!response || !response.ok) return '';
        var copy = response.clone();
        return response.text().then(function (css) {
            return cache.put(new Request(FONT_CSS, { mode: 'cors' }), copy).catch(function () {}).then(function () { return css; });
        });
    }).then(function (css) {
        if (!css) return;
        var pattern = /\/\*\s*(arabic|latin)\s*\*\/\s*@font-face\s*\{[^}]*?url\((https:\/\/fonts\.gstatic\.com[^)]+?)\)/g;
        var urls = [];
        var match;
        while ((match = pattern.exec(css))) {
            if (urls.indexOf(match[2]) === -1) urls.push(match[2]);
        }
        return Promise.all(urls.map(function (url) {
            return cache.add(new Request(url, { mode: 'cors' })).catch(function () {});
        }));
    }).catch(function () { /* offline install still keeps the shell */ });
}

self.addEventListener('install', function (event) {
    event.waitUntil(
        caches.open(CACHE).then(function (cache) {
            return Promise.all(SHELL.map(function (path) {
                return cache.add(new Request(path, { cache: 'reload' })).catch(function () { /* a missing extra file must not block install */ });
            })).then(function () { return warmFonts(cache); });
        })
    );
});

// A new version waits until the page asks for it, so an open tab can offer
// the update instead of switching under the person mid-session.
self.addEventListener('message', function (event) {
    var data = event.data;
    if (data === 'SKIP_WAITING' || (data && data.type === 'SKIP_WAITING')) {
        self.skipWaiting();
    }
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
