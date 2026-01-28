self.addEventListener('install', (event) => {
    self.skipWaiting();
});

self.addEventListener('activate', (event) => {
    event.waitUntil(clients.claim());
});

self.addEventListener('push', function(event) {
    const data = event.data ? event.data.json() : {};
    const title = data.title || "Kronos Air Alert";
    const options = {
        body: data.body || "Check your air quality!",
        icon: 'https://cdn-icons-png.flaticon.com/128/165/165757.png',
        badge: 'https://cdn-icons-png.flaticon.com/128/165/165757.png',
        vibrate: [200, 100, 200],
        tag: 'kronos-air-alert',
        renotify: true
    };

    event.waitUntil(self.registration.showNotification(title, options));
});

self.addEventListener('notificationclick', function(event) {
    event.notification.close();
    event.waitUntil(clients.openWindow('/'));
});