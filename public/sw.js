// Service Worker for virtual HTTP Range streaming & zero-RAM file downloads over WebRTC
const MEDIA_PREFIX = '/p2p-media/';
const DOWNLOAD_PREFIX = '/p2p-download/';

self.addEventListener('install', () => {
  self.skipWaiting();
});

self.addEventListener('activate', (event) => {
  event.waitUntil(self.clients.claim());
});

self.addEventListener('message', (event) => {
  if (event.data && event.data.type === 'sw-ping') {
    event.ports?.[0]?.postMessage({ ok: true });
  }
});

async function resolveWindowClient(clientId) {
  if (clientId) {
    const direct = await self.clients.get(clientId);
    if (direct) return direct;
  }
  const all = await self.clients.matchAll({ type: 'window', includeUncontrolled: true });
  if (all.length === 0) return null;
  return all.find((c) => c.visibilityState === 'visible') || all[0];
}

async function bridgeStreamFromClient(event, messagePayload) {
  const client = await resolveWindowClient(event.clientId);
  if (!client) {
    return new Response('No active player client', { status: 503 });
  }

  const method = event.request.method || 'GET';

  return new Promise((resolve) => {
    const channel = new MessageChannel();
    const port = channel.port1;
    let streamController = null;
    let resolved = false;
    let closed = false;

    const cleanup = () => {
      if (closed) return;
      closed = true;
      try {
        port.onmessage = null;
        port.close();
      } catch {
        // ignore
      }
    };

    const failBeforeHeaders = (status, message) => {
      if (resolved) return;
      resolved = true;
      cleanup();
      resolve(new Response(message, { status }));
    };

    const headerTimeout = setTimeout(() => {
      failBeforeHeaders(504, 'Timed out waiting for peer stream headers');
    }, 15000);

    port.onmessage = (msgEvent) => {
      const msg = msgEvent.data;
      if (!msg) return;

      if (msg.type === 'headers') {
        clearTimeout(headerTimeout);
        if (!msg.ok) {
          failBeforeHeaders(msg.status || 404, msg.message || 'Not available');
          return;
        }

        if (method === 'HEAD') {
          resolved = true;
          cleanup();
          resolve(new Response(null, { status: msg.status, headers: msg.headers }));
          return;
        }

        const body = new ReadableStream({
          start(controller) {
            streamController = controller;
          },
          cancel() {
            if (!closed) {
              try {
                port.postMessage({ type: 'abort' });
              } catch {
                // ignore
              }
              cleanup();
            }
          },
        });

        resolved = true;
        resolve(new Response(body, { status: msg.status, headers: msg.headers }));
        return;
      }

      if (msg.type === 'chunk') {
        if (streamController && !closed) {
          try {
            streamController.enqueue(new Uint8Array(msg.data));
          } catch {
            try {
              port.postMessage({ type: 'abort' });
            } catch {
              // ignore
            }
            cleanup();
          }
        }
        return;
      }

      if (msg.type === 'end') {
        if (streamController && !closed) {
          try {
            streamController.close();
          } catch {
            // ignore
          }
        }
        cleanup();
        return;
      }

      if (msg.type === 'error') {
        clearTimeout(headerTimeout);
        if (!resolved) {
          failBeforeHeaders(502, msg.message || 'Peer stream error');
        } else if (streamController && !closed) {
          try {
            streamController.error(new Error(msg.message || 'Peer stream error'));
          } catch {
            // ignore
          }
          cleanup();
        }
      }
    };

    client.postMessage(messagePayload, [channel.port2]);
  });
}

self.addEventListener('fetch', (event) => {
  const url = new URL(event.request.url);
  if (url.origin !== self.location.origin) return;

  if (url.pathname.startsWith(MEDIA_PREFIX)) {
    const fileId = decodeURIComponent(url.pathname.slice(MEDIA_PREFIX.length));
    event.respondWith(
      bridgeStreamFromClient(event, {
        type: 'p2p-range-request',
        fileId,
        rangeHeader: event.request.headers.get('Range'),
        method: event.request.method || 'GET',
      })
    );
    return;
  }

  if (url.pathname.startsWith(DOWNLOAD_PREFIX)) {
    const transferId = decodeURIComponent(url.pathname.slice(DOWNLOAD_PREFIX.length));
    event.respondWith(
      bridgeStreamFromClient(event, {
        type: 'p2p-download-request',
        transferId,
        method: event.request.method || 'GET',
      })
    );
  }
});
