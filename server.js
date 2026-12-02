import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import crypto from 'node:crypto';
import { fileURLToPath } from 'node:url';
import { WebSocketServer } from 'ws';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const PUBLIC_DIR = path.join(__dirname, 'public');
const PORT = Number(process.env.PORT || 3000);
const HOST = process.env.HOST || '0.0.0.0';
const ROOM_GRACE_MS = Number(process.env.ROOM_GRACE_MS || 15 * 60 * 1000); // 15 minutes

const MIME_TYPES = {
  '.html': 'text/html; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.js': 'application/javascript; charset=utf-8',
  '.mjs': 'application/javascript; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
  '.ico': 'image/x-icon',
  '.vtt': 'text/vtt; charset=utf-8',
};

function getIceServers() {
  if (process.env.ICE_SERVERS_JSON) {
    try {
      const parsed = JSON.parse(process.env.ICE_SERVERS_JSON);
      if (Array.isArray(parsed) && parsed.length > 0) {
        return parsed;
      }
    } catch (err) {
      console.warn('Invalid ICE_SERVERS_JSON, falling back to default STUN servers:', err.message);
    }
  }

  const servers = [
    { urls: 'stun:stun.l.google.com:19302' },
    { urls: 'stun:stun1.l.google.com:19302' },
    { urls: 'stun:stun.cloudflare.com:3478' },
  ];

  if (process.env.TURN_URL) {
    const turnEntry = { urls: process.env.TURN_URL };
    if (process.env.TURN_USERNAME) turnEntry.username = process.env.TURN_USERNAME;
    if (process.env.TURN_CREDENTIAL) turnEntry.credential = process.env.TURN_CREDENTIAL;
    servers.push(turnEntry);
  }

  return servers;
}

function generateRoomCode() {
  const alphabet = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let code = '';
  const bytes = crypto.randomBytes(6);
  for (let i = 0; i < 6; i++) {
    code += alphabet[bytes[i] % alphabet.length];
  }
  return code;
}

/**
 * Active rooms:
 * roomCode -> {
 *   host: ws | null,
 *   hostClientId: string | null,
 *   guest: ws | null,
 *   guestClientId: string | null,
 *   createdAt: number,
 *   lastActiveAt: number,
 *   emptySince: number | null
 * }
 */
const rooms = new Map();

function sanitizeRoomCode(raw) {
  return String(raw || '')
    .toUpperCase()
    .replace(/[^A-Z0-9]/g, '')
    .slice(0, 12);
}

function sanitizeClientId(raw) {
  const cleaned = String(raw || '').replace(/[^a-zA-Z0-9_-]/g, '').slice(0, 64);
  return cleaned || crypto.randomUUID();
}

function sendJson(ws, payload) {
  if (ws && ws.readyState === ws.OPEN) {
    ws.send(JSON.stringify(payload));
  }
}

function isOpen(ws) {
  return Boolean(ws && ws.readyState === ws.OPEN);
}

/**
 * Detach a socket from its room.
 * - explicitLeave=true: peer intentionally clicked "Leave" -> clear slot & delete room if empty.
 * - explicitLeave=false: network drop / Wi-Fi switch -> keep room & clientId slot alive for ROOM_GRACE_MS.
 */
function detachPeer(ws, { explicitLeave = false } = {}) {
  const { roomCode, role } = ws;
  if (!roomCode) return;

  const room = rooms.get(roomCode);
  ws.roomCode = null;
  ws.role = null;

  if (!room) return;

  if (role === 'host' && room.host === ws) {
    room.host = null;
    if (explicitLeave) {
      room.hostClientId = null;
    }
    sendJson(room.guest, {
      type: explicitLeave ? 'peer-left' : 'peer-disconnected',
      role: 'host',
    });
  } else if (role === 'guest' && room.guest === ws) {
    room.guest = null;
    if (explicitLeave) {
      room.guestClientId = null;
    }
    sendJson(room.host, {
      type: explicitLeave ? 'peer-left' : 'peer-disconnected',
      role: 'guest',
    });
  }

  room.lastActiveAt = Date.now();

  if (!isOpen(room.host) && !isOpen(room.guest)) {
    if (explicitLeave && !room.hostClientId && !room.guestClientId) {
      rooms.delete(roomCode);
    } else {
      room.emptySince = room.emptySince || Date.now();
    }
  }
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  const pathname = url.pathname;

  if (pathname === '/favicon.ico') {
    res.writeHead(204);
    res.end();
    return;
  }

  if (pathname === '/api/health') {
    res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
    res.end(JSON.stringify({ ok: true, rooms: rooms.size }));
    return;
  }

  if (pathname === '/api/ice-config') {
    res.writeHead(200, {
      'Content-Type': 'application/json; charset=utf-8',
      'Cache-Control': 'no-store',
    });
    res.end(JSON.stringify({ iceServers: getIceServers() }));
    return;
  }

  // Static files
  let relPath = pathname === '/' ? '/index.html' : pathname;
  try {
    relPath = decodeURIComponent(relPath);
  } catch {
    res.writeHead(400);
    res.end('Bad Request');
    return;
  }

  const resolvedPath = path.resolve(PUBLIC_DIR, '.' + relPath);
  if (!resolvedPath.startsWith(PUBLIC_DIR)) {
    res.writeHead(403);
    res.end('Forbidden');
    return;
  }

  fs.stat(resolvedPath, (err, stats) => {
    if (err || !stats.isFile()) {
      res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
      res.end('Not Found');
      return;
    }

    const ext = path.extname(resolvedPath).toLowerCase();
    const contentType = MIME_TYPES[ext] || 'application/octet-stream';
    const headers = {
      'Content-Type': contentType,
      'Cache-Control': ext === '.html' || relPath === '/sw.js' ? 'no-cache' : 'public, max-age=300',
    };

    if (relPath === '/sw.js') {
      headers['Service-Worker-Allowed'] = '/';
    }

    res.writeHead(200, headers);
    fs.createReadStream(resolvedPath).pipe(res);
  });
});

const wss = new WebSocketServer({ server, path: '/ws' });

wss.on('connection', (ws) => {
  ws.isAlive = true;
  ws.roomCode = null;
  ws.role = null;
  ws.clientId = null;

  ws.on('pong', () => {
    ws.isAlive = true;
  });

  ws.on('message', (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }

    switch (msg.type) {
      case 'create-room': {
        detachPeer(ws, { explicitLeave: true });
        const clientId = sanitizeClientId(msg.clientId);
        let code = sanitizeRoomCode(msg.roomCode);
        if (!code || code.length < 4 || rooms.has(code)) {
          do {
            code = generateRoomCode();
          } while (rooms.has(code));
        }
        rooms.set(code, {
          host: ws,
          hostClientId: clientId,
          guest: null,
          guestClientId: null,
          createdAt: Date.now(),
          lastActiveAt: Date.now(),
          emptySince: null,
        });
        ws.roomCode = code;
        ws.role = 'host';
        ws.clientId = clientId;
        sendJson(ws, { type: 'room-created', roomCode: code, role: 'host', clientId });
        break;
      }

      case 'join-room': {
        detachPeer(ws, { explicitLeave: true });
        const code = sanitizeRoomCode(msg.roomCode);
        const clientId = sanitizeClientId(msg.clientId);
        const room = rooms.get(code);
        if (!room) {
          sendJson(ws, {
            type: 'error',
            code: 'ROOM_NOT_FOUND',
            message: 'Room not found. Check the code or ask the host to create a room first.',
          });
          return;
        }

        // Allow re-attaching if the same guest clientId reconnects, or if guest slot is vacant/stale
        if (isOpen(room.guest) && room.guest !== ws && room.guestClientId !== clientId) {
          sendJson(ws, {
            type: 'error',
            code: 'ROOM_FULL',
            message: 'This room already has two people connected.',
          });
          return;
        }

        if (room.guest && room.guest !== ws) {
          try {
            room.guest.roomCode = null;
            room.guest.terminate();
          } catch {
            // ignore
          }
        }

        room.guest = ws;
        room.guestClientId = clientId;
        room.emptySince = null;
        room.lastActiveAt = Date.now();
        ws.roomCode = code;
        ws.role = 'guest';
        ws.clientId = clientId;

        const hostOnline = isOpen(room.host);
        sendJson(ws, {
          type: 'room-joined',
          roomCode: code,
          role: 'guest',
          clientId,
          peerOnline: hostOnline,
        });
        if (hostOnline) {
          sendJson(room.host, { type: 'peer-joined', role: 'guest' });
        }
        break;
      }

      case 'rejoin-room': {
        const code = sanitizeRoomCode(msg.roomCode);
        const role = msg.role === 'host' ? 'host' : 'guest';
        const clientId = sanitizeClientId(msg.clientId);
        if (!code) {
          sendJson(ws, { type: 'error', code: 'ROOM_NOT_FOUND', message: 'Invalid room code.' });
          return;
        }

        let room = rooms.get(code);
        if (!room) {
          // If host returns after room expired (or server restarted), recreate the exact room code
          if (role === 'host') {
            room = {
              host: null,
              hostClientId: clientId,
              guest: null,
              guestClientId: null,
              createdAt: Date.now(),
              lastActiveAt: Date.now(),
              emptySince: null,
            };
            rooms.set(code, room);
          } else {
            // Also allow guest to recreate a waiting placeholder room so when host returns they reconnect seamlessly
            room = {
              host: null,
              hostClientId: null,
              guest: null,
              guestClientId: clientId,
              createdAt: Date.now(),
              lastActiveAt: Date.now(),
              emptySince: null,
            };
            rooms.set(code, room);
          }
        }

        if (role === 'host') {
          if (isOpen(room.host) && room.host !== ws && room.hostClientId && room.hostClientId !== clientId) {
            sendJson(ws, { type: 'error', code: 'ROOM_FULL', message: 'Another host is active in this room.' });
            return;
          }
          if (room.host && room.host !== ws) {
            try {
              room.host.roomCode = null;
              room.host.terminate();
            } catch {
              // ignore
            }
          }
          room.host = ws;
          room.hostClientId = clientId;
        } else {
          if (isOpen(room.guest) && room.guest !== ws && room.guestClientId && room.guestClientId !== clientId) {
            sendJson(ws, { type: 'error', code: 'ROOM_FULL', message: 'This room already has another guest.' });
            return;
          }
          if (room.guest && room.guest !== ws) {
            try {
              room.guest.roomCode = null;
              room.guest.terminate();
            } catch {
              // ignore
            }
          }
          room.guest = ws;
          room.guestClientId = clientId;
        }

        room.emptySince = null;
        room.lastActiveAt = Date.now();
        ws.roomCode = code;
        ws.role = role;
        ws.clientId = clientId;

        const peer = role === 'host' ? room.guest : room.host;
        const peerOnline = isOpen(peer);

        sendJson(ws, {
          type: 'room-rejoined',
          roomCode: code,
          role,
          clientId,
          peerOnline,
        });

        if (peerOnline) {
          sendJson(peer, { type: 'peer-rejoined', role });
        }
        break;
      }

      case 'signal': {
        if (!ws.roomCode) return;
        const room = rooms.get(ws.roomCode);
        if (!room) return;
        room.lastActiveAt = Date.now();
        const peer = ws.role === 'host' ? room.guest : room.host;
        sendJson(peer, {
          type: 'signal',
          from: ws.role,
          data: msg.data,
        });
        break;
      }

      case 'leave-room': {
        detachPeer(ws, { explicitLeave: true });
        break;
      }

      default:
        break;
    }
  });

  ws.on('close', () => detachPeer(ws, { explicitLeave: false }));
  ws.on('error', () => detachPeer(ws, { explicitLeave: false }));
});

// Keepalive heartbeat for WebSockets (important behind tunnels / proxies)
const heartbeatTimer = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) {
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }
}, 15000);

// Clean up rooms that have been completely empty beyond ROOM_GRACE_MS
const roomCleanupTimer = setInterval(() => {
  const now = Date.now();
  for (const [code, room] of rooms.entries()) {
    if (!isOpen(room.host) && !isOpen(room.guest)) {
      if (room.emptySince && now - room.emptySince > ROOM_GRACE_MS) {
        rooms.delete(code);
      }
    }
  }
}, 60000);

wss.on('close', () => {
  clearInterval(heartbeatTimer);
  clearInterval(roomCleanupTimer);
});

server.listen(PORT, HOST, () => {
  console.log(`SyncWatch server listening on http://localhost:${PORT}`);
});
