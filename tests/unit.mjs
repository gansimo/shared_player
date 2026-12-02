import test from 'node:test';
import assert from 'node:assert/strict';
import http from 'node:http';
import net from 'node:net';
import path from 'node:path';
import { spawn } from 'node:child_process';
import { fileURLToPath } from 'node:url';
import WebSocket from 'ws';

import {
  BLOCK_SIZE,
  encodeChunkPacket,
  decodeChunkPacket,
  parseRangeHeader,
  srtToVtt,
} from '../public/js/protocol.js';
import { SyncEngine } from '../public/js/sync-engine.js';
import { FileTransferManager } from '../public/js/file-transfer.js';
import { GuestFileReceiver } from '../public/js/p2p-streamer.js';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const ROOT = path.resolve(__dirname, '..');

// --- protocol.js unit tests ---

test('parseRangeHeader handles normal, suffix, non-Range, 0-byte, and malformed ranges', () => {
  assert.equal(parseRangeHeader(null, 0), null);
  assert.equal(parseRangeHeader('bytes=0-10', 0), null);
  assert.equal(parseRangeHeader('bytes=10abc-20', 1000), null);
  assert.equal(parseRangeHeader('bytes=0-20xyz', 1000), null);
  assert.equal(parseRangeHeader('bytes=10-5', 1000), null);
  assert.equal(parseRangeHeader('bytes=1000-', 1000), null);
  assert.equal(parseRangeHeader('bytes=-abc', 1000), null);
  assert.equal(parseRangeHeader('bytes=-0', 1000), null);

  assert.deepEqual(parseRangeHeader(null, 5000), {
    isPartial: false,
    start: 0,
    end: 4999,
  });

  assert.deepEqual(parseRangeHeader('bytes=100-', 10_000_000, 1024), {
    isPartial: true,
    start: 100,
    end: 1123,
  });

  // Suffix range clamped to maxWindow
  assert.deepEqual(parseRangeHeader('bytes=-5000', 10_000, 1024), {
    isPartial: true,
    start: 5000,
    end: 6023,
  });
});

test('srtToVtt pads single-digit hours and converts CRLF + BOM cleanly', () => {
  const srt = '\uFEFF1\r\n0:01:02,345 --> 1:02:03,456\r\nHello!\r\n';
  const vtt = srtToVtt(srt);
  assert.ok(vtt.startsWith('WEBVTT\n\n'));
  assert.ok(vtt.includes('00:01:02.345 --> 01:02:03.456'), `Unexpected VTT:\n${vtt}`);
});

test('encodeChunkPacket and decodeChunkPacket round-trip binary payload', () => {
  const payload = new Uint8Array([1, 2, 3, 4, 255]);
  const packet = encodeChunkPacket(0x12345678, 42, 3, 16, payload);
  const decoded = decodeChunkPacket(packet);
  assert.equal(decoded.fileToken, 0x12345678);
  assert.equal(decoded.blockIndex, 42);
  assert.equal(decoded.chunkIndex, 3);
  assert.equal(decoded.totalChunks, 16);
  assert.deepEqual(Array.from(decoded.payload), [1, 2, 3, 4, 255]);
});

// --- SyncEngine unit tests ---

function createMockVideo() {
  const listeners = new Map();
  return {
    readyState: 4,
    duration: 120,
    currentTime: 10,
    paused: true,
    playbackRate: 1.0,
    playCalls: 0,
    pauseCalls: 0,
    async play() {
      this.playCalls++;
      this.paused = false;
    },
    pause() {
      this.pauseCalls++;
      this.paused = true;
    },
    addEventListener(type, fn) {
      if (!listeners.has(type)) listeners.set(type, new Set());
      listeners.get(type).add(fn);
    },
    removeEventListener(type, fn) {
      listeners.get(type)?.delete(fn);
    },
    listenerCount(type) {
      return listeners.get(type)?.size || 0;
    },
    emit(type) {
      for (const fn of Array.from(listeners.get(type) || [])) {
        listeners.get(type).delete(fn);
        fn();
      }
    },
  };
}

test('SyncEngine ignores stale heartbeat right after localPlay and self-heals paused guest on later heartbeat', async () => {
  const video = createMockVideo();
  const sent = [];
  const engine = new SyncEngine({
    video,
    role: 'guest',
    sendControl: (m) => sent.push(m),
  });
  engine.enabled = true;

  // Guest clicks Play locally
  await engine.localPlay();
  assert.equal(video.paused, false);
  assert.equal(sent[0].action, 'play');

  // Stale in-flight heartbeat (paused: true) arrives immediately -> must be suppressed!
  await engine.handleControlMessage({
    type: 'sync',
    action: 'heartbeat',
    time: 10,
    paused: true,
    rate: 1,
    rttMs: 20,
  });
  assert.equal(video.paused, false, 'Stale heartbeat must not pause guest right after localPlay');

  // Simulate guest stuck paused after suppress window expires -> heartbeat (paused: false) self-heals!
  video.paused = true;
  engine.suppressUntil = 0;
  await engine.handleControlMessage({
    type: 'sync',
    action: 'heartbeat',
    time: 15,
    paused: false,
    rate: 1,
    rttMs: 20,
  });
  assert.equal(video.paused, false, 'Heartbeat should resume a guest stuck paused while host plays');
  assert.ok(video.currentTime >= 15);
});

test('SyncEngine deduplicates loadedmetadata listeners and validates remote pong/rate', async () => {
  const video = createMockVideo();
  video.readyState = 0;
  const engine = new SyncEngine({
    video,
    role: 'guest',
    sendControl: () => true,
  });

  // 4 heartbeats arrive before metadata loads
  for (let i = 1; i <= 4; i++) {
    await engine.handleControlMessage({
      type: 'sync',
      action: 'seek',
      time: i * 10,
      paused: true,
      rate: 99, // invalid rate, must clamp to 2.0
    });
  }
  assert.equal(video.listenerCount('loadedmetadata'), 1, 'Must attach only one loadedmetadata listener');

  // Invalid pong timestamp must not poison rttMs with NaN
  await engine.handleControlMessage({ type: 'pong', t: 'not-a-number' });
  assert.equal(Number.isFinite(engine.rttMs), true);

  video.readyState = 4;
  video.emit('loadedmetadata');
  await new Promise((r) => setTimeout(r, 10));
  assert.equal(video.currentTime, 40, 'Should apply latest pending sync message');
  assert.equal(video.playbackRate, 2.0, 'Remote playback rate must be clamped to 2.0');
});

// --- FileTransferManager unit tests ---

test('FileTransferManager completes 0-byte file transfer cleanly on both peers', async () => {
  const dcMock = {
    readyState: 'open',
    bufferedAmount: 0,
    addEventListener() {},
    removeEventListener() {},
    send() {},
  };

  let sender;
  let receiver;
  const senderStates = [];
  const receiverStates = [];

  sender = new FileTransferManager({
    getTransferChannel: () => dcMock,
    sendControl: (msg) => {
      queueMicrotask(() => receiver.handleControlMessage(msg));
      return true;
    },
    isServiceWorkerReady: () => false,
    onStateChange: (s) => s && senderStates.push(s.status),
  });

  receiver = new FileTransferManager({
    getTransferChannel: () => dcMock,
    sendControl: (msg) => {
      queueMicrotask(() => sender.handleControlMessage(msg));
      return true;
    },
    isServiceWorkerReady: () => false,
    onStateChange: (s) => s && receiverStates.push(s.status),
  });

  const emptyFile = {
    name: 'empty.txt',
    size: 0,
    type: 'text/plain',
    slice: () => new Blob([]),
  };

  assert.equal(sender.offerFile(emptyFile, { autoStartForRequest: true }), true);
  await new Promise((r) => setTimeout(r, 50));

  assert.ok(receiverStates.includes('completed'), `Receiver states: ${receiverStates}`);
  assert.ok(senderStates.includes('completed'), `Sender states: ${senderStates}`);
});

test('FileTransferManager fails cleanly if DataChannel closes mid-transfer', async () => {
  const closeHandlers = new Set();
  const dcMock = {
    readyState: 'open',
    bufferedAmount: 0,
    addEventListener(type, fn) {
      if (type === 'close') closeHandlers.add(fn);
    },
    removeEventListener(type, fn) {
      if (type === 'close') closeHandlers.delete(fn);
    },
    send() {},
    triggerClose() {
      this.readyState = 'closed';
      for (const fn of closeHandlers) fn();
    },
  };

  const statuses = [];
  const sender = new FileTransferManager({
    getTransferChannel: () => dcMock,
    sendControl: () => true,
    isServiceWorkerReady: () => false,
    onStateChange: (s) => s && statuses.push(s.status),
  });

  // 10 MB synthetic file so sender blocks in _waitForAckWindow after 6 MB unacked
  const dummyChunk = new Uint8Array(256 * 1024);
  const bigFile = {
    name: 'movie.mp4',
    size: 10 * 1024 * 1024,
    type: 'video/mp4',
    slice: (a, b) => ({ arrayBuffer: async () => dummyChunk.slice(0, b - a).buffer }),
  };

  sender.offerFile(bigFile);
  const transferId = sender.active.transferId;
  sender.handleControlMessage({ type: 'xfer-accept', transferId });

  await new Promise((r) => setTimeout(r, 80));
  dcMock.triggerClose();
  await new Promise((r) => setTimeout(r, 40));

  assert.ok(statuses.includes('error'), `Expected error status on channel close, got: ${statuses}`);
});

// --- GuestFileReceiver unit tests ---

test('GuestFileReceiver bounds non-Range GET block batch size and expires stalled prefetches', async () => {
  const sentControls = [];
  const receiver = new GuestFileReceiver({
    sendControl: (m) => {
      sentControls.push(m);
      return true;
    },
  });

  // 4 GB file = 16,384 blocks
  receiver.setFileMeta({
    fileId: 'huge',
    fileToken: 123,
    size: 4 * 1024 * 1024 * 1024,
    mimeType: 'video/mp4',
  });

  const portMessages = [];
  const mockPort = {
    onmessage: null,
    postMessage(msg) {
      portMessages.push(msg);
      if (msg.type === 'headers') {
        // Immediately abort after checking initial req-blocks batch
        queueMicrotask(() => this.onmessage?.({ data: { type: 'abort' } }));
      }
    },
    close() {},
  };

  // Start non-Range GET (rangeHeader = null)
  const reqPromise = receiver.handleServiceWorkerRequest(
    { fileId: 'huge', rangeHeader: null, method: 'GET' },
    mockPort
  );
  await new Promise((r) => setTimeout(r, 20));

  const firstReq = sentControls.find((m) => m.type === 'req-blocks');
  assert.ok(firstReq, 'Expected initial req-blocks message');
  assert.ok(
    firstReq.blocks.length <= 8,
    `Expected bounded initial batch <= 8 blocks, got ${firstReq.blocks.length}`
  );

  // Clean up pending request
  receiver.reset();
  await reqPromise;

  // Test stalled prefetch expiry
  receiver.setFileMeta({
    fileId: 'small',
    fileToken: 456,
    size: 20 * BLOCK_SIZE,
    mimeType: 'video/mp4',
  });
  receiver.setMetadataReady(true);
  assert.equal(receiver.pending.size, 6);

  // Backdate requestedAt past PREFETCH_STALL_MS
  for (const entry of receiver.pending.values()) {
    entry.requestedAt = performance.now() - 20_000;
  }
  const beforeCount = sentControls.length;
  receiver._retryStalled();
  assert.ok(sentControls.length > beforeCount, 'Stalled prefetches should expire and re-trigger prefetch');

  receiver.destroy();
});

// --- server.js security & HTTP/WS integration tests ---

async function startTestServer(port) {
  const child = spawn(process.execPath, [path.join(ROOT, 'server.js')], {
    env: { ...process.env, PORT: String(port), HOST: '127.0.0.1' },
    stdio: ['ignore', 'pipe', 'pipe'],
  });
  await new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error('Server start timeout')), 8000);
    child.stdout.on('data', (chunk) => {
      if (chunk.toString().includes('listening')) {
        clearTimeout(timer);
        resolve();
      }
    });
    child.on('exit', (code) => {
      clearTimeout(timer);
      reject(new Error(`Server exited early with code ${code}`));
    });
  });
  return child;
}

function sendRawHttp(port, rawRequest) {
  return new Promise((resolve, reject) => {
    const socket = net.createConnection({ host: '127.0.0.1', port }, () => {
      socket.write(rawRequest);
    });
    let data = '';
    socket.on('data', (chunk) => {
      data += chunk.toString('utf8');
      if (data.includes('\r\n\r\n')) {
        socket.end();
      }
    });
    socket.on('end', () => resolve(data));
    socket.on('error', reject);
  });
}

function connectWs(port) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(`ws://127.0.0.1:${port}/ws`);
    const queue = [];
    const waiters = [];
    ws.on('message', (raw) => {
      const msg = JSON.parse(raw.toString());
      if (waiters.length > 0) waiters.shift()(msg);
      else queue.push(msg);
    });
    ws.nextMsg = (timeoutMs = 3000) =>
      new Promise((res, rej) => {
        if (queue.length > 0) return res(queue.shift());
        const t = setTimeout(() => rej(new Error('Timed out waiting for WS message')), timeoutMs);
        waiters.push((m) => {
          clearTimeout(t);
          res(m);
        });
      });
    ws.on('open', () => resolve(ws));
    ws.on('error', reject);
  });
}

test('server.js resists malformed HTTP Host, path traversal prefix, bad methods, WS hijack, and oversized WS payload', async () => {
  const port = 3491;
  const proc = await startTestServer(port);
  try {
    // 1. Malformed Host header must not crash server
    const malformedRes = await sendRawHttp(port, 'GET /api/health HTTP/1.1\r\nHost: bad host:99999\r\nConnection: close\r\n\r\n');
    assert.ok(malformedRes.startsWith('HTTP/1.1 200') || malformedRes.startsWith('HTTP/1.1 400'));

    // 2. Path traversal prefix (/../public_fake/secret via encoded slash) must return 403
    const travRes = await new Promise((resolve, reject) => {
      http.get({ host: '127.0.0.1', port, path: '/%2e%2e%2fpublic_fake/secret.txt' }, (res) => {
        res.resume();
        resolve(res.statusCode);
      }).on('error', reject);
    });
    assert.equal(travRes, 403);

    // 3. POST to static route returns 405
    const postStatus = await new Promise((resolve, reject) => {
      const req = http.request({ host: '127.0.0.1', port, path: '/index.html', method: 'POST' }, (res) => {
        res.resume();
        resolve(res.statusCode);
      });
      req.on('error', reject);
      req.end();
    });
    assert.equal(postStatus, 405);

    // 4. HEAD returns 200 with empty body and X-Content-Type-Options: nosniff
    const headRes = await new Promise((resolve, reject) => {
      const req = http.request({ host: '127.0.0.1', port, path: '/index.html', method: 'HEAD' }, (res) => {
        let bytes = 0;
        res.on('data', (c) => (bytes += c.length));
        res.on('end', () => resolve({ status: res.statusCode, bytes, nosniff: res.headers['x-content-type-options'] }));
      });
      req.on('error', reject);
      req.end();
    });
    assert.equal(headRes.status, 200);
    assert.equal(headRes.bytes, 0);
    assert.equal(headRes.nosniff, 'nosniff');

    // 5. rejoin-room must NOT allow an outsider to hijack an offline host's room slot
    const hostWs = await connectWs(port);
    hostWs.send(JSON.stringify({ type: 'create-room', clientId: 'host-secret-1' }));
    const created = await hostWs.nextMsg();
    assert.equal(created.type, 'room-created');
    const code = created.roomCode;

    // Host drops unexpectedly (enters grace period)
    hostWs.close();
    await new Promise((r) => setTimeout(r, 50));

    // Attacker tries to reclaim host slot with a different clientId
    const attackerWs = await connectWs(port);
    attackerWs.send(JSON.stringify({ type: 'rejoin-room', roomCode: code, role: 'host', clientId: 'attacker-id' }));
    const hijackResp = await attackerWs.nextMsg();
    assert.equal(hijackResp.type, 'error');
    assert.equal(hijackResp.code, 'ROOM_FULL');

    // Legitimate host with same clientId CAN reclaim host slot
    const hostWs2 = await connectWs(port);
    hostWs2.send(JSON.stringify({ type: 'rejoin-room', roomCode: code, role: 'host', clientId: 'host-secret-1' }));
    const reclaimResp = await hostWs2.nextMsg();
    assert.equal(reclaimResp.type, 'room-rejoined');
    assert.equal(reclaimResp.role, 'host');

    // 6. Oversized WS payload (>64 KB) closes socket cleanly without crashing server
    const bigWs = await connectWs(port);
    const closeCode = await new Promise((resolve) => {
      bigWs.on('close', (c) => resolve(c));
      bigWs.send('x'.repeat(100 * 1024));
    });
    assert.equal(closeCode, 1009, 'Expected 1009 Message Too Big close code');

    attackerWs.close();
    hostWs2.close();

    // Server still healthy after all attack probes
    const health = await new Promise((resolve, reject) => {
      http.get(`http://127.0.0.1:${port}/api/health`, (res) => {
        let body = '';
        res.on('data', (c) => (body += c));
        res.on('end', () => resolve(JSON.parse(body)));
      }).on('error', reject);
    });
    assert.equal(health.ok, true);
  } finally {
    proc.kill();
    await new Promise((r) => setTimeout(r, 100));
  }
});
