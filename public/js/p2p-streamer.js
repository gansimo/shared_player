import {
  BLOCK_SIZE,
  CHUNK_SIZE,
  encodeChunkPacket,
  decodeChunkPacket,
  parseRangeHeader,
} from './protocol.js';

const HIGH_WATER_MARK = 1024 * 1024; // 1 MB ceiling: high throughput without starving control
const LOW_WATER_MARK = 256 * 1024;   // 256 KB resume threshold (matches dc.bufferedAmountLowThreshold)
const MAX_INFLIGHT_PREFETCH = 12;    // Up to 3 MB of prefetch in flight for smooth buffering

/**
 * HostFileStreamer: reads local File blocks on demand and streams them over
 * a binary WebRTC DataChannel with backpressure and priority scheduling.
 */
export class HostFileStreamer {
  constructor({ getDataChannel, onStats }) {
    this.getDataChannel = getDataChannel;
    this.onStats = onStats || (() => {});
    this.file = null;
    this.fileId = null;
    this.fileToken = 0;
    this.totalBlocks = 0;

    // Two priority queues: urgent (active playback / seek) vs prefetch (read-ahead)
    this.urgentQueue = [];
    this.prefetchQueue = [];
    this.queuedSet = new Set();
    this.pumping = false;
    this.generation = 0;

    // Bandwidth tracking
    this.bytesSentWindow = 0;
    this.lastStatsTime = performance.now();
  }

  setFile(file, fileId, fileToken) {
    this.generation++;
    this.file = file;
    this.fileId = fileId;
    this.fileToken = fileToken;
    this.totalBlocks = file ? Math.ceil(file.size / BLOCK_SIZE) : 0;
    this.urgentQueue = [];
    this.prefetchQueue = [];
    this.queuedSet.clear();
  }

  clear() {
    this.setFile(null, null, 0);
  }

  handleControlMessage(msg) {
    if (!this.file || msg.fileToken !== this.fileToken) return;

    if (msg.type === 'req-blocks') {
      const priority = msg.priority === 'prefetch' ? 'prefetch' : 'urgent';
      for (const idx of msg.blocks || []) {
        if (!Number.isInteger(idx) || idx < 0 || idx >= this.totalBlocks) continue;
        if (this.queuedSet.has(idx)) {
          // Promote prefetch -> urgent if now actively needed
          if (priority === 'urgent') {
            const pIdx = this.prefetchQueue.indexOf(idx);
            if (pIdx !== -1) {
              this.prefetchQueue.splice(pIdx, 1);
              this.urgentQueue.push(idx);
            }
          }
          continue;
        }
        this.queuedSet.add(idx);
        if (priority === 'urgent') {
          this.urgentQueue.push(idx);
        } else {
          this.prefetchQueue.push(idx);
        }
      }
      this._pump();
    } else if (msg.type === 'cancel-prefetch') {
      for (const idx of this.prefetchQueue) {
        this.queuedSet.delete(idx);
      }
      this.prefetchQueue = [];
    }
  }

  async _waitForDrain(dc, gen) {
    if (dc.bufferedAmountLowThreshold !== LOW_WATER_MARK) {
      dc.bufferedAmountLowThreshold = LOW_WATER_MARK;
    }
    while (gen === this.generation && dc.readyState === 'open' && dc.bufferedAmount > HIGH_WATER_MARK) {
      const ok = await new Promise((resolve) => {
        let done = false;
        const finish = (val) => {
          if (done) return;
          done = true;
          dc.removeEventListener('bufferedamountlow', onLow);
          dc.removeEventListener('close', onClose);
          clearTimeout(timer);
          resolve(val);
        };
        const onLow = () => finish(gen === this.generation && dc.readyState === 'open');
        const onClose = () => finish(false);
        dc.addEventListener('bufferedamountlow', onLow);
        dc.addEventListener('close', onClose);
        // Re-check immediately after attaching listener in case buffer already drained
        if (dc.bufferedAmount <= LOW_WATER_MARK) {
          finish(gen === this.generation && dc.readyState === 'open');
          return;
        }
        const timer = setTimeout(() => {
          finish(gen === this.generation && dc.readyState === 'open');
        }, 250);
      });
      if (!ok) return false;
    }
    return gen === this.generation && dc.readyState === 'open';
  }

  async _pump() {
    if (this.pumping) return;
    this.pumping = true;
    const gen = this.generation;

    try {
      while (gen === this.generation && (this.urgentQueue.length > 0 || this.prefetchQueue.length > 0)) {
        const dc = this.getDataChannel();
        if (!dc || dc.readyState !== 'open') {
          break;
        }

        const blockIndex =
          this.urgentQueue.length > 0 ? this.urgentQueue.shift() : this.prefetchQueue.shift();
        this.queuedSet.delete(blockIndex);

        const start = blockIndex * BLOCK_SIZE;
        const end = Math.min(this.file.size, start + BLOCK_SIZE);
        const arrayBuf = await this.file.slice(start, end).arrayBuffer();

        if (gen !== this.generation || dc.readyState !== 'open') break;

        const data = new Uint8Array(arrayBuf);
        const totalChunks = Math.max(1, Math.ceil(data.byteLength / CHUNK_SIZE));

        for (let chunkIndex = 0; chunkIndex < totalChunks; chunkIndex++) {
          if (gen !== this.generation || dc.readyState !== 'open') break;

          if (dc.bufferedAmount > HIGH_WATER_MARK) {
            const ok = await this._waitForDrain(dc, gen);
            if (!ok) break;
          }

          const cStart = chunkIndex * CHUNK_SIZE;
          const cEnd = Math.min(data.byteLength, cStart + CHUNK_SIZE);
          const slice = data.subarray(cStart, cEnd);
          const packet = encodeChunkPacket(
            this.fileToken,
            blockIndex,
            chunkIndex,
            totalChunks,
            slice
          );

          try {
            dc.send(packet);
            this.bytesSentWindow += slice.byteLength;
          } catch {
            // Re-queue block if send transiently failed
            if (dc.readyState === 'open') {
              this.urgentQueue.unshift(blockIndex);
              this.queuedSet.add(blockIndex);
            }
            break;
          }
        }

        const now = performance.now();
        if (now - this.lastStatsTime >= 1000) {
          const dt = (now - this.lastStatsTime) / 1000;
          const bytesPerSec = this.bytesSentWindow / dt;
          this.bytesSentWindow = 0;
          this.lastStatsTime = now;
          this.onStats({ uploadBps: bytesPerSec });
        }
      }
    } finally {
      this.pumping = false;
      if (
        gen === this.generation &&
        (this.urgentQueue.length > 0 || this.prefetchQueue.length > 0)
      ) {
        const dc = this.getDataChannel();
        if (dc && dc.readyState === 'open') {
          queueMicrotask(() => this._pump());
        }
      }
    }
  }
}

/**
 * GuestFileReceiver: receives P2P blocks into a bounded LRU memory cache,
 * proactively prefetches sequential blocks ahead of playback, and fulfills
 * Service Worker HTTP Range requests seamlessly.
 */
export class GuestFileReceiver {
  constructor({ sendControl, maxCacheBytes = 256 * 1024 * 1024, prefetchAheadBlocks = 32, onStats }) {
    this.sendControl = sendControl;
    this.maxCacheBlocks = Math.max(32, Math.floor(maxCacheBytes / BLOCK_SIZE));
    this.prefetchAheadBlocks = prefetchAheadBlocks;
    this.onStats = onStats || (() => {});

    this.meta = null;
    this.totalBlocks = 0;
    this.metadataReady = false;

    // LRU Map: blockIndex -> Uint8Array
    this.cache = new Map();
    // In-progress partial assembly: blockIndex -> { totalChunks, received, chunks: Uint8Array[], totalBytes }
    this.assemblies = new Map();
    // Pending promises: blockIndex -> { promise, resolve, reject, priority, requestedAt }
    this.pending = new Map();

    this.lastActiveBlock = 0;
    this.bytesRecvWindow = 0;
    this.lastStatsTime = performance.now();
    this.downloadBps = 0;

    this._statsTimer = setInterval(() => this._emitStats(), 1000);
    this._retryTimer = setInterval(() => this._retryStalled(), 2500);
  }

  destroy() {
    clearInterval(this._statsTimer);
    clearInterval(this._retryTimer);
    this.reset();
  }

  reset() {
    for (const entry of this.pending.values()) {
      entry.reject(new Error('Stream reset'));
    }
    this.meta = null;
    this.totalBlocks = 0;
    this.metadataReady = false;
    this.cache.clear();
    this.assemblies.clear();
    this.pending.clear();
    this.lastActiveBlock = 0;
    this.bytesRecvWindow = 0;
    this.downloadBps = 0;
  }

  setFileMeta(meta) {
    this.reset();
    this.meta = meta;
    this.totalBlocks = Math.ceil(meta.size / BLOCK_SIZE);
  }

  setMetadataReady(ready) {
    this.metadataReady = !!ready;
    if (this.metadataReady && this.meta) {
      this.prefetchFrom(this.lastActiveBlock + 1);
    }
  }

  _putCache(blockIndex, bytes) {
    if (this.cache.has(blockIndex)) {
      this.cache.delete(blockIndex);
    }
    this.cache.set(blockIndex, bytes);

    while (this.cache.size > this.maxCacheBlocks) {
      const oldestKey = this.cache.keys().next().value;
      // Avoid evicting blocks immediately around active playback if possible
      if (
        oldestKey >= this.lastActiveBlock &&
        oldestKey <= this.lastActiveBlock + this.prefetchAheadBlocks &&
        this.cache.size <= this.maxCacheBlocks + 8
      ) {
        break;
      }
      this.cache.delete(oldestKey);
    }
  }

  _getCache(blockIndex) {
    const val = this.cache.get(blockIndex);
    if (!val) return null;
    // Refresh LRU recency
    this.cache.delete(blockIndex);
    this.cache.set(blockIndex, val);
    return val;
  }

  handleBinaryPacket(arrayBuffer) {
    if (!this.meta) return;
    const pkt = decodeChunkPacket(arrayBuffer);
    if (!pkt || pkt.fileToken !== this.meta.fileToken) return;

    const { blockIndex, chunkIndex, totalChunks, payload } = pkt;
    if (blockIndex >= this.totalBlocks || totalChunks === 0 || chunkIndex >= totalChunks) return;

    this.bytesRecvWindow += payload.byteLength;

    // Fast path for single-chunk blocks
    if (totalChunks === 1) {
      const copy = new Uint8Array(payload.byteLength);
      copy.set(payload);
      this._completeBlock(blockIndex, copy);
      return;
    }

    let asm = this.assemblies.get(blockIndex);
    if (!asm || asm.totalChunks !== totalChunks) {
      asm = {
        totalChunks,
        received: 0,
        chunks: new Array(totalChunks),
        totalBytes: 0,
      };
      this.assemblies.set(blockIndex, asm);
    }

    if (!asm.chunks[chunkIndex]) {
      const copy = new Uint8Array(payload.byteLength);
      copy.set(payload);
      asm.chunks[chunkIndex] = copy;
      asm.received++;
      asm.totalBytes += copy.byteLength;
    }

    if (asm.received === asm.totalChunks) {
      this.assemblies.delete(blockIndex);
      const merged = new Uint8Array(asm.totalBytes);
      let offset = 0;
      for (let i = 0; i < asm.totalChunks; i++) {
        merged.set(asm.chunks[i], offset);
        offset += asm.chunks[i].byteLength;
      }
      this._completeBlock(blockIndex, merged);
    }
  }

  _completeBlock(blockIndex, bytes) {
    this._putCache(blockIndex, bytes);
    const entry = this.pending.get(blockIndex);
    if (entry) {
      this.pending.delete(blockIndex);
      entry.resolve(bytes);
      if (entry.priority === 'prefetch' && this.metadataReady) {
        this.prefetchFrom(this.lastActiveBlock + 1);
      }
    }
  }

  getBlock(blockIndex, priority = 'urgent') {
    if (!this.meta || blockIndex < 0 || blockIndex >= this.totalBlocks) {
      return Promise.reject(new Error('Block out of range'));
    }

    const cached = this._getCache(blockIndex);
    if (cached) {
      return Promise.resolve(cached);
    }

    const existing = this.pending.get(blockIndex);
    if (existing) {
      if (priority === 'urgent' && existing.priority !== 'urgent') {
        existing.priority = 'urgent';
        existing.requestedAt = performance.now();
        this.sendControl({
          type: 'req-blocks',
          fileToken: this.meta.fileToken,
          blocks: [blockIndex],
          priority: 'urgent',
        });
      }
      return existing.promise;
    }

    let resolveFn;
    let rejectFn;
    const promise = new Promise((resolve, reject) => {
      resolveFn = resolve;
      rejectFn = reject;
    });

    this.pending.set(blockIndex, {
      promise,
      resolve: resolveFn,
      reject: rejectFn,
      priority,
      requestedAt: performance.now(),
    });

    this.sendControl({
      type: 'req-blocks',
      fileToken: this.meta.fileToken,
      blocks: [blockIndex],
      priority,
    });

    return promise;
  }

  prefetchFrom(startBlock) {
    if (!this.meta || !this.metadataReady) return;

    // Limit concurrent in-flight prefetch blocks so we never saturate SCTP
    let inflightPrefetch = 0;
    for (const entry of this.pending.values()) {
      if (entry.priority === 'prefetch') inflightPrefetch++;
    }
    const budget = MAX_INFLIGHT_PREFETCH - inflightPrefetch;
    if (budget <= 0) return;

    const blocksToReq = [];
    const endBlock = Math.min(this.totalBlocks - 1, startBlock + this.prefetchAheadBlocks);

    for (let idx = startBlock; idx <= endBlock && blocksToReq.length < budget; idx++) {
      if (this.cache.has(idx) || this.pending.has(idx)) continue;
      let resolveFn;
      let rejectFn;
      const promise = new Promise((resolve, reject) => {
        resolveFn = resolve;
        rejectFn = reject;
      });
      // Prevent unhandled rejection if reset occurs while prefetching
      promise.catch(() => {});

      this.pending.set(idx, {
        promise,
        resolve: resolveFn,
        reject: rejectFn,
        priority: 'prefetch',
        requestedAt: performance.now(),
      });
      blocksToReq.push(idx);
    }

    if (blocksToReq.length > 0) {
      this.sendControl({
        type: 'req-blocks',
        fileToken: this.meta.fileToken,
        blocks: blocksToReq,
        priority: 'prefetch',
      });
    }
  }

  _retryStalled() {
    if (!this.meta || this.pending.size === 0) return;
    const now = performance.now();
    const urgentRetries = [];
    for (const [blockIndex, entry] of this.pending.entries()) {
      if (entry.priority === 'urgent' && now - entry.requestedAt > 4000) {
        entry.requestedAt = now;
        urgentRetries.push(blockIndex);
      }
    }
    if (urgentRetries.length > 0) {
      this.sendControl({
        type: 'req-blocks',
        fileToken: this.meta.fileToken,
        blocks: urgentRetries,
        priority: 'urgent',
      });
    }
  }

  _emitStats() {
    const now = performance.now();
    const dt = (now - this.lastStatsTime) / 1000;
    if (dt > 0) {
      this.downloadBps = this.bytesRecvWindow / dt;
      this.bytesRecvWindow = 0;
      this.lastStatsTime = now;
    }

    let contiguousAhead = 0;
    if (this.meta) {
      for (let idx = this.lastActiveBlock; idx < this.totalBlocks; idx++) {
        if (this.cache.has(idx)) {
          contiguousAhead++;
        } else {
          break;
        }
      }
    }

    this.onStats({
      downloadBps: this.downloadBps,
      cachedBytes: this.cache.size * BLOCK_SIZE,
      aheadBytes: contiguousAhead * BLOCK_SIZE,
      totalBlocks: this.totalBlocks,
      cachedBlocks: this.cache.size,
    });
  }

  /**
   * Handles a Service Worker MessageChannel request for /p2p-media/:fileId
   */
  async handleServiceWorkerRequest({ fileId, rangeHeader, method }, port) {
    if (!this.meta || this.meta.fileId !== fileId) {
      port.postMessage({ type: 'headers', ok: false, status: 404, message: 'No active file' });
      port.close();
      return;
    }

    const parsed = parseRangeHeader(rangeHeader, this.meta.size);
    if (!parsed) {
      port.postMessage({ type: 'headers', ok: false, status: 416, message: 'Range Not Satisfiable' });
      port.close();
      return;
    }

    const { isPartial, start, end } = parsed;
    const contentLength = end - start + 1;
    const headers = {
      'Content-Type': this.meta.mimeType || 'video/mp4',
      'Accept-Ranges': 'bytes',
      'Content-Length': String(contentLength),
      'Cache-Control': 'no-store',
    };

    if (isPartial) {
      headers['Content-Range'] = `bytes ${start}-${end}/${this.meta.size}`;
    }

    port.postMessage({
      type: 'headers',
      ok: true,
      status: isPartial ? 206 : 200,
      headers,
    });

    if (method === 'HEAD') {
      port.close();
      return;
    }

    let aborted = false;
    port.onmessage = (evt) => {
      if (evt.data && evt.data.type === 'abort') {
        aborted = true;
      }
    };

    const firstBlock = Math.floor(start / BLOCK_SIZE);
    const lastBlock = Math.floor(end / BLOCK_SIZE);

    // Detect true seek jump (>16 blocks = 4 MB) and cancel obsolete prefetches on host
    if (Math.abs(firstBlock - this.lastActiveBlock) > 16) {
      for (const [bIdx, entry] of this.pending.entries()) {
        if (entry.priority === 'prefetch') {
          this.pending.delete(bIdx);
          entry.reject(new Error('Prefetch cancelled on seek'));
        }
      }
      this.sendControl({
        type: 'cancel-prefetch',
        fileToken: this.meta.fileToken,
      });
    }
    this.lastActiveBlock = firstBlock;

    // Request all blocks needed for this range immediately in parallel batch
    const neededNow = [];
    for (let b = firstBlock; b <= lastBlock; b++) {
      if (!this.cache.has(b) && !this.pending.has(b)) {
        neededNow.push(b);
      }
    }
    if (neededNow.length > 0) {
      // Register pending promises first so getBlock() deduplicates them
      for (const b of neededNow) {
        let resolveFn;
        let rejectFn;
        const promise = new Promise((resolve, reject) => {
          resolveFn = resolve;
          rejectFn = reject;
        });
        promise.catch(() => {});
        this.pending.set(b, {
          promise,
          resolve: resolveFn,
          reject: rejectFn,
          priority: 'urgent',
          requestedAt: performance.now(),
        });
      }
      this.sendControl({
        type: 'req-blocks',
        fileToken: this.meta.fileToken,
        blocks: neededNow,
        priority: 'urgent',
      });
    }

    // Trigger background prefetch right after this range
    this.prefetchFrom(lastBlock + 1);

    try {
      for (let b = firstBlock; b <= lastBlock; b++) {
        if (aborted) break;
        const blockBytes = await this.getBlock(b, 'urgent');
        if (aborted) break;

        const blockStartByte = b * BLOCK_SIZE;
        const sliceStart = Math.max(0, start - blockStartByte);
        const sliceEnd = Math.min(blockBytes.byteLength, end - blockStartByte + 1);

        // Copy slice into a transferable ArrayBuffer for zero-copy postMessage to SW
        const out = new Uint8Array(sliceEnd - sliceStart);
        out.set(blockBytes.subarray(sliceStart, sliceEnd));
        port.postMessage({ type: 'chunk', data: out.buffer }, [out.buffer]);
      }

      if (!aborted) {
        port.postMessage({ type: 'end' });
      }
    } catch (err) {
      if (!aborted) {
        port.postMessage({ type: 'error', message: err.message || 'Transfer failed' });
      }
    } finally {
      try {
        port.close();
      } catch {
        // ignore
      }
    }
  }
}
