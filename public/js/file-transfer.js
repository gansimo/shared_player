import { CHUNK_SIZE, randomToken32 } from './protocol.js';

const READ_SLICE_SIZE = 256 * 1024;    // 256 KB disk reads
const XFER_HEADER_SIZE = 4;            // 4-byte uint32 transferToken
const HIGH_WATER_MARK = 1024 * 1024;   // 1 MB ceiling for fast transfers without starving control
const LOW_WATER_MARK = 256 * 1024;
const ACK_INTERVAL_BYTES = 1024 * 1024; // Receiver ACKs every 1 MB
const MAX_UNACKED_BYTES = 8 * 1024 * 1024; // Sender pauses if >8 MB ahead of receiver disk write

function buildContentDisposition(fileName) {
  const safeAscii = String(fileName || 'download')
    .replace(/["\\\r\n]/g, '_')
    .replace(/[^\x20-\x7E]/g, '_');
  const encoded = encodeURIComponent(fileName || 'download');
  return `attachment; filename="${safeAscii}"; filename*=UTF-8''${encoded}`;
}

/**
 * FileTransferManager: handles full-file P2P uploads & zero-RAM streaming downloads
 * over the dedicated WebRTC 'transfer' DataChannel + Service Worker /p2p-download/.
 */
export class FileTransferManager {
  constructor({
    getTransferChannel,
    sendControl,
    isServiceWorkerReady,
    onStateChange,
    onPeerRequestedFile,
  }) {
    this.getTransferChannel = getTransferChannel;
    this.sendControl = sendControl;
    this.isServiceWorkerReady = isServiceWorkerReady;
    this.onStateChange = onStateChange || (() => {});
    this.onPeerRequestedFile = onPeerRequestedFile || (() => {});

    // Active state: null or object
    // direction: 'send' | 'receive'
    // status: 'offering' | 'incoming' | 'transferring' | 'completed' | 'cancelled' | 'error'
    this.active = null;
    this._ackWaiters = [];
    this._swKeepaliveTimer = null;
    this._statsTimer = null;
  }

  isBusy() {
    return Boolean(
      this.active &&
        (this.active.status === 'offering' ||
          this.active.status === 'incoming' ||
          this.active.status === 'transferring')
    );
  }

  getState() {
    if (!this.active) return null;
    const {
      transferId,
      direction,
      status,
      name,
      size,
      bytesDone,
      bytesPerSec,
      etaSeconds,
      reason,
    } = this.active;
    const percent = size > 0 ? Math.min(100, (bytesDone / size) * 100) : 0;
    return {
      transferId,
      direction,
      status,
      name,
      size,
      bytesDone,
      percent,
      bytesPerSec,
      etaSeconds,
      reason,
    };
  }

  _emit() {
    this.onStateChange(this.getState());
  }

  // --- Initiator (Sender) ---

  offerFile(file, { autoStartForRequest = false } = {}) {
    if (!file) return false;
    if (this.isBusy()) return false;

    const transferId = `${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 8)}`;
    const transferToken = randomToken32();

    this.active = {
      transferId,
      transferToken,
      direction: 'send',
      status: 'offering',
      file,
      name: file.name,
      size: file.size,
      mimeType: file.type || 'application/octet-stream',
      bytesDone: 0,
      ackedBytes: 0,
      bytesWindow: 0,
      lastStatsTime: performance.now(),
      bytesPerSec: 0,
      etaSeconds: 0,
      cancelled: false,
    };

    const ok = this.sendControl({
      type: 'xfer-offer',
      transferId,
      transferToken,
      name: file.name,
      size: file.size,
      mimeType: this.active.mimeType,
      autoAccept: autoStartForRequest,
    });

    if (!ok) {
      this.active = null;
      return false;
    }

    this._emit();
    return true;
  }

  // --- Guest requests the Host's loaded file ---

  requestPeerFile() {
    if (this.isBusy()) return false;
    return this.sendControl({ type: 'xfer-request' });
  }

  // --- Receiver accepts / declines ---

  acceptOffer() {
    if (!this.active || this.active.direction !== 'receive' || this.active.status !== 'incoming') {
      return;
    }

    const xfer = this.active;
    xfer.status = 'transferring';
    xfer.lastStatsTime = performance.now();
    this._startStatsTimer();
    this._emit();

    if (this.isServiceWorkerReady() && xfer.size > 0) {
      // Trigger Service Worker streaming download; wait for SW MessageChannel port before telling sender to start
      xfer.useServiceWorker = true;
      this._startSwKeepalive();
      this._triggerSwDownload(xfer.transferId);
    } else {
      // Fallback: collect in memory Blob (for small files or non-SW contexts)
      xfer.useServiceWorker = false;
      xfer.blobChunks = [];
      this.sendControl({ type: 'xfer-accept', transferId: xfer.transferId });
    }
  }

  declineOffer() {
    if (!this.active || this.active.direction !== 'receive' || this.active.status !== 'incoming') {
      return;
    }
    const id = this.active.transferId;
    this.sendControl({ type: 'xfer-decline', transferId: id });
    this._cleanupActive('cancelled', 'Declined');
  }

  cancel(reason = 'Cancelled') {
    if (!this.active) return;
    const id = this.active.transferId;
    const wasActive = this.isBusy();
    this.active.cancelled = true;
    this._wakeAckWaiters();

    if (wasActive) {
      this.sendControl({ type: 'xfer-cancel', transferId: id, reason });
    }

    if (this.active.swPort) {
      try {
        this.active.swPort.postMessage({ type: 'error', message: reason });
        this.active.swPort.close();
      } catch {
        // ignore
      }
      this.active.swPort = null;
    }

    this._cleanupActive('cancelled', reason);
  }

  reset() {
    if (this.active) {
      this.active.cancelled = true;
      this._wakeAckWaiters();
      if (this.active.swPort) {
        try {
          this.active.swPort.postMessage({ type: 'error', message: 'Transfer reset' });
          this.active.swPort.close();
        } catch {
          // ignore
        }
      }
    }
    this._stopTimers();
    this.active = null;
    this._emit();
  }

  // --- Incoming Control Messages ---

  handleControlMessage(msg) {
    if (!msg || !msg.type) return false;

    switch (msg.type) {
      case 'xfer-request':
        this.onPeerRequestedFile();
        return true;

      case 'xfer-offer': {
        if (this.isBusy()) {
          this.sendControl({
            type: 'xfer-decline',
            transferId: msg.transferId,
            reason: 'Peer is already transferring a file',
          });
          return true;
        }
        this.active = {
          transferId: msg.transferId,
          transferToken: msg.transferToken >>> 0,
          direction: 'receive',
          status: 'incoming',
          name: msg.name || 'shared-file',
          size: Number(msg.size) || 0,
          mimeType: msg.mimeType || 'application/octet-stream',
          bytesDone: 0,
          lastAckedBytes: 0,
          bytesWindow: 0,
          lastStatsTime: performance.now(),
          bytesPerSec: 0,
          etaSeconds: 0,
          cancelled: false,
          useServiceWorker: false,
          swPort: null,
          blobChunks: null,
        };
        this._emit();
        if (msg.autoAccept) {
          this.acceptOffer();
        }
        return true;
      }

      case 'xfer-accept': {
        if (
          this.active &&
          this.active.direction === 'send' &&
          this.active.transferId === msg.transferId &&
          this.active.status === 'offering'
        ) {
          this.active.status = 'transferring';
          this.active.lastStatsTime = performance.now();
          this._startStatsTimer();
          this._emit();
          this._pumpSend(this.active);
        }
        return true;
      }

      case 'xfer-decline': {
        if (this.active && this.active.transferId === msg.transferId) {
          this._cleanupActive('cancelled', msg.reason || 'Friend declined the file');
        }
        return true;
      }

      case 'xfer-ack': {
        if (
          this.active &&
          this.active.direction === 'send' &&
          this.active.transferId === msg.transferId
        ) {
          this.active.ackedBytes = Math.max(this.active.ackedBytes, Number(msg.receivedBytes) || 0);
          this._wakeAckWaiters();
        }
        return true;
      }

      case 'xfer-complete': {
        if (
          this.active &&
          this.active.direction === 'send' &&
          this.active.transferId === msg.transferId
        ) {
          this.active.bytesDone = this.active.size;
          this._cleanupActive('completed');
        }
        return true;
      }

      case 'xfer-cancel': {
        if (this.active && this.active.transferId === msg.transferId) {
          this.active.cancelled = true;
          this._wakeAckWaiters();
          if (this.active.swPort) {
            try {
              this.active.swPort.postMessage({ type: 'error', message: msg.reason || 'Cancelled by peer' });
              this.active.swPort.close();
            } catch {
              // ignore
            }
            this.active.swPort = null;
          }
          this._cleanupActive('cancelled', msg.reason || 'Cancelled by peer');
        }
        return true;
      }

      default:
        return false;
    }
  }

  // --- Service Worker Download Request Bridge ---

  handleServiceWorkerDownload({ transferId, method }, port) {
    const xfer = this.active;
    if (
      !xfer ||
      xfer.direction !== 'receive' ||
      xfer.transferId !== transferId ||
      xfer.status !== 'transferring'
    ) {
      port.postMessage({ type: 'headers', ok: false, status: 404, message: 'Transfer not found' });
      port.close();
      return;
    }

    const headers = {
      'Content-Type': 'application/octet-stream',
      'Content-Disposition': buildContentDisposition(xfer.name),
      'Content-Length': String(xfer.size),
      'Cache-Control': 'no-store',
    };

    port.postMessage({ type: 'headers', ok: true, status: 200, headers });

    if (method === 'HEAD') {
      port.close();
      return;
    }

    xfer.swPort = port;
    port.onmessage = (evt) => {
      if (evt.data && evt.data.type === 'abort') {
        if (this.active === xfer && xfer.status === 'transferring') {
          this.cancel('Download cancelled in browser');
        }
      }
    };

    // Now that the browser's disk download stream is open, tell sender to start streaming!
    this.sendControl({ type: 'xfer-accept', transferId: xfer.transferId });
  }

  _triggerSwDownload(transferId) {
    const iframe = document.createElement('iframe');
    iframe.style.display = 'none';
    iframe.src = `/p2p-download/${encodeURIComponent(transferId)}`;
    document.body.appendChild(iframe);
    setTimeout(() => {
      try {
        iframe.remove();
      } catch {
        // ignore
      }
    }, 30000);
  }

  // --- Incoming Binary Chunk on 'transfer' DataChannel ---

  handleBinaryChunk(arrayBuffer) {
    const xfer = this.active;
    if (!xfer || xfer.direction !== 'receive' || xfer.status !== 'transferring' || xfer.cancelled) {
      return;
    }
    if (!(arrayBuffer instanceof ArrayBuffer) || arrayBuffer.byteLength <= XFER_HEADER_SIZE) {
      return;
    }

    const view = new DataView(arrayBuffer);
    const token = view.getUint32(0, false);
    if (token !== xfer.transferToken) return;

    const payloadLen = arrayBuffer.byteLength - XFER_HEADER_SIZE;
    const payload = new Uint8Array(arrayBuffer, XFER_HEADER_SIZE, payloadLen);

    if (xfer.useServiceWorker) {
      if (!xfer.swPort) return;
      // Transfer a clean ArrayBuffer slice to the Service Worker without copying twice
      const out = new Uint8Array(payloadLen);
      out.set(payload);
      try {
        xfer.swPort.postMessage({ type: 'chunk', data: out.buffer }, [out.buffer]);
      } catch {
        this.cancel('Browser download stream closed');
        return;
      }
    } else if (xfer.blobChunks) {
      const copy = new Uint8Array(payloadLen);
      copy.set(payload);
      xfer.blobChunks.push(copy);
    }

    xfer.bytesDone += payloadLen;
    xfer.bytesWindow += payloadLen;

    // Periodic ACK for sender flow control
    if (xfer.bytesDone - xfer.lastAckedBytes >= ACK_INTERVAL_BYTES) {
      xfer.lastAckedBytes = xfer.bytesDone;
      this.sendControl({
        type: 'xfer-ack',
        transferId: xfer.transferId,
        receivedBytes: xfer.bytesDone,
      });
    }

    // Completed!
    if (xfer.bytesDone >= xfer.size) {
      if (xfer.useServiceWorker && xfer.swPort) {
        try {
          xfer.swPort.postMessage({ type: 'end' });
          xfer.swPort.close();
        } catch {
          // ignore
        }
        xfer.swPort = null;
      } else if (xfer.blobChunks) {
        const blob = new Blob(xfer.blobChunks, { type: xfer.mimeType });
        const url = URL.createObjectURL(blob);
        const a = document.createElement('a');
        a.href = url;
        a.download = xfer.name;
        document.body.appendChild(a);
        a.click();
        a.remove();
        setTimeout(() => URL.revokeObjectURL(url), 10000);
        xfer.blobChunks = null;
      }

      this.sendControl({
        type: 'xfer-complete',
        transferId: xfer.transferId,
      });
      this._cleanupActive('completed');
    }
  }

  // --- Sender Pump with Dual Flow Control ---

  async _waitForDcDrain(dc, xfer) {
    if (dc.bufferedAmountLowThreshold !== LOW_WATER_MARK) {
      dc.bufferedAmountLowThreshold = LOW_WATER_MARK;
    }
    while (!xfer.cancelled && this.active === xfer && dc.readyState === 'open' && dc.bufferedAmount > HIGH_WATER_MARK) {
      const ok = await new Promise((resolve) => {
        let done = false;
        const finish = (v) => {
          if (done) return;
          done = true;
          dc.removeEventListener('bufferedamountlow', onLow);
          dc.removeEventListener('close', onClose);
          clearTimeout(timer);
          resolve(v);
        };
        const onLow = () => finish(!xfer.cancelled && dc.readyState === 'open');
        const onClose = () => finish(false);
        dc.addEventListener('bufferedamountlow', onLow);
        dc.addEventListener('close', onClose);
        if (dc.bufferedAmount <= LOW_WATER_MARK) {
          finish(!xfer.cancelled && dc.readyState === 'open');
          return;
        }
        const timer = setTimeout(() => finish(!xfer.cancelled && dc.readyState === 'open'), 250);
      });
      if (!ok) return false;
    }
    return !xfer.cancelled && this.active === xfer && dc.readyState === 'open';
  }

  async _waitForAckWindow(xfer) {
    while (
      !xfer.cancelled &&
      this.active === xfer &&
      xfer.bytesDone - xfer.ackedBytes > MAX_UNACKED_BYTES
    ) {
      await new Promise((resolve) => {
        const timer = setTimeout(resolve, 150);
        this._ackWaiters.push(() => {
          clearTimeout(timer);
          resolve();
        });
      });
    }
    return !xfer.cancelled && this.active === xfer;
  }

  _wakeAckWaiters() {
    while (this._ackWaiters.length > 0) {
      const fn = this._ackWaiters.shift();
      try {
        fn();
      } catch {
        // ignore
      }
    }
  }

  async _pumpSend(xfer) {
    const dc = this.getTransferChannel();
    if (!dc || dc.readyState !== 'open') {
      this._cleanupActive('error', 'Transfer channel not open');
      return;
    }

    const file = xfer.file;
    let offset = 0;

    try {
      while (offset < file.size) {
        if (xfer.cancelled || this.active !== xfer) return;
        if (dc.readyState !== 'open') {
          this._cleanupActive('error', 'Connection lost during transfer');
          return;
        }

        const sliceEnd = Math.min(file.size, offset + READ_SLICE_SIZE);
        const arrayBuf = await file.slice(offset, sliceEnd).arrayBuffer();
        const sliceBytes = new Uint8Array(arrayBuf);

        for (let pos = 0; pos < sliceBytes.byteLength; pos += CHUNK_SIZE) {
          if (xfer.cancelled || this.active !== xfer) return;
          if (dc.readyState !== 'open') {
            this._cleanupActive('error', 'Connection lost during transfer');
            return;
          }

          if (dc.bufferedAmount > HIGH_WATER_MARK) {
            const drained = await this._waitForDcDrain(dc, xfer);
            if (!drained) return;
          }

          if (xfer.bytesDone - xfer.ackedBytes > MAX_UNACKED_BYTES) {
            const ok = await this._waitForAckWindow(xfer);
            if (!ok) return;
          }

          const endPos = Math.min(sliceBytes.byteLength, pos + CHUNK_SIZE);
          const chunk = sliceBytes.subarray(pos, endPos);

          const packet = new ArrayBuffer(XFER_HEADER_SIZE + chunk.byteLength);
          new DataView(packet).setUint32(0, xfer.transferToken >>> 0, false);
          new Uint8Array(packet, XFER_HEADER_SIZE).set(chunk);

          dc.send(packet);
          xfer.bytesDone += chunk.byteLength;
          xfer.bytesWindow += chunk.byteLength;
        }

        offset = sliceEnd;
      }

      // Edge case: 0-byte file
      if (file.size === 0) {
        this._cleanupActive('completed');
      }
    } catch (err) {
      if (!xfer.cancelled && this.active === xfer) {
        this._cleanupActive('error', err.message || 'File read error');
      }
    }
  }

  // --- Timers & Cleanup ---

  _startStatsTimer() {
    clearInterval(this._statsTimer);
    this._statsTimer = setInterval(() => {
      const xfer = this.active;
      if (!xfer || xfer.status !== 'transferring') return;
      const now = performance.now();
      const dt = (now - xfer.lastStatsTime) / 1000;
      if (dt > 0) {
        const inst = xfer.bytesWindow / dt;
        xfer.bytesPerSec = xfer.bytesPerSec === 0 ? inst : xfer.bytesPerSec * 0.6 + inst * 0.4;
        xfer.bytesWindow = 0;
        xfer.lastStatsTime = now;
        const remaining = Math.max(0, xfer.size - xfer.bytesDone);
        xfer.etaSeconds = xfer.bytesPerSec > 100 ? remaining / xfer.bytesPerSec : 0;
      }
      this._emit();
    }, 400);
  }

  _startSwKeepalive() {
    clearInterval(this._swKeepaliveTimer);
    this._swKeepaliveTimer = setInterval(() => {
      if (navigator.serviceWorker?.controller) {
        const ch = new MessageChannel();
        navigator.serviceWorker.controller.postMessage({ type: 'sw-ping' }, [ch.port2]);
      }
    }, 15000);
  }

  _stopTimers() {
    clearInterval(this._statsTimer);
    clearInterval(this._swKeepaliveTimer);
    this._statsTimer = null;
    this._swKeepaliveTimer = null;
  }

  _cleanupActive(finalStatus, reason = '') {
    this._stopTimers();
    if (!this.active) return;
    this.active.status = finalStatus;
    this.active.reason = reason;
    this._emit();
    // Keep completed/cancelled state briefly for UI notification, then clear reference
    const finished = this.active;
    setTimeout(() => {
      if (this.active === finished) {
        this.active = null;
      }
    }, 100);
  }
}
