/**
 * SyncEngine: coordinates play/pause/seek/rate, RTT compensation,
 * gentle drift correction, and peer-buffering pause/resume.
 */
export class SyncEngine {
  constructor({ video, role, sendControl, onStatusChange, onAutoplayBlocked, onRateChange }) {
    this.video = video;
    this.role = role; // 'host' | 'guest'
    this.sendControl = sendControl;
    this.onStatusChange = onStatusChange || (() => {});
    this.onAutoplayBlocked = onAutoplayBlocked || (() => {});
    this.onRateChange = onRateChange || (() => {});

    this.mode = 'hybrid'; // 'hybrid' | 'local' | 'live'
    this.enabled = false;
    this.baseRate = 1.0;
    this.seq = 0;
    this.lastRemoteSeq = -1;

    this.rttMs = 0;
    this.driftMs = 0;
    this.suppressUntil = 0;
    this.isApplyingRemote = false;
    this.peerBuffering = false;
    this.pausedForPeerBuffering = false;
    this.localBuffering = false;
    this.lastSyncSummary = 'Idle';

    this._pingTimer = null;
    this._heartbeatTimer = null;
    this._bufferDebounce = null;
  }

  setRole(role) {
    this.role = role;
  }

  setMode(mode) {
    this.mode = mode;
    this.peerBuffering = false;
    this.pausedForPeerBuffering = false;
    this.localBuffering = false;
    if (this.video) {
      this.video.playbackRate = this.baseRate;
    }
  }

  start() {
    if (this.enabled) return;
    this.enabled = true;
    this._pingTimer = setInterval(() => {
      if (this.role === 'host') {
        this.sendControl({ type: 'ping', t: performance.now() });
      }
    }, 3000);

    this._heartbeatTimer = setInterval(() => {
      if (
        this.role === 'host' &&
        (this.mode === 'hybrid' || this.mode === 'local') &&
        this.video.readyState >= 1 &&
        !this.pausedForPeerBuffering
      ) {
        this.sendControl({
          type: 'sync',
          action: 'heartbeat',
          time: this.video.currentTime,
          paused: this.video.paused,
          rate: this.baseRate,
          rttMs: this.rttMs,
          seq: this.seq,
        });
      }
    }, 1500);
  }

  stop() {
    this.enabled = false;
    clearInterval(this._pingTimer);
    clearInterval(this._heartbeatTimer);
    clearTimeout(this._bufferDebounce);
    this._pingTimer = null;
    this._heartbeatTimer = null;
    this.peerBuffering = false;
    this.pausedForPeerBuffering = false;
    this.localBuffering = false;
  }

  resetState() {
    this.seq = 0;
    this.lastRemoteSeq = -1;
    this.baseRate = 1.0;
    this.driftMs = 0;
    this.peerBuffering = false;
    this.pausedForPeerBuffering = false;
    this.localBuffering = false;
    if (this.video) {
      this.video.playbackRate = 1.0;
    }
  }

  // --- Local user actions (triggered from UI controls) ---

  async localPlay() {
    if (this.mode === 'live' && this.role === 'guest') {
      this.sendControl({ type: 'live-cmd', action: 'play' });
      return;
    }
    this.pausedForPeerBuffering = false;
    this._suppress();
    try {
      await this.video.play();
    } catch (err) {
      if (err?.name === 'NotAllowedError') {
        this.onAutoplayBlocked();
      }
      return;
    }
    this._broadcastSync('play');
  }

  localPause() {
    if (this.mode === 'live' && this.role === 'guest') {
      this.sendControl({ type: 'live-cmd', action: 'pause' });
      return;
    }
    this.pausedForPeerBuffering = false;
    this._suppress();
    this.video.pause();
    this._broadcastSync('pause');
  }

  localSeek(targetTime) {
    const clamped = Math.max(0, Math.min(targetTime, Number.isFinite(this.video.duration) ? this.video.duration : targetTime));
    if (this.mode === 'live' && this.role === 'guest') {
      this.sendControl({ type: 'live-cmd', action: 'seek', time: clamped });
      return;
    }
    this._suppress();
    this.video.currentTime = clamped;
    this._broadcastSync('seek');
  }

  localSetRate(rate) {
    const clean = Math.max(0.5, Math.min(2.0, Number(rate) || 1.0));
    if (this.mode === 'live' && this.role === 'guest') {
      this.sendControl({ type: 'live-cmd', action: 'rate', rate: clean });
      return;
    }
    this.baseRate = clean;
    this._suppress();
    this.video.playbackRate = clean;
    this._broadcastSync('rate');
  }

  sendFullSnapshot() {
    if (this.role !== 'host' || this.video.readyState < 1) return;
    if (this.mode === 'live') {
      this.sendControl({
        type: 'live-meta',
        time: this.video.currentTime,
        duration: Number.isFinite(this.video.duration) ? this.video.duration : 0,
        paused: this.video.paused,
        rate: this.baseRate,
      });
      return;
    }
    this._broadcastSync('snapshot');
  }

  notifyLocalWaiting() {
    if (this.mode !== 'hybrid' || this.role !== 'guest' || !this.enabled) return;
    if (this.video.paused || this.isApplyingRemote) return;
    clearTimeout(this._bufferDebounce);
    this._bufferDebounce = setTimeout(() => {
      if (!this.video.paused && this.video.readyState < 3 && !this.localBuffering) {
        this.localBuffering = true;
        this.sendControl({ type: 'peer-buffering', buffering: true });
        this._emitStatus('Buffering...');
      }
    }, 350);
  }

  notifyLocalCanPlay() {
    if (this.mode !== 'hybrid' || this.role !== 'guest') return;
    clearTimeout(this._bufferDebounce);
    if (this.localBuffering) {
      this.localBuffering = false;
      this.sendControl({ type: 'peer-buffering', buffering: false });
      this._emitStatus('Synced');
    }
  }

  // --- Incoming messages from remote peer ---

  async handleControlMessage(msg) {
    if (!msg || !msg.type) return;

    if (msg.type === 'ping') {
      this.sendControl({ type: 'pong', t: msg.t });
      return;
    }

    if (msg.type === 'pong') {
      const sample = Math.max(0, performance.now() - msg.t);
      this.rttMs = this.rttMs === 0 ? sample : this.rttMs * 0.7 + sample * 0.3;
      this._emitStatus();
      return;
    }

    if (msg.type === 'peer-buffering') {
      this.peerBuffering = !!msg.buffering;
      if (this.role === 'host' && this.mode === 'hybrid') {
        if (this.peerBuffering && !this.video.paused) {
          this.pausedForPeerBuffering = true;
          this._suppress();
          this.video.pause();
          this._emitStatus('Waiting for peer to buffer...');
        } else if (!this.peerBuffering && this.pausedForPeerBuffering) {
          this.pausedForPeerBuffering = false;
          this._suppress();
          try {
            await this.video.play();
          } catch {
            // ignore
          }
          this._broadcastSync('play');
          this._emitStatus('Synced');
        }
      }
      return;
    }

    if (msg.type === 'live-cmd' && this.role === 'host' && this.mode === 'live') {
      if (msg.action === 'play') await this.localPlay();
      else if (msg.action === 'pause') this.localPause();
      else if (msg.action === 'seek' && Number.isFinite(msg.time)) this.localSeek(msg.time);
      else if (msg.action === 'rate' && Number.isFinite(msg.rate)) this.localSetRate(msg.rate);
      return;
    }

    if (msg.type === 'sync') {
      if (this.mode !== 'hybrid' && this.mode !== 'local') return;
      if (typeof msg.rttMs === 'number' && this.role === 'guest') {
        this.rttMs = msg.rttMs;
      }
      await this._applyRemoteSync(msg);
    }
  }

  _suppress(ms = 400) {
    this.suppressUntil = performance.now() + ms;
  }

  _broadcastSync(action) {
    if (!this.enabled) return;
    if (this.mode === 'live' && this.role === 'host') {
      this.sendControl({
        type: 'live-meta',
        time: this.video.currentTime || 0,
        duration: Number.isFinite(this.video.duration) ? this.video.duration : 0,
        paused: this.video.paused,
        rate: this.baseRate,
      });
      return;
    }
    this.seq++;
    this.sendControl({
      type: 'sync',
      action,
      time: this.video.currentTime || 0,
      paused: this.video.paused,
      rate: this.baseRate,
      rttMs: this.rttMs,
      seq: this.seq,
    });
  }

  async _applyRemoteSync(msg) {
    const { action, time, paused, rate } = msg;
    const isHeartbeat = action === 'heartbeat';

    if (Number.isFinite(rate) && rate !== this.baseRate) {
      this.baseRate = rate;
      this.onRateChange(rate);
    }

    const oneWaySec = (this.rttMs || 0) / 2000;
    const targetTime = paused ? time : time + oneWaySec * this.baseRate;

    if (this.video.readyState < 1) {
      // Wait for metadata before seeking/playing
      const onLoaded = () => {
        this.video.removeEventListener('loadedmetadata', onLoaded);
        this._applyRemoteSync(msg);
      };
      this.video.addEventListener('loadedmetadata', onLoaded, { once: true });
      return;
    }

    this.isApplyingRemote = true;
    this._suppress(450);

    try {
      const current = this.video.currentTime || 0;
      const drift = current - targetTime; // >0 means local is ahead, <0 means local is behind
      this.driftMs = Math.round(drift * 1000);

      if (isHeartbeat) {
        if (!paused && !this.video.paused && !this.localBuffering) {
          const absDrift = Math.abs(drift);
          if (absDrift > 0.75) {
            this.video.currentTime = Math.max(0, targetTime);
            this.video.playbackRate = this.baseRate;
          } else if (absDrift > 0.15) {
            this.video.playbackRate = this.baseRate * (drift > 0 ? 0.96 : 1.04);
          } else if (absDrift < 0.08 && this.video.playbackRate !== this.baseRate) {
            this.video.playbackRate = this.baseRate;
          }
        } else if (paused && !this.video.paused && !this.peerBuffering) {
          this.video.pause();
          if (Math.abs(drift) > 0.25) {
            this.video.currentTime = Math.max(0, targetTime);
          }
        }
        this._emitStatus();
        return;
      }

      // Explicit action: play / pause / seek / rate / snapshot
      if (action === 'seek' || action === 'snapshot' || Math.abs(drift) > 0.35) {
        this.video.currentTime = Math.max(0, targetTime);
      }

      this.video.playbackRate = this.baseRate;

      if (paused) {
        if (!this.video.paused) {
          this.video.pause();
        }
      } else {
        if (this.video.paused) {
          try {
            await this.video.play();
          } catch (err) {
            if (err?.name === 'NotAllowedError') {
              this.onAutoplayBlocked();
            }
          }
        }
      }

      this._emitStatus('Synced');
    } finally {
      this.isApplyingRemote = false;
    }
  }

  _emitStatus(label) {
    if (label) {
      this.lastSyncSummary = label;
    } else if (this.pausedForPeerBuffering) {
      this.lastSyncSummary = 'Waiting for peer to buffer...';
    } else if (this.localBuffering) {
      this.lastSyncSummary = 'Buffering...';
    } else {
      this.lastSyncSummary = 'Synced';
    }

    this.onStatusChange({
      summary: this.lastSyncSummary,
      rttMs: Math.round(this.rttMs),
      driftMs: this.driftMs,
      peerBuffering: this.peerBuffering,
      localBuffering: this.localBuffering,
    });
  }
}
