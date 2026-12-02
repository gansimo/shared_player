/**
 * RTCClient: manages resilient WebSocket signaling (with auto-reconnect and
 * room reclaim across Wi-Fi/hotspot switches), WebRTC Perfect Negotiation,
 * separate control & binary media DataChannels, zero-renegotiation video/audio
 * call track toggling, and optional Live Stream tracks.
 */
export class RTCClient {
  constructor({
    onSignalState,
    onRoomCreated,
    onRoomJoined,
    onRoomRejoined,
    onPeerJoined,
    onPeerDisconnected,
    onPeerRejoined,
    onPeerLeft,
    onError,
    onConnectionState,
    onControlMessage,
    onBinaryChunk,
    onTransferChunk,
    onDataChannelsReady,
    onRemoteCallStream,
    onRemoteMovieStream,
  }) {
    this.callbacks = {
      onSignalState: onSignalState || (() => {}),
      onRoomCreated: onRoomCreated || (() => {}),
      onRoomJoined: onRoomJoined || (() => {}),
      onRoomRejoined: onRoomRejoined || (() => {}),
      onPeerJoined: onPeerJoined || (() => {}),
      onPeerDisconnected: onPeerDisconnected || (() => {}),
      onPeerRejoined: onPeerRejoined || (() => {}),
      onPeerLeft: onPeerLeft || (() => {}),
      onError: onError || (() => {}),
      onConnectionState: onConnectionState || (() => {}),
      onControlMessage: onControlMessage || (() => {}),
      onBinaryChunk: onBinaryChunk || (() => {}),
      onTransferChunk: onTransferChunk || (() => {}),
      onDataChannelsReady: onDataChannelsReady || (() => {}),
      onRemoteCallStream: onRemoteCallStream || (() => {}),
      onRemoteMovieStream: onRemoteMovieStream || (() => {}),
    };

    this.clientId = this._getOrCreateClientId();
    this.ws = null;
    this.pc = null;
    this.role = null; // 'host' | 'guest'
    this.roomCode = null;
    this.iceServers = [{ urls: 'stun:stun.l.google.com:19302' }];

    this.controlChannel = null;
    this.mediaChannel = null;
    this.transferChannel = null;

    // Auto-reconnect state
    this.shouldReconnect = true;
    this.wsReconnectAttempt = 0;
    this.wsReconnectTimer = null;
    this.pendingWsQueue = [];
    this.disconnectRecoveryTimer = null;
    this.failedRecoveryTimer = null;

    // Perfect negotiation state
    this.makingOffer = false;
    this.ignoreOffer = false;
    this.isSettingRemoteAnswerPending = false;
    this.pendingIceCandidates = [];

    // Dedicated call transceivers & local tracks
    this.callAudioTransceiver = null;
    this.callVideoTransceiver = null;
    this.localAudioTrack = null;
    this.localVideoTrack = null;
    this.localCallStream = new MediaStream();
    this.remoteCallStream = new MediaStream();

    // Live movie stream (Scenario 1 fallback)
    this.movieSenders = [];
    this.remoteMovieStream = new MediaStream();

    this._channelsReadyEmitted = false;
    this._bindNetworkEvents();
  }

  _getOrCreateClientId() {
    try {
      const existing = sessionStorage.getItem('syncwatch_client_id');
      if (existing) return existing;
      const fresh =
        crypto.randomUUID?.() ||
        `${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 10)}`;
      sessionStorage.setItem('syncwatch_client_id', fresh);
      return fresh;
    } catch {
      return `${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 10)}`;
    }
  }

  _bindNetworkEvents() {
    window.addEventListener('online', () => {
      this._handleNetworkChange('online');
    });

    const conn = navigator.connection || navigator.mozConnection || navigator.webkitConnection;
    if (conn && typeof conn.addEventListener === 'function') {
      conn.addEventListener('change', () => {
        this._handleNetworkChange('network-change');
      });
    }
  }

  _handleNetworkChange() {
    if (!this.shouldReconnect) return;

    // If WS is closed/closing, reconnect immediately without waiting for backoff timer
    if (!this.ws || this.ws.readyState === WebSocket.CLOSED || this.ws.readyState === WebSocket.CLOSING) {
      clearTimeout(this.wsReconnectTimer);
      this.wsReconnectAttempt = 0;
      this._connectWs().catch(() => {});
      return;
    }

    // If WS looks open but network interface changed (e.g. Wi-Fi -> hotspot),
    // verify P2P health and trigger recovery if P2P degraded.
    if (this.roomCode && this.pc) {
      const state = this.pc.connectionState;
      if (state === 'disconnected' || state === 'failed') {
        this._triggerPeerReset();
      }
    }
  }

  async init() {
    await this._refreshIceConfig();
    await this._connectWs();
  }

  async _refreshIceConfig() {
    try {
      const res = await fetch('/api/ice-config', { cache: 'no-store' });
      if (res.ok) {
        const data = await res.json();
        if (Array.isArray(data.iceServers) && data.iceServers.length > 0) {
          this.iceServers = data.iceServers;
        }
      }
    } catch {
      // keep existing STUN/TURN config
    }
  }

  _connectWs() {
    return new Promise((resolve, reject) => {
      if (this.ws && this.ws.readyState === WebSocket.OPEN) {
        resolve();
        return;
      }

      const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
      const wsUrl = `${proto}//${location.host}/ws`;
      const ws = new WebSocket(wsUrl);
      this.ws = ws;

      let settled = false;

      ws.addEventListener('open', () => {
        this.wsReconnectAttempt = 0;
        clearTimeout(this.wsReconnectTimer);
        this.callbacks.onSignalState('connected');

        // Reclaim room automatically if we were already in one
        if (this.roomCode && this.role) {
          this._sendWs({
            type: 'rejoin-room',
            roomCode: this.roomCode,
            role: this.role,
            clientId: this.clientId,
          });
        } else {
          // Flush any queued messages from initial lobby action
          while (this.pendingWsQueue.length > 0) {
            const payload = this.pendingWsQueue.shift();
            this._sendWs(payload);
          }
        }

        if (!settled) {
          settled = true;
          resolve();
        }
      });

      ws.addEventListener('close', () => {
        if (this.ws !== ws) return;
        this.callbacks.onSignalState('disconnected');
        if (!settled) {
          settled = true;
          reject(new Error('Signaling connection closed'));
        }
        this._scheduleWsReconnect();
      });

      ws.addEventListener('error', () => {
        if (this.ws !== ws) return;
        if (!settled) {
          settled = true;
          reject(new Error('Signaling connection error'));
        }
      });

      ws.addEventListener('message', (event) => {
        if (this.ws !== ws) return;
        let msg;
        try {
          msg = JSON.parse(event.data);
        } catch {
          return;
        }
        this._handleWsMessage(msg);
      });
    });
  }

  _scheduleWsReconnect() {
    if (!this.shouldReconnect) return;
    clearTimeout(this.wsReconnectTimer);
    const delays = [1000, 1500, 2500, 3500, 5000];
    const delay = delays[Math.min(this.wsReconnectAttempt, delays.length - 1)];
    this.wsReconnectAttempt++;
    this.callbacks.onSignalState('reconnecting');
    this.wsReconnectTimer = setTimeout(() => {
      if (!this.shouldReconnect) return;
      this._connectWs().catch(() => {});
    }, delay);
  }

  _sendWs(payload) {
    if (this.ws && this.ws.readyState === WebSocket.OPEN) {
      this.ws.send(JSON.stringify(payload));
      return true;
    }
    return false;
  }

  createRoom(customCode = '') {
    const payload = { type: 'create-room', roomCode: customCode, clientId: this.clientId };
    if (!this._sendWs(payload)) {
      this.pendingWsQueue = [payload];
      this._connectWs().catch(() => {});
    }
  }

  joinRoom(roomCode) {
    const payload = { type: 'join-room', roomCode, clientId: this.clientId };
    if (!this._sendWs(payload)) {
      this.pendingWsQueue = [payload];
      this._connectWs().catch(() => {});
    }
  }

  leaveRoom() {
    this._sendWs({ type: 'leave-room' });
    this._teardownPeer();
    this.stopLocalCallTracks();
    this.role = null;
    this.roomCode = null;
  }

  isPeerHealthy() {
    return (
      this.pc &&
      this.pc.connectionState === 'connected' &&
      this.controlChannel?.readyState === 'open' &&
      this.mediaChannel?.readyState === 'open'
    );
  }

  _handleWsMessage(msg) {
    switch (msg.type) {
      case 'room-created':
        this.role = 'host';
        this.roomCode = msg.roomCode;
        this.callbacks.onRoomCreated(msg.roomCode);
        break;

      case 'room-joined':
        this.role = 'guest';
        this.roomCode = msg.roomCode;
        this._createPeerConnection();
        this.callbacks.onRoomJoined(msg.roomCode, { peerOnline: msg.peerOnline !== false });
        break;

      case 'room-rejoined':
        this.role = msg.role;
        this.roomCode = msg.roomCode;
        this.callbacks.onRoomRejoined(msg.roomCode, { peerOnline: !!msg.peerOnline });
        // If peer is online and WebRTC is NOT healthy (e.g. after IP/Wi-Fi switch),
        // coordinate a clean PeerConnection rebuild on both sides.
        if (msg.peerOnline && !this.isPeerHealthy()) {
          if (this.role === 'host') {
            this._sendWs({ type: 'signal', data: { resetPeer: true } });
            this._createPeerConnection();
          } else {
            this._createPeerConnection();
            this._sendWs({ type: 'signal', data: { resetPeer: true } });
          }
        }
        break;

      case 'peer-joined':
        this._createPeerConnection();
        this.callbacks.onPeerJoined();
        break;

      case 'peer-rejoined':
        this.callbacks.onPeerRejoined();
        break;

      case 'peer-disconnected':
        // Peer lost signaling (network drop / Wi-Fi switch). Don't panic-wipe healthy P2P yet;
        // let WebRTC recovery watchdog handle it if P2P also dropped.
        this.callbacks.onPeerDisconnected();
        break;

      case 'peer-left':
        this._teardownPeer();
        this.callbacks.onPeerLeft();
        break;

      case 'signal':
        this._handleSignal(msg.data);
        break;

      case 'error':
        this.callbacks.onError(msg.message || 'Room error', msg.code);
        break;

      default:
        break;
    }
  }

  _triggerPeerReset() {
    if (!this.roomCode || !this.role) return;
    if (this.ws && this.ws.readyState === WebSocket.OPEN) {
      this._sendWs({ type: 'signal', data: { resetPeer: true } });
      this._createPeerConnection();
    } else {
      // If WS is also dead, reconnecting WS will send rejoin-room and rebuild PC
      this._connectWs().catch(() => {});
    }
  }

  _createPeerConnection() {
    this._teardownPeer();

    const pc = new RTCPeerConnection({
      iceServers: this.iceServers,
      bundlePolicy: 'max-bundle',
    });
    this.pc = pc;
    this.pendingIceCandidates = [];
    this.makingOffer = false;
    this.ignoreOffer = false;
    this.isSettingRemoteAnswerPending = false;
    this._channelsReadyEmitted = false;
    this.remoteCallStream = new MediaStream();
    this.remoteMovieStream = new MediaStream();

    pc.onicecandidate = ({ candidate }) => {
      if (this.pc !== pc) return;
      if (candidate) {
        this._sendWs({ type: 'signal', data: { candidate } });
      }
    };

    pc.onconnectionstatechange = () => {
      if (this.pc !== pc) return;
      const state = pc.connectionState;
      this.callbacks.onConnectionState(state);

      if (state === 'connected') {
        clearTimeout(this.disconnectRecoveryTimer);
        clearTimeout(this.failedRecoveryTimer);
      } else if (state === 'disconnected') {
        clearTimeout(this.disconnectRecoveryTimer);
        // Wait 3.5s for transient Wi-Fi blip; if still disconnected, restart ICE or rebuild PC
        this.disconnectRecoveryTimer = setTimeout(() => {
          if (this.pc !== pc) return;
          if (pc.connectionState === 'disconnected') {
            if (this.role === 'host') {
              try {
                pc.restartIce();
              } catch {
                this._triggerPeerReset();
              }
            }
            // If still not recovered 4.5s later, do a full peer reset
            clearTimeout(this.failedRecoveryTimer);
            this.failedRecoveryTimer = setTimeout(() => {
              if (this.pc === pc && pc.connectionState !== 'connected') {
                this._triggerPeerReset();
              }
            }, 4500);
          }
        }, 3500);
      } else if (state === 'failed') {
        clearTimeout(this.disconnectRecoveryTimer);
        clearTimeout(this.failedRecoveryTimer);
        if (this.role === 'host') {
          this._triggerPeerReset();
        } else {
          // Guest gives host 2s to reset first, then requests reset if still failed
          this.failedRecoveryTimer = setTimeout(() => {
            if (this.pc === pc && pc.connectionState === 'failed') {
              this._triggerPeerReset();
            }
          }, 2000);
        }
      }
    };

    pc.oniceconnectionstatechange = () => {
      if (this.pc !== pc) return;
      if (pc.iceConnectionState === 'failed' && this.role === 'host') {
        try {
          pc.restartIce();
        } catch {
          // handled by connectionStatechange
        }
      }
    };

    pc.onnegotiationneeded = async () => {
      if (this.pc !== pc) return;
      try {
        this.makingOffer = true;
        await pc.setLocalDescription();
        this._sendWs({ type: 'signal', data: { description: pc.localDescription } });
      } catch (err) {
        console.error('Negotiation error:', err);
      } finally {
        this.makingOffer = false;
      }
    };

    pc.ontrack = (event) => {
      if (this.pc !== pc) return;
      const { track, transceiver } = event;

      // First audio and first video transceivers are reserved for the video call
      if (
        transceiver === this.callAudioTransceiver ||
        (!this.callAudioTransceiver && track.kind === 'audio')
      ) {
        this.callAudioTransceiver = transceiver;
        this._replaceTrackInStream(this.remoteCallStream, track);
        this.callbacks.onRemoteCallStream(this.remoteCallStream);
        return;
      }

      if (
        transceiver === this.callVideoTransceiver ||
        (!this.callVideoTransceiver && track.kind === 'video')
      ) {
        this.callVideoTransceiver = transceiver;
        this._replaceTrackInStream(this.remoteCallStream, track);
        this.callbacks.onRemoteCallStream(this.remoteCallStream);
        return;
      }

      // Any additional tracks are the Live Movie Stream (Scenario 1 mode)
      this._replaceTrackInStream(this.remoteMovieStream, track);
      this.callbacks.onRemoteMovieStream(this.remoteMovieStream);
    };

    pc.ondatachannel = (event) => {
      if (this.pc !== pc) return;
      this._wireDataChannel(event.channel);
    };

    if (this.role === 'host') {
      // Reserve transceivers 0 (call audio) and 1 (call video) up front
      this.callAudioTransceiver = pc.addTransceiver('audio', { direction: 'sendrecv' });
      this.callVideoTransceiver = pc.addTransceiver('video', { direction: 'sendrecv' });

      // Attach any already-enabled local call tracks
      if (this.localAudioTrack && this.localAudioTrack.readyState === 'live') {
        this.callAudioTransceiver.sender.replaceTrack(this.localAudioTrack).catch(() => {});
      }
      if (this.localVideoTrack && this.localVideoTrack.readyState === 'live') {
        this.callVideoTransceiver.sender.replaceTrack(this.localVideoTrack).catch(() => {});
      }

      // Create dedicated control (ordered), media (unordered, reliable), and transfer (ordered, reliable) DataChannels
      const ctrl = pc.createDataChannel('control', { ordered: true });
      const media = pc.createDataChannel('media', { ordered: false });
      const transfer = pc.createDataChannel('transfer', { ordered: true });
      this._wireDataChannel(ctrl);
      this._wireDataChannel(media);
      this._wireDataChannel(transfer);
    }
  }

  _replaceTrackInStream(stream, newTrack) {
    for (const existing of stream.getTracks()) {
      if (existing.kind === newTrack.kind && existing.id !== newTrack.id) {
        stream.removeTrack(existing);
      }
    }
    if (!stream.getTracks().some((t) => t.id === newTrack.id)) {
      stream.addTrack(newTrack);
    }
  }

  _wireDataChannel(dc) {
    if (dc.label === 'control') {
      this.controlChannel = dc;
      dc.onopen = () => this._checkChannelsReady();
      dc.onmessage = (event) => {
        if (typeof event.data !== 'string') return;
        try {
          const msg = JSON.parse(event.data);
          this.callbacks.onControlMessage(msg);
        } catch {
          // ignore
        }
      };
    } else if (dc.label === 'media') {
      this.mediaChannel = dc;
      dc.binaryType = 'arraybuffer';
      dc.bufferedAmountLowThreshold = 256 * 1024;
      dc.onopen = () => this._checkChannelsReady();
      dc.onmessage = (event) => {
        if (event.data instanceof ArrayBuffer) {
          this.callbacks.onBinaryChunk(event.data);
        } else if (event.data instanceof Blob) {
          event.data.arrayBuffer().then((buf) => this.callbacks.onBinaryChunk(buf));
        }
      };
    } else if (dc.label === 'transfer') {
      this.transferChannel = dc;
      dc.binaryType = 'arraybuffer';
      dc.bufferedAmountLowThreshold = 256 * 1024;
      dc.onopen = () => this._checkChannelsReady();
      dc.onmessage = (event) => {
        if (event.data instanceof ArrayBuffer) {
          this.callbacks.onTransferChunk(event.data);
        } else if (event.data instanceof Blob) {
          event.data.arrayBuffer().then((buf) => this.callbacks.onTransferChunk(buf));
        }
      };
    }
  }

  _checkChannelsReady() {
    if (
      !this._channelsReadyEmitted &&
      this.controlChannel?.readyState === 'open' &&
      this.mediaChannel?.readyState === 'open' &&
      this.transferChannel?.readyState === 'open'
    ) {
      this._channelsReadyEmitted = true;
      this.callbacks.onDataChannelsReady();
    }
  }

  async _handleSignal(data) {
    if (!data) return;

    if (data.resetPeer) {
      this._createPeerConnection();
      return;
    }

    if (!this.pc) {
      this._createPeerConnection();
    }
    const pc = this.pc;
    const polite = this.role === 'guest';

    try {
      if (data.description) {
        const description = data.description;
        const readyForOffer =
          !this.makingOffer &&
          (pc.signalingState === 'stable' || this.isSettingRemoteAnswerPending);
        const offerCollision = description.type === 'offer' && !readyForOffer;

        this.ignoreOffer = !polite && offerCollision;
        if (this.ignoreOffer) return;

        this.isSettingRemoteAnswerPending = description.type === 'answer';
        await pc.setRemoteDescription(description);
        this.isSettingRemoteAnswerPending = false;

        // Flush any queued ICE candidates
        while (this.pendingIceCandidates.length > 0) {
          const cand = this.pendingIceCandidates.shift();
          try {
            await pc.addIceCandidate(cand);
          } catch {
            // ignore
          }
        }

        if (description.type === 'offer') {
          // Ensure guest's call transceivers are identified and bidirectional
          if (!this.callAudioTransceiver) {
            this.callAudioTransceiver =
              pc.getTransceivers().find((t) => t.receiver.track?.kind === 'audio') || null;
          }
          if (!this.callVideoTransceiver) {
            this.callVideoTransceiver =
              pc.getTransceivers().find((t) => t.receiver.track?.kind === 'video') || null;
          }
          if (this.callAudioTransceiver) {
            this.callAudioTransceiver.direction = 'sendrecv';
            if (this.localAudioTrack && this.localAudioTrack.readyState === 'live') {
              await this.callAudioTransceiver.sender.replaceTrack(this.localAudioTrack);
            }
          }
          if (this.callVideoTransceiver) {
            this.callVideoTransceiver.direction = 'sendrecv';
            if (this.localVideoTrack && this.localVideoTrack.readyState === 'live') {
              await this.callVideoTransceiver.sender.replaceTrack(this.localVideoTrack);
            }
          }

          await pc.setLocalDescription();
          this._sendWs({ type: 'signal', data: { description: pc.localDescription } });
        }
      } else if (data.candidate) {
        try {
          if (!pc.remoteDescription) {
            this.pendingIceCandidates.push(data.candidate);
          } else {
            await pc.addIceCandidate(data.candidate);
          }
        } catch (err) {
          if (!this.ignoreOffer) {
            console.warn('ICE candidate error:', err);
          }
        }
      }
    } catch (err) {
      console.error('Signal handling error:', err);
    }
  }

  sendControl(obj) {
    if (this.controlChannel && this.controlChannel.readyState === 'open') {
      this.controlChannel.send(JSON.stringify(obj));
      return true;
    }
    return false;
  }

  getMediaChannel() {
    return this.mediaChannel;
  }

  getTransferChannel() {
    return this.transferChannel;
  }

  // --- Video Call Controls (Instant replaceTrack, hardware LED turns off on disable) ---

  async setMicEnabled(enable) {
    if (enable) {
      if (!this.localAudioTrack || this.localAudioTrack.readyState === 'ended') {
        const stream = await navigator.mediaDevices.getUserMedia({
          audio: {
            echoCancellation: true,
            noiseSuppression: true,
            autoGainControl: true,
          },
          video: false,
        });
        this.localAudioTrack = stream.getAudioTracks()[0];
        this._replaceTrackInStream(this.localCallStream, this.localAudioTrack);
      }
      this.localAudioTrack.enabled = true;
      if (this.callAudioTransceiver?.sender) {
        await this.callAudioTransceiver.sender.replaceTrack(this.localAudioTrack);
      }
    } else {
      if (this.callAudioTransceiver?.sender) {
        await this.callAudioTransceiver.sender.replaceTrack(null).catch(() => {});
      }
      if (this.localAudioTrack) {
        this.localCallStream.removeTrack(this.localAudioTrack);
        this.localAudioTrack.stop();
        this.localAudioTrack = null;
      }
    }

    this.sendControl({
      type: 'call-state',
      mic: !!this.localAudioTrack,
      cam: !!this.localVideoTrack,
    });
    return this.localCallStream;
  }

  async setCamEnabled(enable) {
    if (enable) {
      if (!this.localVideoTrack || this.localVideoTrack.readyState === 'ended') {
        const stream = await navigator.mediaDevices.getUserMedia({
          video: {
            width: { ideal: 640 },
            height: { ideal: 360 },
            frameRate: { ideal: 24, max: 30 },
          },
          audio: false,
        });
        this.localVideoTrack = stream.getVideoTracks()[0];
        this._replaceTrackInStream(this.localCallStream, this.localVideoTrack);
      }
      this.localVideoTrack.enabled = true;
      if (this.callVideoTransceiver?.sender) {
        await this.callVideoTransceiver.sender.replaceTrack(this.localVideoTrack);
      }
    } else {
      if (this.callVideoTransceiver?.sender) {
        await this.callVideoTransceiver.sender.replaceTrack(null).catch(() => {});
      }
      if (this.localVideoTrack) {
        this.localCallStream.removeTrack(this.localVideoTrack);
        this.localVideoTrack.stop();
        this.localVideoTrack = null;
      }
    }

    this.sendControl({
      type: 'call-state',
      mic: !!this.localAudioTrack,
      cam: !!this.localVideoTrack,
    });
    return this.localCallStream;
  }

  getCallState() {
    return {
      mic: !!this.localAudioTrack,
      cam: !!this.localVideoTrack,
    };
  }

  stopLocalCallTracks() {
    if (this.localAudioTrack) {
      this.localAudioTrack.stop();
      this.localAudioTrack = null;
    }
    if (this.localVideoTrack) {
      this.localVideoTrack.stop();
      this.localVideoTrack = null;
    }
    this.localCallStream = new MediaStream();
  }

  // --- Stage Media Stream (mutually exclusive: Live Movie Stream OR Screen Share) ---

  attachStageStream(mediaStream, { maxBitrate = 8_000_000, contentHint = 'motion' } = {}) {
    if (!this.pc) return;
    this.detachStageStream();
    for (const track of mediaStream.getTracks()) {
      if (track.kind === 'video' && 'contentHint' in track) {
        track.contentHint = contentHint;
      }
      const sender = this.pc.addTrack(track, mediaStream);
      this.movieSenders.push(sender);

      if (track.kind === 'video' && sender.getParameters && sender.setParameters) {
        setTimeout(async () => {
          try {
            const params = sender.getParameters();
            if (!params.encodings || params.encodings.length === 0) {
              params.encodings = [{}];
            }
            params.encodings[0].maxBitrate = maxBitrate;
            params.degradationPreference = 'maintain-resolution';
            await sender.setParameters(params);
          } catch {
            // ignore if browser rejects optional encoding params
          }
        }, 500);
      }
    }
  }

  detachStageStream() {
    if (this.pc) {
      for (const sender of this.movieSenders) {
        try {
          this.pc.removeTrack(sender);
        } catch {
          // ignore
        }
      }
    }
    this.movieSenders = [];
  }

  attachLiveMovieStream(mediaStream) {
    this.attachStageStream(mediaStream, { maxBitrate: 8_000_000, contentHint: 'motion' });
  }

  detachLiveMovieStream() {
    this.detachStageStream();
  }

  attachScreenStream(mediaStream) {
    this.attachStageStream(mediaStream, { maxBitrate: 6_000_000, contentHint: 'detail' });
  }

  detachScreenStream() {
    this.detachStageStream();
  }

  clearRemoteMovieStream() {
    this.remoteMovieStream = new MediaStream();
  }

  _teardownPeer() {
    clearTimeout(this.disconnectRecoveryTimer);
    clearTimeout(this.failedRecoveryTimer);
    this.detachLiveMovieStream();
    if (this.controlChannel) {
      try {
        this.controlChannel.close();
      } catch {
        // ignore
      }
      this.controlChannel = null;
    }
    if (this.mediaChannel) {
      try {
        this.mediaChannel.close();
      } catch {
        // ignore
      }
      this.mediaChannel = null;
    }
    if (this.transferChannel) {
      try {
        this.transferChannel.close();
      } catch {
        // ignore
      }
      this.transferChannel = null;
    }
    if (this.pc) {
      try {
        this.pc.close();
      } catch {
        // ignore
      }
      this.pc = null;
    }
    this.callAudioTransceiver = null;
    this.callVideoTransceiver = null;
    this._channelsReadyEmitted = false;
  }
}
