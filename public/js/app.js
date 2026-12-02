import {
  formatTime,
  formatBytes,
  inferVideoMimeType,
  srtToVtt,
  randomToken32,
} from './protocol.js';
import { HostFileStreamer, GuestFileReceiver } from './p2p-streamer.js';
import { FileTransferManager } from './file-transfer.js';
import { SyncEngine } from './sync-engine.js';
import { RTCClient } from './rtc-client.js';

// --- DOM References ---
const $ = (id) => document.getElementById(id);

const lobbyView = $('lobbyView');
const theaterView = $('theaterView');
const displayNameInput = $('displayNameInput');
const inviteBanner = $('inviteBanner');
const inviteCodeDisplay = $('inviteCodeDisplay');
const standardLobby = $('standardLobby');
const btnJoinInvited = $('btnJoinInvited');
const btnDismissInvite = $('btnDismissInvite');
const btnCreateRoom = $('btnCreateRoom');
const joinForm = $('joinForm');
const roomCodeInput = $('roomCodeInput');
const lobbyError = $('lobbyError');
const swNotice = $('swNotice');

const connDot = $('connDot');
const roomCodeBadge = $('roomCodeBadge');
const btnCopyLink = $('btnCopyLink');
const connStatusText = $('connStatusText');
const videoTitle = $('videoTitle');
const transferStats = $('transferStats');
const streamModeSelect = $('streamModeSelect');
const btnPickVideo = $('btnPickVideo');
const btnShareScreen = $('btnShareScreen');
const btnSendFile = $('btnSendFile');
const btnDownloadFile = $('btnDownloadFile');
const btnPickSub = $('btnPickSub');
const btnLeaveRoom = $('btnLeaveRoom');
const controlsBar = $('controlsBar');

const videoFileInput = $('videoFileInput');
const subFileInput = $('subFileInput');
const stage = $('stage');
const movieVideo = $('movieVideo');
const emptyState = $('emptyState');
const hostDropzone = $('hostDropzone');
const hostDropHint = $('hostDropHint');
const guestLocalDropzone = $('guestLocalDropzone');
const guestLocalHint = $('guestLocalHint');
const btnGuestDropPick = $('btnGuestDropPick');
const guestWaiting = $('guestWaiting');
const guestWaitTitle = $('guestWaitTitle');
const guestWaitHint = $('guestWaitHint');
const btnDropPick = $('btnDropPick');
const btnCopyLinkEmpty = $('btnCopyLinkEmpty');
const autoplayOverlay = $('autoplayOverlay');
const btnUnlockAutoplay = $('btnUnlockAutoplay');
const centerPill = $('centerPill');

const transferBanner = $('transferBanner');
const transferTitle = $('transferTitle');
const transferOfferActions = $('transferOfferActions');
const transferActiveActions = $('transferActiveActions');
const btnAcceptTransfer = $('btnAcceptTransfer');
const btnDeclineTransfer = $('btnDeclineTransfer');
const btnCancelTransfer = $('btnCancelTransfer');
const transferBarWrap = $('transferBarWrap');
const transferProgressFill = $('transferProgressFill');
const transferMeta = $('transferMeta');

const callPanel = $('callPanel');
const callDragHandle = $('callDragHandle');
const callMediaArea = $('callMediaArea');
const remoteCamSlot = $('remoteCamSlot');
const localCamSlot = $('localCamSlot');
const callResizeNW = $('callResizeNW');
const callResizeSE = $('callResizeSE');
const btnCollapseCall = $('btnCollapseCall');
const remoteMicBadge = $('remoteMicBadge');
const remoteCallVideo = $('remoteCallVideo');
const remoteCallPlaceholder = $('remoteCallPlaceholder');
const remoteCallLabel = $('remoteCallLabel');
const localCallVideo = $('localCallVideo');
const btnToggleMic = $('btnToggleMic');
const btnToggleCam = $('btnToggleCam');
const callVolumeSlider = $('callVolumeSlider');

const chatPanel = $('chatPanel');
const btnCloseChat = $('btnCloseChat');
const chatMessages = $('chatMessages');
const chatEmpty = $('chatEmpty');
const chatForm = $('chatForm');
const chatInput = $('chatInput');
const btnToggleChat = $('btnToggleChat');
const chatUnreadBadge = $('chatUnreadBadge');

const seekContainer = $('seekContainer');
const seekBuffered = $('seekBuffered');
const seekProgress = $('seekProgress');
const seekThumb = $('seekThumb');
const seekTooltip = $('seekTooltip');
const btnPlayPause = $('btnPlayPause');
const iconPlay = $('iconPlay');
const iconPause = $('iconPause');
const btnBack10 = $('btnBack10');
const btnFwd10 = $('btnFwd10');
const timeDisplay = $('timeDisplay');
const btnMuteMovie = $('btnMuteMovie');
const movieVolumeSlider = $('movieVolumeSlider');
const syncBadge = $('syncBadge');
const btnSubToggle = $('btnSubToggle');
const rateSelect = $('rateSelect');
const btnToggleCallPanel = $('btnToggleCallPanel');
const btnFullscreen = $('btnFullscreen');
const toastEl = $('toast');

// --- Application State ---
let role = null; // 'host' | 'guest'
let roomCode = null;
let streamMode = 'hybrid'; // 'hybrid' | 'local' | 'live'
let swReady = false;
let peerConnected = false;
let hasEverConnected = false;

let hostFile = null;
let hostFileMeta = null;
let hostObjectUrl = null;

// Guest local file (used in 'local' / Both Have File mode)
let guestLocalFile = null;
let guestLocalObjectUrl = null;
let expectedHostLocalInfo = null; // { name, size, duration }
let peerHasRemoteFile = false;

let currentSubVtt = null;
let currentSubUrl = null;
let currentSubName = null;
let subtitlesVisible = true;

let liveDuration = 0;
let liveTime = 0;
let livePaused = true;
let liveTicker = null;
let liveCanvas = null;
let liveCanvasCtx = null;
let liveDrawRaf = null;
let liveCaptureStream = null;
let hostAudioCtx = null;
let hostAudioSource = null;
let hostAudioDest = null;

let remoteCallState = { mic: false, cam: false };
let callSwapped = false;
let idleTimer = null;
let toastTimer = null;
let isDraggingSeek = false;

let chatUnreadCount = 0;

// Screen Share state (mutually exclusive with movie; single sharer at a time)
let activeScreenSharer = null; // null | 'host' | 'guest'
let activeScreenSharerName = '';
let localScreenStream = null;
let savedMutedBeforeScreen = false;
let savedMovieTimeBeforeScreen = 0;

// --- Helpers ---
function showToast(msg, duration = 2600) {
  toastEl.textContent = msg;
  toastEl.classList.remove('hidden');
  clearTimeout(toastTimer);
  toastTimer = setTimeout(() => toastEl.classList.add('hidden'), duration);
}

function showLobbyError(msg) {
  if (!msg) {
    lobbyError.classList.add('hidden');
    return;
  }
  lobbyError.textContent = msg;
  lobbyError.classList.remove('hidden');
}

function getDisplayName() {
  const raw = displayNameInput?.value.trim();
  if (raw) return raw;
  return role === 'host' ? 'Host' : 'Friend';
}

function formatClockTime(ts) {
  const d = new Date(ts || Date.now());
  return d.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
}

// --- Service Worker Registration (enables Scenario 3 Hybrid P2P Range Streaming) ---
async function initServiceWorker() {
  if (!('serviceWorker' in navigator)) {
    swNotice.textContent = 'Note: Service Workers are unavailable in this browser. Local Sync or Live Stream mode will be used.';
    swNotice.classList.remove('hidden');
    return false;
  }

  try {
    const reg = await navigator.serviceWorker.register('/sw.js', { scope: '/' });
    await navigator.serviceWorker.ready;

    if (!navigator.serviceWorker.controller) {
      await new Promise((resolve) => {
        const timer = setTimeout(resolve, 1500);
        navigator.serviceWorker.addEventListener(
          'controllerchange',
          () => {
            clearTimeout(timer);
            resolve();
          },
          { once: true }
        );
      });
    }

    swReady = !!navigator.serviceWorker.controller || !!reg.active;
    return swReady;
  } catch (err) {
    console.warn('Service worker registration failed:', err);
    swNotice.textContent =
      'Running without HTTPS/localhost disables Original P2P streaming. Use localhost, HTTPS, or Both Have File mode.';
    swNotice.classList.remove('hidden');
    return false;
  }
}

// --- Chat UI ---
function appendChatMessage({ sender, text, sentAt, isSelf = false, isSystem = false }) {
  chatEmpty.classList.add('hidden');

  const item = document.createElement('div');
  if (isSystem) {
    item.className = 'chat-msg system';
    item.textContent = text;
  } else {
    item.className = `chat-msg ${isSelf ? 'self' : 'peer'}`;

    const meta = document.createElement('div');
    meta.className = 'chat-msg-meta';
    const nameEl = document.createElement('span');
    nameEl.textContent = isSelf ? 'You' : sender || 'Friend';
    const timeEl = document.createElement('span');
    timeEl.textContent = formatClockTime(sentAt);
    meta.append(nameEl, timeEl);

    const bubble = document.createElement('div');
    bubble.className = 'chat-msg-bubble';
    bubble.textContent = text;

    item.append(meta, bubble);
  }

  chatMessages.appendChild(item);
  chatMessages.scrollTop = chatMessages.scrollHeight;
}

function clearChatMessages() {
  for (const child of Array.from(chatMessages.children)) {
    if (child !== chatEmpty) child.remove();
  }
  chatEmpty.classList.remove('hidden');
  chatUnreadCount = 0;
  updateChatUnreadBadge();
}

function updateChatUnreadBadge() {
  if (chatUnreadCount > 0) {
    chatUnreadBadge.textContent = chatUnreadCount > 99 ? '99+' : String(chatUnreadCount);
    chatUnreadBadge.classList.remove('hidden');
  } else {
    chatUnreadBadge.classList.add('hidden');
  }
}

function setChatOpen(open) {
  chatPanel.classList.toggle('hidden', !open);
  theaterView.classList.toggle('chat-open', open);
  btnToggleChat.classList.toggle('active', open);
  if (open) {
    chatUnreadCount = 0;
    updateChatUnreadBadge();
    chatMessages.scrollTop = chatMessages.scrollHeight;
    theaterView.classList.remove('idle-ui');
    chatInput.focus();
  }
}

function sendChatMessage() {
  const text = chatInput.value.trim();
  if (!text) return;

  const msg = {
    type: 'chat',
    id: `${Date.now()}-${Math.random().toString(36).slice(2, 6)}`,
    sender: getDisplayName(),
    text,
    sentAt: Date.now(),
  };

  const sent = rtc.sendControl(msg);
  if (!sent) {
    showToast('Not connected to peer yet — message could not be delivered.');
    return;
  }

  chatInput.value = '';
  appendChatMessage({ ...msg, isSelf: true });
}

// --- Core Engines ---
const rtc = new RTCClient({
  onSignalState(state) {
    if (!roomCode) return;
    if (state === 'reconnecting' || state === 'disconnected') {
      connDot.className = 'status-dot';
      connStatusText.textContent = peerConnected
        ? 'Connected P2P (reconnecting signaling...)'
        : 'Network offline — reconnecting...';
    } else if (state === 'connected') {
      if (peerConnected) {
        connDot.className = 'status-dot connected';
        connStatusText.textContent = 'Connected P2P';
      }
    }
  },
  onRoomCreated(code) {
    role = 'host';
    roomCode = code;
    enterTheater();
  },
  onRoomJoined(code, { peerOnline } = {}) {
    role = 'guest';
    roomCode = code;
    enterTheater();
    if (!peerOnline) {
      connStatusText.textContent = 'Waiting for host to reconnect...';
      guestWaitTitle.textContent = 'Waiting for host...';
      guestWaitHint.textContent = 'Host is reconnecting — playback will resume automatically.';
    }
  },
  onRoomRejoined(code, { peerOnline } = {}) {
    roomCode = code;
    if (rtc.isPeerHealthy()) {
      peerConnected = true;
      connDot.className = 'status-dot connected';
      connStatusText.textContent = 'Connected P2P';
    } else if (peerOnline) {
      connStatusText.textContent = 'Rejoined room — restoring P2P...';
    } else {
      connDot.className = 'status-dot';
      connStatusText.textContent =
        role === 'host' ? 'Room restored. Waiting for friend...' : 'Room restored. Waiting for host...';
    }
  },
  onPeerJoined() {
    connStatusText.textContent = 'Peer joining — connecting P2P...';
    showToast('Friend joined the room');
  },
  onPeerDisconnected() {
    if (!rtc.isPeerHealthy()) {
      connDot.className = 'status-dot';
      connStatusText.textContent = 'Peer connection interrupted — waiting to reconnect...';
      showToast('Peer lost connection — waiting for them to reconnect...');
    }
  },
  onPeerRejoined() {
    if (rtc.isPeerHealthy()) {
      peerConnected = true;
      connDot.className = 'status-dot connected';
      connStatusText.textContent = 'Connected P2P';
    } else {
      connStatusText.textContent = 'Peer returned — reconnecting P2P...';
    }
    showToast('Peer reconnected to room');
  },
  onPeerLeft() {
    peerConnected = false;
    fileTransfer.reset();
    if (activeScreenSharer && activeScreenSharer !== role) {
      activeScreenSharer = null;
      activeScreenSharerName = '';
      rtc.clearRemoteMovieStream();
      restoreMovieStageAfterScreenShare();
    }
    syncEngine.stop();
    connDot.className = 'status-dot';
    connStatusText.textContent =
      role === 'host' ? 'Friend left. Waiting to reconnect...' : 'Host left the room.';
    syncBadge.textContent = 'Disconnected';
    remoteCallState = { mic: false, cam: false };
    updateRemoteCallUI();
    updateTransferButtons();
    updateScreenShareUI();
    showToast(role === 'host' ? 'Friend left the room' : 'Host left the room');
    appendChatMessage({ isSystem: true, text: role === 'host' ? 'Friend left the room.' : 'Host left the room.' });
  },
  onError(message) {
    showLobbyError(message);
    showToast(message);
  },
  onConnectionState(state) {
    if (state === 'connected') {
      peerConnected = true;
      connDot.className = 'status-dot connected';
      connStatusText.textContent = 'Connected P2P';
      if (role === 'guest' && !movieVideo.src && !movieVideo.srcObject && streamMode !== 'local') {
        guestWaitTitle.textContent = 'Connected to host';
        guestWaitHint.textContent = 'Waiting for host to select a video...';
      }
    } else if (state === 'connecting') {
      connDot.className = 'status-dot';
      connStatusText.textContent = 'Connecting P2P...';
    } else if (state === 'disconnected') {
      peerConnected = false;
      connDot.className = 'status-dot';
      connStatusText.textContent = 'Connection interrupted — reconnecting...';
      syncBadge.textContent = 'Reconnecting...';
    } else if (state === 'failed') {
      peerConnected = false;
      connDot.className = 'status-dot error';
      connStatusText.textContent = 'P2P lost — rebuilding connection...';
      syncBadge.textContent = 'Reconnecting...';
    }
    updateTransferButtons();
    updateScreenShareUI();
  },
  onDataChannelsReady() {
    const isReconnect = hasEverConnected;
    hasEverConnected = true;
    peerConnected = true;
    connDot.className = 'status-dot connected';
    connStatusText.textContent = 'Connected P2P';
    syncEngine.setRole(role);
    syncEngine.setMode(streamMode);
    if (!activeScreenSharer) {
      syncEngine.start();
    }

    if (isReconnect) {
      showToast('Reconnected!');
      appendChatMessage({ isSystem: true, text: 'Connection restored.' });
    }
    updateTransferButtons();
    updateScreenShareUI();

    // Share current call state
    const cs = rtc.getCallState();
    rtc.sendControl({ type: 'call-state', mic: cs.mic, cam: cs.cam });

    // If we were actively sharing our screen across a reconnect, re-attach & re-announce it
    if (activeScreenSharer === role && localScreenStream) {
      rtc.attachScreenStream(localScreenStream);
      rtc.sendControl({
        type: 'screen-share',
        active: true,
        sharer: role,
        name: getDisplayName(),
      });
      return;
    }

    // Host announces current mode and video state (seamlessly re-syncing after reconnect!)
    if (role === 'host') {
      rtc.sendControl({ type: 'stream-mode', mode: streamMode });
      if (hostFile && hostFileMeta && !activeScreenSharer) {
        announceHostVideoToGuest();
      }
    } else if (role === 'guest' && streamMode === 'local' && guestLocalFile && !activeScreenSharer) {
      rtc.sendControl({
        type: 'local-file-ready',
        name: guestLocalFile.name,
        size: guestLocalFile.size,
        duration: Number.isFinite(movieVideo.duration) ? movieVideo.duration : 0,
      });
    }
  },
  onControlMessage(msg) {
    handleControlMessage(msg);
  },
  onBinaryChunk(arrayBuffer) {
    if (streamMode !== 'hybrid') return;
    guestReceiver.handleBinaryPacket(arrayBuffer);
  },
  onTransferChunk(arrayBuffer) {
    fileTransfer.handleBinaryChunk(arrayBuffer);
  },
  onRemoteCallStream(stream) {
    if (remoteCallVideo.srcObject !== stream) {
      remoteCallVideo.srcObject = stream;
    }
    remoteCallVideo.volume = Number(callVolumeSlider.value);
    remoteCallVideo.play().catch(() => {});
    updateRemoteCallUI();
  },
  onRemoteMovieStream(stream) {
    const viewingRemoteScreen = activeScreenSharer && activeScreenSharer !== role;
    const viewingLiveMovie = !activeScreenSharer && role === 'guest' && streamMode === 'live';
    if (!viewingRemoteScreen && !viewingLiveMovie) return;
    movieVideo.removeAttribute('src');
    movieVideo.srcObject = stream;
    emptyState.classList.add('hidden');
    movieVideo.play().catch((err) => {
      if (err?.name === 'NotAllowedError') {
        autoplayOverlay.classList.remove('hidden');
      }
    });
  },
});

const hostStreamer = new HostFileStreamer({
  getDataChannel: () => rtc.getMediaChannel(),
  onStats({ uploadBps }) {
    if (role === 'host' && streamMode === 'hybrid' && uploadBps > 1024) {
      transferStats.textContent = `Up ${formatBytes(uploadBps)}/s`;
      transferStats.classList.remove('hidden');
    }
  },
});

const guestReceiver = new GuestFileReceiver({
  sendControl: (obj) => rtc.sendControl(obj),
  onStats({ downloadBps, aheadBytes }) {
    if (role === 'guest' && streamMode === 'hybrid' && guestReceiver.meta) {
      const speed = downloadBps > 1024 ? `${formatBytes(downloadBps)}/s · ` : '';
      transferStats.textContent = `${speed}${formatBytes(aheadBytes)} ahead`;
      transferStats.classList.remove('hidden');
    }
  },
});

const fileTransfer = new FileTransferManager({
  getTransferChannel: () => rtc.getTransferChannel(),
  sendControl: (obj) => rtc.sendControl(obj),
  isServiceWorkerReady: () => swReady,
  onStateChange(state) {
    renderTransferUI(state);
    updateTransferButtons();
  },
  onPeerRequestedFile() {
    const fileToSend = role === 'host' ? hostFile : guestLocalFile;
    if (!fileToSend) {
      showToast('Peer requested your file, but no file is loaded yet.');
      return;
    }
    if (fileTransfer.isBusy()) return;
    showToast(`Sending ${fileToSend.name} to friend...`);
    fileTransfer.offerFile(fileToSend, { autoStartForRequest: true });
  },
});

function updateTransferButtons() {
  const localLoaded = role === 'host' ? hostFile : guestLocalFile;
  const busy = fileTransfer.isBusy();

  const canSend = Boolean(peerConnected && localLoaded && !busy);
  btnSendFile.classList.toggle('hidden', !canSend);

  const canDownload = Boolean(peerConnected && role === 'guest' && peerHasRemoteFile && !busy);
  btnDownloadFile.classList.toggle('hidden', !canDownload);
}

function renderTransferUI(state) {
  if (!state) {
    transferBanner.classList.add('hidden');
    return;
  }

  if (state.status === 'incoming') {
    transferTitle.textContent = `Incoming file: ${state.name} (${formatBytes(state.size)})`;
    transferOfferActions.classList.remove('hidden');
    transferActiveActions.classList.add('hidden');
    transferBarWrap.classList.add('hidden');
    transferBanner.classList.remove('hidden');
    theaterView.classList.remove('idle-ui');
    return;
  }

  if (state.status === 'offering') {
    transferTitle.textContent = `Waiting for friend to accept ${state.name}...`;
    transferOfferActions.classList.add('hidden');
    transferActiveActions.classList.remove('hidden');
    transferBarWrap.classList.add('hidden');
    transferBanner.classList.remove('hidden');
    return;
  }

  if (state.status === 'transferring') {
    const verb = state.direction === 'send' ? 'Sending' : 'Downloading';
    transferTitle.textContent = `${verb} ${state.name}`;
    transferOfferActions.classList.add('hidden');
    transferActiveActions.classList.remove('hidden');
    transferBarWrap.classList.remove('hidden');
    transferProgressFill.style.width = `${state.percent.toFixed(1)}%`;

    const pct = `${Math.floor(state.percent)}%`;
    const ratio = `${formatBytes(state.bytesDone)} / ${formatBytes(state.size)}`;
    const speed = state.bytesPerSec > 1024 ? ` · ${formatBytes(state.bytesPerSec)}/s` : '';
    const eta = state.etaSeconds >= 1 ? ` · ~${formatTime(state.etaSeconds)} left` : '';
    transferMeta.textContent = `${pct} · ${ratio}${speed}${eta}`;
    transferBanner.classList.remove('hidden');
    return;
  }

  transferBanner.classList.add('hidden');

  if (state.status === 'completed') {
    const doneMsg =
      state.direction === 'send'
        ? `Sent ${state.name} (${formatBytes(state.size)})`
        : `Downloaded ${state.name} (${formatBytes(state.size)})`;
    showToast(doneMsg, 4000);
    appendChatMessage({ isSystem: true, text: doneMsg });
  } else if (state.status === 'cancelled') {
    showToast(state.reason || 'File transfer cancelled');
  } else if (state.status === 'error') {
    showToast(`Transfer failed: ${state.reason || 'Unknown error'}`, 4000);
  }
}

const syncEngine = new SyncEngine({
  video: movieVideo,
  role: 'host',
  sendControl: (obj) => rtc.sendControl(obj),
  onStatusChange({ summary, rttMs, peerBuffering, localBuffering }) {
    const rttLabel = rttMs > 0 ? ` · ${rttMs}ms` : '';
    syncBadge.textContent = `${summary}${rttLabel}`;

    if (peerBuffering || localBuffering) {
      centerPill.textContent = summary;
      centerPill.classList.remove('hidden');
    } else {
      centerPill.classList.add('hidden');
    }
  },
  onAutoplayBlocked() {
    autoplayOverlay.classList.remove('hidden');
  },
  onRateChange(rate) {
    rateSelect.value = String(rate);
  },
});

// Wire Service Worker range & download requests to P2P receivers
if ('serviceWorker' in navigator) {
  navigator.serviceWorker.addEventListener('message', (event) => {
    const data = event.data;
    if (!data || !event.ports?.[0]) return;
    if (data.type === 'p2p-range-request') {
      guestReceiver.handleServiceWorkerRequest(data, event.ports[0]);
    } else if (data.type === 'p2p-download-request') {
      fileTransfer.handleServiceWorkerDownload(data, event.ports[0]);
    }
  });
}

// --- Guest Mode UI Helper ---
function updateGuestModeUI() {
  if (role !== 'guest') return;

  if (streamMode === 'local') {
    btnPickVideo.classList.remove('hidden');
    btnPickSub.classList.remove('hidden');
    transferStats.textContent = 'Sync only (local)';
    transferStats.classList.remove('hidden');

    if (expectedHostLocalInfo?.name) {
      const sizeStr = expectedHostLocalInfo.size ? ` (${formatBytes(expectedHostLocalInfo.size)})` : '';
      guestLocalHint.textContent = `Host loaded: ${expectedHostLocalInfo.name}${sizeStr}. Pick your local copy to sync playback with zero video streaming.`;
    } else {
      guestLocalHint.textContent =
        'Select your local copy of the video. Only playback commands will be sent over the network.';
    }

    if (!guestLocalFile) {
      guestWaiting.classList.add('hidden');
      guestLocalDropzone.classList.remove('hidden');
      emptyState.classList.remove('hidden');
    } else {
      emptyState.classList.add('hidden');
    }
  } else {
    btnPickVideo.classList.add('hidden');
    btnPickSub.classList.add('hidden');
    guestLocalDropzone.classList.add('hidden');

    if (streamMode === 'live') {
      transferStats.textContent = 'Live adaptive';
      transferStats.classList.remove('hidden');
    }

    if (!movieVideo.src && !movieVideo.srcObject) {
      guestWaiting.classList.remove('hidden');
      emptyState.classList.remove('hidden');
    }
  }
}

// --- Control Message Router ---
function handleControlMessage(msg) {
  if (!msg || !msg.type) return;

  if (msg.type === 'req-blocks' || msg.type === 'cancel-prefetch') {
    if (streamMode === 'hybrid') {
      hostStreamer.handleControlMessage(msg);
    }
    return;
  }

  if (fileTransfer.handleControlMessage(msg)) {
    return;
  }

  if (msg.type === 'chat') {
    appendChatMessage({
      sender: msg.sender || 'Friend',
      text: String(msg.text || ''),
      sentAt: msg.sentAt || Date.now(),
      isSelf: false,
    });
    if (chatPanel.classList.contains('hidden')) {
      chatUnreadCount++;
      updateChatUnreadBadge();
      const preview = String(msg.text || '').slice(0, 60);
      showToast(`${msg.sender || 'Friend'}: ${preview}`, 3200);
    }
    return;
  }

  if (msg.type === 'call-state') {
    remoteCallState = { mic: !!msg.mic, cam: !!msg.cam };
    updateRemoteCallUI();
    return;
  }

  if (msg.type === 'screen-share') {
    handleRemoteScreenShareMessage(msg);
    return;
  }

  if (msg.type === 'screen-share-busy') {
    if (activeScreenSharer === role) {
      stopScreenShare({ notifyPeer: false });
    }
    showToast('Your friend is already sharing their screen.');
    return;
  }

  if (msg.type === 'stream-mode' && role === 'guest') {
    const nextMode = msg.mode === 'live' ? 'live' : msg.mode === 'local' ? 'local' : 'hybrid';
    const modeChanged = nextMode !== streamMode;
    streamMode = nextMode;
    syncEngine.setMode(streamMode);

    if (modeChanged) {
      if (streamMode === 'live') {
        guestReceiver.reset();
        movieVideo.removeAttribute('src');
        if (rtc.remoteMovieStream.getTracks().length > 0) {
          movieVideo.srcObject = rtc.remoteMovieStream;
          movieVideo.play().catch(() => {});
        }
      } else if (streamMode === 'local') {
        guestReceiver.reset();
        movieVideo.srcObject = null;
        if (guestLocalObjectUrl) {
          movieVideo.src = guestLocalObjectUrl;
        } else {
          movieVideo.removeAttribute('src');
          movieVideo.load();
        }
      } else {
        // hybrid
        movieVideo.srcObject = null;
      }
    }
    updateGuestModeUI();
    return;
  }

  if (msg.type === 'local-file-info' && role === 'guest') {
    streamMode = 'local';
    syncEngine.setMode('local');
    peerHasRemoteFile = true;
    expectedHostLocalInfo = {
      name: msg.name,
      size: msg.size,
      duration: msg.duration || 0,
    };
    if (!guestLocalFile) {
      videoTitle.textContent = msg.name ? `Need local copy: ${msg.name}` : 'Select local video';
    } else {
      checkLocalDurationMatch(expectedHostLocalInfo.duration, movieVideo.duration);
    }
    updateGuestModeUI();
    updateTransferButtons();
    return;
  }

  if (msg.type === 'local-file-ready' && role === 'host') {
    const hostDur = Number.isFinite(movieVideo.duration) ? movieVideo.duration : 0;
    const guestDur = Number.isFinite(msg.duration) ? msg.duration : 0;
    if (hostDur > 0 && guestDur > 0 && Math.abs(hostDur - guestDur) > 2.5) {
      const diff = Math.round(Math.abs(hostDur - guestDur));
      showToast(`Friend loaded ${msg.name}, but duration differs by ${diff}s`, 4500);
    } else {
      showToast(`Friend loaded local file: ${msg.name}`);
    }
    if (hostFile && movieVideo.readyState >= 1) {
      setTimeout(() => syncEngine.sendFullSnapshot(), 250);
    }
    return;
  }

  if (msg.type === 'file-meta' && role === 'guest') {
    streamMode = msg.mode === 'live' ? 'live' : msg.mode === 'local' ? 'local' : 'hybrid';
    syncEngine.setMode(streamMode);
    peerHasRemoteFile = true;
    videoTitle.textContent = msg.name || 'Shared Video';
    updateTransferButtons();

    if (streamMode === 'local') {
      expectedHostLocalInfo = {
        name: msg.name,
        size: msg.size,
        duration: msg.duration || 0,
      };
      updateGuestModeUI();
      return;
    }

    emptyState.classList.add('hidden');
    guestLocalDropzone.classList.add('hidden');

    if (streamMode === 'hybrid') {
      if (!swReady) {
        showToast('Service Worker unavailable — ask host to switch to Live Stream or Both Have File mode', 4500);
        return;
      }
      // Seamless reconnect: if the exact same fileId is already loaded, keep cache & playback intact!
      if (guestReceiver.meta && guestReceiver.meta.fileId === msg.fileId && movieVideo.src) {
        return;
      }
      syncEngine.resetState();
      guestReceiver.setFileMeta(msg);
      movieVideo.srcObject = null;
      movieVideo.src = `/p2p-media/${encodeURIComponent(msg.fileId)}`;
      movieVideo.load();
      transferStats.classList.remove('hidden');
    } else {
      liveDuration = msg.duration || 0;
      liveTime = msg.currentTime || 0;
      livePaused = !!msg.paused;
      movieVideo.removeAttribute('src');
      if (rtc.remoteMovieStream.getTracks().length > 0) {
        movieVideo.srcObject = rtc.remoteMovieStream;
        movieVideo.play().catch((err) => {
          if (err?.name === 'NotAllowedError') autoplayOverlay.classList.remove('hidden');
        });
      }
    }
    showToast(`Loaded: ${msg.name}`);
    return;
  }

  if (msg.type === 'live-meta' && role === 'guest') {
    liveTime = msg.time || 0;
    liveDuration = msg.duration || liveDuration;
    livePaused = !!msg.paused;
    if (Number.isFinite(msg.rate)) {
      rateSelect.value = String(msg.rate);
    }
    updatePlayPauseIcon(livePaused);
    updateProgressUI();
    return;
  }

  if (msg.type === 'subtitle' && role === 'guest') {
    attachSubtitleVtt(msg.vtt, msg.name || 'Subtitles');
    showToast(`Subtitles loaded: ${msg.name || 'Subtitles'}`);
    return;
  }

  if (msg.type === 'media-unsupported' && role === 'host' && streamMode === 'hybrid') {
    if (hostFile && hostFileMeta) {
      streamMode = 'live';
      streamModeSelect.value = 'live';
      syncEngine.setMode('live');
      rtc.sendControl({ type: 'stream-mode', mode: 'live' });
      announceHostVideoToGuest();
      const isMkv = hostFile.name.toLowerCase().endsWith('.mkv');
      showToast(
        isMkv
          ? 'Peer browser cannot decode .mkv natively — switched to Live Stream. Use fix-mkv.bat for full quality & AC3/DTS audio.'
          : 'Peer browser cannot decode this file natively — switched to Live Stream mode.',
        6000
      );
    }
    return;
  }

  syncEngine.handleControlMessage(msg);
}

function checkLocalDurationMatch(expectedDur, localDur) {
  if (!expectedDur || !localDur || !Number.isFinite(localDur)) return;
  const diff = Math.abs(expectedDur - localDur);
  if (diff > 2.5) {
    showToast(`Note: file durations differ by ${Math.round(diff)}s — make sure you loaded the same cut.`, 4500);
  } else {
    showToast('Local files matched — synced playback ready!');
  }
}

// --- View Transitions ---
function enterTheater() {
  showLobbyError('');
  lobbyView.classList.add('hidden');
  theaterView.classList.remove('hidden');
  hasEverConnected = false;

  roomCodeBadge.textContent = roomCode;
  connDot.className = 'status-dot';
  connStatusText.textContent =
    role === 'host' ? 'Waiting for friend to join...' : 'Connecting to host...';

  const url = new URL(location.href);
  url.searchParams.set('room', roomCode);
  history.replaceState(null, '', url.toString());

  if (role === 'host') {
    btnPickVideo.classList.remove('hidden');
    btnPickSub.classList.remove('hidden');
    streamModeSelect.classList.remove('hidden');
    hostDropzone.classList.remove('hidden');
    guestLocalDropzone.classList.add('hidden');
    guestWaiting.classList.add('hidden');
  } else {
    btnPickVideo.classList.add('hidden');
    btnPickSub.classList.add('hidden');
    streamModeSelect.classList.add('hidden');
    hostDropzone.classList.add('hidden');
    guestLocalDropzone.classList.add('hidden');
    guestWaiting.classList.remove('hidden');
    guestWaitTitle.textContent = 'Connecting to host...';
    guestWaitHint.textContent = 'Establishing direct peer-to-peer connection.';
  }

  emptyState.classList.remove('hidden');
  autoplayOverlay.classList.add('hidden');
  resetIdleTimer();
}

function leaveTheater() {
  stopScreenShare({ notifyPeer: false, skipRestore: true });
  stopHostLiveCapture();
  fileTransfer.reset();
  rtc.leaveRoom();
  syncEngine.stop();
  hostStreamer.clear();
  guestReceiver.reset();

  movieVideo.pause();
  movieVideo.srcObject = null;
  movieVideo.removeAttribute('src');
  movieVideo.load();
  if (hostObjectUrl) {
    URL.revokeObjectURL(hostObjectUrl);
    hostObjectUrl = null;
  }
  if (guestLocalObjectUrl) {
    URL.revokeObjectURL(guestLocalObjectUrl);
    guestLocalObjectUrl = null;
  }
  clearSubtitleTrack();
  clearChatMessages();
  setChatOpen(false);

  hostFile = null;
  hostFileMeta = null;
  guestLocalFile = null;
  expectedHostLocalInfo = null;
  peerHasRemoteFile = false;
  activeScreenSharer = null;
  activeScreenSharerName = '';
  role = null;
  roomCode = null;
  streamMode = 'hybrid';
  streamModeSelect.value = 'hybrid';
  peerConnected = false;
  hasEverConnected = false;
  remoteCallState = { mic: false, cam: false };
  updateLocalCallUI();
  updateRemoteCallUI();
  updateTransferButtons();
  updateScreenShareUI();

  const url = new URL(location.href);
  url.searchParams.delete('room');
  history.replaceState(null, '', url.toString());

  videoTitle.textContent = 'No video loaded';
  transferStats.classList.add('hidden');
  syncBadge.textContent = 'Idle';
  theaterView.classList.add('hidden');
  lobbyView.classList.remove('hidden');
  inviteBanner.classList.add('hidden');
  standardLobby.classList.remove('hidden');
}

// --- Screen Sharing (Mutually Exclusive with Movie; Single Sharer Lock) ---
function updateScreenShareUI() {
  const isSharingSelf = activeScreenSharer === role && Boolean(localScreenStream);
  const isPeerSharing = Boolean(activeScreenSharer && activeScreenSharer !== role);
  const anySharing = isSharingSelf || isPeerSharing;

  // Show Share Screen button when connected (or while actively sharing)
  btnShareScreen.classList.toggle('hidden', !peerConnected && !isSharingSelf);

  if (isSharingSelf) {
    btnShareScreen.textContent = 'Stop Sharing';
    btnShareScreen.classList.remove('btn-secondary');
    btnShareScreen.classList.add('btn-danger');
    btnShareScreen.disabled = false;
    btnShareScreen.title = 'Stop sharing your screen';
    videoTitle.textContent = 'Screen share: You are sharing';
    syncBadge.textContent = 'Sharing screen';
  } else if (isPeerSharing) {
    btnShareScreen.textContent = 'Share Screen';
    btnShareScreen.classList.remove('btn-danger');
    btnShareScreen.classList.add('btn-secondary');
    btnShareScreen.disabled = true;
    btnShareScreen.title = `${activeScreenSharerName || 'Friend'} is currently sharing their screen`;
    videoTitle.textContent = `Screen share: ${activeScreenSharerName || 'Friend'}`;
    syncBadge.textContent = 'Viewing screen';
  } else {
    btnShareScreen.textContent = 'Share Screen';
    btnShareScreen.classList.remove('btn-danger');
    btnShareScreen.classList.add('btn-secondary');
    btnShareScreen.disabled = false;
    btnShareScreen.title = 'Share your screen (mutually exclusive with movie)';
  }

  // Mutual exclusion UI: disable movie playback controls & mode switch while screen sharing
  controlsBar.classList.toggle('screen-mode', anySharing);
  streamModeSelect.disabled = anySharing;
  btnPickVideo.disabled = isPeerSharing;
  if (anySharing) {
    centerPill.classList.add('hidden');
  }
}

async function startScreenShare() {
  if (!peerConnected) {
    showToast('Wait for your friend to connect before sharing your screen.');
    return;
  }
  if (activeScreenSharer && activeScreenSharer !== role) {
    showToast(`${activeScreenSharerName || 'Friend'} is already sharing their screen.`);
    return;
  }
  if (activeScreenSharer === role) {
    stopScreenShare();
    return;
  }
  if (!navigator.mediaDevices || typeof navigator.mediaDevices.getDisplayMedia !== 'function') {
    showToast('Screen sharing is not supported in this browser.');
    return;
  }

  let stream;
  try {
    stream = await navigator.mediaDevices.getDisplayMedia({
      video: { frameRate: { ideal: 30, max: 60 } },
      audio: true,
    });
  } catch (err) {
    if (err?.name === 'NotAllowedError' || err?.name === 'AbortError') {
      return; // User cancelled screen picker
    }
    try {
      stream = await navigator.mediaDevices.getDisplayMedia({ video: true, audio: false });
    } catch (fallbackErr) {
      if (fallbackErr?.name !== 'NotAllowedError' && fallbackErr?.name !== 'AbortError') {
        showToast(`Could not start screen share: ${fallbackErr.message || 'Permission denied'}`);
      }
      return;
    }
  }

  // Re-check single-sharer lock in case peer started sharing while OS picker was open
  if (activeScreenSharer && activeScreenSharer !== role) {
    for (const track of stream.getTracks()) track.stop();
    showToast(`${activeScreenSharerName || 'Friend'} started sharing their screen first.`);
    return;
  }

  // Enforce mutual exclusion: pause movie & detach any live movie capture
  savedMovieTimeBeforeScreen = Number.isFinite(movieVideo.currentTime) ? movieVideo.currentTime : 0;
  savedMutedBeforeScreen = movieVideo.muted;
  movieVideo.pause();
  stopHostLiveCapture();
  syncEngine.stop();

  activeScreenSharer = role;
  activeScreenSharerName = getDisplayName();
  localScreenStream = stream;

  const videoTrack = stream.getVideoTracks()[0];
  if (videoTrack) {
    videoTrack.addEventListener('ended', () => {
      if (activeScreenSharer === role && localScreenStream === stream) {
        stopScreenShare();
      }
    });
  }

  rtc.sendControl({
    type: 'screen-share',
    active: true,
    sharer: role,
    name: activeScreenSharerName,
  });
  rtc.attachScreenStream(stream);

  // Show muted local preview so sharer never gets audio echo
  movieVideo.removeAttribute('src');
  movieVideo.srcObject = stream;
  movieVideo.muted = true;
  emptyState.classList.add('hidden');
  autoplayOverlay.classList.add('hidden');
  movieVideo.play().catch(() => {});

  updateScreenShareUI();
  showToast('Screen sharing started (movie paused)');
  appendChatMessage({ isSystem: true, text: 'You started sharing your screen.' });
}

function stopScreenShare({ notifyPeer = true, skipRestore = false } = {}) {
  const wasSharingSelf = activeScreenSharer === role;

  if (localScreenStream) {
    for (const track of localScreenStream.getTracks()) {
      try {
        track.stop();
      } catch {
        // ignore
      }
    }
    localScreenStream = null;
  }

  if (wasSharingSelf) {
    rtc.detachScreenStream();
    if (notifyPeer) {
      rtc.sendControl({ type: 'screen-share', active: false, sharer: role });
    }
    activeScreenSharer = null;
    activeScreenSharerName = '';
    movieVideo.muted = savedMutedBeforeScreen;
    if (!skipRestore) {
      restoreMovieStageAfterScreenShare();
      showToast('Stopped sharing screen');
      appendChatMessage({ isSystem: true, text: 'Screen sharing ended.' });
    }
    updateScreenShareUI();
  }
}

function handleRemoteScreenShareMessage(msg) {
  const sharer = msg.sharer === 'host' ? 'host' : 'guest';

  if (msg.active) {
    // Race tie-breaker: if both started simultaneously, host takes precedence
    if (activeScreenSharer === role) {
      if (role === 'host') {
        rtc.sendControl({ type: 'screen-share-busy', sharer: 'host' });
        return;
      }
      stopScreenShare({ notifyPeer: false, skipRestore: true });
    }

    savedMovieTimeBeforeScreen = Number.isFinite(movieVideo.currentTime) ? movieVideo.currentTime : 0;
    movieVideo.pause();
    stopHostLiveCapture();
    syncEngine.stop();

    activeScreenSharer = sharer;
    activeScreenSharerName = msg.name || 'Friend';

    emptyState.classList.add('hidden');
    movieVideo.removeAttribute('src');
    if (rtc.remoteMovieStream.getTracks().length > 0) {
      movieVideo.srcObject = rtc.remoteMovieStream;
      movieVideo.play().catch((err) => {
        if (err?.name === 'NotAllowedError') autoplayOverlay.classList.remove('hidden');
      });
    }

    updateScreenShareUI();
    showToast(`${activeScreenSharerName} started sharing their screen`);
    appendChatMessage({ isSystem: true, text: `${activeScreenSharerName} started sharing their screen.` });
  } else {
    if (activeScreenSharer !== sharer) return;
    activeScreenSharer = null;
    activeScreenSharerName = '';
    rtc.clearRemoteMovieStream();
    restoreMovieStageAfterScreenShare();
    updateScreenShareUI();
    showToast('Screen sharing ended');
    appendChatMessage({ isSystem: true, text: 'Screen sharing ended.' });
  }
}

function restoreMovieStageAfterScreenShare() {
  movieVideo.pause();
  movieVideo.srcObject = null;

  const restoreTime = (t) => {
    if (!Number.isFinite(t) || t <= 0) return;
    const apply = () => {
      try {
        movieVideo.currentTime = Math.min(t, Number.isFinite(movieVideo.duration) ? movieVideo.duration : t);
      } catch {
        // ignore
      }
    };
    if (movieVideo.readyState >= 1) apply();
    else movieVideo.addEventListener('loadedmetadata', apply, { once: true });
  };

  if (role === 'host') {
    if (hostFile && hostObjectUrl) {
      movieVideo.src = hostObjectUrl;
      movieVideo.load();
      restoreTime(savedMovieTimeBeforeScreen);
      videoTitle.textContent = hostFile.name;
      emptyState.classList.add('hidden');
      if (streamMode === 'live' && peerConnected) {
        announceHostVideoToGuest();
      }
    } else {
      movieVideo.removeAttribute('src');
      movieVideo.load();
      videoTitle.textContent = 'No video loaded';
      emptyState.classList.remove('hidden');
      hostDropzone.classList.remove('hidden');
    }
  } else if (role === 'guest') {
    if (streamMode === 'local' && guestLocalFile && guestLocalObjectUrl) {
      movieVideo.src = guestLocalObjectUrl;
      movieVideo.load();
      restoreTime(savedMovieTimeBeforeScreen);
      videoTitle.textContent = guestLocalFile.name;
      emptyState.classList.add('hidden');
    } else if (streamMode === 'hybrid' && guestReceiver.meta) {
      movieVideo.src = `/p2p-media/${encodeURIComponent(guestReceiver.meta.fileId)}`;
      movieVideo.load();
      restoreTime(savedMovieTimeBeforeScreen);
      videoTitle.textContent = guestReceiver.meta.name || 'Shared Video';
      emptyState.classList.add('hidden');
    } else if (streamMode === 'live' && peerHasRemoteFile) {
      movieVideo.removeAttribute('src');
      videoTitle.textContent = expectedHostLocalInfo?.name || 'Shared Video';
    } else {
      movieVideo.removeAttribute('src');
      movieVideo.load();
      videoTitle.textContent = 'No video loaded';
      updateGuestModeUI();
    }
  }

  if (peerConnected) {
    syncEngine.setMode(streamMode);
    syncEngine.start();
    syncBadge.textContent = 'Synced';
  }
}

// --- Video & Subtitle Loading ---
async function loadHostVideoFile(file) {
  if (!file) return;
  if (activeScreenSharer && activeScreenSharer !== role) {
    showToast('Cannot start a movie while your friend is sharing their screen.');
    return;
  }
  if (activeScreenSharer === role) {
    stopScreenShare({ notifyPeer: true, skipRestore: true });
  }
  hostFile = file;

  if (hostObjectUrl) {
    URL.revokeObjectURL(hostObjectUrl);
  }
  hostObjectUrl = URL.createObjectURL(file);

  const fileId = `${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
  const fileToken = randomToken32();

  hostFileMeta = {
    type: 'file-meta',
    fileId,
    fileToken,
    name: file.name,
    size: file.size,
    mimeType: inferVideoMimeType(file.name, file.type),
    mode: streamMode,
  };

  hostStreamer.setFile(file, fileId, fileToken);
  syncEngine.resetState();

  movieVideo.srcObject = null;
  movieVideo.src = hostObjectUrl;
  movieVideo.load();

  videoTitle.textContent = file.name;
  emptyState.classList.add('hidden');
  if (streamMode === 'local') {
    transferStats.textContent = 'Sync only (local)';
    transferStats.classList.remove('hidden');
  }
  showToast(`Loaded: ${file.name} (${formatBytes(file.size)})`);

  await new Promise((resolve) => {
    if (movieVideo.readyState >= 1) {
      resolve();
    } else {
      movieVideo.addEventListener('loadedmetadata', resolve, { once: true });
      setTimeout(resolve, 2000);
    }
  });

  hostFileMeta.duration = Number.isFinite(movieVideo.duration) ? movieVideo.duration : 0;

  if (peerConnected) {
    announceHostVideoToGuest();
  }
  updateTransferButtons();
}

async function loadGuestLocalVideoFile(file) {
  if (!file) return;
  guestLocalFile = file;

  if (guestLocalObjectUrl) {
    URL.revokeObjectURL(guestLocalObjectUrl);
  }
  guestLocalObjectUrl = URL.createObjectURL(file);

  guestReceiver.reset();
  movieVideo.srcObject = null;
  movieVideo.src = guestLocalObjectUrl;
  movieVideo.load();

  videoTitle.textContent = file.name;
  emptyState.classList.add('hidden');
  guestLocalDropzone.classList.add('hidden');
  transferStats.textContent = 'Sync only (local)';
  transferStats.classList.remove('hidden');

  await new Promise((resolve) => {
    if (movieVideo.readyState >= 1) {
      resolve();
    } else {
      movieVideo.addEventListener('loadedmetadata', resolve, { once: true });
      setTimeout(resolve, 2000);
    }
  });

  const dur = Number.isFinite(movieVideo.duration) ? movieVideo.duration : 0;
  if (expectedHostLocalInfo?.duration) {
    checkLocalDurationMatch(expectedHostLocalInfo.duration, dur);
  } else {
    showToast(`Loaded local copy: ${file.name}`);
  }

  if (peerConnected) {
    rtc.sendControl({
      type: 'local-file-ready',
      name: file.name,
      size: file.size,
      duration: dur,
    });
  }
  updateTransferButtons();
}

function announceHostVideoToGuest() {
  if (!hostFileMeta) return;
  hostFileMeta.mode = streamMode;
  hostFileMeta.currentTime = movieVideo.currentTime || 0;
  hostFileMeta.paused = movieVideo.paused;

  if (streamMode === 'live') {
    startHostLiveCapture();
    rtc.sendControl(hostFileMeta);
  } else if (streamMode === 'local') {
    stopHostLiveCapture();
    transferStats.textContent = 'Sync only (local)';
    transferStats.classList.remove('hidden');
    rtc.sendControl({
      type: 'local-file-info',
      name: hostFileMeta.name,
      size: hostFileMeta.size,
      duration: hostFileMeta.duration || 0,
    });
  } else {
    stopHostLiveCapture();
    rtc.sendControl(hostFileMeta);
  }

  if (currentSubVtt) {
    rtc.sendControl({ type: 'subtitle', vtt: currentSubVtt, name: currentSubName });
  }

  setTimeout(() => syncEngine.sendFullSnapshot(), 300);
}

function stopHostLiveCapture() {
  clearInterval(liveTicker);
  liveTicker = null;
  if (liveDrawRaf) {
    cancelAnimationFrame(liveDrawRaf);
    liveDrawRaf = null;
  }
  rtc.detachLiveMovieStream();
  if (liveCaptureStream) {
    for (const track of liveCaptureStream.getTracks()) {
      if (track.kind === 'video') {
        track.stop();
      }
    }
    liveCaptureStream = null;
  }
}

function getSafeLiveCanvasSize() {
  const vw = movieVideo.videoWidth || 1280;
  const vh = movieVideo.videoHeight || 720;
  const maxW = 1920;
  const maxH = 1080;
  const scale = Math.min(1, maxW / vw, maxH / vh);
  return {
    w: Math.max(2, Math.floor((vw * scale) / 2) * 2),
    h: Math.max(2, Math.floor((vh * scale) / 2) * 2),
  };
}

function startHostLiveCapture() {
  stopHostLiveCapture();

  try {
    // Use an 8-bit offscreen canvas instead of video.captureStream() to avoid
    // Chromium Windows ARM STATUS_BREAKPOINT crashes on 10-bit HEVC / AC3 MKVs.
    if (!liveCanvas) {
      liveCanvas = document.createElement('canvas');
      liveCanvasCtx = liveCanvas.getContext('2d', { alpha: false, desynchronized: true });
    }

    const { w, h } = getSafeLiveCanvasSize();
    liveCanvas.width = w;
    liveCanvas.height = h;
    liveCanvasCtx.fillStyle = '#000';
    liveCanvasCtx.fillRect(0, 0, w, h);

    if (movieVideo.readyState >= 2) {
      liveCanvasCtx.drawImage(movieVideo, 0, 0, w, h);
    }

    const drawFrame = () => {
      if (streamMode !== 'live' || role !== 'host') return;
      if (movieVideo.readyState >= 2 && movieVideo.videoWidth > 0) {
        const size = getSafeLiveCanvasSize();
        if (liveCanvas.width !== size.w || liveCanvas.height !== size.h) {
          liveCanvas.width = size.w;
          liveCanvas.height = size.h;
        }
        liveCanvasCtx.drawImage(movieVideo, 0, 0, liveCanvas.width, liveCanvas.height);
      }
      liveDrawRaf = requestAnimationFrame(drawFrame);
    };
    liveDrawRaf = requestAnimationFrame(drawFrame);

    const canvasStream = liveCanvas.captureStream(30);
    const tracks = [...canvasStream.getVideoTracks()];

    // Route movie audio safely via WebAudio (keeps local playback audible + sends clean PCM audio)
    try {
      const AudioCtx = window.AudioContext || window.webkitAudioContext;
      if (AudioCtx) {
        if (!hostAudioCtx) {
          hostAudioCtx = new AudioCtx();
          hostAudioSource = hostAudioCtx.createMediaElementSource(movieVideo);
          hostAudioDest = hostAudioCtx.createMediaStreamDestination();
          hostAudioSource.connect(hostAudioCtx.destination);
          hostAudioSource.connect(hostAudioDest);
        }
        if (hostAudioCtx.state === 'suspended') {
          hostAudioCtx.resume().catch(() => {});
        }
        const audioTrack = hostAudioDest.stream.getAudioTracks()[0];
        if (audioTrack) tracks.push(audioTrack);
      }
    } catch (audioErr) {
      console.warn('WebAudio live capture skipped:', audioErr);
    }

    liveCaptureStream = new MediaStream(tracks);
    rtc.attachLiveMovieStream(liveCaptureStream);

    liveTicker = setInterval(() => {
      if (role === 'host' && streamMode === 'live' && peerConnected) {
        syncEngine.sendFullSnapshot();
      }
    }, 1000);
  } catch (err) {
    console.error('Live capture failed:', err);
    showToast('Could not start Live Stream capture.');
  }
}

async function loadSubtitleFile(file) {
  if (!file) return;
  const text = await file.text();
  const vtt = srtToVtt(text);
  attachSubtitleVtt(vtt, file.name);
  if (role === 'host' && peerConnected) {
    rtc.sendControl({ type: 'subtitle', vtt, name: file.name });
  }
  showToast(`Subtitles loaded: ${file.name}`);
}

function clearSubtitleTrack() {
  for (const trackEl of movieVideo.querySelectorAll('track')) {
    trackEl.remove();
  }
  if (currentSubUrl) {
    URL.revokeObjectURL(currentSubUrl);
    currentSubUrl = null;
  }
  currentSubVtt = null;
  currentSubName = null;
  btnSubToggle.classList.add('hidden');
}

function attachSubtitleVtt(vttText, name) {
  clearSubtitleTrack();
  currentSubVtt = vttText;
  currentSubName = name;
  const blob = new Blob([vttText], { type: 'text/vtt; charset=utf-8' });
  currentSubUrl = URL.createObjectURL(blob);

  const track = document.createElement('track');
  track.kind = 'subtitles';
  track.label = name;
  track.srclang = 'en';
  track.src = currentSubUrl;
  track.default = true;
  movieVideo.appendChild(track);

  subtitlesVisible = true;
  btnSubToggle.classList.remove('hidden');
  btnSubToggle.classList.add('active');
  setTimeout(() => {
    if (movieVideo.textTracks[0]) {
      movieVideo.textTracks[0].mode = 'showing';
    }
  }, 50);
}

// --- Video Call UI ---
function updateCallSwapUI() {
  const hasLocalCam = rtc.getCallState().cam;
  if (!hasLocalCam && callSwapped) {
    callSwapped = false;
  }
  callMediaArea.classList.toggle('swapped', callSwapped);
  remoteCamSlot.title = callSwapped ? 'Click to switch back to peer as main camera' : '';
  localCamSlot.title = !callSwapped ? 'Click to switch your camera to main view' : '';
}

function updateLocalCallUI() {
  const { mic, cam } = rtc.getCallState();
  btnToggleMic.classList.toggle('active', mic);
  btnToggleMic.setAttribute('aria-pressed', String(mic));
  btnToggleCam.classList.toggle('active', cam);
  btnToggleCam.setAttribute('aria-pressed', String(cam));

  if (cam) {
    localCallVideo.srcObject = rtc.localCallStream;
    localCamSlot.classList.remove('hidden');
    localCallVideo.play().catch(() => {});
  } else {
    localCallVideo.srcObject = null;
    localCamSlot.classList.add('hidden');
  }
  updateCallSwapUI();
}

function updateRemoteCallUI() {
  const hasRemoteCam = remoteCallState.cam;
  remoteCallPlaceholder.classList.toggle('hidden', hasRemoteCam);
  remoteCallLabel.textContent = peerConnected ? 'Peer camera off' : 'Waiting for peer';
  remoteMicBadge.classList.toggle('hidden', !peerConnected || remoteCallState.mic);
}

async function toggleMic() {
  const next = !rtc.getCallState().mic;
  try {
    await rtc.setMicEnabled(next);
    updateLocalCallUI();
  } catch (err) {
    showToast(`Microphone error: ${err.message || 'Permission denied'}`);
  }
}

async function toggleCam() {
  const next = !rtc.getCallState().cam;
  try {
    await rtc.setCamEnabled(next);
    updateLocalCallUI();
  } catch (err) {
    showToast(`Camera error: ${err.message || 'Permission denied'}`);
  }
}

// --- Playback UI & Seek Bar ---
function getEffectiveDuration() {
  if (role === 'guest' && streamMode === 'live') {
    return liveDuration || 0;
  }
  return Number.isFinite(movieVideo.duration) ? movieVideo.duration : 0;
}

function getEffectiveTime() {
  if (role === 'guest' && streamMode === 'live') {
    return liveTime || 0;
  }
  return movieVideo.currentTime || 0;
}

function updatePlayPauseIcon(isPaused) {
  iconPlay.classList.toggle('hidden', !isPaused);
  iconPause.classList.toggle('hidden', isPaused);
}

function updateProgressUI() {
  const duration = getEffectiveDuration();
  const current = getEffectiveTime();

  timeDisplay.textContent = `${formatTime(current)} / ${formatTime(duration)}`;

  if (!isDraggingSeek) {
    const pct = duration > 0 ? Math.min(100, Math.max(0, (current / duration) * 100)) : 0;
    seekProgress.style.width = `${pct}%`;
    seekThumb.style.left = `${pct}%`;
  }

  let bufPct = 0;
  if (duration > 0 && movieVideo.buffered.length > 0 && !(role === 'guest' && streamMode === 'live')) {
    for (let i = 0; i < movieVideo.buffered.length; i++) {
      if (movieVideo.buffered.start(i) <= current + 1 && movieVideo.buffered.end(i) >= current) {
        bufPct = (movieVideo.buffered.end(i) / duration) * 100;
        break;
      }
    }
    if (bufPct === 0) {
      bufPct = (movieVideo.buffered.end(movieVideo.buffered.length - 1) / duration) * 100;
    }
  }
  seekBuffered.style.width = `${Math.min(100, bufPct)}%`;
}

function seekFromPointerEvent(e) {
  const rect = seekContainer.getBoundingClientRect();
  const ratio = Math.min(1, Math.max(0, (e.clientX - rect.left) / rect.width));
  const duration = getEffectiveDuration();
  return { ratio, time: ratio * duration };
}

function togglePlayPause() {
  if (activeScreenSharer) return;
  if (!movieVideo.src && !movieVideo.srcObject) return;
  const paused = role === 'guest' && streamMode === 'live' ? livePaused : movieVideo.paused;
  if (paused) {
    syncEngine.localPlay();
  } else {
    syncEngine.localPause();
  }
}

// --- Idle UI Auto-Hide ---
function resetIdleTimer() {
  theaterView.classList.remove('idle-ui');
  clearTimeout(idleTimer);
  idleTimer = setTimeout(() => {
    const chatFocused = document.activeElement === chatInput;
    if (!movieVideo.paused && emptyState.classList.contains('hidden') && !chatFocused) {
      theaterView.classList.add('idle-ui');
    }
  }, 3000);
}

// --- Draggable & Resizable Call Panel ---
function initDraggableCallPanel() {
  let dragging = false;
  let offsetX = 0;
  let offsetY = 0;

  callDragHandle.addEventListener('pointerdown', (e) => {
    if (e.target.closest('button') || e.target.closest('.call-resize-handle')) return;
    dragging = true;
    const rect = callPanel.getBoundingClientRect();
    offsetX = e.clientX - rect.left;
    offsetY = e.clientY - rect.top;
    callPanel.style.right = 'auto';
    callPanel.style.bottom = 'auto';
    callPanel.style.left = `${rect.left}px`;
    callPanel.style.top = `${rect.top}px`;
    callDragHandle.setPointerCapture(e.pointerId);
  });

  callDragHandle.addEventListener('pointermove', (e) => {
    if (!dragging) return;
    const maxX = window.innerWidth - callPanel.offsetWidth - 8;
    const maxY = window.innerHeight - callPanel.offsetHeight - 8;
    const left = Math.max(8, Math.min(maxX, e.clientX - offsetX));
    const top = Math.max(8, Math.min(maxY, e.clientY - offsetY));
    callPanel.style.left = `${left}px`;
    callPanel.style.top = `${top}px`;
  });

  callDragHandle.addEventListener('pointerup', () => {
    dragging = false;
  });

  // Corner resize handles (NW keeps bottom-right anchored; SE keeps top-left anchored)
  const bindResizeHandle = (handle, corner) => {
    let resizing = false;
    let startX = 0;
    let startY = 0;
    let startWidth = 250;
    let startLeft = 0;
    let startTop = 0;
    let anchorRight = 0;
    let anchorBottom = 0;

    handle.addEventListener('pointerdown', (e) => {
      e.preventDefault();
      e.stopPropagation();
      resizing = true;
      const rect = callPanel.getBoundingClientRect();
      startX = e.clientX;
      startY = e.clientY;
      startWidth = rect.width;
      startLeft = rect.left;
      startTop = rect.top;
      anchorRight = rect.right;
      anchorBottom = rect.bottom;
      callPanel.style.right = 'auto';
      callPanel.style.bottom = 'auto';
      callPanel.style.left = `${rect.left}px`;
      callPanel.style.top = `${rect.top}px`;
      handle.setPointerCapture(e.pointerId);
    });

    handle.addEventListener('pointermove', (e) => {
      if (!resizing) return;
      const minW = 200;
      const maxViewportW = Math.min(680, window.innerWidth - 16);

      if (corner === 'se') {
        const dx = e.clientX - startX;
        const dy = e.clientY - startY;
        const delta = Math.abs(dx) >= Math.abs(dy) ? dx : dy * 1.6;
        const maxW = Math.min(maxViewportW, window.innerWidth - startLeft - 8);
        const nextW = Math.max(minW, Math.min(maxW, Math.round(startWidth + delta)));
        callPanel.style.width = `${nextW}px`;
        // Keep within bottom viewport bound
        const maxTop = Math.max(8, window.innerHeight - callPanel.offsetHeight - 8);
        if (startTop > maxTop) {
          callPanel.style.top = `${maxTop}px`;
        }
      } else {
        const dx = startX - e.clientX;
        const dy = startY - e.clientY;
        const delta = Math.abs(dx) >= Math.abs(dy) ? dx : dy * 1.6;
        const maxW = Math.min(maxViewportW, anchorRight - 8);
        const nextW = Math.max(minW, Math.min(maxW, Math.round(startWidth + delta)));
        callPanel.style.width = `${nextW}px`;
        const nextLeft = Math.max(8, Math.round(anchorRight - nextW));
        const nextTop = Math.max(8, Math.round(anchorBottom - callPanel.offsetHeight));
        callPanel.style.left = `${nextLeft}px`;
        callPanel.style.top = `${nextTop}px`;
      }
    });

    handle.addEventListener('pointerup', () => {
      resizing = false;
    });
  };

  bindResizeHandle(callResizeNW, 'nw');
  bindResizeHandle(callResizeSE, 'se');
}

// --- Copy Invite Link ---
async function copyInviteLink() {
  const url = `${location.origin}/?room=${encodeURIComponent(roomCode)}`;
  try {
    await navigator.clipboard.writeText(url);
    showToast('Invite link copied — send it to your friend');
  } catch {
    showToast(`Room code: ${roomCode}`);
  }
}

// --- Event Listeners ---
function bindEvents() {
  displayNameInput.addEventListener('input', () => {
    try {
      localStorage.setItem('syncwatch_name', displayNameInput.value.trim());
    } catch {
      // ignore
    }
  });

  btnCreateRoom.addEventListener('click', () => {
    showLobbyError('');
    rtc.createRoom();
  });

  joinForm.addEventListener('submit', (e) => {
    e.preventDefault();
    const code = roomCodeInput.value.trim().toUpperCase();
    if (!code) return;
    showLobbyError('');
    rtc.joinRoom(code);
  });

  btnJoinInvited.addEventListener('click', () => {
    const code = inviteCodeDisplay.textContent.trim().toUpperCase();
    if (!code) return;
    showLobbyError('');
    rtc.joinRoom(code);
  });

  btnDismissInvite.addEventListener('click', () => {
    inviteBanner.classList.add('hidden');
    standardLobby.classList.remove('hidden');
  });

  btnCopyLink.addEventListener('click', copyInviteLink);
  btnCopyLinkEmpty.addEventListener('click', copyInviteLink);
  btnLeaveRoom.addEventListener('click', leaveTheater);

  btnPickVideo.addEventListener('click', () => videoFileInput.click());
  btnShareScreen.addEventListener('click', () => {
    if (activeScreenSharer === role) {
      stopScreenShare();
    } else {
      startScreenShare();
    }
  });
  btnDropPick.addEventListener('click', () => videoFileInput.click());
  btnGuestDropPick.addEventListener('click', () => videoFileInput.click());

  btnSendFile.addEventListener('click', () => {
    const fileToSend = role === 'host' ? hostFile : guestLocalFile;
    if (!fileToSend) {
      showToast('Load a video file first.');
      return;
    }
    if (!fileTransfer.offerFile(fileToSend)) {
      showToast('A transfer is already in progress or peer is disconnected.');
    }
  });

  btnDownloadFile.addEventListener('click', () => {
    if (!fileTransfer.requestPeerFile()) {
      showToast('Could not request file right now.');
    }
  });

  btnAcceptTransfer.addEventListener('click', () => fileTransfer.acceptOffer());
  btnDeclineTransfer.addEventListener('click', () => fileTransfer.declineOffer());
  btnCancelTransfer.addEventListener('click', () => fileTransfer.cancel('Cancelled'));
  videoFileInput.addEventListener('change', () => {
    const file = videoFileInput.files?.[0];
    if (file) {
      if (role === 'host') {
        loadHostVideoFile(file);
      } else if (role === 'guest' && streamMode === 'local') {
        loadGuestLocalVideoFile(file);
      }
    }
    videoFileInput.value = '';
  });

  btnPickSub.addEventListener('click', () => subFileInput.click());
  subFileInput.addEventListener('change', () => {
    const file = subFileInput.files?.[0];
    if (file) loadSubtitleFile(file);
    subFileInput.value = '';
  });

  // Drag-and-drop video or subtitles (Host always; Guest in 'local' mode)
  stage.addEventListener('dragover', (e) => {
    if (role !== 'host' && !(role === 'guest' && streamMode === 'local')) return;
    e.preventDefault();
    hostDropzone.classList.add('drag-over');
    guestLocalDropzone.classList.add('drag-over');
  });
  stage.addEventListener('dragleave', () => {
    hostDropzone.classList.remove('drag-over');
    guestLocalDropzone.classList.remove('drag-over');
  });
  stage.addEventListener('drop', (e) => {
    if (role !== 'host' && !(role === 'guest' && streamMode === 'local')) return;
    e.preventDefault();
    hostDropzone.classList.remove('drag-over');
    guestLocalDropzone.classList.remove('drag-over');
    const file = e.dataTransfer?.files?.[0];
    if (!file) return;
    if (file.name.toLowerCase().endsWith('.srt') || file.name.toLowerCase().endsWith('.vtt')) {
      loadSubtitleFile(file);
    } else if (role === 'host') {
      loadHostVideoFile(file);
    } else if (role === 'guest' && streamMode === 'local') {
      loadGuestLocalVideoFile(file);
    }
  });

  streamModeSelect.addEventListener('change', () => {
    if (role !== 'host') return;
    const val = streamModeSelect.value;
    streamMode = val === 'live' ? 'live' : val === 'local' ? 'local' : 'hybrid';
    syncEngine.setMode(streamMode);

    if (streamMode === 'local') {
      stopHostLiveCapture();
      transferStats.textContent = 'Sync only (local)';
      transferStats.classList.remove('hidden');
      hostDropHint.textContent =
        'Both peers load their own local copy of the same file. Only play/pause/seek commands are synced.';
    } else {
      transferStats.classList.add('hidden');
      hostDropHint.innerHTML =
        'Or click to select from your device (MP4, WebM, MOV, MKV).<br/>Share the room link above so your friend can join.';
    }

    if (peerConnected) {
      rtc.sendControl({ type: 'stream-mode', mode: streamMode });
      if (hostFile && hostFileMeta) {
        announceHostVideoToGuest();
      }
    }

    const label =
      streamMode === 'local'
        ? 'Both Have File (Sync Only — zero video streaming)'
        : streamMode === 'live'
          ? 'Live Stream (Adaptive)'
          : 'Original Quality (Hybrid P2P)';
    showToast(`Switched to ${label}`);
  });

  // Playback controls
  btnPlayPause.addEventListener('click', togglePlayPause);
  movieVideo.addEventListener('click', togglePlayPause);
  movieVideo.addEventListener('dblclick', () => btnFullscreen.click());

  btnBack10.addEventListener('click', () => {
    if (activeScreenSharer) return;
    syncEngine.localSeek(Math.max(0, getEffectiveTime() - 10));
  });
  btnFwd10.addEventListener('click', () => {
    if (activeScreenSharer) return;
    syncEngine.localSeek(getEffectiveTime() + 10);
  });

  btnUnlockAutoplay.addEventListener('click', () => {
    autoplayOverlay.classList.add('hidden');
    movieVideo.play().catch(() => {});
  });

  // Seek bar interactions
  seekContainer.addEventListener('pointerdown', (e) => {
    if (activeScreenSharer || getEffectiveDuration() <= 0) return;
    isDraggingSeek = true;
    seekContainer.setPointerCapture(e.pointerId);
    const { ratio } = seekFromPointerEvent(e);
    seekProgress.style.width = `${ratio * 100}%`;
    seekThumb.style.left = `${ratio * 100}%`;
  });

  seekContainer.addEventListener('pointermove', (e) => {
    const duration = getEffectiveDuration();
    if (duration <= 0) return;
    const { ratio, time } = seekFromPointerEvent(e);
    seekTooltip.textContent = formatTime(time);
    seekTooltip.style.left = `${ratio * 100}%`;
    seekTooltip.classList.remove('hidden');

    if (isDraggingSeek) {
      seekProgress.style.width = `${ratio * 100}%`;
      seekThumb.style.left = `${ratio * 100}%`;
    }
  });

  seekContainer.addEventListener('pointerleave', () => {
    if (!isDraggingSeek) seekTooltip.classList.add('hidden');
  });

  seekContainer.addEventListener('pointerup', (e) => {
    if (!isDraggingSeek) return;
    isDraggingSeek = false;
    seekTooltip.classList.add('hidden');
    const { time } = seekFromPointerEvent(e);
    syncEngine.localSeek(time);
  });

  // Movie volume
  movieVolumeSlider.addEventListener('input', () => {
    movieVideo.volume = Number(movieVolumeSlider.value);
    movieVideo.muted = movieVideo.volume === 0;
  });

  btnMuteMovie.addEventListener('click', () => {
    movieVideo.muted = !movieVideo.muted;
    movieVolumeSlider.value = movieVideo.muted ? '0' : String(movieVideo.volume || 1);
  });

  rateSelect.addEventListener('change', () => {
    if (activeScreenSharer) return;
    syncEngine.localSetRate(Number(rateSelect.value));
  });

  btnSubToggle.addEventListener('click', () => {
    subtitlesVisible = !subtitlesVisible;
    btnSubToggle.classList.toggle('active', subtitlesVisible);
    if (movieVideo.textTracks[0]) {
      movieVideo.textTracks[0].mode = subtitlesVisible ? 'showing' : 'hidden';
    }
  });

  // Video element events
  movieVideo.addEventListener('play', () => updatePlayPauseIcon(false));
  movieVideo.addEventListener('pause', () => {
    updatePlayPauseIcon(true);
    theaterView.classList.remove('idle-ui');
  });
  movieVideo.addEventListener('timeupdate', updateProgressUI);
  movieVideo.addEventListener('progress', updateProgressUI);
  movieVideo.addEventListener('loadedmetadata', () => {
    updateProgressUI();
    if (role === 'guest' && streamMode === 'hybrid') {
      guestReceiver.setMetadataReady(true);
      setTimeout(() => {
        if (
          role === 'guest' &&
          streamMode === 'hybrid' &&
          movieVideo.readyState >= 1 &&
          movieVideo.videoWidth === 0 &&
          movieVideo.duration > 0
        ) {
          showToast('Video codec not supported natively — requesting Live Stream mode...', 4000);
          rtc.sendControl({ type: 'media-unsupported', reason: 'Unsupported video codec' });
        }
      }, 1500);
    }
  });
  movieVideo.addEventListener('error', () => {
    if (role === 'guest' && streamMode === 'hybrid' && guestReceiver.meta) {
      const code = movieVideo.error?.code;
      showToast('Browser cannot decode this video format — requesting Live Stream mode...', 4000);
      rtc.sendControl({ type: 'media-unsupported', reason: `MediaError ${code || ''}`.trim() });
    }
  });
  movieVideo.addEventListener('waiting', () => syncEngine.notifyLocalWaiting());
  movieVideo.addEventListener('playing', () => syncEngine.notifyLocalCanPlay());
  movieVideo.addEventListener('canplay', () => syncEngine.notifyLocalCanPlay());

  // Call controls
  btnToggleMic.addEventListener('click', toggleMic);
  btnToggleCam.addEventListener('click', toggleCam);
  localCamSlot.addEventListener('click', () => {
    if (!callSwapped && rtc.getCallState().cam) {
      callSwapped = true;
      updateCallSwapUI();
    }
  });
  remoteCamSlot.addEventListener('click', () => {
    if (callSwapped) {
      callSwapped = false;
      updateCallSwapUI();
    }
  });
  callVolumeSlider.addEventListener('input', () => {
    remoteCallVideo.volume = Number(callVolumeSlider.value);
  });
  btnCollapseCall.addEventListener('click', () => {
    callPanel.classList.toggle('collapsed');
  });
  btnToggleCallPanel.addEventListener('click', () => {
    callPanel.classList.toggle('hidden');
  });

  // Chat controls
  btnToggleChat.addEventListener('click', () => {
    setChatOpen(chatPanel.classList.contains('hidden'));
  });
  btnCloseChat.addEventListener('click', () => setChatOpen(false));
  chatForm.addEventListener('submit', (e) => {
    e.preventDefault();
    sendChatMessage();
  });
  chatInput.addEventListener('focus', () => {
    theaterView.classList.remove('idle-ui');
  });
  chatInput.addEventListener('keydown', (e) => {
    if (e.key === 'Escape') {
      chatInput.blur();
      setChatOpen(false);
    }
  });

  // Fullscreen (full theater container so call PiP + chat + controls stay visible!)
  btnFullscreen.addEventListener('click', () => {
    if (!document.fullscreenElement) {
      theaterView.requestFullscreen?.().catch(() => {});
    } else {
      document.exitFullscreen?.().catch(() => {});
    }
  });

  // Idle mouse hide
  theaterView.addEventListener('mousemove', resetIdleTimer);
  theaterView.addEventListener('pointerdown', resetIdleTimer);

  // Keyboard shortcuts
  window.addEventListener('keydown', (e) => {
    if (theaterView.classList.contains('hidden')) return;
    if (e.target.tagName === 'INPUT' || e.target.tagName === 'TEXTAREA' || e.target.tagName === 'SELECT') return;

    if (e.code === 'Space') {
      e.preventDefault();
      if (!activeScreenSharer) togglePlayPause();
    } else if (e.code === 'ArrowLeft') {
      e.preventDefault();
      if (!activeScreenSharer) syncEngine.localSeek(Math.max(0, getEffectiveTime() - 10));
    } else if (e.code === 'ArrowRight') {
      e.preventDefault();
      if (!activeScreenSharer) syncEngine.localSeek(getEffectiveTime() + 10);
    } else if (e.key === 'f' || e.key === 'F') {
      btnFullscreen.click();
    } else if (e.key === 'm' || e.key === 'M') {
      btnMuteMovie.click();
    } else if (e.key === 't' || e.key === 'T') {
      e.preventDefault();
      setChatOpen(chatPanel.classList.contains('hidden'));
    } else if ((e.key === 'c' || e.key === 'C') && !btnSubToggle.classList.contains('hidden')) {
      btnSubToggle.click();
    }
  });

  initDraggableCallPanel();
}

// --- Boot ---
async function boot() {
  try {
    const savedName = localStorage.getItem('syncwatch_name');
    if (savedName) displayNameInput.value = savedName;
  } catch {
    // ignore
  }

  bindEvents();
  await initServiceWorker();

  const params = new URLSearchParams(location.search);
  const invitedRoom = params.get('room')?.trim().toUpperCase();
  if (invitedRoom) {
    inviteCodeDisplay.textContent = invitedRoom;
    roomCodeInput.value = invitedRoom;
    inviteBanner.classList.remove('hidden');
    standardLobby.classList.add('hidden');
  }

  try {
    await rtc.init();
  } catch {
    showLobbyError('Could not reach signaling server. Retrying automatically...');
  }
}

boot();
