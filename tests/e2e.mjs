import assert from 'node:assert/strict';
import crypto from 'node:crypto';
import { spawn, execFileSync } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { chromium } from 'playwright-core';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const ROOT = path.resolve(__dirname, '..');
const FIXTURES_DIR = path.join(__dirname, '.fixtures');
const TEST_VIDEO = path.join(FIXTURES_DIR, 'sample.mp4');
const TEST_SRT = path.join(FIXTURES_DIR, 'sample.srt');
const PORT = 3456;
const BASE_URL = `http://localhost:${PORT}`;

function findChromeExecutable() {
  const candidates = [
    process.env.CHROME_PATH,
    'C:\\Program Files\\Google\\Chrome\\Application\\chrome.exe',
    'C:\\Program Files (x86)\\Google\\Chrome\\Application\\chrome.exe',
    'C:\\Program Files (x86)\\Microsoft\\Edge\\Application\\msedge.exe',
    'C:\\Program Files\\Microsoft\\Edge\\Application\\msedge.exe',
    '/Applications/Google Chrome.app/Contents/MacOS/Google Chrome',
    '/usr/bin/google-chrome',
    '/usr/bin/chromium',
  ].filter(Boolean);

  for (const p of candidates) {
    if (fs.existsSync(p)) return p;
  }
  throw new Error('Could not find Chrome or Edge executable. Set CHROME_PATH env var.');
}

function ensureFixtures() {
  fs.mkdirSync(FIXTURES_DIR, { recursive: true });

  if (!fs.existsSync(TEST_VIDEO)) {
    console.log('[setup] Generating 20s 720p test MP4 with ffmpeg...');
    execFileSync(
      'ffmpeg',
      [
        '-y',
        '-f', 'lavfi', '-i', 'testsrc2=size=1280x720:rate=30:duration=20',
        '-f', 'lavfi', '-i', 'sine=frequency=440:duration=20',
        '-c:v', 'libx264', '-preset', 'ultrafast', '-b:v', '900k', '-pix_fmt', 'yuv420p',
        '-c:a', 'aac', '-b:a', '96k',
        TEST_VIDEO,
      ],
      { stdio: 'pipe' }
    );
  }

  fs.writeFileSync(
    TEST_SRT,
    [
      '1',
      '00:00:00,500 --> 00:00:05,000',
      'Hello from SyncWatch subtitles!',
      '',
      '2',
      '00:00:06,000 --> 00:00:15,000',
      'Synchronized playback across peers.',
      '',
    ].join('\n'),
    'utf8'
  );
}

async function startServer() {
  const child = spawn(process.execPath, [path.join(ROOT, 'server.js')], {
    env: { ...process.env, PORT: String(PORT) },
    stdio: ['ignore', 'pipe', 'pipe'],
  });

  await new Promise((resolve, reject) => {
    const timeout = setTimeout(() => reject(new Error('Server startup timeout')), 8000);
    child.stdout.on('data', (chunk) => {
      if (chunk.toString().includes('listening')) {
        clearTimeout(timeout);
        resolve();
      }
    });
    child.on('exit', (code) => {
      clearTimeout(timeout);
      reject(new Error(`Server exited prematurely with code ${code}`));
    });
  });

  return child;
}

async function stopServer(child) {
  if (!child || child.killed) return;
  await new Promise((resolve) => {
    child.once('exit', resolve);
    child.kill();
    setTimeout(resolve, 2000);
  });
}

async function waitForCondition(page, fn, arg, timeoutMs = 15000, label = 'condition') {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    const ok = await page.evaluate(fn, arg);
    if (ok) return true;
    await page.waitForTimeout(150);
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for ${label}`);
}

async function run() {
  ensureFixtures();
  const chromePath = findChromeExecutable();
  console.log(`[setup] Using browser: ${chromePath}`);
  console.log(`[setup] Test video size: ${(fs.statSync(TEST_VIDEO).size / 1024).toFixed(1)} KB`);

  let serverProc = await startServer();
  let browser;

  try {
    browser = await chromium.launch({
      executablePath: chromePath,
      headless: true,
      args: [
        '--use-fake-ui-for-media-stream',
        '--use-fake-device-for-media-stream',
        '--autoplay-policy=no-user-gesture-required',
        '--no-sandbox',
      ],
    });

    const hostCtx = await browser.newContext({ permissions: ['camera', 'microphone'], acceptDownloads: true });
    const guestCtx = await browser.newContext({ permissions: ['camera', 'microphone'], acceptDownloads: true });
    const hostPage = await hostCtx.newPage();
    const guestPage = await guestCtx.newPage();

    const errors = [];
    hostPage.on('pageerror', (e) => errors.push(`[host pageerror] ${e.message}`));
    guestPage.on('pageerror', (e) => errors.push(`[guest pageerror] ${e.message}`));

    // 1. Host creates room (with display name)
    console.log('[test 1] Room creation & invite link join...');
    await hostPage.goto(BASE_URL, { waitUntil: 'networkidle' });
    await hostPage.fill('#displayNameInput', 'Marco');
    await hostPage.click('#btnCreateRoom');
    await hostPage.waitForSelector('#theaterView:not(.hidden)');
    const roomCode = (await hostPage.textContent('#roomCodeBadge')).trim();
    assert.match(roomCode, /^[A-Z0-9]{6}$/, `Expected 6-char room code, got: ${roomCode}`);

    // Guest opens invite link, enters display name, joins with 1 click
    await guestPage.goto(`${BASE_URL}/?room=${roomCode}`, { waitUntil: 'networkidle' });
    await guestPage.waitForSelector('#inviteBanner:not(.hidden)');
    const displayedInvite = (await guestPage.textContent('#inviteCodeDisplay')).trim();
    assert.equal(displayedInvite, roomCode);
    await guestPage.fill('#displayNameInput', 'Sofia');
    await guestPage.click('#btnJoinInvited');
    await guestPage.waitForSelector('#theaterView:not(.hidden)');

    await waitForCondition(
      hostPage,
      () => document.getElementById('connDot').classList.contains('connected'),
      null,
      15000,
      'host P2P connected'
    );
    await waitForCondition(
      guestPage,
      () => document.getElementById('connDot').classList.contains('connected'),
      null,
      15000,
      'guest P2P connected'
    );
    console.log('  PASS: WebRTC P2P connected between Host and Guest');

    // 2. Scenario 3 Hybrid P2P Progressive File Streaming
    console.log('[test 2] Hybrid P2P progressive video streaming (Host -> Guest)...');
    await hostPage.setInputFiles('#videoFileInput', TEST_VIDEO);

    await waitForCondition(
      guestPage,
      () => {
        const v = document.getElementById('movieVideo');
        return v && v.readyState >= 2 && v.videoWidth === 1280 && v.videoHeight === 720 && v.duration > 18;
      },
      null,
      20000,
      'guest hybrid video metadata & first frame ready'
    );
    const guestSrc = await guestPage.evaluate(() => document.getElementById('movieVideo').src);
    assert.ok(guestSrc.includes('/p2p-media/'), `Expected Service Worker P2P URL, got ${guestSrc}`);
    console.log('  PASS: Guest loaded full 1280x720 20s video via Hybrid P2P DataChannel + Service Worker');

    // 3. Shared Play, Seek, Pause, and Rate Sync
    console.log('[test 3] Synchronized Play / Seek / Pause / Rate (bidirectional)...');
    await hostPage.click('#btnPlayPause');

    await waitForCondition(
      guestPage,
      () => {
        const v = document.getElementById('movieVideo');
        return !v.paused && v.currentTime > 1.2;
      },
      null,
      10000,
      'guest playing and advancing'
    );

    const [hostT1, guestT1] = await Promise.all([
      hostPage.evaluate(() => document.getElementById('movieVideo').currentTime),
      guestPage.evaluate(() => document.getElementById('movieVideo').currentTime),
    ]);
    assert.ok(
      Math.abs(hostT1 - guestT1) < 1.0,
      `Expected tight sync during playback, host=${hostT1.toFixed(2)}s guest=${guestT1.toFixed(2)}s`
    );

    await hostPage.click('#btnFwd10');
    await waitForCondition(
      guestPage,
      () => document.getElementById('movieVideo').currentTime >= 9.5,
      null,
      10000,
      'guest synced to host +10s seek'
    );

    await guestPage.click('#btnPlayPause');
    await waitForCondition(
      hostPage,
      () => document.getElementById('movieVideo').paused === true,
      null,
      8000,
      'host paused by guest'
    );

    await guestPage.click('#btnBack10');
    await waitForCondition(
      hostPage,
      () => document.getElementById('movieVideo').currentTime < 6.0,
      null,
      8000,
      'host rewound by guest'
    );

    await hostPage.selectOption('#rateSelect', '1.5');
    await waitForCondition(
      guestPage,
      () => Math.abs(document.getElementById('movieVideo').playbackRate - 1.5) < 0.05,
      null,
      8000,
      'guest playback rate synced to 1.5x'
    );
    await hostPage.selectOption('#rateSelect', '1');
    console.log('  PASS: Bidirectional Play, Pause, Seek, and Speed sync verified');

    // 4. Subtitles Sync (.srt -> .vtt)
    console.log('[test 4] Subtitles (.srt -> .vtt) sync...');
    await hostPage.setInputFiles('#subFileInput', TEST_SRT);
    await waitForCondition(
      guestPage,
      () => {
        const v = document.getElementById('movieVideo');
        return v.textTracks.length > 0 && v.textTracks[0].mode === 'showing';
      },
      null,
      8000,
      'guest subtitles active'
    );
    console.log('  PASS: Subtitles converted and synced to Guest');

    // 5. Video Call: Enable/Disable Camera & Microphone
    console.log('[test 5] Video call (Camera & Microphone toggle both directions)...');
    await hostPage.click('#btnToggleCam');
    await hostPage.click('#btnToggleMic');

    await waitForCondition(
      guestPage,
      () => {
        const rv = document.getElementById('remoteCallVideo');
        const placeholderHidden = document
          .getElementById('remoteCallPlaceholder')
          .classList.contains('hidden');
        return placeholderHidden && rv.videoWidth > 0 && rv.videoHeight > 0;
      },
      null,
      12000,
      'guest receiving host camera stream'
    );

    await guestPage.click('#btnToggleCam');
    await guestPage.click('#btnToggleMic');

    await waitForCondition(
      hostPage,
      () => {
        const rv = document.getElementById('remoteCallVideo');
        const placeholderHidden = document
          .getElementById('remoteCallPlaceholder')
          .classList.contains('hidden');
        return placeholderHidden && rv.videoWidth > 0 && rv.videoHeight > 0;
      },
      null,
      12000,
      'host receiving guest camera stream'
    );

    await hostPage.click('#btnToggleCam');
    await waitForCondition(
      guestPage,
      () => !document.getElementById('remoteCallPlaceholder').classList.contains('hidden'),
      null,
      8000,
      'guest sees peer camera off placeholder'
    );

    await guestPage.click('#btnToggleMic');
    await waitForCondition(
      hostPage,
      () => !document.getElementById('remoteMicBadge').classList.contains('hidden'),
      null,
      8000,
      'host sees peer mic off badge'
    );
    console.log('  PASS: Bidirectional Video Call camera & mic toggles verified');

    // 6. Scenario 1 Live Stream Fallback Mode
    console.log('[test 6] Live Stream (Adaptive canvas+audio) mode...');
    await hostPage.selectOption('#streamModeSelect', 'live');
    await hostPage.click('#btnPlayPause');

    await waitForCondition(
      guestPage,
      () => {
        const v = document.getElementById('movieVideo');
        return v.srcObject && v.videoWidth > 0 && v.videoHeight > 0;
      },
      null,
      15000,
      'guest receiving live movie frames'
    );

    await guestPage.click('#btnPlayPause');
    await waitForCondition(
      hostPage,
      () => document.getElementById('movieVideo').paused === true,
      null,
      8000,
      'host paused by guest in live mode'
    );
    console.log('  PASS: Live Stream adaptive mode + remote guest control verified');

    // 7. Live Chat (unread badge, bidirectional messaging, spacebar doesn't toggle video)
    console.log('[test 7] In-player live chat (unread badge + bidirectional)...');
    await hostPage.click('#btnToggleChat');
    await hostPage.fill('#chatInput', 'Hey Sofia, ready for the movie?');
    await hostPage.press('#chatInput', 'Enter');

    await waitForCondition(
      guestPage,
      () => {
        const badge = document.getElementById('chatUnreadBadge');
        return !badge.classList.contains('hidden') && badge.textContent.trim() === '1';
      },
      null,
      8000,
      'guest unread badge shows 1'
    );

    await guestPage.click('#btnToggleChat');
    await waitForCondition(
      guestPage,
      () => {
        const badgeHidden = document.getElementById('chatUnreadBadge').classList.contains('hidden');
        const text = document.getElementById('chatMessages').textContent;
        return badgeHidden && text.includes('Hey Sofia, ready for the movie?') && text.includes('Marco');
      },
      null,
      8000,
      'guest chat opened, badge cleared, message displayed'
    );

    // Ensure typing spaces in chat does NOT unpause the video
    await guestPage.type('#chatInput', 'Yes let us start now!');
    await guestPage.press('#chatInput', 'Enter');
    const hostPausedAfterChat = await hostPage.evaluate(() => document.getElementById('movieVideo').paused);
    assert.equal(hostPausedAfterChat, true, 'Typing spaces in chat must not toggle video playback');

    await waitForCondition(
      hostPage,
      () => {
        const text = document.getElementById('chatMessages').textContent;
        return text.includes('Yes let us start now!') && text.includes('Sofia');
      },
      null,
      8000,
      'host received guest chat message'
    );
    console.log('  PASS: Live chat unread badge, sender names, and safe keyboard input verified');

    // 8. Scenario 2: Both Have File (Sync Only) Mode
    console.log('[test 8] Both Have File (Sync Only) mode...');
    await hostPage.selectOption('#streamModeSelect', 'local');

    await waitForCondition(
      guestPage,
      () => !document.getElementById('guestLocalDropzone').classList.contains('hidden'),
      null,
      8000,
      'guest sees Both Have File local dropzone'
    );

    await guestPage.setInputFiles('#videoFileInput', TEST_VIDEO);
    await waitForCondition(
      guestPage,
      () => {
        const v = document.getElementById('movieVideo');
        return v.src.startsWith('blob:') && v.readyState >= 2 && v.videoWidth === 1280;
      },
      null,
      10000,
      'guest loaded local blob video'
    );

    // Play & seek sync in local mode (zero P2P video transfer)
    await hostPage.click('#btnPlayPause');
    await waitForCondition(
      guestPage,
      () => !document.getElementById('movieVideo').paused && document.getElementById('movieVideo').currentTime > 0.8,
      null,
      8000,
      'guest playing in sync in local mode'
    );

    await guestPage.click('#btnFwd10');
    await waitForCondition(
      hostPage,
      () => document.getElementById('movieVideo').currentTime >= 9.0,
      null,
      8000,
      'host synced to guest seek in local mode'
    );

    await hostPage.click('#btnPlayPause');
    await waitForCondition(
      guestPage,
      () => document.getElementById('movieVideo').paused === true,
      null,
      8000,
      'guest paused by host in local mode'
    );
    console.log('  PASS: Both Have File (Sync Only) local playback + bidirectional sync verified');

    // 9. Resilient Reconnection (full disconnect + server restart + room reclaim)
    console.log('[test 9] Resilient reconnection after full disconnect & server restart...');
    await stopServer(serverProc);

    // Wait 2.5s while signaling server is completely down (simulates Wi-Fi drop / hotspot switch)
    await hostPage.waitForTimeout(2500);
    serverProc = await startServer();

    // Both clients must automatically reconnect WS, reclaim the SAME room code, and keep working!
    await waitForCondition(
      hostPage,
      () => document.getElementById('connDot').classList.contains('connected'),
      null,
      15000,
      'host auto-reconnected to same room'
    );
    await waitForCondition(
      guestPage,
      () => document.getElementById('connDot').classList.contains('connected'),
      null,
      15000,
      'guest auto-reconnected to same room'
    );

    // Verify room code is unchanged and chat + sync still work seamlessly!
    const hostRoomAfter = (await hostPage.textContent('#roomCodeBadge')).trim();
    const guestRoomAfter = (await guestPage.textContent('#roomCodeBadge')).trim();
    assert.equal(hostRoomAfter, roomCode, 'Host room code should remain unchanged after reconnect');
    assert.equal(guestRoomAfter, roomCode, 'Guest room code should remain unchanged after reconnect');

    await hostPage.fill('#chatInput', 'Back online after wifi switch!');
    await hostPage.press('#chatInput', 'Enter');
    await waitForCondition(
      guestPage,
      () => document.getElementById('chatMessages').textContent.includes('Back online after wifi switch!'),
      null,
      8000,
      'chat works after full reconnect'
    );

    // Also test Guest full disconnect (reload simulating new network/IP & brand-new RTCPeerConnection)
    await guestPage.reload({ waitUntil: 'networkidle' });
    await guestPage.waitForSelector('#inviteBanner:not(.hidden)');
    await guestPage.click('#btnJoinInvited');
    await waitForCondition(
      guestPage,
      () => document.getElementById('connDot').classList.contains('connected'),
      null,
      15000,
      'guest rejoined same room after reload'
    );
    await waitForCondition(
      hostPage,
      () => document.getElementById('connDot').classList.contains('connected'),
      null,
      15000,
      'host P2P re-established with reloaded guest'
    );

    // Verify chat works over the freshly rebuilt RTCPeerConnection
    await guestPage.click('#btnToggleChat');
    await guestPage.fill('#chatInput', 'Reconnected with brand new P2P!');
    await guestPage.press('#chatInput', 'Enter');
    await waitForCondition(
      hostPage,
      () => document.getElementById('chatMessages').textContent.includes('Reconnected with brand new P2P!'),
      null,
      8000,
      'host received chat over freshly rebuilt P2P'
    );
    console.log('  PASS: Full disconnect auto-reconnect & brand-new P2P rebuild verified');

    // 10. Full File Transfer (Host -> Guest push & Guest -> Host pull, SHA-256 verified!)
    console.log('[test 10] Direct P2P file transfer (Send File + Download, SHA-256 check)...');
    const expectedHash = crypto.createHash('sha256').update(fs.readFileSync(TEST_VIDEO)).digest('hex');

    // 10a: Host clicks "Send File" -> Guest accepts -> streaming download to disk
    await waitForCondition(
      hostPage,
      () => !document.getElementById('btnSendFile').classList.contains('hidden'),
      null,
      8000,
      'host Send File button visible'
    );
    await hostPage.click('#btnSendFile');

    await waitForCondition(
      guestPage,
      () =>
        !document.getElementById('transferBanner').classList.contains('hidden') &&
        !document.getElementById('transferOfferActions').classList.contains('hidden'),
      null,
      8000,
      'guest sees incoming file offer banner'
    );

    const downloadPromise1 = guestPage.waitForEvent('download', { timeout: 20000 });
    await guestPage.click('#btnAcceptTransfer');
    const download1 = await downloadPromise1;
    assert.equal(download1.suggestedFilename(), 'sample.mp4');
    const savedPath1 = path.join(FIXTURES_DIR, 'downloaded_push.mp4');
    await download1.saveAs(savedPath1);

    const actualHash1 = crypto.createHash('sha256').update(fs.readFileSync(savedPath1)).digest('hex');
    assert.equal(actualHash1, expectedHash, 'Downloaded file SHA-256 mismatch on Host push');

    // Wait for completion notice on Host
    await waitForCondition(
      hostPage,
      () => document.getElementById('chatMessages').textContent.includes('Sent sample.mp4'),
      null,
      8000,
      'host received transfer completion confirmation'
    );

    // 10b: Guest clicks top-bar "Download" button to pull the file directly
    await waitForCondition(
      guestPage,
      () => !document.getElementById('btnDownloadFile').classList.contains('hidden'),
      null,
      8000,
      'guest Download button visible'
    );
    const downloadPromise2 = guestPage.waitForEvent('download', { timeout: 20000 });
    await guestPage.click('#btnDownloadFile');
    const download2 = await downloadPromise2;
    const savedPath2 = path.join(FIXTURES_DIR, 'downloaded_pull.mp4');
    await download2.saveAs(savedPath2);

    const actualHash2 = crypto.createHash('sha256').update(fs.readFileSync(savedPath2)).digest('hex');
    assert.equal(actualHash2, expectedHash, 'Downloaded file SHA-256 mismatch on Guest pull');
    console.log('  PASS: Host push & Guest pull file transfers verified byte-for-byte (SHA-256 match!)');

    // 11. Screen Share (mutually exclusive with movie; only one peer can share at a time)
    console.log('[test 11] Screen share (mutual exclusion + single-sharer lock, both directions)...');
    const installFakeDisplayMedia = (color) => {
      navigator.mediaDevices.getDisplayMedia = async () => {
        const c = document.createElement('canvas');
        c.width = 640;
        c.height = 360;
        const ctx = c.getContext('2d');
        let frame = 0;
        const draw = () => {
          ctx.fillStyle = color;
          ctx.fillRect(0, 0, c.width, c.height);
          ctx.fillStyle = '#ffffff';
          ctx.fillRect((frame * 8) % 600, 140, 40, 80);
          frame++;
        };
        draw();
        const timer = setInterval(draw, 50);
        const stream = c.captureStream(20);
        stream.getVideoTracks()[0].addEventListener('ended', () => clearInterval(timer));
        return stream;
      };
    };

    await hostPage.evaluate(installFakeDisplayMedia, '#1d4ed8');
    await guestPage.evaluate(installFakeDisplayMedia, '#15803d');

    // 11a: Host starts screen sharing
    await hostPage.click('#btnShareScreen');

    await waitForCondition(
      guestPage,
      () => {
        const v = document.getElementById('movieVideo');
        const btn = document.getElementById('btnShareScreen');
        const bar = document.getElementById('controlsBar');
        return (
          v.srcObject &&
          v.videoWidth > 0 &&
          btn.disabled === true &&
          bar.classList.contains('screen-mode')
        );
      },
      null,
      12000,
      'guest receiving host screen share with single-sharer lock & movie controls disabled'
    );

    const hostScreenState = await hostPage.evaluate(() => ({
      btnText: document.getElementById('btnShareScreen').textContent.trim(),
      mutedPreview: document.getElementById('movieVideo').muted,
      modeDisabled: document.getElementById('streamModeSelect').disabled,
      screenModeBar: document.getElementById('controlsBar').classList.contains('screen-mode'),
    }));
    assert.equal(hostScreenState.btnText, 'Stop Sharing');
    assert.equal(hostScreenState.mutedPreview, true);
    assert.equal(hostScreenState.modeDisabled, true);
    assert.equal(hostScreenState.screenModeBar, true);

    // 11b: Host stops sharing -> both return to movie state & guest button re-enables
    await hostPage.click('#btnShareScreen');
    await waitForCondition(
      guestPage,
      () =>
        document.getElementById('btnShareScreen').disabled === false &&
        !document.getElementById('controlsBar').classList.contains('screen-mode'),
      null,
      8000,
      'guest screen-share lock cleared after host stopped sharing'
    );

    // 11c: Guest starts screen sharing -> Host views Guest screen & Host's Share/Load Video disabled
    await guestPage.click('#btnShareScreen');
    await waitForCondition(
      hostPage,
      () => {
        const v = document.getElementById('movieVideo');
        const shareBtn = document.getElementById('btnShareScreen');
        const pickBtn = document.getElementById('btnPickVideo');
        const bar = document.getElementById('controlsBar');
        return (
          v.srcObject &&
          v.videoWidth > 0 &&
          shareBtn.disabled === true &&
          pickBtn.disabled === true &&
          bar.classList.contains('screen-mode')
        );
      },
      null,
      12000,
      'host receiving guest screen share with single-sharer & movie mutual-exclusion lock'
    );

    // 11d: Guest stops sharing -> Host movie restored & controls re-enabled
    await guestPage.click('#btnShareScreen');
    await waitForCondition(
      hostPage,
      () => {
        const v = document.getElementById('movieVideo');
        return (
          document.getElementById('btnShareScreen').disabled === false &&
          document.getElementById('btnPickVideo').disabled === false &&
          !document.getElementById('controlsBar').classList.contains('screen-mode') &&
          v.src.startsWith('blob:')
        );
      },
      null,
      8000,
      'host movie restored and controls re-enabled after guest stopped sharing'
    );
    console.log('  PASS: Bidirectional screen share, mutual exclusion, and single-sharer lock verified');

    // 12. Call Box Resize & Click Small Camera to Swap Main Camera
    console.log('[test 12] Resizable call box & click small camera to swap main/PiP...');
    // Ensure host camera is ON so small PiP is visible
    const hostCamOn = await hostPage.evaluate(() =>
      document.getElementById('btnToggleCam').classList.contains('active')
    );
    if (!hostCamOn) {
      await hostPage.click('#btnToggleCam');
    }
    await waitForCondition(
      hostPage,
      () => !document.getElementById('localCamSlot').classList.contains('hidden'),
      null,
      8000,
      'host local small camera visible'
    );

    // Click small local camera -> local becomes main, remote becomes small PiP
    const beforeSwap = await hostPage.evaluate(() => ({
      swapped: document.getElementById('callMediaArea').classList.contains('swapped'),
      localW: document.getElementById('localCamSlot').getBoundingClientRect().width,
      remoteW: document.getElementById('remoteCamSlot').getBoundingClientRect().width,
    }));
    assert.equal(beforeSwap.swapped, false);
    assert.ok(beforeSwap.remoteW > beforeSwap.localW, 'Remote should initially be larger than local PiP');

    await hostPage.click('#localCamSlot');
    const afterSwap = await hostPage.evaluate(() => ({
      swapped: document.getElementById('callMediaArea').classList.contains('swapped'),
      localW: document.getElementById('localCamSlot').getBoundingClientRect().width,
      remoteW: document.getElementById('remoteCamSlot').getBoundingClientRect().width,
    }));
    assert.equal(afterSwap.swapped, true);
    assert.ok(afterSwap.localW > afterSwap.remoteW, 'Local should become main camera after clicking small PiP');

    // Click small remote camera -> swaps back to remote as main
    await hostPage.click('#remoteCamSlot');
    const swappedBack = await hostPage.evaluate(() => ({
      swapped: document.getElementById('callMediaArea').classList.contains('swapped'),
      localW: document.getElementById('localCamSlot').getBoundingClientRect().width,
      remoteW: document.getElementById('remoteCamSlot').getBoundingClientRect().width,
    }));
    assert.equal(swappedBack.swapped, false);
    assert.ok(swappedBack.remoteW > swappedBack.localW, 'Remote should return to main camera');

    // Drag NW corner resize handle outward to enlarge call box
    const initialBox = await hostPage.locator('#callPanel').boundingBox();
    const nwHandle = await hostPage.locator('#callResizeNW').boundingBox();
    await hostPage.mouse.move(nwHandle.x + nwHandle.width / 2, nwHandle.y + nwHandle.height / 2);
    await hostPage.mouse.down();
    await hostPage.mouse.move(nwHandle.x - 140, nwHandle.y - 80, { steps: 6 });
    await hostPage.mouse.up();
    const resizedBox = await hostPage.locator('#callPanel').boundingBox();
    assert.ok(
      resizedBox.width >= initialBox.width + 100,
      `Expected call box to widen on NW resize: before=${initialBox.width}, after=${resizedBox.width}`
    );
    console.log(
      `  PASS: Camera swap (main <-> PiP) and call box resize (${Math.round(initialBox.width)}px -> ${Math.round(resizedBox.width)}px) verified`
    );

    assert.equal(errors.length, 0, `Unexpected browser page errors:\n${errors.join('\n')}`);
    console.log('\nALL 12 END-TO-END TESTS PASSED!');
  } finally {
    if (browser) await browser.close();
    await stopServer(serverProc);
  }
}

run().catch((err) => {
  console.error('\nTEST FAILED:', err);
  process.exit(1);
});
