# SyncWatch

A simple, cross-platform peer-to-peer synchronized video player with an integrated video & voice call.

- **Works on Windows & macOS (ARM / Apple Silicon & x86):** Runs directly in Chrome, Edge, Firefox, or Safari — nothing for your friend to install.
- **Three Streaming Modes:**
  - **Original Quality (P2P):** The host picks a local video file and streams raw 256 KB blocks directly peer-to-peer over a WebRTC DataChannel with read-ahead prefetching and local caching.
  - **Both Have File (Sync Only):** Both peers load their own local copy of the same file — zero video data is sent over the network, ideal for slower connections.
  - **Live Stream (Adaptive):** Captures and streams live video + audio over WebRTC when a peer's browser can't decode a format natively.
- **Resilient Reconnection:** Rooms stay alive across Wi-Fi drops, hotspot switches, and brief outages, automatically reconnecting WebSocket signaling and rebuilding the WebRTC connection without needing a new room.
- **Shared Controls & Sync:** Either peer can play, pause, seek, or adjust speed, with RTT compensation, smooth drift correction, and automatic pause/resume when buffering.
- **Live Chat:** Built-in collapsible chat panel (works in fullscreen) with unread notifications and keyboard shortcut (`T`).
- **Direct P2P File Transfer:** Send or download the loaded video file directly between peers with progress bar, speed, ETA, cancel button, and zero-RAM streaming downloads to disk (works for multi-GB files without Cloudflare HTTP upload limits).
- **Screen Sharing:** Either peer can share their screen (with optional tab/system audio), mutually exclusive with movie playback and locked to one sharer at a time.
- **Subtitles:** Drag-and-drop or select `.srt` / `.vtt` subtitle files — automatically synced to both viewers.
- **Built-in Video Call:** Toggle camera and microphone independently at any time, with separate **Movie** and **Call** volume sliders and a draggable PiP panel that stays visible in fullscreen.

## Quick Start (Local)

Requires [Node.js 18+](https://nodejs.org/).

```bash
npm install
npm start
```

Open `http://localhost:3000`.

## Sharing with a Friend Over the Internet

Because WebRTC camera/mic and Service Workers require HTTPS outside `localhost`, you have two easy options:

### Option A — Instant Free Tunnel (No account needed, zero server setup)
Run SyncWatch locally (`npm start`), then in a second terminal run [Cloudflare Tunnel](https://developers.cloudflare.com/cloudflare-one/connections/connect-networks/downloads/):

```bash
cloudflared tunnel --url http://localhost:3000
```

Send the generated `https://....trycloudflare.com` link to your friend. Create a room, click **Copy Link**, and send her the invite URL — she joins with one click.

### Option B — Always-On Free Hosting (Render / Railway / Fly.io)
Deploy this repository to any Node.js host (`npm start`). Only tiny signaling messages go through the server — your video file and video call always travel directly peer-to-peer between browsers.

## Optional Environment Variables

- `PORT` — HTTP port (default `3000`)
- `TURN_URL`, `TURN_USERNAME`, `TURN_CREDENTIAL` — Optional TURN relay server if either peer is behind a very strict corporate/mobile NAT
- `ICE_SERVERS_JSON` — Full JSON array overriding STUN/TURN configuration

## Running Automated Tests

Requires Chrome/Edge and `ffmpeg` installed:

```bash
npm test
```
