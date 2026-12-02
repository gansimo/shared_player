// Shared protocol constants, binary chunk encoding, and media utilities

export const BLOCK_SIZE = 256 * 1024; // 256 KB logical block
export const CHUNK_SIZE = 16 * 1024;  // 16 KB safe WebRTC DataChannel payload
export const HEADER_SIZE = 12;        // 4 (fileToken) + 4 (blockIndex) + 2 (chunkIndex) + 2 (totalChunks)
export const MAX_RANGE_WINDOW = 2 * 1024 * 1024; // 2 MB bounded 206 window for crisp seeking

export function encodeChunkPacket(fileToken, blockIndex, chunkIndex, totalChunks, payload) {
  const buf = new ArrayBuffer(HEADER_SIZE + payload.byteLength);
  const view = new DataView(buf);
  view.setUint32(0, fileToken >>> 0, false);
  view.setUint32(4, blockIndex >>> 0, false);
  view.setUint16(8, chunkIndex & 0xffff, false);
  view.setUint16(10, totalChunks & 0xffff, false);
  new Uint8Array(buf, HEADER_SIZE).set(payload);
  return buf;
}

export function decodeChunkPacket(arrayBuffer) {
  if (!(arrayBuffer instanceof ArrayBuffer) || arrayBuffer.byteLength < HEADER_SIZE) {
    return null;
  }
  const view = new DataView(arrayBuffer);
  const fileToken = view.getUint32(0, false);
  const blockIndex = view.getUint32(4, false);
  const chunkIndex = view.getUint16(8, false);
  const totalChunks = view.getUint16(10, false);
  const payload = new Uint8Array(arrayBuffer, HEADER_SIZE);
  return { fileToken, blockIndex, chunkIndex, totalChunks, payload };
}

export function parseRangeHeader(rangeHeader, fileSize, maxWindow = MAX_RANGE_WINDOW) {
  if (!rangeHeader || !rangeHeader.startsWith('bytes=')) {
    return {
      isPartial: false,
      start: 0,
      end: Math.max(0, fileSize - 1),
    };
  }

  const spec = rangeHeader.slice(6).split(',')[0].trim();
  const [rawStart, rawEnd] = spec.split('-');

  let start;
  let end;

  if (rawStart === '' && rawEnd !== '') {
    // Suffix range: bytes=-500
    const suffixLen = Number.parseInt(rawEnd, 10);
    if (!Number.isFinite(suffixLen) || suffixLen <= 0) return null;
    start = Math.max(0, fileSize - suffixLen);
    end = fileSize - 1;
  } else {
    start = Number.parseInt(rawStart, 10);
    if (!Number.isFinite(start) || start < 0 || start >= fileSize) return null;
    if (rawEnd === '' || rawEnd === undefined) {
      end = Math.min(fileSize - 1, start + maxWindow - 1);
    } else {
      const requestedEnd = Number.parseInt(rawEnd, 10);
      if (!Number.isFinite(requestedEnd) || requestedEnd < start) return null;
      end = Math.min(fileSize - 1, requestedEnd, start + maxWindow - 1);
    }
  }

  return { isPartial: true, start, end };
}

export function inferVideoMimeType(fileName = '', browserType = '') {
  if (browserType && browserType.startsWith('video/')) {
    return browserType;
  }
  const lower = fileName.toLowerCase();
  if (lower.endsWith('.mp4') || lower.endsWith('.m4v')) return 'video/mp4';
  if (lower.endsWith('.webm')) return 'video/webm';
  if (lower.endsWith('.mov')) return 'video/quicktime';
  if (lower.endsWith('.mkv')) return 'video/x-matroska';
  if (lower.endsWith('.ogv') || lower.endsWith('.ogg')) return 'video/ogg';
  return 'video/mp4';
}

export function srtToVtt(text) {
  const clean = String(text || '')
    .replace(/^\uFEFF/, '')
    .replace(/\r\n/g, '\n')
    .replace(/\r/g, '\n')
    .trim();

  if (clean.startsWith('WEBVTT')) {
    return clean + '\n';
  }

  // Convert SRT timestamp commas to WebVTT dots: 00:01:02,345 --> 00:01:04,567
  const converted = clean.replace(
    /(\d{1,2}:\d{2}:\d{2}),(\d{3})\s*-->\s*(\d{1,2}:\d{2}:\d{2}),(\d{3})/g,
    '$1.$2 --> $3.$4'
  );

  return `WEBVTT\n\n${converted}\n`;
}

export function formatTime(seconds) {
  if (!Number.isFinite(seconds) || seconds < 0) return '0:00';
  const total = Math.floor(seconds);
  const h = Math.floor(total / 3600);
  const m = Math.floor((total % 3600) / 60);
  const s = total % 60;
  const ss = String(s).padStart(2, '0');
  if (h > 0) {
    return `${h}:${String(m).padStart(2, '0')}:${ss}`;
  }
  return `${m}:${ss}`;
}

export function formatBytes(bytes) {
  if (!Number.isFinite(bytes) || bytes <= 0) return '0 B';
  const units = ['B', 'KB', 'MB', 'GB'];
  let idx = 0;
  let val = bytes;
  while (val >= 1024 && idx < units.length - 1) {
    val /= 1024;
    idx++;
  }
  return `${val.toFixed(idx === 0 ? 0 : 1)} ${units[idx]}`;
}

export function randomToken32() {
  const arr = new Uint32Array(1);
  crypto.getRandomValues(arr);
  return arr[0] || 1;
}
