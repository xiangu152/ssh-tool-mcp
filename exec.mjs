import { randomUUID } from 'node:crypto';
import { StringDecoder } from 'node:string_decoder';

const DEFAULT_TIMEOUT = 60_000;
const DEFAULT_LIMIT = 8192;
const STREAM_BYTES = 1024 * 1024;
const CACHE_BYTES = 16 * STREAM_BYTES;
const TTL = 5 * 60_000;

export const outputOptions = {
  timeoutMs: { type: 'integer', minimum: 1, maximum: 2147483647, default: DEFAULT_TIMEOUT, description: 'Command timeout in milliseconds.' },
  max_output: { type: 'integer', minimum: 1, default: DEFAULT_LIMIT, description: 'Combined Unicode character budget, stdout then stderr.' },
  tail: { type: 'integer', minimum: 1, description: 'Preview only the last N lines of each stream.' },
  output_id: { type: 'string', minLength: 1, description: 'In-memory output handle, valid for up to 5 minutes. Retains 1 MiB per stream (suffix for tail, otherwise prefix).' },
  offset: { type: 'integer', minimum: 0, default: 0, description: 'Unicode character offset in retained stdout followed by stderr.' },
};

// Copy data out of ssh2 buffers. Grow on demand, then discard excess bytes
// or overwrite the oldest bytes in tail mode. Never queue individual chunks.
class Capture {
  buffer = Buffer.alloc(0);
  size = 0;
  cursor = 0;
  dropped = false;

  constructor(tail) { this.tail = tail; }

  write = chunk => {
    if (this.dropped && !this.tail) return;
    const data = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk);
    const needed = this.size + data.length;
    if (needed > STREAM_BYTES) this.dropped = true;
    if (needed > this.buffer.length && this.buffer.length < STREAM_BYTES) {
      const capacity = Math.min(STREAM_BYTES, Math.max(4096, needed, this.size * 2));
      const next = Buffer.allocUnsafe(capacity);
      this.buffer.copy(next, 0, 0, this.size);
      this.buffer = next;
    }
    if (!this.tail || needed <= STREAM_BYTES) {
      this.size += data.copy(this.buffer, this.size);
    } else {
      if (data.length >= STREAM_BYTES) {
        data.copy(this.buffer, 0, data.length - STREAM_BYTES);
        this.cursor = 0;
      } else {
        const start = this.size < STREAM_BYTES ? this.size : this.cursor;
        const written = data.copy(this.buffer, start);
        data.copy(this.buffer, 0, written);
        this.cursor = (start + data.length) % STREAM_BYTES;
      }
      this.size = STREAM_BYTES;
    }
  };

  finish() {
    const bytes = this.cursor ? Buffer.concat([this.buffer.subarray(this.cursor), this.buffer.subarray(0, this.cursor)])
      : this.buffer.subarray(0, this.size);
    this.buffer = Buffer.alloc(0);
    if (!this.dropped) return bytes.toString();
    // Ignore an incomplete UTF-8 character at the retention boundary.
    if (!this.tail) return new StringDecoder('utf8').write(bytes);
    let start = 0;
    while ((bytes[start] & 0xc0) === 0x80) start++;
    return bytes.toString('utf8', start);
  }
}

// Sparse UTF-16 indices let even tiny pages seek by code point without
// rescanning a whole log or allocating an array of individual characters.
class Text {
  constructor(value) {
    this.value = value;
    this.length = value.length;
    if (!/[\uD800-\uDBFF]/.test(value)) return;
    this.index = [0];
    this.length = 0;
    for (let i = 0; i < value.length;) {
      i += value.codePointAt(i) > 0xffff ? 2 : 1;
      if (++this.length % 1024 === 0) this.index.push(i);
    }
  }

  position(n) {
    if (n >= this.length) return this.value.length;
    if (!this.index) return n;
    let i = this.index[Math.floor(n / 1024)];
    for (let k = n % 1024; k > 0; k--) i += this.value.codePointAt(i) > 0xffff ? 2 : 1;
    return i;
  }

  slice(start, end) { return this.value.slice(this.position(start), this.position(end)); }

  tail(lines) {
    let i = this.value.length - (this.value.endsWith('\n') ? 1 : 0);
    while (lines-- > 0) {
      if (i <= 0) return this;
      i = this.value.lastIndexOf('\n', i - 1);
      if (i < 0) return this;
    }
    return new Text(this.value.slice(i + 1));
  }
}

const cache = new Map();
let cacheBytes = 0;

function evict(now, incoming = 0) {
  for (const [id, item] of cache) {
    if (item.expires > now && cacheBytes + incoming <= CACHE_BYTES && cache.size + (incoming ? 1 : 0) <= 128) break;
    cache.delete(id);
    cacheBytes -= item.bytes;
  }
}

function save(stdout, stderr, dropped) {
  const id = randomUUID();
  const bytes = 2 * (stdout.value.length + stderr.value.length);
  const now = Date.now();
  evict(now, bytes);
  cache.set(id, { stdout, stderr, dropped, bytes, expires: now + TTL });
  cacheBytes += bytes;
  return id;
}

function page(out, err, offset, limit, tail = false) {
  const total = out.length + err.length;
  const end = Math.min(total, offset + limit);
  const a = tail ? Math.max(0, out.length - limit) : offset;
  const b = tail ? Math.max(0, total - limit) : Math.max(0, offset - out.length);
  return {
    stdout: out.slice(a, tail ? out.length : end),
    stderr: err.slice(b, tail ? err.length : Math.max(0, end - out.length)),
    next_offset: end < total ? end : null,
  };
}

function positive(n) { return Number.isSafeInteger(n) && n > 0; }

export function readOutput({ output_id, offset = 0, max_output = DEFAULT_LIMIT }) {
  if (!Number.isSafeInteger(offset) || offset < 0 || !positive(max_output)) {
    return { ok: false, error: 'Invalid offset or max_output' };
  }
  evict(Date.now());
  const item = cache.get(output_id);
  if (!item) return { ok: false, error: 'Unknown or expired output_id' };
  const result = page(item.stdout, item.stderr, offset, max_output);
  return { ok: true, ...result, ...(item.dropped && { capture_truncated: true }) };
}

function preview(out, err, limit, tail) {
  const stdout = new Text(out.finish());
  const stderr = new Text(err.finish());
  const dropped = out.dropped || err.dropped;
  const view = tail ? page(stdout.tail(tail), stderr.tail(tail), 0, limit, true) : page(stdout, stderr, 0, limit);
  const result = { stdout: view.stdout, stderr: view.stderr };
  if (dropped || view.stdout.length + view.stderr.length < stdout.value.length + stderr.value.length) {
    result.truncated = true;
    result.output_id = save(stdout, stderr, dropped);
    if (dropped) result.capture_truncated = true;
  }
  return result;
}

function closeChannel(channel) {
  // A pending exec callback can arrive after cancellation. The pooled client
  // belongs to the caller; only this command's channel may be closed here.
  channel.on('error', () => {});
  channel.stderr?.on('error', () => {});
  try { channel.close(); } catch { /* transport already gone */ }
}

export async function execute(client, args, signal) {
  const { command, timeoutMs = DEFAULT_TIMEOUT, max_output = DEFAULT_LIMIT, tail } = args;
  const failure = error => ({ ok: false, exitCode: null, stdout: '', stderr: '', error });
  if (typeof command !== 'string' || !command || !positive(timeoutMs) || timeoutMs > 2147483647 ||
      !positive(max_output) || (tail !== undefined && !positive(tail))) return failure('Invalid command or output options');
  if (signal?.aborted) return failure('Aborted before execution');

  return new Promise(resolve => {
    const out = new Capture(tail);
    const err = new Capture(tail);
    let channel, done = false, exitCode = null, exitSignal;
    const timer = setTimeout(() => finish(`Timed out after ${timeoutMs} ms`, true), timeoutMs);
    const onAbort = () => finish('Aborted');
    const onDisconnect = () => finish('SSH connection closed');
    const onError = error => finish(error?.message || String(error) || 'SSH error');
    function onExit(code, name) {
      if (Number.isInteger(code)) exitCode = code;
      else if (name) exitSignal = name;
    }
    function onClose(code, name) {
      onExit(code, name);
      finish(exitSignal ? `Terminated by ${exitSignal}` : undefined, false, true);
    }
    function finish(error, timedOut = false, closed = false) {
      if (done) return;
      done = true;
      clearTimeout(timer);
      signal?.removeEventListener('abort', onAbort);
      client.off('error', onError).off('end', onDisconnect).off('close', onDisconnect);
      if (channel) {
        channel.off('exit', onExit).off('close', onClose).off('error', onError).off('data', out.write);
        channel.stderr?.off('error', onError).off('data', err.write);
        if (!closed) closeChannel(channel);
      }
      if (exitCode === null && !exitSignal) error = `unknown outcome: ${error || 'channel closed without exit status'}`;
      const result = { ok: exitCode === 0 && !error, exitCode, ...preview(out, err, max_output, tail) };
      if (error) result.error = error;
      if (timedOut) result.timedOut = true;
      resolve(result);
    }

    signal?.addEventListener('abort', onAbort, { once: true });
    client.on('error', onError).on('end', onDisconnect).on('close', onDisconnect);
    try {
      client.exec(command, (error, stream) => {
        if (done) { if (stream) closeChannel(stream); return; }
        if (error) return onError(error);
        channel = stream;
        channel.on('error', onError).on('exit', onExit).on('close', onClose);
        channel.stderr?.on('error', onError).on('data', err.write);
        channel.on('data', out.write);
      });
    } catch (error) { onError(error); }
  });
}
