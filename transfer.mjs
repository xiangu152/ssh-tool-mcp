import { randomUUID } from 'node:crypto';
import { constants } from 'node:fs';
import { link, lstat, open, unlink } from 'node:fs/promises';
import { posix } from 'node:path';
import { sync } from './rsync.mjs';

const list = { type: 'array', items: { type: 'string', minLength: 1, pattern: '^[^\\u0000-\\u001f\\u007f]+$' }, minItems: 1, uniqueItems: true };
const timeout = { type: 'integer', minimum: 0, maximum: 2147483647 };
const defaultIdle = 120_000;
export const syncOptions = {
  mode: { type: 'string', enum: ['auto', 'sftp', 'rsync'], description: 'auto: SFTP for one new file, rsync for directories or sync options. Select rsync to update an existing file.' },
  files: { ...list, description: 'Relative paths under the source directory, preserving hierarchy. No globbing or .. components.' },
  exclude: { ...list, description: 'rsync exclude patterns, e.g. [".git/", "*.tmp"].' },
  dryRun: { type: 'boolean', description: 'Preview rsync changes without writing to the destination.' },
  checksum: { type: 'boolean', description: 'Compare contents rather than size and modification time (rsync).' },
  timeoutMs: { ...timeout, description: 'Overall transfer deadline in ms (default 0: no total deadline).' },
  idleTimeoutMs: { ...timeout, minimum: 1, description: `Abort after this many ms without progress (default ${defaultIdle}).` },
  verbose: { type: 'boolean', description: 'Include bounded rsync itemized output in addition to summary statistics.' }
};

const validText = s => typeof s === 'string' && s.length > 0 && !/[\x00-\x1f\x7f]/.test(s);
async function plan(args) {
  const { host, direction, mode = 'auto', files, local, remote } = args;
  if (!validText(host) || !['upload', 'download'].includes(direction) || !syncOptions.mode.enum.includes(mode)) throw Error('无效的主机、传输方向或模式。');
  if (![local, remote].every(s => validText(s) && posix.isAbsolute(s))) throw Error('传输需要不含控制字符的绝对路径。');
  for (const key of ['timeoutMs', 'idleTimeoutMs']) {
    const n = args[key];
    if (n !== undefined && (!Number.isInteger(n) || n < syncOptions[key].minimum || n > timeout.maximum)) throw Error(`无效的 ${key}`);
  }
  for (const key of ['dryRun', 'checksum', 'verbose']) {
    if (args[key] !== undefined && typeof args[key] !== 'boolean') throw Error(`无效的 ${key}`);
  }
  for (const key of ['files', 'exclude']) {
    const names = args[key];
    if (names !== undefined && (!Array.isArray(names) || !names.length || !names.every(validText) || new Set(names).size !== names.length)) throw Error(`无效的 ${key}`);
  }
  for (const name of files ?? []) {
    if (name.replace(/\/$/, '').split('/').some(x => !x || x === '.' || x === '..')) throw Error('files 必须为源目录下的相对路径。');
  }
  const up = direction === 'upload';
  const stat = await lstat(local.replace(/\/+$/, '') || '/').catch(err => { if (err.code !== 'ENOENT') throw err; });
  if (up && !stat) throw Error('本地源路径不存在。');
  if (stat && !stat.isFile() && !stat.isDirectory()) throw Error('请选择普通文件或目录。');
  if (files && stat && !stat.isDirectory()) throw Error('files 需要目录路径。');
  if (!up && stat?.isFile() && mode !== 'rsync' && !args.dryRun) throw Error('本地文件已存在，更新请明确选择 rsync。');
  const useSync = !!(mode === 'rsync' || stat?.isDirectory() || remote.endsWith('/') || local.endsWith('/') || files || args.exclude || args.dryRun || args.checksum);
  if (mode === 'sftp' && useSync) throw Error('SFTP 仅传单个文件，不支持目录或 rsync 参数。');
  return { up, useSync };
}

// ssh2 callbacks may never arrive on a stalled channel. A late subsystem must
// be closed, not reused after the caller has already observed cancellation.
function call(signal, target, method, ...args) {
  signal.throwIfAborted();
  return new Promise((resolve, reject) => {
    const abort = () => reject(signal.reason);
    signal.addEventListener('abort', abort, { once: true });
    try {
      target[method](...args, (err, value) => {
        signal.removeEventListener('abort', abort);
        if (signal.aborted && method === 'sftp') value?.end();
        if (err) reject(err);
        else resolve(value);
      });
    } catch (err) {
      signal.removeEventListener('abort', abort);
      reject(err);
    }
  });
}

async function ensureParents(request, remote) {
  let dir = '';
  for (const part of posix.dirname(remote).split('/').filter(Boolean)) {
    dir += '/' + part;
    try {
      if (!(await request('stat', dir)).isDirectory()) throw Error(`远端不是目录：${dir}`);
    } catch (err) {
      if (err.code !== 2 && err.code !== 'ENOENT') throw err;
      try { await request('mkdir', dir); }
      catch (race) { if (!(await request('stat', dir)).isDirectory()) throw race; }
    }
  }
}

// Limit in-flight requests and never interpret a short read as a complete file.
async function copy(up, file, request, handle, size, signal) {
  if (!Number.isSafeInteger(size) || size < 0) throw Error('无法确认源文件长度。');
  const chunk = 32 * 1024;
  const buffer = Buffer.alloc(Math.min(size, 8 * chunk));
  for (let base = 0; base < size; base += buffer.length) {
    signal.throwIfAborted();
    const length = Math.min(size - base, buffer.length);
    if (up && (await file.read(buffer, 0, length, base)).bytesRead !== length) throw Error('本地源文件读取不完整。');
    const batch = [];
    for (let i = 0; i < length; i += chunk) {
      const slice = buffer.subarray(i, Math.min(i + chunk, length));
      batch.push(request(up ? 'write' : 'read', handle, slice, 0, slice.length, base + i).then(n => {
        if (!up && n !== slice.length) throw Error('远端源文件读取不完整。');
      }));
    }
    await Promise.all(batch);
    signal.throwIfAborted();
    if (!up && (await file.write(buffer, 0, length, base)).bytesWritten !== length) throw Error('本地文件写入不完整。');
  }
  await request('close', handle);
}

async function download(request, local, remote, size, signal) {
  const tmp = `${posix.dirname(local)}/.ssh-transfer-${randomUUID()}.part`;
  const handle = await request('open', remote, 'r');
  const file = await open(tmp, 'wx', 0o600);
  try {
    try { await copy(false, file, request, handle, size, signal); }
    finally { await file.close(); }
    signal.throwIfAborted();
    // rename() would replace a concurrent writer. link() atomically fails on EEXIST.
    await link(tmp, local);
  } finally {
    await unlink(tmp);
  }
  return size;
}

async function upload(request, local, remote, signal) {
  const file = await open(local, constants.O_RDONLY | constants.O_NOFOLLOW);
  try {
    const stat = await file.stat();
    if (!stat.isFile()) throw Error('SFTP 仅传普通文件。');
    await ensureParents(request, remote);
    const handle = await request('open', remote, 'wx', 0o600);
    await copy(true, file, request, handle, stat.size, signal);
    return stat.size;
  } finally { await file.close(); }
}

async function single(client, up, { local, remote, mode }, signal, progress) {
  const sftp = await call(signal, client, 'sftp');
  const lost = new AbortController();
  const active = AbortSignal.any([signal, lost.signal]);
  const fail = err => lost.abort(err instanceof Error ? err : Error('SFTP 通道意外关闭。'));
  sftp.on('error', fail).once('close', fail).once('end', fail);
  const request = async (method, ...args) => {
    const result = await call(active, sftp, method, ...args);
    progress();
    return result;
  };
  try {
    progress();
    let bytes;
    if (up) bytes = await upload(request, local, remote, active);
    else {
      const stat = await request('lstat', remote);
      if (stat.isDirectory() && mode !== 'sftp') return null;
      if (!stat.isFile()) throw Error('SFTP 仅传普通文件。');
      bytes = await download(request, local, remote, stat.size, active);
    }
    return { ok: true, mode: 'sftp', bytes };
  } finally {
    lost.abort();
    sftp.end();
  }
}

export async function transfer(args, withClient, signal = new AbortController().signal) {
  signal.throwIfAborted();
  const { up, useSync } = await plan(args);
  signal.throwIfAborted();
  const stop = new AbortController();
  const active = AbortSignal.any([signal, stop.signal]);
  const expire = kind => stop.abort(new Error(`传输${kind}超时`));
  const total = args.timeoutMs ? setTimeout(expire, args.timeoutMs, '总时长') : null;
  const idle = setTimeout(expire, args.idleTimeoutMs ?? defaultIdle, '空闲');
  const progress = () => { if (!active.aborted) idle.refresh(); };
  // While waiting for the pool, cancellation must also disarm any late callback.
  // Once connected, wait for the operation's own cleanup before returning.
  const waiting = Promise.withResolvers();
  const abortWait = () => waiting.reject(active.reason);
  active.addEventListener('abort', abortWait, { once: true });
  try {
    const operation = withClient(async client => {
      active.removeEventListener('abort', abortWait);
      active.throwIfAborted();
      progress();
      if (!useSync) {
        const result = await single(client, up, args, active, progress);
        if (result) return result;
      }
      return sync(client, up, args, active, progress);
    });
    return await Promise.race([operation, waiting.promise]);
  } finally {
    active.removeEventListener('abort', abortWait);
    clearTimeout(total);
    clearTimeout(idle);
    stop.abort();
  }
}
