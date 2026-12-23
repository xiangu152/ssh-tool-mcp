// rsync -e transport: a one-use private socket to an exec channel on the pooled SSH connection.
import { spawn } from 'node:child_process';
import { createServer, createConnection } from 'node:net';
import { once } from 'node:events';
import { mkdtemp, rm, symlink, writeFile } from 'node:fs/promises';
import { join } from 'node:path';

// The subprocess receives only the placeholder endpoint generated below, not SSH credentials.
if (import.meta.main) {
  const sock = createConnection('channel');
  sock.on('error',()=>process.exit(1));
  process.stdout.on('error',()=>process.exit(1));
  sock.write(JSON.stringify(process.argv.slice(2))+'\n');
  sock.once('data', data=>{
    if (data[0]!==1) process.exit(1);
    if (data.length>1) process.stdout.write(data.subarray(1));
    sock.pipe(process.stdout,{end:false});
    process.stdin.pipe(sock);
  });
  sock.on('end',()=>{ process.stdin.unpipe(sock); process.stdin.destroy(); sock.end(); });
}

const quote = value => "'" + value.replaceAll("'", "'\\''") + "'";
const slash = path => path.endsWith('/') ? path : path+'/';
function command(line,up,path) {
  const [host,program,...parts]=JSON.parse(line);
  if (host!=='bridge' || program!=='rsync' || parts[0]!=='--server' || parts.includes('--sender')===up || !parts.every(x=>typeof x==='string') ||
      parts.at(-2)!=='.' || parts.at(-1)!=='/sync/' || !parts.slice(0,-2).every(x=>/^(-[rtcindR]+(?:e\.[a-zA-Z]*)?|--(sender|server|dirs|relative|files-from=-|from0|log-format=%i))$/.test(x))) {
    throw Error('不支持的本机 rsync 协议参数。');
  }
  return 'rsync '+[...parts.slice(0,-1),path].map(quote).join(' ');
}

// Keep memory bounded even when a tree contains millions of changes.
function report({ dryRun, verbose }) {
  let pending = '', output = '', truncated = false, count = 0;
  const stats = {};
  function line(text) {
    const match = /^(Number of files(?: transferred)?|Number of regular files transferred|Total (?:transferred )?file size|(?:Unmatched|Literal|Matched) data|File list size|Total (?:bytes )?(?:sent|received)): ([\d,]+)/.exec(text);
    if (match) stats[match[1]] = Number(match[2].replaceAll(',', ''));
    if (verbose || (dryRun && /^[<>ch.][fdLDS]/.test(text))) {
      if ((!verbose && ++count > 30) || output.length >= (verbose ? 32768 : 4096)) truncated = true;
      else {
        const remaining = (verbose ? 32768 : 4096) - output.length;
        if (text.length + 1 > remaining) truncated = true;
        output += (text + '\n').slice(0, remaining);
      }
    }
  }
  return {
    append(data) {
      const lines = (pending + data).split('\n');
      pending = lines.pop();
      if (pending.length > 32768) { pending = pending.slice(0, 32768); truncated = true; }
      for (const item of lines) line(item);
    },
    finish() {
      if (pending) line(pending);
      return { stats, ...(verbose || dryRun ? { output, truncated } : {}) };
    }
  };
}

// Read a bounded header before connecting the binary streams. The helper
// sends no protocol traffic until it receives the one-byte acknowledgment.
async function connectChannel(socket, client, up, path, signal, logError, progress) {
  let line = '';
  while (!line.endsWith('\n')) {
    const [chunk] = await once(socket, 'data', { signal });
    line += chunk.toString();
    if (line.length > 4096) throw Error('rsync 传输头过长');
  }
  socket.pause();
  const cmd = command(line, up, path);
  signal.throwIfAborted();
  return new Promise((resolve, reject) => {
    let channel;
    const abort = () => {
      reject(signal.reason);
      channel?.close();
    };
    signal.addEventListener('abort', abort, { once: true });
    client.exec(cmd, (err, stream) => {
      if (err) return reject(err);
      stream.on('error', reject);
      if (signal.aborted) return stream.close();
      channel = stream;
      stream.stderr.setEncoding('utf8').on('data', logError);
      stream.once('close', code => {
        signal.removeEventListener('abort', abort);
        socket.end();
        if (code === 0) resolve();
        else reject(Error(code === 127 ? '远端未安装 rsync 或 PATH 不可用。' : `远端 rsync 失败 (${code})`));
      });
      socket.write(Buffer.from([1]));
      stream.pipe(socket, { end: false });
      socket.pipe(stream);
      stream.on('data', progress);
      socket.on('data', progress);
    });
  });
}

export async function sync(client, up, args, signal, progress) {
  signal.throwIfAborted();
  const cwd = await mkdtemp('/tmp/ssh-rsync-');
  const listener = createServer({ allowHalfOpen: true });
  const stop = new AbortController();
  const active = AbortSignal.any([signal, stop.signal]);
  const summary = report(args);
  let child, socket, stderr = '';
  const logError = data => { stderr = (stderr + data).slice(-4096); };
  try {
    await symlink(process.execPath,join(cwd,'node'));
    await symlink(import.meta.filename,join(cwd,'bridge.mjs'));
    const opts=['-rti','--stats','-e','./node ./bridge.mjs'];
    if (args.dryRun) opts.push('-n');
    if (args.checksum) opts.push('-c');
    for (const pattern of args.exclude??[]) opts.push('--exclude='+pattern);
    if (args.files) {
      await writeFile(join(cwd,'files'),args.files.join('\0')+'\0',{mode:0o600});
      opts.push('--from0','--files-from=files');
    }
    const local=args.files ? slash(args.local) : args.local;
    const remote=args.files ? slash(args.remote) : args.remote;
    const endpoint='bridge:/sync/';
    opts.push('--',...(up ? [local,endpoint] : [endpoint,local]));
    active.throwIfAborted();
    listener.listen(join(cwd, 'channel'));
    await once(listener, 'listening', { signal: active });
    active.throwIfAborted();
    child = spawn('/usr/bin/rsync', opts, {
      cwd, stdio: ['ignore', 'pipe', 'pipe'], signal: active,
      env: { PATH: '/usr/bin:/bin', LC_ALL: 'C' }
    });
    child.stdout.setEncoding('utf8').on('data', data => {
      progress();
      summary.append(data);
    });
    child.stderr.setEncoding('utf8').on('data', logError);
    const localDone = once(child, 'close').then(([code]) => {
      if (code !== 0 || !socket) throw Error(`本机 rsync 失败 (${code})`);
    });
    const remoteDone = once(listener, 'connection', { signal: active }).then(([peer]) => {
      socket = peer;
      listener.close();
      peer.on('error', err => stop.abort(err));
      return connectChannel(peer, client, up, remote, active, logError, progress);
    });
    await Promise.all([localDone, remoteDone]);
    return { ok: true, mode: 'rsync', dryRun: !!args.dryRun, ...summary.finish(), ...(stderr && { warnings: stderr }) };
  } catch (err) {
    active.throwIfAborted();
    if (!stderr.trim()) throw err;
    throw Error(`${err.message}: ${stderr.trim()}`, { cause: err });
  } finally {
    if (child?.exitCode === null) child.on('error', () => {});
    stop.abort();
    socket?.destroy();
    listener.close();
    await rm(cwd, { force: true, recursive: true });
  }
}
