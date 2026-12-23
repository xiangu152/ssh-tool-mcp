import test from 'node:test';
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { mkdir, mkdtemp, readFile, readdir, rm, writeFile } from 'node:fs/promises';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { spawn } from 'node:child_process';
import { Duplex } from 'node:stream';
import { transfer } from './transfer.mjs';

async function fixture(t, data = Buffer.from('file')) {
  const dir = await mkdtemp(join(tmpdir(), 'ssh-transfer-test-'));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const args = { host: 'mock', local: join(dir, 'target'), remote: '/new/nested/source', direction: 'download', idleTimeoutMs: 3000 };
  const controller = new AbortController();
  const actions = [];
  const sftp = Object.assign(new EventEmitter(), {
    end() { actions.push('end'); },
    lstat(path, cb) { cb(null, { size: data.length, isDirectory: () => false, isFile: () => true }); },
    open(path, flags, ...rest) { actions.push(flags); rest.at(-1)(null, Buffer.from('handle')); },
    read(handle, buf, offset, length, position, cb) { cb(null, data.copy(buf, offset, position, position + length)); },
    close(handle, cb) { cb(null); }
  });
  const client = { sftp(cb) { cb(null, sftp); } };
  const withClient = async fn => { actions.push('connect'); return fn(client); };
  const run = (opts, pool = withClient) => transfer({ ...args, ...opts }, pool, controller.signal);
  return { dir, args, actions, controller, client, sftp, run };
}

test('invalid requests never connect', async t => {
  const { run, actions } = await fixture(t);
  for (const opts of [{ files: ['../a'] }, { files: ['/a'] }, { remote: '/a\nb' }, { local: 'x' }, { mode: 'sftp', dryRun: true }, { exclude: ['\0'] }, { timeoutMs: -1 }]) {
    await assert.rejects(run(opts));
  }
  assert.deepEqual(actions, []);
});

test('multi-batch download publishes only after close and never overwrites', async t => {
  const data = Buffer.alloc(500001, 42);
  const { dir, args, run, actions, sftp } = await fixture(t, data);
  sftp.close = (handle, cb) => readdir(dir).then(names => {
    assert.equal(names.length, 1);
    assert.match(names[0], /\.part$/);
    cb();
  }).catch(cb);
  assert.deepEqual(await run(), { ok: true, mode: 'sftp', bytes: data.length });
  await assert.rejects(run(), /已存在/);
  assert.deepEqual(actions, ['connect', 'r', 'end']);
  assert.deepEqual(await readdir(dir), ['target']);
  assert.deepEqual(await readFile(args.local), data);
});

test('concurrent destination creation wins over download', async t => {
  const { dir, args, sftp, run } = await fixture(t);
  sftp.close = (handle, cb) => writeFile(args.local, 'other').then(() => cb(), cb);
  await assert.rejects(run(), { code: 'EEXIST' });
  assert.equal(await readFile(args.local, 'utf8'), 'other');
  assert.deepEqual(await readdir(dir), ['target']);
});

for (const [reason, pattern] of [['disconnect', /通道/], ['short read', /不完整/], ['cancel', /cancel/], ['idle', /空闲超时/], ['total', /总时长超时/]]) {
  test(`${reason} after first batch cleans up unpublished data without replay`, async t => {
    const { dir, controller, actions, run, sftp } = await fixture(t, Buffer.alloc(270000));
    const read = sftp.read;
    sftp.read = (...args) => {
      if (args[4] < 262144) return read(...args);
      if (reason === 'disconnect') sftp.emit('close');
      if (reason === 'short read') args.at(-1)(null, 1);
      if (reason === 'cancel') controller.abort(Error('cancel'));
    };
    await assert.rejects(run(reason === 'idle' ? { idleTimeoutMs: 80 } : { timeoutMs: 120 }), pattern);
    assert.deepEqual(actions, ['connect', 'r', 'end']);
    assert.deepEqual(await readdir(dir), []);
  });
}

test('timeout disarms a late pool callback and closes a late SFTP channel', async t => {
  const { run, client, actions, sftp } = await fixture(t);
  let connect, reply;
  await assert.rejects(run({ timeoutMs: 50 }, fn => { connect = fn; return new Promise(() => {}); }), /总时长超时/);
  await assert.rejects(connect(client), /超时/);
  client.sftp = cb => { reply = cb; };
  await assert.rejects(run({ idleTimeoutMs: 50 }), /空闲超时/);
  reply(null, sftp);
  assert.deepEqual(actions, ['connect', 'end']);
});

test('upload creates parents and requests exclusive creation', async t => {
  const { args, actions, sftp, run } = await fixture(t);
  await writeFile(args.local, 'payload');
  sftp.stat = (path, cb) => cb(Object.assign(Error('missing'), { code: 2 }));
  sftp.mkdir = (path, cb) => { actions.push(path); cb(); };
  sftp.write = (handle, buf, off, size, position, cb) => { actions.push(buf.toString()); cb(null, size); };
  assert.equal((await run({ direction: 'upload' })).bytes, 7);
  assert.deepEqual(actions, ['connect', '/new', '/new/nested', 'wx', 'payload', 'end']);
});

// Local protocol peer only: execute /usr/bin/rsync directly, never an SSH client or shell.
function localExec(command, cb) {
  assert.ok(command.startsWith("rsync '--server' "));
  const argv = command.slice(7, -1).split("' '").map(arg => arg.replaceAll("'\\''", "'"));
  const peer = spawn('/usr/bin/rsync', argv);
  const stream = new Duplex({
    emitClose: false,
    read() { peer.stdout.resume(); },
    write(chunk, enc, done) { peer.stdin.write(chunk, enc, done); },
    final(done) { peer.stdin.end(done); }
  });
  stream.stderr = peer.stderr;
  stream.close = () => peer.kill();
  peer.stdout.on('data', data => { if (!stream.push(data)) peer.stdout.pause(); });
  peer.stdout.on('end', () => stream.push(null));
  peer.on('close', code => stream.emit('close', code));
  cb(null, stream);
}

const native = { skip: process.platform !== 'darwin', timeout: 10000 };
test('openrsync: auto directory detection shares one connection', native, async t => {
  const { dir, args, actions, sftp, client, run } = await fixture(t);
  const remote = join(dir, 'source');
  await mkdir(remote);
  await writeFile(join(remote, 'sample'), 'content');
  sftp.lstat = (path, cb) => cb(null, { isDirectory: () => true });
  client.exec = localExec;
  const result = await run({ remote });
  assert.equal(result.mode, 'rsync');
  assert.deepEqual(actions, ['connect', 'end']);
  assert.equal(await readFile(join(args.local, 'source', 'sample'), 'utf8'), 'content');
});
test('openrsync: dry run, file list, exclusion, quoting and bounded reporting', native, async t => {
  const { dir, client, run } = await fixture(t);
  const files = Array.from({ length: 35 }, (_, i) => `part${i}`);
  await Promise.all(files.map(name => writeFile(join(dir, name), name)));
  client.exec = localExec;
  const remote = join(dir, "out ' $(ignored)");
  const args = { direction: 'upload', local: dir, remote, files, exclude: ['part2'], checksum: true };
  const preview = await run({ ...args, dryRun: true });
  assert.equal(preview.truncated, true);
  assert.match(preview.output, /part0/);
  await assert.rejects(readdir(remote), { code: 'ENOENT' });
  const result = await run(args);
  assert.equal(result.mode, 'rsync');
  assert.equal(result.output, undefined);
  assert.equal(result.stats['Number of files transferred'], 34);
  assert.equal((await readdir(remote)).length, 34);
  assert.equal((await readdir(remote)).includes('part2'), false);
  const repeat = await run({ ...args, verbose: true });
  assert.match(repeat.output, /Number of files/);
  assert.equal(repeat.stats['Number of files transferred'], 0);
});

test('openrsync: cancellation during pending exec closes a late channel', native, async t => {
  const { dir, client, run, controller } = await fixture(t);
  let reply;
  client.exec = (cmd, cb) => { reply = cb; controller.abort(Error('cancel exec')); };
  await assert.rejects(run({ local: dir, direction: 'upload' }), /cancel exec/);
  let closed = false;
  reply(null, Object.assign(new EventEmitter(), { close() { closed = true; } }));
  assert.equal(closed, true);
});
