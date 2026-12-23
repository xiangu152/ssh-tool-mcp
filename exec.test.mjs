import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { PassThrough } from 'node:stream';
import test from 'node:test';
import { execute, outputOptions, readOutput } from './exec.mjs';

function mock(pending = false) {
  const client = new EventEmitter();
  const stream = new PassThrough();
  stream.stderr = new PassThrough();
  stream.closes = 0;
  stream.close = () => { stream.closes++; stream.emit('close'); };
  client.calls = [];
  client.exec = (cmd, callback) => {
    client.calls.push(cmd);
    client.open = () => callback(null, stream);
    if (!pending) client.open();
  };
  return { client, stream };
}

function run(stdout, options = {}, stderr = '') {
  const { client, stream } = mock();
  const result = execute(client, { command: 'mock', ...options });
  for (const chunk of Array.isArray(stdout) ? stdout : [stdout]) stream.write(chunk);
  stream.stderr.write(stderr);
  stream.emit('close', 0);
  return result;
}

test('success: wait for close after exit and release client listeners', async () => {
  const { client, stream } = mock();
  const result = execute(client, { command: 'echo ok' });
  stream.emit('exit', 0);
  stream.write('ok');
  stream.stderr.write('note');
  stream.emit('close');
  assert.deepEqual(await result, { ok: true, exitCode: 0, stdout: 'ok', stderr: 'note' });
  assert.deepEqual(client.calls, ['echo ok']);
  assert.deepEqual(client.eventNames(), []);
  assert.equal(outputOptions.timeoutMs.default, 60000);
  assert.equal(outputOptions.max_output.default, 8192);
});

test('nonzero exit and exec request failure are not retried', async () => {
  const { client, stream } = mock();
  const result = execute(client, { command: 'fail' });
  stream.stderr.write('bad');
  stream.emit('close', 7);
  assert.deepEqual(await result, { ok: false, exitCode: 7, stdout: '', stderr: 'bad' });
  let calls = 0;
  client.exec = (_, cb) => { calls++; cb(new Error('denied')); };
  assert.match((await execute(client, { command: 'mock' })).error, /denied/);
  assert.equal(calls, 1);
});

test('loss without status: unknown outcome, partial data, exactly one command', async () => {
  for (const event of ['end', 'close', 'error', 'channel close', 'channel error']) {
    const { client, stream } = mock();
    const result = execute(client, { command: 'once' });
    stream.write('partial');
    if (event === 'channel close') stream.emit('close');
    else if (event === 'channel error') stream.emit('error', new Error('lost'));
    else client.emit(event, new Error('disconnected'));
    client.emit('close');
    const value = await result;
    assert.equal(value.ok, false);
    assert.equal(value.exitCode, null);
    assert.equal(value.stdout, 'partial');
    assert.match(value.error, /unknown outcome/);
    assert.deepEqual(client.calls, ['once']);
  }
});

test('abort before dispatch, during exec and before channel opens', async () => {
  for (const stage of ['before', 'open', 'pending']) {
    const { client, stream } = mock(stage === 'pending');
    const ac = new AbortController();
    if (stage === 'before') ac.abort();
    const result = execute(client, { command: 'mock' }, ac.signal);
    ac.abort();
    assert.match((await result).error, /aborted/i);
    if (stage === 'pending') client.open();
    assert.equal(client.calls.length, stage === 'before' ? 0 : 1);
    assert.equal(stream.closes, client.calls.length);
    assert.deepEqual(client.eventNames(), []);
  }
});

test('timeout covers channel open and command execution', async () => {
  for (const pending of [false, true]) {
    const { client, stream } = mock(pending);
    const value = await execute(client, { command: 'mock', timeoutMs: 5 });
    assert.equal(value.timedOut, true);
    assert.equal(value.ok, false);
    if (pending) client.open();
    assert.equal(stream.closes, 1);
    assert.equal(client.calls.length, 1);
  }
});

test('default preview and pages count code points across chunks and both streams', async () => {
  const raw = Buffer.from('🙂中'.repeat(4097));
  const value = await run([raw.subarray(0, 2), raw.subarray(2)], {}, '末🚀');
  assert.equal(value.truncated, true);
  assert.equal(value.stdout, '🙂中'.repeat(4096));
  assert.equal(value.stderr, '');
  const output_id = value.output_id;
  const page = readOutput({ output_id, offset: 8192, max_output: 3 });
  assert.deepEqual(page, { ok: true, stdout: '🙂中', stderr: '末', next_offset: 8195 });
  assert.deepEqual(readOutput({ output_id, offset: page.next_offset }), { ok: true, stdout: '', stderr: '🚀', next_offset: null });
  assert.equal(readOutput({ output_id, offset: -1 }).ok, false);
  assert.equal(readOutput({ output_id: 'invalid' }).ok, false);
});

test('tail handles trailing LF, blank lines, long final lines and paging from zero', async () => {
  const view = await run('first\r\n最后🙂\n', { tail: 1 }, 'start\nend');
  assert.equal(view.stdout, '最后🙂\n');
  assert.equal(view.stderr, 'end');
  assert.equal(readOutput(view).stdout, 'first\r\n最后🙂\n');
  assert.equal((await run('a\n\n', { tail: 1 })).stdout, '\n');
  assert.equal((await run('\n', { tail: 1 })).stdout, '\n');
  assert.equal((await run('\nabc', { tail: 2 })).stdout, '\nabc');
  assert.equal((await run('a\nbcd🙂', { tail: 1, max_output: 2 })).stdout, 'd🙂');
});

test('bounded head and rolling tail trim incomplete UTF-8 at the cap', async () => {
  const size = 1024 * 1024;
  const head = await run(['a'.repeat(size - 1), '🙂', 'more']);
  assert.equal(head.capture_truncated, true);
  assert.equal(readOutput({ output_id: head.output_id, offset: size - 2 }).stdout, 'a');
  const tail = await run(['b'.repeat(size), '🙂', 'x'.repeat(size - 4), '尾'], { tail: 1, max_output: 2 });
  assert.equal(tail.stdout, 'x尾');
  assert.equal(readOutput({ output_id: tail.output_id, max_output: 1 }).stdout, 'x');
  assert.equal(tail.capture_truncated, true);
});

test('cache evicts oldest logs under memory pressure and expires by TTL', async t => {
  const log = 'a'.repeat(1024 * 1024);
  const first = await run(log);
  let last;
  for (let i = 0; i < 8; i++) last = await run(log);
  assert.equal(readOutput(first).ok, false);
  assert.equal(readOutput(last).ok, true);
  const later = Date.now() + 300001;
  t.mock.method(Date, 'now', () => later);
  assert.equal(readOutput(last).ok, false);
});
