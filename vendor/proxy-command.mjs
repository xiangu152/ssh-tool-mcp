// Adapted from @linxin666/dsh-ssh 0.4.32 (Apache-2.0, see LICENSE).
// Modified: standalone ESM; no Harness runtime, persistent writes, pool or command retries.
import { spawn } from 'node:child_process';
import { Duplex } from 'node:stream';
const MAX_STDERR = 4096;
const KILL_GRACE_MS = 2_000;
export function expandProxyTokens(command, target) {
    return command.replace(/%[hprn%]/g, (token)=>{
        switch(token){
            case '%h':
                return target.host;
            case '%p':
                return String(target.port);
            case '%r':
                return target.user;
            case '%n':
                return target.alias;
            default:
                return '%';
        }
    });
}
function spawnSpec(command) {
    if (process.platform === 'win32') {
        return {
            file: process.env.ComSpec ?? 'cmd.exe',
            args: [
                '/d',
                '/s',
                '/c',
                '"' + command + '"'
            ],
            windowsVerbatimArguments: true
        };
    }
    return {
        file: process.env.SHELL ?? '/bin/sh',
        args: [
            '-c',
            command
        ]
    };
}
export function startProxyCommand(rawCommand, target) {
    const command = expandProxyTokens(rawCommand, target);
    const spec = spawnSpec(command);
    const child = spawn(spec.file, spec.args, {
        stdio: [
            'pipe',
            'pipe',
            'pipe'
        ],
        windowsHide: true,
        ...spec.windowsVerbatimArguments === true ? {
            windowsVerbatimArguments: true
        } : {},
        ...process.platform === 'win32' ? {} : {
            detached: true
        }
    });
    let stderr = '';
    child.stderr?.on('data', (chunk)=>{
        stderr = (stderr + chunk.toString('utf8')).slice(-MAX_STDERR);
    });
    let killed = false;
    let exited = false;
    let escalateTimer;
    const clearEscalate = ()=>{
        if (escalateTimer === undefined) return;
        clearTimeout(escalateTimer);
        escalateTimer = undefined;
    };
    const kill = ()=>{
        if (killed || exited || child.exitCode !== null || child.signalCode !== null) return;
        killed = true;
        const pid = child.pid;
        const group = process.platform !== 'win32' && pid !== undefined;
        try {
            if (group) process.kill(-pid, 'SIGTERM');
            else child.kill();
        } catch  {}
        escalateTimer = setTimeout(()=>{
            escalateTimer = undefined;
            if (exited || child.exitCode !== null || child.signalCode !== null) return;
            try {
                if (group) process.kill(-pid, 'SIGKILL');
                else child.kill('SIGKILL');
            } catch  {}
        }, KILL_GRACE_MS);
        escalateTimer.unref();
    };
    function formatExitError(code, signal, stderrDetail) {
        const status = signal !== null ? 'signal ' + signal : 'code ' + String(code ?? 'unknown');
        const detail = stderrDetail.trim();
        return new Error('ProxyCommand exited (' + status + ')' + (detail === '' ? '' : ': ' + detail));
    }
    const stream = new Duplex({
        read () {
            child.stdout?.resume();
        },
        write (chunk, _encoding, callback) {
            const stdin = child.stdin;
            if (stream.destroyed || stdin === null || stdin.destroyed) {
                callback(new Error('ProxyCommand stdin is already closed'));
                return;
            }
            stdin.write(chunk, (err)=>{
                if (!err) {
                    callback();
                    return;
                }
                if (child.exitCode !== null && child.exitCode !== 0 || child.signalCode !== null) {
                    const exitErr = formatExitError(child.exitCode, child.signalCode, stderr);
                    fail(exitErr);
                    callback(exitErr);
                    return;
                }
                let resolved = false;
                const onExit = (code, signal)=>{
                    if (resolved) return;
                    resolved = true;
                    clearTimeout(timer);
                    const exitErr = code !== null && code !== 0 || signal !== null ? formatExitError(code, signal, stderr) : new Error('ProxyCommand transport write failed: ' + err.message);
                    fail(exitErr);
                    callback(exitErr);
                };
                const timer = setTimeout(()=>{
                    if (resolved) return;
                    resolved = true;
                    child.removeListener('exit', onExit);
                    const transportErr = new Error('ProxyCommand transport write failed: ' + err.message);
                    fail(transportErr);
                    callback(transportErr);
                }, 200);
                timer.unref();
                child.once('exit', onExit);
            });
        },
        final (callback) {
            const stdin = child.stdin;
            if (stdin === null || stdin.destroyed) {
                callback();
                return;
            }
            stdin.end((err)=>{
                if (err) callback(new Error('ProxyCommand transport close failed: ' + err.message));
                else callback();
            });
        },
        destroy (error, callback) {
            kill();
            callback(error);
        }
    });
    stream.on('error', ()=>{});
    let failed = false;
    const fail = (error)=>{
        if (failed || stream.destroyed) return;
        failed = true;
        stream.destroy(error);
    };
    let stdoutEnded = false;
    const finishIfClean = ()=>{
        if (exited && stdoutEnded && !failed && !stream.destroyed) stream.push(null);
    };
    child.stdout?.on('data', (chunk)=>{
        if (stream.push(chunk) === false) child.stdout?.pause();
    });
    child.stdout?.on('end', ()=>{
        stdoutEnded = true;
        finishIfClean();
    });
    child.stdout?.on('error', (error)=>{
        fail(new Error('ProxyCommand stdout error: ' + error.message));
    });
    let stdinErrorPending = false;
    child.stdin?.on('error', (error)=>{
        if (child.exitCode !== null && child.exitCode !== 0 || child.signalCode !== null) {
            fail(formatExitError(child.exitCode, child.signalCode, stderr));
            return;
        }
        if (exited || child.exitCode !== null || stdinErrorPending || failed || stream.destroyed) return;
        stdinErrorPending = true;
        const onExit = (code, signal)=>{
            stdinErrorPending = false;
            clearTimeout(timer);
            if (code !== null && code !== 0 || signal !== null) {
                fail(formatExitError(code, signal, stderr));
            }
        };
        const timer = setTimeout(()=>{
            stdinErrorPending = false;
            child.removeListener('exit', onExit);
            fail(new Error('ProxyCommand transport error: ' + error.message));
        }, 200);
        timer.unref();
        child.once('exit', onExit);
    });
    child.on('error', (error)=>{
        clearEscalate();
        fail(new Error('ProxyCommand could not start: ' + error.message));
    });
    child.on('exit', (code, signal)=>{
        exited = true;
        clearEscalate();
        if (code !== null && code !== 0 || signal !== null) {
            fail(formatExitError(code, signal, stderr));
            return;
        }
        finishIfClean();
    });
    return {
        stream,
        child
    };
}
