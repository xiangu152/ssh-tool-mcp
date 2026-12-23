// Adapted from @linxin666/dsh-ssh 0.4.32 (Apache-2.0, see LICENSE).
// Modified: standalone ESM; no Harness runtime, persistent writes, pool or command retries.
import { existsSync, readFileSync } from 'node:fs';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { Client } from 'ssh2';
import { startProxyCommand } from './proxy-command.mjs';
export const DEFAULT_CONNECT_TIMEOUT_MS = 30_000;
export const DEFAULTS = {
    idleTimeoutMs: 30 * 60_000,
    connectTimeoutMs: DEFAULT_CONNECT_TIMEOUT_MS,
    keepaliveIntervalMs: 15_000,
    maxOutputBytes: 2 * 1024 * 1024,
    defaultExecTimeoutMs: 60_000,
    defaultMaxWorkers: 8,
    sftpConcurrency: 8
};
export function buildConnectConfig(entry, sock, opts) {
    const config = {
        host: entry.host,
        port: entry.port,
        username: entry.user,
        readyTimeout: opts.connectTimeoutMs,
        keepaliveInterval: opts.keepaliveIntervalMs,
        keepaliveCountMax: 3,
        tryKeyboard: true
    };
    if (sock !== undefined) config.sock = sock;
    if (entry.auth.kind === 'password') {
        config.password = entry.auth.password;
    } else if (entry.auth.kind === 'agent') {
        const agentPath = resolveAgentPath(entry.auth.agentPath);
        if (agentPath === undefined) {
            throw new Error('ssh-agent is not available: set SSH_AUTH_SOCK or configure an agent path (use \'pageant\' for PuTTY Pageant on Windows)');
        }
        config.agent = agentPath;
    } else {
        if (entry.auth.privateKey !== undefined) {
            config.privateKey = entry.auth.privateKey;
        } else {
            const keyPath = entry.auth.keyPath === undefined ? undefined : expandHome(entry.auth.keyPath);
            if (keyPath === undefined || !existsSync(keyPath)) {
                throw new Error('private key not found: ' + (entry.auth.keyPath ?? '(unset)'));
            }
            config.privateKey = readFileSync(keyPath, 'utf8');
        }
        if (entry.auth.passphrase !== undefined && entry.auth.passphrase !== '') {
            config.passphrase = entry.auth.passphrase;
        }
    }
    if (entry.forwardAgent === true) {
        const agentPath = typeof config.agent === 'string' ? config.agent : resolveForwardAgentPath(entry.auth.agentPath);
        if (agentPath === undefined) {
            throw new Error('agent forwarding is enabled for this host but no ssh-agent endpoint is available: ' + 'set SSH_AUTH_SOCK, start Pageant on Windows, or configure an agent path');
        }
        config.agent = agentPath;
        config.agentForward = true;
    }
    return {
        ...config,
        ...entry.policy
    };
}
export const WINDOWS_AGENT_PIPE = '\\\\.\\pipe\\openssh-ssh-agent';
export function resolveAgentPath(agentPath) {
    const explicit = normalizeAgentPath(agentPath);
    if (explicit !== undefined) return explicit;
    const sock = process.env.SSH_AUTH_SOCK;
    if (sock !== undefined && sock !== '') return sock;
    if (process.platform === 'win32') return WINDOWS_AGENT_PIPE;
    return undefined;
}
export function resolveForwardAgentPath(agentPath) {
    return resolveAgentPath(agentPath);
}
export function readyTimeoutMessage(timeoutMs, handshakeComplete) {
    const budget = typeof timeoutMs === 'number' && timeoutMs > 0 ? ' after ' + timeoutMs + ' ms' : '';
    const hint = '';
    return handshakeComplete ? 'SSH authentication timed out' + budget + ': TCP connect and key exchange completed, but the server did not finish authenticating the user' + hint : 'SSH connection timed out' + budget + ' before key exchange completed: TCP connect or the SSH key exchange did not finish' + hint;
}
export function isReadyTimeout(error) {
    return error.level === 'client-timeout';
}
export function connectClient(config, onKeyboardInteractive) {
    return new Promise((resolve, reject)=>{
        const client = new Client();
        let settled = false;
        let handshakeComplete = false;
        const fail = (error)=>{
            if (settled) return;
            settled = true;
            const sock = config.sock;
            if (sock !== undefined && typeof sock.destroy === 'function') {
                try {
                    sock.destroy();
                } catch  {}
            }
            try {
                client.destroy();
            } catch  {}
            const cause = error instanceof Error ? error : new Error(String(error));
            reject(isReadyTimeout(cause) ? new Error(readyTimeoutMessage(config.readyTimeout, handshakeComplete)) : cause);
        };
        const onPreReadyClose = ()=>{
            fail(new Error('SSH connection closed before ready'));
        };
        client.once('handshake', ()=>{
            handshakeComplete = true;
        });
        client.once('ready', ()=>{
            if (settled) return;
            settled = true;
            client.removeListener?.('close', onPreReadyClose);
            resolve(client);
        });
        client.once('close', onPreReadyClose);
        client.on('keyboard-interactive', (name, instructions, instructionsLang, prompts, finish)=>{
            if (onKeyboardInteractive !== undefined) {
                onKeyboardInteractive(name, instructions, instructionsLang, prompts.map((p)=>({
                        prompt: p.prompt,
                        echo: Boolean(p.echo)
                    })), finish);
                return;
            }
            if (config.password !== undefined && prompts.length > 0 && prompts.every((p)=>/password/i.test(p.prompt))) {
                finish(prompts.map(()=>config.password));
                return;
            }
            fail(new Error('Authentication failed (keyboard-interactive): ' + (prompts.map((p)=>p.prompt.trim()).join(', ') || 'unsupported interactive challenge')));
        });
        client.on('error', fail);
        try {
            client.connect(config);
        } catch (error) {
            fail(error);
        }
    });
}
function proxyTargetOf(entry) {
    return {
        host: entry.host,
        port: entry.port,
        user: entry.user,
        alias: entry.alias
    };
}
export function parseJumpSpec(spec) {
    const trimmed = spec.trim();
    if (trimmed === '') return undefined;
    const at = trimmed.lastIndexOf('@');
    const user = at >= 0 ? trimmed.slice(0, at) : undefined;
    const rest = at >= 0 ? trimmed.slice(at + 1) : trimmed;
    if (rest === '') return undefined;
    let host = rest;
    let portText;
    if (rest.startsWith('[')) {
        const end = rest.indexOf(']');
        if (end < 0) return undefined;
        host = rest.slice(1, end);
        const tail = rest.slice(end + 1);
        if (tail.startsWith(':')) portText = tail.slice(1);
        else if (tail !== '') return undefined;
    } else {
        const colon = rest.indexOf(':');
        if (colon >= 0) {
            host = rest.slice(0, colon);
            portText = rest.slice(colon + 1);
        }
    }
    if (host === '' || /\s/.test(host)) return undefined;
    let port;
    if (portText !== undefined) {
        port = Number(portText);
        if (!Number.isInteger(port) || port < 1 || port > 65535) return undefined;
    }
    return {
        host,
        ...port !== undefined ? {
            port
        } : {},
        ...user !== undefined && user !== '' ? {
            user
        } : {}
    };
}
export function resolveHop(engine, entry, spec) {
    const configured = engine.store.find(spec);
    if (configured !== undefined) return configured;
    const parsed = parseJumpSpec(spec);
    if (parsed === undefined) {
        throw new Error('proxyJump \'' + spec + '\' is neither a configured alias nor a [user@]host[:port] address');
    }
    const now = Date.now();
    return {
        alias: spec,
        host: parsed.host,
        port: parsed.port ?? 22,
        user: parsed.user ?? process.env.USER ?? entry.user,
        auth: entry.auth,
        proxyJump: [],
        tags: [],
        createdAt: now,
        updatedAt: now
    };
}
export async function connectChain(engine, entry, onKeyboardInteractive) {
    const hops = [];
    const chain = entry.proxyJump;
    if (chain.length > 0 && entry.proxyCommand !== undefined) {
        throw new Error('entry \'' + entry.alias + '\' declares both proxyCommand and proxyJump — pick one transport per host');
    }
    const transports = [];
    const startTransport = (owner)=>{
        const { stream } = startProxyCommand(owner.proxyCommand, proxyTargetOf(owner));
        transports.push(stream);
        return stream;
    };
    let sock = entry.proxyCommand !== undefined ? startTransport(entry) : undefined;
    try {
        for(let index = 0; index < chain.length; index += 1){
            const spec = chain[index];
            const hop = resolveHop(engine, entry, spec);
            if (index > 0 && hop.proxyCommand !== undefined) {
                throw new Error('proxyJump hop \'' + spec + '\' declares a proxyCommand, which is only supported on the first hop');
            }
            const hopSock = index === 0 && hop.proxyCommand !== undefined ? startTransport(hop) : sock;
            let hopClient;
            try {
                hopClient = await connectClient(buildConnectConfig(hop, hopSock, engine.opts), onKeyboardInteractive);
            } catch (error) {
                throw new Error('proxyJump hop \'' + spec + '\' (' + hop.user + '@' + hop.host + ':' + hop.port + '): ' + (error instanceof Error ? error.message : String(error)), {
                    cause: error
                });
            }
            hops.push(hopClient);
            const next = index + 1 < chain.length ? resolveHop(engine, entry, chain[index + 1]) : undefined;
            const nextHost = next !== undefined ? next.host : entry.host;
            const nextPort = next !== undefined ? next.port : entry.port;
            sock = await new Promise((resolve, reject)=>{
                hopClient.forwardOut('127.0.0.1', 0, nextHost, nextPort, (error, stream)=>{
                    if (error !== undefined) {
                        reject(new Error('proxyJump hop \'' + spec + '\' could not forward to ' + nextHost + ':' + nextPort + ': ' + error.message));
                    } else {
                        resolve(stream);
                    }
                });
            });
        }
    } catch (error) {
        for (const client of hops)client.end();
        for (const stream of transports){
            try {
                stream.destroy();
            } catch  {}
        }
        throw error;
    }
    let target;
    try {
        target = await connectClient(buildConnectConfig(entry, sock, engine.opts), onKeyboardInteractive);
        return {
            client: target,
            hops
        };
    } catch (error) {
        for (const client of hops)client.end();
        for (const stream of transports){
            try {
                stream.destroy();
            } catch  {}
        }
        if (target !== undefined) {
            try {
                target.destroy();
            } catch  {}
        }
        throw error;
    }
}
export function normalizeAgentPath(agentPath) {
    const trimmed = agentPath?.trim();
    if (trimmed === undefined || trimmed === '') return undefined;
    if (trimmed === 'SSH_AUTH_SOCK' || trimmed === '$SSH_AUTH_SOCK') {
        const sock = process.env.SSH_AUTH_SOCK;
        return sock !== undefined && sock !== '' ? sock : undefined;
    }
    return expandHome(trimmed);
}
export function expandHome(path) {
    if (path === '~') return homedir();
    if (path.startsWith('~/')) return join(homedir(), path.slice(2));
    return path;
}
