// Adapted from @linxin666/dsh-ssh 0.4.32 (Apache-2.0, see LICENSE).
// Modified: standalone ESM; no Harness runtime, persistent writes, pool or command retries.
import { existsSync, readFileSync, readdirSync, realpathSync, statSync } from 'node:fs';
import { homedir } from 'node:os';
import { dirname, isAbsolute, join } from 'node:path';
const MAX_INCLUDE_DEPTH = 16;
const LINE_RE = /^([A-Za-z0-9_-]+)\s+(.+)$/;
function expandTilde(path) {
    if (path === '~') return homedir();
    if (path.startsWith('~/')) return join(homedir(), path.slice(2));
    return path;
}
function segmentMatcher(segment) {
    const escaped = segment.replace(/[.+^${}()|[\]\\]/g, '\\$&');
    return new RegExp('^' + escaped.replace(/\*/g, '.*').replace(/\?/g, '.') + '$');
}
function globSegments(prefix, segments) {
    const [head, ...rest] = segments;
    if (head === undefined) return [
        prefix
    ];
    if (!/[*?]/.test(head)) return globSegments(join(prefix, head), rest);
    let names;
    try {
        names = readdirSync(prefix);
    } catch  {
        return [];
    }
    const matcher = segmentMatcher(head);
    return names.filter((name)=>matcher.test(name)).sort().flatMap((name)=>globSegments(join(prefix, name), rest));
}
function resolveInclude(spec, baseDir) {
    const expanded = expandTilde(spec);
    const full = isAbsolute(expanded) ? expanded : join(baseDir, expanded);
    if (!/[*?]/.test(full)) return existsSync(full) ? [
        full
    ] : [];
    const root = /^([A-Za-z]:[\\/]|[\\/])/.exec(full)?.[1] ?? '';
    const segments = full.slice(root.length).split(/[\\/]+/).filter((part)=>part !== '');
    const files = globSegments(root === '' ? '.' : root, segments);
    return files.filter((path)=>{
        try {
            return statSync(path).isFile();
        } catch  {
            return false;
        }
    });
}
function readLines(file, baseDir, visited, depth) {
    if (depth > MAX_INCLUDE_DEPTH) return [];
    let key;
    try {
        key = realpathSync(file);
    } catch  {
        return [];
    }
    if (visited.has(key)) return [];
    visited.add(key);
    let text;
    try {
        text = readFileSync(key, 'utf8');
    } catch  {
        return [];
    }
    const out = [];
    for (const raw of text.split(/\r?\n/)){
        const match = LINE_RE.exec(raw.trim());
        if (match === null || match[1].toLowerCase() !== 'include') {
            out.push(raw);
            continue;
        }
        for (const spec of match[2].trim().split(/\s+/).filter((part)=>part !== '')){
            for (const included of resolveInclude(spec, baseDir)){
                out.push(...readLines(included, baseDir, visited, depth + 1));
            }
        }
    }
    return out;
}
export function readSshConfigBlocks(configPath) {
    const blocks = [];
    const skipped = [];
    const lines = readLines(configPath, dirname(configPath), new Set(), 0);
    let current;
    for (const raw of lines){
        const match = LINE_RE.exec(raw.trim());
        if (match === null) continue;
        const key = match[1].toLowerCase();
        const value = match[2].trim();
        if (key === 'host') {
            current = {
                pattern: value,
                props: {}
            };
            blocks.push(current);
            continue;
        }
        if (key === 'match') {
            skipped.push({
                name: 'Match ' + value,
                reason: 'match'
            });
            current = undefined;
            continue;
        }
        if (current !== undefined) current.props[key] = value;
    }
    return {
        blocks,
        skipped
    };
}
