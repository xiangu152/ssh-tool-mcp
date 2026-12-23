import { readFile, stat } from 'node:fs/promises';
import { homedir, userInfo } from 'node:os';
import { join } from 'node:path';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { createHash } from 'node:crypto';
import { readSshConfigBlocks } from './vendor/config.mjs';
import { KeyringSecretVault, isSecretEnvelope } from './vendor/vault.mjs';
import { expandHome, resolveHop } from './vendor/connect.mjs';
const home = homedir();
const run = promisify(execFile);
const vault = new KeyringSecretVault();
const digest = data => createHash('sha256').update(JSON.stringify(data)).digest('hex');

async function hostPolicy(host, port) {
  const label = port === 22 ? host : `[${host}]:${port}`;
  const file = join(home,'.ssh/known_hosts');
  let stdout;
  try { ({stdout}=await run('/usr/bin/ssh-keygen',['-F',label,'-f',file],{timeout:3000})); }
  catch { throw Error('请先通过 OpenSSH 核验并登记主机密钥。'); }
  const rows = stdout.trim().split('\n').filter(x => x && !x.startsWith('#')).map(x => x.trim().split(/\s+/));
  const keys = rows.filter(r => !r[0].startsWith('@'));
  const revoked = new Set(rows.filter(r => r[0] === '@revoked').map(r => r[3]));
  const algorithms = [...new Set(keys.flatMap(r => r[1] === 'ssh-rsa' ? ['rsa-sha2-512','rsa-sha2-256'] : [r[1]]))]
    .filter(k=> /^(ssh-ed25519|ecdsa-sha2-nistp(256|384|521)|rsa-sha2-(256|512))$/.test(k));
  if (!algorithms.length) throw Error('没有受支持的已核验主机密钥。');
  return { fingerprint: digest(rows), algorithms: { serverHostKey: algorithms }, hostVerifier(key) {
    const value = key.toString('base64');
    return !revoked.has(value) && keys.some(row => row[2] === value);
  }};
}

const config = join(home,'.ssh/config');
const registry = join(process.env.DSH_HOME || join(home,'.dsh'),'dsh-ssh.json');

// Only concrete Host entries are addressable. DSH takes precedence on collisions.
export async function inventory() {
  const hosts = new Map();
  for (const {pattern,props} of readSshConfigBlocks(config).blocks) {
    for (const alias of pattern.split(/\s+#/)[0].trim().split(/\s+/)) {
      if (!/^[\p{L}\d_.][\p{L}\d_.:-]*$/u.test(alias) || hosts.has(alias)) continue;
      hosts.set(alias,{alias,source:'openssh',host:props.hostname||alias,user:props.user,port:Number(props.port)||22,tags:[]});
    }
  }
  let raw;
  try { raw=await readFile(registry,'utf8'); } catch(e) { if(e.code!=='ENOENT') throw e; }
  if(raw!==undefined){
    let data;
    try { data=JSON.parse(raw); } catch { throw Error('DSH 主机配置格式错误。'); }
    if(!Array.isArray(data.hosts)) throw Error('无效 DSH 主机库。');
    for(const h of data.hosts) hosts.set(h.alias,{...h,source:'dsh',tags:h.tags??[],proxyJump:h.proxyJump??[]});
  }
  return hosts;
}

export function visible(h, verbose) {
  const {alias,description,source,host,user,port,environment,tags}=h;
  return {alias,...(description && {description}),...(verbose && {source,host,user,port,environment,tags,auth:h.auth?.kind})};
}

async function openSSH(alias) {
  // Evaluate includes, wildcards and first-match precedence with the system client, without connecting.
  const {stdout} = await run('/usr/bin/ssh',['-G','-F',config,'--',alias],{timeout:5000});
  const opts = {}, identities=[];
  for (const line of stdout.trim().split('\n')) {
    const i=line.indexOf(' '), field=line.slice(0,i), value=line.slice(i+1);
    if(field==='identityfile') identities.push(value);
    else opts[field]=value;
  }
  const {hostname:host,user,port}=opts;
  let keyPath;
  for(const name of identities){
    if(name==='none') continue;
    const path=expandHome(name.replaceAll('%d',home).replaceAll('%h',host).replaceAll('%r',user).replaceAll('%u',userInfo().username));
    if(await stat(path).then(s=>s.isFile(),()=>false)){keyPath=path; break;}
  }
  const agentPath=opts.identityagent==='none'?undefined:opts.identityagent;
  if(!keyPath && opts.identityagent==='none') throw Error('OpenSSH 未找到可用私钥且已禁用 agent');
  const auth=keyPath?{kind:'key',keyPath,agentPath}:{kind:'agent',agentPath};
  const proxyJump=opts.proxyjump && opts.proxyjump!=='none'?opts.proxyjump.split(','):[];
  const proxyCommand=opts.proxycommand && opts.proxycommand!=='none'?opts.proxycommand:undefined;
  return {alias,host,user,port:Number(port),auth,proxyJump,proxyCommand,forwardAgent:opts.forwardagent==='yes'};
}

async function materialize(h) {
  if(h.source==='openssh') h=await openSSH(h.alias);
  if(!h.auth || !['password','key','agent'].includes(h.auth.kind)) throw Error('不支持的认证方式');
  const auth={...h.auth};
  for(const field of ['password','passphrase','privateKey']) {
    if(isSecretEnvelope(auth[field])) auth[field]=vault.decrypt(auth[field],`host:${h.alias}:${field==='privateKey'?'private-key':field}`);
  }
  if(auth.keyPath && !auth.privateKey) {
    auth.keyPath=expandHome(auth.keyPath);
    auth.privateKey=await readFile(auth.keyPath,'utf8');
  }
  const policy=await hostPolicy(h.host,h.port);
  return {...h,auth,policy};
}

export async function resolveTarget(hosts,alias){
  const raw=hosts.get(alias);
  if(!raw) throw Error('没有此主机别名');
  const target=await materialize(raw);
  const hops=new Map();
  for(const name of target.proxyJump){
    const hop=hosts.get(name)??resolveHop({store:{find:()=>undefined}},target,name);
    hops.set(name,await materialize(hop));
  }
  const identity=({host,port,user,auth,proxyCommand,forwardAgent,policy})=>
    [host.toLowerCase(),port,user,auth.kind,auth.keyPath,auth.privateKey,auth.password,auth.passphrase,auth.agentPath,proxyCommand,!!forwardAgent,policy.fingerprint];
  const key=digest([...target.proxyJump.map(n=>identity(hops.get(n))),identity(target)]);
  return {key,target,store:{find:name=>hops.get(name)}};
}
