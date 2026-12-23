// Offline integration test: ephemeral test home, generated keys and loopback only.
import { join } from 'node:path';
import { mkdtempSync, mkdirSync, writeFileSync, rmSync } from 'node:fs';
import { spawn } from 'node:child_process';
import { existsSync, readFileSync, statSync } from 'node:fs';
import { once } from 'node:events';
import assert from 'node:assert/strict';
import ssh2 from 'ssh2';
const {Server,utils}=ssh2;
import {Client} from '@modelcontextprotocol/sdk/client/index.js';
import {StdioClientTransport} from '@modelcontextprotocol/sdk/client/stdio.js';
const root = mkdtempSync(join(import.meta.dirname,'.fixture-'));
const serverKey=utils.generateKeyPairSync('ed25519'), userKey=utils.generateKeyPairSync('ed25519');
const client = new Client({name:'local-fixture',version:'1'});
let logins=0, drops=0;
const ssh = new Server({hostKeys:[serverKey.private]}, peer=>{
  peer.on('error',()=>{});
  peer.on('authentication',ctx=>ctx.method==='publickey' && ctx.key.data.equals(utils.parseKey(userKey.public).getPublicSSH()) ? ctx.accept() : ctx.reject());
  peer.on('ready',()=>{
    logins++;
    peer.on('session',accept=>accept().on('exec',(open,_,info)=>{
      const stream=open();
      if(info.command==='disconnect'){ drops++; peer.end(); return; }
      if (info.command.startsWith("rsync '--server' ")) {
        assert(info.command.includes(root));
        const proc=spawn('/bin/sh',['-c',info.command],{env:{PATH:'/usr/bin:/bin'}});
        proc.stdout.pipe(stream,{end:false}); proc.stderr.pipe(stream.stderr,{end:false});
        proc.stdin.on('error',()=>{}); stream.pipe(proc.stdin);
        proc.on('close',code=>{stream.exit(code);stream.end()});
        return;
      }
      stream.write('echo:'+info.command);stream.exit(0);stream.end();
    }));
  });
});
try {
  ssh.listen(0,'127.0.0.1'); await once(ssh,'listening');
  const port=ssh.address().port;
  mkdirSync(join(root,'.dsh/profiles'),{recursive:true}); mkdirSync(join(root,'.ssh'));
  const keyPath=join(root,'.ssh/fixture'); writeFileSync(keyPath,userKey.private,{mode:0o600});
  const host={alias:'fixture',host:'127.0.0.1',port,user:'mock',auth:{kind:'key',keyPath},tags:[],proxyJump:[],createdAt:1,updatedAt:1};
  const aliases = [host.alias, 'second-fixture'];
  const hosts = aliases.map(alias => ({...host,alias}));
  writeFileSync(join(root,'.dsh/dsh-ssh.json'),JSON.stringify({version:1,hosts}));
  const pin=key=>writeFileSync(join(root,'.ssh/known_hosts'),`[127.0.0.1]:${port} ${key.public}\n`);
  pin(userKey);
  await client.connect(new StdioClientTransport({command:process.execPath,args:['server.mjs'],cwd:import.meta.dirname,env:{HOME:root,DSH_HOME:join(root,'.dsh')}}));
  const call=async(name,args)=>{
    const r=await client.callTool({name,arguments:args},undefined,{timeout:10000});
    return {...r,structuredContent:JSON.parse(r.content[0].text)};
  };
  assert.deepEqual((await client.listTools()).tools.map(t=>t.name),['ssh_list','ssh_exec','ssh_sync','ssh_tunnel']);
  assert.deepEqual((await call('ssh_list',{})).structuredContent,aliases.map(alias=>({alias})));
  const run=(command,host='fixture',opts={})=>call('ssh_exec',{host,command,...opts});
  for(const alias of aliases)assert((await run('wrong-key',alias)).isError);
  assert.equal(logins,0); pin(serverKey);
  const none=await call('ssh_exec',{environment:'none',command:'no'});assert(none.isError);
  const group=await call('ssh_exec',{hosts:aliases,command:'three'});
  assert.equal(group.isError,false,group.content[0].text);
  assert.deepEqual(group.structuredContent.results.map(x=>x.stdout),['echo:three','echo:three']);
  assert.equal(logins,1);
  const short=(await run('abcdef','fixture',{max_output:4})).structuredContent;
  assert.equal(short.stdout,'echo');
  assert.equal((await call('ssh_exec',{output_id:short.output_id,offset:4})).structuredContent.stdout,':abcdef');
  const before=logins;
  const src=join(root,'src space'), dst=join(root,"remote ' 中文"), back=join(root,'download');
  mkdirSync(join(src,'sub'),{recursive:true}); mkdirSync(dst); mkdirSync(back);
  writeFileSync(join(src,'sub/data'),'hello'); writeFileSync(join(src,'a b'),'ok');
  writeFileSync(join(src,'skip.tmp'),'ignore'); writeFileSync(join(dst,'keep'),'preserve');
  const transfer=async (up,opts={})=>{
    const res=await call('ssh_sync',{host:'fixture',direction:up?'upload':'download',local:(up?src:back)+'/',remote:dst+'/',...opts});
    assert.equal(res.isError,false,res.content[0].text); return res.structuredContent;
  };
  await transfer(true,{dryRun:true}); assert(!existsSync(join(dst,'a b')));
  const push={verbose:true,exclude:['*.tmp']};
  await transfer(true,push);
  assert.equal(readFileSync(join(dst,'sub/data'),'utf8'),'hello'); assert(!existsSync(join(dst,'skip.tmp')));
  const stable=statSync(join(dst,'a b')).ino;
  const repeat=await transfer(true,push); assert(!JSON.stringify(repeat).includes('sub/data'));
  writeFileSync(join(src,'sub/data'),'updated content');
  await transfer(true,push); assert.equal(statSync(join(dst,'a b')).ino,stable);
  assert.equal(readFileSync(join(dst,'keep'),'utf8'),'preserve');
  await transfer(false,{files:['sub/data','a b']});
  assert.equal(readFileSync(join(back,'sub/data'),'utf8'),'updated content');
  assert.equal(readFileSync(join(back,'a b'),'utf8'),'ok'); assert(!existsSync(join(back,'keep')));
  writeFileSync(join(src,'a b'),'OK');
  await transfer(true,{files:['a b','sub/data'],checksum:true});
  assert.equal(readFileSync(join(dst,'a b'),'utf8'),'OK');
  await transfer(false,{checksum:true}); assert.equal(readFileSync(join(back,'a b'),'utf8'),'OK');
  const binary=Buffer.alloc(4*1024*1024+5,0xfa);
  writeFileSync(join(src,'binary'),binary);
  await transfer(true,{mode:'rsync',local:join(src,'binary'),remote:join(dst,'copy.bin')});
  await transfer(false,{mode:'rsync',local:join(back,'returned.bin'),remote:join(dst,'copy.bin')});
  assert(binary.equals(readFileSync(join(back,'returned.bin'))));
  const missing=await call('ssh_sync',{host:'fixture',direction:'download',mode:'rsync',remote:join(dst,'missing'),local:join(back,'unwanted')});
  assert(missing.isError); assert(!existsSync(join(back,'unwanted')));
  assert.equal(logins,before);
  const invalid=await call('ssh_sync',{host:'fixture',direction:'upload',local:src,remote:dst,files:['../bad']}); assert(invalid.isError);
  console.log('PASS: rsync both directions, dry run, exclude, no deletion, incremental changes, file lists, checksum, reuse, traversal rejection');
  const tunnel=await call('ssh_tunnel',{action:'start',host:'fixture',remote_port:port});
  assert.equal(tunnel.isError,false,tunnel.content[0].text);
  assert.equal((await call('ssh_tunnel',{action:'stop',id:tunnel.structuredContent.id})).structuredContent.stopped,1);
  hosts[1].user='second';
  writeFileSync(join(root,'.dsh/dsh-ssh.json'),JSON.stringify({version:1,hosts}));
  assert.equal((await run('new-user',aliases[1])).isError,false); assert.equal(logins,2);
  writeFileSync(join(root,'.ssh/config'),`Host fixture-open\n HostName 127.0.0.1\n User mock\n Port ${port}\n IdentityFile ${keyPath}\n`,{mode:0o600});
  const open=await run('open','fixture-open');assert.equal(open.isError,false,open.content[0].text);assert.equal(logins,2);
  const lost=await run('disconnect');assert(lost.isError);assert.equal(drops,1);assert.equal(logins,2);
  console.log('PASS: four tools, key check, alias reuse, config refresh, OpenSSH, tunnels, paging and no replay');
} finally { await client.close(); ssh.close(); rmSync(root,{recursive:true,force:true}); }
