import { createServer } from 'node:net';
import { once } from 'node:events';
import { randomUUID } from 'node:crypto';
import { DEFAULTS, connectChain } from './vendor/connect.mjs';
import { resolveTarget } from './hosts.mjs';

// One opening promise per effective identity. A broken lease is never replayed.
export class Pool {
  entries = new Map();
  tunnels = new Map();
  closed = false;
  constructor(dial=connectChain) {
    this.dial=dial;
    this.timer=setInterval(()=>{
      for(const entry of this.entries.values()) {
        if(!entry.users && Date.now()-entry.last>1800000) this.drop(entry);
      }
    },60000).unref();
  }
  drop(entry){
    if(entry.dead) return;
    entry.dead=true;
    if(this.entries.get(entry.key)===entry) this.entries.delete(entry.key);
    for(const t of this.tunnels.values()) if(t.entry===entry) t.stop();
    for(const client of entry.clients??[]) client.end();
  }
  open(resolved){
    const {key,store,target}=resolved;
    const entry={key,users:0,last:Date.now(),aliases:new Set()};
    this.entries.set(key,entry);
    entry.opening=this.dial({store,opts:DEFAULTS},target).then(({client,hops})=>{
      entry.clients=[client,...hops];
      if(entry.dead){for(const c of entry.clients)c.end(); throw Error('连接建立期间配置已变更');}
      for(const c of entry.clients){
        c.once('close',()=>this.drop(entry));
        c.once('error',()=>this.drop(entry));
      }
      return client;
    }).catch(err=>{ this.drop(entry); throw err; });
    return entry;
  }
  async use(hosts,alias,signal,fn){
    signal.throwIfAborted();
    const resolved=await resolveTarget(hosts,alias);
    signal.throwIfAborted();
    if(this.closed) throw Error('连接池已关闭');
    for(const other of this.entries.values()) {
      if(other.key===resolved.key || !other.aliases.delete(alias)) continue;
      for(const t of this.tunnels.values()) if(t.host===alias) t.stop();
      if(!other.aliases.size && !other.users) this.drop(other);
    }
    const entry=this.entries.get(resolved.key)??this.open(resolved);
    entry.aliases.add(alias);
    entry.users++;
    try {
      const client=await entry.opening;
      signal.throwIfAborted();
      if(entry.dead || !entry.aliases.has(alias)) throw Error('连接已失效，请检查主机配置');
      return await fn(client,entry);
    } finally {
      entry.last=Date.now(); entry.users--;
      if(!entry.users && !entry.aliases.size) this.drop(entry);
    }
  }
  async tunnel(hosts,args,signal){
    const {action,host,id,remote_port,remote_host='127.0.0.1',local_port=0}=args;
    const targets=[...this.tunnels.values()].filter(t=>!host||t.host===host);
    if(action==='list') return targets.map(t=>t.info);
    if(action==='stop' || action==='stop-all') {
      const chosen=action==='stop'?targets.filter(t=>t.info.id===id):targets;
      if(action==='stop' && !chosen.length) throw Error('未找到隧道，请指定有效 id');
      for(const t of chosen)t.stop();
      return {stopped:chosen.length};
    }
    if(!host||!remote_port) throw Error('启动隧道需要 host 和 remote_port');
    return this.use(hosts,host,signal,async (client,entry)=>{
      const sockets=new Set();
      const server=createServer(socket=>{
        sockets.add(socket);
        socket.on('error',()=>socket.destroy());
        socket.once('close',()=>sockets.delete(socket));
        client.forwardOut('127.0.0.1',socket.remotePort??0,remote_host,remote_port,(err,ch)=>{
          if(err) return socket.destroy();
          if(socket.destroyed) return ch.close();
          ch.on('error',()=>socket.destroy());
          ch.once('close',()=>socket.destroy()); socket.once('close',()=>ch.close());
          socket.pipe(ch).pipe(socket);
        });
      });
      server.listen(local_port,'127.0.0.1');
      try { await once(server,'listening',{signal}); signal.throwIfAborted(); if(entry.dead) throw Error('SSH 连接已关闭'); }
      catch(err){ server.close(); throw err; }
      const info={id:randomUUID(),host,local_port:server.address().port,remote_port,remote_host};
      const stop=()=>{
        if(!this.tunnels.delete(info.id))return;
        server.close(); for(const s of sockets) s.destroy();
        entry.users--; entry.last=Date.now();
      };
      entry.users++; server.on('error',stop);
      this.tunnels.set(info.id,{entry,host,info,stop});
      return info;
    });
  }
  close(){
    clearInterval(this.timer); this.closed=true;
    for(const entry of this.entries.values()) this.drop(entry);
  }
}
