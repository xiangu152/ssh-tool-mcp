import { Server } from '@modelcontextprotocol/sdk/server/index.js';
import { StdioServerTransport } from '@modelcontextprotocol/sdk/server/stdio.js';
import { ListToolsRequestSchema, CallToolRequestSchema } from '@modelcontextprotocol/sdk/types.js';
import Ajv from 'ajv';
import { inventory, visible } from './hosts.mjs';
import { Pool } from './pool.mjs';
import { execute, readOutput, outputOptions } from './exec.mjs';
import { transfer, syncOptions } from './transfer.mjs';

const text={type:'string',pattern:'\\S'};
const names={type:'array',items:text,uniqueItems:true,minItems:1};
const flag={type:'boolean'};
const port={type:'integer',minimum:1,maximum:65535};
const ajv=new Ajv({ownProperties:true});
const tools=new Map();
function define(name,description,properties,required=[]){
  const inputSchema={type:'object',properties,required,additionalProperties:false};
  const readOnly=name==='ssh_list';
  const spec={name,description,inputSchema,annotations:{readOnlyHint:readOnly,destructiveHint:!readOnly,openWorldHint:!readOnly}};
  tools.set(name,{spec,validate:ajv.compile(inputSchema)});
}
define('ssh_list','List configured aliases. verbose adds non-secret connection metadata.',{query:text,verbose:flag});
define('ssh_exec','Run once on host, hosts, or environment/tags. No automatic replay. For more output pass output_id and offset only.',{
  host:text,hosts:names,command:text,environment:text,tags:names,maxWorkers:{type:'integer',minimum:1,maximum:8},...outputOptions
});
define('ssh_sync','Transfer absolute paths. Source trailing / copies contents. SFTP or incremental rsync without deletion.',{
  host:text,direction:{type:'string',enum:['upload','download']},local:text,remote:text,...syncOptions
},['host','direction','local','remote']);
define('ssh_tunnel','Loopback forwarding. start: host + remote_port. stop: id. stop-all optionally filters by host.',{
  action:{type:'string',enum:['start','list','stop','stop-all']},host:text,id:text,remote_host:text,remote_port:port,local_port:{...port,minimum:0}
},['action']);

async function commands(pool,hosts,args,signal){
  if(args.offset!==undefined || !args.command) throw Error('执行需要 command；分页需 output_id');
  if(args.host && (args.hosts || args.tags || args.environment)) throw Error('host 不能与集群筛选混用');
  if(!args.host && !args.hosts && !args.tags && !args.environment) throw Error('请选择目标主机或指定筛选条件');
  const selected=args.host?[args.host]:(args.hosts??[...hosts.keys()]);
  if(selected.some(n=>!hosts.has(n))) throw Error('包含未配置的主机，未执行');
  const targets=selected.filter(name=>{
    const entry=hosts.get(name);
    return (!args.environment || args.environment===entry.environment) && (!args.tags || args.tags.every(tag=>entry.tags.includes(tag)));
  });
  if(!targets.length) throw Error('没有匹配主机，未执行');
  const results=[];
  let cursor=0;
  const budget=args.max_output??Math.max(256,Math.floor(8192/targets.length));
  async function worker(){
    while(cursor<targets.length){
      signal.throwIfAborted();
      const i=cursor++, host=targets[i];
      try {
        const result=await pool.use(hosts,host,signal,c=>execute(c,{...args,max_output:budget},signal));
        if(result.ok && !result.truncated && !result.stderr) results[i]={host,stdout:result.stdout};
        else results[i]={host,...result};
      }catch(e){results[i]={host,ok:false,error:e.message};}
    }
  }
  await Promise.all(Array.from({length:Math.min(args.maxWorkers??4,targets.length)},worker));
  if(!args.host) return {results};
  const {host,...only}=results[0];
  return only;
}

export function createServer({pool=new Pool()}={}) {
  const server=new Server({name:'dsh-ssh',version:'2.0.1'},{capabilities:{tools:{}}});
  server.setRequestHandler(ListToolsRequestSchema,()=>({tools:[...tools.values()].map(t=>t.spec)}));
  async function dispatch(name,args,signal){
    const item=tools.get(name);
    if(!item) throw Error('未知工具');
    if(!item.validate(args)) throw Error(ajv.errorsText(item.validate.errors));
    signal.throwIfAborted();
    if(name==='ssh_exec' && args.output_id){
      if(Object.keys(args).some(k=>!['output_id','offset','max_output'].includes(k))) throw Error('分页不能同时执行命令');
      return readOutput(args);
    }
    if(name==='ssh_tunnel' && args.action!=='start') return pool.tunnel(null,args,signal);
    const hosts=await inventory();
    if(name==='ssh_list'){
      const query=(args.query??'').toLowerCase();
      return [...hosts.values()].filter(h=>[h.alias,h.description,h.environment,h.host,...h.tags].some(s=>s?.toLowerCase().includes(query))).map(h=>visible(h,args.verbose));
    }
    if(name==='ssh_exec')return commands(pool,hosts,args,signal);
    if(!hosts.has(args.host)) throw Error('请指定已配置的目标别名');
    if(name==='ssh_tunnel') return pool.tunnel(hosts,args,signal);
    return transfer(args,fn=>pool.use(hosts,args.host,signal,fn),signal);
  }
  server.setRequestHandler(CallToolRequestSchema,async ({params},{signal})=>{
    try {
      const result=await dispatch(params.name,params.arguments??{},signal);
      const isError=result.ok===false || !!result.results?.some(x=>x.ok===false);
      return {isError,content:[{type:'text',text:JSON.stringify(result)}]};
    } catch(e){return {isError:true,content:[{type:'text',text:JSON.stringify({error:e.message})}]};}
  });
  server.onclose=()=>pool.close();
  return server;
}
if(import.meta.main){
  const server=createServer();
  for(const s of ['SIGTERM','SIGINT']) process.once(s,async()=>{await server.close();process.exit(0)});
  await server.connect(new StdioServerTransport());
}
