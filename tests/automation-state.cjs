const assert=require('node:assert/strict');const {verificarEstadoOficial}=require('../official-state-guard.cjs');
const job={client_id:'loja',automation_meta_json:JSON.stringify({runtime_key:'v1',flow:'Funil'}),event_name:'evento'},tenant={wp_url:'https://loja.example.invalid',api_key:'teste'};
const row={runtime_key:'v1',flow:'Funil',trigger_event:'evento',is_active:1,whatsapp_provider:'official'};
const options=r=>({clientes:['loja'],axios:{get:async()=>({data:{automations:r}})}});
(async()=>{
 assert.equal(await verificarEstadoOficial(job,tenant,options([row])),true);
 for(const rows of [[],[{...row,is_active:0}],[{...row,runtime_key:'v2'}],[{...row,whatsapp_provider:'normal'}],[row,row]])assert.equal(await verificarEstadoOficial(job,tenant,options(rows)),false);
 await assert.rejects(verificarEstadoOficial(job,null,options([row])),/configuration/);
 await assert.rejects(verificarEstadoOficial(job,tenant,{clientes:['loja'],axios:{get:async()=>{throw Error('offline')}}}),/offline/);
 assert.equal(await verificarEstadoOficial({client_id:'outra',automation_meta_json:'{}'},null,{clientes:['loja']}),true);
 const fs=require('fs'),vm=require('vm');const source=fs.readFileSync(require('path').join(__dirname,'../server.js'),'utf8');
 const worker=source.slice(source.indexOf('async function processQueueJobs('),source.indexOf('function startQueueWorker('));
 for(const mode of ['active','inactive','unavailable']){
  let sends=0,processing=0,patches=[];
  const context={fetchDueQueueJobs:async()=>[{...job,id:10,attempts:0,lead_payload_json:'{"phone":"5511999990000"}',template_ref_json:'{"name":"modelo"}'}],getTenantById:async()=>tenant,
   verificarEstadoOficial:async()=>{if(mode==='unavailable')throw Error('offline');return mode==='active'},axios:{},markQueueJobProcessing:async()=>{processing++},markQueueJobResult:async(id,p)=>patches.push(p),nowMysql:()=>'',addLog(){},waContext:{run:async(c,fn)=>fn()},waCredentialsForTenant:()=>({}),sendWhatsAppRequest:async()=>{sends++;return {messages:[{id:'simulado'}]}},upsertTrackedMessage(){}};
  vm.createContext(context);vm.runInContext(worker+';globalThis.run=processQueueJobs;',context);await context.run();
  assert.equal(sends,mode==='active'?1:0);assert.equal(processing,mode==='active'?1:0);
  if(mode==='inactive')assert.equal(patches[0].status,'cancelled');if(mode==='unavailable')assert.equal(patches.length,0);
 }
 console.log('RA3: oficial respeita pausa, edição, remoção e provedor; indisponibilidade bloqueia e outras lojas preservadas.');
})().catch(e=>{console.error(e);process.exitCode=1});
