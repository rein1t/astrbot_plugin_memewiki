/* Real BV handler + real second-click confirmation; all requests mocked. */
const assert=require("node:assert/strict"),fs=require("node:fs"),path=require("node:path"),vm=require("node:vm");
const html=fs.readFileSync(path.join(__dirname,"../views/slang/index.html"),"utf8");
const confirm=html.slice(html.indexOf("  var armedTimers"),html.indexOf("  /* ---------------- scope / tabs"));
const handler=html.slice(html.indexOf('  $("videoSubmit").addEventListener'),html.indexOf('  $("contribRotate").addEventListener'));
const nodes=new Map();let clock=10000,calls=[],release=null,fail=false;
function $(id){if(!nodes.has(id)){const n={value:"",textContent:"",disabled:false,dataset:{},handlers:{},classList:{add(){},remove(){}}};n.addEventListener=(event,fn)=>{n.handlers[event]=fn;};nodes.set(id,n);}return nodes.get(id);}
async function api(method,endpoint,data){calls.push({method,endpoint,data});await new Promise(r=>{release=r;});if(fail)throw new Error("受理状态未知");return {status:"ok",message:"已受理，不代表发布"};}
const context=vm.createContext({$,scope:"g1",api,unwrap:x=>x,setStatus:(n,t)=>{n.textContent=t;},loadSubmissions:async()=>{},WeakMap,Date:{now:()=>clock},setTimeout:(...args)=>{const t=setTimeout(...args);t.unref();return t;},clearTimeout});
vm.runInContext(confirm+handler,context);
async function settle(){for(let n=0;n<4;n++)await new Promise(r=>setImmediate(r));}
async function click(){if(!$("videoSubmit").disabled)$("videoSubmit").handlers.click.call($("videoSubmit"));await settle();}
async function main(){
  await click();assert.equal(calls.length,0);assert.match($("videoStatus").textContent,/填写BV/);
  $("videoInput").value="BV1xx411c7mD";$("videoReason").value="包含一个有据的梗";
  await click();assert.equal(calls.length,0);assert.equal($("videoSubmit").textContent,"确认交站方解析");
  clock+=400;await click();assert.equal(calls.length,1);assert.equal($("videoSubmit").disabled,true);
  assert.deepEqual(JSON.parse(JSON.stringify(calls[0])),{method:"POST",endpoint:"contrib/video",data:{scope:"g1",video:"BV1xx411c7mD",reason:"包含一个有据的梗"}});
  await click();assert.equal(calls.length,1);release();await settle();assert.equal($("videoSubmit").disabled,false);assert.match($("videoStatus").textContent,/不代表发布/);
  await click();clock+=400;fail=true;await click();release();await settle();assert.match($("videoStatus").textContent,/未知/);assert.equal($("videoInput").value,"BV1xx411c7mD");assert.equal($("videoReason").value,"包含一个有据的梗");assert.equal($("videoSubmit").disabled,false);
  console.log("video submission: 5 scenarios passed");
}
main().catch(e=>{console.error(e);process.exitCode=1;});
