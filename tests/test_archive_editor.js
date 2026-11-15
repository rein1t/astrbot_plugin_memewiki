/* Exercise production editor handlers with offline delayed APIs, including real confirmation helper.
   The one-click cleanup runs as a background job: the panel posts once, then polls batch/state.
   Timers are kept in a local registry so polling can be advanced step by step, offline. */
const assert=require("node:assert/strict");
const fs=require("node:fs"), path=require("node:path"), vm=require("node:vm");
const html=fs.readFileSync(path.join(__dirname,"../views/slang/index.html"),"utf8");
const archive=html.slice(html.indexOf("/* ---------------- 档案 ---------------- */"),html.indexOf("/* ---------------- 同步 ---------------- */"));
const confirm=html.slice(html.indexOf("  var armedTimers"),html.indexOf("  /* ---------------- scope / tabs"));
const nodes=new Map(), documentHandlers={};
function element(id){
  if(!nodes.has(id)){
    const classes=new Set();
    const n={id,disabled:false,checked:false,hidden:false,textContent:"",innerHTML:"",handlers:{},dataset:{},value:"",focus(){},
      classList:{add(x){classes.add(x);},remove(x){classes.delete(x);},contains(x){return classes.has(x);}}};
    n.addEventListener=(type,fn)=>{(n.handlers[type] ||= []).push(fn);}; nodes.set(id,n);
  }
  return nodes.get(id);
}
let rows=[], calls=[], clock=10000, pauseRule=null, pendingRelease=null, failure=null;
const original="## 来源\n已有可靠来源与渠道。\n## 用法\n原始梗义与用法，需要纠正混入的同名事物。";
const corrected="## 来源\n保留的可靠来源。\n## 用法\n纠正后的梗义，不含同名景点资讯。";
function reset(){rows=[{term:"甲词",number:1,hint:original,version:"v1",source:"search",tags:["已有标签"],keywords:["已有关键词"]},{term:"乙词",number:2,hint:original+"乙",version:"v2",source:"llm"}];}
function pause(endpoint){pauseRule=endpoint;}
/* Background job state: what the panel would see on each batch/state poll. */
let batchPlan=[], batchStarted=null, batchCancelled=false;
function planBatch(states){batchPlan=states.slice();}
function nextBatchState(){
  if(!batchPlan.length)throw new Error("no batch state planned");
  return batchPlan.length>1?batchPlan.shift():batchPlan[0];
}
async function api(method,endpoint,data){
  calls.push({method,endpoint,data});
  const row=rows.find(r=>r.term===(data&&data.term));
  let result;
  if(endpoint.startsWith("archive/detail?")){
    const term=new URL("https://offline.invalid/"+endpoint).searchParams.get("term");
    const item=rows.find(r=>r.term===term);
    result=item?{...item,status:"ok",original_source:"web_search",legacy:false}:{status:"error",message:"已回收"};
  }else if(endpoint.startsWith("archive/batch/state")){
    result={status:"ok",...nextBatchState()};
  }else if(endpoint==="archive/batch/cancel"){
    batchCancelled=true;
    result={status:"ok",running:false,message:"已停止整理；正在跑的那条不会落库，旧档案保留"};
  }else if(endpoint==="archive/batch"){
    const wanted=(data&&Array.isArray(data.terms))?data.terms.length:rows.length;
    batchStarted={mode:(data&&Array.isArray(data.terms)&&data.terms.length)?"selected":"full",queued:wanted};
    batchCancelled=false;
    result={status:"ok",running:true,mode:batchStarted.mode,queued:wanted,handled:0,done:[],failed:[],skipped:[],remaining:wanted,queue_total:wanted,stopped:"",current:wanted?"甲词":"",message:"已开始整理 "+wanted+" 条；只改本地正文，未自动上传。"};
  }else if(endpoint.startsWith("archive?"))result={page:1,pages:1,total:rows.length,items:rows.map(r=>({...r}))};
  else if(endpoint==="archive/summarize")result={status:"ok",term:data.term,version:data.version,hint:corrected+"\n\n## 参考链接\n- [参考 1](<https://source.example/article>)",tags:["生成标签"],keywords:["生成关键词"]};
  else if(endpoint==="archive/save")result=null;
  else throw new Error("Unexpected API "+endpoint);
  if(pauseRule===endpoint){pauseRule=null; await new Promise(resolve=>{pendingRelease=resolve;});}
  if(failure===endpoint){failure=null; throw new Error("offline request failure");}
  if(endpoint==="archive/save"){
    if(!row||!rows.includes(row)||row.version!==data.version)return {status:"error",message:"已回收或版本冲突"};
    row.hint=data.hint; row.tags=data.tags; row.keywords=data.keywords; row.version+="+"; return {status:"ok",version:row.version};
  }
  return result;
}
let selectedIdx=[];
function selectorNodes(selector){
  if(selector===".arc-select:checked")return selectedIdx.map(idx=>({checked:true,dataset:{idx:String(idx)}}));
  if(selector===".arc-select")return rows.map((r,idx)=>({checked:selectedIdx.includes(idx),dataset:{idx:String(idx)}}));
  return [];
}
const document={getElementById:element,querySelectorAll(selector){(documentHandlers[selector] ||= []);return selectorNodes(selector);},addEventListener(type,fn){(documentHandlers[type] ||= []).push(fn);}};
/* Virtual timers: nothing runs until tick() advances the clock, and a timer scheduled while
   ticking is due strictly later, so polling can be stepped one round at a time. */
const timers=[]; let timerId=0, virtualNow=0;
function fakeSetTimeout(fn,delay){const t={id:++timerId,fn,dueAt:virtualNow+(Number(delay)||0),cancelled:false};timers.push(t);return t.id;}
function fakeClearTimeout(id){const t=timers.find(x=>x.id===id);if(t)t.cancelled=true;}
const context=vm.createContext({document,window:{},api,unwrap:x=>x,esc:String,mdPreview:String,fmtTime:()=>"now",setStatus:(n,text)=>{n.textContent=text;},flash(){},
  loadSubmissions:async()=>{},setTimeout:fakeSetTimeout,clearTimeout:fakeClearTimeout,
  Date:{now:()=>clock},WeakMap,URL,console});
vm.runInContext('var scope="", archivePage=1,archivePages=1,archiveQuery="",archiveOrder="asc",archiveTotal=0,archiveLoading=false,archiveLoadSeq=0; function $(id){return document.getElementById(id);}',context);
vm.runInContext(confirm+archive,context,{filename:"production-single-archive-editor.js"});
async function settle(){for(let i=0;i<6;i++)await new Promise(resolve=>setImmediate(resolve));}
async function tick(ms){virtualNow+=(Number(ms)||0);for(;;){const due=timers.filter(t=>!t.cancelled&&t.dueAt<=virtualNow).sort((a,b)=>a.dueAt-b.dueAt)[0];if(!due)break;due.cancelled=true;await due.fn();await settle();}}
async function fire(id,type="click",extra={}){
  const node=element(id); if(node.disabled)return;
  for(const fn of node.handlers[type]||[])await fn.call(node,{target:node,key:"",preventDefault(){},...extra});
  await settle();
}
async function input(id,value){element(id).value=value;await fire(id,"input");}
async function open(term="甲词"){await context.openArchiveEditor({term,hint:"stale list preview"});}
function count(endpoint){return calls.filter(c=>c.endpoint===endpoint).length;}
async function loadList(){await context.loadArchive();await settle();}
function batchStateCalls(){return calls.filter(c=>c.endpoint.startsWith("archive/batch/state")).length;}
async function main(){
  reset();await open();
  // 1. Load actual server content/version rather than truncated list cache.
  assert.equal(element("arcEditBody").value,original);assert.ok(element("arcEditModal").classList.contains("show"));
  assert.match(element("arcEditMeta").textContent,/编号 1.*web_search/);assert.equal(calls[0].endpoint,"archive/detail?term=%E7%94%B2%E8%AF%8D");
  // 2. Empty direction does not call provider, save, or remote submission.
  await fire("arcEditRewrite");assert.equal(count("archive/summarize"),0);assert.equal(count("archive/save"),0);assert.equal(count("contrib/create"),0);
  // 3. Preview only updates editable draft. Save is a separate explicit action with version.
  const directionWithUrl="按这个网页纠错 https://source.example/article";
  await input("arcEditDirection",directionWithUrl);await fire("arcEditRewrite");
  assert.equal(calls.find(c=>c.endpoint==="archive/summarize").data.direction,directionWithUrl);
  assert.ok(element("arcEditBody").value.startsWith(corrected));assert.equal(element("arcEditTags").value,"生成标签");assert.equal(element("arcEditKeywords").value,"生成关键词");assert.ok(element("arcEditReferences").innerHTML.includes('href="https://source.example/article"'));assert.equal(rows[0].hint,original);assert.equal(count("archive/save"),0);
  await input("arcEditBody",corrected+"手工补充");await input("arcEditTags","手工标签, 第二标签");await input("arcEditKeywords","手工关键词");await fire("arcEditSave");
  assert.equal(rows[0].hint,corrected+"手工补充");assert.equal(calls.find(c=>c.endpoint==="archive/save").data.version,"v1");assert.equal(count("contrib/create"),0);
  assert.deepEqual(Array.from(rows[0].tags),["手工标签","第二标签"]);assert.deepEqual(Array.from(rows[0].keywords),["手工关键词"]);
  // 4. Manual edits during generation survive a late response; all action buttons guard concurrent work.
  await open();await input("arcEditDirection","修正来源");pause("archive/summarize");
  const generating=fire("arcEditRewrite");await settle();assert.equal(element("arcEditSave").disabled,true);assert.equal(element("arcEditRewrite").disabled,true);
  assert.equal(element("arcEditBody").disabled,false);await input("arcEditBody","生成期间手工稿");pendingRelease();await generating;
  assert.equal(element("arcEditBody").value,"生成期间手工稿");assert.match(element("arcEditStatus").textContent,/未覆盖/);
  // 5. Close/cancel during generation discards late content and makes no persistence call.
  await open();await input("arcEditDirection","纠错");pause("archive/summarize");const closed=fire("arcEditRewrite");await settle();
  const saves=count("archive/save");await fire("arcEditCancel");pendingRelease();await closed;
  assert.equal(element("arcEditModal").classList.contains("show"),false);assert.equal(count("archive/save"),saves);
  // 6. Switch term while a load or generation is delayed; an old request cannot corrupt the new editor.
  pause("archive/detail?term=%E7%94%B2%E8%AF%8D");const oldLoad=open();await settle();await open("乙词");pendingRelease();await oldLoad;
  assert.equal(element("arcEditBody").value,rows[1].hint);assert.match(element("arcEditHeading").textContent,/乙词/);
  await open();await input("arcEditDirection","纠错");pause("archive/summarize");const oldGeneration=fire("arcEditRewrite");await settle();await open("乙词");pendingRelease();await oldGeneration;
  assert.equal(element("arcEditBody").value,rows[1].hint);assert.equal(element("arcEditRewrite").disabled,false);
  // 7. Failed generation and CAS conflict preserve typed content and the saved archive.
  await input("arcEditDirection",directionWithUrl);const draft=element("arcEditBody").value;failure="archive/summarize";await fire("arcEditRewrite");assert.equal(element("arcEditBody").value,draft);
  assert.equal(element("arcEditDirection").value,directionWithUrl);assert.match(element("arcEditStatus").textContent,/当前编辑与原档案均保留/);
  rows[1].version="other-admin";await input("arcEditBody","未保存的人工稿");await fire("arcEditSave");
  assert.equal(rows[1].hint,draft);assert.equal(element("arcEditBody").value,"未保存的人工稿");assert.match(element("arcEditStatus").textContent,/保存失败/);
  // 8. Once save was explicitly sent, cancel is disabled until response; deletion cannot revive it.
  await open();pause("archive/save");const saving=fire("arcEditSave");await settle();assert.equal(element("arcEditCancel").disabled,true);rows=rows.filter(r=>r.term!=="甲词");
  await context.closeArchiveEditor();assert.ok(element("arcEditModal").classList.contains("show"));pendingRelease();await saving;
  assert.match(element("arcEditStatus").textContent,/保存失败/);assert.equal(rows.some(r=>r.term==="甲词"),false);
  // 9. Remote review keeps original title/content fields and needs the real second-click confirmation.
  reset();await open();await input("arcSubmitTitle","自定投稿标题");await input("arcEditBody",original+"用于独立审核的补充正文。");
  const beforeSave=count("archive/save");await fire("arcEditSubmit");assert.equal(count("contrib/create"),0);assert.equal(element("arcEditSubmit").textContent,"确认提交审核");
  clock+=400;await fire("arcEditSubmit");assert.equal(count("contrib/create"),1);assert.equal(count("archive/save"),beforeSave);
  const submitted=calls.find(c=>c.endpoint==="contrib/create").data;assert.deepEqual(Array.from(submitted.tags),["已有标签"]);assert.deepEqual(Array.from(submitted.keywords),["已有关键词"]);assert.equal(submitted.title,"自定投稿标题");assert.equal(submitted.archive_term,"甲词");assert.equal(submitted.version,"v1");assert.equal(rows[0].hint,original);
  // 10. Closing an armed submission and switching term disarms it; new term also needs two clicks.
  await fire("arcEditSubmit");await fire("arcEditCancel");await open("乙词");clock+=400;await fire("arcEditSubmit");assert.equal(count("contrib/create"),1);
  await fire("arcEditCancel");assert.equal(element("arcEditModal").classList.contains("show"),false);
  await open();await input("arcEditDirection","整理");pause("archive/summarize");const metadataRace=fire("arcEditRewrite");await settle();await input("arcEditTags","生成中手工标签");pendingRelease();await metadataRace;assert.equal(element("arcEditTags").value,"生成中手工标签");assert.match(element("arcEditStatus").textContent,/未覆盖/);
  const oldSaves=count("archive/save");await input("arcEditTags","坏,,标签");await fire("arcEditSave");assert.equal(count("archive/save"),oldSaves);assert.match(element("arcEditStatus").textContent,/标签/);
  await input("arcEditBody","## 参考链接\n- [危险](<javascript:alert(1)>)\n- [安全](<https://source.example/?q=%22>)");assert.ok(!element("arcEditReferences").innerHTML.includes("javascript:"));
  // 11. One-click cleanup asks for a second click, then starts a background job and reports progress from polling.
  reset();selectedIdx=[];calls=[];planBatch([{running:true,handled:0,queued:2,remaining:2,done:[],failed:[],skipped:[],current:"甲词",message:""},{running:false,handled:2,queued:2,remaining:0,done:["甲词","乙词"],failed:[],skipped:[],current:"",message:"队列共 2 条：本轮整理成功 2 条；未自动上传"}]);
  await fire("arcBatchRefresh");assert.equal(count("archive/batch"),0);assert.equal(element("arcBatchRefresh").textContent,"确认整理全部待整理档案");
  clock+=400;await fire("arcBatchRefresh");assert.equal(count("archive/batch"),1);
  const batchCall=calls.find(c=>c.endpoint==="archive/batch");assert.deepEqual(Object.keys(batchCall.data),[]);
  assert.equal(element("arcBatchRefresh").disabled,false);
  assert.match(element("arcStatus").textContent,/正在整理第 1 \/ 2 条（甲词）/);
  assert.equal(element("arcBatchCancel").hidden,false);
  await tick(1300);
  assert.equal(batchStateCalls(),1,"the first poll asks once and keeps waiting while the job runs");
  assert.match(element("arcStatus").textContent,/正在整理第 1 \/ 2 条（甲词）/);
  assert.equal(element("arcBatchCancel").hidden,false);
  await tick(1300);
  assert.equal(batchStateCalls(),2);
  assert.match(element("arcStatus").textContent,/本轮整理成功 2 条/);assert.match(element("arcStatus").textContent,/未自动上传/);
  assert.equal(element("arcBatchCancel").hidden,true);assert.equal(count("contrib/create"),0);
  // 12. With rows checked the job is limited to the selection and never auto-uploads.
  reset();selectedIdx=[1];calls=[];planBatch([{running:false,handled:1,queued:1,remaining:0,done:["乙词"],failed:[],skipped:[],current:"",message:"队列共 1 条：本轮整理成功 1 条；未自动上传"}]);
  await fire("arcBatchRefresh");assert.equal(element("arcBatchRefresh").textContent,"确认整理选中的 1 条");
  clock+=400;await fire("arcBatchRefresh");
  const picked=calls.find(c=>c.endpoint==="archive/batch");assert.deepEqual(Array.from(picked.data.terms),["乙词"]);
  assert.equal(count("archive/save"),0);assert.equal(count("contrib/create"),0);
  await tick(1300);
  assert.equal(batchStateCalls(),1);
  assert.match(element("arcStatus").textContent,/本轮整理成功 1 条/);
  assert.equal(element("arcBatchCancel").hidden,true);
  // 13. A failed batch leaves the local archive untouched and clears the disabled state.
  reset();selectedIdx=[];calls=[];failure="archive/batch";
  await fire("arcBatchRefresh");clock+=400;await fire("arcBatchRefresh");
  assert.match(element("arcStatus").textContent,/一键整理失败/);assert.match(element("arcStatus").textContent,/本地档案未改/);
  assert.equal(element("arcBatchRefresh").disabled,false);assert.equal(count("archive/save"),0);assert.equal(element("arcBatchCancel").hidden,true);
  // 14. Stopping asks the server to cancel, stops polling, and says the old archive is kept.
  reset();selectedIdx=[];calls=[];planBatch([{running:true,handled:0,queued:2,remaining:2,done:[],failed:[],skipped:[],current:"甲词",message:""},{running:true,handled:0,queued:2,remaining:2,done:[],failed:[],skipped:[],current:"甲词",message:""}]);
  await fire("arcBatchRefresh");clock+=400;await fire("arcBatchRefresh");
  assert.equal(element("arcBatchCancel").hidden,false);
  const pollsBefore=calls.length;
  await fire("arcBatchCancel");
  assert.equal(count("archive/batch/cancel"),1);assert.equal(batchCancelled,true);
  assert.match(element("arcStatus").textContent,/已停止整理/);assert.match(element("arcStatus").textContent,/旧档案保留/);
  assert.equal(element("arcBatchCancel").hidden,true);assert.equal(element("arcBatchCancel").disabled,false);
  const after=calls.length;await tick(5000);
  assert.equal(calls.length,after,"polling must stop after a cancel: no late batch/state request");
  assert.ok(after>pollsBefore);
  // 15. A failed progress poll says so, stops refreshing and hides the stop button instead of spinning forever.
  reset();selectedIdx=[];calls=[];planBatch([{running:true,handled:0,queued:2,remaining:2,done:[],failed:[],skipped:[],current:"甲词",message:""}]);
  await fire("arcBatchRefresh");clock+=400;await fire("arcBatchRefresh");
  failure="archive/batch/state";await tick(1300);
  assert.match(element("arcStatus").textContent,/读取整理进度失败/);assert.match(element("arcStatus").textContent,/本地档案未改/);
  assert.equal(element("arcBatchCancel").hidden,true);
  const beforeStall=calls.length;await tick(20000);assert.equal(calls.length,beforeStall);
  // 16. Selection is remembered across pages, shown as a count, and can be cleared in one click.
  reset();selectedIdx=[];calls=[];
  await loadList();
  selectedIdx=[0];await element("arcBody").handlers.change[0].call(element("arcBody"),{target:{classList:{contains:x=>x==="arc-select"},checked:true,dataset:{idx:"0"}}});await settle();
  assert.match(element("arcSelInfo").textContent,/已选 1 条/);
  await loadList();
  assert.match(element("arcSelInfo").textContent,/已选 1 条（跨页累计）/,"reloading the list must not drop the selection");
  selectedIdx=[1];await element("arcBody").handlers.change[0].call(element("arcBody"),{target:{classList:{contains:x=>x==="arc-select"},checked:true,dataset:{idx:"1"}}});await settle();
  assert.match(element("arcSelInfo").textContent,/已选 2 条/,"selections pile up across pages");
  /* Clearing unchecks the real page checkboxes; the stub reads them from selectedIdx, so empty it too. */
  selectedIdx=[];await fire("arcSelClear");
  assert.equal(element("arcSelInfo").textContent,"");assert.equal(element("arcSelectAll").checked,false);
  clock+=400;planBatch([{running:false,handled:2,queued:2,remaining:0,done:["甲词","乙词"],failed:[],skipped:[],current:"",message:"队列共 2 条：本轮整理成功 2 条；未自动上传"}]);
  await fire("arcBatchRefresh");clock+=400;await fire("arcBatchRefresh");
  const cleared=calls.find(c=>c.endpoint==="archive/batch");assert.deepEqual(Object.keys(cleared.data),[],"cleared selection must fall back to the whole archive");
  await tick(1300);
  assert.match(element("arcStatus").textContent,/本轮整理成功 2 条/);
  // 17. Select-all only touches the rows of the page that is currently loaded.
  reset();selectedIdx=[];calls=[];
  await loadList();
  element("arcSelectAll").checked=true;await fire("arcSelectAll","change");
  assert.match(element("arcSelInfo").textContent,/已选 2 条/);
  selectedIdx=[];element("arcSelectAll").checked=false;await fire("arcSelectAll","change");
  assert.equal(element("arcSelInfo").textContent,"");
  console.log("archive editor: 17 scenarios passed");
}
main().catch(error=>{console.error(error);process.exitCode=1;});
