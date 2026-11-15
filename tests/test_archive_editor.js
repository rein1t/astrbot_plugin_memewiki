/* Exercise production editor handlers with offline delayed APIs, including real confirmation helper. */
const assert=require("node:assert/strict");
const fs=require("node:fs"), path=require("node:path"), vm=require("node:vm");
const html=fs.readFileSync(path.join(__dirname,"../views/slang/index.html"),"utf8");
const archive=html.slice(html.indexOf("/* ---------------- 档案 ---------------- */"),html.indexOf("/* ---------------- 同步 ---------------- */"));
const confirm=html.slice(html.indexOf("  var armedTimers"),html.indexOf("  /* ---------------- scope / tabs"));
const nodes=new Map(), documentHandlers={};
function element(id){
  if(!nodes.has(id)){
    const classes=new Set();
    const n={id,disabled:false,checked:false,textContent:"",innerHTML:"",handlers:{},dataset:{},value:"",focus(){},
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
async function api(method,endpoint,data){
  calls.push({method,endpoint,data});
  const row=rows.find(r=>r.term===(data&&data.term));
  let result;
  if(endpoint.startsWith("archive/detail?")){
    const term=new URL("https://offline.invalid/"+endpoint).searchParams.get("term");
    const item=rows.find(r=>r.term===term);
    result=item?{...item,status:"ok",original_source:"web_search",legacy:false}:{status:"error",message:"已回收"};
  }else if(endpoint.startsWith("archive?"))result={page:1,pages:1,total:rows.length,items:rows.map(r=>({...r}))};
  else if(endpoint==="archive/summarize")result={status:"ok",term:data.term,version:data.version,hint:corrected+"\n\n## 参考链接\n- [参考 1](<https://source.example/article>)",tags:["生成标签"],keywords:["生成关键词"]};
  else if(endpoint==="archive/save")result=null;
  else if(endpoint==="archive/batch")result={status:"ok",mode:"full",requested:2,done:["甲词"],failed:[{term:"乙词",reason:"已回收、版本变化或输出不合格，旧档案保留"}],skipped:[],remaining:1,queue_total:3,stopped:"",message:"本轮整理成功 1 条，1 条未改动（旧档案保留），还有 1 条没整理，再点一次接着上一轮往下走"};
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
const document={getElementById:element,querySelectorAll(selector){(documentHandlers[selector] ||= []);return selector===".arc-select:checked"?selectedIdx.map(idx=>({checked:true,dataset:{idx:String(idx)}})):[];},addEventListener(type,fn){(documentHandlers[type] ||= []).push(fn);}};
const context=vm.createContext({document,window:{},api,unwrap:x=>x,esc:String,mdPreview:String,fmtTime:()=>"now",setStatus:(n,text)=>{n.textContent=text;},flash(){},
  loadSubmissions:async()=>{},setTimeout:(...args)=>{const t=setTimeout(...args); t.unref();return t;},clearTimeout,
  Date:{now:()=>clock},WeakMap,URL,console});
vm.runInContext('var scope="", archivePage=1,archivePages=1,archiveQuery="",archiveOrder="asc",archiveTotal=0,archiveLoading=false,archiveLoadSeq=0; function $(id){return document.getElementById(id);}',context);
vm.runInContext(confirm+archive,context,{filename:"production-single-archive-editor.js"});
async function settle(){for(let i=0;i<6;i++)await new Promise(resolve=>setImmediate(resolve));}
async function fire(id,type="click",extra={}){
  const node=element(id); if(node.disabled)return;
  for(const fn of node.handlers[type]||[])await fn.call(node,{target:node,key:"",preventDefault(){},...extra});
  await settle();
}
async function input(id,value){element(id).value=value;await fire(id,"input");}
async function open(term="甲词"){await context.openArchiveEditor({term,hint:"stale list preview"});}
function count(endpoint){return calls.filter(c=>c.endpoint===endpoint).length;}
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
  // 12. One-click refresh with no selection asks for the confirmation, then整理整库 but never auto-uploads.
  reset();selectedIdx=[];calls=[];
  await fire("arcBatchRefresh");assert.equal(count("archive/batch"),0);assert.equal(element("arcBatchRefresh").textContent,"确认整理全部待整理档案");
  clock+=400;await fire("arcBatchRefresh");assert.equal(count("archive/batch"),1);
  const batchCall=calls.find(c=>c.endpoint==="archive/batch");assert.deepEqual(Object.keys(batchCall.data),[]);
  assert.equal(count("contrib/create"),0);assert.match(element("arcStatus").textContent,/本轮整理成功 1 条/);assert.match(element("arcStatus").textContent,/还有 1 条没整理/);
  assert.equal(element("arcBatchRefresh").disabled,false);
  // 13. With rows checked the batch is limited to the selection and reports its own bound.
  reset();selectedIdx=[1];calls=[];
  await fire("arcBatchRefresh");assert.equal(element("arcBatchRefresh").textContent,"确认整理选中的 1 条");
  clock+=400;await fire("arcBatchRefresh");
  const picked=calls.find(c=>c.endpoint==="archive/batch");assert.deepEqual(Array.from(picked.data.terms),["乙词"]);
  assert.equal(count("archive/save"),0);assert.equal(count("contrib/create"),0);
  // 14. A failed batch leaves the local archive untouched and clears the disabled state.
  reset();selectedIdx=[];failure="archive/batch";
  await fire("arcBatchRefresh");clock+=400;await fire("arcBatchRefresh");
  assert.match(element("arcStatus").textContent,/一键整理失败/);assert.match(element("arcStatus").textContent,/本地档案未改/);
  assert.equal(element("arcBatchRefresh").disabled,false);assert.equal(count("archive/save"),0);
  console.log("archive editor: 16 scenarios passed");
}
main().catch(error=>{console.error(error);process.exitCode=1;});
