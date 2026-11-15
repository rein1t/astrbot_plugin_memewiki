/* Run production archive-tab JavaScript with a small offline DOM/API fixture. */
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
const vm = require("node:vm");
const html = fs.readFileSync(path.join(__dirname, "../views/slang/index.html"), "utf8");
const archive = html.slice(html.indexOf("/* ---------------- 档案 ---------------- */"), html.indexOf("/* ---------------- 同步 ---------------- */"));
const nodes = new Map();
function element(id) {
  if (!nodes.has(id)) {
    const n = {id, disabled:false, checked:false, textContent:"", innerHTML:"", max:"", handlers:{}, dataset:{}, classList:{add(){},remove(){},contains(){return false;}}, focus(){}};
    let value = "";
    Object.defineProperty(n,"value",{get(){return value;},set(v){value=String(v);}});
    n.addEventListener = (type,fn) => { (n.handlers[type] ||= []).push(fn); };
    nodes.set(id,n);
  }
  return nodes.get(id);
}
let rows = [];
let calls = [];
let paused = null;
let pauseNext = false;
let failNext = false;
function resetRows(n) { rows = Array.from({length:n},(_,i)=>({term:"词"+(i+1),number:i+1,hint:"内容",status:"ok",source:"search"})); }
async function api(method,endpoint,data) {
  calls.push({method,endpoint,data});
  if (method === "GET" && endpoint.startsWith("archive?")) {
    const url = new URL("https://offline.invalid/"+endpoint);
    const page = Number(url.searchParams.get("page"));
    const q = url.searchParams.get("q") || "";
    const items = rows.filter(row=>row.term.includes(q));
    if(url.searchParams.get("order") === "desc") items.reverse();
    const pages = Math.max(1,Math.ceil(items.length/10));
    const result = {page,pages,total:items.length,out_of_range:page>pages,items:items.slice((page-1)*10,page*10)};
    if (failNext) { failNext=false; throw new Error("offline failure"); }
    if (pauseNext) { pauseNext=false; await new Promise(resolve=>{paused=resolve;}); }
    return result;
  }
  if (endpoint === "archive/delete") {
    const terms = data.terms || [data.term];
    rows=rows.filter(row=>!terms.includes(row.term)).map((row,i)=>({...row,number:i+1}));
    return {status:"ok",removed:terms.length};
  }
  throw new Error("Unexpected API: "+method+" "+endpoint);
}
const document = {getElementById:element,addEventListener(){},querySelectorAll(){return [];}};
const context = vm.createContext({document,window:{},api,unwrap:x=>x,esc:String,mdPreview:String,fmtTime:()=>"now",setStatus:(n,text)=>{n.textContent=text;},flash(){},confirmInline:(button,fn)=>{fn();return true;},setTimeout(){},setInterval(){return 1;},clearInterval(){},disarm(){},console});
const initialOrder=html.match(/var archiveOrder = "(asc|desc)"/)[1];
assert.equal(initialOrder,"desc");
vm.runInContext('var archivePage=1, archivePages=1, archiveQuery="", archiveOrder="'+initialOrder+'", archiveTotal=0, archiveLoading=false, archiveLoadSeq=0; function $(id){return document.getElementById(id);}',context);
vm.runInContext(archive,context,{filename:"production-archive-tab.js"});
async function settle() { for(let i=0;i<5;i++) await new Promise(resolve=>setImmediate(resolve)); }
async function fire(id,type="click",extra={}) {
  const node=element(id);
  if(node.disabled) return;
  const ev={key:"",preventDefault(){},...extra};
  for(const fn of node.handlers[type] || []) await fn.call(node,ev);
  await settle();
}
function synced(page,pages,total) {
  for(const suffix of ["","Bottom"]) {
    assert.equal(element("arcPageInfo"+suffix).textContent,"第 "+page+" / "+pages+" 页 · 共 "+total+" 条");
    assert.equal(element("arcJump"+suffix).value,String(page));
    assert.equal(String(element("arcJump"+suffix).max),String(pages));
    assert.equal(element("arcPrev"+suffix).disabled,page<=1);
    assert.equal(element("arcNext"+suffix).disabled,page>=pages);
    assert.equal(element("arcJump"+suffix).disabled,pages<=1);
    assert.equal(element("arcJumpGo"+suffix).disabled,pages<=1);
  }
}
async function jump(id,value,key=false) {element(id).value=value; await fire(key?id:id.replace("Jump","JumpGo"),key?"keydown":"click",{key:"Enter"});}
async function main() {
  // 1. Unique, correctly positioned controls and first page.
  for(const suffix of ["","Bottom"]) for(const id of ["arcPrev","arcNext","arcPageInfo","arcJump","arcJumpGo"]) assert.equal(html.split('id="'+id+suffix+'"').length-1,1);
  assert.ok(html.indexOf('id="arcPrev"')<html.indexOf('id="arcBody"'));
  assert.ok(html.indexOf('id="arcBody"')<html.indexOf('id="arcPrevBottom"'));
  resetRows(21); rows[0].status="miss"; await context.loadArchive(); synced(1,3,21);
  assert.match(calls.at(-1).endpoint,/order=desc/);assert.equal(context.window.__arcItems[0].number,21);
  element("arcOrder").value="asc";await fire("arcOrder","change");synced(1,3,21);assert.match(calls.at(-1).endpoint,/order=asc/);
  const firstRow=element("arcBody").innerHTML.split("</tr>")[0];
  assert.equal((firstRow.match(/<td(?:\s|>)/g)||[]).length,8);
  assert.ok(!firstRow.includes("badge")&&!firstRow.includes("管理 / 纠错"));
  assert.match(firstRow,/>管理<\/button>/);
  assert.equal(context.window.__arcItems[0].status,"miss");
  // 2. Both directions share state and disable both bars while fetching.
  pauseNext=true;
  const navigating=fire("arcNextBottom"); await settle();
  for(const suffix of ["","Bottom"]) for(const id of ["arcPrev","arcNext","arcJump","arcJumpGo"]) assert.equal(element(id+suffix).disabled,true);
  paused(); await navigating; synced(2,3,21);
  await fire("arcPrev"); synced(1,3,21);
  // 3. Top button, bottom Enter, and identical invalid-input validation.
  await jump("arcJump","3"); synced(3,3,21);
  await jump("arcJumpBottom","2",true); synced(2,3,21);
  const count=calls.length;
  for(const id of ["arcJump","arcJumpBottom"]) for(const value of ["0","-1","1.5","4","","abc","2e0"]) {await jump(id,value); synced(2,3,21);}
  assert.equal(calls.length,count);
  assert.match(element("arcStatus").textContent,/整数页码/);
  // 4. Filter and reset preserve one shared query/page state.
  element("arcQ").value="词1"; await fire("arcSearch"); synced(1,2,11);
  await fire("arcNextBottom"); synced(2,2,11); assert.match(calls.at(-1).endpoint,/q=/);
  await fire("arcReset"); synced(1,3,21);
  // 5. Empty and single-page states have all navigation disabled.
  resetRows(0); await context.loadArchive(); synced(1,1,0); assert.match(element("arcBody").innerHTML,/没有匹配/);
  resetRows(1); await context.loadArchive(); synced(1,1,1);
  // 6. Real delegated delete refreshes a disappearing tail page to the new last page.
  resetRows(21); await context.loadArchive(); await jump("arcJumpBottom","3");
  const del={getAttribute:()=>"词21",disabled:false};
  await fire("arcBody","click",{target:{closest:selector=>selector==="button.arc-del"?del:null}});
  synced(2,2,20); assert.ok(!element("arcBody").innerHTML.includes('data-term="词21"'));
  // 7. Server sort changes page, preserves global numbers, and synchronizes both bars.
  element("arcOrder").value="desc"; await fire("arcOrder","change"); synced(1,2,20);
  assert.match(calls.at(-1).endpoint,/order=desc/);
  assert.equal(context.window.__arcItems[0].number,20);
  assert.equal(context.window.__arcItems.at(-1).number,11);
  await fire("arcNextBottom"); synced(2,2,20);
  assert.equal(context.window.__arcItems[0].number,10);
  element("arcOrder").value="asc"; await fire("arcOrder","change"); synced(1,2,20);
  // 8. An older filter response cannot overwrite a newer reset response.
  resetRows(21); pauseNext=true; element("arcQ").value="词1"; await fire("arcSearch");
  await fire("arcReset"); synced(1,3,21); paused(); await settle(); synced(1,3,21);
  // 9. Failed loads leave both bars consistent and re-enable valid actions.
  failNext=true; await context.loadArchive(); synced(1,3,21); assert.match(element("arcBody").innerHTML,/加载失败/);
  // 10. A stale ascending response cannot replace a newer descending response.
  pauseNext=true; const old=context.loadArchive(); await settle();
  element("arcOrder").value="desc"; await fire("arcOrder","change");
  assert.equal(context.window.__arcItems[0].number,21);
  paused(); await old; assert.equal(context.window.__arcItems[0].number,21);
  synced(1,3,21);
  console.log("archive pager: 10 scenarios passed");
}
main().catch(error=>{console.error(error);process.exitCode=1;});
