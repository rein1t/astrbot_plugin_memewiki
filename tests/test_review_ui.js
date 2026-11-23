/* Integration regressions: production inline script, offline DOM/bridge and a virtual clock. */
const assert = require("node:assert/strict");
const fs = require("node:fs"), path = require("node:path"), vm = require("node:vm");
const html = fs.readFileSync(path.join(__dirname, "../views/slang/index.html"), "utf8");
const script = new vm.Script(html.match(/<script>([\s\S]*?)<\/script>/)[1], { filename: "views/slang/index.html" });
const settle = () => new Promise(resolve => setImmediate(resolve));
const archiveState = (current = "") => ({status:"ok", running:!!current, current, handled:0, queued:3, message:current ? "" : "当前没有正在进行的整理"});
const syncState = running => ({status:"ok", running, db:{count:32}});
const scopedRows = (key, scope) => ({items:[{[key]:"词-" + scope, display:"玩家-" + scope, hits:1}]});

function fixture() {
  const timers = new Map(), nodes = new Map(), calls = [], responses = new Map(), unexpected = [];
  let now = 10000, timerId = 0, boxes = [];
  const archiveRows = [];
  function timer(fn, ms, repeat = false) {
    timers.set(++timerId, {fn, at:now+ms, repeat:repeat ? ms : 0});
    return timerId;
  }
  async function advance(ms) {
    const end = now + ms;
    for (;;) {
      const next = [...timers].filter(([, t]) => t.at <= end).sort((a,b) => a[1].at - b[1].at)[0];
      if (!next) break;
      const [id,t] = next;
      now = t.at;
      if (t.repeat) t.at += t.repeat;
      else timers.delete(id);
      t.fn(); // An unanswered bridge request must not stop the clock or other events.
      await settle();
    }
    now = end;
  }
  function makeNode(id, classes = [], attrs = {}) {
    const handlers = new Map(), classSet = new Set(classes);
    let markup = "";
    return {
      id, dataset:{}, disabled:false, checked:false, hidden:false, textContent:"", value:"",
      classList:{add:k => classSet.add(k), remove:k => classSet.delete(k), contains:k => classSet.has(k),
        toggle(k,on) { if (on) classSet.add(k); else classSet.delete(k); }},
      getAttribute:k => attrs[k],
      closest(selector) {
        if (selector === "button[data-tab]") return this.dataset.tab ? this : null;
        return selector.startsWith("button.") && classSet.has(selector.slice(7)) ? this : null;
      },
      get innerHTML() { return markup; },
      set innerHTML(value) {
        markup = value;
        if (id === "arcBody") boxes = [...markup.matchAll(/<input class="arc-select"[^>]+>/g)].map(([input]) => {
          const box = makeNode("", ["arc-select"]);
          box.dataset.idx = input.match(/data-idx="(\d+)"/)[1];
          box.checked = /\schecked\b/.test(input);
          return box;
        });
      },
      addEventListener(type, fn) {
        if (!handlers.has(type)) handlers.set(type, []);
        handlers.get(type).push(fn);
      },
      fire(type = "click", target = this) {
        for (const fn of handlers.get(type) || []) fn.call(this, {target});
      }
    };
  }
  function node(id) {
    if (!nodes.has(id)) {
      const el = makeNode(id);
      el.hidden = id === "arcBatchCancel";
      el.textContent = {arcBatchRefresh:"一键整理", arcDeleteSelected:"删除选中档案"}[id] || "";
      nodes.set(id, el);
    }
    return nodes.get(id);
  }
  const document = Object.assign(makeNode("document"), {
    getElementById:node, visibilityState:"visible",
    querySelectorAll(selector) {
      if (selector === ".arc-select") return boxes;
      if (selector === ".arc-select:checked") return boxes.filter(b => b.checked);
      return [];
    }
  });
  function fallback(method, endpoint, args) {
    if (method === "GET") switch (endpoint) {
      case "scopes": return {items:["", "g1", "g2"].map(scope => ({scope, label:scope || "全局"}))};
      case "stats": return {db:{count:args.scope === "g2" ? 2 : 1}};
      case "terms": return scopedRows("name", args.scope);
      case "aliases": return scopedRows("alias", args.scope);
      case "ranking": return scopedRows("term", args.scope);
      case "guess/top": return scopedRows("name", args.scope);
      case "archive/batch/state": return archiveState();
      case "archive": {
        const page = Number(args.page), size = Number(args.size), items = archiveRows.slice((page-1)*size, page*size);
        const pages = Math.max(1, Math.ceil(archiveRows.length / size));
        return {page, pages, items, total:archiveRows.length, out_of_range:page > pages};
      }
      case "sync/status": return syncState(false);
      case "contrib/status": return {};
      case "contrib/submissions": case "source/coverage": case "miss": case "alias/reconcile": return {};
      case "alias/pending": return {items:[{target:"站词", slug:"test", aliases:["待传"]}]};
    }
    unexpected.push(method + " " + endpoint);
    throw new Error("unexpected bridge request: " + unexpected.at(-1));
  }
  function reply(method, endpoint, value) {
    const key = method + " " + endpoint;
    if (!responses.has(key)) responses.set(key, []);
    responses.get(key).push(value);
  }
  function pause(method, endpoint) {
    let resolve, reject;
    reply(method, endpoint, new Promise((yes, no) => { resolve = yes; reject = no; }));
    return {resolve, reject};
  }
  async function request(method, endpoint, args) {
    calls.push({method, endpoint, args:args && {...args}});
    const queue = responses.get(method + " " + endpoint);
    return {data:queue && queue.length ? await queue.shift() : fallback(method, endpoint, args)};
  }
  function count(endpoint) { return calls.filter(c => c.endpoint === endpoint).length; }
  function selectTab(tab) {
    const btn = makeNode("tab"); btn.dataset.tab = tab;
    node("tabs").fire("click", btn);
    return settle();
  }
  function changeScope(scope) {
    node("scope").value = scope;
    node("scope").fire("change");
    return settle();
  }
  function visible(on) {
    document.hidden = !on; document.visibilityState = on ? "visible" : "hidden";
    document.fire("visibilitychange");
    return settle();
  }
  function selectArchive(idx) {
    boxes[idx].checked = true;
    node("arcBody").fire("change", boxes[idx]);
  }
  async function confirm(btn, parent = btn) {
    parent.fire("click", btn);
    await advance(400);
    parent.fire("click", btn);
  }
  async function init(tab) {
    const window = {AstrBotPluginPage:{apiGet:(e,a) => request("GET",e,a), apiPost:(e,a) => request("POST",e,a)}};
    // Preserve host console errors so unexpected production callback exceptions fail the test.
    script.runInNewContext({document,window,location:{hash:"#"+tab,search:"?scope=g1"},URL,URLSearchParams,
      console:{error:e => unexpected.push(String(e))}, Date:class extends Date { static now() { return now; } },
      setTimeout:timer, clearTimeout:id => timers.delete(id), setInterval:(fn,ms) => timer(fn,ms,true)});
    await settle();
  }
  function verify() {
    assert.deepEqual(unexpected, []);
    assert.deepEqual([...responses].filter(([,q]) => q.length).map(([key]) => key), [], "all planned replies were used");
  }
  return {node, makeNode, advance, reply, pause, selectTab, changeScope, visible, selectArchive, confirm, init, verify, archiveRows, calls, count};
}

async function archiveVisibility(t) {
  t.reply("GET", "archive/batch/state", archiveState("已在后台"));
  await t.init("archive");
  const stop = t.node("arcBatchCancel"), status = t.node("arcStatus");
  assert.equal(stop.hidden, false);
  assert.match(status.textContent, /已在后台/);
  await t.selectTab("terms");
  await t.advance(2400);
  assert.equal(t.count("archive/batch/state"), 1, "leaving clears the scheduled poll");
  t.reply("GET", "archive/batch/state", archiveState("重新接上"));
  await t.selectTab("archive");
  assert.match(status.textContent, /重新接上/);
  const old = t.pause("GET", "archive/batch/state");
  await t.advance(1200);
  assert.equal(t.count("archive/batch/state"), 3);
  await t.visible(false);
  old.resolve(archiveState("隐藏期间到达的旧进度"));
  await settle();
  await t.advance(2400);
  assert.equal(t.count("archive/batch/state"), 3, "in-flight response cannot restart polls while hidden");
  assert.match(status.textContent, /重新接上/);
  await t.visible(true);
  assert.equal(stop.hidden, true);
  assert.equal(t.count("archive/batch/state"), 4, "return to visible asks the server again");
  assert.equal(t.count("archive"), 4, "if the known job ended while hidden, refresh the archive after reading its result");
}

async function archiveConflictAndStop(t) {
  await t.init("archive");
  const stop = t.node("arcBatchCancel"), refresh = t.node("arcBatchRefresh"), status = t.node("arcStatus");
  const collision = t.pause("POST", "archive/batch");
  t.reply("GET", "archive/batch/state", archiveState("其它页面的任务"));
  await t.confirm(refresh);
  collision.reject(Object.assign(new Error("request failed"), {status:409}));
  await settle();
  assert.equal(stop.hidden, false);
  assert.match(status.textContent, /其它页面的任务/);
  const old = t.pause("GET", "archive/batch/state");
  await t.advance(1200);
  const cancel = t.pause("POST", "archive/batch/cancel");
  stop.fire();
  assert.equal(stop.disabled, true);
  stop.fire();
  assert.equal(t.count("archive/batch/cancel"), 1);
  cancel.resolve({status:"ok", running:false, message:"已停止整理"});
  await settle();
  old.resolve(archiveState("迟到的运行中"));
  await t.advance(3600);
  assert.equal(stop.hidden, true);
  assert.equal(stop.disabled, false);
  assert.match(status.textContent, /已停止整理/);
  assert.equal(t.count("archive/batch/state"), 3, "old poll cannot revive a cancelled job");
  t.reply("POST", "archive/batch", {status:"error", message:"档案功能未开启 (409)"});
  await t.confirm(refresh); await settle();
  assert.match(status.textContent, /一键整理失败.*档案功能未开启/);
  assert.equal(stop.hidden, true);
  assert.equal(t.count("archive/batch/state"), 3, "an explicit application error is not an occupied job");
  t.reply("POST", "archive/batch", {status:"busy"});
  t.reply("GET", "archive/batch/state", archiveState("普通 busy"));
  await t.confirm(refresh); await settle();
  assert.match(status.textContent, /普通 busy/);
  assert.equal(stop.hidden, false);
}

async function archiveNewJob(t) {
  t.reply("GET", "archive/batch/state", archiveState("旧轮"));
  await t.init("archive");
  const old = t.pause("GET", "archive/batch/state");
  await t.advance(1200);
  const post = t.pause("POST", "archive/batch");
  await t.confirm(t.node("arcBatchRefresh"));
  await t.selectTab("terms");
  await t.selectTab("archive");
  t.reply("GET", "archive/batch/state", archiveState("本轮真实进度"));
  post.resolve(archiveState("旧的启动快照"));
  await settle();
  old.reject(new Error("迟到的读取失败"));
  await settle();
  assert.match(t.node("arcStatus").textContent, /本轮真实进度/);
  assert.equal(t.node("arcBatchCancel").hidden, false);
  await t.advance(1200);
  assert.equal(t.count("archive/batch/state"), 4, "reload schedules one poll, not one per response");
  assert.equal(t.node("arcBatchCancel").hidden, true);
}

async function archiveDeletion(t) {
  t.archiveRows.push(...Array.from({length:12}, (_,i) => ({term:i === 0 ? "__proto__" : "档案"+i, number:i+1})));
  await t.init("archive");
  t.selectArchive(0);
  t.node("arcNext").fire(); await settle();
  t.selectArchive(0);
  const del = t.node("arcDeleteSelected"), badge = t.node("arcSelInfo");
  assert.match(badge.textContent, /已选 2 条/);
  const batch = t.pause("POST", "archive/delete");
  await t.confirm(del);
  assert.equal(del.disabled, true);
  del.fire();
  assert.equal(t.count("archive/delete"), 1);
  assert.deepEqual(Array.from(t.calls.at(-1).args.terms), ["__proto__", "档案10"]);
  t.selectArchive(1); // A user may select a different item while the deletion is on the wire.
  const page = t.pause("GET", "archive");
  t.archiveRows.splice(10, 1); t.archiveRows.splice(0, 1);
  batch.resolve({status:"ok", removed:2, terms:["__proto__", "档案10"]});
  await settle();
  assert.match(badge.textContent, /已选 1 条/, "deleted selections disappear before the response for the table arrives");
  page.resolve({page:2,pages:1,total:10,items:[],out_of_range:true});
  await settle();
  assert.equal(del.disabled, false);
  const row = t.makeNode("rowDelete", ["arc-del"], {"data-term":"档案11"});
  const parent = t.node("arcBody");
  t.reply("POST", "archive/delete", {status:"error", message:"删除未完成"});
  await t.confirm(row,parent); await settle();
  assert.match(badge.textContent, /已选 1 条/);
  assert.match(t.node("arcStatus").textContent, /删除未完成/);
  const singlePage = t.pause("GET", "archive");
  t.reply("POST", "archive/delete", {status:"ok", removed:1, terms:["档案11"]});
  await t.confirm(row,parent); await settle();
  assert.equal(badge.textContent, "");
  assert.equal(t.node("arcSelectAll").checked, false);
  assert.equal(row.disabled, true);
  singlePage.resolve({page:1,pages:1,total:9,items:t.archiveRows.slice(0,-1)});
  await settle();
  assert.equal(row.disabled, false);
}

async function scopedReads(t) {
  const dashboard = t.pause("GET", "stats");
  await t.init("dashboard");
  await t.advance(20000);
  assert.equal(t.count("stats"), 1, "the periodic dashboard load does not stack requests");
  await t.changeScope("g2");
  assert.equal(t.node("dbCount").textContent, 2);
  dashboard.resolve({db:{count:100}}); await settle();
  assert.equal(t.node("dbCount").textContent, 2);
  await t.advance(10000);
  assert.equal(t.count("stats"), 3, "the timer restarts once requests settle");
  for (const [tab,endpoint,rows,key] of [["terms","terms","termBody","name"], ["aliases","aliases","aliasBody","alias"], ["ranking","ranking","rankBody","term"]]) {
    const old = t.pause("GET",endpoint);
    const guess = tab === "ranking" ? t.pause("GET","guess/top") : null;
    await t.selectTab(tab);
    await t.changeScope("g1");
    if (tab === "aliases") old.reject(new Error("过期群请求失败"));
    else old.resolve(scopedRows(key,"旧群"));
    if (guess) guess.resolve(scopedRows("name","旧群"));
    await settle();
    assert.match(t.node(rows).innerHTML, /词-g1/);
    if (guess) assert.match(t.node("guessBody").innerHTML, /玩家-g1/);
    await t.changeScope("g2");
  }
  const old = t.pause("GET", "ranking");
  await t.changeScope("g1");
  await t.changeScope("");
  old.resolve(scopedRows("term", "旧群")); await settle();
  assert.match(t.node("rankBody").innerHTML, /colspan="5".*选一个群/);
  const heading = html.match(/<thead>(.*?)<\/thead>\s*<tbody id="rankBody"><tr><td colspan="(\d+)"/);
  assert.equal(Number(heading[2]), [...heading[1].matchAll(/<th(?:\s|>)/g)].length, "initial ranking placeholder spans all headers");
}

async function deletionErrorsAndPendingRoute(t) {
  await t.init("terms");
  for (const [tab,id,endpoint,attr] of [["terms","term","terms/delete","name"],["aliases","alias","aliases/delete","alias"]]) {
    await t.selectTab(tab);
    const row = t.makeNode("delete",["del"],{["data-"+attr]:"词-g1"}), tbody = t.node(id+"Body");
    const pending = t.pause("POST",endpoint), currentLoads = t.count(tab);
    await t.confirm(row,tbody);
    assert.equal(row.disabled,true);
    tbody.fire("click",row); await t.advance(400); tbody.fire("click",row);
    assert.equal(t.count(endpoint),1,"a delegated button cannot re-arm while posting");
    pending.resolve({status:"error", message:"条目不存在"}); await settle();
    assert.equal(row.disabled,false);
    assert.match(t.node(id+"Status").textContent,/删除失败.*条目不存在/);
    assert.equal(t.count(tab),currentLoads,"logical errors do not show success or reload");
  }
  await t.selectTab("contribute");
  const row = t.makeNode("pendingDelete",["pend-del"],{"data-alias":"待传"});
  t.reply("POST","aliases/delete",{status:"ok"});
  await t.confirm(row,t.node("pendBody")); await settle();
  assert.deepEqual(t.calls.find(c => c.args && c.args.alias === "待传"), {method:"POST",endpoint:"aliases/delete",args:{scope:"",alias:"待传"}});
  assert.match(t.node("pendStatus").textContent, /已删除别名/);
}

function assertSyncButtons(t, disabled) {
  assert.equal(t.node("syncRun").disabled,disabled);
  assert.equal(t.node("syncFull").disabled,disabled);
}
async function syncLifecycle(t) {
  const old = t.pause("GET","sync/status");
  await t.init("sync");
  const post = t.pause("POST","sync");
  t.node("syncRun").fire();
  assertSyncButtons(t,true);
  t.node("syncFull").fire(); t.node("syncRefresh").fire();
  assert.equal(t.count("sync"),1);
  assert.equal(t.count("sync/status"),1);
  t.reply("GET","sync/status",syncState(true));
  post.resolve({status:"started"}); await settle();
  old.resolve(syncState(false)); await settle();
  assertSyncButtons(t,true);
  assert.match(t.node("syncStatus").textContent,/同步进行中/);
  await t.advance(1500);
  assertSyncButtons(t,false);
  assert.equal(t.count("sync/status"),3);
}

async function syncRecovery(t) {
  await t.init("sync");
  const full = t.node("syncFull"), status = t.node("syncStatus");
  t.reply("POST","sync",{status:"error",message:"无法启动测试同步"});
  full.fire(); await settle();
  assertSyncButtons(t,false);
  assert.match(status.textContent,/启动失败.*无法启动测试同步/);
  assert.equal(t.count("sync/status"),1);
  const offline = t.pause("POST","sync");
  full.fire(); offline.reject(new Error("连接异常")); await settle();
  assertSyncButtons(t,false);
  assert.match(status.textContent,/启动失败.*连接异常/);
  const busy = t.pause("POST","sync");
  t.reply("GET","sync/status",syncState(true));
  full.fire(); busy.reject(new Error("HTTP 409 Conflict")); await settle();
  assertSyncButtons(t,true);
  t.reply("GET","sync/status",{status:"error",message:"进度暂不可用"});
  await t.advance(1500);
  assertSyncButtons(t,false);
  assert.match(status.textContent,/读取状态失败.*进度暂不可用/);
  t.reply("POST","sync",{status:"started"});
  t.reply("GET","sync/status",syncState(true));
  full.fire(); await settle();
  assertSyncButtons(t,true);
  const before = t.count("sync/status");
  await t.selectTab("terms"); await t.advance(3000);
  assert.equal(t.count("sync/status"),before);
  await t.selectTab("sync");
  assertSyncButtons(t,false);
  assert.equal(t.count("sync/status"),before+1);
  assert.deepEqual(t.calls.filter(c => c.endpoint === "sync").map(c => c.args.full), [true,true,true,true]);
}

(async () => {
  const scenarios = [archiveVisibility, archiveConflictAndStop, archiveNewJob, archiveDeletion, scopedReads, deletionErrorsAndPendingRoute, syncLifecycle, syncRecovery];
  for (const scenario of scenarios) {
    try {
      const t = fixture();
      await scenario(t);
      t.verify();
    } catch (e) {
      throw new Error(scenario.name,{cause:e});
    }
  }
  console.log("review UI: " + scenarios.length + " scenarios passed");
})().catch(error => { console.error(error); process.exitCode = 1; });
